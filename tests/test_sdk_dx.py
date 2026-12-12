from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pytest

from marionette import (
    AgentSession,
    AuditLog,
    BoundaryPolicyDeniedError,
    PolicyDecision,
    PolicyDeniedError,
    PythonToolProvider,
    Runtime,
    RuntimeClient,
    SatelliteServer,
    SessionBusyError,
    SessionClosedError,
    ToolConfig,
    agent_instructions,
    policy_middleware,
    tool,
)
from marionette.boundary import BoundaryContext, BoundaryRequest
from marionette.executors import LocalPython, Pyodide
from marionette.tools import ToolContext, ToolRequest


@pytest.mark.asyncio
async def test_on_call_session_handoff_and_recovery(tmp_path: Path) -> None:
    async def owner(service: str, region: str = "west") -> str:
        """Resolve the owning team."""
        return f"{service}-{region}"

    @tool("schedule")
    def shift() -> int:
        return 42

    tools = ToolConfig.local([owner, shift])
    async with Runtime.from_base(tmp_path, tools=tools) as runtime:
        async with runtime.agent_session(executor=LocalPython(python=sys.executable)) as agent:
            assert await agent.tools.call("app.owner", {"service": "api"}) == "api-west"
            async with agent.stream("""
team = await tools.app.owner(service='api')
await artifacts.save('handoff', team)
await tools.schedule.shift()
""") as stream:
                async for _ in stream:
                    pass
            assert stream.result.raise_for_status().value == 42
            await runtime.workflows.create(
                "handoff", "async def run(): return await artifacts.load('handoff')"
            )
            await agent.reset()
            assert (await agent.run("'team' in globals()")).raise_for_status().value is False
            assert (await agent.invoke_workflow("handoff")).raise_for_status().value == "api-west"
            assert await agent.tools.call("schedule.shift") == 42

            async with agent.stream("import asyncio; await asyncio.Event().wait()") as stream:
                async for event in stream:
                    if event.kind == "run.started":
                        with pytest.raises(SessionBusyError):
                            await agent.reset()
                        await agent.cancel()
            assert stream.result.status == "interrupted"
            assert not agent.is_running
            await agent.reset()
            assert (await agent.invoke_workflow("handoff")).raise_for_status().value == "api-west"

    async with (
        SatelliteServer(
            Runtime(tools=ToolConfig.local({"ops": [owner]})),
            executor_factory=lambda: LocalPython(python=sys.executable),
            auth_token="session-test",
            max_timeout=5,
        ) as server,
        RuntimeClient.connect(server.url, token="session-test") as client,
    ):
        async with client.session(timeout=5) as session:
            result = await session.as_tool()(code="await tools.ops.owner(service='search')")
            assert result["status"] == "ok"
            assert result["value"] == "search-west"


@pytest.mark.asyncio
async def test_python_tool_provider_decorator_sequence_and_signatures(tmp_path: Path) -> None:
    crm = PythonToolProvider("crm", description="CRM helpers", tags=("crm",))

    @crm.tool
    async def lookup(customer_id: str, include_orders: bool = False) -> dict[str, Any]:
        """Look up a customer record."""
        return {"id": customer_id, "include_orders": include_orders}

    @crm.tool(name="ping_customer")
    def _ping(customer_id: str) -> str:
        """Ping a customer."""
        return f"pong:{customer_id}"

    async def summarize(text: str, max_len: int = 20) -> str:
        """Trim text to max_len characters."""
        return text[:max_len]

    notes = PythonToolProvider("notes", [summarize], description="Text utilities")

    # Single provider directly to ToolConfig.local(...)
    single_config = ToolConfig.local(crm)
    assert single_config.local_only

    async with Runtime(tools=ToolConfig.local([crm, notes])) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            discovered = await session.tools.list()
            crm_group = next(group for group in discovered if group["name"] == "crm")
            lookup_spec = next(item for item in crm_group["callables"] if item["name"] == "lookup")
            assert "customer_id: str" in lookup_spec["signature"]
            assert "include_orders: bool = False" in lookup_spec["signature"]

            value = (
                (
                    await session.run(
                        """
customer = await tools.crm.lookup(customer_id="cust-1", include_orders=True)
pinged = await tools.crm.ping_customer(customer_id="cust-1")
short = await tools.notes.summarize(text="abcdefghijklmnopqrstuvwxyz", max_len=5)
{"customer": customer, "pinged": pinged, "short": short}
"""
                    )
                )
                .raise_for_status()
                .value
            )

    assert value == {
        "customer": {"id": "cust-1", "include_orders": True},
        "pinged": "pong:cust-1",
        "short": "abcde",
    }


@pytest.mark.asyncio
async def test_standalone_tool_decorator_groups_namespaces_and_stays_callable(
    tmp_path: Path,
) -> None:
    @tool
    async def health(service: str) -> str:
        """Return health for a service."""
        return f"{service}:ok"

    @tool("ops", tags=("read",))
    async def version(service: str) -> str:
        """Return deployed version."""
        return f"{service}:v2"

    @tool("ops", name="restart", description="Restart one service", tags=("write",))
    def _restart(service: str, force: bool = False) -> dict[str, Any]:
        return {"service": service, "force": force}

    # Decorated functions stay directly callable in ordinary Python.
    assert await health("api") == "api:ok"
    assert _restart("api", force=True) == {"service": "api", "force": True}

    # Single @tool function directly to ToolConfig.local(...)
    assert ToolConfig.local(health).local_only

    with pytest.raises(ValueError, match="namespace"):
        ToolConfig.local({"other": [version]})

    notes = PythonToolProvider("notes", {"upper": lambda text: text.upper()})

    async with Runtime(tools=ToolConfig.local([health, version, _restart, notes])) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            discovered = await session.tools.list()
            ops_group = next(group for group in discovered if group["name"] == "ops")
            restart_spec = next(
                item for item in ops_group["callables"] if item["name"] == "restart"
            )
            assert restart_spec["description"] == "Restart one service"
            assert "write" in restart_spec["tags"]
            assert "force: bool = False" in restart_spec["signature"]

            result = (
                (
                    await session.run(
                        """
{
    "health": await tools.app.health(service="checkout"),
    "version": await tools.ops.version(service="checkout"),
    "restart": await tools.ops.restart(service="checkout", force=True),
    "note": await tools.notes.upper(text="hi"),
}
"""
                    )
                )
                .raise_for_status()
                .value
            )

    assert result == {
        "health": "checkout:ok",
        "version": "checkout:v2",
        "restart": {"service": "checkout", "force": True},
        "note": "HI",
    }


@pytest.mark.asyncio
async def test_agent_session_instructions_timeout_and_explicit_reset(tmp_path: Path) -> None:
    default_guide = agent_instructions()
    assert "`python_code`" in default_guide
    assert "MCP" not in default_guide

    mcp_guide = agent_instructions(tool_name="run_code", reset_tool_name="reset_session")
    assert "`run_code`" in mcp_guide
    assert "`reset_session`" in mcp_guide

    async with Runtime.from_base(tmp_path / "workspace") as runtime:
        async with runtime.agent_session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable),
            timeout=0.5,
            tool_name="exec_py",
            reset_tool_name="fresh_py",
        ) as agent:
            assert isinstance(agent, AgentSession)
            exec_tool, reset_tool = agent.as_tools()
            assert exec_tool.name == "exec_py"
            assert reset_tool.name == "fresh_py"
            assert "`exec_py`" in agent.instructions
            assert "`fresh_py`" in agent.instructions
            assert "`exec_py`" in exec_tool.instructions

            first = await exec_tool(
                code='state = "alive"\nawait artifacts.save("persisted.txt", "kept")\nstate'
            )
            assert first["status"] == "ok"
            assert first["value"] == "alive"

            timed_out = await exec_tool(code="import time; time.sleep(5)")
            assert timed_out["status"] == "timeout"

            # Fail closed: retired session stays closed until explicitly reset.
            with pytest.raises(SessionClosedError):
                await exec_tool(code="1 + 1")

            reset_reply = await reset_tool()
            assert reset_reply["status"] == "reset"

            after_reset = await exec_tool(
                code='{"has_state": "state" in globals(), "artifact": await artifacts.load("persisted.txt")}'
            )
            assert after_reset["status"] == "ok"
            assert after_reset["value"] == {"has_state": False, "artifact": "kept"}


@pytest.mark.asyncio
async def test_agent_session_works_with_remote_satellite_client(tmp_path: Path) -> None:
    def _executor() -> LocalPython:
        return LocalPython(workdir=tmp_path / "sat-work", python=sys.executable)

    async with Runtime.from_base(tmp_path / "sat-workspace") as host_runtime:
        server = SatelliteServer(
            host_runtime,
            executor_factory=_executor,
            auth_token="dx-secret-token",
            host="127.0.0.1",
            port=0,
        )
        await server.start()
        try:
            async with RuntimeClient.connect(server.url, token="dx-secret-token") as client:
                with pytest.raises(ValueError, match="executor"):
                    AgentSession(client, executor=_executor())

                async with client.agent_session(timeout=10.0) as agent:
                    exec_tool, reset_tool = agent.as_tools()
                    first = await exec_tool(code="x = 41\nx + 1")
                    assert first["status"] == "ok"
                    assert first["value"] == 42

                    await reset_tool()
                    second = await exec_tool(code='"x" in globals()')
                    assert second["status"] == "ok"
                    assert second["value"] is False
        finally:
            await server.close()


@pytest.mark.asyncio
async def test_run_stream_exposes_result_and_pyodide_accepts_str_deno_dir(
    tmp_path: Path, deno_cache_dir: Path
) -> None:
    async with Runtime() as runtime:
        async with runtime.session(executor=Pyodide(deno_dir=str(deno_cache_dir))) as session:
            seen_kinds: list[str] = []
            async with session.stream('print("hello stream")\n21 * 2') as stream:
                with pytest.raises(RuntimeError, match="before"):
                    _ = stream.result
                async for event in stream:
                    seen_kinds.append(event.kind)

            result = stream.result.raise_for_status()
            assert result.value == 42
            assert result.stdout == "hello stream\n"
            assert "stdout" in seen_kinds
            assert "run.completed" in seen_kinds


@pytest.mark.asyncio
async def test_unified_policy_middleware_handles_boundary_and_tool_requests(
    tmp_path: Path,
) -> None:
    provider = PythonToolProvider("math", {"double": lambda n: n * 2})
    audit = AuditLog()

    def tool_policy(request: ToolRequest, context: ToolContext) -> PolicyDecision:
        del context
        if request.arguments.get("n") == 13:
            return PolicyDecision.deny(rule_id="no-thirteen", reason="13 is blocked")
        return PolicyDecision.allow(rule_id="ok", reason="allowed")

    def boundary_policy(request: BoundaryRequest, context: BoundaryContext) -> PolicyDecision:
        del context
        if request.target == "artifacts" and request.method == "save":
            if request.arguments.get("name") == "secret.txt":
                return PolicyDecision.deny(rule_id="no-secret", reason="blocked secret")
        return PolicyDecision.allow(rule_id="ok", reason="allowed")

    # Works both with an explicit AuditLog (boundary) and without one (tool).
    async with Runtime(
        tools=ToolConfig.local(provider, middleware=[policy_middleware(tool_policy)]),
        middleware=[policy_middleware(boundary_policy, audit_log=audit)],
    ) as runtime:
        with pytest.raises(BoundaryPolicyDeniedError, match="no-secret"):
            await runtime.artifacts.save("secret.txt", "nope")

        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            assert await session.tools.call("math.double", {"n": 4}) == 8
            with pytest.raises(PolicyDeniedError, match="no-thirteen"):
                await session.tools.call("math.double", {"n": 13})

    assert any(entry["kind"] == "boundary.policy.denied" for entry in audit.entries())
