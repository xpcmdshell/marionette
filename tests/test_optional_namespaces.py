from __future__ import annotations

import asyncio
import itertools
import sys
from pathlib import Path
from typing import Any

import pytest
from mcp.shared.memory import create_connected_server_and_client_session
from mcp.types import TextResourceContents

from marionette import (
    ApprovalManager,
    CodeExecutionTool,
    Executor,
    FileStorage,
    LocalPython,
    OutputBudget,
    PolicyDecision,
    Pyodide,
    RemotePython,
    RemoteRuntimeError,
    Runtime,
    RuntimeClient,
    Sandbox,
    SatelliteServer,
    SessionClosedError,
    ToolConfig,
    agent_instructions,
    check_runtime_health,
    create_mcp_server,
    policy_middleware,
)


def order_total(customer: str) -> int:
    return {"Alice": 35, "Bob": 7}[customer]


def test_runtime_rejects_invalid_namespace_arguments() -> None:
    invalid_values: list[Any] = [True, "false", 0, object()]
    for bad in invalid_values:
        with pytest.raises(TypeError):
            Runtime(artifacts=bad)
        with pytest.raises(TypeError):
            Runtime(workflows=bad)
    bad_deps: Any = True
    with pytest.raises(TypeError):
        Runtime(deps=bad_deps)
    bad_namespaces: Any = "artifacts"
    with pytest.raises(TypeError):
        agent_instructions(namespaces=bad_namespaces)
    with pytest.raises(ValueError, match="Unknown namespaces"):
        agent_instructions(namespaces={"tools", "artifact"})
    with pytest.raises(ValueError, match="deps-only"):
        Runtime(deps=False).session(executor=Pyodide(sandbox=Sandbox(network="deps-only")))


async def test_tools_only_boundary_blocks_guest_and_host_bypass_attempts(
    interpreter_executor: Executor,
    tmp_path: Path,
) -> None:
    storage = FileStorage(tmp_path / "workspace")
    async with Runtime(storage=storage) as owner:
        await owner.artifacts.save("report", "private")

    approvals = ApprovalManager()
    policy_targets: list[str] = []

    def require_host_approval(request: Any, _context: Any) -> PolicyDecision:
        policy_targets.append(request.name)
        if request.target in {"code", "tools"}:
            return PolicyDecision.allow(rule_id="allow-code-tools", reason="Allowed")
        return PolicyDecision.require_approval(rule_id="approve-host", reason="Needs approval")

    budget = OutputBudget(max_value_bytes=100)
    async with Runtime(
        storage=storage,
        tools=ToolConfig.local([order_total]),
        artifacts=False,
        workflows=False,
        deps=False,
        approvals=approvals,
        middleware=[policy_middleware(require_host_approval, approval_store=approvals)],
    ) as runtime:
        with pytest.raises(ValueError, match="artifacts"):
            runtime.agent_session(executor=interpreter_executor, output_budget=budget)
        with pytest.raises(ValueError, match="artifacts"):
            create_mcp_server(runtime, executor=interpreter_executor, output_budget=budget)

        async with runtime.agent_session(executor=interpreter_executor) as agent:
            with pytest.raises(ValueError, match="artifacts"):
                CodeExecutionTool(agent, output_budget=budget)

            execute, reset = agent.as_tools()
            totals = await execute(
                code='totals = [await tools.app.order_total(customer=c) for c in ["Alice", "Bob"]]'
            )
            assert totals["status"] == "ok"
            assert (await execute(code="sum(totals)"))["value"] == 42
            await reset()
            visible = await execute(
                code='sorted(set(globals()) & {"tools", "artifacts", "workflows", "deps", "totals"})'
            )
            assert visible["value"] == ["tools"]

            assert execute.description
            prompt = "\n".join([agent.instructions, execute.description, reset.description])
            assert "tools.list()" in prompt
            for name in ("artifact", "workflow", "deps", "dependencies"):
                assert name not in prompt.lower()

            # Direct guest bridge bypass attempts must fail closed before middleware/approvals.
            for target, method, kwargs in (
                ("artifacts", "load", {"name": "report"}),
                ("artifacts", "save", {"name": "exfil", "data": "secret"}),
                ("workflows", "list", {}),
                ("deps", "add", {"package": "packaging"}),
                ("code", "run", {"code": "1 + 1"}),
            ):
                bypass = await execute(
                    code=f"await tools._guest.call_host({target!r}, {method!r}, {kwargs!r})"
                )
                assert bypass["status"] == "error"
                expected_kind = "PermissionError" if target != "code" else "ValueError"
                assert bypass["error"]["kind"] == expected_kind

            assert approvals.list() == []
            assert not any(
                name.startswith(("artifacts.", "workflows.", "deps.")) for name in policy_targets
            )

            # Package installation bridge must be disabled in both Guest and Pyodide __main__.
            install_attempt = await execute(code='await tools._guest.install_packages(["msgpack"])')
            assert install_attempt["status"] == "error"
            assert "deps namespace is disabled" in install_attempt["error"]["message"]

            main_probe = await execute(
                code="""
import __main__
[
    hasattr(__main__, "__marionette_install_packages"),
    hasattr(__main__, "__marionette_install_packages_js"),
    hasattr(__main__, "__marionette_configure_deps_js"),
]
"""
            )
            assert main_probe["status"] == "ok"
            assert main_probe["value"] == [False, False, False]

            if isinstance(interpreter_executor, Pyodide):
                for snippet in (
                    'import pyodide_js; await pyodide_js.loadPackage("micropip")',
                    'import pyodide_js; await pyodide_js.loadPackagesFromImports("import micropip")',
                    'import pyodide_js; await pyodide_js._api.packageManager.loadPackage("micropip")',
                ):
                    blocked = await execute(code=snippet)
                    assert blocked["status"] == "error"
                    assert "deps namespace is disabled" in blocked["error"]["message"]

            # Host SDK facades and workflow invocation also fail closed.
            with pytest.raises(PermissionError, match="artifacts"):
                await runtime.artifacts.load("report")
            with pytest.raises(PermissionError, match="workflows"):
                await agent.invoke_workflow("report")
            with pytest.raises(PermissionError, match="deps"):
                await runtime.deps.list()


@pytest.mark.parametrize(
    ("artifacts", "workflows", "deps"),
    list(itertools.product((False, None), repeat=3)),
    ids=lambda val: "off" if val is False else "on",
)
async def test_all_namespace_combinations_across_hosted_sdk_mcp_and_health(
    artifacts: Any,
    workflows: Any,
    deps: Any,
) -> None:
    expected = {"tools"}
    if artifacts is None:
        expected.add("artifacts")
    if workflows is None:
        expected.add("workflows")
    if deps is None:
        expected.add("deps")

    def make_executor() -> LocalPython:
        return LocalPython(python=sys.executable)

    runtime = Runtime(
        tools=ToolConfig.local([order_total]),
        artifacts=artifacts,
        workflows=workflows,
        deps=deps,
    )
    async with (
        SatelliteServer(runtime, executor_factory=make_executor, auth_token="test") as server,
        RuntimeClient.connect(server.url, token="test") as client,
    ):
        health = await check_runtime_health(client)
        assert health["status"] == "healthy"
        assert ("workflows" in health) == ("workflows" in expected)
        assert ("dependencies" in health) == ("deps" in expected)

        for name, call in (
            ("artifacts", client.artifacts.list),
            ("workflows", client.workflows.list),
            ("deps", client.deps.list),
        ):
            if name in expected:
                assert await call() == []
            else:
                with pytest.raises(RemoteRuntimeError) as exc_info:
                    await call()
                assert exc_info.value.kind == "PermissionError"

        if "workflows" in expected:
            await client.workflows.create(
                "quote",
                """async def run(customer: str):
    total = await tools.app.order_total(customer=customer)
    visible = sorted(set(globals()) & {"tools", "artifacts", "workflows", "deps"})
    return [total, visible]
""",
            )
            async with client.agent_session() as agent:
                result = await agent.invoke_workflow("quote", customer="Alice")
                assert result.raise_for_status().value == [35, sorted(expected)]

        async with create_connected_server_and_client_session(create_mcp_server(client)) as mcp:
            names = {tool.name for tool in (await mcp.list_tools()).tools}
            assert ("save_artifact" in names) == ("artifacts" in expected)
            assert ("create_workflow" in names) == ("workflows" in expected)
            assert ("add_dep" in names) == ("deps" in expected)

            resources = await mcp.list_resources()
            guide = next(r for r in resources.resources if r.name == "marionette_getting_started")
            (content,) = (await mcp.read_resource(guide.uri)).contents
            assert isinstance(content, TextResourceContents)
            for name in ("artifacts", "workflows", "deps"):
                assert (f"`{name}`" in content.text) == (name in expected)

            for turn in range(2):
                if turn:
                    reset = await mcp.call_tool("reset_session", {})
                    assert not reset.isError
                reply = await mcp.call_tool(
                    "run_code",
                    {
                        "code": (
                            'total = await tools.app.order_total(customer="Alice")\n'
                            '[total, sorted(set(globals()) & {"tools", "artifacts", "workflows", "deps"})]'
                        )
                    },
                )
                assert not reply.isError
                assert reply.structuredContent is not None
                assert reply.structuredContent["value"] == [35, sorted(expected)]


async def test_hosted_and_remote_worker_lifecycle_and_budget_errors() -> None:
    budget = OutputBudget(max_value_bytes=8)
    runtime = Runtime(artifacts=False, workflows=False, deps=False)

    def make_executor() -> LocalPython:
        return LocalPython(python=sys.executable)

    async with (
        SatelliteServer(runtime, executor_factory=make_executor, auth_token="test") as server,
        RuntimeClient.connect(server.url, token="test") as client,
    ):
        session = client.session()
        with pytest.raises(SessionClosedError):
            await session.invoke_workflow("missing")
        async with session:
            with pytest.raises(PermissionError, match="workflows"):
                await session.invoke_workflow("missing")
            with pytest.raises(ValueError, match="artifacts"):
                session.as_tool(output_budget=budget)
        with pytest.raises(SessionClosedError):
            await session.invoke_workflow("missing")

        with pytest.raises(ValueError, match="artifacts"):
            async with client.agent_session(output_budget=budget):
                raise AssertionError("OutputBudget should fail when artifacts are disabled")

        # Hosted agent keeps its discovered instructions across reset and after close.
        agent = client.agent_session()
        deferred_tool = CodeExecutionTool(agent, output_budget=budget)
        async with agent:
            with pytest.raises(ValueError, match="artifacts"):
                await deferred_tool(code="x = 'too long'")
            assert not (await agent.run("'x' in globals()")).raise_for_status().value
            guide = agent.instructions
            assert "artifact" not in guide.lower()
            reset_task = asyncio.create_task(agent.reset())
            await asyncio.sleep(0)
            assert agent.instructions == guide
            await reset_task
        assert agent.instructions == guide

        # RemotePython relay also enforces the initiating Runtime's disabled namespaces.
        async with Runtime(artifacts=False, workflows=False, deps=False) as caller:
            async with caller.session(executor=RemotePython(server.url, token="test")) as remote:
                seen = await remote.run(
                    'sorted(set(globals()) & {"tools", "artifacts", "workflows", "deps"})'
                )
                assert seen.raise_for_status().value == ["tools"]
                blocked = await remote.run('await tools._guest.call_host("artifacts", "list", {})')
                assert blocked.status == "error"
                assert blocked.error is not None
                assert blocked.error.kind == "PermissionError"
