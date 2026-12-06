from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pytest
from mcp.shared.memory import create_connected_server_and_client_session

from marionette import (
    AuditLog,
    FileStorage,
    LocalPython,
    PolicyDecision,
    PythonToolProvider,
    Runtime,
    RuntimeClient,
    ToolConfig,
    create_mcp_server,
    policy_middleware,
)
from marionette.boundary import BoundaryRequest


def echo(text: str) -> str:
    return text


def _value(result: Any) -> Any:
    payload = result.structuredContent
    assert payload is not None
    return payload.get("result", payload)


@pytest.mark.asyncio
async def test_mcp_server_uses_official_client_for_runtime_and_service_operations(
    tmp_path: Path,
) -> None:
    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="mcp", allow_runtime_deps=True),
        tools=ToolConfig.local(
            [
                PythonToolProvider(
                    namespace="text", functions={"echo": echo}, description="Text tools"
                )
            ]
        ),
    )
    server = create_mcp_server(
        runtime, executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
    )

    async with runtime, create_connected_server_and_client_session(server) as client:
        server_tools = await client.list_tools()
        tool_names = {tool.name for tool in server_tools.tools}
        run_schema = next(
            tool.inputSchema for tool in server_tools.tools if tool.name == "run_code"
        )
        assert set(run_schema["properties"]) == {"code"}
        assert "register_artifact" not in tool_names
        assert "save_artifact" in tool_names

        discovered = await client.call_tool("list_tools", {})
        assert not discovered.isError
        assert _value(discovered)[0]["name"] == "text"

        run = await client.call_tool(
            "run_code",
            {
                "code": 'value = await tools.text.echo(text="hello")\nawait artifacts.save("hello.txt", value)\nvalue'
            },
        )
        created = await client.call_tool(
            "create_workflow",
            {
                "name": "prefix",
                "source": 'async def run(text: str) -> str:\n    return "mcp:" + text',
                "description": "Prefix text",
            },
        )
        workflow_run = await client.call_tool(
            "run_code", {"code": 'await workflows.prefix(text="ok")'}
        )
        artifacts = await client.call_tool("list_artifacts", {})
        deps = await client.call_tool("list_deps", {})
        deleted = await client.call_tool("delete_workflow", {"name": "prefix"})

    assert not run.isError
    assert _value(run)["status"] == "ok"
    assert _value(run)["value"] == "hello"
    assert not created.isError
    assert _value(created)["name"] == "prefix"
    assert _value(workflow_run)["value"] == "mcp:ok"
    assert _value(artifacts)[0]["name"] == "hello.txt"
    assert _value(deps) == []
    assert "events" not in _value(run)
    assert _value(deleted) is True


@pytest.mark.asyncio
async def test_mcp_client_reports_structured_run_errors_via_official_sdk(tmp_path: Path) -> None:
    runtime = Runtime(storage=FileStorage(tmp_path / "storage", workspace_id="mcp-errors"))
    server = create_mcp_server(
        runtime, executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
    )

    async with runtime, create_connected_server_and_client_session(server) as client:
        unknown = await client.call_tool("missing", {})
        failed = await client.call_tool("run_code", {"code": "1 / 0"})

    assert unknown.isError is True
    assert failed.isError is True
    assert _value(failed)["status"] == "error"
    assert _value(failed)["error"]["kind"] == "execution"
    assert "ZeroDivisionError" in _value(failed)["error"]["traceback"]


@pytest.mark.asyncio
async def test_mcp_client_cannot_bypass_runtime_tool_policy(tmp_path: Path) -> None:
    calls: list[str] = []
    audit = AuditLog()

    def secret() -> str:
        calls.append("called")
        return "secret"

    def policy(request: BoundaryRequest, _context: Any) -> PolicyDecision:
        if request.name == "tools.call" and request.arguments.get("name") == "secrets.read":
            return PolicyDecision.deny(
                rule_id="mcp-no-secrets", reason="MCP secret calls require approval"
            )
        return PolicyDecision.allow(rule_id="mcp-allowed", reason="allowed")

    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="mcp-policy"),
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="secrets", functions={"read": secret})]
        ),
        middleware=[policy_middleware(policy, audit_log=audit)],
    )
    server = create_mcp_server(
        runtime, executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
    )

    async with runtime, create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(
            "call_tool",
            {"name": "secrets.read", "arguments": {}},
        )

    assert result.isError is True
    assert calls == []
    assert ("boundary.policy.denied", "tools.call") in [
        (entry["kind"], entry["action"]) for entry in audit.entries()
    ]


@pytest.mark.asyncio
async def test_mcp_clients_isolate_python_state_and_roundtrip_binary_artifacts() -> None:
    from marionette.guest import encode_wire

    async with Runtime() as runtime:
        server = create_mcp_server(runtime, executor=LocalPython(python=sys.executable))
        async with create_connected_server_and_client_session(server) as first:
            initialized = await first.call_tool(
                "run_code", {"code": "private_value = 23; private_value"}
            )
            assert _value(initialized)["value"] == 23
            async with create_connected_server_and_client_session(server) as second:
                isolated = await second.call_tool(
                    "run_code", {"code": "'private_value' in globals()"}
                )
                assert _value(isolated)["value"] is False
                saved = await second.call_tool(
                    "save_artifact", {"name": "original", "data": encode_wire(b"\x00\xff")}
                )
                assert not saved.isError
                exported = await second.call_tool("export_artifact", {"name": "original"})
                record = _value(exported)
                record["name"] = "copy"
                imported = await second.call_tool("import_artifact", {"record": record})
                assert not imported.isError
            retained = await first.call_tool("run_code", {"code": "private_value"})
            assert _value(retained)["value"] == 23
        assert await runtime.artifacts.load("copy") == b"\x00\xff"


def test_mcp_server_requires_explicit_executor_for_runtime(tmp_path: Path) -> None:
    runtime = Runtime(storage=FileStorage(tmp_path / "storage", workspace_id="mcp-executor"))

    with pytest.raises(ValueError, match="requires an explicit executor"):
        create_mcp_server(runtime)


def test_mcp_server_rejects_executor_for_runtime_client() -> None:
    client = RuntimeClient.connect("http://127.0.0.1:8080", token="secret")

    with pytest.raises(ValueError, match="cannot be provided with a RuntimeClient"):
        create_mcp_server(client, executor=LocalPython(python=sys.executable))


@pytest.mark.asyncio
async def test_mcp_reset_discards_interpreter_state_but_preserves_workspace(tmp_path: Path) -> None:
    async with Runtime(storage=FileStorage(tmp_path / "store")) as runtime:
        server = create_mcp_server(runtime, executor=LocalPython(python=sys.executable))
        async with create_connected_server_and_client_session(server) as client:
            initialized = await client.call_tool(
                "run_code",
                {
                    "code": """
private_value = 23
import fractions
await artifacts.save("kept.json", {"value": private_value})
await workflows.create("kept_flow", "async def run():\\n    return 42")
"""
                },
            )
            assert not initialized.isError
            reset = await client.call_tool("reset_session", {})
            assert not reset.isError
            observed = await client.call_tool(
                "run_code",
                {
                    "code": """
{
    "variable": "private_value" in globals(),
    "import": "fractions" in globals(),
    "artifact": await artifacts.load("kept.json"),
    "workflow": await workflows.invoke("kept_flow"),
}
"""
                },
            )
            assert _value(observed)["value"] == {
                "variable": False,
                "import": False,
                "artifact": {"value": 23},
                "workflow": 42,
            }


@pytest.mark.asyncio
async def test_mcp_deadline_requires_explicit_reset_and_survives_reset() -> None:
    async with Runtime() as runtime:
        server = create_mcp_server(
            runtime, executor=LocalPython(python=sys.executable), execution_timeout=0.2
        )
        async with create_connected_server_and_client_session(server) as client:
            timed_out = await client.call_tool("run_code", {"code": "import time; time.sleep(10)"})
            assert timed_out.isError
            assert _value(timed_out)["status"] == "timeout"
            retired = await client.call_tool("run_code", {"code": "42"})
            assert retired.isError
            reset = await client.call_tool("reset_session", {})
            assert not reset.isError
            recovered = await client.call_tool("run_code", {"code": "6 * 7"})
            assert _value(recovered)["value"] == 42
            timed_out_again = await client.call_tool(
                "run_code", {"code": "import time; time.sleep(10)"}
            )
            assert _value(timed_out_again)["status"] == "timeout"


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf"), True])
def test_mcp_factory_rejects_invalid_execution_timeout(timeout: float) -> None:
    with pytest.raises(ValueError, match="finite positive"):
        create_mcp_server(
            Runtime(), executor=LocalPython(python=sys.executable), execution_timeout=timeout
        )
