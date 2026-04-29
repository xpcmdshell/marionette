from __future__ import annotations

from pathlib import Path

import pytest

from marionette import CodeRuntime, FileStorage, LocalSubprocessExecutor, MarionetteMCPServer, PythonToolProvider, Sandbox


def echo(text: str) -> str:
    return text


@pytest.mark.asyncio
async def test_mcp_server_exposes_runtime_tools_and_manages_code_workflows_artifacts_and_deps(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
        storage=FileStorage(tmp_path / "storage", workspace_id="mcp", allow_runtime_deps=True),
        tools=[PythonToolProvider(namespace="text", functions={"echo": echo}, description="Text tools")],
    )
    server = MarionetteMCPServer(runtime)

    async with server:
        tools = await server.list_tools()
        tool_names = {tool["name"] for tool in tools}
        assert {
            "run_code",
            "list_tools",
            "search_tools",
            "list_workflows",
            "search_workflows",
            "create_workflow",
            "delete_workflow",
            "list_artifacts",
            "list_deps",
            "add_dep",
            "remove_dep",
        } <= tool_names

        listed_tools = await server.call_tool("list_tools", {})
        assert listed_tools["value"][0]["name"] == "text"

        run = await server.call_tool(
            "run_code",
            {"code": 'value = await tools.text.echo(text="hello")\nawait artifacts.save("hello.txt", value)\nvalue'},
        )
        created = await server.call_tool(
            "create_workflow",
            {
                "name": "prefix",
                "source": 'async def run(text: str) -> str:\n    return "mcp:" + text',
                "description": "Prefix text",
            },
        )
        workflow_run = await server.call_tool("run_code", {"code": 'await workflows.prefix(text="ok")'})
        artifacts = await server.call_tool("list_artifacts", {})
        added_dep = await server.call_tool("add_dep", {"package": "packaging"})
        deps = await server.call_tool("list_deps", {})
        removed_dep = await server.call_tool("remove_dep", {"package": "packaging"})
        deleted = await server.call_tool("delete_workflow", {"name": "prefix"})

    assert run["status"] == "ok"
    assert run["value"] == "hello"
    assert created["value"]["name"] == "prefix"
    assert workflow_run["value"] == "mcp:ok"
    assert artifacts["value"][0]["name"] == "hello.txt"
    assert added_dep["value"] == "packaging"
    assert deps["value"] == ["packaging"]
    assert removed_dep["value"] is True
    assert deleted["value"] is True


@pytest.mark.asyncio
async def test_mcp_server_returns_structured_errors_for_unknown_tools_and_failed_code(tmp_path: Path) -> None:
    server = MarionetteMCPServer(
        CodeRuntime(
            executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
            sandbox=Sandbox.locked(),
            storage=FileStorage(tmp_path / "storage", workspace_id="mcp-errors"),
        )
    )

    async with server:
        unknown = await server.call_tool("missing", {})
        failed = await server.call_tool("run_code", {"code": "1 / 0"})

    assert unknown["status"] == "error"
    assert unknown["error"]["kind"] == "LookupError"
    assert failed["status"] == "error"
    assert failed["error"]["kind"] == "execution"
    assert "ZeroDivisionError" in failed["error"]["traceback"]
