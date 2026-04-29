from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from marionette import CodeRuntime, LocalSubprocessExecutor, PythonToolProvider, Sandbox, create_code_execution_tool


def double(value: int) -> int:
    return value * 2


@pytest.mark.asyncio
async def test_runtime_as_tool_exposes_framework_neutral_callable_with_persistent_session(tmp_path: Path) -> None:
    observed: list[tuple[str, dict[str, Any], str]] = []

    async def audit_middleware(request: Any, context: Any, call_next: Any) -> Any:
        observed.append((request.name, request.arguments, context.caller))
        return await call_next(request, context)

    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
        tools=[PythonToolProvider(namespace="math", functions={"double": double})],
        middleware=[audit_middleware],
    )

    tool = runtime.as_tool(name="python_code", timeout=10.0)

    assert tool.name == "python_code"
    assert "Python code" in tool.description
    assert tool.input_schema == {
        "type": "object",
        "properties": {
            "code": {"type": "string", "description": "Python code to execute in the Marionette runtime."},
            "timeout": {
                "type": "number",
                "description": "Optional execution timeout in seconds. Defaults to the tool timeout.",
            },
        },
        "required": ["code"],
        "additionalProperties": False,
    }

    async with tool:
        first = await tool(code='counter = globals().get("counter", 0) + 1\nawait tools.math.double(value=21)')
        second = await tool.call(code='counter = globals().get("counter", 0) + 1\n{"counter": counter}', timeout=10.0)
        failed = await tool(code="1 / 0")

    assert first == {
        "status": "ok",
        "value": 42,
        "stdout": "",
        "stderr": "",
        "error": None,
        "events": [
            {
                "kind": "run.started",
                "data": {
                    "code": 'counter = globals().get("counter", 0) + 1\nawait tools.math.double(value=21)',
                    "timeout": 10.0,
                },
            },
            {"kind": "tools.call.started", "data": {"target": "tools", "method": "call", "name": "math.double"}},
            {"kind": "tools.call.completed", "data": {"target": "tools", "method": "call", "name": "math.double"}},
            {"kind": "run.completed", "data": {"status": "ok", "value": 42, "stdout": "", "stderr": "", "error": None}},
        ],
    }
    assert second["status"] == "ok"
    assert second["value"] == {"counter": 2}
    assert failed["status"] == "error"
    assert failed["value"] is None
    assert failed["error"]["kind"] == "execution"
    assert "ZeroDivisionError" in failed["error"]["traceback"]
    assert observed == [("math.double", {"value": 21}, "interpreter")]


@pytest.mark.asyncio
async def test_code_execution_tool_supports_one_shot_calls_without_owning_agent_harness(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
    )
    tool = create_code_execution_tool(runtime, name="execute_code", description="Run code safely enough for this test.")

    first = await tool(code='"first"')
    second = await tool(code='"marker" in globals()')

    assert first["status"] == "ok"
    assert first["value"] == "first"
    assert second["status"] == "ok"
    assert second["value"] is False
    assert runtime.is_running is False


@pytest.mark.asyncio
async def test_code_execution_tool_context_does_not_close_caller_owned_runtime(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
    )
    tool = runtime.as_tool(timeout=10.0)

    async with runtime:
        async with tool:
            await tool(code="value = 7")
        assert runtime.is_running is True
        result = await tool(code="value")

    assert result["status"] == "ok"
    assert result["value"] == 7
    assert runtime.is_running is False
