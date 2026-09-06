from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from marionette import LocalPython, PythonToolProvider, Runtime


def double(value: int) -> int:
    return value * 2


@pytest.mark.asyncio
async def test_runtime_as_tool_exposes_framework_neutral_callable_with_persistent_session(tmp_path: Path) -> None:
    observed: list[tuple[str, dict[str, Any], str]] = []

    async def audit_middleware(request: Any, context: Any, call_next: Any) -> Any:
        observed.append((request.name, request.arguments, context.caller))
        return await call_next(request, context)

    runtime = Runtime(
        tools=[PythonToolProvider(namespace="math", functions={"double": double})],
        tool_middleware=[audit_middleware],
    )

    async with runtime:
        async with runtime.session(executor=LocalPython(workdir=tmp_path / "work", venv="none")) as session:
            tool = session.as_tool(name="python_code", timeout=10.0)
            assert tool.name == "python_code"

            first = await tool(code='counter = globals().get("counter", 0) + 1\nawait tools.math.double(value=21)')
            second = await tool(code='counter = globals().get("counter", 0) + 1\n{"counter": counter}', timeout=10.0)
            failed = await tool(code="1 / 0")

    assert first["status"] == "ok"
    assert first["value"] == 42
    assert second["status"] == "ok"
    assert second["value"] == {"counter": 2}
    assert failed["status"] == "error"
    assert failed["value"] is None
    assert failed["error"]["kind"] == "execution"
    assert "ZeroDivisionError" in failed["error"]["traceback"]
    assert observed == [("math.double", {"value": 21}, "interpreter")]



@pytest.mark.asyncio
async def test_session_code_execution_tool_does_not_close_caller_owned_session(tmp_path: Path) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(executor=LocalPython(workdir=tmp_path / "work", venv="none")) as session:
            tool = session.as_tool(timeout=10.0)
            await tool(code="value = 7")
            assert session.is_running is True
            result = await tool(code="value")

    assert result["status"] == "ok"
    assert result["value"] == 7
