from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pytest

from marionette import (
    CodeExecutionTool,
    LocalPython,
    PythonToolProvider,
    Runtime,
    SessionClosedError,
    ToolConfig,
)
from marionette.agent_tool import serialize_run_result


def double(value: int) -> int:
    return value * 2


@pytest.mark.asyncio
async def test_runtime_as_tool_exposes_framework_neutral_callable_with_persistent_session(
    tmp_path: Path,
) -> None:
    observed: list[tuple[str, dict[str, Any], str]] = []

    async def audit_middleware(request: Any, context: Any, call_next: Any) -> Any:
        observed.append((request.name, request.arguments, context.caller))
        return await call_next(request, context)

    runtime = Runtime(
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="math", functions={"double": double})],
            middleware=[audit_middleware],
        ),
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            tool = session.as_tool(name="python_code", timeout=10.0)
            assert tool.name == "python_code"

            first = await tool(
                code='counter = globals().get("counter", 0) + 1\nawait tools.math.double(value=21)'
            )
            second = await tool(
                code='counter = globals().get("counter", 0) + 1\n{"counter": counter}'
            )
            failed = await tool(code="1 / 0")

    assert first["status"] == "ok"
    assert first["value"] == 42
    assert second["status"] == "ok"
    assert second["value"] == {"counter": 2}
    assert failed["status"] == "error"
    assert failed["value"] is None
    assert failed["error"]["kind"] == "execution"
    assert "ZeroDivisionError" in failed["error"]["traceback"]
    assert set(first) == {"status", "value", "stdout", "stderr", "error"}
    assert observed == [("math.double", {"value": 21}, "interpreter")]


@pytest.mark.asyncio
async def test_session_code_execution_tool_does_not_close_caller_owned_session(
    tmp_path: Path,
) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            tool = session.as_tool(timeout=10.0)
            await tool(code="value = 7")
            assert session.is_running is True
            result = await tool(code="value")

    assert result["status"] == "ok"
    assert result["value"] == 7


@pytest.mark.parametrize("bad", [0, -5.0, float("inf"), float("nan"), None, "30", True])
def test_tool_timeout_must_be_finite_positive_host_config(bad: Any) -> None:
    with pytest.raises(ValueError):
        CodeExecutionTool(None, timeout=bad)


@pytest.mark.asyncio
async def test_agent_timeout_argument_is_rejected_and_tool_still_runs(tmp_path: Path) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            tool = session.as_tool()

            assert "timeout" not in tool.input_schema["properties"]
            with pytest.raises(TypeError):
                await tool(code="value = 1", timeout=999.0)
            with pytest.raises(TypeError):
                await tool.call(code="value = 2", timeout=999.0)

            result = await tool(code="6 * 7")

    assert result["status"] == "ok"
    assert result["value"] == 42


@pytest.mark.asyncio
async def test_host_configured_deadline_times_out_and_retires_session(tmp_path: Path) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            tool = session.as_tool(timeout=0.05)

            timed_out = await tool(code="import time; time.sleep(5)")
            assert timed_out["status"] == "timeout"
            assert timed_out["error"]["kind"] == "timeout"
            assert session.is_running is False

            with pytest.raises(SessionClosedError):
                await tool(code="6 * 7")


@pytest.mark.asyncio
async def test_serialized_payload_is_compact_by_default_and_events_are_opt_in(
    tmp_path: Path,
) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            result = await session.run('print("side effect")\n{"n": 6 * 7}', timeout=10.0)
            compact = await session.as_tool()(code='print("side effect")\n{"n": 6 * 7}')
            diagnostic = await session.as_tool(include_events=True)(
                code='print("side effect")\n{"n": 6 * 7}'
            )

    assert result.status == "ok"
    assert result.value == {"n": 42}
    assert result.stdout == "side effect\n"
    assert serialize_run_result(result) == {
        "status": "ok",
        "value": {"n": 42},
        "stdout": "side effect\n",
        "stderr": "",
        "error": None,
    }
    assert compact == serialize_run_result(result)
    assert set(diagnostic) == set(compact) | {"events"}
    events = diagnostic["events"]
    assert events[0]["kind"] == "run.started"
    assert events[-1]["kind"] == "run.completed"
    assert (
        "".join(event["data"]["text"] for event in events if event["kind"] == "stdout")
        == diagnostic["stdout"]
    )
