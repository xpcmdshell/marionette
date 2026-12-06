from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

from marionette import (
    FileStorage,
    LocalPython,
    PythonToolProvider,
    RunError,
    Runtime,
    SessionClosedError,
    ToolConfig,
)


def multiply(a: int, b: int) -> int:
    return a * b


@pytest.mark.asyncio
async def test_runtime_stream_emits_run_lifecycle_and_run_collects_events(tmp_path: Path) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            async with session.stream("21 * 2", timeout=10.0) as stream:
                events = [event async for event in stream]
            result = await session.run("20 + 22", timeout=10.0)

    assert [event.kind for event in events] == ["run.started", "run.completed"]
    assert events[0].data["code"] == "21 * 2"
    assert events[1].data["status"] == "ok"
    assert events[1].data["value"] == 42
    assert result.status == "ok"
    assert result.value == 42
    assert [event.kind for event in result.events] == ["run.started", "run.completed"]


@pytest.mark.asyncio
async def test_runtime_stream_emits_output_events_and_run_aggregates_output(tmp_path: Path) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            async with session.stream(
                """
import sys
print("first")
print("problem", file=sys.stderr)
"done"
""",
                timeout=10.0,
            ) as stream:
                events = [event async for event in stream]
            result = await session.run(
                """
import sys
print("collected")
print("warning", file=sys.stderr)
123
""",
                timeout=10.0,
            )

    assert events[0].kind == "run.started"
    assert events[-1].kind == "run.completed"
    assert "".join(event.data["text"] for event in events if event.kind == "stdout") == "first\n"
    assert "".join(event.data["text"] for event in events if event.kind == "stderr") == "problem\n"
    assert events[-1].data["value"] == "done"
    assert result.status == "ok"
    assert result.value == 123
    assert result.stdout == "collected\n"
    assert result.stderr == "warning\n"


@pytest.mark.asyncio
async def test_output_without_newline_arrives_before_execution_finishes(
    interpreter_executor,
) -> None:
    release = asyncio.Event()

    async def wait_for_reader() -> None:
        await release.wait()

    provider = PythonToolProvider(namespace="control", functions={"wait": wait_for_reader})
    async with Runtime(tools=ToolConfig.local([provider])) as runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            output = ""
            async with session.stream(
                'print("working", end=""); await tools.control.wait(); print(" done"); 42',
                timeout=10,
            ) as stream:
                async for event in stream:
                    if event.kind == "stdout":
                        output += event.data["text"]
                        if output == "working":
                            release.set()
                    elif event.kind == "run.completed":
                        assert event.data["status"] == "ok", event.data
                        assert event.data["value"] == 42

    assert output == "working done\n"


@pytest.mark.asyncio
async def test_runtime_stream_emits_host_call_lifecycle_events(tmp_path: Path) -> None:
    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="events", allow_runtime_deps=True),
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="math", functions={"multiply": multiply})]
        ),
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            async with session.stream(
                """
product = await tools.math.multiply(a=6, b=7)
await artifacts.save("answer.txt", str(product))
await deps.list()
product
""",
                timeout=10.0,
            ) as stream:
                events = [event async for event in stream]

    kinds = [event.kind for event in events]
    for operation in ("tools.call", "artifacts.save", "deps.list"):
        assert (
            kinds.index(f"{operation}.started")
            < kinds.index(f"{operation}.completed")
            < len(events) - 1
        )
    tool_started = next(event for event in events if event.kind == "tools.call.started")
    tool_completed = next(event for event in events if event.kind == "tools.call.completed")
    assert tool_started.data["request_id"] == tool_completed.data["request_id"]
    assert tool_started.data["arguments"] == {
        "name": "math.multiply",
        "arguments": {"a": 6, "b": 7},
    }
    assert events[-1].data["status"] == "ok"
    assert events[-1].data["value"] == 42


@pytest.mark.asyncio
async def test_runtime_stream_emits_failed_host_call_and_structured_execution_error(
    tmp_path: Path,
) -> None:
    runtime = Runtime(storage=FileStorage(tmp_path / "storage", workspace_id="errors"))

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            result = await session.run('await artifacts.load("missing.txt")', timeout=10.0)

    assert result.status == "error"
    assert result.error.kind == "FileNotFoundError"
    failed_events = [event for event in result.events if event.kind == "artifacts.load.failed"]
    assert len(failed_events) == 1
    assert failed_events[0].data["arguments"] == {"name": "missing.txt"}
    assert failed_events[0].data["error"]["kind"] == result.error.kind
    assert result.events[-1].kind == "run.completed"
    assert result.events[-1].data["error"]["kind"] == result.error.kind


@pytest.mark.asyncio
async def test_runtime_stream_reports_timeout_as_structured_completion_event(
    tmp_path: Path,
) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "timed-out", python=sys.executable)
        ) as session:
            result = await session.run(
                """
import time
time.sleep(10)
"late"
""",
                timeout=0.2,
            )
            assert session.is_running is False
            with pytest.raises(SessionClosedError):
                await session.run("5 * 5", timeout=10.0)

        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "fresh", python=sys.executable)
        ) as replacement:
            fresh = await replacement.run("5 * 5", timeout=10.0)

    assert result.status == "timeout"
    assert result.error.kind == "timeout"
    assert [event.kind for event in result.events] == ["run.started", "run.completed"]
    assert result.events[-1].data["error"]["kind"] == "timeout"
    assert fresh.status == "ok"
    assert fresh.value == 25


@pytest.mark.asyncio
async def test_early_stream_context_exit_cancels_and_retires_session(tmp_path: Path) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "early-close", python=sys.executable)
        ) as session:
            async with session.stream(
                "import time; print('started'); time.sleep(30)", timeout=60.0
            ) as stream:
                first = await anext(stream)
                assert first.kind in {"run.started", "stdout"}

            assert session.is_running is False
            with pytest.raises(SessionClosedError):
                await session.run("21 * 2", timeout=10.0)

    await runtime.close()


@pytest.mark.asyncio
async def test_raise_for_status_returns_none_on_success_and_preserves_full_result_on_failure(
    tmp_path: Path,
) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            ok = await session.run("6 * 7", timeout=10.0)
            assert ok.raise_for_status() is None

            failed = await session.run("1 / 0", timeout=10.0)
            with pytest.raises(RunError) as excinfo:
                failed.raise_for_status()

    assert excinfo.value.result is failed
    assert excinfo.value.result.status == "error"
    assert excinfo.value.kind == "execution"
    assert excinfo.value.message
    assert "ZeroDivisionError" in (excinfo.value.traceback or "")
    assert "ZeroDivisionError" in str(excinfo.value)
    assert [event.kind for event in excinfo.value.result.events] == ["run.started", "run.completed"]
