from __future__ import annotations

from pathlib import Path
import pytest

from marionette import CodeRuntime, FileStorage, LocalSubprocessExecutor, PythonToolProvider, Sandbox


def multiply(a: int, b: int) -> int:
    return a * b


@pytest.mark.asyncio
async def test_runtime_stream_emits_run_lifecycle_and_run_collects_events(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
    )

    async with runtime:
        events = [event async for event in runtime.stream("21 * 2", timeout=10.0)]
        result = await runtime.run("20 + 22", timeout=10.0)

    assert [event.kind for event in events] == ["run.started", "run.completed"]
    assert events[0].data["code"] == "21 * 2"
    assert events[1].data["status"] == "ok"
    assert events[1].data["value"] == 42
    assert result.status == "ok"
    assert result.value == 42
    assert [event.kind for event in result.events] == ["run.started", "run.completed"]


@pytest.mark.asyncio
async def test_runtime_stream_emits_output_events_and_run_aggregates_output(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
    )

    async with runtime:
        events = [
            event
            async for event in runtime.stream(
                '''
import sys
print("first")
print("problem", file=sys.stderr)
"done"
''',
                timeout=10.0,
            )
        ]
        result = await runtime.run(
            '''
import sys
print("collected")
print("warning", file=sys.stderr)
123
''',
            timeout=10.0,
        )

    assert [event.kind for event in events] == ["run.started", "stdout", "stderr", "run.completed"]
    assert events[1].data == {"text": "first\n"}
    assert events[2].data == {"text": "problem\n"}
    assert events[-1].data["value"] == "done"
    assert result.status == "ok"
    assert result.value == 123
    assert result.stdout == "collected\n"
    assert result.stderr == "warning\n"
    assert [event.kind for event in result.events] == ["run.started", "stdout", "stderr", "run.completed"]


@pytest.mark.asyncio
async def test_runtime_stream_emits_host_call_lifecycle_events(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
        storage=FileStorage(tmp_path / "storage", workspace_id="events", allow_runtime_deps=True),
        tools=[PythonToolProvider(namespace="math", functions={"multiply": multiply})],
    )

    async with runtime:
        events = [
            event
            async for event in runtime.stream(
                '''
product = await tools.math.multiply(a=6, b=7)
await artifacts.save("answer.txt", str(product))
await deps.list()
product
''',
                timeout=10.0,
            )
        ]

    host_events = [(event.kind, event.data) for event in events if event.kind.endswith((".started", ".completed"))]
    assert ("tools.call.started", {"target": "tools", "method": "call", "name": "math.multiply"}) in host_events
    assert ("tools.call.completed", {"target": "tools", "method": "call", "name": "math.multiply"}) in host_events
    assert ("artifacts.save.started", {"target": "artifacts", "method": "save", "name": "answer.txt"}) in host_events
    assert ("artifacts.save.completed", {"target": "artifacts", "method": "save", "name": "answer.txt"}) in host_events
    assert ("deps.list.started", {"target": "deps", "method": "list"}) in host_events
    assert ("deps.list.completed", {"target": "deps", "method": "list"}) in host_events
    assert events[-1].data["status"] == "ok"
    assert events[-1].data["value"] == 42


@pytest.mark.asyncio
async def test_runtime_stream_emits_failed_host_call_and_structured_execution_error(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
        storage=FileStorage(tmp_path / "storage", workspace_id="errors"),
    )

    async with runtime:
        result = await runtime.run('await artifacts.load("missing.txt")', timeout=10.0)

    assert result.status == "error"
    assert result.error.kind == "execution"
    failed_events = [event for event in result.events if event.kind == "artifacts.load.failed"]
    assert len(failed_events) == 1
    assert failed_events[0].data == {"target": "artifacts", "method": "load", "name": "missing.txt"}
    assert result.events[-1].kind == "run.completed"
    assert result.events[-1].data["error"]["kind"] == "execution"


@pytest.mark.asyncio
async def test_runtime_stream_reports_timeout_as_structured_completion_event(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=LocalSubprocessExecutor(workdir=tmp_path / "work", venv="none"),
        sandbox=Sandbox.locked(),
    )

    async with runtime:
        result = await runtime.run(
            '''
import time
time.sleep(10)
"late"
''',
            timeout=0.2,
        )
        recovered = await runtime.run("5 * 5", timeout=10.0)

    assert result.status == "timeout"
    assert result.error.kind == "timeout"
    assert [event.kind for event in result.events] == ["run.started", "run.completed"]
    assert result.events[-1].data["error"]["kind"] == "timeout"
    assert recovered.status == "ok"
    assert recovered.value == 25
