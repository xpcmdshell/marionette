from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

import pytest

from marionette import (
    CLICommand,
    CLIToolProvider,
    LocalPython,
    Runtime,
    SessionBusyError,
    SessionClosedError,
)


def test_session_requires_explicit_execution_boundary() -> None:
    runtime = Runtime()
    with pytest.raises(TypeError):
        runtime.session()
    with pytest.raises(TypeError):
        runtime.session(executor=None)


@pytest.mark.asyncio
async def test_runtime_and_session_lifecycle_are_explicit_and_idempotent(tmp_path: Path) -> None:
    runtime = Runtime()

    assert runtime.is_running is False
    await runtime.start()
    await runtime.start()
    session = runtime.session(
        executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
    )
    await session.start()
    await session.start()
    async with session:
        assert session.is_running is True
        first = await session.run("value = 42", timeout=10.0)
        second = await session.run("value", timeout=10.0)

    await runtime.close()
    await runtime.close()

    assert first.status == "ok"
    assert second.status == "ok"
    assert second.value == 42
    assert runtime.is_running is False
    with pytest.raises(SessionClosedError):
        await session.start()


@pytest.mark.asyncio
async def test_session_cancel_stops_running_code_and_allows_replacement_session(
    tmp_path: Path,
) -> None:
    runtime = Runtime()
    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "cancelled", python=sys.executable)
        ) as session:
            running = asyncio.create_task(
                session.run(
                    """
import time
time.sleep(30)
"late"
""",
                    timeout=60.0,
                )
            )
            await asyncio.sleep(0.2)
            await session.cancel()
            interrupted = await running

        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "replacement", python=sys.executable)
        ) as replacement:
            recovered = await replacement.run("6 * 7", timeout=10.0)

    assert interrupted.status == "interrupted"
    assert interrupted.error.kind == "interrupted"
    assert interrupted.events[-1].kind == "run.completed"
    assert interrupted.events[-1].data["error"]["kind"] == "interrupted"
    assert recovered.status == "ok"
    assert recovered.value == 42


@pytest.mark.asyncio
async def test_session_rejects_overlapping_executions_without_hidden_queue(tmp_path: Path) -> None:
    runtime = Runtime()
    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "overlap", python=sys.executable)
        ) as session:
            running = asyncio.create_task(
                session.run("import time; time.sleep(1); 42", timeout=10.0)
            )
            await asyncio.sleep(0.1)
            with pytest.raises(SessionBusyError):
                await session.run("21 * 2", timeout=10.0)
            completed = await running

    assert completed.status == "ok"
    assert completed.value == 42


@pytest.mark.asyncio
async def test_session_timeout_retires_session_and_requires_new_session(tmp_path: Path) -> None:
    runtime = Runtime()
    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "timed-out", python=sys.executable)
        ) as session:
            timed_out = await session.run("import time; time.sleep(10)", timeout=0.2)
            assert session.is_running is False
            with pytest.raises(SessionClosedError):
                await session.run("21 * 2", timeout=10.0)

        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "fresh", python=sys.executable)
        ) as replacement:
            fresh = await replacement.run("21 * 2", timeout=10.0)

    assert timed_out.status == "timeout"
    assert timed_out.error.kind == "timeout"
    assert fresh.status == "ok"
    assert fresh.value == 42


@pytest.mark.asyncio
async def test_runtime_context_closes_child_session_after_user_exception(tmp_path: Path) -> None:
    runtime = Runtime()
    session = None
    with pytest.raises(RuntimeError, match="boom"):
        async with runtime:
            session = runtime.session(
                executor=LocalPython(workdir=tmp_path / "exception", python=sys.executable)
            )
            await session.start()
            result = await session.run("value = 10", timeout=10.0)
            assert result.status == "ok"
            raise RuntimeError("boom")

    assert runtime.is_running is False
    with pytest.raises(SessionClosedError):
        await session.run("value")


@pytest.mark.asyncio
async def test_cancellation_terminates_the_active_host_cli_tool(tmp_path: Path) -> None:
    pid_file = tmp_path / "tool.pid"
    code = f"import os, time; from pathlib import Path; Path({str(pid_file)!r}).write_text(str(os.getpid())); time.sleep(30)"
    provider = CLIToolProvider(
        namespace="process",
        commands={
            "wait": CLICommand(argv=[sys.executable, "-c", code], parameters=()),
        },
    )
    async with Runtime(tools=[provider]) as runtime:
        async with runtime.session(executor=LocalPython(python=sys.executable)) as session:
            running = asyncio.create_task(session.run("await tools.process.wait()"))
            async with asyncio.timeout(10):
                while not pid_file.exists():
                    await asyncio.sleep(0.01)
            pid = int(pid_file.read_text())
            await session.cancel()
            interrupted = await running
            assert interrupted.status == "interrupted"
            with pytest.raises(ProcessLookupError):
                os.kill(pid, 0)
