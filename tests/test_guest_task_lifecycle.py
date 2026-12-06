from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

from marionette import (
    Executor,
    LocalPython,
    PythonToolProvider,
    Runtime,
    SessionClosedError,
    ToolConfig,
)


@pytest.mark.asyncio
async def test_detached_task_cleanup_captures_output_and_awaits_artifact_write(
    interpreter_executor: Executor,
) -> None:
    async with Runtime() as runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            result = await session.run(
                """
import asyncio
import sys
started = asyncio.Event()

async def background():
    try:
        started.set()
        await asyncio.Event().wait()
    finally:
        print("background finalized")
        print("cleanup diagnostic", file=sys.stderr)
        await artifacts.save("cleanup.json", {"finished": True})

background_task = asyncio.create_task(background())
await started.wait()
42
""",
                timeout=15,
            )
            assert result.status == "ok", result.error
            assert result.value == 42
            assert result.stdout == "background finalized\n"
            assert result.stderr == "cleanup diagnostic\n"
            recovered = await session.run(
                '{"cancelled": background_task.cancelled(), "artifact": await artifacts.load("cleanup.json")}',
                timeout=15,
            )
            assert recovered.status == "ok", recovered.error
            assert recovered.value == {
                "cancelled": True,
                "artifact": {"finished": True},
            }


@pytest.mark.asyncio
async def test_tasks_spawned_during_cleanup_cannot_escape_into_next_execution(
    interpreter_executor: Executor,
) -> None:
    async with Runtime() as runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            result = await session.run(
                """
import asyncio
started = asyncio.Event()
child_started = asyncio.Event()

async def child():
    try:
        child_started.set()
        await asyncio.Event().wait()
    finally:
        await artifacts.save("child-cleanup.json", {"finished": True})

async def background():
    global child_task
    try:
        started.set()
        await asyncio.Event().wait()
    finally:
        child_task = asyncio.create_task(child())
        await child_started.wait()

background_task = asyncio.create_task(background())
await started.wait()
42
""",
                timeout=15,
            )
            assert result.status == "ok", result.error
            recovered = await session.run(
                '{"cancelled": child_task.cancelled(), "artifact": await artifacts.load("child-cleanup.json")}',
                timeout=15,
            )
            assert recovered.status == "ok", recovered.error
            assert recovered.value == {
                "cancelled": True,
                "artifact": {"finished": True},
            }


@pytest.mark.asyncio
@pytest.mark.parametrize("after_cancel", ["await asyncio.sleep(0)", "42"], ids=["await", "return"])
async def test_guest_self_cancellation_reports_error_without_losing_interpreter(
    interpreter_executor: Executor,
    after_cancel: str,
) -> None:
    async with Runtime() as runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            cancelled = await session.run(
                f"""
import asyncio
retained = 41
asyncio.current_task().cancel()
{after_cancel}
""",
                timeout=15,
            )
            assert cancelled.status == "error", cancelled
            assert cancelled.error is not None
            assert cancelled.error.kind == "execution"
            assert "CancelledError" in (cancelled.error.traceback or cancelled.error.message)
            recovered = await session.run(
                '{"value": retained + 1, "cancelling": asyncio.current_task().cancelling()}',
                timeout=15,
            )
            assert recovered.status == "ok", recovered.error
            assert recovered.value == {"value": 42, "cancelling": 0}


@pytest.mark.asyncio
async def test_host_can_stop_guest_stuck_in_async_cleanup(
    interpreter_executor: Executor,
) -> None:
    cleaning_up = asyncio.Event()

    async def cleanup_started() -> None:
        cleaning_up.set()

    provider = PythonToolProvider(
        namespace="control", functions={"cleanup_started": cleanup_started}
    )
    async with Runtime(tools=ToolConfig.local([provider])) as runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            running = asyncio.create_task(
                session.run(
                    """
import asyncio
started = asyncio.Event()

async def background():
    try:
        started.set()
        await asyncio.Event().wait()
    finally:
        await tools.control.cleanup_started()
        await asyncio.Event().wait()

asyncio.create_task(background())
await started.wait()
""",
                    timeout=15,
                )
            )
            async with asyncio.timeout(10):
                await cleaning_up.wait()
                await session.cancel()
                interrupted = await running
            assert interrupted.status == "interrupted"
            with pytest.raises(SessionClosedError):
                await session.run("42")

        async with runtime.session(executor=interpreter_executor) as replacement:
            recovered = await replacement.run("6 * 7", timeout=15)
            assert recovered.status == "ok", recovered.error
            assert recovered.value == 42


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fatal_statement",
    ["raise SystemExit", "raise KeyboardInterrupt", "raise GeneratorExit"],
    ids=["system-exit", "keyboard-interrupt", "generator-exit"],
)
async def test_uncaught_fatal_exit_retires_native_session_and_runtime_recovers(
    tmp_path: Path, fatal_statement: str
) -> None:
    async with Runtime() as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "fatal", python=sys.executable)
        ) as session:
            async with asyncio.timeout(10):
                fatal = await session.run(fatal_statement, timeout=8)

            assert fatal.status == "error"
            assert fatal.error is not None
            assert session.is_running is False
            with pytest.raises(SessionClosedError):
                await session.run("42")

        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "replacement", python=sys.executable)
        ) as replacement:
            recovered = await replacement.run("6 * 7", timeout=10)
            assert recovered.status == "ok", recovered.error
            assert recovered.value == 42


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fatal_statement",
    ["raise SystemExit", "raise GeneratorExit"],
    ids=["system-exit", "generator-exit"],
)
async def test_fatal_exit_from_task_cleanup_retires_native_session(
    tmp_path: Path, fatal_statement: str
) -> None:
    async with Runtime() as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "cleanup-fatal", python=sys.executable)
        ) as session:
            async with asyncio.timeout(10):
                fatal = await session.run(
                    f"""
import asyncio
started = asyncio.Event()

async def background():
    try:
        started.set()
        await asyncio.Event().wait()
    finally:
        {fatal_statement}

asyncio.create_task(background())
await started.wait()
42
""",
                    timeout=8,
                )

            assert fatal.status == "error"
            assert fatal.error is not None
            assert session.is_running is False
            with pytest.raises(SessionClosedError):
                await session.run("42")

        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "cleanup-replacement", python=sys.executable)
        ) as replacement:
            recovered = await replacement.run("6 * 7", timeout=10)
            assert recovered.status == "ok", recovered.error
            assert recovered.value == 42
