from __future__ import annotations

import asyncio
import os
import sys
from contextlib import AsyncExitStack
from pathlib import Path
from tempfile import TemporaryFile

import pytest

from marionette import (
    CLICommand,
    CLIToolProvider,
    LocalPython,
    PythonToolProvider,
    Runtime,
    SessionBusyError,
    SessionClosedError,
    ToolConfig,
)
from marionette.executors.base import SubprocessWorkerConnection, WorkerConnection
from marionette.wire import encode_message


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
    async with Runtime(tools=ToolConfig.local([provider])) as runtime:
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


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("shutdown", "settles_late"),
    [
        ("close", False),
        ("close", True),
        ("cancel-start", False),
        ("cancel-start", True),
        ("cancel-executor", False),
    ],
)
async def test_startup_shutdown_reclaims_a_late_acquired_interpreter(
    tmp_path: Path, shutdown: str, settles_late: bool
) -> None:
    acquired, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    environment = tmp_path / "interpreter"

    class DelayedLocalPython(LocalPython):
        async def open(self, *, tools: ToolConfig | None = None) -> WorkerConnection:
            connection = await super().open(tools=tools)
            acquired.set()
            try:
                await release.wait()
                if shutdown == "cancel-executor":
                    raise asyncio.CancelledError
            except asyncio.CancelledError:
                # Provider cancellation may reclaim an accepted resource or
                # settle with a result that still needs an owner.
                cancelled.set()
                await release.wait()
                if not settles_late:
                    await connection.close()
                    raise
            return connection

    async with Runtime() as runtime:
        session = runtime.session(executor=DelayedLocalPython(venv_path=environment))
        starting = asyncio.create_task(session.start())
        try:
            async with asyncio.timeout(30):
                await acquired.wait()
                if shutdown == "close":
                    closing = asyncio.create_task(session.close())
                elif shutdown == "cancel-start":
                    starting.cancel()
                    closing = starting
                else:
                    release.set()
                    with pytest.raises(asyncio.CancelledError):
                        await starting
                    closing = None
                if closing is not None:
                    await cancelled.wait()
                    assert not closing.done()
                    release.set()
                if shutdown == "close":
                    await closing
                    with pytest.raises(SessionClosedError):
                        await starting
                elif shutdown == "cancel-start":
                    with pytest.raises(asyncio.CancelledError):
                        await starting
        finally:
            release.set()
            await asyncio.gather(starting, return_exceptions=True)
            await session.close()

        assert not environment.exists()
        assert not session.is_running
        with pytest.raises(SessionClosedError):
            await session.start()
        with pytest.raises(SessionClosedError):
            await session.run("42")


@pytest.mark.asyncio
@pytest.mark.parametrize("caller", ["sdk", "interpreter"])
@pytest.mark.parametrize(
    ("scope", "operation"), [("session", "close"), ("session", "cancel"), ("runtime", "close")]
)
async def test_host_cannot_await_its_own_shutdown_but_external_owner_can(
    tmp_path: Path, scope: str, operation: str, caller: str
) -> None:
    async def stop() -> None:
        owner = runtime if scope == "runtime" else session
        # Host integrations often forward calls through their own tasks.
        await asyncio.create_task(getattr(owner, operation)())

    provider = PythonToolProvider(namespace="control", functions={"stop": stop})
    async with Runtime(tools=ToolConfig.local([provider])) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path, python=sys.executable)
        ) as session:
            initialized = await session.run("saved = 41")
            initialized.raise_for_status()
            if caller == "sdk":
                with pytest.raises(RuntimeError):
                    await session.tools.call("control.stop")
            else:
                failed = await session.run("await tools.control.stop()", timeout=5)
                assert failed.status == "error"
            continued = await session.run("saved + 1", timeout=5)
            assert continued.status == "ok"
            assert continued.value == 42
    assert not runtime.is_running
    assert not session.is_running


@pytest.mark.asyncio
async def test_repeated_runtime_close_cancellation_finishes_host_and_provider_cleanup(
    tmp_path: Path,
) -> None:
    entered, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def wait() -> None:
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()

    with TemporaryFile() as resource:

        class ResourceProvider(PythonToolProvider):
            async def close(self) -> None:
                resource.close()

        provider = ResourceProvider(namespace="control", functions={"wait": wait})
        async with Runtime(tools=ToolConfig.local([provider])) as runtime:
            session = runtime.session(executor=LocalPython(workdir=tmp_path, python=sys.executable))
            await session.start()
            running = asyncio.create_task(session.run("await tools.control.wait()", timeout=30))
            try:
                async with asyncio.timeout(10):
                    await entered.wait()
                    closing = asyncio.create_task(runtime.close())
                    await cleaning.wait()
                    closing.cancel()
                    await asyncio.sleep(0)
                    closing.cancel()
                    await asyncio.sleep(0)
                    assert not closing.done()
                    release.set()
                    with pytest.raises(asyncio.CancelledError):
                        await closing
                    interrupted = await running
            finally:
                release.set()
                await session.close()
                await asyncio.gather(running, return_exceptions=True)

            assert interrupted.status == "interrupted"
            assert resource.closed
            assert not session.is_running
            assert not runtime.is_running
            await runtime.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("active", "cleanup_failure"), [(False, False), (True, False), (False, True)]
)
async def test_decode_failure_reclaims_worker_without_waiting_for_owner_close(
    active: bool, cleanup_failure: bool
) -> None:
    # A real pipe peer sends valid framing with an invalid payload. The transport
    # cannot detect this fault because only Session interprets MessagePack.
    peer = r"""
import struct
import sys
import time
from marionette.wire import decode_message, encode_message, frame_header

def receive():
    magic, size = struct.unpack(">4sQ", sys.stdin.buffer.read(12))
    assert magic == b"MRN\x01"
    return decode_message(sys.stdin.buffer.read(size))

init = receive()
ready = encode_message({"type": "ready", "id": init["id"]})
sys.stdout.buffer.write(frame_header(len(ready)) + ready)
sys.stdout.buffer.flush()
receive()
sys.stdout.buffer.write(frame_header(1) + b"\xc1")
sys.stdout.buffer.flush()
time.sleep(30)
"""

    class Connection(SubprocessWorkerConnection):
        reported_cleanup_failure = False

        async def close(self) -> None:
            await super().close()
            if cleanup_failure and not self.reported_cleanup_failure:
                self.reported_cleanup_failure = True
                raise RuntimeError("simulated cleanup failure")

    class Executor:
        tool_host = "application"
        startup_timeout = 10.0

        async def open(self, *, tools: ToolConfig | None = None) -> WorkerConnection:
            if tools is not None:
                raise ValueError("application tools belong to Runtime")
            self.process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-u",
                "-c",
                peer,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=os.name != "nt",
            )
            self.connection = Connection(self.process)
            return self.connection

        def capabilities(self) -> dict[str, str]:
            return {"executor": "corrupt-pipe-peer"}

    executor = Executor()
    async with Runtime() as runtime:
        session = runtime.session(executor=executor)
        try:
            await session.start()
            if active:
                result = await session.run("42", timeout=10)
                assert result.status == "error"
                assert result.error is not None
                assert result.error.kind == "DecodeError"
            else:
                await executor.connection.send(encode_message({"type": "trigger", "id": "fault"}))
            # The peer otherwise sleeps for 30 seconds. Automatic reclamation,
            # not the finally block below, must stop it.
            await asyncio.wait_for(executor.process.wait(), timeout=5)
            assert not session.is_running
            if cleanup_failure:
                with pytest.raises(RuntimeError, match="simulated cleanup failure"):
                    await session.close()
        finally:
            if cleanup_failure:
                with pytest.raises(RuntimeError, match="simulated cleanup failure"):
                    await session.close()
            else:
                await session.close()


@pytest.mark.asyncio
async def test_local_tool_calls_belong_to_sessions_but_provider_lifetime_belongs_to_runtime(
    tmp_path: Path,
) -> None:
    entered, cleaning, release, cleaned = (asyncio.Event() for _ in range(4))
    resource = tmp_path / "provider-resource"
    observed: list[tuple[str, str, str]] = []

    async def wait_for_close() -> None:
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()
            cleaned.set()

    def echo(value: int) -> int:
        return value

    class ResourceProvider(PythonToolProvider):
        async def specs(self):
            resource.touch(exist_ok=False)
            await asyncio.sleep(0)
            return await super().specs()

        async def close(self) -> None:
            resource.unlink()

    async def observe(request, context, call_next):
        observed.append((request.name, context.caller, context.session_id))
        return await call_next(request, context)

    provider = ResourceProvider(
        namespace="control", functions={"wait": wait_for_close, "echo": echo}
    )
    async with Runtime(tools=ToolConfig.local([provider], middleware=[observe])) as runtime:
        assert not resource.exists()
        async with AsyncExitStack() as sessions:
            first, second = await asyncio.gather(
                sessions.enter_async_context(
                    runtime.session(executor=LocalPython(python=sys.executable))
                ),
                sessions.enter_async_context(
                    runtime.session(executor=LocalPython(python=sys.executable))
                ),
            )
            assert resource.exists()
            with pytest.raises(ValueError):
                await runtime.call(
                    "tools", "call", {"name": "control.echo", "arguments": {"value": 0}}
                )
            pending = asyncio.create_task(first.tools.call("control.wait"))
            closing = None
            try:
                async with asyncio.timeout(10):
                    await entered.wait()
                    closing = asyncio.create_task(first.close())
                    await cleaning.wait()
                    assert not closing.done()
                    release.set()
                    await closing
                    with pytest.raises(SessionClosedError):
                        await pending
                assert cleaned.is_set()
                assert resource.exists()
                with pytest.raises(SessionClosedError):
                    await first.tools.call("control.echo", {"value": 0})
                assert await second.tools.call("control.echo", {"value": 42}) == 42
                recovered = await second.run("await tools.control.echo(value=43)")
                recovered.raise_for_status()
                assert recovered.value == 43
                assert observed == [
                    ("control.wait", "sdk", first.id),
                    ("control.echo", "sdk", second.id),
                    ("control.echo", "interpreter", second.id),
                ]
            finally:
                release.set()
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
                if closing is not None:
                    await closing
        assert resource.exists()
    assert not resource.exists()


@pytest.mark.asyncio
async def test_lazy_provider_discovery_obeys_session_startup_deadline(tmp_path: Path) -> None:
    entered, closed = asyncio.Event(), asyncio.Event()

    class BlockedProvider(PythonToolProvider):
        async def specs(self):
            entered.set()
            await asyncio.Event().wait()
            return await super().specs()

        async def close(self) -> None:
            closed.set()

    provider = BlockedProvider(namespace="blocked", functions={"echo": lambda: "unused"})
    workdir = tmp_path / "worker"
    async with asyncio.timeout(5):
        async with Runtime(tools=ToolConfig.local([provider])) as runtime:
            assert not entered.is_set()
            with pytest.raises(TimeoutError):
                async with runtime.session(
                    executor=LocalPython(
                        workdir=workdir, python=sys.executable, startup_timeout=0.05
                    )
                ):
                    pytest.fail("an undiscovered provider allowed interpreter startup")
            assert entered.is_set()
            assert not workdir.exists()
    assert closed.is_set()


@pytest.mark.asyncio
async def test_concurrent_session_starts_overlap_without_serializing_on_runtime_lock(
    tmp_path: Path,
) -> None:
    both_entered = asyncio.Event()
    entered = 0

    class BarrierLocalPython(LocalPython):
        async def open(self, *, tools: ToolConfig | None = None) -> WorkerConnection:
            nonlocal entered
            entered += 1
            if entered == 2:
                both_entered.set()
            await asyncio.wait_for(both_entered.wait(), timeout=5)
            return await super().open(tools=tools)

    executor = BarrierLocalPython(workdir=tmp_path, python=sys.executable)
    async with Runtime() as runtime:
        async with AsyncExitStack() as sessions:
            first, second = await asyncio.gather(
                sessions.enter_async_context(runtime.session(executor=executor)),
                sessions.enter_async_context(runtime.session(executor=executor)),
            )
            r1 = await first.run("20 + 1")
            r2 = await second.run("40 + 2")
            r1.raise_for_status()
            r2.raise_for_status()
            assert (r1.value, r2.value) == (21, 42)


@pytest.mark.asyncio
async def test_runtime_close_cancels_in_flight_session_startup_and_reclaims_connection(
    tmp_path: Path,
) -> None:
    acquired = asyncio.Event()
    release = asyncio.Event()
    closed = asyncio.Event()

    class TrackedConnection:
        def __init__(self, inner: WorkerConnection) -> None:
            self._inner = inner

        async def send(self, packet: bytes) -> None:
            await self._inner.send(packet)

        async def receive(self) -> bytes:
            return await self._inner.receive()

        async def close(self) -> None:
            try:
                await self._inner.close()
            finally:
                closed.set()

    class BlockingLocalPython(LocalPython):
        async def open(self, *, tools: ToolConfig | None = None) -> WorkerConnection:
            connection = TrackedConnection(await super().open(tools=tools))
            acquired.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                return connection
            return connection

    runtime = Runtime()
    await runtime.start()
    session = runtime.session(executor=BlockingLocalPython(workdir=tmp_path, python=sys.executable))
    starting = asyncio.create_task(session.start())
    try:
        async with asyncio.timeout(5):
            await acquired.wait()
            await runtime.close()
            with pytest.raises(SessionClosedError):
                await starting
        assert closed.is_set()
    finally:
        release.set()
        starting.cancel()
        await asyncio.gather(starting, return_exceptions=True)
        await runtime.close()
