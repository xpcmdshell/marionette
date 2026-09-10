from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from marionette.executors.microsandbox import _MicrosandboxConnection
from marionette.executors.remote import RemoteError
from marionette.wire import CHUNK_BYTES, FrameDecoder, frame_header


def _event(event_type: str, *, data: bytes = b"", code: int | None = None) -> Any:
    return SimpleNamespace(event_type=event_type, data=data, code=code)


class _Execution:
    def __init__(self, events: tuple[Any, ...] = ()) -> None:
        self.events: asyncio.Queue[Any] = asyncio.Queue()
        for event in events:
            self.events.put_nowait(event)
        self.recv_started = asyncio.Event()
        self.kills = 0

    def recv(self) -> asyncio.Future[Any]:
        async def receive() -> Any:
            self.recv_started.set()
            return await self.events.get()

        return asyncio.ensure_future(receive())

    def kill(self) -> asyncio.Future[None]:
        async def kill() -> None:
            self.kills += 1

        return asyncio.ensure_future(kill())


class _Sink:
    def __init__(self) -> None:
        self.writes: list[bytes] = []
        self.write_started = asyncio.Event()
        self.allow_write = asyncio.Event()
        self.allow_write.set()
        self.close_started = asyncio.Event()
        self.closed = 0

    def write(self, data: bytes) -> asyncio.Future[None]:
        async def write() -> None:
            self.write_started.set()
            await self.allow_write.wait()
            self.writes.append(bytes(data))
            await asyncio.sleep(0)

        return asyncio.ensure_future(write())

    def close(self) -> asyncio.Future[None]:
        async def close() -> None:
            self.close_started.set()
            self.closed += 1

        return asyncio.ensure_future(close())


class _Sandbox:
    def __init__(self, *, destroy_error: Exception | None = None) -> None:
        self.destroy_started = asyncio.Event()
        self.allow_destroy = asyncio.Event()
        self.allow_destroy.set()
        self.destroy_calls = 0
        self.destroy_error = destroy_error

    def destroy(self, *, force: bool = False) -> asyncio.Future[None]:
        async def destroy() -> None:
            assert force
            self.destroy_calls += 1
            self.destroy_started.set()
            await self.allow_destroy.wait()
            if self.destroy_error is not None:
                raise self.destroy_error

        return asyncio.ensure_future(destroy())


def _connection(
    *,
    events: tuple[Any, ...] = (),
    sink: _Sink | None = None,
    sandbox: _Sandbox | None = None,
) -> tuple[_MicrosandboxConnection, _Execution, _Sink, _Sandbox]:
    execution = _Execution(events)
    sink = sink or _Sink()
    sandbox = sandbox or _Sandbox()
    return _MicrosandboxConnection(sandbox, execution, sink), execution, sink, sandbox


def _packets(stream: bytes) -> list[bytes]:
    decoder = FrameDecoder()
    decoder.feed(stream)
    packets: list[bytes] = []
    while (packet := decoder.pop()) is not None:
        packets.append(packet)
    assert b"".join(frame_header(len(packet)) + packet for packet in packets) == stream
    return packets


@pytest.mark.asyncio
async def test_receive_preserves_opaque_fragmented_and_coalesced_packets_with_stderr() -> None:
    first = b"\x81\xa7payload\xc4\x03\x00\xff\x01"
    second = b"\x93\x00\xc1\xff"
    stream = frame_header(len(first)) + first + frame_header(len(second)) + second
    split = len(frame_header(len(first)) + first) + 3
    connection, _, _, _ = _connection(
        events=(
            _event("started"),
            _event("stdout", data=stream[:5]),
            _event("stderr", data=b"unrelated diagnostic"),
            _event("stdout", data=stream[5:split]),
            _event("stderr", data=b"still unrelated"),
            _event("stdout", data=stream[split:]),
        )
    )

    assert await connection.receive() == first
    assert await connection.receive() == second
    await connection.close()


@pytest.mark.asyncio
async def test_concurrent_large_sends_keep_each_frame_contiguous() -> None:
    connection, _, sink, _ = _connection()
    packets = [
        index.to_bytes(1, "big") + bytes([255 - index]) * (CHUNK_BYTES * 2 + index)
        for index in range(3)
    ]

    await asyncio.gather(*(connection.send(packet) for packet in packets))

    assert sorted(_packets(b"".join(sink.writes))) == sorted(packets)
    assert all(len(chunk) <= CHUNK_BYTES for chunk in sink.writes)
    await connection.close()


@pytest.mark.asyncio
async def test_cancelling_before_send_lock_does_not_disrupt_active_send() -> None:
    sink = _Sink()
    sink.allow_write.clear()
    connection, _, _, _ = _connection(sink=sink)
    first = asyncio.create_task(connection.send(b"first"))
    await sink.write_started.wait()
    waiting = asyncio.create_task(connection.send(b"second"))
    await asyncio.sleep(0)

    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    sink.allow_write.set()
    await first

    assert _packets(b"".join(sink.writes)) == [b"first"]
    await connection.close()


@pytest.mark.asyncio
async def test_cancelling_an_in_progress_write_retires_connection_before_propagating() -> None:
    sink = _Sink()
    sink.allow_write.clear()
    connection, _, _, sandbox = _connection(sink=sink)
    sandbox.allow_destroy.clear()
    sending = asyncio.create_task(connection.send(b"interrupted"))
    await sink.write_started.wait()

    sending.cancel()
    try:
        await asyncio.wait_for(sandbox.destroy_started.wait(), timeout=1)
        assert not sending.done()
        # Destruction must start while the SDK write is still blocked. Releasing
        # that write here would hide a shutdown dependency on the broken stream.
        sandbox.allow_destroy.set()
        with pytest.raises(asyncio.CancelledError):
            await sending
        with pytest.raises(EOFError):
            await connection.send(b"must not replay")
    finally:
        sandbox.allow_destroy.set()
        sink.allow_write.set()
        sending.cancel()
        await asyncio.gather(sending, return_exceptions=True)
    assert sandbox.destroy_calls == 1


@pytest.mark.asyncio
async def test_close_does_not_wait_for_blocked_send_or_receive() -> None:
    sink = _Sink()
    sink.allow_write.clear()
    connection, execution, _, sandbox = _connection(sink=sink)
    sending = asyncio.create_task(connection.send(b"blocked"))
    receiving = asyncio.create_task(connection.receive())
    await sink.write_started.wait()
    await execution.recv_started.wait()

    await asyncio.wait_for(connection.close(), 1)

    assert sandbox.destroy_calls == 1
    sending.cancel()
    receiving.cancel()
    sink.allow_write.set()
    await asyncio.gather(sending, receiving, return_exceptions=True)


@pytest.mark.asyncio
async def test_repeated_close_survives_caller_cancellation_and_runs_cleanup_once() -> None:
    sandbox = _Sandbox()
    sandbox.allow_destroy.clear()
    connection, _, _, _ = _connection(sandbox=sandbox)
    first = asyncio.create_task(connection.close())
    await sandbox.destroy_started.wait()

    first.cancel()
    await asyncio.sleep(0)
    assert not first.done()
    second = asyncio.create_task(connection.close())
    sandbox.allow_destroy.set()

    with pytest.raises(asyncio.CancelledError):
        await first
    await second
    assert sandbox.destroy_calls == 1


@pytest.mark.asyncio
async def test_cleanup_failure_is_observable_to_every_close_caller(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("marionette.executors.microsandbox._sdk", lambda: SimpleNamespace())
    sandbox = _Sandbox(destroy_error=RuntimeError("destroy rejected"))
    connection, _, _, _ = _connection(sandbox=sandbox)

    for _ in range(2):
        with pytest.raises(Exception) as raised:
            await connection.close()
        assert isinstance(raised.value.__cause__ or raised.value, RuntimeError)
    assert sandbox.destroy_calls == 1


@pytest.mark.asyncio
async def test_failed_and_delayed_stdin_error_are_terminal_with_bounded_stderr_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("marionette.executors.microsandbox._STDERR_BYTES", 24)
    for terminal in (
        _event("failed", data=b"exec could not start"),
        _event("stdin_error", data=b"worker stopped reading"),
    ):
        connection, _, _, _ = _connection(
            events=(
                _event("stderr", data=b"discarded-prefix:" + b"x" * 32 + b"diagnostic-marker"),
                terminal,
            )
        )
        if terminal.event_type == "stdin_error":
            await connection.send(b"write completed before the delayed error")

        with pytest.raises((EOFError, RemoteError)) as raised:
            await connection.receive()
        diagnostic = str(raised.value)
        assert "diagnostic-marker" in diagnostic
        assert "discarded-prefix" not in diagnostic
        await connection.close()


@pytest.mark.asyncio
async def test_exit_zero_and_clean_event_eof_are_still_terminal() -> None:
    for terminal in (_event("exited", code=0), None):
        connection, _, _, _ = _connection(events=(terminal,))
        with pytest.raises((EOFError, RemoteError)):
            await connection.receive()
        await connection.close()


@pytest.mark.asyncio
async def test_partial_frame_eof_reports_buffered_context_and_stderr() -> None:
    declared_size = 901
    partial = frame_header(declared_size) + b"partial"
    connection, _, _, _ = _connection(
        events=(
            _event("stderr", data=b"partial-eof-marker"),
            _event("stdout", data=partial),
            None,
        )
    )

    with pytest.raises((EOFError, RemoteError)) as raised:
        await connection.receive()
    diagnostic = str(raised.value)
    assert "partial-eof-marker" in diagnostic
    assert "incomplete" in diagnostic
    await connection.close()
