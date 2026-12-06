from __future__ import annotations

import asyncio
import sys
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from marionette import LocalPython, PythonToolProvider, Runtime, ToolConfig
from marionette.executors.remote import RemoteWorkerConnection
from marionette.executors.sprite import _SpriteConnection
from marionette.wire import decode_message, encode_message


@asynccontextmanager
async def paused_reply(tmp_path, monkeypatch):
    """Pause a real worker pipe after its reply header, while the guest finishes."""
    started = asyncio.Event()
    released = asyncio.Event()
    guest_finished = asyncio.Event()
    marker = tmp_path / "reply-started"
    armed = False

    def payload():
        nonlocal armed
        armed = True
        return b"x" * (256 * 1024)

    provider = PythonToolProvider(namespace="probe", functions={"payload": payload})
    async with Runtime(tools=ToolConfig.local([provider])) as runtime:
        async with runtime.session(executor=LocalPython(python=sys.executable)) as session:
            connection = session._connection
            writer = connection.process.stdin
            original_drain = writer.drain
            original_receive = connection.receive

            async def drain():
                nonlocal armed
                await original_drain()
                if armed:
                    armed = False
                    marker.touch()
                    started.set()
                    await released.wait()

            async def receive():
                packet = await original_receive()
                if decode_message(packet)["type"] == "exec.result":
                    guest_finished.set()
                return packet

            monkeypatch.setattr(writer, "drain", drain)
            monkeypatch.setattr(connection, "receive", receive)
            code = (
                "import asyncio\nfrom pathlib import Path\n"
                "pending = asyncio.create_task(tools.probe.payload())\n"
                f"while not Path({str(marker)!r}).exists():\n"
                "    await asyncio.sleep(0.001)\n42"
            )
            try:
                yield session, code, started, guest_finished, released
            finally:
                released.set()


@pytest.mark.asyncio
async def test_finished_guest_drains_started_reply_before_session_reuse(tmp_path, monkeypatch):
    async with paused_reply(tmp_path, monkeypatch) as (session, code, started, finished, release):
        run = asyncio.create_task(session.run(code, timeout=5))
        try:
            await asyncio.wait_for(started.wait(), 3)
            await asyncio.wait_for(finished.wait(), 3)
            done, _ = await asyncio.wait({run}, timeout=0.05)
            assert not done, "A completed run must not leave an unfinished reply frame"
            release.set()
            result = await asyncio.wait_for(run, 3)
            assert result.status == "ok" and result.value == 42
            following = await session.run("43", timeout=3)
            assert following.status == "ok" and following.value == 43
        finally:
            release.set()
            await session.close()
            await asyncio.gather(run, return_exceptions=True)


@pytest.mark.asyncio
async def test_execution_deadline_retires_a_stalled_reply(tmp_path, monkeypatch):
    async with paused_reply(tmp_path, monkeypatch) as (session, code, started, finished, _release):
        result = await asyncio.wait_for(session.run(code, timeout=0.5), 5)
        assert started.is_set() and finished.is_set()
        assert result.status == "timeout"
        assert not session.is_running


@pytest.mark.asyncio
async def test_cancelled_partial_frame_closes_native_connection(monkeypatch):
    connection = await LocalPython(python=sys.executable).open()
    started = asyncio.Event()
    writer = connection.process.stdin
    original_drain = writer.drain

    async def drain():
        await original_drain()
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(writer, "drain", drain)
    sending = asyncio.create_task(connection.send(encode_message({"type": "init", "id": "1"})))
    try:
        await asyncio.wait_for(started.wait(), 3)
        sending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(sending, 3)
        with pytest.raises(EOFError):
            await connection.send(encode_message({"type": "init", "id": "2"}))
        assert connection.process.returncode is not None
    finally:
        sending.cancel()
        await connection.close()
        await asyncio.gather(sending, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["remote", "sprite"])
async def test_cancelled_websocket_frame_disconnects_peer(backend, monkeypatch):
    received_header = asyncio.Event()
    disconnected = asyncio.Event()

    async def handler(websocket):
        await websocket.recv()
        received_header.set()
        await websocket.wait_closed()
        disconnected.set()

    async def destroy(_client, _name):
        # Cloud deletion is outside this local transport regression.
        pass

    monkeypatch.setattr("marionette.executors.sprite._destroy", destroy)
    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with connect(f"ws://127.0.0.1:{port}") as websocket:
            if backend == "remote":
                connection = RemoteWorkerConnection(websocket, asyncio.Lock())
            else:
                connection = _SpriteConnection(
                    SimpleNamespace(name="test", client=None), websocket, owns_client=False
                )
            original_send = websocket.send

            async def send(data):
                await original_send(data)
                await asyncio.Event().wait()

            monkeypatch.setattr(websocket, "send", send)
            sending = asyncio.create_task(connection.send(b"payload"))
            try:
                await asyncio.wait_for(received_header.wait(), 3)
                sending.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(sending, 3)
                await asyncio.wait_for(disconnected.wait(), 3)
                with pytest.raises(EOFError):
                    await connection.send(b"next packet")
            finally:
                sending.cancel()
                await connection.close()
                await asyncio.gather(sending, return_exceptions=True)


@pytest.mark.asyncio
async def test_repeated_close_cancellation_still_reaps_owned_environment(tmp_path, monkeypatch):
    owned = tmp_path / "worker"
    entered = asyncio.Event()
    release = asyncio.Event()
    async with Runtime() as runtime:
        session = await runtime.session(executor=LocalPython(venv_path=owned)).start()
        connection = session._connection
        original_close = connection.close

        async def close():
            entered.set()
            await release.wait()
            await original_close()

        monkeypatch.setattr(connection, "close", close)
        closing = asyncio.create_task(session.close())
        try:
            await asyncio.wait_for(entered.wait(), 3)
            for _ in range(3):
                closing.cancel()
                await asyncio.sleep(0)
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(closing, 3)
            assert connection.process.returncode is not None
            assert not owned.exists()
        finally:
            release.set()
            await original_close()
            await asyncio.gather(closing, return_exceptions=True)
