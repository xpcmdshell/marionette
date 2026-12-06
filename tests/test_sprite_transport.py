from __future__ import annotations

import asyncio
import io
import json
import tarfile
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import httpx
import pytest
from websockets.asyncio.server import ServerConnection, serve

from marionette import ToolConfig
from marionette.executors.remote import RemoteError
from marionette.executors.sprite import SpritePython, _connect, _prepare, _SpriteConnection
from marionette.wire import FrameDecoder, frame_header

sprites = pytest.importorskip("sprites")


@asynccontextmanager
async def _sprite_connection(
    handler: Callable[[ServerConnection], Awaitable[None]],
) -> AsyncIterator[_SpriteConnection]:
    async with serve(handler, "127.0.0.1", 0, max_size=32769) as server:
        port = server.sockets[0].getsockname()[1]
        client = sprites.SpritesClient(token="test", base_url=f"http://127.0.0.1:{port}")
        websocket = None
        try:
            sprite = client.sprite("test")
            websocket = await _connect(sprite, timeout=5)
            async with asyncio.timeout(30):
                yield _SpriteConnection(sprite, websocket, owns_client=False)
        finally:
            if websocket is not None:
                await websocket.close()
            client.close()


def _framed_packet(packet: bytes) -> bytes:
    return frame_header(len(packet)) + packet


async def _receive_packet(websocket: ServerConnection, decoder: FrameDecoder) -> bytes:
    while True:
        packet = decoder.pop()
        if packet is not None:
            return packet
        chunk = await websocket.recv()
        assert isinstance(chunk, bytes)
        assert chunk[:1] == b"\x00"
        decoder.feed(chunk[1:])


@pytest.mark.asyncio
async def test_receive_reassembles_fragmented_and_coalesced_packets_across_channels() -> None:
    first = b"\x81\xa7payload\xc4\x03\x00\xff\x01"
    second = b"\x93\x00\xc1\xff"
    stream = _framed_packet(first) + _framed_packet(second)
    split = len(_framed_packet(first)) + 3

    async def handler(websocket: ServerConnection) -> None:
        await websocket.send(b"\x02worker diagnostic")
        await websocket.send(json.dumps({"type": "debug", "message": "starting"}))
        await websocket.send(b"\x01" + stream[:split])
        await websocket.send(json.dumps({"type": "session_info", "id": "session-test"}))
        await websocket.send([b"\x01" + stream[split : split + 5], stream[split + 5 :]])
        await websocket.wait_closed()

    async with _sprite_connection(handler) as connection:
        assert await connection.receive() == first
        assert await connection.receive() == second


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "message",
    [
        {"type": "error", "error": "sandbox allocation failed"},
        {"type": "error"},
    ],
)
async def test_provider_error_control_message_fails_with_sprite_context(
    message: dict[str, str],
) -> None:
    async def handler(websocket: ServerConnection) -> None:
        await websocket.send(json.dumps(message))
        await websocket.wait_closed()

    async with _sprite_connection(handler) as connection:
        with pytest.raises(RemoteError) as error:
            await asyncio.wait_for(connection.receive(), 1)
        assert "test" in str(error.value)
        if "error" in message:
            assert message["error"] in str(error.value)


@pytest.mark.asyncio
async def test_send_chunks_large_packet_without_losing_bytes() -> None:
    packet = bytes(range(256)) * 400
    accepted = b"\xc1accepted\x00"

    async def handler(websocket: ServerConnection) -> None:
        decoder = FrameDecoder()
        assert await _receive_packet(websocket, decoder) == packet
        await websocket.send(b"\x01" + _framed_packet(accepted))
        await websocket.wait_closed()

    async with _sprite_connection(handler) as connection:
        await connection.send(packet)
        assert await connection.receive() == accepted


@pytest.mark.asyncio
async def test_large_binary_roundtrip_preserves_connection_for_next_packet() -> None:
    packets = [
        bytes(range(256)) * (13 * 4096),
        b"\x00next packet\xff",
    ]

    async def handler(websocket: ServerConnection) -> None:
        decoder = FrameDecoder()
        for expected in packets:
            packet = await _receive_packet(websocket, decoder)
            assert packet == expected
            response = _framed_packet(packet)
            for offset in range(0, len(response), 32768):
                await websocket.send(b"\x01" + response[offset : offset + 32768])
        await websocket.wait_closed()

    async with _sprite_connection(handler) as connection:
        for packet in packets:
            await connection.send(packet)
            assert await connection.receive() == packet


@pytest.mark.asyncio
async def test_concurrent_large_sends_preserve_packet_boundaries() -> None:
    packets = [
        index.to_bytes(1, "big") + bytes([255 - index]) * (2 * 1024 * 1024) for index in range(3)
    ]
    accepted = b"accepted"

    async def handler(websocket: ServerConnection) -> None:
        decoder = FrameDecoder()
        received = [await _receive_packet(websocket, decoder) for _ in packets]
        assert sorted(received) == sorted(packets)
        await websocket.send(b"\x01" + _framed_packet(accepted))
        await websocket.wait_closed()

    async with _sprite_connection(handler) as connection:
        await asyncio.gather(*(connection.send(packet) for packet in packets))
        assert await connection.receive() == accepted


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["malformed", "disconnect", "exit"])
async def test_invalid_or_abnormal_worker_termination_never_returns_packet(failure: str) -> None:
    async def handler(websocket: ServerConnection) -> None:
        if failure == "malformed":
            await websocket.send(b"\x01not-a-worker-frame")
            await websocket.wait_closed()
        elif failure == "disconnect":
            await websocket.close(code=1011, reason="worker crashed")
        else:
            await websocket.send(b"\x03\x07")
            await websocket.wait_closed()

    expected = RemoteError if failure == "malformed" else EOFError
    async with _sprite_connection(handler) as connection:
        with pytest.raises(expected):
            await connection.receive()


@pytest.mark.asyncio
async def test_setup_and_tool_secrets_are_uploaded_privately_not_encoded_in_exec_urls(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    urls: list[str] = []
    uploads: list[bytes] = []
    token = "provider-token-private"
    env_secret = "explicit-env-private"
    setup_secret = "setup-argument-private"
    caller_secret = "caller-env-private"
    tool_secret = "tool-argument-private"
    definitions = tmp_path / "tools"
    definitions.mkdir()
    (definitions / "private.json").write_text(
        json.dumps(
            {
                "name": "private",
                "type": "cli",
                "command": "python",
                "args": ["-c", "import sys", tool_secret],
            }
        )
    )
    monkeypatch.setenv("MARIONETTE_SPRITE_CALLER_SECRET", caller_secret)

    def upload(request: httpx.Request) -> httpx.Response:
        urls.append(str(request.url))
        assert request.url.path.endswith("/fs/write")
        assert request.url.params["mode"] == "0600"
        assert request.headers["Authorization"] == f"Bearer {token}"
        uploads.append(request.content)
        return httpx.Response(200)

    async def handler(websocket: ServerConnection) -> None:
        urls.append(websocket.request.path)
        assert websocket.request.headers["Authorization"] == f"Bearer {token}"
        await websocket.send(b"\x03\x00")
        await websocket.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        with sprites.SpritesClient(token=token, base_url=f"http://127.0.0.1:{port}") as client:
            client._client.close()
            client._client = httpx.Client(transport=httpx.MockTransport(upload))
            sprite = client.sprite("private-setup")
            executor = SpritePython(
                client=client,
                env={"EXPLICIT_SECRET": env_secret},
                setup_commands=[["python", "-c", "import sys", setup_secret]],
            )
            deadline = asyncio.get_running_loop().time() + 30
            await _prepare(sprite, deadline, executor, ToolConfig.directory(definitions))
            websocket = await _connect(sprite, timeout=5)
            await websocket.close()

    for url in urls:
        decoded = unquote(url)
        assert all(
            secret not in decoded
            for secret in (token, env_secret, setup_secret, caller_secret, tool_secret)
        )
        assert "env" not in parse_qs(urlsplit(url).query)
    assert any(urlsplit(url).path.endswith("/exec") for url in urls)
    with tarfile.open(fileobj=io.BytesIO(uploads[0])) as archive:
        configs = {}
        for name in ("bootstrap.json", "tool-host.json"):
            assert archive.getmember(name).mode == 0o600
            source = archive.extractfile(name)
            assert source is not None
            configs[name] = json.load(source)
        assert configs["bootstrap.json"]["setup_commands"][-1][-1] == setup_secret
        assert configs["bootstrap.json"]["env"] == {"EXPLICIT_SECRET": env_secret}
        assert configs["tool-host.json"]["env"] == {"EXPLICIT_SECRET": env_secret}
        definition = archive.extractfile("tool-definitions/0/private.json")
        assert definition is not None
        assert json.load(definition)["args"][-1] == tool_secret
        assert caller_secret.encode() not in uploads[0]
        assert token.encode() not in uploads[0]
