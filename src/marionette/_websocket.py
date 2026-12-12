"""Length-delimited packets shared by hosted sessions and opaque worker relays."""

from collections.abc import Awaitable, Callable

from marionette.wire import CHUNK_BYTES, DecodeError, FrameDecoder, frame_header


async def send_packet(send: Callable[[bytes], Awaitable[None]], packet: bytes) -> None:
    """The caller serializes sends and closes the connection on an interrupted frame."""
    await send(frame_header(len(packet)))
    for offset in range(0, len(packet), CHUNK_BYTES):
        await send(packet[offset : offset + CHUNK_BYTES])


async def receive_packet(
    receive: Callable[[], Awaitable[str | bytes]], decoder: FrameDecoder
) -> bytes:
    while (packet := decoder.pop()) is None:
        chunk = await receive()
        if not isinstance(chunk, bytes):
            raise DecodeError("Expected a binary WebSocket message")
        decoder.feed(chunk)
    return packet
