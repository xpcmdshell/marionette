"""Python endpoint serialization and opaque, length-delimited worker packets.

This module is also loaded directly in native and Pyodide workers. Keep its
imports independent of the host Marionette package.

Records contain MRN\\x01, an unsigned 64-bit big-endian packet length, and a
MessagePack envelope with string ``type`` and ``id`` fields and binary ``payload``.
Only Python endpoints decode the payload. Its MessagePack codec uses UTF-8
surrogatepass for Python strings and extension type 1 for signed big-endian
integers outside MessagePack's native range. Transports frame packets without
interpreting them, and intermediaries may inspect only envelope routing fields.
"""

from __future__ import annotations

import struct
from collections.abc import Mapping
from typing import Any

import msgpack

_MAGIC = b"MRN\x01"
_HEADER = struct.Struct(">4sQ")
_BIG_INTEGER = 1
CHUNK_BYTES = 64 * 1024


class EncodeError(ValueError):
    """A value could not be encoded. No part of its record should be sent."""


class DecodeError(ValueError):
    """The peer sent an invalid or incompatible worker record."""


def normalize_value(value: Any) -> Any:
    """Preserve portable values without converting binary data to text.

    As with the previous worker representation, mapping keys become strings and
    tuples and sets become lists. Cycles and unsupported objects are rejected.
    """
    active: set[int] = set()

    def visit(item: Any) -> Any:
        if isinstance(item, memoryview):
            return item if item.c_contiguous else item.tobytes()
        if item is None or isinstance(item, (bool, int, float, str, bytes, bytearray)):
            return item
        if not isinstance(item, (Mapping, list, tuple, set, frozenset)):
            raise TypeError(f"Unsupported worker value: {type(item).__name__}")
        identity = id(item)
        if identity in active:
            raise ValueError("Cyclic values cannot cross the worker boundary")
        active.add(identity)
        try:
            if isinstance(item, Mapping):
                return {str(key): visit(value) for key, value in item.items()}
            return [visit(value) for value in item]
        finally:
            active.remove(identity)

    return visit(value)


def prepare_result(value: Any) -> Any:
    """Keep the REPL's representation fallback without pre-encoding its result."""
    try:
        return normalize_value(value)
    except (TypeError, ValueError, RecursionError):
        return {"repr": repr(value), "serializable": False}


def _encode_extension(value: Any) -> msgpack.ExtType:
    if isinstance(value, int):
        # MessagePack's standard integers cover int64 and uint64. The extension
        # preserves larger Python integers as signed, big-endian binary data.
        size = (value.bit_length() + 8) // 8
        return msgpack.ExtType(_BIG_INTEGER, value.to_bytes(size, "big", signed=True))
    raise TypeError(f"Unsupported worker value: {type(value).__name__}")


def _decode_extension(code: int, data: bytes) -> int:
    if code != _BIG_INTEGER or not data:
        raise DecodeError(f"Unsupported or empty worker extension: {code}")
    return int.from_bytes(data, "big", signed=True)


def encode_message(message: dict[str, Any]) -> bytes:
    """Serialize a Python message into one packet before any transport writes."""
    try:
        message_type = message.get("type")
        request_id = message.get("id")
        if not isinstance(message_type, str) or not isinstance(request_id, str):
            raise ValueError("Worker message requires string type and id fields")
        body = {key: value for key, value in message.items() if key not in ("type", "id")}
        payload = msgpack.packb(
            normalize_value(body),
            use_bin_type=True,
            unicode_errors="surrogatepass",
            default=_encode_extension,
        )
        return msgpack.packb(
            {"type": message_type, "id": request_id, "payload": payload},
            use_bin_type=True,
            # The payload size is known. Reserve space for it rather than grow
            # and copy a large buffer while packing the envelope.
            buf_size=len(payload) + 256,
        )
    except (TypeError, ValueError, BufferError, OverflowError, RecursionError) as exc:
        raise EncodeError(f"Cannot encode worker message: {exc}") from exc


def decode_message(packet: bytes | bytearray | memoryview) -> dict[str, Any]:
    """Deserialize a packet at a Python endpoint, never in a transport relay."""
    try:
        envelope = msgpack.unpackb(packet, raw=False, strict_map_key=True)
        if not isinstance(envelope, dict) or envelope.keys() != {"type", "id", "payload"}:
            raise DecodeError("Worker envelope requires type, id, and payload fields")
        if not isinstance(envelope["type"], str) or not isinstance(envelope["id"], str):
            raise DecodeError("Worker envelope routing fields must be strings")
        if not isinstance(envelope["payload"], bytes):
            raise DecodeError("Worker envelope payload must be binary")
        body = msgpack.unpackb(
            envelope["payload"],
            raw=False,
            strict_map_key=True,
            unicode_errors="surrogatepass",
            ext_hook=_decode_extension,
        )
        if not isinstance(body, dict):
            raise DecodeError("Worker payload must be an object")
        if "type" in body or "id" in body:
            raise DecodeError("Worker payload cannot override envelope routing fields")
    except (TypeError, ValueError, BufferError, OverflowError, RecursionError) as exc:
        raise DecodeError(f"Invalid worker message: {exc}") from exc
    return {"type": envelope["type"], "id": envelope["id"], **body}


def frame_header(size: int) -> bytes:
    return _HEADER.pack(_MAGIC, size)


class FrameDecoder:
    """Assemble opaque packets from arbitrary transport chunks.

    Grow only with received data, never preallocate a peer-declared length.
    Consumers pop records before reading more input to preserve backpressure.
    No consumed packet is retained by the decoder.
    """

    def __init__(self) -> None:
        self._buffer = bytearray()
        self._size: int | None = None

    def feed(self, data: bytes | bytearray | memoryview) -> None:
        self._buffer.extend(data)

    def pop(self) -> bytes | None:
        if self._size is None:
            if len(self._buffer) >= len(_MAGIC) and self._buffer[:4] != _MAGIC:
                raise DecodeError("Incompatible worker protocol: expected MessagePack version 1")
            if len(self._buffer) < _HEADER.size:
                return None
            _, self._size = _HEADER.unpack_from(self._buffer)
            if self._size == 0:
                raise DecodeError("Worker record is empty")
        end = _HEADER.size + self._size
        if len(self._buffer) < end:
            return None
        with memoryview(self._buffer) as view:
            packet = bytes(view[_HEADER.size : end])
        del self._buffer[:end]
        self._size = None
        return packet

    def eof(self) -> None:
        if self._buffer:
            raise EOFError("Worker stream ended in an incomplete record")
        raise EOFError("Worker stream closed")

    def clear(self) -> None:
        self._buffer.clear()
        self._size = None
