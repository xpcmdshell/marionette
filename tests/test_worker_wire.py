from __future__ import annotations

import math

import msgpack
import pytest

from marionette.wire import (
    DecodeError,
    EncodeError,
    FrameDecoder,
    decode_message,
    encode_message,
    frame_header,
)


def test_fragmented_and_coalesced_records_preserve_binary_and_numeric_types() -> None:
    message = {
        "type": "result",
        "id": "first",
        "bytes": b"\x00\xff\nMRN\x01",
        "unicode": "snowman \u2603 and \U0001f680",
        "integers": [-(2**100), -(2**63), 2**53 + 1, 2**64 - 1, 2**100],
        "floats": [1.0, -0.0, float("inf")],
        "nested": {"bool": True, "none": None, "tuple": (1, b"two")},
    }
    payload = encode_message(message)
    decoder = FrameDecoder()
    record = frame_header(len(payload)) + payload
    for byte in record[:-1]:
        decoder.feed(bytes([byte]))
        assert decoder.pop() is None
    followup = encode_message({"type": "result", "id": "second", "counter": 42})
    decoder.feed(record[-1:] + frame_header(len(followup)) + followup)
    decoded = decode_message(decoder.pop())
    assert decoded == {**message, "nested": {"bool": True, "none": None, "tuple": [1, b"two"]}}
    assert type(decoded["floats"][0]) is float
    assert math.copysign(1, decoded["floats"][1]) == -1
    assert decode_message(decoder.pop()) == {"type": "result", "id": "second", "counter": 42}
    assert decoder.pop() is None


def test_large_record_exceeds_default_streaming_unpacker_limit_and_then_continues() -> None:
    value = b"x" * (128 * 1024 * 1024)
    payload = encode_message({"type": "result", "id": "large", "value": value})
    decoder = FrameDecoder()
    decoder.feed(frame_header(len(payload)))
    with memoryview(payload) as view:
        for offset in range(0, len(view), 65536):
            decoder.feed(view[offset : offset + 65536])
    decoded = decode_message(decoder.pop())
    assert decoded == {"type": "result", "id": "large", "value": value}
    del decoded, value, payload
    followup = encode_message({"type": "result", "id": "next", "value": 42})
    decoder.feed(frame_header(len(followup)) + followup)
    assert decode_message(decoder.pop()) == {"type": "result", "id": "next", "value": 42}


def test_incompatible_protocol_and_truncated_record_are_not_accepted() -> None:
    decoder = FrameDecoder()
    decoder.feed(b'{"type":"ready"}\n')
    with pytest.raises(DecodeError):
        decoder.pop()

    decoder = FrameDecoder()
    # A peer-declared size must not itself trigger a giant allocation.
    decoder.feed(frame_header(2**63))
    assert decoder.pop() is None
    with pytest.raises(EOFError):
        decoder.eof()


def test_unknown_payload_extensions_and_extra_values_in_packet_are_rejected() -> None:
    unsupported = msgpack.packb(
        {
            "type": "result",
            "id": "unknown",
            "payload": msgpack.packb({"value": msgpack.ExtType(99, b"data")}),
        },
        use_bin_type=True,
    )
    with pytest.raises(DecodeError):
        decode_message(unsupported)

    packet = encode_message({"type": "ready", "id": "one"})
    packet += encode_message({"type": "result", "id": "two"})
    with pytest.raises(DecodeError):
        decode_message(packet)


def test_encoding_rejects_cycles_and_unsupported_values_without_mutating_input() -> None:
    cycle = []
    cycle.append(cycle)
    with pytest.raises(EncodeError):
        encode_message({"type": "result", "id": "cycle", "value": cycle})
    with pytest.raises(EncodeError):
        encode_message({"type": "result", "id": "unsupported", "value": object()})
    original = {1: (b"binary", {2, 3})}
    encode_message({"type": "result", "id": "original", "value": original})
    assert original == {1: (b"binary", {2, 3})}


def test_python_payload_preserves_surrogates_and_noncontiguous_buffers() -> None:
    surrogates = "".join(chr(codepoint) for codepoint in range(0xD800, 0xE000))
    message = {
        "type": "result",
        "id": "python-values",
        "value": {
            surrogates: "\x00\n\r\x1b" + surrogates,
            "__proto__": {"constructor": 42},
            "strided": memoryview(bytes(range(256)))[::2],
        },
    }
    decoded = decode_message(encode_message(message))
    assert decoded == {
        **message,
        "value": {**message["value"], "strided": bytes(range(0, 256, 2))},
    }


def test_framing_preserves_packets_that_are_not_messagepack() -> None:
    packet = b"\xc1\xff\x00MRN\x01\r\n"
    record = frame_header(len(packet)) + packet
    decoder = FrameDecoder()
    decoder.feed(record[:15])
    assert decoder.pop() is None
    decoder.feed(record[15:])
    assert decoder.pop() == packet
    assert decoder.pop() is None


def test_payload_cannot_replace_envelope_routing_fields() -> None:
    packet = msgpack.packb(
        {
            "type": "exec.result",
            "id": "execution",
            "payload": msgpack.packb({"type": "host.call", "id": "another-request"}),
        },
        use_bin_type=True,
    )
    with pytest.raises(DecodeError):
        decode_message(packet)
