from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from marionette import Executor, LocalPython, PythonToolProvider, Runtime, ToolConfig


@pytest.mark.asyncio
async def test_session_preserves_binary_and_arbitrary_integers(
    interpreter_executor: Executor,
) -> None:
    payload_size = 1024 * 1024 + 17
    positive = 1 << 4096
    negative = -(1 << 4096)

    async with Runtime() as runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            result = await session.run(
                f"bytes(range(256)) * ({payload_size} // 256) + bytes(range({payload_size} % 256)), "
                f"1 << 4096, -(1 << 4096)",
                timeout=30.0,
            )

    expected = bytes(range(256)) * (payload_size // 256) + bytes(range(payload_size % 256))
    assert result.status == "ok"
    assert result.value == [expected, positive, negative]


@pytest.mark.asyncio
async def test_unencodable_host_results_do_not_strand_guest_or_discard_state(
    interpreter_executor: Executor,
) -> None:
    def unsupported(kind: str) -> Any:
        if kind == "cycle":
            value: list[Any] = []
            value.append(value)
            return value
        return object()

    runtime = Runtime(
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="broken", functions={"result": unsupported})]
        )
    )
    async with runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            seeded = await session.run("counter = 40; counter")
            unsupported_result = await session.run('await tools.broken.result(kind="unsupported")')
            cyclic_result = await session.run('await tools.broken.result(kind="cycle")')
            recovered = await session.run("counter += 2; counter")

    assert seeded.status == "ok"
    assert unsupported_result.status == "error"
    assert unsupported_result.error is not None
    assert unsupported_result.error.kind == "EncodeError"
    assert cyclic_result.status == "error"
    assert cyclic_result.error is not None
    assert cyclic_result.error.kind == "EncodeError"
    assert recovered.status == "ok"
    assert recovered.value == 42


@pytest.mark.asyncio
async def test_guest_repr_fallback_does_not_preencode_result(tmp_path: Path) -> None:
    async with Runtime() as runtime:
        async with runtime.session(executor=LocalPython(workdir=tmp_path / "work")) as session:
            result = await session.run("object()")

    assert result.status == "ok"
    assert result.value["serializable"] is False
    assert result.value["repr"].startswith("<object object at ")


@pytest.mark.asyncio
async def test_python_payloads_cross_tools_and_results_without_intermediary_interpretation(
    interpreter_executor: Executor,
) -> None:
    expected = {
        "__proto__": {"constructor": "not JavaScript properties"},
        "\udcff": "\ud800\udfff\x00\n\r\x1b",
        "buffer": b"ac",
    }
    observed = []

    def exchange(value: dict[str, Any]) -> dict[str, Any]:
        observed.append(value)
        return {**value, "host_buffer": memoryview(b"wxyz")[::2]}

    async with Runtime(
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="binary", functions={"exchange": exchange})]
        )
    ) as runtime:
        async with runtime.session(executor=interpreter_executor) as session:
            result = await session.run(
                r"""
counter = 40
value = {
    "__proto__": {"constructor": "not JavaScript properties"},
    "\udcff": "\ud800\udfff\x00\n\r\x1b",
    "buffer": memoryview(b"abcd")[::2],
}
print("\udcff\ud800\udfff", end="")
reply = await tools.binary.exchange(value=value)
{"guest": value, "host": reply}
""",
                timeout=30.0,
            )
            continued = await session.run("counter += 2; counter", timeout=30.0)

    assert result.status == "ok", result.error
    assert result.value == {"guest": expected, "host": {**expected, "host_buffer": b"wy"}}
    assert result.stdout == "\udcff\ud800\udfff"
    assert observed == [expected]
    assert continued.status == "ok"
    assert continued.value == 42
