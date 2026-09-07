from __future__ import annotations

import asyncio
import os

import pytest

from marionette import PythonToolProvider, Runtime, SpritePython

if os.environ.get("MARIONETTE_RUN_SPRITE_E2E") != "1":
    pytest.skip(
        "set MARIONETTE_RUN_SPRITE_E2E=1 for billable Sprite tests",
        allow_module_level=True,
    )

if not os.environ.get("SPRITE_TOKEN"):
    pytest.skip(
        "MARIONETTE_RUN_SPRITE_E2E=1 requires SPRITE_TOKEN",
        allow_module_level=True,
    )

from sprites import ListOptions, NotFoundError, SpritesClient


def reverse(text: str) -> str:
    return text[::-1]


@pytest.fixture
def client():
    with SpritesClient(token=os.environ["SPRITE_TOKEN"]) as client:
        yield client


@pytest.mark.asyncio
async def test_sprite_guest_roundtrips_host_services_and_isolates_sessions(client) -> None:
    executor = SpritePython(client=client)
    runtime = Runtime(tools=[PythonToolProvider(namespace="text", functions={"reverse": reverse})])
    before = {
        sprite.name
        for sprite in (
            await asyncio.to_thread(
                client.list_sprites,
                ListOptions(prefix="marionette-", max_results=100),
            )
        ).sprites
    }

    async with runtime:
        async with runtime.session(executor=executor) as first_session:
            created = await first_session.run(
                r"""
counter = 40
host_value = await tools.text.reverse(text="sprite")
await artifacts.save("packet.bin", b"\x00\xffsprite")
print("sprite guest ready")
{"counter": counter, "host_value": host_value}
""",
                timeout=60,
            )
            retained = await first_session.run(
                "counter += 2\n{'counter': counter, 'packet': list(await artifacts.load('packet.bin'))}",
                timeout=60,
            )

            assert created.status == "ok", created.error
            assert created.value == {"counter": 40, "host_value": "etirps"}
            assert created.stdout == "sprite guest ready\n"
            assert retained.status == "ok", retained.error
            assert retained.value == {
                "counter": 42,
                "packet": [0, 255, 115, 112, 114, 105, 116, 101],
            }
            allocated = (
                await asyncio.to_thread(
                    client.list_sprites,
                    ListOptions(prefix="marionette-", max_results=100),
                )
            ).sprites
            first_names = {sprite.name for sprite in allocated} - before
            assert len(first_names) == 1
            first_name = first_names.pop()

        with pytest.raises(NotFoundError):
            await asyncio.to_thread(client.get_sprite, first_name)
        assert await runtime.artifacts.load("packet.bin") == b"\x00\xffsprite"

        async with runtime.session(executor=executor) as second_session:
            isolated = await second_session.run(
                """
{
    "has_counter": "counter" in globals(),
    "packet": list(await artifacts.load("packet.bin")),
}
""",
                timeout=60,
            )

            assert isolated.status == "ok", isolated.error
            assert isolated.value == {
                "has_counter": False,
                "packet": [0, 255, 115, 112, 114, 105, 116, 101],
            }

    # SpritePython borrows a supplied client. A successful SDK call after both
    # sessions proves that closing owned Sprites did not close the caller's client.
    await asyncio.to_thread(
        client.list_sprites,
        ListOptions(prefix="marionette-", max_results=1),
    )


@pytest.mark.asyncio
async def test_large_tools_artifacts_and_stdout_preserve_interpreter_state(client) -> None:
    payload = bytes(range(256)) * (13 * 4096)

    def packet() -> bytes:
        return payload

    runtime = Runtime(tools=[PythonToolProvider(namespace="bulk", functions={"packet": packet})])
    async with runtime:
        async with runtime.session(executor=SpritePython(client=client)) as session:
            transferred = await session.run(
                """
counter = 40
packet = await tools.bulk.packet()
await artifacts.save("large-packet.bin", packet)
loaded = await artifacts.load("large-packet.bin")
assert loaded == packet
loaded
""",
                timeout=120,
            )
            assert transferred.status == "ok", transferred.error
            assert transferred.value == payload

            printed = await session.run(
                'print("x" * (17 * 1024 * 1024))\ncounter += 1\ncounter',
                timeout=120,
            )
            assert printed.status == "ok", printed.error
            assert printed.stdout == "x" * (17 * 1024 * 1024) + "\n"
            assert printed.value == 41

            continued = await session.run("counter += 1\ncounter", timeout=30)
            assert continued.status == "ok", continued.error
            assert continued.value == 42
