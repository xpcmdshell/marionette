from __future__ import annotations

import asyncio
import threading
from typing import Any

import pytest
from websockets.asyncio.server import ServerConnection, serve

from marionette import ToolConfig
from marionette.executors.remote import RemoteError
from marionette.executors.sprite import SpritePython

sprites = pytest.importorskip("sprites")


class _RemotePath:
    def __init__(self, sprite: _PreparationSprite) -> None:
        self._sprite = sprite

    def __truediv__(self, _child: str) -> _RemotePath:
        return self

    def write_bytes(self, _content: bytes, *, mode: int) -> None:
        self._sprite.run_stage("upload")


class _BlockingCommand:
    def __init__(self, sprite: _PreparationSprite, stage: str) -> None:
        self._sprite = sprite
        self._stage = stage

    def combined_output(self) -> bytes:
        self._sprite.run_stage(self._stage)
        return b""


class _PreparationSprite:
    def __init__(
        self,
        client: _ProviderClient,
        events: list[str],
        started: threading.Event,
        release: threading.Event,
        block_at: str,
    ) -> None:
        self.client = client
        self.name = "assigned-by-client"
        self.events = events
        self.started = started
        self.release = release
        self.block_at = block_at

    def filesystem(self, _path: str) -> _RemotePath:
        return _RemotePath(self)

    def command(self, *args: str, timeout: float) -> _BlockingCommand:
        stage = "extract" if args[1] == "-c" else "bootstrap"
        return _BlockingCommand(self, stage)

    def run_stage(self, stage: str) -> None:
        self.events.append(f"{stage}-start")
        if stage == self.block_at:
            self.started.set()
            if not self.release.wait(5):
                raise TimeoutError("test did not release setup")
        self.events.append(f"{stage}-finish")


class _ProviderClient:
    control_mode = False

    def __init__(
        self,
        events: list[str],
        started: threading.Event,
        release: threading.Event,
        block_at: str = "bootstrap",
    ):
        self.events = events
        self.sprite = _PreparationSprite(self, events, started, release, block_at)
        self.closed = False

    def create_sprite(self, name: str) -> _PreparationSprite:
        self.sprite.name = name
        self.events.append("create")
        return self.sprite

    def destroy_sprite(self, _name: str) -> None:
        self.events.append("destroy")

    def close(self) -> None:
        self.closed = True


async def _never_connect(_sprite: Any, _timeout: float) -> None:
    raise AssertionError("preparation should not reach worker connection")


async def _wait_for_thread_event(event: threading.Event) -> None:
    assert await asyncio.to_thread(event.wait, 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["upload", "extract", "bootstrap"])
async def test_cancelling_preparation_settles_active_stage_before_deletion(
    monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    events: list[str] = []
    started = threading.Event()
    release = threading.Event()
    client = _ProviderClient(events, started, release, stage)
    monkeypatch.setattr("marionette.executors.sprite._connect", _never_connect)
    monkeypatch.setattr("marionette.executors.sprite._stage_archive", lambda *_: b"archive")

    opening = asyncio.create_task(SpritePython(client=client).open())
    await _wait_for_thread_event(started)
    opening.cancel()
    await asyncio.sleep(0)
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await opening
    assert events.index(f"{stage}-start") < events.index(f"{stage}-finish")
    assert events[events.index(f"{stage}-finish") + 1 :] == ["destroy"]
    assert not client.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["upload", "extract", "bootstrap"])
async def test_startup_deadline_settles_active_stage_without_starting_next_stage(
    monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    events: list[str] = []
    started = threading.Event()
    release = threading.Event()
    client = _ProviderClient(events, started, release, stage)
    monkeypatch.setattr("marionette.executors.sprite._connect", _never_connect)
    monkeypatch.setattr("marionette.executors.sprite._stage_archive", lambda *_: b"archive")

    opening = asyncio.create_task(SpritePython(client=client, startup_timeout=0.2).open())
    await _wait_for_thread_event(started)
    await asyncio.sleep(0.25)
    release.set()

    with pytest.raises(TimeoutError):
        await opening
    assert events.index(f"{stage}-start") < events.index(f"{stage}-finish")
    assert events[events.index(f"{stage}-finish") + 1 :] == ["destroy"]
    assert not client.closed


async def _open_real_control_pool(sprite: Any) -> None:
    from sprites.control import release_control_connection
    from sprites.loop import run_sync

    async def acquire_and_release() -> None:
        connection = await sprite.get_control_connection()
        release_control_connection(sprite, connection)

    await asyncio.to_thread(run_sync, acquire_and_release())
    assert sprite.has_control_connection()


async def _close_real_control_pool(sprite: Any) -> None:
    from sprites.loop import run_sync

    await asyncio.to_thread(run_sync, sprite.close_control_connection())


@pytest.mark.asyncio
async def test_close_reclaims_real_control_pool_without_closing_borrowed_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    disconnected: set[str] = set()

    async def handler(websocket: ServerConnection) -> None:
        path = websocket.request.path.split("?", 1)[0]
        await websocket.wait_closed()
        disconnected.add(path)

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        client = sprites.SpritesClient(
            token="test", base_url=f"http://127.0.0.1:{port}", control_mode=True
        )
        destroyed: list[tuple[str, bool]] = []
        created: list[Any] = []

        def create_sprite(name: str) -> Any:
            sprite = client.sprite(name)
            created.append(sprite)
            return sprite

        def destroy_sprite(name: str) -> None:
            destroyed.append((name, created[0].has_control_connection()))

        async def prepare(
            sprite: Any, _deadline: float, _executor: SpritePython, _tools: ToolConfig | None
        ) -> None:
            await _open_real_control_pool(sprite)

        monkeypatch.setattr(client, "create_sprite", create_sprite)
        monkeypatch.setattr(client, "destroy_sprite", destroy_sprite)
        monkeypatch.setattr("marionette.executors.sprite._prepare", prepare)
        try:
            connection = await SpritePython(client=client, startup_timeout=5).open()
            await connection.close()
            await asyncio.sleep(0)

            assert destroyed == [(created[0].name, False)]
            assert not created[0].has_control_connection()
            assert not client._client.is_closed
            assert any(path.endswith("/control") for path in disconnected)
            assert any(path.endswith("/exec") for path in disconnected)
        finally:
            if created:
                await _close_real_control_pool(created[0])
            client.close()


@pytest.mark.asyncio
async def test_startup_failure_reclaims_real_control_pool_before_deletion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    control_disconnected = asyncio.Event()

    async def handler(websocket: ServerConnection) -> None:
        await websocket.wait_closed()
        control_disconnected.set()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        client = sprites.SpritesClient(
            token="test", base_url=f"http://127.0.0.1:{port}", control_mode=True
        )
        destroyed: list[bool] = []
        created: list[Any] = []

        def create_sprite(name: str) -> Any:
            sprite = client.sprite(name)
            created.append(sprite)
            return sprite

        def destroy_sprite(_name: str) -> None:
            destroyed.append(created[0].has_control_connection())

        async def fail_after_control_setup(
            sprite: Any, _deadline: float, _executor: SpritePython, _tools: ToolConfig | None
        ) -> None:
            await _open_real_control_pool(sprite)
            raise RuntimeError("bootstrap rejected")

        monkeypatch.setattr(client, "create_sprite", create_sprite)
        monkeypatch.setattr(client, "destroy_sprite", destroy_sprite)
        monkeypatch.setattr("marionette.executors.sprite._prepare", fail_after_control_setup)
        try:
            with pytest.raises(RuntimeError, match="bootstrap rejected"):
                await SpritePython(client=client, startup_timeout=5).open()

            assert destroyed == [False]
            assert not created[0].has_control_connection()
            assert not client._client.is_closed
            await asyncio.wait_for(control_disconnected.wait(), 2)
        finally:
            if created:
                await _close_real_control_pool(created[0])
            client.close()


@pytest.mark.asyncio
async def test_control_cleanup_failure_does_not_skip_sprite_deletion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    started = threading.Event()
    release = threading.Event()
    client = _ProviderClient(events, started, release)

    async def preparation_failure(
        _sprite: Any, _deadline: float, _executor: SpritePython, _tools: ToolConfig | None
    ) -> None:
        raise RuntimeError("bootstrap rejected")

    def control_cleanup_failure(_sprite: Any) -> None:
        events.append("control-cleanup")
        raise RuntimeError("control close rejected")

    monkeypatch.setattr("marionette.executors.sprite._prepare", preparation_failure)
    monkeypatch.setattr(
        "marionette.executors.sprite._close_control_connection",
        control_cleanup_failure,
    )

    with pytest.raises(RemoteError, match="control close rejected"):
        await SpritePython(client=client).open()
    assert events == ["create", "control-cleanup", "destroy"]
    assert not client.closed
