from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from marionette import ModalPython, Runtime, ToolConfig
from marionette.executors.modal import _ModalConnection, _stage_sources
from marionette.wire import frame_header

modal = pytest.importorskip("modal")


class _FakeWebSocket:
    def __init__(self, *, messages=(), error: Exception | None = None) -> None:
        self.messages = list(messages)
        self.error = error
        self.closed = False

    async def recv(self) -> bytes:
        if self.error is not None:
            raise self.error
        return self.messages.pop(0)

    async def close(self) -> None:
        self.closed = True


def _sandbox(stderr, events: list[str]):
    async def terminate(*, wait=False):
        events.append("terminate")

    async def detach():
        events.append("detach")

    return SimpleNamespace(
        object_id="sb-worker-failure",
        stderr=stderr,
        terminate=SimpleNamespace(aio=terminate),
        detach=SimpleNamespace(aio=detach),
    )


@pytest.mark.asyncio
async def test_modal_reads_entrypoint_stderr_only_after_transport_failure(monkeypatch):
    events = []

    async def stderr():
        events.append("stderr")
        yield "discarded-prefix:"
        yield "modal-crash-marker"

    monkeypatch.setattr("marionette.executors.modal._DIAGNOSTIC_BYTES", 18)
    original = EOFError("worker transport ended")
    websocket = _FakeWebSocket(error=original)
    connection = _ModalConnection(_sandbox(stderr(), events), websocket)

    with pytest.raises(EOFError) as raised:
        await connection.receive()

    assert raised.value.__cause__ is original
    assert "worker transport ended" in str(raised.value)
    assert "Modal worker diagnostics" in str(raised.value)
    assert "sandbox=sb-worker-failure" in str(raised.value)
    assert "modal-crash-marker" in str(raised.value)
    assert "discarded-prefix" not in str(raised.value)
    assert events == ["stderr"]

    await connection.close()
    assert events == ["stderr", "terminate", "detach"]


@pytest.mark.asyncio
@pytest.mark.parametrize("diagnostic_failure", ["error", "timeout"])
async def test_modal_diagnostic_failure_preserves_transport_error_and_allows_cleanup(
    monkeypatch, diagnostic_failure
):
    events = []

    async def stderr():
        events.append("stderr")
        yield "captured-before-service-failure"
        if diagnostic_failure == "error":
            raise RuntimeError("diagnostic service failed")
        await asyncio.Event().wait()

    monkeypatch.setattr("marionette.executors.modal._DIAGNOSTIC_TIMEOUT", 0.01)
    original = EOFError("original worker failure")
    connection = _ModalConnection(
        _sandbox(stderr(), events),
        _FakeWebSocket(error=original),
    )

    with pytest.raises(EOFError) as raised:
        await connection.receive()
    await connection.close()

    assert raised.value.__cause__ is original
    assert "original worker failure" in str(raised.value)
    assert "sandbox=sb-worker-failure" in str(raised.value)
    assert "entrypoint stderr" in str(raised.value)
    assert "captured-before-service-failure" in str(raised.value)
    assert events == ["stderr", "terminate", "detach"]


@pytest.mark.asyncio
async def test_modal_diagnostics_do_not_delay_transport_cancellation():
    events = []
    reading = asyncio.Event()

    async def stderr():
        events.append("stderr")
        reading.set()
        await asyncio.Event().wait()
        yield ""

    connection = _ModalConnection(
        _sandbox(stderr(), events),
        _FakeWebSocket(error=EOFError("worker failed")),
    )
    receiving = asyncio.create_task(connection.receive())
    await asyncio.wait_for(reading.wait(), timeout=1)

    receiving.cancel()
    with pytest.raises(asyncio.CancelledError):
        await receiving
    await connection.close()

    assert events == ["stderr", "terminate", "detach"]


@pytest.mark.asyncio
async def test_modal_healthy_receive_does_not_open_entrypoint_stderr():
    events = []

    async def stderr():
        events.append("stderr")
        yield "unexpected"

    packet = b"healthy worker packet"
    connection = _ModalConnection(
        _sandbox(stderr(), events),
        _FakeWebSocket(messages=(frame_header(len(packet)), packet)),
    )

    assert await connection.receive() == packet
    assert events == []
    await connection.close()


@pytest.fixture
def staged_paths(monkeypatch):
    paths: list[Path] = []
    add_local_dir = modal.Image.add_local_dir

    def capture(image, local_path, *args, **kwargs):
        paths.append(Path(local_path))
        return add_local_dir(image, local_path, *args, **kwargs)

    monkeypatch.setattr(modal.Image, "add_local_dir", capture)
    return paths


@pytest.mark.asyncio
@pytest.mark.parametrize("repeat_cancel", [False, True])
@pytest.mark.parametrize(
    "stage", ["allocation", "late-allocation", "readiness", "token", "connection"]
)
async def test_cancelled_startup_reclaims_its_sandbox(
    monkeypatch, staged_paths, repeat_cancel, stage
):
    accepted = asyncio.Event()
    cleanup_started = asyncio.Event()
    allow_cleanup = asyncio.Event()
    if not repeat_cancel:
        allow_cleanup.set()
    remote = {"running": False, "name": None}

    async def lookup(*args, **kwargs):
        return object()

    async def create(*args, **kwargs):
        remote.update(running=True, name=kwargs["name"])
        if stage in {"allocation", "late-allocation"}:
            accepted.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                assert staged_paths[0].is_dir()
                if stage == "allocation":
                    raise
        return sandbox

    async def wait_until_ready(*args, **kwargs):
        if stage == "readiness":
            accepted.set()
            await asyncio.Event().wait()

    async def create_connect_token(*args, **kwargs):
        if stage == "token":
            accepted.set()
            await asyncio.Event().wait()
        return SimpleNamespace(url="https://worker.invalid", token="test")

    async def connect(*args, **kwargs):
        accepted.set()
        await asyncio.Event().wait()

    async def terminate(*, wait=False):
        cleanup_started.set()
        await allow_cleanup.wait()
        assert staged_paths[0].is_dir() is (stage in {"allocation", "late-allocation"})
        remote["running"] = False
        return 137

    async def detach():
        pass

    sandbox = SimpleNamespace(
        object_id="sb-accepted",
        terminate=SimpleNamespace(aio=terminate),
        detach=SimpleNamespace(aio=detach),
        wait_until_ready=SimpleNamespace(aio=wait_until_ready),
        create_connect_token=SimpleNamespace(aio=create_connect_token),
    )

    async def from_name(app_name, name, **kwargs):
        if name != remote["name"]:
            raise modal.exception.NotFoundError(name)
        return sandbox

    monkeypatch.setattr(modal.App.lookup, "aio", lookup)
    monkeypatch.setattr(modal.Sandbox.create, "aio", create)
    monkeypatch.setattr(modal.Sandbox.from_name, "aio", from_name)
    monkeypatch.setattr("marionette.executors.modal.connect", connect)

    async with Runtime() as runtime:

        async def open_session():
            async with runtime.session(executor=ModalPython()):
                pytest.fail("cancelled startup entered a session")

        opening = asyncio.create_task(open_session())
        await asyncio.wait_for(accepted.wait(), timeout=5)
        opening.cancel()
        if repeat_cancel:
            await asyncio.wait_for(cleanup_started.wait(), timeout=5)
            for _ in range(3):
                opening.cancel()
                await asyncio.sleep(0)
            allow_cleanup.set()
        with pytest.raises(asyncio.CancelledError):
            await opening
    assert remote["running"] is False
    assert not staged_paths[0].exists()


@pytest.mark.asyncio
async def test_cancelled_image_upload_settles_before_removing_staged_sources(
    monkeypatch, staged_paths
):
    accepted = asyncio.Event()
    settling = asyncio.Event()
    release = asyncio.Event()

    async def lookup(*args, **kwargs):
        return object()

    async def create(*args, **kwargs):
        accepted.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            settling.set()
            await release.wait()
            assert (staged_paths[0] / "bootstrap.json").is_file()
            raise modal.exception.ImageBuildError(
                "cancelled image upload", image_id="im-cancelled"
            ) from None

    async def from_name(*args, **kwargs):
        pytest.fail("image preparation did not allocate a sandbox")

    monkeypatch.setattr(modal.App.lookup, "aio", lookup)
    monkeypatch.setattr(modal.Sandbox.create, "aio", create)
    monkeypatch.setattr(modal.Sandbox.from_name, "aio", from_name)
    opening = asyncio.create_task(ModalPython().open())
    try:
        await asyncio.wait_for(accepted.wait(), timeout=5)
        opening.cancel()
        await asyncio.wait_for(settling.wait(), timeout=5)
        for _ in range(3):
            opening.cancel()
            await asyncio.sleep(0)
        assert staged_paths[0].is_dir()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await opening
    finally:
        release.set()
        opening.cancel()
        await asyncio.gather(opening, return_exceptions=True)
    assert not staged_paths[0].exists()


def test_modal_image_sources_separate_runtime_bootstrap_and_exclude_secrets(tmp_path):
    workspace = tmp_path / "selected-workspace"
    workspace.mkdir()
    (workspace / "input.txt").write_text("explicit workspace content")
    definitions = tmp_path / "selected-tools"
    definitions.mkdir()
    definition = "name: explicit\ntype: cli\ncommand: python\n"
    (definitions / "native.yaml").write_text(definition)
    caller_only = tmp_path / "caller-secret"
    caller_only.write_text("unconfigured caller file must not be uploaded")
    secret = "runtime-secret-never-in-an-image-layer"
    target = tmp_path / "staged"
    target.mkdir()
    runtime_dir, session_dir = _stage_sources(
        target,
        ModalPython(
            workspace=workspace,
            env={"MARIONETTE_TEST_GUEST_VALUE": secret},
        ),
        ToolConfig.directory(definitions),
    )

    # Runtime bootstrap layer must not include session workspace or tool configs.
    assert (runtime_dir / "bootstrap.json").is_file()
    assert not (runtime_dir / "workspace").exists()
    assert not (runtime_dir / "tool-definitions").exists()
    assert not (runtime_dir / "tool-host.json").exists()
    assert (session_dir / "workspace" / "input.txt").read_text() == "explicit workspace content"
    assert (session_dir / "tool-definitions" / "0" / "native.yaml").read_text() == definition
    assert (session_dir / "tool-host.json").is_file()
    for path in target.rglob("*"):
        if path.is_file():
            contents = path.read_bytes()
            assert secret.encode() not in contents
            assert caller_only.read_bytes() not in contents


@pytest.mark.asyncio
async def test_unconfirmed_termination_reports_the_sandbox_to_reclaim(monkeypatch):
    from marionette.executors.remote import RemoteError

    async def lookup(*args, **kwargs):
        return object()

    async def create(*args, **kwargs):
        return sandbox

    async def wait_until_ready(*args, **kwargs):
        raise RuntimeError("worker startup failed")

    async def terminate(*, wait=False):
        raise TimeoutError("termination was not acknowledged")

    async def detach():
        pass

    sandbox = SimpleNamespace(
        object_id="sb-unconfirmed",
        wait_until_ready=SimpleNamespace(aio=wait_until_ready),
        terminate=SimpleNamespace(aio=terminate),
        detach=SimpleNamespace(aio=detach),
    )
    monkeypatch.setattr(modal.App.lookup, "aio", lookup)
    monkeypatch.setattr(modal.Sandbox.create, "aio", create)

    async with Runtime() as runtime:
        with pytest.raises(RemoteError, match="sb-unconfirmed"):
            async with runtime.session(executor=ModalPython()):
                pytest.fail("failed startup entered a session")
