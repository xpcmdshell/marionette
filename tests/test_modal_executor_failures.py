from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from marionette import ModalPython, Runtime

modal = pytest.importorskip("modal")


@pytest.mark.asyncio
@pytest.mark.parametrize("repeat_cancel", [False, True])
@pytest.mark.parametrize("stage", ["allocation", "worker"])
async def test_cancelled_startup_reclaims_its_sandbox(monkeypatch, repeat_cancel, stage):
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
        if stage == "allocation":
            accepted.set()
            await asyncio.Event().wait()
        return sandbox

    async def execute(*args, **kwargs):
        accepted.set()
        await asyncio.Event().wait()

    async def terminate(*, wait=False):
        cleanup_started.set()
        await allow_cleanup.wait()
        remote["running"] = False
        return 137

    async def detach():
        pass

    sandbox = SimpleNamespace(
        object_id="sb-accepted",
        terminate=SimpleNamespace(aio=terminate),
        detach=SimpleNamespace(aio=detach),
        exec=SimpleNamespace(aio=execute),
    )

    async def from_name(app_name, name, **kwargs):
        if name != remote["name"]:
            raise modal.exception.NotFoundError(name)
        return sandbox

    monkeypatch.setattr(modal.App.lookup, "aio", lookup)
    monkeypatch.setattr(modal.Sandbox.create, "aio", create)
    monkeypatch.setattr(modal.Sandbox.from_name, "aio", from_name)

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


@pytest.mark.asyncio
async def test_unconfirmed_termination_reports_the_sandbox_to_reclaim(monkeypatch):
    from marionette.executors.remote import RemoteError

    async def lookup(*args, **kwargs):
        return object()

    async def create(*args, **kwargs):
        return sandbox

    async def execute(*args, **kwargs):
        raise RuntimeError("worker startup failed")

    async def terminate(*, wait=False):
        raise TimeoutError("termination was not acknowledged")

    async def detach():
        pass

    sandbox = SimpleNamespace(
        object_id="sb-unconfirmed",
        exec=SimpleNamespace(aio=execute),
        terminate=SimpleNamespace(aio=terminate),
        detach=SimpleNamespace(aio=detach),
    )
    monkeypatch.setattr(modal.App.lookup, "aio", lookup)
    monkeypatch.setattr(modal.Sandbox.create, "aio", create)

    async with Runtime() as runtime:
        with pytest.raises(RemoteError, match="sb-unconfirmed"):
            async with runtime.session(executor=ModalPython()):
                pytest.fail("failed startup entered a session")
