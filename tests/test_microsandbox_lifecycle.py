from __future__ import annotations

import asyncio
from typing import Any

import pytest

from marionette import ToolConfig
from marionette.executors.microsandbox import MicrosandboxPython


class _Sandbox:
    def __init__(self) -> None:
        self.destroy_started = asyncio.Event()
        self.allow_destroy = asyncio.Event()
        self.allow_destroy.set()
        self.destroy_calls = 0

    def destroy(self, *, force: bool = False) -> asyncio.Future[None]:
        async def destroy() -> None:
            assert force
            self.destroy_calls += 1
            self.destroy_started.set()
            await self.allow_destroy.wait()

        return asyncio.ensure_future(destroy())


class _LateCreateFuture(asyncio.Future[_Sandbox]):
    """Model an SDK future whose resource is acquired as cancellation arrives."""

    def __init__(self) -> None:
        super().__init__()
        self.started = asyncio.Event()

    def __await__(self):
        self.started.set()
        return super().__await__()


class _SDK:
    class BackendKind:
        LOCAL = "local"
        CLOUD = "cloud"

    class NetworkProfile:
        PUBLIC = "public"

    class Network:
        @staticmethod
        def none() -> str:
            return "none"

        @staticmethod
        def from_profiles(profile: str) -> str:
            return profile

    class Stdin:
        @staticmethod
        def pipe() -> str:
            return "pipe"

    def __init__(self, backend: str, create_result: _Sandbox | asyncio.Future[_Sandbox]) -> None:
        self.backend = backend
        self.create_result = create_result
        self.create_calls = 0
        outer = self

        class Sandbox:
            @staticmethod
            def create(*args: Any, **kwargs: Any) -> asyncio.Future[_Sandbox]:
                outer.create_calls += 1
                if isinstance(outer.create_result, asyncio.Future):
                    return outer.create_result

                async def create() -> _Sandbox:
                    return outer.create_result

                return asyncio.ensure_future(create())

        self.Sandbox = Sandbox

    def default_backend_kind(self) -> str:
        return self.backend


def _install_sdk(monkeypatch: pytest.MonkeyPatch, sdk: _SDK) -> None:
    monkeypatch.setattr("marionette.executors.microsandbox._sdk", lambda: sdk)


@pytest.mark.asyncio
async def test_nonlocal_backend_is_rejected_before_sandbox_creation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sdk = _SDK("cloud", _Sandbox())
    _install_sdk(monkeypatch, sdk)

    with pytest.raises(RuntimeError, match="local"):
        await MicrosandboxPython().open()

    assert sdk.create_calls == 0


@pytest.mark.asyncio
async def test_bootstrap_failure_destroys_the_owned_sandbox(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sandbox = _Sandbox()
    sdk = _SDK("local", sandbox)
    _install_sdk(monkeypatch, sdk)

    async def fail_prepare(
        _sandbox: Any, _deadline: float, _executor: MicrosandboxPython, _tools: ToolConfig | None
    ) -> None:
        raise RuntimeError("bootstrap rejected")

    monkeypatch.setattr("marionette.executors.microsandbox._prepare", fail_prepare)

    with pytest.raises(RuntimeError, match="bootstrap rejected"):
        await MicrosandboxPython().open()

    assert sandbox.destroy_calls == 1


@pytest.mark.asyncio
async def test_bootstrap_cancellation_finishes_owned_sandbox_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sandbox = _Sandbox()
    sandbox.allow_destroy.clear()
    sdk = _SDK("local", sandbox)
    _install_sdk(monkeypatch, sdk)
    preparing = asyncio.Event()

    async def block_prepare(
        _sandbox: Any, _deadline: float, _executor: MicrosandboxPython, _tools: ToolConfig | None
    ) -> None:
        preparing.set()
        await asyncio.Event().wait()

    monkeypatch.setattr("marionette.executors.microsandbox._prepare", block_prepare)
    opening = asyncio.create_task(MicrosandboxPython().open())
    await preparing.wait()
    opening.cancel()
    await sandbox.destroy_started.wait()

    assert not opening.done()
    sandbox.allow_destroy.set()
    with pytest.raises(asyncio.CancelledError):
        await opening
    assert sandbox.destroy_calls == 1


@pytest.mark.asyncio
async def test_create_cancellation_reclaims_a_sandbox_acquired_at_the_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sandbox = _Sandbox()
    create = _LateCreateFuture()
    sdk = _SDK("local", create)
    _install_sdk(monkeypatch, sdk)
    opening = asyncio.create_task(MicrosandboxPython().open())
    await create.started.wait()
    create.set_result(sandbox)

    opening.cancel()

    with pytest.raises(asyncio.CancelledError):
        await opening
    assert sandbox.destroy_calls == 1
