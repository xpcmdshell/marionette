from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import httpx
import msgpack
import pytest

from marionette import (
    FileStorage,
    LocalPython,
    PythonToolProvider,
    RemotePython,
    Runtime,
    RuntimeClient,
    SatelliteServer,
)
from marionette.client import RemoteRuntimeError, RemoteRuntimeUnauthorizedError
from marionette.executors.remote import RemoteUnauthorizedError


class _RawWorkerConnection:
    def __init__(self) -> None:
        self.sent: asyncio.Queue[bytes] = asyncio.Queue()
        self.outbound: asyncio.Queue[bytes] = asyncio.Queue()

    async def send(self, packet: bytes) -> None:
        await self.sent.put(packet)

    async def receive(self) -> bytes:
        return await self.outbound.get()

    async def close(self) -> None:
        pass


class _RawExecutor:
    startup_timeout = 5.0

    def __init__(self, connection: _RawWorkerConnection) -> None:
        self.connection = connection

    async def open(self) -> _RawWorkerConnection:
        return self.connection

    def capabilities(self) -> dict[str, object]:
        return {}


def _opaque_packet(message_type: str, request_id: str, payload: bytes) -> bytes:
    return msgpack.packb(
        {"type": message_type, "id": request_id, "payload": payload},
        use_bin_type=True,
    )


@pytest.mark.asyncio
async def test_raw_worker_relay_preserves_opaque_packets_in_both_directions() -> None:
    worker = _RawWorkerConnection()
    inbound = _opaque_packet("request", "inbound", b"\xc1not-python-msgpack")
    outbound = _opaque_packet("response", "outbound", b"\xc1still-opaque")
    await worker.outbound.put(outbound)

    server = SatelliteServer(
        Runtime(),
        executor_factory=lambda: _RawExecutor(worker),
        auth_token="secret",
    )
    await server.start()
    remote = None
    try:
        async with asyncio.timeout(5):
            remote = await RemotePython(server.url, token="secret").open()
            await remote.send(inbound)
            assert await worker.sent.get() == inbound
            assert await remote.receive() == outbound
    finally:
        if remote is not None:
            await remote.close()
        await server.close()


@pytest.mark.asyncio
async def test_remote_satellite_executor_runs_over_authenticated_http_with_persistent_sessions_and_storage(
    tmp_path: Path,
) -> None:
    host_runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="satellite", allow_runtime_deps=True)
    )
    server = SatelliteServer(
        host_runtime,
        executor_factory=lambda: LocalPython(
            workdir=tmp_path / "satellite-work", python=sys.executable
        ),
        auth_token="secret",
        max_timeout=10.0,
    )
    await server.start()
    try:
        async with RuntimeClient.connect(server.url, token="secret") as client:
            session = client.session(timeout=10.0)
            await session.start()
            await session.start()
            async with session:
                first = await session.run(
                    """
counter = globals().get("counter", 0) + 1
await artifacts.save("value.txt", str(counter))
counter
""",
                )
                second = await session.run("counter", timeout=10.0)

        async with RuntimeClient.connect(server.url, token="secret") as client:
            async with client.session(timeout=10.0) as session:
                loaded = await session.run('await artifacts.load("value.txt")')

        assert first.status == "ok"
        assert first.value == 1
        assert second.status == "ok"
        assert second.value == 1
        assert loaded.status == "ok"
        assert loaded.value == "1"
    finally:
        await server.close()


@pytest.mark.asyncio
async def test_runtime_client_enforces_auth_and_resource_limits(tmp_path: Path) -> None:
    host_runtime = Runtime()
    server = SatelliteServer(
        host_runtime,
        executor_factory=lambda: LocalPython(workdir=tmp_path / "work", python=sys.executable),
        auth_token="secret",
        max_timeout=1.0,
    )
    await server.start()
    try:
        async with RuntimeClient.connect(server.url, token="wrong") as unauthorized:
            with pytest.raises(RemoteRuntimeUnauthorizedError):
                async with unauthorized.session() as session:
                    await session.run("1 + 1")
        with pytest.raises(RemoteUnauthorizedError):
            await RemotePython(server.url, token="wrong").open()

        async with RuntimeClient.connect(server.url, token="secret") as client:
            with pytest.raises(RemoteRuntimeError) as rejected:
                async with client.session(timeout=5.0):
                    pass
            assert rejected.value.kind == "resource_limit"
            async with client.session(timeout=1.0) as session:
                ok = await session.run("3 + 4")

        assert ok.status == "ok"
        assert ok.value == 7
    finally:
        await server.close()


@pytest.mark.asyncio
async def test_remote_python_worker_callbacks_use_initiating_runtime_capabilities(
    tmp_path: Path,
) -> None:
    def echo(text: str) -> str:
        return text.upper()

    runtime = Runtime(
        tools=[PythonToolProvider(namespace="app", functions={"echo": echo})],
    )
    server = SatelliteServer(
        Runtime(),
        executor_factory=lambda: LocalPython(workdir=tmp_path / "worker", python=sys.executable),
        auth_token="secret",
    )
    await server.start()
    try:
        async with runtime:
            async with runtime.session(
                executor=RemotePython(server.url, token="secret")
            ) as session:
                result = await session.run('await tools.app.echo(text="remote callback")')
    finally:
        await server.close()

    assert result.status == "ok"
    assert result.value == "REMOTE CALLBACK"


@pytest.mark.asyncio
async def test_hosted_timeout_defaults_retire_and_release_session() -> None:
    async with SatelliteServer(
        Runtime(),
        executor_factory=lambda: LocalPython(python=sys.executable),
        auth_token="secret",
        max_timeout=2,
    ) as server:
        async with RuntimeClient.connect(server.url, token="secret") as client:
            async with client.session(timeout=0.05) as session:
                session_id = session.id
                rejected = await session.run("should_not_exist = True", timeout=3)
                assert rejected.error.kind == "resource_limit"
                unchanged = await session.run("'should_not_exist' in globals()")
                assert unchanged.value is False
                timed_out = await session.run("import asyncio; await asyncio.sleep(0.2); 42")
                assert timed_out.status == "timeout"
            async with httpx.AsyncClient(headers={"Authorization": "Bearer secret"}) as http:
                released = await http.delete(f"{server.url}/sessions/{session_id}")
                assert released.status_code == 404


@pytest.mark.asyncio
async def test_remote_session_disposal_failures_remain_visible_to_owners(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from marionette.executors.base import SubprocessWorkerConnection

    original_close = SubprocessWorkerConnection.close
    failure = "injected worker disposal failure"

    async def fail_close(connection: SubprocessWorkerConnection) -> None:
        await original_close(connection)
        raise RuntimeError(failure)

    monkeypatch.setattr(SubprocessWorkerConnection, "close", fail_close)
    async with Runtime() as runtime:
        server = SatelliteServer(
            runtime,
            executor_factory=lambda: LocalPython(workdir=tmp_path, python=sys.executable),
            auth_token="secret",
        )
        await server.start()
        client = RuntimeClient.connect(server.url, token="secret")
        await client.start()
        try:
            session = await client.session().start()
            result = await session.run("6 * 7")
            result.raise_for_status()
            assert result.value == 42
            with pytest.raises(RemoteRuntimeError) as error:
                await session.close()
            assert error.value.kind == "RuntimeError"
            assert failure in str(error.value)
            with pytest.raises(BaseExceptionGroup) as client_error:
                await client.close()
            assert failure in str(client_error.value.exceptions[0])
            with pytest.raises(BaseExceptionGroup) as server_error:
                await server.close()
            assert failure in str(server_error.value.exceptions[0])
        finally:
            await asyncio.gather(client.close(), server.close(), return_exceptions=True)
