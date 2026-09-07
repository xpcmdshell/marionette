from __future__ import annotations

from pathlib import Path

import httpx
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


@pytest.mark.asyncio
async def test_remote_satellite_executor_runs_over_authenticated_http_with_persistent_sessions_and_storage(
    tmp_path: Path,
) -> None:
    host_runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="satellite", allow_runtime_deps=True)
    )
    server = SatelliteServer(
        host_runtime,
        executor_factory=lambda: LocalPython(workdir=tmp_path / "satellite-work", venv="none"),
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
        executor_factory=lambda: LocalPython(workdir=tmp_path / "work", venv="none"),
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
        executor_factory=lambda: LocalPython(workdir=tmp_path / "worker", venv="none"),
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
        executor_factory=lambda: LocalPython(venv="none"),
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
