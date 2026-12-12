from __future__ import annotations

import asyncio
import logging
import sys
from pathlib import Path
from typing import Any

import httpx
import msgpack
import pytest
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosedError

from marionette import (
    FileStorage,
    LocalPython,
    OutputBudget,
    PythonToolProvider,
    RemotePython,
    Runtime,
    RuntimeClient,
    SatelliteServer,
    ToolConfig,
    check_runtime_health,
)
from marionette.client import RemoteRuntimeError, RemoteRuntimeUnauthorizedError
from marionette.executors.remote import RemoteUnauthorizedError


@pytest.mark.asyncio
async def test_hosted_agent_saves_and_reuses_large_reports(tmp_path: Path) -> None:
    async with (
        SatelliteServer(
            Runtime.from_base(tmp_path),
            executor_factory=lambda: LocalPython(python=sys.executable),
            auth_token="secret",
        ) as server,
        RuntimeClient.connect(server.url, token="secret") as client,
        client.session() as session,
    ):
        report = bytes(range(256)) * 8192
        saved = await session.run("""
report = bytes(range(256)) * 8192
await artifacts.save("report.bin", report)
len(report)
""")
        assert saved.raise_for_status().value == len(report)
        saves = [event for event in saved.events if event.kind.startswith("artifacts.save.")]
        assert [event.kind for event in saves] == [
            "artifacts.save.started",
            "artifacts.save.completed",
        ]
        for event in saves:
            assert event.data["arguments"]["name"] == "report.bin"
            assert "data" not in event.data["arguments"]
        assert (await session.run("report")).raise_for_status().value == report

        tool = session.as_tool(output_budget=OutputBudget(max_value_bytes=1024))
        output = await tool(code="await artifacts.load('report.bin')")
        spilled = output["spilled"]["value"]["artifact"]
        check = await session.run(f"await artifacts.load({spilled!r}) == report")
        assert check.raise_for_status().value is True


@pytest.mark.asyncio
async def test_hosted_client_departure_reclaims_provisioning_and_idle_workers() -> None:
    provisioning = asyncio.Event()
    reclaimed = asyncio.Event()

    class ProvisioningLocal(LocalPython):
        async def open(self, *, tools: ToolConfig | None = None):
            worker = await super().open(tools=tools)
            try:
                provisioning.set()
                await asyncio.Event().wait()
            finally:
                await worker.close()
                reclaimed.set()

    def executor() -> LocalPython:
        if not provisioning.is_set():
            return ProvisioningLocal(python=sys.executable)
        return LocalPython(python=sys.executable)

    async with SatelliteServer(Runtime(), executor_factory=executor, auth_token="secret") as server:
        async with RuntimeClient.connect(server.url, token="secret") as client:
            opening = asyncio.create_task(client.session().start())
            await asyncio.wait_for(provisioning.wait(), 10)
            opening.cancel()
            with pytest.raises(asyncio.CancelledError):
                await opening
            await asyncio.wait_for(reclaimed.wait(), 5)

        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            """
import asyncio, os, sys
from marionette import RuntimeClient

async def main():
    async with RuntimeClient.connect(sys.argv[1], token="secret") as client:
        async with client.session() as session:
            result = await session.run("import os; os.getcwd()")
            print(result.raise_for_status().value, flush=True)
            os._exit(0)

asyncio.run(main())
""",
            server.url,
            stdout=asyncio.subprocess.PIPE,
        )
        stdout, _ = await process.communicate()
        assert process.returncode == 0
        workspace = Path(stdout.decode().strip())
        async with httpx.AsyncClient(base_url=server.url) as http, asyncio.timeout(10):
            while (await http.get("/health")).json()["sessions"] or workspace.exists():
                await asyncio.sleep(0.01)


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
    tool_host = "application"
    startup_timeout = 5.0

    def __init__(self, connection: _RawWorkerConnection) -> None:
        self.connection = connection

    async def open(self, *, tools: ToolConfig | None = None) -> _RawWorkerConnection:
        if tools is not None:
            raise ValueError("application tools belong to Runtime")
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
async def test_satellite_can_relay_multiple_remote_worker_connections(tmp_path: Path) -> None:
    async with (
        SatelliteServer(
            Runtime(),
            executor_factory=lambda: LocalPython(workdir=tmp_path, python=sys.executable),
            auth_token="native-token",
        ) as native,
        SatelliteServer(
            Runtime(),
            executor_factory=lambda: RemotePython(native.url, token="native-token"),
            auth_token="relay-token",
        ) as relay,
        Runtime() as runtime,
    ):
        executor = RemotePython(relay.url, token="relay-token")
        async with (
            runtime.session(executor=executor) as first,
            runtime.session(executor=executor) as second,
        ):
            seeded = await first.run("counter = 40\ncounter")
            seeded.raise_for_status()
            independent = await second.run("'counter' in globals()")
            independent.raise_for_status()
            assert independent.value is False
            await second.close()
            continued = await first.run("counter += 2\ncounter")
            continued.raise_for_status()
            assert continued.value == 42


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
async def test_raw_remote_worker_uses_initiating_runtime_storage_without_tools(
    tmp_path: Path,
) -> None:
    host_runtime = Runtime(storage=FileStorage(tmp_path / "server-storage"))
    caller_storage = FileStorage(tmp_path / "caller-storage")
    async with (
        SatelliteServer(
            host_runtime,
            executor_factory=lambda: LocalPython(
                workdir=tmp_path / "worker", python=sys.executable
            ),
            auth_token="secret",
        ) as server,
        Runtime(storage=caller_storage) as runtime,
    ):
        executor = RemotePython(server.url, token="secret")
        async with runtime.session(executor=executor) as session:
            result = await session.run(
                """
value = bytes(range(256))
await artifacts.save("raw-value", value)
await workflows.create(
    name="restore",
    source="async def run():\\n    return {'payload': await artifacts.load('raw-value'), 'integer': 1 << 4096}\\n",
)
await workflows.restore()
"""
            )
            result.raise_for_status()
            expected = {"payload": bytes(range(256)), "integer": 1 << 4096}
            assert result.value == expected
        async with runtime.session(executor=executor) as replacement:
            restored = await replacement.run("await workflows.restore()")
            restored.raise_for_status()
            assert restored.value == expected
        assert await runtime.artifacts.load("raw-value") == expected["payload"]
        assert await host_runtime.artifacts.exists("raw-value") is False


@pytest.mark.asyncio
async def test_raw_worker_without_tools_supports_discovery_and_health() -> None:
    async with (
        SatelliteServer(
            Runtime(),
            executor_factory=lambda: LocalPython(python=sys.executable),
            auth_token="secret",
        ) as server,
        Runtime() as runtime,
    ):
        executor = RemotePython(server.url, token="secret")
        async with runtime.session(executor=executor) as session:
            assert await session.tools.list() == []
            assert await session.tools.search("missing") == []
            with pytest.raises(LookupError):
                await session.tools.call("missing.tool")
            discovered = await session.run("await tools.list()")
            discovered.raise_for_status()
            assert discovered.value == []

        health = await check_runtime_health(runtime, executor=executor)
        assert health["status"] == "healthy"
        assert health["tools"] == {"count": 0, "namespaces": []}


@pytest.mark.asyncio
async def test_server_local_tools_reject_raw_workers_but_work_in_hosted_sessions(
    tmp_path: Path,
) -> None:
    worker = tmp_path / "worker"
    calls: list[str] = []

    def echo(text: str) -> str:
        calls.append(text)
        return text.upper()

    runtime = Runtime(
        tools=ToolConfig.local([PythonToolProvider(namespace="app", functions={"echo": echo})])
    )
    async with SatelliteServer(
        runtime,
        executor_factory=lambda: LocalPython(workdir=worker, python=sys.executable),
        auth_token="secret",
    ) as server:
        async with connect(
            server.url.replace("http://", "ws://") + "/worker",
            additional_headers={"Authorization": "Bearer secret"},
        ) as websocket:
            with pytest.raises(ConnectionClosedError) as rejected:
                await websocket.recv()
        assert rejected.value.rcvd.code == 1008
        assert not worker.exists()
        assert calls == []

        async with RuntimeClient.connect(server.url, token="secret") as client:
            async with client.session() as session:
                assert [group["name"] for group in await session.tools.list()] == ["app"]
                assert await session.tools.call("app.echo", {"text": "sdk"}) == "SDK"
                executed = await session.run('await tools.app.echo(text="guest")')
                executed.raise_for_status()
                assert executed.value == "GUEST"
                await session.close()
                async with httpx.AsyncClient(headers={"Authorization": "Bearer secret"}) as http:
                    for session_id in (None, session.id):
                        payload = {
                            "target": "tools",
                            "method": "call",
                            "arguments": {"name": "app.echo", "arguments": {"text": "no session"}},
                        }
                        if session_id is not None:
                            payload["session_id"] = session_id
                        response = await http.post(f"{server.url}/call", json=payload)
                        assert response.status_code == 400
        assert calls == ["sdk", "guest"]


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


@pytest.mark.asyncio
async def test_satellite_worker_endpoint_logs_startup_failures_without_leaking_message(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret_detail = "secret-backend-token-never-on-wire"

    class FailingExecutor:
        tool_host = "application"
        startup_timeout = 5.0

        async def open(self, *, tools: ToolConfig | None = None) -> Any:
            raise RuntimeError(f"backend startup failed: {secret_detail}")

        def capabilities(self) -> dict[str, object]:
            return {"executor": "failing-test"}

    # Library logger uses NullHandler by default so it stays silent unless configured.
    root_logger = logging.getLogger("marionette")
    assert any(isinstance(handler, logging.NullHandler) for handler in root_logger.handlers)

    with caplog.at_level(logging.ERROR, logger="marionette.satellite"):
        async with SatelliteServer(
            Runtime(),
            executor_factory=FailingExecutor,
            auth_token="secret",
        ) as server:
            async with connect(
                server.url.replace("http://", "ws://") + "/worker",
                additional_headers={"Authorization": "Bearer secret"},
            ) as websocket:
                with pytest.raises(ConnectionClosedError) as closed:
                    await websocket.recv()

    assert closed.value.rcvd is not None
    assert closed.value.rcvd.code == 1011
    assert "RuntimeError" in closed.value.rcvd.reason
    assert secret_detail not in closed.value.rcvd.reason
    assert any(
        "FailingExecutor" in record.getMessage() and record.exc_info is not None
        for record in caplog.records
    )
