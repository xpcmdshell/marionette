from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator

import httpx
import pytest
from websockets.asyncio.client import connect

from marionette import PythonToolProvider, Runtime
from marionette.executors.remote import RemoteWorkerConnection
from marionette.wire import CHUNK_BYTES

_RELAY_PATH = (
    Path(__file__).resolve().parents[1] / "src" / "marionette" / "executors" / "websocket_worker.py"
)


class _WebSocketWorkerExecutor:
    startup_timeout = 5.0

    def __init__(self, url: str) -> None:
        self._url = url

    async def open(self) -> RemoteWorkerConnection:
        websocket = await connect(
            self._url,
            additional_headers={"Authorization": "Bearer local-connect-token"},
            open_timeout=self.startup_timeout,
            max_size=None,
            max_queue=4,
            write_limit=CHUNK_BYTES,
            compression=None,
        )
        return RemoteWorkerConnection(websocket=websocket, _send_lock=asyncio.Lock())

    def capabilities(self) -> dict[str, Any]:
        return {"executor": "websocket-worker-test"}


async def _wait_until_healthy(process: asyncio.subprocess.Process, port: int) -> None:
    url = f"http://127.0.0.1:{port}/health"
    async with httpx.AsyncClient(timeout=0.2) as client:
        async with asyncio.timeout(10.0):
            while True:
                if process.returncode is not None:
                    raise RuntimeError(
                        f"WebSocket worker exited during startup: {process.returncode}"
                    )
                try:
                    response = await client.get(url)
                    if response.status_code == 200:
                        return
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.02)


async def _stop_process(process: asyncio.subprocess.Process) -> None:
    if process.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            process.terminate()
        try:
            await asyncio.wait_for(process.wait(), timeout=3.0)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            await asyncio.wait_for(process.wait(), timeout=3.0)
    else:
        await asyncio.wait_for(process.wait(), timeout=1.0)


@asynccontextmanager
async def _running_relay(
    tmp_path: Path, port: int
) -> AsyncIterator[tuple[asyncio.subprocess.Process, str]]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-u",
        str(_RELAY_PATH),
        "--port",
        str(port),
        cwd=tmp_path,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        await _wait_until_healthy(process, port)
        yield process, f"ws://127.0.0.1:{port}/"
    finally:
        await _stop_process(process)


def _process_exists(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


async def _wait_for_process_exit(pid: int) -> None:
    async with asyncio.timeout(5.0):
        while _process_exists(pid):
            await asyncio.sleep(0.02)


def _kill_if_running(pid: int | None) -> None:
    if pid is None:
        return
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.kill(pid, signal.SIGKILL)


@pytest.mark.asyncio
async def test_relay_preserves_worker_state_and_routes_concurrent_host_tools(
    tmp_path: Path, unused_tcp_port: int
) -> None:
    entered: list[str] = []
    both_entered = asyncio.Event()
    release = {"first": asyncio.Event(), "second": asyncio.Event()}

    async def gate(label: str) -> str:
        entered.append(label)
        if len(entered) == 2:
            both_entered.set()
        await asyncio.wait_for(release[label].wait(), timeout=5.0)
        return f"released:{label}"

    runtime = Runtime(tools=[PythonToolProvider(namespace="coord", functions={"gate": gate})])
    async with _running_relay(tmp_path, unused_tcp_port) as (_, url):
        async with asyncio.timeout(20.0):
            async with runtime:
                async with runtime.session(executor=_WebSocketWorkerExecutor(url)) as session:
                    initialized = await session.run("counter = 40\ncounter", timeout=5.0)
                    running = asyncio.create_task(
                        session.run(
                            """
import asyncio
counter += 2
answers = await asyncio.gather(
    tools.coord.gate(label="first"),
    tools.coord.gate(label="second"),
)
{"counter": counter, "answers": answers}
""",
                            timeout=10.0,
                        )
                    )
                    try:
                        await asyncio.wait_for(both_entered.wait(), timeout=5.0)
                        assert set(entered) == {"first", "second"}
                        release["second"].set()
                        await asyncio.sleep(0)
                        release["first"].set()
                        completed = await running
                    finally:
                        release["first"].set()
                        release["second"].set()
                        if not running.done():
                            running.cancel()
                        await asyncio.gather(running, return_exceptions=True)

    assert initialized.status == "ok"
    assert initialized.value == 40
    assert completed.status == "ok"
    assert completed.value == {
        "counter": 42,
        "answers": ["released:first", "released:second"],
    }


@pytest.mark.asyncio
async def test_second_websocket_cannot_displace_the_lifetime_owner(
    tmp_path: Path, unused_tcp_port: int
) -> None:
    async with _running_relay(tmp_path, unused_tcp_port) as (_, url):
        async with asyncio.timeout(15.0):
            async with Runtime() as runtime:
                async with runtime.session(executor=_WebSocketWorkerExecutor(url)) as session:
                    first = await session.run("owner_value = 41\nowner_value", timeout=5.0)
                    contender = await connect(
                        url,
                        additional_headers={"Authorization": "Bearer another-connect-token"},
                        open_timeout=3.0,
                        compression=None,
                    )
                    try:
                        await asyncio.wait_for(contender.wait_closed(), timeout=3.0)
                    finally:
                        await contender.close()
                    retained = await session.run("owner_value += 1\nowner_value", timeout=5.0)

    assert first.value == 41
    assert retained.status == "ok"
    assert retained.value == 42


@pytest.mark.asyncio
async def test_stderr_backpressure_does_not_strand_execution_and_owner_close_reaps_tree(
    tmp_path: Path, unused_tcp_port: int
) -> None:
    worker_pid: int | None = None
    child_pid: int | None = None
    async with _running_relay(tmp_path, unused_tcp_port) as (relay, url):
        try:
            async with asyncio.timeout(20.0):
                async with Runtime() as runtime:
                    async with runtime.session(executor=_WebSocketWorkerExecutor(url)) as session:
                        processes = await session.run(
                            """
import os
import subprocess
import sys
worker_pid = os.getpid()
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(300)"])
{"worker": worker_pid, "child": child.pid}
""",
                            timeout=5.0,
                        )
                        assert processes.status == "ok"
                        worker_pid = processes.value["worker"]
                        child_pid = processes.value["child"]

                        byte_count = 2 * 1024 * 1024
                        wrote_stderr = await session.run(
                            f"import os\nos.write(2, b'x' * {byte_count})", timeout=10.0
                        )
                        assert wrote_stderr.status == "ok"
                        assert wrote_stderr.value == byte_count
                        followup = await session.run("6 * 7", timeout=5.0)
                        assert followup.status == "ok"
                        assert followup.value == 42

                await asyncio.wait_for(relay.wait(), timeout=5.0)
                await _wait_for_process_exit(worker_pid)
                await _wait_for_process_exit(child_pid)
        finally:
            _kill_if_running(child_pid)
            _kill_if_running(worker_pid)


@pytest.mark.asyncio
async def test_crash_diagnostics_survive_descendant_holding_stdout_and_stderr(
    tmp_path: Path, unused_tcp_port: int
) -> None:
    child_pid: int | None = None
    child_pid_path = tmp_path / "child.pid"
    try:
        async with _running_relay(tmp_path, unused_tcp_port) as (relay, url):
            async with Runtime() as runtime:
                async with runtime.session(executor=_WebSocketWorkerExecutor(url)) as session:
                    crashed = await session.run(
                        """
import os, subprocess, sys
from pathlib import Path
child = subprocess.Popen(
    [sys.executable, "-c", "import threading; threading.Event().wait()"],
    stdin=subprocess.DEVNULL,
)
Path("child.pid").write_text(str(child.pid))
os.write(2, b"relay-crash-marker")
os._exit(7)
""",
                        timeout=5,
                    )
                    child_pid = int(child_pid_path.read_text())
                    assert crashed.status == "error", crashed

            _, stderr = await asyncio.wait_for(relay.communicate(), timeout=5)
            assert b"relay-crash-marker" in stderr
            assert b"status 7" in stderr
            await _wait_for_process_exit(child_pid)
    finally:
        if child_pid is None and child_pid_path.exists():
            with contextlib.suppress(OSError, ValueError):
                child_pid = int(child_pid_path.read_text())
        _kill_if_running(child_pid)
