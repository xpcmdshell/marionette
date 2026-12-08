from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import signal
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, ClassVar, Literal

import httpx
import pytest
from websockets.asyncio.client import connect

from marionette import Runtime, Sandbox, ToolConfig
from marionette.executors.host_assets import tool_host_config
from marionette.executors.remote import RemoteWorkerConnection
from marionette.wire import CHUNK_BYTES

_TOOL_WORKSPACE = Path(__file__).parent / "fixtures" / "execution_host"
_SHARED_DENO_DIR: Path | None = None


@pytest.fixture(autouse=True)
def _bind_shared_deno_cache(deno_cache_dir: Path) -> None:
    global _SHARED_DENO_DIR
    _SHARED_DENO_DIR = deno_cache_dir


_PROCESS_TOOLS = """
import os
import subprocess
import sys
from pathlib import Path

from host_tools import create_tools as base_tools
from marionette import PythonToolProvider
from marionette.tools import ToolRegistry


def spawn():
    child = subprocess.Popen(
        [sys.executable, "-c", "import threading; threading.Event().wait()"],
        stdin=subprocess.DEVNULL,
    )
    Path("child.pid").write_text(str(child.pid))
    return {"worker": os.getpid(), "child": child.pid}


def write_stderr(count: int) -> int:
    return os.write(2, b"x" * count)


def crash():
    spawn()
    os.write(2, b"relay-crash-marker")
    os._exit(7)


def create_tools():
    base = base_tools()
    processes = PythonToolProvider(
        namespace="processes",
        functions={"spawn": spawn, "write_stderr": write_stderr, "crash": crash},
    )
    return ToolRegistry((*base.providers, processes), base.middleware)
"""


class _WebSocketWorkerExecutor:
    tool_host: ClassVar[Literal["remote"]] = "remote"
    startup_timeout = 120.0

    def __init__(self, url: str) -> None:
        self._url = url

    async def open(self, *, tools: ToolConfig | None = None) -> RemoteWorkerConnection:
        if tools is not None:
            raise ValueError("Configure tools on the relay's tool host before connecting")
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
        return {"executor": "websocket-worker-test", "tool_host": self.tool_host}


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
    workspace = tmp_path / "workspace"
    shutil.copytree(_TOOL_WORKSPACE, workspace)
    (workspace / "relay_tools.py").write_text(_PROCESS_TOOLS)
    config = tmp_path / "tool-host.json"
    settings = tool_host_config(
        str(tmp_path),
        sandbox=Sandbox.locked(),
        startup_timeout=_WebSocketWorkerExecutor.startup_timeout,
        tools=ToolConfig.factory("relay_tools:create_tools"),
        env={},
    )
    settings["deno_executable"] = os.environ.get("MARIONETTE_DENO", "deno")
    if _SHARED_DENO_DIR is not None:
        settings["deno_dir"] = str(_SHARED_DENO_DIR)
    config.write_text(json.dumps(settings))
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-u",
        "-m",
        "marionette.executors.websocket_worker",
        "--port",
        str(port),
        str(config),
        cwd=workspace,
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
async def test_relay_preserves_pyodide_state_and_correlates_backend_tools(
    tmp_path: Path, unused_tcp_port: int
) -> None:
    async with _running_relay(tmp_path, unused_tcp_port) as (_, url):
        async with Runtime() as runtime:
            async with runtime.session(executor=_WebSocketWorkerExecutor(url)) as session:
                initialized = await session.run("counter = 40\ncounter", timeout=5.0)
                running = asyncio.create_task(
                    session.run(
                        """
import asyncio
import sys
counter += 2
answers = await asyncio.gather(
    tools.native.wait(label="first"),
    tools.native.wait(label="second"),
)
{"engine": sys.platform, "counter": counter, "answers": answers}
""",
                        timeout=15.0,
                    )
                )
                external = asyncio.create_task(session.tools.call("native.wait", {"label": "sdk"}))
                try:
                    async with asyncio.timeout(10.0):
                        while set((await session.tools.call("native.info"))["entered"]) != {
                            "first",
                            "second",
                            "sdk",
                        }:
                            await asyncio.sleep(0.01)
                    await session.tools.call("native.release")
                    completed, sdk = await asyncio.gather(running, external)
                finally:
                    running.cancel()
                    external.cancel()
                    await asyncio.gather(running, external, return_exceptions=True)

                packet = bytes(range(256)) * 4096
                noisy = await session.run("await tools.native.noisy()", timeout=15)
                noisy.raise_for_status()
                assert noisy.value == packet
                assert noisy.stdout == "native tool stdout\n\x00\ufffd\n"
                assert noisy.stderr == "native tool stderr\n"
                assert await session.tools.call("native.exchange", {"value": packet}) == {
                    "value": packet,
                    "buffer": b"wy",
                }
                failed = await session.run("await tools.native.fail()")
                assert failed.status == "error"
                assert failed.error.kind == "ValueError"
                retained = await session.run("counter")
                assert retained.value == 42

    assert initialized.status == "ok"
    assert initialized.value == 40
    assert completed.status == "ok"
    assert completed.value == {
        "engine": "emscripten",
        "counter": 42,
        "answers": ["first", "second"],
    }
    assert sdk == "sdk"


@pytest.mark.asyncio
async def test_second_websocket_cannot_displace_the_lifetime_owner(
    tmp_path: Path, unused_tcp_port: int
) -> None:
    async with _running_relay(tmp_path, unused_tcp_port) as (_, url):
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
            async with Runtime() as runtime:
                async with runtime.session(executor=_WebSocketWorkerExecutor(url)) as session:
                    processes = await session.tools.call("processes.spawn")
                    worker_pid = processes["worker"]
                    child_pid = processes["child"]

                    byte_count = 2 * 1024 * 1024
                    wrote_stderr = await session.run(
                        f"await tools.processes.write_stderr(count={byte_count})", timeout=10.0
                    )
                    wrote_stderr.raise_for_status()
                    assert wrote_stderr.value == byte_count
                    assert wrote_stderr.stderr == "x" * byte_count
                    followup = await session.run("6 * 7", timeout=5.0)
                    followup.raise_for_status()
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
    child_pid_path = tmp_path / "workspace" / "child.pid"
    try:
        async with _running_relay(tmp_path, unused_tcp_port) as (relay, url):
            async with Runtime() as runtime:
                async with runtime.session(executor=_WebSocketWorkerExecutor(url)) as session:
                    crashed = await session.run("await tools.processes.crash()", timeout=10)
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
