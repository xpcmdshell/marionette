from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from urllib.request import urlopen

import fakeredis
import pytest

from marionette import FileStorage, RedisStorage


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_health(url: str) -> dict[str, object]:
    deadline = time.monotonic() + 10
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with urlopen(f"{url}/health", timeout=0.2) as response:
                return dict(json.loads(response.read().decode()))
        except Exception as exc:
            last_error = exc
            time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {url}/health: {last_error}")


class FakeRedisServer:
    def __init__(self) -> None:
        self.port = free_port()
        # TcpFakeServer sends RESP3 nulls for missing fields, including the initial workflow read.
        self.url = f"redis://127.0.0.1:{self.port}/0?protocol=3"
        self._server = fakeredis.TcpFakeServer(("127.0.0.1", self.port))
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> FakeRedisServer:
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)


def test_copilot_sdk_example_smoke_path_exercises_marionette_features(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    script = Path("examples/copilot_sdk_agent/agent.py")
    completed = subprocess.run(
        [
            sys.executable,
            str(script),
            "--smoke",
            "--workspace",
            str(workspace),
        ],
        check=True,
        text=True,
        capture_output=True,
        timeout=30,
    )

    report = json.loads(completed.stdout)
    assert report["worst_service"] == "checkout"
    assert report["total_minutes_by_service"] == {"checkout": 93, "search": 25}
    assert report["runbook_owner"] == "payments-platform"
    assert report["workflow_result"] == {
        "service": "checkout",
        "count": 3,
        "minutes": 93,
        "sev1": 2,
    }
    assert report["artifacts"] == [
        "checkout-incident-digest-raw.json",
        "checkout-incident-digest-report.json",
    ]
    assert "run.completed" in report["marionette_event_kinds"]
    assert {entry["tool"] for entry in report["audit_log"]} >= {
        "incidents.fetch_recent",
        "runbooks.get",
        "text.slugify",
    }

    storage = FileStorage(workspace / "storage")
    assert {artifact["name"] for artifact in storage.artifact_store().list()} == set(
        report["artifacts"]
    )
    assert storage.artifact_store().load("checkout-incident-digest-report.json")[
        "workflow_result"
    ] == {
        "service": "checkout",
        "count": 3,
        "minutes": 93,
        "sev1": 2,
    }
    assert [workflow["name"] for workflow in storage.workflow_library().list()] == [
        "incident_digest"
    ]


def test_copilot_sdk_example_smoke_can_attach_to_external_redis_satellite(tmp_path: Path) -> None:
    with FakeRedisServer() as redis:
        port = free_port()
        env = {
            **os.environ,
            "MARIONETTE_AUTH_TOKEN": "secret",
            "MARIONETTE_REDIS_URL": redis.url,
            "MARIONETTE_REDIS_PREFIX": "copilot-tests",
            "MARIONETTE_WORKSPACE_ID": "copilot-container-demo",
        }
        server = subprocess.Popen(
            [
                sys.executable,
                "examples/copilot_sdk_agent/agent.py",
                "--serve-satellite",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--workspace",
                str(tmp_path / "server-workspace"),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        url = f"http://127.0.0.1:{port}"
        try:
            wait_for_health(url)
            completed = subprocess.run(
                [
                    sys.executable,
                    "examples/copilot_sdk_agent/agent.py",
                    "--smoke",
                    "--remote-url",
                    url,
                    "--auth-token",
                    "secret",
                    "--workspace",
                    str(tmp_path / "client-workspace"),
                ],
                check=True,
                text=True,
                capture_output=True,
                timeout=30,
            )
            report = json.loads(completed.stdout)
            storage = RedisStorage(
                url=redis.url, prefix="copilot-tests", workspace_id="copilot-container-demo"
            )
            try:
                assert report["workflow_result"] == {
                    "service": "checkout",
                    "count": 3,
                    "minutes": 93,
                    "sev1": 2,
                }
                assert (
                    storage.artifact_store().load("checkout-incident-digest-report.json")[
                        "runbook_owner"
                    ]
                    == "payments-platform"
                )
                assert [workflow["name"] for workflow in storage.workflow_library().list()] == [
                    "incident_digest"
                ]
            finally:
                storage.close()
        finally:
            if server.poll() is None:
                server.terminate()
                server.wait(timeout=5)


def _load_agent_module():
    spec = importlib.util.spec_from_file_location(
        "copilot_sdk_agent", Path("examples/copilot_sdk_agent/agent.py")
    )
    module = importlib.util.module_from_spec(spec)
    # agent.py uses dataclass(slots=True), which resolves the class's module
    # through sys.modules during class creation.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_copilot_example_server_validates_auth_before_allocations(tmp_path: Path) -> None:
    agent = _load_agent_module()
    workspace = tmp_path / "workspace"

    with pytest.raises(SystemExit):
        asyncio.run(
            agent.serve_example_satellite(
                workspace=workspace,
                host="127.0.0.1",
                port=8765,
                auth_token=None,
                redis_url=None,
                redis_prefix="marionette",
                workspace_id="copilot-test",
            )
        )

    # Validation runs before the runbook server, storage, or Runtime exist,
    # so a rejected configuration allocates nothing.
    assert not (workspace / "storage").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("terminal", ["error", "shutdown", "aborted"])
async def test_copilot_terminal_failure_survives_idle_and_closes_resources(terminal, monkeypatch):
    copilot = pytest.importorskip("copilot")
    from copilot.generated.session_events import (
        SessionErrorData,
        SessionIdleData,
        SessionShutdownData,
        ShutdownCodeChanges,
    )

    from marionette import LocalPython, Runtime

    agent = _load_agent_module()
    closed = []

    class Client:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            closed.append(True)

        async def create_session(self, **kwargs):
            return self

        def on(self, callback):
            self.callback = callback

        async def send(self, prompt):
            if terminal == "error":
                data = SessionErrorData(error_type="provider_error", message="rate limited")
            elif terminal == "shutdown":
                data = SessionShutdownData(
                    shutdown_type="error",
                    error_reason="worker crashed",
                    code_changes=ShutdownCodeChanges(
                        files_modified=[], lines_added=0, lines_removed=0
                    ),
                    model_metrics={},
                    session_start_time=0,
                    total_api_duration_ms=0,
                    total_premium_requests=0,
                )
            else:
                data = SessionIdleData(aborted=True)
            self.callback(SimpleNamespace(data=data))
            self.callback(SimpleNamespace(data=SessionIdleData()))

    monkeypatch.setattr(copilot, "CopilotClient", Client)
    async with Runtime() as runtime:
        async with runtime.session(executor=LocalPython(python=sys.executable)) as session:
            async with asyncio.timeout(5):
                with pytest.raises(RuntimeError):
                    await agent.run_copilot(session, model="unused")

    assert closed == [True, True]
