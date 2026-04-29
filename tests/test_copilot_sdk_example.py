from __future__ import annotations

import importlib.util
import json
import os
import socket
import subprocess
import sys
import threading
import time
from types import ModuleType
from pathlib import Path
from urllib.request import urlopen

import fakeredis
import pytest

from marionette import FileStorage, RedisStorage


def load_agent_example() -> ModuleType:
    spec = importlib.util.spec_from_file_location("copilot_sdk_agent_example", "examples/copilot_sdk_agent/agent.py")
    if spec is None or spec.loader is None:
        raise AssertionError("could not load Copilot SDK example")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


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
        self.url = f"redis://127.0.0.1:{self.port}/0"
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
            "--satellite",
            "--workspace",
            str(workspace),
        ],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )

    report = json.loads(completed.stdout)
    assert report["worst_service"] == "checkout"
    assert report["total_minutes_by_service"] == {"checkout": 93, "search": 25}
    assert report["runbook_owner"] == "payments-platform"
    assert report["workflow_result"] == {"service": "checkout", "count": 3, "minutes": 93, "sev1": 2}
    assert report["artifacts"] == ["checkout-incident-digest-raw.json", "checkout-incident-digest-report.json"]
    assert report["configured_deps"] == ["packaging"]
    assert "run.completed" in report["marionette_event_kinds"]
    assert {entry["tool"] for entry in report["audit_log"]} >= {
        "incidents.fetch_recent",
        "runbooks.get",
        "text.slugify",
    }

    storage = FileStorage(workspace / "storage", workspace_id="copilot-sdk-agent")
    assert {artifact["name"] for artifact in storage.artifact_store().list()} == set(report["artifacts"])
    assert storage.artifact_store().load("checkout-incident-digest-report.json")["workflow_result"] == {
        "service": "checkout",
        "count": 3,
        "minutes": 93,
        "sev1": 2,
    }
    assert [workflow["name"] for workflow in storage.workflow_library().list()] == ["incident_digest"]


@pytest.mark.asyncio
async def test_copilot_sdk_example_can_use_remote_satellite_with_redis_storage(tmp_path: Path) -> None:
    redis = fakeredis.FakeRedis()
    workspace = tmp_path / "workspace"
    example = load_agent_example()

    resources = await example.build_resources(
        workspace=workspace,
        satellite=True,
        redis_client=redis,
        redis_prefix="copilot-tests",
        workspace_id="copilot-container-demo",
    )
    try:
        report = await example.run_smoke(resources)
    finally:
        await resources.runtime.close()
        if resources.satellite is not None:
            await resources.satellite.close()
        await resources.runbook_server.close()

    storage = RedisStorage(client=redis, prefix="copilot-tests", workspace_id="copilot-container-demo")
    assert report["worst_service"] == "checkout"
    assert report["workflow_result"] == {"service": "checkout", "count": 3, "minutes": 93, "sev1": 2}
    assert storage.artifact_store().load("checkout-incident-digest-report.json")["runbook_owner"] == "payments-platform"
    assert [workflow["name"] for workflow in storage.workflow_library().list()] == ["incident_digest"]
    assert storage.dependency_store().list() == ["packaging"]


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
            health = wait_for_health(url)
            completed = subprocess.run(
                [
                    sys.executable,
                    "examples/copilot_sdk_agent/agent.py",
                    "--smoke",
                    "--satellite-url",
                    url,
                    "--auth-token",
                    "secret",
                    "--workspace",
                    str(tmp_path / "client-workspace"),
                ],
                check=True,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=30,
            )
            report = json.loads(completed.stdout)
            storage = RedisStorage(url=redis.url, prefix="copilot-tests", workspace_id="copilot-container-demo")
            try:
                assert health["example"] == "copilot-sdk-agent"
                assert health["storage"] == "redis"
                assert report["workflow_result"] == {"service": "checkout", "count": 3, "minutes": 93, "sev1": 2}
                assert storage.artifact_store().load("checkout-incident-digest-report.json")["runbook_owner"] == "payments-platform"
                assert [workflow["name"] for workflow in storage.workflow_library().list()] == ["incident_digest"]
            finally:
                storage.close()
        finally:
            if server.poll() is None:
                server.terminate()
                server.wait(timeout=5)
