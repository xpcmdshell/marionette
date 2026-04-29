from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from marionette import CodeRuntime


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


def test_satellite_cli_fails_closed_without_auth(tmp_path: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--storage-root",
            str(tmp_path / "storage"),
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    assert completed.returncode != 0
    assert "satellite auth token is required unless --insecure-local-dev is set" in completed.stderr


@pytest.mark.asyncio
async def test_satellite_cli_serves_health_and_remote_sessions_with_resource_limits(tmp_path: Path) -> None:
    port = free_port()
    storage_root = tmp_path / "storage"
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--storage-root",
            str(storage_root),
            "--workspace-id",
            "tenant-a",
            "--venv",
            "none",
            "--max-timeout",
            "1",
            "--insecure-local-dev",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        health = wait_for_health(url)
        runtime = CodeRuntime.remote(url)
        async with runtime:
            written = await runtime.run(
                '''
await artifacts.save("remote.txt", "from satellite cli")
"ok"
''',
                timeout=1.0,
            )
            limited = await runtime.run("1 + 1", timeout=5.0)

        assert health["status"] == "ok"
        assert health["auth"] == "disabled-local-dev"
        assert health["workspace_id"] == "tenant-a"
        assert health["max_timeout"] == 1.0
        assert written.status == "ok"
        assert written.value == "ok"
        assert limited.status == "error"
        assert limited.error is not None
        assert limited.error.kind == "resource_limit"
        assert (storage_root / "workspaces" / "tenant-a" / "artifacts" / "remote.txt").read_text() == "from satellite cli"
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def test_satellite_cli_requires_bearer_token_when_auth_enabled(tmp_path: Path) -> None:
    port = free_port()
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--storage-root",
            str(tmp_path / "storage"),
            "--auth-token",
            "secret",
            "--venv",
            "none",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        wait_for_health(url)
        request = Request(url + "/sessions", data=json.dumps({"session_id": "blocked"}).encode(), method="POST")
        with pytest.raises(HTTPError) as exc_info:
            urlopen(request, timeout=5)
        assert exc_info.value.code == 401
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def test_satellite_cli_reads_auth_token_from_container_environment(tmp_path: Path) -> None:
    port = free_port()
    env = {**os.environ, "MARIONETTE_AUTH_TOKEN": "from-env"}
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--storage-root",
            str(tmp_path / "storage"),
            "--venv",
            "none",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        health = wait_for_health(url)
        assert health["auth"] == "bearer-token"
        request = Request(url + "/sessions", data=json.dumps({"session_id": "blocked"}).encode(), method="POST")
        with pytest.raises(HTTPError) as exc_info:
            urlopen(request, timeout=5)
        assert exc_info.value.code == 401
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def test_satellite_cli_prints_container_run_plan(tmp_path: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "plan",
            "--image",
            "marionette-satellite:latest",
            "--runtime",
            "podman",
            "--host-port",
            "18080",
            "--container-port",
            "8080",
            "--auth-token",
            "secret",
            "--storage-mount",
            str(tmp_path / "storage"),
            "--memory",
            "512m",
            "--cpus",
            "1.5",
        ],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    payload = json.loads(completed.stdout)
    assert payload["base_url"] == "http://127.0.0.1:18080"
    assert payload["argv"] == [
        "podman",
        "run",
        "--rm",
        "-p",
        "127.0.0.1:18080:8080",
        "-e",
        "MARIONETTE_AUTH_TOKEN=secret",
        "-v",
        f"{tmp_path / 'storage'}:/marionette/storage",
        "--memory",
        "512m",
        "--cpus",
        "1.5",
        "marionette-satellite:latest",
    ]
