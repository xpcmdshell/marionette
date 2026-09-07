from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import fakeredis
import pytest

from marionette import RedisStorage, RuntimeClient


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
async def test_satellite_cli_serves_health_and_remote_sessions_with_resource_limits(
    tmp_path: Path,
) -> None:
    port = free_port()
    storage_root = tmp_path / "storage"
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--executor",
            "local",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--storage-root",
            str(storage_root),
            "--workspace-id",
            "tenant-a",
            "--python",
            sys.executable,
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
        async with RuntimeClient.connect(url, token=None, insecure=True) as client:
            async with client.session(timeout=1.0) as session:
                written = await session.run(
                    """
await artifacts.save("remote.txt", "from satellite cli")
"ok"
"""
                )
                limited = await session.run("1 + 1", timeout=5.0)

        assert health["status"] == "ok"
        assert health["auth"] == "disabled-local-dev"
        assert health["workspace_id"] == "tenant-a"
        assert health["max_timeout"] == 1.0
        assert written.status == "ok"
        assert written.value == "ok"
        assert limited.status == "error"
        assert limited.error is not None
        assert limited.error.kind == "resource_limit"
        assert (
            storage_root / "workspaces" / "tenant-a" / "artifacts" / "remote.txt"
        ).read_text() == "from satellite cli"
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


@pytest.mark.asyncio
async def test_satellite_cli_loads_declarative_tools_for_remote_sessions(tmp_path: Path) -> None:
    port = free_port()
    storage_root = tmp_path / "workspace"
    tools_dir = storage_root / "tools"
    tools_dir.mkdir(parents=True)
    (tools_dir / "text.yaml").write_text(
        f"""
name: text
description: Text helpers for satellite sessions
command:
  - {sys.executable}
  - -c
  - "import argparse,re; p=argparse.ArgumentParser(); p.add_argument('--text', required=True); a=p.parse_args(); print(re.sub(r'[^a-z0-9]+','-',a.text.lower()).strip('-'))"
recipes:
  slugify:
    description: Convert text to a slug.
    params:
      text: {{}}
""".lstrip()
    )
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--executor",
            "local",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--storage-root",
            str(storage_root),
            "--tools",
            str(tools_dir),
            "--python",
            sys.executable,
            "--insecure-local-dev",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        health = wait_for_health(url)
        async with RuntimeClient.connect(url, token=None, insecure=True) as client:
            async with client.session(timeout=5.0) as session:
                result = await session.run(
                    'await tools.text.slugify(text="Satellite Tool Loading")'
                )

        assert health["tools"] == {"count": 1, "namespaces": ["text"]}
        assert result.status == "ok"
        assert result.value == "satellite-tool-loading"
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


@pytest.mark.asyncio
async def test_satellite_cli_does_not_duplicate_workspace_tools_or_leak_paths(
    tmp_path: Path,
) -> None:
    port = free_port()
    storage_root = tmp_path / "workspace"
    tools_dir = storage_root / "tools"
    tools_dir.mkdir(parents=True)
    (tools_dir / "text.yaml").write_text(
        f"""
name: text
command:
  - {sys.executable}
  - -c
  - "print('ok')"
recipes:
  ping:
    params: {{}}
""".lstrip()
    )
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--executor",
            "local",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--storage-root",
            str(storage_root),
            "--tools",
            str(tools_dir),
            "--python",
            sys.executable,
            "--insecure-local-dev",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        health = wait_for_health(url)
        async with RuntimeClient.connect(url, token=None, insecure=True) as client:
            async with client.session(timeout=5.0) as session:
                manifest = await session.run("await tools.list()")

        assert str(tools_dir.resolve()) not in json.dumps(health)
        assert health["tools"] == {"count": 1, "namespaces": ["text"]}
        assert manifest.status == "ok"
        assert [group["name"] for group in manifest.value] == ["text"]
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
            "--executor",
            "local",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--storage-root",
            str(tmp_path / "storage"),
            "--auth-token",
            "secret",
            "--python",
            sys.executable,
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        wait_for_health(url)
        request = Request(
            url + "/sessions", data=json.dumps({"session_id": "blocked"}).encode(), method="POST"
        )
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
            "--executor",
            "local",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--storage-root",
            str(tmp_path / "storage"),
            "--python",
            sys.executable,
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
        request = Request(
            url + "/sessions", data=json.dumps({"session_id": "blocked"}).encode(), method="POST"
        )
        with pytest.raises(HTTPError) as exc_info:
            urlopen(request, timeout=5)
        assert exc_info.value.code == 401
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def test_satellite_cli_explicit_redis_namespace_overrides_environment(tmp_path: Path) -> None:
    with FakeRedisServer() as redis:
        port = free_port()
        env = {
            **os.environ,
            "MARIONETTE_REDIS_URL": redis.url,
            "MARIONETTE_REDIS_PREFIX": "env-prefix",
            "MARIONETTE_WORKSPACE_ID": "env-tenant",
        }
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "marionette.cli.satellite",
                "serve",
                "--executor",
                "local",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--redis-url",
                redis.url,
                "--redis-prefix",
                "cli-prefix",
                "--workspace-id",
                "cli-tenant",
                "--work-root",
                str(tmp_path / "work"),
                "--python",
                sys.executable,
                "--insecure-local-dev",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        url = f"http://127.0.0.1:{port}"
        try:
            health = wait_for_health(url)
            assert health["storage"] == "redis"
            assert health["workspace_id"] == "cli-tenant"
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


@pytest.mark.asyncio
async def test_satellite_cli_can_use_redis_storage_for_remote_persistence(tmp_path: Path) -> None:
    with FakeRedisServer() as redis:
        seed_storage = RedisStorage(
            url=redis.url,
            prefix="satellite-tests",
            workspace_id="redis-tenant",
            allow_runtime_deps=True,
        )
        seed_storage.dependency_manager().add("packaging")
        seed_storage.close()
        port = free_port()
        env = {
            **os.environ,
            "MARIONETTE_REDIS_URL": redis.url,
            "MARIONETTE_REDIS_PREFIX": "satellite-tests",
            "MARIONETTE_WORKSPACE_ID": "redis-tenant",
        }
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "marionette.cli.satellite",
                "serve",
                "--executor",
                "local",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--storage-root",
                str(tmp_path / "storage"),
                "--work-root",
                str(tmp_path / "work"),
                "--python",
                sys.executable,
                "--insecure-local-dev",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        url = f"http://127.0.0.1:{port}"
        try:
            health = wait_for_health(url)
            async with RuntimeClient.connect(url, token=None, insecure=True) as client:
                async with client.session(timeout=5.0) as session:
                    written = await session.run(
                        '''
await artifacts.save("redis-report.json", {"status": "persistent"})
await artifacts.save("redis-deps.json", await deps.list())
await workflows.create(
    name="redis_digest",
    source="""async def run(prefix: str) -> str:
    report = await artifacts.load("redis-report.json")
    return f'{prefix}:{report["status"]}'
""",
)
await workflows.redis_digest(prefix="container")
'''
                    )
            storage = RedisStorage(
                url=redis.url,
                prefix="satellite-tests",
                workspace_id="redis-tenant",
                allow_runtime_deps=True,
            )
            try:
                assert health["storage"] == "redis"
                assert health["workspace_id"] == "redis-tenant"
                assert written.status == "ok"
                assert written.value == "container:persistent"
                assert storage.artifact_store().load("redis-report.json") == {
                    "status": "persistent"
                }
                assert storage.artifact_store().load("redis-deps.json") == ["packaging"]
                assert [workflow["name"] for workflow in storage.workflow_library().list()] == [
                    "redis_digest"
                ]
                assert storage.dependency_store().list() == ["packaging"]
            finally:
                storage.close()
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=5)


def test_satellite_cli_requires_explicit_executor(tmp_path: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--storage-root",
            str(tmp_path / "storage"),
            "--insecure-local-dev",
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    assert completed.returncode != 0
    assert "an explicit executor is required" in completed.stderr


def test_satellite_cli_rejects_flags_from_the_other_executor(tmp_path: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--storage-root",
            str(tmp_path / "storage"),
            "--insecure-local-dev",
            "--executor",
            "pyodide",
            "--python",
            sys.executable,
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    assert completed.returncode != 0
    assert "--python configures the local Python executor" in completed.stderr
