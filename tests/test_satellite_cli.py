from __future__ import annotations

import argparse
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

from marionette import RedisStorage, RemotePython, Runtime, RuntimeClient
from marionette.cli.satellite import (
    ConfigError,
    build_parser,
    validate_serve_args,
)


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


def test_satellite_cli_fails_closed_without_auth(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("MARIONETTE_AUTH_TOKEN", raising=False)
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--executor",
            "local",
            "--storage-root",
            str(tmp_path / "storage"),
        ],
        check=False,
        text=True,
        capture_output=True,
    )

    assert completed.returncode == 2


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

        assert health["tools"] == {"scope": "session"}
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
    extra_tools = tmp_path / "extra-tools"
    extra_tools.mkdir()
    (extra_tools / "extra.json").write_text(
        json.dumps(
            {
                "name": "extra",
                "command": [sys.executable, "-c", "print('extra-result')"],
                "recipes": {"ping": {"params": {}}},
            }
        )
    )
    extra_alias = tmp_path / "extra-alias"
    extra_alias.symlink_to(extra_tools, target_is_directory=True)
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
            "--tools",
            str(extra_tools),
            "--tools",
            str(extra_alias),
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
                assert await session.tools.call("extra.ping") == "extra-result"

        assert str(tools_dir.resolve()) not in json.dumps(health)
        assert health["tools"] == {"scope": "session"}
        assert manifest.status == "ok"
        assert sorted(group["name"] for group in manifest.value) == ["extra", "text"]
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


@pytest.mark.asyncio
@pytest.mark.parametrize("executor", ["local", "pyodide"])
async def test_satellite_cli_factory_replaces_workspace_tools_and_loads_on_first_session(
    tmp_path: Path, executor: str
) -> None:
    port = free_port()
    storage_root = tmp_path / "workspace"
    (storage_root / "tools").mkdir(parents=True)
    (storage_root / "tools" / "unused.json").write_text("not valid JSON")
    imported = tmp_path / "factory-imported"
    (tmp_path / "cli_factory.py").write_text(
        f"""
from pathlib import Path
from marionette.tools import PythonToolProvider, ToolRegistry

Path({str(imported)!r}).write_text("imported")

def increment(value: int) -> int:
    return value + 1

async def create():
    return ToolRegistry(
        [PythonToolProvider(namespace="factory", functions={{"increment": increment}})],
        (),
    )
""".lstrip()
    )
    executor_flags = (
        ["--python", sys.executable]
        if executor == "local"
        else [
            "--deno-executable",
            os.environ.get("MARIONETTE_DENO", "deno"),
            "--deno-dir",
            str(tmp_path / "deno-cache"),
        ]
    )
    environment = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(
            path for path in (str(tmp_path), os.environ.get("PYTHONPATH")) if path
        ),
    }
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--executor",
            executor,
            "--port",
            str(port),
            "--storage-root",
            str(storage_root),
            "--auth-token",
            "test-token",
            "--tool-factory",
            "cli_factory:create",
            *executor_flags,
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=environment,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        health = wait_for_health(url)
        assert health["tools"] == {"scope": "session"}
        assert not imported.exists()
        async with RuntimeClient.connect(url, token="test-token") as client:
            async with client.session(timeout=5.0) as session:
                groups = await session.tools.list()
                direct = await session.tools.call("factory.increment", {"value": 41})
                executed = await session.run("await tools.factory.increment(value=41)")

        assert imported.exists()
        assert [group["name"] for group in groups] == ["factory"]
        assert direct == 42
        assert executed.status == "ok"
        assert executed.value == 42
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
            url + "/call", data=json.dumps({"session_id": "blocked"}).encode(), method="POST"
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
            url + "/call", data=json.dumps({"session_id": "blocked"}).encode(), method="POST"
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
        capture_output=True,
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


def _serve_args(tmp_path: Path, *argv: str) -> argparse.Namespace:
    return build_parser().parse_args(
        [
            "serve",
            "--storage-root",
            str(tmp_path / "storage"),
            "--insecure-local-dev",
            *argv,
        ]
    )


def test_satellite_cli_requires_explicit_executor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("MARIONETTE_AUTH_TOKEN", raising=False)
    with pytest.raises(ConfigError):
        validate_serve_args(_serve_args(tmp_path))


@pytest.mark.parametrize(
    "argv",
    [
        ("--executor", "pyodide", "--python", sys.executable),
        ("--executor", "local", "--deno-dir", "deno-cache"),
        ("--executor", "local", "--sandbox-fs", "vfs"),
        ("--executor", "local", "--microsandbox-image", "python:3.13"),
        ("--executor", "pyodide", "--microsandbox-network", "none"),
        ("--executor", "microsandbox", "--python", sys.executable),
        ("--executor", "microsandbox", "--work-root", "workers"),
    ],
)
def test_satellite_cli_rejects_flags_from_the_other_executor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    argv: tuple[str, ...],
) -> None:
    monkeypatch.delenv("MARIONETTE_AUTH_TOKEN", raising=False)
    with pytest.raises(ConfigError):
        validate_serve_args(_serve_args(tmp_path, *argv))


@pytest.mark.parametrize(
    ("flag", "value"),
    [
        ("--microsandbox-cpus", "0"),
        ("--microsandbox-cpus", "-1"),
        ("--microsandbox-memory-mb", "0"),
        ("--microsandbox-memory-mb", "-1"),
    ],
)
def test_satellite_cli_rejects_non_positive_microsandbox_resources(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    flag: str,
    value: str,
) -> None:
    monkeypatch.delenv("MARIONETTE_AUTH_TOKEN", raising=False)
    with pytest.raises(ConfigError):
        validate_serve_args(_serve_args(tmp_path, "--executor", "microsandbox", flag, value))


@pytest.mark.parametrize("executor", ["local", "pyodide", "microsandbox"])
def test_satellite_cli_rejects_factory_with_explicit_tools(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, executor: str
) -> None:
    monkeypatch.delenv("MARIONETTE_AUTH_TOKEN", raising=False)
    with pytest.raises(ConfigError):
        validate_serve_args(
            _serve_args(
                tmp_path,
                "--executor",
                executor,
                "--tool-factory",
                "cli_factory:create",
                "--tools",
                str(tmp_path),
            )
        )


def test_satellite_cli_rejects_retired_backend_factory_option(tmp_path: Path) -> None:
    with pytest.raises(SystemExit) as error:
        _serve_args(
            tmp_path,
            "--executor",
            "microsandbox",
            "--microsandbox-tool-factory",
            "cli_factory:create",
        )
    assert error.value.code == 2


@pytest.mark.asyncio
async def test_satellite_cli_local_without_tools_serves_remote_python_workers(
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
            "--port",
            str(port),
            "--storage-root",
            str(storage_root),
            "--auth-token",
            "test-token",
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
        async with Runtime() as runtime:
            async with runtime.session(
                executor=RemotePython(url, token="test-token"), timeout=10.0
            ) as session:
                result = await session.run("6 * 7")
                result.raise_for_status()
                assert result.value == 42
                assert await session.tools.list() == []
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)
