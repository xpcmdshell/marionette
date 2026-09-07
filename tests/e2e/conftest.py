from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest


@dataclass(frozen=True)
class RedisContainer:
    url: str
    name: str


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_port(port: int, process: subprocess.Popen[Any], *, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate(timeout=1)
            raise AssertionError(
                f"process exited early with {process.returncode}\nstdout:\n{stdout}\nstderr:\n{stderr}"
            )
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError as exc:
            last_error = exc
            time.sleep(0.05)
    raise AssertionError(f"timed out waiting for port {port}: {last_error}")


def wait_for_json_url(
    url: str, *, headers: dict[str, str] | None = None, timeout: float = 30.0
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            request = Request(url, headers=headers or {})
            with urlopen(request, timeout=1.0) as response:
                return dict(json.loads(response.read().decode()))
        except Exception as exc:
            last_error = exc
            time.sleep(0.1)
    raise AssertionError(f"timed out waiting for {url}: {last_error}")


def post_json(
    url: str, payload: dict[str, Any], *, headers: dict[str, str] | None = None
) -> dict[str, Any]:
    request = Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"content-type": "application/json", **(headers or {})},
        method="POST",
    )
    with urlopen(request, timeout=10.0) as response:
        return dict(json.loads(response.read().decode()))


def terminate_process(process: subprocess.Popen[Any]) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=10)


def run_module(
    *args: str, env: dict[str, str] | None = None, cwd: Path | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", *args],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={**os.environ, **(env or {})},
        cwd=cwd,
    )


@pytest.fixture
def docker_cmd() -> str:
    docker = shutil.which("docker")
    if docker is None:
        pytest.skip("Docker CLI is not installed")
    completed = subprocess.run(
        [docker, "info"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )
    if completed.returncode != 0:
        pytest.skip(
            f"Docker daemon is not available: {completed.stderr.strip() or completed.stdout.strip()}"
        )
    return docker


@pytest.fixture
def redis_container(docker_cmd: str, request: pytest.FixtureRequest) -> Iterator[RedisContainer]:
    image = "redis:7-alpine"
    name = f"marionette-e2e-redis-{request.node.name[:32].replace('_', '-')}-{os.getpid()}"
    port = free_port()
    inspected = subprocess.run(
        [docker_cmd, "image", "inspect", image],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if inspected.returncode != 0:
        pulled = subprocess.run(
            [docker_cmd, "pull", image], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )
        if pulled.returncode != 0:
            pytest.skip(
                f"Redis image {image!r} is not available and could not be pulled: {pulled.stderr.strip()}"
            )
    container_id = subprocess.check_output(
        [
            docker_cmd,
            "run",
            "--rm",
            "-d",
            "--name",
            name,
            "-p",
            f"127.0.0.1:{port}:6379",
            image,
        ],
        text=True,
    ).strip()
    try:
        _wait_for_container_redis(docker_cmd, name)
        yield RedisContainer(url=f"redis://127.0.0.1:{port}/0", name=name)
    finally:
        subprocess.run(
            [docker_cmd, "rm", "-f", container_id],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def _wait_for_container_redis(docker: str, name: str) -> None:
    deadline = time.monotonic() + 30
    last_output = ""
    while time.monotonic() < deadline:
        completed = subprocess.run(
            [docker, "exec", name, "redis-cli", "ping"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        last_output = completed.stdout
        if completed.returncode == 0 and "PONG" in completed.stdout:
            return
        time.sleep(0.2)
    raise AssertionError(f"Redis container {name} did not become ready: {last_output}")


def assert_http_unauthorized(url: str) -> None:
    try:
        urlopen(url, timeout=5.0)
    except HTTPError as exc:
        assert exc.code == 401
        return
    raise AssertionError(f"{url} unexpectedly allowed an unauthenticated request")
