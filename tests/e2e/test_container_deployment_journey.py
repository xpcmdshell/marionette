from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from marionette import RuntimeClient

from .conftest import free_port, wait_for_json_url

pytestmark = [pytest.mark.e2e, pytest.mark.docker, pytest.mark.redis]


@pytest.mark.asyncio
async def test_hosted_satellite_container_uses_real_redis_and_survives_satellite_restart(
    tmp_path: Path, docker_cmd: str
) -> None:
    image = f"marionette-e2e-satellite:{os.getpid()}"
    _docker(docker_cmd, "build", "-f", "examples/hosted_deployment/Dockerfile", "-t", image, ".")
    network = _docker_stdout(docker_cmd, "network", "create", f"marionette-e2e-{os.getpid()}")
    redis_name = f"marionette-e2e-redis-net-{os.getpid()}"
    redis_id = _docker_stdout(
        docker_cmd,
        "run",
        "--rm",
        "-d",
        "--name",
        redis_name,
        "--network",
        network,
        "redis:7-alpine",
    )
    try:
        _wait_for_container_redis(docker_cmd, redis_name)
        first = _SatelliteContainer(docker_cmd, image=image, network=network, port=free_port())
        with first:
            async with RuntimeClient.connect(first.url, token="container-secret") as client:
                async with client.session(timeout=30.0) as session:
                    written = await session.run(
                        '''
await artifacts.save("container/state.json", {"value": "persisted"})
await workflows.create(
    name="container_status",
    source="""async def run(prefix: str) -> str:
    state = await artifacts.load("container/state.json")
    return f'{prefix}:{state["value"]}'
""",
)
await workflows.container_status(prefix="first")
'''
                    )
        second = _SatelliteContainer(docker_cmd, image=image, network=network, port=free_port())
        with second:
            async with RuntimeClient.connect(second.url, token="container-secret") as client:
                async with client.session(timeout=30.0) as session:
                    restored = await session.run(
                        'await workflows.container_status(prefix="second")'
                    )

        assert written.status == "ok"
        assert written.value == "first:persisted"
        assert restored.status == "ok"
        assert restored.value == "second:persisted"
    finally:
        _docker(docker_cmd, "rm", "-f", redis_id, check=False)
        _docker(docker_cmd, "network", "rm", network, check=False)
        _docker(docker_cmd, "image", "rm", image, check=False)


class _SatelliteContainer:
    def __init__(self, docker: str, *, image: str, network: str, port: int) -> None:
        self.docker = docker
        self.image = image
        self.network = network
        self.port = port
        self.url = f"http://127.0.0.1:{port}"
        self.container_id: str | None = None

    def __enter__(self) -> _SatelliteContainer:
        self.container_id = _docker_stdout(
            self.docker,
            "run",
            "-d",
            "--network",
            self.network,
            "-p",
            f"127.0.0.1:{self.port}:8080",
            "-e",
            "MARIONETTE_AUTH_TOKEN=container-secret",
            "-e",
            "MARIONETTE_REDIS_URL=redis://marionette-e2e-redis-net-%s:6379/0" % os.getpid(),
            "-e",
            "MARIONETTE_REDIS_PREFIX=e2e-container",
            "-e",
            "MARIONETTE_WORKSPACE_ID=hosted",
            self.image,
        )
        try:
            wait_for_json_url(f"{self.url}/health", timeout=90.0)
        except BaseException as exc:
            logs = _docker(self.docker, "logs", self.container_id, check=False)
            _docker(self.docker, "rm", "-f", self.container_id, check=False)
            self.container_id = None
            output = "\n".join(part for part in (logs.stdout, logs.stderr) if part).strip()
            raise AssertionError(
                f"Satellite container failed readiness: {exc}\nContainer logs:\n{output}"
            ) from exc
        return self

    def __exit__(self, *_exc: object) -> None:
        if self.container_id is not None:
            _docker(self.docker, "rm", "-f", self.container_id, check=False)


def _wait_for_container_redis(docker: str, name: str) -> None:
    import time

    deadline = time.monotonic() + 30
    output = ""
    while time.monotonic() < deadline:
        completed = subprocess.run(
            [docker, "exec", name, "redis-cli", "ping"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        output = completed.stdout
        if completed.returncode == 0 and "PONG" in output:
            return
        time.sleep(0.2)
    raise AssertionError(f"Redis did not become ready: {output}")


def _docker_stdout(docker: str, *args: str) -> str:
    return _docker(docker, *args).stdout.strip()


def _docker(docker: str, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [docker, *args], check=check, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
