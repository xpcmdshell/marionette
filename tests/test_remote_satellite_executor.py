from __future__ import annotations

from pathlib import Path

import pytest

from marionette import (
    CodeRuntime,
    ContainerRunPlan,
    FileStorage,
    LocalSubprocessExecutor,
    RemoteSatelliteExecutor,
    Sandbox,
    SatelliteServer,
)


@pytest.mark.asyncio
async def test_remote_satellite_executor_runs_over_authenticated_http_with_persistent_sessions_and_storage(tmp_path: Path) -> None:
    storage = FileStorage(tmp_path / "storage", workspace_id="satellite", allow_runtime_deps=True)
    server = SatelliteServer(
        runtime_factory=lambda session_id: CodeRuntime(
            executor=LocalSubprocessExecutor(workdir=tmp_path / "satellite-work" / session_id, venv="none"),
            sandbox=Sandbox.locked(),
            storage=storage,
        ),
        auth_token="secret",
        max_timeout=10.0,
    )
    await server.start()
    try:
        executor = RemoteSatelliteExecutor(base_url=server.url, auth_token="secret")
        runtime = CodeRuntime(executor=executor, sandbox=Sandbox.locked())
        second_runtime = CodeRuntime(executor=RemoteSatelliteExecutor(base_url=server.url, auth_token="secret"))

        async with runtime:
            first = await runtime.run(
                '''
counter = globals().get("counter", 0) + 1
await artifacts.save("value.txt", str(counter))
counter
''',
                timeout=10.0,
            )
            second = await runtime.run("counter", timeout=10.0)

        async with second_runtime:
            loaded = await second_runtime.run('await artifacts.load("value.txt")', timeout=10.0)

        assert first.status == "ok"
        assert first.value == 1
        assert second.status == "ok"
        assert second.value == 1
        assert loaded.status == "ok"
        assert loaded.value == "1"
    finally:
        await server.close()


@pytest.mark.asyncio
async def test_remote_satellite_executor_enforces_auth_and_resource_limits(tmp_path: Path) -> None:
    server = SatelliteServer(
        runtime_factory=lambda session_id: CodeRuntime(
            executor=LocalSubprocessExecutor(workdir=tmp_path / "work" / session_id, venv="none"),
            sandbox=Sandbox.locked(),
        ),
        auth_token="secret",
        max_timeout=1.0,
    )
    await server.start()
    try:
        unauthorized = CodeRuntime(executor=RemoteSatelliteExecutor(base_url=server.url, auth_token="wrong"))
        authorized = CodeRuntime(executor=RemoteSatelliteExecutor(base_url=server.url, auth_token="secret"))

        unauthorized_result = await unauthorized.run("1 + 1", timeout=1.0)
        limited = await authorized.run("2 + 2", timeout=5.0)
        ok = await authorized.run("3 + 4", timeout=1.0)

        assert unauthorized_result.status == "error"
        assert unauthorized_result.error.kind == "unauthorized"
        assert limited.status == "error"
        assert limited.error.kind == "resource_limit"
        assert ok.status == "ok"
        assert ok.value == 7
        assert RemoteSatelliteExecutor(base_url=server.url, auth_token="secret").capabilities(Sandbox.locked()) == {
            "executor": "remote-satellite",
            "transport": "http",
            "auth": "bearer-token",
            "enforced": {
                "files": "satellite",
                "network": "satellite",
                "commands": "satellite",
                "resources": "satellite",
            },
        }
    finally:
        await server.close()


def test_container_run_plan_builds_explicit_docker_or_podman_argv_without_shell(tmp_path: Path) -> None:
    plan = ContainerRunPlan(
        image="marionette-satellite:latest",
        host="127.0.0.1",
        container_port=8080,
        host_port=18080,
        auth_token="secret",
        storage_mount=tmp_path / "storage",
        memory="512m",
        cpus=1.5,
        runtime="podman",
    )

    assert plan.base_url == "http://127.0.0.1:18080"
    assert plan.argv() == [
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
