from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from marionette import FileStorage, LocalPython, RedisStorage, Runtime, RuntimeClient
from marionette.workflows import Workflow

from .conftest import RedisContainer, free_port, run_module, terminate_process, wait_for_json_url

pytestmark = [pytest.mark.e2e, pytest.mark.redis, pytest.mark.docker]


@pytest.mark.asyncio
async def test_real_redis_storage_shares_state_and_enforces_workflow_versions(
    tmp_path: Path, redis_container: RedisContainer
) -> None:
    first = Runtime.from_base(
        tmp_path / "first",
        storage=RedisStorage(
            url=redis_container.url,
            prefix="e2e-storage",
            workspace_id="shared",
            allow_runtime_deps=True,
        ),
    )
    second = Runtime.from_base(
        tmp_path / "second",
        storage=RedisStorage(
            url=redis_container.url,
            prefix="e2e-storage",
            workspace_id="shared",
            allow_runtime_deps=True,
        ),
    )
    isolated = Runtime.from_base(
        tmp_path / "isolated",
        storage=RedisStorage(
            url=redis_container.url,
            prefix="e2e-storage",
            workspace_id="isolated",
            allow_runtime_deps=True,
        ),
    )

    async with first:
        async with first.session(
            executor=LocalPython(workdir=tmp_path / "first-work", python=sys.executable)
        ) as session:
            seeded = await session.run(
                '''
await artifacts.save("reports/service.json", {"state": "healthy"}, description="real Redis report")
await workflows.create(
    name="summarize_service",
    source="""async def run(prefix: str) -> str:
    report = await artifacts.load("reports/service.json")
    return f'{prefix}:{report["state"]}'
""",
)
await deps.add("packaging")
"seeded"
''',
                timeout=20.0,
            )
    async with second:
        async with second.session(
            executor=LocalPython(workdir=tmp_path / "second-work", python=sys.executable)
        ) as session:
            shared = await session.run(
                """
{
    "artifact": await artifacts.load("reports/service.json"),
    "workflow": await workflows.summarize_service(prefix="redis"),
    "deps": await deps.list(),
}
""",
                timeout=20.0,
            )
    async with isolated:
        async with isolated.session(
            executor=LocalPython(workdir=tmp_path / "isolated-work", python=sys.executable)
        ) as session:
            isolated_result = await session.run(
                """
{
    "artifact_exists": await artifacts.exists("reports/service.json"),
    "workflows": [workflow["name"] for workflow in await workflows.list()],
    "deps": await deps.list(),
}
""",
                timeout=20.0,
            )
    store = RedisStorage(
        url=redis_container.url, prefix="e2e-storage", workspace_id="versions"
    ).workflow_store()
    store.save(
        Workflow.from_source(
            name="versioned", source='async def run():\n    return "v1"\n', version=1
        )
    )
    store.save_with_expected_version(
        Workflow.from_source(
            name="versioned", source='async def run():\n    return "v2"\n', version=2
        ),
        expected_version=1,
    )
    with pytest.raises(RuntimeError, match="expected version 1, current version 2"):
        store.save_with_expected_version(
            Workflow.from_source(
                name="versioned", source='async def run():\n    return "stale"\n', version=3
            ),
            expected_version=1,
        )

    assert seeded.status == "ok"
    assert shared.status == "ok"
    assert shared.value == {
        "artifact": {"state": "healthy"},
        "workflow": "redis:healthy",
        "deps": ["packaging"],
    }
    assert isolated_result.status == "ok"
    assert isolated_result.value == {"artifact_exists": False, "workflows": [], "deps": []}


@pytest.mark.asyncio
async def test_operator_promotes_file_workspace_to_real_redis_and_satellite_reuses_it_after_restart(
    tmp_path: Path, redis_container: RedisContainer
) -> None:
    source = tmp_path / "source-workspace"
    pulled = tmp_path / "pulled-workspace"
    _write_operator_workspace(source)

    redis_args = [
        "--redis-prefix",
        "e2e-operator",
        "--workspace-id",
        "team-a",
    ]
    bootstrapped = run_module(
        "marionette.cli.store",
        "bootstrap",
        "--source",
        str(source),
        "--target",
        redis_container.url,
        "--type",
        "all",
        "--clear",
        *redis_args,
    )
    listed = run_module(
        "marionette.cli.store",
        "list",
        "--target",
        redis_container.url,
        "--type",
        "all",
        *redis_args,
    )
    pulled_result = run_module(
        "marionette.cli.store",
        "pull",
        "--target",
        redis_container.url,
        "--dest",
        str(pulled),
        "--type",
        "all",
        *redis_args,
    )

    assert json.loads(bootstrapped.stdout) == {
        "artifacts": ["reports/source.json"],
        "deps": ["packaging"],
        "tools": ["text.yaml"],
        "workflows": ["summarize"],
    }
    assert json.loads(listed.stdout) == json.loads(bootstrapped.stdout)
    assert json.loads(pulled_result.stdout) == json.loads(bootstrapped.stdout)

    with _satellite_with_real_redis(tmp_path / "satellite-one", redis_container.url) as first_url:
        async with RuntimeClient.connect(first_url, token="operator-secret") as client:
            async with client.session(timeout=20.0) as session:
                first_result = await session.run(
                    """
{
    "artifact": await artifacts.load("reports/source.json"),
    "workflow": await workflows.summarize(prefix="remote"),
}
"""
                )

    with _satellite_with_real_redis(tmp_path / "satellite-two", redis_container.url) as second_url:
        async with RuntimeClient.connect(second_url, token="operator-secret") as client:
            async with client.session(timeout=20.0) as session:
                second_result = await session.run('await workflows.summarize(prefix="restarted")')

    pulled_runtime = Runtime.from_base(pulled)
    async with pulled_runtime:
        async with pulled_runtime.session(
            executor=LocalPython(workdir=pulled / "work", python=sys.executable)
        ) as session:
            pulled_result_runtime = await session.run('await workflows.summarize(prefix="pulled")')

    assert first_result.status == "ok"
    assert first_result.value == {"artifact": {"source": "local"}, "workflow": "remote:local"}
    assert second_result.status == "ok"
    assert second_result.value == "restarted:local"
    assert pulled_result_runtime.status == "ok"
    assert pulled_result_runtime.value == "pulled:local"


@contextmanager
def _satellite_with_real_redis(root: Path, redis_url: str) -> Iterator[str]:
    root.mkdir(parents=True, exist_ok=True)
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
            "--redis-url",
            redis_url,
            "--redis-prefix",
            "e2e-operator",
            "--workspace-id",
            "team-a",
            "--work-root",
            str(root / "sessions"),
            "--python",
            sys.executable,
        ],
        cwd=root,
        env={**os.environ, "MARIONETTE_AUTH_TOKEN": "operator-secret"},
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        health = wait_for_json_url(f"{url}/health", timeout=30.0)
        assert health["storage"] == "redis"
        assert health["workspace_id"] == "team-a"
        yield url
    finally:
        terminate_process(process)


def _write_operator_workspace(base: Path) -> None:
    storage = FileStorage(base, allow_runtime_deps=True, layout="flat")
    storage.artifact_store().save(
        "reports/source.json", {"source": "local"}, description="Source report"
    )
    storage.dependency_store().add("packaging")
    (base / "tools").mkdir(parents=True, exist_ok=True)
    (base / "tools" / "text.yaml").write_text(
        f"""
name: text
type: cli
description: Text utility
command:
  - {sys.executable}
  - -c
  - "import argparse; p=argparse.ArgumentParser(); p.add_argument('--text', required=True); a=p.parse_args(); print(a.text.upper())"
recipes:
  upper:
    description: Uppercase text
    params:
      text: {{}}
""".lstrip()
    )
    (base / "workflows" / "summarize.py").write_text(
        '''"""Summarize a saved report."""

async def run(prefix: str) -> str:
    report = await artifacts.load("reports/source.json")
    return f"{prefix}:{report['source']}"
'''
    )
