from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from marionette import (
    FileStorage,
    LocalPython,
    OutputBudget,
    RedisStorage,
    Runtime,
    RuntimeClient,
)
from marionette.approvals import ApprovalManager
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


@pytest.mark.asyncio
async def test_real_redis_approval_store_atomic_contention_and_manifest_satellite(
    tmp_path: Path, redis_container: RedisContainer
) -> None:
    from concurrent.futures import ThreadPoolExecutor

    # 1. Real multi-connection WATCH/MULTI atomic single-use approval consumption on Redis.
    seed_storage = RedisStorage(url=redis_container.url, prefix="e2e-approvals", workspace_id="ops")
    try:
        mgr = ApprovalManager(seed_storage.approval_store())
        req = mgr.create(
            action="billing.refund",
            arguments={"charge_id": "ch_real_redis", "amount": 5000},
            rule_id="finance",
            reason="Requires finance sign-off",
            caller="interpreter",
            session_id="s-seed",
            context={"tenant_id": "acme"},
        )
        mgr.approve(req.id, approver="finance@acme.com", note="Verified")

        def attempt_consume(_index: int) -> bool:
            conn = RedisStorage(url=redis_container.url, prefix="e2e-approvals", workspace_id="ops")
            try:
                return (
                    ApprovalManager(conn.approval_store()).consume_matching(
                        action="billing.refund",
                        arguments={"charge_id": "ch_real_redis", "amount": 5000},
                        context={"tenant_id": "acme"},
                        match_context_keys=("tenant_id",),
                    )
                    is not None
                )
            finally:
                conn.close()

        with ThreadPoolExecutor(max_workers=8) as pool:
            winners = list(pool.map(attempt_consume, range(8)))
        assert sum(winners) == 1
        final = mgr.get(req.id)
        assert final is not None and final.status == "consumed"
    finally:
        seed_storage.close()

    # 2. Live marionette-satellite serve --config marionette.toml backed by real Redis.
    manifest = tmp_path / "marionette.toml"
    manifest.write_text(
        f"""
[workspace]
storage = "redis"
redis_url = "${{E2E_MANIFEST_REDIS_URL}}"
redis_prefix = "e2e-manifest"
workspace_id = "prod"

[executor]
type = "local"
python = "{sys.executable}"

[deps]
sync_on_start = false

[policy]
max_tool_calls_per_run = 10

[[policy.rules]]
action = "artifacts.delete"
effect = "deny"
rule_id = "no-delete"
reason = "Blocked by Redis manifest"

[output_budget]
max_value_bytes = 200
artifact_prefix = "_redis_spilled"
""".lstrip(),
        encoding="utf-8",
    )
    port = free_port()
    token = "real-redis-manifest-token"
    env = {**os.environ, "E2E_MANIFEST_REDIS_URL": redis_container.url}
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--config",
            str(manifest),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--auth-token",
            token,
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        health = wait_for_json_url(f"http://127.0.0.1:{port}/health")
        assert health["storage"] == "redis"

        async with RuntimeClient.connect(f"http://127.0.0.1:{port}", token=token) as client:
            async with client.agent_session(
                output_budget=OutputBudget(max_value_bytes=200, artifact_prefix="_redis_spilled")
            ) as agent:
                py_tool, _ = agent.as_tools()
                spilled = await py_tool(code='[{"i": i, "v": "x" * 20} for i in range(25)]')
                assert spilled["status"] == "ok"
                artifact_name = spilled["spilled"]["value"]["artifact"]
                assert artifact_name.startswith("_redis_spilled/")

                reloaded = await py_tool(code=f"len(await artifacts.load({artifact_name!r}))")
                assert reloaded["status"] == "ok"
                assert reloaded["value"] == 25

                denied = await py_tool(code=f"await artifacts.delete({artifact_name!r})")
                assert denied["status"] == "error"
                assert "no-delete" in denied["error"]["message"]
    finally:
        terminate_process(process)
