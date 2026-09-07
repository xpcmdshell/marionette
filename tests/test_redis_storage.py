from __future__ import annotations

import sys
from pathlib import Path

import fakeredis
import pytest

from marionette import LocalPython, RedisStorage, Runtime


@pytest.mark.asyncio
async def test_redis_storage_shares_artifacts_workflows_and_deps_by_workspace(
    tmp_path: Path,
) -> None:
    redis = fakeredis.FakeRedis()

    first = Runtime(
        storage=RedisStorage(
            client=redis, prefix="tests", workspace_id="shared", allow_runtime_deps=True
        ),
    )
    second = Runtime(
        storage=RedisStorage(
            client=redis, prefix="tests", workspace_id="shared", allow_runtime_deps=True
        ),
    )
    isolated = Runtime(
        storage=RedisStorage(
            client=redis, prefix="tests", workspace_id="isolated", allow_runtime_deps=True
        ),
    )

    async with first:
        async with first.session(
            executor=LocalPython(workdir=tmp_path / "first", python=sys.executable)
        ) as session:
            created = await session.run(
                '''
await artifacts.save("report.json", {"status": "ok"}, description="shared report")
await workflows.create(
    name="summarize",
    source="""async def run(prefix: str) -> str:
    data = await artifacts.load("report.json")
    return f'{prefix}:{data["status"]}'
""",
)
await deps.add("packaging")
"seeded"
''',
                timeout=10.0,
            )
    async with second:
        async with second.session(
            executor=LocalPython(workdir=tmp_path / "second", python=sys.executable)
        ) as session:
            shared = await session.run(
                """
artifact = await artifacts.load("report.json")
workflow = await workflows.summarize(prefix="redis")
configured_deps = await deps.list()
{"artifact": artifact, "workflow": workflow, "deps": configured_deps}
""",
                timeout=10.0,
            )
    async with isolated:
        async with isolated.session(
            executor=LocalPython(workdir=tmp_path / "isolated", python=sys.executable)
        ) as session:
            isolated_result = await session.run(
                """
{
    "artifact_exists": await artifacts.exists("report.json"),
    "workflows": [workflow["name"] for workflow in await workflows.list()],
    "deps": await deps.list(),
}
""",
                timeout=10.0,
            )

    assert created.status == "ok"
    assert shared.status == "ok"
    assert shared.value == {
        "artifact": {"status": "ok"},
        "workflow": "redis:ok",
        "deps": ["packaging"],
    }
    assert isolated_result.status == "ok"
    assert isolated_result.value == {"artifact_exists": False, "workflows": [], "deps": []}


def test_redis_storage_isolates_by_prefix_and_preserves_binary_artifacts_and_vectors() -> None:
    redis = fakeredis.FakeRedis()
    first = RedisStorage(client=redis, prefix="one", workspace_id="shared")
    second = RedisStorage(client=redis, prefix="two", workspace_id="shared")

    first.artifact_store().save("blob.bin", b"\x00abc", metadata={"kind": "binary"})
    first.vector_store().set(
        workflow_name="summarize", part="source", fingerprint="abc", vector=[0.1, 0.2]
    )

    assert first.artifact_store().load("blob.bin") == b"\x00abc"
    assert first.artifact_store().get("blob.bin")["metadata"] == {"kind": "binary"}
    assert first.vector_store().get(
        workflow_name="summarize", part="source", fingerprint="abc"
    ) == [0.1, 0.2]
    assert second.artifact_store().exists("blob.bin") is False
    assert second.vector_store().list() == []

    first.artifact_store().delete("blob.bin")
    assert first.artifact_store().exists("blob.bin") is False
