from __future__ import annotations

from pathlib import Path

import pytest

from marionette import CodeRuntime, DenoPyodideExecutor, FileArtifactStore, FileStorage, Sandbox


@pytest.mark.asyncio
async def test_file_storage_wires_artifacts_workflows_and_dependencies(tmp_path: Path) -> None:
    storage = FileStorage(tmp_path / "storage", workspace_id="client-a", allow_runtime_deps=True)

    writer = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "writer-deno-cache"),
        sandbox=Sandbox(files="deny", network="deps-only", commands="deny"),
        storage=storage,
    )
    async with writer:
        written = await writer.run(
            '''
await artifacts.save("reports/summary.txt", "hello from client a")
await workflows.create(
    name="format_summary",
    description="Format a stored summary",
    source="""async def run(prefix: str) -> str:
    loaded = await artifacts.load("reports/summary.txt")
    return f'{prefix}:{loaded}'
""",
)
await deps.add("packaging")

{
    "artifact_names": [artifact["name"] for artifact in await artifacts.list()],
    "workflow_names": [workflow["name"] for workflow in await workflows.list()],
    "deps": await deps.list(),
}
''',
            timeout=120.0,
        )

    reader = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "reader-deno-cache"),
        sandbox=Sandbox(files="deny", network="deps-only", commands="deny"),
        storage=FileStorage(tmp_path / "storage", workspace_id="client-a", allow_runtime_deps=False),
    )
    async with reader:
        read = await reader.run(
            '''
sync = await deps.sync()
artifact = await artifacts.load("reports/summary.txt")
workflow_result = await workflows.format_summary(prefix="READ")
deps_list = await deps.list()

{
    "artifact": artifact,
    "workflow_result": workflow_result,
    "deps": deps_list,
    "sync_failed": sync["failed"],
}
''',
            timeout=120.0,
        )

    assert written.status == "ok"
    assert written.value == {
        "artifact_names": ["reports/summary.txt"],
        "workflow_names": ["format_summary"],
        "deps": ["packaging"],
    }
    assert read.status == "ok"
    assert read.value == {
        "artifact": "hello from client a",
        "workflow_result": "READ:hello from client a",
        "deps": ["packaging"],
        "sync_failed": [],
    }
    assert storage.workspace_path == (tmp_path / "storage" / "workspaces" / "client-a").resolve()
    assert storage.artifacts_path == storage.workspace_path / "artifacts"
    assert storage.workflows_path == storage.workspace_path / "workflows"
    assert storage.deps_path == storage.workspace_path / "deps"
    assert storage.vector_path == storage.workspace_path / "vectors"


@pytest.mark.asyncio
async def test_file_storage_isolates_different_workspaces(tmp_path: Path) -> None:
    writer = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "writer-deno-cache"),
        sandbox=Sandbox.locked(),
        storage=FileStorage(tmp_path / "storage", workspace_id="tenant-a"),
    )
    async with writer:
        created = await writer.run(
            '''
await artifacts.save("shared.txt", "tenant-a")
await workflows.create(
    name="tenant_marker",
    source="""async def run() -> str:
    return await artifacts.load("shared.txt")
""",
)
''',
            timeout=120.0,
        )

    reader = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "reader-deno-cache"),
        sandbox=Sandbox.locked(),
        storage=FileStorage(tmp_path / "storage", workspace_id="tenant-b"),
    )
    async with reader:
        isolated = await reader.run(
            '''
{
    "artifacts": await artifacts.list(),
    "workflows": await workflows.list(),
    "deps": await deps.list(),
}
''',
            timeout=120.0,
        )

    assert created.status == "ok"
    assert isolated.status == "ok"
    assert isolated.value == {"artifacts": [], "workflows": [], "deps": []}
    assert (tmp_path / "storage" / "workspaces" / "tenant-a" / "artifacts" / "shared.txt").exists()
    assert not (tmp_path / "storage" / "workspaces" / "tenant-b" / "artifacts" / "shared.txt").exists()


@pytest.mark.asyncio
async def test_explicit_runtime_stores_override_storage_defaults(tmp_path: Path) -> None:
    storage = FileStorage(tmp_path / "storage", workspace_id="client-a")
    artifact_override = FileArtifactStore(tmp_path / "explicit-artifacts")
    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
        storage=storage,
        artifacts=artifact_override,
    )

    async with runtime:
        result = await runtime.run(
            '''
await artifacts.save("override.txt", "explicit")
await artifacts.load("override.txt")
''',
            timeout=120.0,
        )

    assert result.status == "ok"
    assert result.value == "explicit"
    assert (tmp_path / "explicit-artifacts" / "override.txt").exists()
    assert not (storage.artifacts_path / "override.txt").exists()


def test_file_storage_rejects_workspace_ids_that_escape_root(tmp_path: Path) -> None:
    for workspace_id in ("../escape", "a/b", "", ".", "work space"):
        with pytest.raises(ValueError):
            FileStorage(tmp_path / "storage", workspace_id=workspace_id)
