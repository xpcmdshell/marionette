from __future__ import annotations

from pathlib import Path

import pytest

from marionette import Pyodide, Runtime
from marionette.artifacts import MemoryArtifactStore


@pytest.mark.asyncio
async def test_artifacts_use_pluggable_storage_backend(
    tmp_path: Path, deno_cache_dir: Path
) -> None:
    artifact_store = MemoryArtifactStore()

    runtime = Runtime(artifacts=artifact_store)

    async with runtime:
        async with runtime.session(executor=Pyodide(deno_dir=deno_cache_dir)) as session:
            result = await session.run(
                """
from pathlib import Path

path = Path(artifacts.path, "notes.txt")
path.write_text("memory-backed")

saved = await artifacts.save_file(path, description="Stored in memory")
loaded = (await artifacts.load("notes.txt")).decode()

{"saved": saved["name"], "loaded": loaded}
""",
                timeout=120.0,
            )

    assert result.status == "ok"
    assert result.value == {"saved": "notes.txt", "loaded": "memory-backed"}
    assert artifact_store.load("notes.txt") == b"memory-backed"


@pytest.mark.asyncio
async def test_save_file_reads_caller_local_bytes(tmp_path: Path) -> None:
    artifact_store = MemoryArtifactStore()
    runtime = Runtime(artifacts=artifact_store)
    source = tmp_path / "report.txt"
    source.write_text("file-backed")

    async with runtime:
        saved = await runtime.artifacts.save_file(source, description="caller bytes")
        loaded = await runtime.artifacts.load("report.txt")

    assert saved["name"] == "report.txt"
    assert saved["description"] == "caller bytes"
    assert loaded == b"file-backed"
    assert artifact_store.load("report.txt") == b"file-backed"
