from __future__ import annotations

from pathlib import Path

import pytest

from marionette import ArtifactStore, CodeRuntime, DenoPyodideExecutor, MemoryArtifactStore, Sandbox


@pytest.mark.asyncio
async def test_artifacts_use_pluggable_storage_backend(tmp_path: Path) -> None:
    artifact_store = MemoryArtifactStore()

    assert isinstance(artifact_store, ArtifactStore)

    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
        artifacts=artifact_store,
    )

    async with runtime:
        result = await runtime.run(
            """
from pathlib import Path

path = Path(artifacts.path, "notes.txt")
path.write_text("memory-backed")

registered = await artifacts.register("notes.txt", description="Stored in memory")
loaded = await artifacts.load("notes.txt")

{"registered": registered["name"], "loaded": loaded}
""",
            timeout=120.0,
        )

    assert result.status == "ok"
    assert result.value == {"registered": "notes.txt", "loaded": "memory-backed"}
    assert artifact_store.load("notes.txt") == "memory-backed"
