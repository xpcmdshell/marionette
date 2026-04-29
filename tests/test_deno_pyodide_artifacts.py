from __future__ import annotations

from pathlib import Path

import pytest

from marionette import CodeRuntime, DenoPyodideExecutor, FileArtifactStore, Sandbox


@pytest.mark.asyncio
async def test_sandboxed_python_uses_artifacts_as_filesystem_path(tmp_path: Path) -> None:
    artifact_store = FileArtifactStore(tmp_path / "artifacts")
    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
        artifacts=artifact_store,
    )

    async with runtime:
        result = await runtime.run(
            """
from pathlib import Path

report = Path(artifacts.path, "reports", "summary.txt")
report.parent.mkdir(parents=True, exist_ok=True)
report.write_text("artifact hello")

metadata = await artifacts.register("reports/summary.txt", description="Summary report")
loaded = await artifacts.load("reports/summary.txt")

{"loaded": loaded, "path": metadata["path"], "name": metadata["name"]}
""",
            timeout=120.0,
        )

    assert result.status == "ok"
    assert result.value == {
        "loaded": "artifact hello",
        "path": "reports/summary.txt",
        "name": "reports/summary.txt",
    }
    assert artifact_store.load("reports/summary.txt") == "artifact hello"
