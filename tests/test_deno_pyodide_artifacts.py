from __future__ import annotations

from pathlib import Path

import pytest

from marionette import Pyodide, Runtime
from marionette.artifacts import FileArtifactStore


@pytest.mark.asyncio
async def test_virtual_artifact_working_files_require_explicit_persistence(
    tmp_path: Path, deno_cache_dir: Path
) -> None:
    artifact_store = FileArtifactStore(tmp_path / "artifacts")
    runtime = Runtime(artifacts=artifact_store)
    executor = Pyodide(deno_dir=deno_cache_dir)

    async with runtime:
        async with runtime.session(executor=executor) as session:
            result = await session.run(
                """
from pathlib import Path

report = Path(artifacts.path, "reports", "summary.txt")
report.parent.mkdir(parents=True, exist_ok=True)
report.write_text("artifact hello")

await artifacts.save_file(report, name="reports/summary.txt", description="Summary report")
report.write_text("unsaved working-copy edit")
await artifacts.save("reports/from-save.txt", b"saved directly")
Path(artifacts.path, "reports", "from-save.txt").read_bytes()
""",
                timeout=120.0,
            )
            result.raise_for_status()
            assert result.value == b"saved directly"

        async with runtime.session(executor=executor) as replacement:
            restored = await replacement.run(
                """
from pathlib import Path

loaded = await artifacts.load("reports/summary.txt")
{
    "loaded": loaded,
    "staged": Path(artifacts.path, "reports", "summary.txt").read_bytes(),
}
""",
                timeout=120.0,
            )
            restored.raise_for_status()
            assert restored.value == {
                "loaded": b"artifact hello",
                "staged": b"artifact hello",
            }

    assert artifact_store.load("reports/summary.txt") == b"artifact hello"
