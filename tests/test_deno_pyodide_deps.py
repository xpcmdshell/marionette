from __future__ import annotations

import json
from pathlib import Path

import pytest

from marionette import (
    CodeRuntime,
    DenoPyodideExecutor,
    DependencyManager,
    FileDependencyStore,
    MemoryDependencyStore,
    Sandbox,
)


@pytest.mark.asyncio
async def test_preconfigured_dependencies_can_sync_when_runtime_changes_are_disabled(tmp_path: Path) -> None:
    deps = DependencyManager(
        store=MemoryDependencyStore(["packaging"]),
        allow_runtime=False,
    )
    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox(files="deny", network="deps-only", commands="deny"),
        deps=deps,
    )

    async with runtime:
        result = await runtime.run(
            '''
listed = await deps.list()
sync_result = await deps.sync()

from packaging.version import parse
parsed = str(parse("1.2.3"))

try:
    await deps.add("idna")
except Exception as exc:
    add_error = str(exc)
else:
    add_error = None

try:
    await deps.remove("packaging")
except Exception as exc:
    remove_error = str(exc)
else:
    remove_error = None

{
    "listed": listed,
    "sync": sync_result,
    "parsed": parsed,
    "add_error": add_error,
    "remove_error": remove_error,
    "after_denied_changes": await deps.list(),
}
''',
            timeout=120.0,
        )

    assert result.status == "ok"
    assert result.value["listed"] == ["packaging"]
    assert result.value["parsed"] == "1.2.3"
    assert result.value["sync"]["failed"] == []
    assert "Runtime dependency installation is disabled" in result.value["add_error"]
    assert "Runtime dependency modification is disabled" in result.value["remove_error"]
    assert result.value["after_denied_changes"] == ["packaging"]
    assert deps.list() == ["packaging"]


@pytest.mark.asyncio
async def test_runtime_dependencies_can_be_added_removed_and_validated(tmp_path: Path) -> None:
    deps = DependencyManager(store=MemoryDependencyStore(), allow_runtime=True)
    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox(files="deny", network="deps-only", commands="deny"),
        deps=deps,
    )

    async with runtime:
        result = await runtime.run(
            '''
added = await deps.add("PACKAGING")
after_add = await deps.list()
removed = await deps.remove("packaging")
after_remove = await deps.list()

validation_errors = []
for spec in [
    "requests @ https://example.invalid/requests.whl",
    "requests; python_version >= '3.12'",
    "-r requirements.txt",
]:
    try:
        await deps.add(spec)
    except Exception as exc:
        validation_errors.append(str(exc))
    else:
        validation_errors.append(None)

{
    "added": added,
    "after_add": after_add,
    "removed": removed,
    "after_remove": after_remove,
    "validation_errors": validation_errors,
}
''',
            timeout=120.0,
        )

    assert result.status == "ok"
    assert result.value["added"]["failed"] == []
    assert result.value["after_add"] == ["packaging"]
    assert result.value["removed"] == {
        "removed": ["packaging"],
        "not_found": [],
        "failed": [],
        "removed_from_config": True,
    }
    assert result.value["after_remove"] == []
    assert all(error and "Invalid package" in error for error in result.value["validation_errors"])
    assert deps.list() == []


@pytest.mark.asyncio
async def test_file_dependency_store_persists_across_independent_runtimes(tmp_path: Path) -> None:
    deps_path = tmp_path / "deps"

    writer_deps = DependencyManager(
        store=FileDependencyStore(deps_path),
        allow_runtime=True,
    )
    writer = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "writer-deno-cache"),
        sandbox=Sandbox(files="deny", network="deps-only", commands="deny"),
        deps=writer_deps,
    )
    async with writer:
        written = await writer.run(
            '''
await deps.add("packaging")
await deps.list()
''',
            timeout=120.0,
        )

    reader_deps = DependencyManager(
        store=FileDependencyStore(deps_path),
        allow_runtime=False,
    )
    reader = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "reader-deno-cache"),
        sandbox=Sandbox(files="deny", network="deps-only", commands="deny"),
        deps=reader_deps,
    )
    async with reader:
        read = await reader.run(
            '''
listed = await deps.list()
sync_result = await deps.sync()
status = await deps.status()
from packaging.requirements import Requirement
{"listed": listed, "name": Requirement("packaging").name, "failed": sync_result["failed"], "status": status}
''',
            timeout=120.0,
        )

    assert written.status == "ok"
    assert written.value == ["packaging"]
    assert read.status == "ok"
    assert read.value["listed"] == ["packaging"]
    assert read.value["name"] == "packaging"
    assert read.value["failed"] == []
    assert read.value["status"] == {
        "packages": ["packaging"],
        "hash": "71669691cb0b0f1bf662939c0db0782fb1a71b103bba2564051bb58bf0e303e6",
        "runtime_mutation": "disabled",
        "store": "FileDependencyStore",
        "metadata": {
            "version": 1,
            "packages": ["packaging"],
            "hash": "71669691cb0b0f1bf662939c0db0782fb1a71b103bba2564051bb58bf0e303e6",
        },
    }
    assert (deps_path / "requirements.txt").read_text() == "packaging\n"
    assert json.loads((deps_path / "requirements.lock.json").read_text()) == {
        "version": 1,
        "packages": ["packaging"],
        "hash": "71669691cb0b0f1bf662939c0db0782fb1a71b103bba2564051bb58bf0e303e6",
    }


def test_dependency_status_regenerates_stale_file_lock_metadata(tmp_path: Path) -> None:
    store = FileDependencyStore(tmp_path / "deps")
    store.add("packaging")
    store.requirements_path.write_text("idna\n")

    status = DependencyManager(store=store).status()

    assert status["packages"] == ["idna"]
    assert status["metadata"] == {
        "version": 1,
        "packages": ["idna"],
        "hash": "de30d2f3e9e48193e55188b7fece1776250f00f27d96c279c7e6afbf35b461e1",
    }
    assert json.loads(store.metadata_path.read_text()) == status["metadata"]


def test_dependency_store_protocol_does_not_require_optional_metadata() -> None:
    from marionette.dependencies import DependencyStore

    class CustomStore:
        def list(self) -> list[str]:
            return []

        def add(self, package: str) -> str:
            return package

        def remove(self, package: str) -> bool:
            return False

        def clear(self) -> None:
            return None

        def hash(self) -> str:
            return ""

    assert isinstance(CustomStore(), DependencyStore)


def test_deno_micropip_fallback_snippet_uses_valid_top_level_await() -> None:
    worker_source = Path("src/marionette/executors/deno_runner/worker.ts").read_text()

    assert "import micropip\nawait micropip.install(__MARIONETTE_DEP_SPEC__)" in worker_source
    assert "import micropip\n    await micropip.install(__MARIONETTE_DEP_SPEC__)" not in worker_source
