from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pytest

from marionette import (
    CodeRuntime,
    DependencyManager,
    ErrorInfo,
    FileArtifactStore,
    FileStorage,
    LocalSubprocessExecutor,
    RunResult,
    Sandbox,
    SatelliteServer,
)


def write_workspace(base: Path) -> None:
    (base / "tools").mkdir(parents=True)
    (base / "workflows").mkdir(parents=True)
    (base / "requirements.txt").write_text("packaging\n")
    (base / "tools" / "text.yaml").write_text(
        f"""
name: text
description: Text utilities for constructor tests
command:
  - {sys.executable}
  - -c
  - "import argparse,re; p=argparse.ArgumentParser(); p.add_argument('--text', required=True); a=p.parse_args(); print(re.sub(r'[^a-z0-9]+','-',a.text.lower()).strip('-'))"
recipes:
  slugify:
    description: Convert text to a slug
    params:
      text: {{}}
""".lstrip()
    )
    (base / "workflows" / "greet.py").write_text(
        '''"""Greet a named target."""

async def run(name: str) -> str:
    return f"hello {name}"
'''
    )


@pytest.mark.asyncio
async def test_from_base_auto_discovers_workspace_resources_and_persists_state(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)

    runtime = CodeRuntime.from_base(base, venv="none", allow_runtime_deps=False)
    async with runtime:
        created = await runtime.run(
            '''
slug = await tools.text.slugify(text="Hello Marionette!")
greeting = await workflows.greet(name=slug)
await artifacts.save("reports/summary.json", {"slug": slug, "greeting": greeting})
{
    "slug": slug,
    "greeting": greeting,
    "deps": await deps.list(),
    "tools": [tool["name"] for tool in await tools.list()],
    "workflows": [workflow["name"] for workflow in await workflows.list()],
}
''',
            timeout=30.0,
        )

    assert created.status == "ok"
    assert created.value == {
        "slug": "hello-marionette",
        "greeting": "hello hello-marionette",
        "deps": ["packaging"],
        "tools": ["text"],
        "workflows": ["greet"],
    }
    assert (base / "artifacts" / "reports" / "summary.json").exists()
    assert (base / "requirements.txt").read_text() == "packaging\n"

    reopened = CodeRuntime.from_base(base, venv="none")
    async with reopened:
        loaded = await reopened.run(
            '''
{
    "artifact": await artifacts.load("reports/summary.json"),
    "workflow": await workflows.greet(name="again"),
    "deps": await deps.list(),
}
''',
            timeout=30.0,
        )

    assert loaded.status == "ok"
    assert loaded.value == {
        "artifact": {"slug": "hello-marionette", "greeting": "hello hello-marionette"},
        "workflow": "hello again",
        "deps": ["packaging"],
    }


@pytest.mark.asyncio
async def test_runtime_sdk_convenience_methods_mirror_agent_namespaces(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)

    offline_runtime = CodeRuntime.from_base(base, venv="none", allow_runtime_deps=True)
    offline_added_dep = await offline_runtime.add_dep("packaging")
    assert offline_added_dep == {
        "package": "packaging",
        "synced": False,
        "installed": [],
        "already_present": [],
        "failed": [],
        "diagnostics": [],
    }

    runtime = CodeRuntime.from_base(base, venv="none", allow_runtime_deps=True)
    async with runtime:
        tools = await runtime.list_tools()
        matching_tools = await runtime.search_tools("slug", limit=1)
        created_workflow = await runtime.create_workflow(
            name="farewell",
            source='''"""Say goodbye."""

async def run(name: str) -> str:
    return f"goodbye {name}"
''',
            description="Say goodbye to a person.",
            tags=("demo",),
        )
        workflow_result = await runtime.run('await workflows.farewell(name="Ada")', timeout=30.0)
        matching_workflows = await runtime.search_workflows("goodbye", limit=1)
        saved_artifact = await runtime.save_artifact(
            "sdk/report.json",
            {"workflow": workflow_result.value},
            description="SDK-created report",
        )
        loaded_artifact = await runtime.load_artifact("sdk/report.json")
        added_dep = await runtime.add_dep("packaging")
        imported_dep = await runtime.run('from packaging.version import parse\nstr(parse("1.2.3"))', timeout=30.0)
        deps_status = await runtime.deps_status()
        removed_dep = await runtime.remove_dep("packaging")
        deleted_workflow = await runtime.delete_workflow("farewell")

    assert [tool["name"] for tool in tools] == ["text.slugify"]
    assert [tool["name"] for tool in matching_tools] == ["text.slugify"]
    assert created_workflow["name"] == "farewell"
    assert workflow_result.value == "goodbye Ada"
    assert [workflow["name"] for workflow in matching_workflows] == ["farewell"]
    assert saved_artifact["name"] == "sdk/report.json"
    assert loaded_artifact == {"workflow": "goodbye Ada"}
    assert added_dep["failed"] == []
    assert imported_dep.value == "1.2.3"
    assert deps_status["packages"] == ["packaging"]
    assert removed_dep is True
    assert deleted_workflow is True


def test_from_base_uses_nested_storage_for_named_workspaces(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    runtime = CodeRuntime.from_base(base, workspace_id="tenant-a", venv="none")

    assert isinstance(runtime.storage, FileStorage)
    assert runtime.storage.workspace_path == (base / "workspaces" / "tenant-a").resolve()
    assert runtime.storage.artifacts_path == runtime.storage.workspace_path / "artifacts"

    with pytest.raises(ValueError, match="flat file storage layout"):
        FileStorage(base, workspace_id="tenant-a", layout="flat")


@pytest.mark.asyncio
async def test_local_constructor_keeps_simple_defaults_but_allows_explicit_overrides(tmp_path: Path) -> None:
    base = tmp_path / "workspace"
    write_workspace(base)
    storage_override = FileStorage(tmp_path / "explicit-storage", workspace_id="tenant-a", allow_runtime_deps=False)
    artifact_override = FileArtifactStore(tmp_path / "explicit-artifacts")

    runtime = CodeRuntime.local(
        base,
        venv="none",
        storage=storage_override,
        artifacts=artifact_override,
        sandbox=Sandbox(files="allow", network="allow", commands="deny"),
    )

    assert isinstance(runtime.executor, LocalSubprocessExecutor)
    assert runtime.sandbox.files == "allow"
    assert runtime.storage is storage_override
    assert runtime.artifacts is artifact_override

    async with runtime:
        result = await runtime.run(
            '''
slug = await tools.text.slugify(text="Override Store")
await artifacts.save("override.txt", slug)
{"slug": slug, "deps": await deps.list()}
''',
            timeout=30.0,
        )

    assert result.status == "ok"
    assert result.value == {"slug": "override-store", "deps": []}
    assert (tmp_path / "explicit-artifacts" / "override.txt").exists()
    assert not (base / "artifacts" / "override.txt").exists()


@pytest.mark.asyncio
async def test_remote_constructor_connects_to_authenticated_satellite(tmp_path: Path) -> None:
    storage = FileStorage(tmp_path / "storage", workspace_id="remote", allow_runtime_deps=True)
    server = SatelliteServer(
        runtime_factory=lambda session_id: CodeRuntime.local(
            tmp_path / "satellite" / session_id,
            venv="none",
            storage=storage,
            sandbox=Sandbox.locked(),
        ),
        auth_token="secret",
        max_timeout=10.0,
    )
    await server.start()
    try:
        runtime = CodeRuntime.remote(server.url, auth_token="secret", sandbox=Sandbox.locked())
        async with runtime:
            written = await runtime.run(
                '''
await artifacts.save("remote.txt", "saved remotely")
"ok"
''',
                timeout=10.0,
            )

        reader = CodeRuntime.remote(server.url, auth_token="secret")
        async with reader:
            loaded = await reader.run('await artifacts.load("remote.txt")', timeout=10.0)

        assert written.status == "ok"
        assert written.value == "ok"
        assert loaded.status == "ok"
        assert loaded.value == "saved remotely"
    finally:
        await server.close()


class RecordingSession:
    def __init__(self, result: RunResult) -> None:
        self.result = result
        self.runs: list[tuple[str, float | None]] = []
        self.closed = False

    async def run(self, code: str, *, timeout: float | None) -> RunResult:
        self.runs.append((code, timeout))
        return self.result

    async def close(self) -> None:
        self.closed = True


class RecordingExecutor:
    def __init__(self, session: RecordingSession) -> None:
        self.session = session

    async def open(self, **_: Any) -> RecordingSession:
        return self.session


@pytest.mark.asyncio
async def test_sync_deps_on_start_runs_once_and_cleans_up_on_failure() -> None:
    successful_session = RecordingSession(RunResult(status="ok", value={"installed": [], "failed": []}))
    successful = CodeRuntime(
        executor=RecordingExecutor(successful_session),
        deps=DependencyManager(),
        default_timeout=7.0,
        sync_deps_on_start=True,
    )

    await successful.start()
    assert successful_session.runs == [("await deps.sync()", 7.0)]
    assert successful.is_running is True
    await successful.close()
    assert successful_session.closed is True

    failing_session = RecordingSession(
        RunResult(status="error", error=ErrorInfo(kind="dependency_install", message="install failed"))
    )
    failing = CodeRuntime(
        executor=RecordingExecutor(failing_session),
        deps=DependencyManager(),
        sync_deps_on_start=True,
    )

    with pytest.raises(RuntimeError, match="install failed"):
        await failing.start()
    assert failing_session.closed is True
    assert failing.is_running is False


def test_remote_constructor_accepts_sync_deps_on_start_for_api_parity() -> None:
    runtime = CodeRuntime.remote("http://127.0.0.1:9", auth_token="secret", sync_deps_on_start=True)

    assert runtime.sync_deps_on_start is True
