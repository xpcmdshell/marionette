from __future__ import annotations

import sys
from pathlib import Path

import pytest

from marionette import FileStorage, LocalPython, PythonToolProvider, Runtime, ToolConfig
from marionette.artifacts import FileArtifactStore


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
async def test_from_base_auto_discovers_workspace_resources_and_persists_state(
    tmp_path: Path,
) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)

    runtime = Runtime.from_base(base, allow_runtime_deps=False)
    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            created = await session.run(
                """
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
""",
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

    reopened = Runtime.from_base(base)
    async with reopened:
        async with reopened.session(
            executor=LocalPython(workdir=tmp_path / "reopened-work", python=sys.executable)
        ) as session:
            loaded = await session.run(
                """
{
    "artifact": await artifacts.load("reports/summary.json"),
    "workflow": await workflows.greet(name="again"),
    "deps": await deps.list(),
}
""",
                timeout=30.0,
            )

    assert loaded.status == "ok"
    assert loaded.value == {
        "artifact": {"slug": "hello-marionette", "greeting": "hello hello-marionette"},
        "workflow": "hello again",
        "deps": ["packaging"],
    }


@pytest.mark.asyncio
async def test_sdk_facades_mirror_agent_namespaces(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)

    runtime = Runtime.from_base(base, allow_runtime_deps=True)
    async with runtime:
        created_workflow = await runtime.workflows.create(
            name="farewell",
            source='''"""Say goodbye."""

async def run(name: str) -> str:
    return f"goodbye {name}"
''',
            description="Say goodbye to a person.",
            tags=("demo",),
        )
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable),
            sync_deps=True,
        ) as session:
            tools = await session.tools.list()
            matching_tools = await session.tools.search("slug", limit=1)
            discovered = [
                await session.tools.call(
                    f"{group['name']}.{binding['name']}", {"text": "Discovered tool"}
                )
                for group in matching_tools
                for binding in group["callables"]
            ]
            workflow_result = await session.run(
                'await workflows.farewell(name="Ada")', timeout=30.0
            )
            imported_dep = await session.run(
                'from packaging.version import parse\nstr(parse("1.2.3"))',
                timeout=30.0,
            )
        matching_workflows = await runtime.workflows.search("goodbye", limit=1)
        saved_artifact = await runtime.artifacts.save(
            "sdk/report.json",
            {"workflow": workflow_result.value},
            description="SDK-created report",
        )
        loaded_artifact = await runtime.artifacts.load("sdk/report.json")
        added_dep = await runtime.deps.add("packaging")
        deps_status = await runtime.deps.status()
        removed_dep = await runtime.deps.remove("packaging")
        deleted_workflow = await runtime.workflows.delete("farewell")

    assert [tool["name"] for tool in tools] == ["text"]
    assert discovered == ["discovered-tool"]
    assert created_workflow["name"] == "farewell"
    assert workflow_result.value == "goodbye Ada"
    assert [workflow["name"] for workflow in matching_workflows] == ["farewell"]
    assert saved_artifact["name"] == "sdk/report.json"
    assert loaded_artifact == {"workflow": "goodbye Ada"}
    assert added_dep == "packaging"
    assert imported_dep.value == "1.2.3"
    assert deps_status["packages"] == ["packaging"]
    assert removed_dep["removed"] == ["packaging"]
    assert deleted_workflow is True


@pytest.mark.asyncio
async def test_runtime_explicit_stores_override_loaded_tool_workspace(tmp_path: Path) -> None:
    base = tmp_path / "workspace"
    write_workspace(base)
    storage_override = FileStorage(
        tmp_path / "explicit-storage", workspace_id="tenant-a", allow_runtime_deps=False
    )
    artifact_override = FileArtifactStore(tmp_path / "explicit-artifacts")

    runtime = Runtime(
        tools=ToolConfig.directory(base / "tools"),
        storage=storage_override,
        artifacts=artifact_override,
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            result = await session.run(
                """
slug = await tools.text.slugify(text="Override Store")
await artifacts.save("override.txt", slug)
{"slug": slug, "deps": await deps.list()}
""",
                timeout=30.0,
            )

    assert result.status == "ok"
    assert result.value == {"slug": "override-store", "deps": []}
    assert (tmp_path / "explicit-artifacts" / "override.txt").exists()
    assert not (base / "artifacts" / "override.txt").exists()


@pytest.mark.asyncio
async def test_from_base_explicit_tools_replace_discovered_definitions(tmp_path: Path) -> None:
    base = tmp_path / "workspace"
    write_workspace(base)
    configured = ToolConfig.local(
        [PythonToolProvider(namespace="explicit", functions={"echo": lambda text: text.upper()})]
    )

    async with Runtime.from_base(base, tools=configured) as runtime:
        async with runtime.session(executor=LocalPython(python=sys.executable)) as session:
            assert [group["name"] for group in await session.tools.list()] == ["explicit"]
            assert (
                await session.tools.call("explicit.echo", {"text": "replacement"}) == "REPLACEMENT"
            )
            executed = await session.run(
                'await tools.explicit.echo(text="agent"), await workflows.greet(name="Ada")'
            )
            executed.raise_for_status()
            assert executed.value == ["AGENT", "hello Ada"]
            with pytest.raises(LookupError):
                await session.tools.call("text.slugify", {"text": "not discovered"})
