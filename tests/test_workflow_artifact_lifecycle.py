from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import fakeredis
import pytest

from marionette import LocalPython, RedisStorage, Runtime
from marionette.workflows import FileWorkflowStore, WorkflowLibrary


@pytest.mark.asyncio
async def test_shared_project_sessions_edit_and_publish_artifacts(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    executor = LocalPython(workdir=tmp_path, python=sys.executable)
    async with (
        Runtime.from_base(base) as runtime,
        runtime.session(executor=executor) as first,
        runtime.session(executor=executor) as second,
    ):
        await runtime.artifacts.save("report.txt", "original")
        edit = """
from pathlib import Path
await artifacts.load("report.txt")
report = Path(artifacts.path) / "report.txt"
report.write_text(draft)
str(report)
"""
        paths = await asyncio.gather(
            first.run("draft = 'one'\n" + edit),
            second.run("draft = 'two'\n" + edit),
        )
        one, two = (Path(result.raise_for_status().value) for result in paths)
        assert one.read_text() == "one"
        assert two.read_text() == "two"
        assert await runtime.artifacts.load("report.txt") == "original"
        (await second.run("await artifacts.save_file(report)")).raise_for_status()
        assert one.read_text() == "one"

    assert not one.exists() and not two.exists()
    async with Runtime.from_base(base) as reopened:
        assert await reopened.artifacts.load("report.txt") == b"two"


@pytest.mark.asyncio
async def test_publish_and_replay_versioned_workflows_in_a_shared_workspace(tmp_path: Path) -> None:
    original = "async def run(): return 'original'"
    async with Runtime.from_base(tmp_path) as runtime:
        first = await runtime.workflows.create("report", original)
        await runtime.workflows.update(
            "report", source="async def run(): return 'edit'", expected_version=1
        )
        async with runtime.session(executor=LocalPython(python=sys.executable)) as session:
            result = await session.run(f"""
published = await workflows.create("report", {original!r})
replayed = await workflows.create("report", {original!r})
[published, replayed, await workflows.report()]
""")
            published, replayed, value = result.raise_for_status().value
            assert value == "original"
            assert published == replayed
            assert published["created_at"] == first["created_at"]
            assert published["version"] == 3

    async with Runtime.from_base(tmp_path) as reopened:
        with pytest.raises(RuntimeError, match="current version 3"):
            await reopened.workflows.update("report", description="stale", expected_version=1)
        assert (await reopened.workflows.export("report", version=2))["source"].endswith("'edit'")
        assert (await reopened.workflows.export("report", version=1))["source"] == original


@pytest.mark.asyncio
async def test_workflow_versions_expected_version_and_export_import_persist_from_base(
    tmp_path: Path,
) -> None:
    base = tmp_path / ".marionette"
    runtime = Runtime.from_base(base)
    async with runtime:
        created = await runtime.workflows.create(
            name="classify_ticket",
            source="""async def run(title: str) -> str:
    return "general:" + title
""",
            description="Classify support tickets.",
            tags=("support",),
        )
        updated = await runtime.workflows.update(
            "classify_ticket",
            source="""async def run(title: str) -> str:
    return "urgent:" + title
""",
            expected_version=created["version"],
        )

        with pytest.raises(RuntimeError, match="expected version 1"):
            await runtime.workflows.update(
                "classify_ticket",
                source="""async def run(title: str) -> str:
    return "stale"
""",
                expected_version=created["version"],
            )

        history = await runtime.workflows.history("classify_ticket")
        exported_v1 = await runtime.workflows.export("classify_ticket", version=1)
        exported_v2 = await runtime.workflows.export("classify_ticket", version=2)
        imported = await runtime.workflows.import_workflow(
            {**exported_v1, "name": "classify_ticket_legacy"},
            overwrite=False,
        )

        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "reopened-work", python=sys.executable)
        ) as session:
            latest = await session.run(
                'await workflows.classify_ticket(title="db down")', timeout=30.0
            )
            legacy = await session.run(
                'await workflows.classify_ticket_legacy(title="db down")', timeout=30.0
            )
            agent_lifecycle = await session.run(
                """
history = await workflows.history("classify_ticket")
exported = await workflows.export("classify_ticket", version=2)
{"versions": [item["version"] for item in history], "hash": exported["source_hash"]}
""",
                timeout=30.0,
            )

    assert updated["version"] == 2
    assert [entry["version"] for entry in history] == [1, 2]
    assert history[0]["source_hash"] == exported_v1["source_hash"]
    assert exported_v1["source"].strip().endswith('return "general:" + title')
    assert imported["name"] == "classify_ticket_legacy"
    assert imported["version"] == 1
    assert latest.value == "urgent:db down"
    assert legacy.value == "general:db down"
    assert agent_lifecycle.value == {"versions": [1, 2], "hash": exported_v2["source_hash"]}


@pytest.mark.asyncio
async def test_artifact_search_export_import_and_overwrite_controls(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    runtime = Runtime.from_base(base)
    async with runtime:
        await runtime.artifacts.save(
            "reports/q1.json",
            {"quarter": "q1", "status": "ok"},
            description="Quarterly operations report",
            metadata={"team": "ops", "tags": ["quarterly", "reviewed"]},
        )
        await runtime.artifacts.save(
            "scratch/raw.txt",
            "temporary notes",
            description="Scratchpad",
            metadata={"team": "research", "tags": ["draft"]},
        )

        matches = await runtime.artifacts.search(
            "reports/*.json",
            prefix="reports/",
            metadata={"team": "ops", "tags": "quarterly"},
        )
        exported = await runtime.artifacts.export("reports/q1.json")
        imported = await runtime.artifacts.import_artifact(
            {**exported, "name": "archives/q1.json"}, overwrite=False
        )

        with pytest.raises(FileExistsError, match="Artifact already exists"):
            await runtime.artifacts.import_artifact(
                {**exported, "name": "archives/q1.json"}, overwrite=False
            )

        overwritten = await runtime.artifacts.import_artifact(
            {
                **exported,
                "name": "archives/q1.json",
                "data": {"quarter": "q1", "status": "rechecked"},
            },
            overwrite=True,
        )
        loaded = await runtime.artifacts.load("archives/q1.json")
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            agent_lifecycle = await session.run(
                """
matches = await artifacts.search("reports/*.json", prefix="reports/", metadata={"team": "ops", "tags": "quarterly"})
exported = await artifacts.export("reports/q1.json")
await artifacts.import_artifact({**exported, "name": "archives/q1-agent.json"}, overwrite=False)
{"matches": [item["name"] for item in matches], "imported": await artifacts.load("archives/q1-agent.json")}
""",
                timeout=30.0,
            )

    assert [artifact["name"] for artifact in matches] == ["reports/q1.json"]
    assert exported["description"] == "Quarterly operations report"
    assert exported["data"] == {"quarter": "q1", "status": "ok"}
    assert imported["name"] == "archives/q1.json"
    assert overwritten["name"] == "archives/q1.json"
    assert loaded == {"quarter": "q1", "status": "rechecked"}
    assert agent_lifecycle.value == {
        "matches": ["reports/q1.json"],
        "imported": {"quarter": "q1", "status": "ok"},
    }


def test_workflow_delete_removes_history_and_expected_version_checks_shared_file_state(
    tmp_path: Path,
) -> None:
    store = FileWorkflowStore(tmp_path / "workflows")
    first = WorkflowLibrary(store=store)
    second = WorkflowLibrary(store=FileWorkflowStore(tmp_path / "workflows"))

    created = first.create(
        name="shared_update",
        source="""async def run() -> str:
    return "one"
""",
    )
    first.update(
        "shared_update",
        source="""async def run() -> str:
    return "two"
""",
        expected_version=created["version"],
    )

    with pytest.raises(RuntimeError, match="expected version 1, current version 2"):
        second.update(
            "shared_update",
            source="""async def run() -> str:
    return "lost"
""",
            expected_version=created["version"],
        )

    assert first.delete("shared_update") is True
    assert first.history("shared_update") == []
    with pytest.raises(ValueError, match="Workflow not found"):
        first.export("shared_update", version=1)


def test_existing_workflows_named_like_new_lifecycle_methods_remain_readable(
    tmp_path: Path,
) -> None:
    workflow_dir = tmp_path / "workflows"
    workflow_dir.mkdir()
    (workflow_dir / "history.py").write_text(
        """async def run() -> str:
    return "legacy"
"""
    )

    library = WorkflowLibrary(store=FileWorkflowStore(workflow_dir))

    assert library.get("history")["name"] == "history"  # type: ignore[index]
    assert [workflow["name"] for workflow in library.list()] == ["history"]

    with pytest.raises(ValueError, match="Reserved workflow name"):
        library.create(
            name="export",
            source="""async def run() -> str:
    return "new collision"
""",
        )


def test_workflow_import_overwrite_replaces_prior_version_history(tmp_path: Path) -> None:
    library = WorkflowLibrary(store=FileWorkflowStore(tmp_path / "workflows"))
    library.create(
        name="replace_me",
        source="""async def run() -> str:
    return "old"
""",
    )
    library.update(
        "replace_me",
        source="""async def run() -> str:
    return "old-secret"
""",
        expected_version=1,
    )

    imported = library.import_workflow(
        {
            "name": "replace_me",
            "source": """async def run() -> str:
    return "new"
""",
            "version": 1,
            "description": "Replacement workflow",
        },
        overwrite=True,
    )

    assert imported["version"] == 1
    assert [entry["version"] for entry in library.history("replace_me")] == [1]
    with pytest.raises(ValueError, match="Workflow not found"):
        library.export("replace_me", version=2)
    assert 'return "new"' in library.export("replace_me", version=1)["source"]


def test_redis_workflow_store_preserves_and_replaces_lifecycle_history() -> None:
    redis = fakeredis.FakeRedis()
    library = RedisStorage(client=redis, prefix="lifecycle", workspace_id="team").workflow_library()

    created = library.create(
        name="redis_flow",
        source="""async def run() -> str:
    return "one"
""",
    )
    library.update(
        "redis_flow",
        source="""async def run() -> str:
    return "two"
""",
        expected_version=created["version"],
    )

    assert [entry["version"] for entry in library.history("redis_flow")] == [1, 2]
    assert 'return "one"' in library.export("redis_flow", version=1)["source"]

    library.import_workflow(
        {
            "name": "redis_flow",
            "source": """async def run() -> str:
    return "replacement"
""",
            "version": 1,
        },
        overwrite=True,
    )

    assert [entry["version"] for entry in library.history("redis_flow")] == [1]
    with pytest.raises(ValueError, match="Workflow not found"):
        library.export("redis_flow", version=2)
    assert library.delete("redis_flow") is True
    assert library.history("redis_flow") == []


@pytest.mark.asyncio
async def test_artifact_globs_respect_paths_and_filter_before_limiting() -> None:
    async with Runtime() as runtime:
        for name, status in [
            ("reports/nested/genai-report-2019.pdf", "final"),
            ("reports/genai-report-2018.pdf", "draft"),
            ("reports/.archive/genai-report-2017.pdf", "final"),
            ("genai-report-2016.pdf", "final"),
            ("reports/genai-report-2015.PDF", "final"),
        ]:
            await runtime.artifacts.save(name, b"report", metadata={"status": status})

        direct = await runtime.artifacts.search("reports/*.pdf")
        assert [item["name"] for item in direct] == ["reports/genai-report-2018.pdf"]

        recursive = await runtime.artifacts.search("**/genai-report-201[0-9].pdf")
        assert [item["name"] for item in recursive] == [
            "genai-report-2016.pdf",
            "reports/.archive/genai-report-2017.pdf",
            "reports/genai-report-2018.pdf",
            "reports/nested/genai-report-2019.pdf",
        ]

        filtered = await runtime.artifacts.search(
            "**/*.pdf",
            prefix="reports/",
            metadata={"status": "final"},
            limit=1,
        )
        assert [item["name"] for item in filtered] == ["reports/.archive/genai-report-2017.pdf"]
        assert await runtime.artifacts.search("") == []
        assert await runtime.artifacts.search("genai-report-2016") == []
