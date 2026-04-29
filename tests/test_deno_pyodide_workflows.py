from __future__ import annotations

from pathlib import Path

import pytest

from marionette import (
    CodeRuntime,
    DenoPyodideExecutor,
    FileWorkflowStore,
    MemoryArtifactStore,
    MemoryWorkflowStore,
    PythonToolProvider,
    Sandbox,
    WorkflowLibrary,
)


def uppercase(text: str) -> str:
    return text.upper()


@pytest.mark.asyncio
async def test_sandboxed_python_can_create_search_and_invoke_workflows(tmp_path: Path) -> None:
    workflows = WorkflowLibrary(store=MemoryWorkflowStore())
    artifacts = MemoryArtifactStore()
    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
        tools=[PythonToolProvider(namespace="text", functions={"uppercase": uppercase})],
        artifacts=artifacts,
        workflows=workflows,
    )

    async with runtime:
        result = await runtime.run(
            '''
await workflows.create(
    name="incident_handoff",
    description="Summarize incident reports and write a handoff artifact",
    source="""async def run(title: str) -> dict:
    summary = await tools.text.uppercase(text=title)
    await artifacts.save("handoff.txt", summary, description="Incident handoff")
    persisted = await artifacts.load("handoff.txt")
    return {"summary": summary, "persisted": persisted}
""",
)

matches = await workflows.search("incident summary handoff", limit=3)
invoked = await workflows.invoke(matches[0]["name"], title="checkout outage")

{"matches": [match["name"] for match in matches], "invoked": invoked}
''',
            timeout=120.0,
        )

    assert result.status == "ok"
    assert result.value == {
        "matches": ["incident_handoff"],
        "invoked": {"summary": "CHECKOUT OUTAGE", "persisted": "CHECKOUT OUTAGE"},
    }
    assert artifacts.load("handoff.txt") == "CHECKOUT OUTAGE"


@pytest.mark.asyncio
async def test_file_workflow_store_persists_across_independent_runtimes(tmp_path: Path) -> None:
    workflows_path = tmp_path / "workflows"

    writer = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "writer-deno-cache"),
        sandbox=Sandbox.locked(),
        workflows=WorkflowLibrary(store=FileWorkflowStore(workflows_path)),
    )
    async with writer:
        created = await writer.run(
            '''
await workflows.create(
    name="handoff_formatter",
    description="Format incident handoff notes for operators",
    source="""async def run(service: str) -> str:
    return f'HANDOFF:{service}'
""",
)
''',
            timeout=120.0,
        )

    reader = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "reader-deno-cache"),
        sandbox=Sandbox.locked(),
        workflows=WorkflowLibrary(store=FileWorkflowStore(workflows_path)),
    )
    async with reader:
        loaded = await reader.run(
            '''
matches = await workflows.search("incident handoff", limit=1)
value = await workflows.invoke(matches[0]["name"], service="checkout")
{"matches": [match["name"] for match in matches], "value": value}
''',
            timeout=120.0,
        )

    assert created.status == "ok"
    assert loaded.status == "ok"
    assert loaded.value == {"matches": ["handoff_formatter"], "value": "HANDOFF:checkout"}
    assert (workflows_path / "handoff_formatter.py").exists()


@pytest.mark.asyncio
async def test_workflow_management_surface_is_fully_wired(tmp_path: Path) -> None:
    workflows_path = tmp_path / "workflows"
    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
        workflows=WorkflowLibrary(store=FileWorkflowStore(workflows_path)),
    )

    async with runtime:
        result = await runtime.run(
            '''
created = await workflows.create(
    name="status_report",
    description="Create a status report for operators",
    tags=["ops", "status"],
    source="""async def run(service: str, urgent: bool = False) -> dict:
    return {"service": service, "urgent": urgent, "version": 1}
""",
)
fetched = await workflows.get("status_report")
listed = await workflows.list()

updated = await workflows.update(
    "status_report",
    description="Create an updated status report for operators",
    tags=["ops", "status", "v2"],
    source="""async def run(service: str, urgent: bool = False) -> dict:
    return {"service": service, "urgent": urgent, "version": 2}
""",
)
matches = await workflows.search("updated status report", limit=1)
invoked = await workflows.invoke("status_report", service="checkout", urgent=True)
deleted = await workflows.delete("status_report")
missing = await workflows.get("status_report")
after_delete = await workflows.list()

{
    "created": created,
    "fetched": fetched,
    "listed_names": [workflow["name"] for workflow in listed],
    "updated": updated,
    "matches": [workflow["name"] for workflow in matches],
    "invoked": invoked,
    "deleted": deleted,
    "missing": missing,
    "after_delete": after_delete,
}
''',
            timeout=120.0,
        )

    assert result.status == "ok"
    value = result.value
    assert value["created"]["version"] == 1
    assert value["created"]["tags"] == ["ops", "status"]
    assert value["created"]["input_schema"]["required"] == ["service"]
    assert value["created"]["input_schema"]["properties"]["urgent"]["default"] is False
    assert value["created"]["output_schema"] == {"type": "object"}
    assert value["created"]["provenance"]["source"] == "runtime"
    assert value["fetched"]["source"].startswith("async def run")
    assert value["listed_names"] == ["status_report"]
    assert value["updated"]["version"] == 2
    assert value["updated"]["tags"] == ["ops", "status", "v2"]
    assert value["matches"] == ["status_report"]
    assert value["invoked"] == {"service": "checkout", "urgent": True, "version": 2}
    assert value["deleted"] is True
    assert value["missing"] is None
    assert value["after_delete"] == []
    assert not (workflows_path / "status_report.py").exists()
    assert not (workflows_path / "status_report.json").exists()


@pytest.mark.asyncio
async def test_workflow_bindings_are_generated_refreshed_and_removed(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
        workflows=WorkflowLibrary(store=MemoryWorkflowStore()),
    )

    async with runtime:
        result = await runtime.run(
            '''
created = await workflows.create(
    name="prepare_oncall_handoff",
    description="Prepare an on-call handoff for a service",
    source="""async def run(service: str, urgent: bool = False) -> dict:
    return {"service": service, "urgent": urgent, "version": 1}
""",
)

binding_exists_after_create = hasattr(workflows, "prepare_oncall_handoff")
direct_v1 = await workflows.prepare_oncall_handoff(service="payments", urgent=True)
escape_v1 = await workflows.invoke("prepare_oncall_handoff", service="payments", urgent=False)
binding_name = workflows.prepare_oncall_handoff.__name__
binding_doc = workflows.prepare_oncall_handoff.__doc__

updated = await workflows.update(
    "prepare_oncall_handoff",
    description="Prepare an updated on-call handoff for a service",
    source="""async def run(service: str, urgent: bool = False) -> dict:
    return {"service": service, "urgent": urgent, "version": 2}
""",
)
direct_v2 = await workflows.prepare_oncall_handoff(service="checkout")

deleted = await workflows.delete("prepare_oncall_handoff")
binding_exists_after_delete = hasattr(workflows, "prepare_oncall_handoff")
try:
    await workflows.prepare_oncall_handoff(service="payments")
except Exception as exc:
    deleted_error = str(exc)
else:
    deleted_error = None

{
    "created": created,
    "updated": updated,
    "binding_exists_after_create": binding_exists_after_create,
    "binding_name": binding_name,
    "binding_doc": binding_doc,
    "direct_v1": direct_v1,
    "escape_v1": escape_v1,
    "direct_v2": direct_v2,
    "deleted": deleted,
    "binding_exists_after_delete": binding_exists_after_delete,
    "deleted_error": deleted_error,
}
''',
            timeout=120.0,
        )

    assert result.status == "ok"
    value = result.value
    assert value["binding_exists_after_create"] is True
    assert value["binding_name"] == "prepare_oncall_handoff"
    assert "Prepare an on-call handoff" in value["binding_doc"]
    assert "workflows.invoke('prepare_oncall_handoff'" in value["binding_doc"]
    assert value["direct_v1"] == {"service": "payments", "urgent": True, "version": 1}
    assert value["escape_v1"] == {"service": "payments", "urgent": False, "version": 1}
    assert value["updated"]["version"] == 2
    assert value["direct_v2"] == {"service": "checkout", "urgent": False, "version": 2}
    assert value["deleted"] is True
    assert value["binding_exists_after_delete"] is False
    assert "prepare_oncall_handoff" in value["deleted_error"]


@pytest.mark.asyncio
async def test_persisted_workflows_have_generated_bindings_on_new_runtime(tmp_path: Path) -> None:
    workflows_path = tmp_path / "workflows"

    writer = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "writer-deno-cache"),
        sandbox=Sandbox.locked(),
        workflows=WorkflowLibrary(store=FileWorkflowStore(workflows_path)),
    )
    async with writer:
        created = await writer.run(
            '''
await workflows.create(
    name="format_release_notes",
    description="Format release notes for an audience",
    source="""async def run(version: str, audience: str = "internal") -> str:
    return f'{version}:{audience}'
""",
)
''',
            timeout=120.0,
        )

    reader = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "reader-deno-cache"),
        sandbox=Sandbox.locked(),
        workflows=WorkflowLibrary(store=FileWorkflowStore(workflows_path)),
    )
    async with reader:
        loaded = await reader.run(
            '''
direct = await workflows.format_release_notes(version="v1.2.3", audience="customers")
listed = await workflows.list()
{"direct": direct, "listed": [workflow["name"] for workflow in listed]}
''',
            timeout=120.0,
        )

    assert created.status == "ok"
    assert loaded.status == "ok"
    assert loaded.value == {"direct": "v1.2.3:customers", "listed": ["format_release_notes"]}


@pytest.mark.asyncio
async def test_workflow_names_cannot_collide_with_generated_binding_api(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
        workflows=WorkflowLibrary(store=MemoryWorkflowStore()),
    )

    async with runtime:
        result = await runtime.run(
            '''
try:
    await workflows.create(
        name="update",
        source="""async def run() -> str:
    return "bad"
""",
    )
except Exception as exc:
    error = str(exc)
else:
    error = None

{"error": error, "still_callable": callable(workflows.update)}
''',
            timeout=120.0,
        )

    assert result.status == "ok"
    assert "Reserved workflow name" in result.value["error"]
    assert result.value["still_callable"] is True
