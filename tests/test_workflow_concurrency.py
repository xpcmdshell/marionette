from __future__ import annotations

import asyncio

import pytest

from marionette import (
    Executor,
    LocalPython,
    ModalPython,
    MemoryArtifactStore,
    Pyodide,
    PythonToolProvider,
    Runtime,
)


@pytest.mark.asyncio
async def test_stored_workflows_isolate_contextvars_across_concurrent_nested_tasks(
    interpreter_executor: Executor,
) -> None:
    calls: list[dict[str, str]] = []
    all_calls_arrived = asyncio.Event()

    async def record_context(label: str, scope: str) -> dict[str, str]:
        calls.append({"label": label, "scope": scope})
        if len(calls) == 4:
            all_calls_arrived.set()
        await asyncio.wait_for(all_calls_arrived.wait(), timeout=10.0)
        return {"label": label, "scope": scope}

    artifacts = MemoryArtifactStore()
    runtime = Runtime(
        tools=[
            PythonToolProvider(
                namespace="probe", functions={"record_context": record_context}
            )
        ],
        artifacts=artifacts,
    )
    source = """
import asyncio
import contextvars

async def run(label: str) -> dict:
    scope = contextvars.ContextVar("workflow_scope", default="parent")

    async def nested(part: str) -> dict:
        value = f"{label}-{part}"
        token = scope.set(value)
        try:
            before = scope.get()
            observed = await tools.probe.record_context(label=value, scope=scope.get())
            after_tool = scope.get()
            await artifacts.save(
                f"context/{value}.json",
                {"scope": after_tool, "tool": observed},
            )
            after_artifact = scope.get()
            return {
                "value": value,
                "before": before,
                "after_tool": after_tool,
                "after_artifact": after_artifact,
                "tool": observed,
            }
        finally:
            scope.reset(token)

    parent_before = scope.get()
    children = await asyncio.gather(
        *(asyncio.create_task(nested(part)) for part in ("left", "right"))
    )
    parent_after = scope.get()
    return {"parent_before": parent_before, "parent_after": parent_after, "children": children}
"""

    async with runtime:
        await runtime.workflows.create(
            name="context_isolation",
            source=source,
            description="Run nested tasks with isolated workflow context.",
        )
        async with runtime.session(executor=interpreter_executor) as session:
            result = await session.run(
                """
import asyncio
results = await asyncio.gather(
    asyncio.create_task(workflows.invoke("context_isolation", label="alpha")),
    asyncio.create_task(workflows.invoke("context_isolation", label="beta")),
)
loaded = {
    name: await artifacts.load(name)
    for name in (
        "context/alpha-left.json",
        "context/alpha-right.json",
        "context/beta-left.json",
        "context/beta-right.json",
    )
}
{"results": results, "loaded": loaded}
""",
                timeout=15.0,
            )

    assert result.status == "ok"
    assert sorted((call["label"], call["scope"]) for call in calls) == [
        ("alpha-left", "alpha-left"),
        ("alpha-right", "alpha-right"),
        ("beta-left", "beta-left"),
        ("beta-right", "beta-right"),
    ]

    expected_results = []
    expected_artifacts = {}
    for label in ("alpha", "beta"):
        children = []
        for part in ("left", "right"):
            value = f"{label}-{part}"
            observed = {"label": value, "scope": value}
            children.append(
                {
                    "value": value,
                    "before": value,
                    "after_tool": value,
                    "after_artifact": value,
                    "tool": observed,
                }
            )
            expected_artifacts[f"context/{value}.json"] = {
                "scope": value,
                "tool": observed,
            }
        expected_results.append(
            {"parent_before": "parent", "parent_after": "parent", "children": children}
        )
    assert result.value == {"results": expected_results, "loaded": expected_artifacts}
    for name, expected in expected_artifacts.items():
        assert artifacts.load(name) == expected


@pytest.mark.asyncio
async def test_stored_workflow_aclosing_runs_async_generator_finalizer_and_persists_artifact(
    interpreter_executor: Executor,
) -> None:
    artifacts = MemoryArtifactStore()
    runtime = Runtime(artifacts=artifacts)
    source = """
import contextlib

async def run() -> dict:
    seen = []

    async def values():
        try:
            for value in ("first", "second", "third"):
                yield value
        finally:
            await artifacts.save(
                "generator/finalized.json",
                {"seen": list(seen), "closed": True},
            )

    async with contextlib.aclosing(values()) as stream:
        async for value in stream:
            seen.append(value)
            break
    return {"seen": seen}
"""

    async with runtime:
        await runtime.workflows.create(
            name="closing_generator",
            source=source,
            description="Consume and explicitly close an async generator.",
        )
        async with runtime.session(executor=interpreter_executor) as session:
            invoked = await session.run(
                'await workflows.invoke("closing_generator")',
                timeout=15.0,
            )
            reopened = await session.run(
                'await artifacts.load("generator/finalized.json")',
                timeout=15.0,
            )

    assert invoked.status == "ok"
    assert invoked.value == {"seen": ["first"]}
    assert reopened.status == "ok"
    assert reopened.value == {"seen": ["first"], "closed": True}
    assert artifacts.load("generator/finalized.json") == {
        "seen": ["first"],
        "closed": True,
    }


@pytest.mark.asyncio
async def test_stored_workflow_thread_pool_calls_back_into_interpreter_or_reports_unsupported(
    interpreter_executor: Executor,
) -> None:
    artifacts = MemoryArtifactStore()

    async def render(checksum: int) -> str:
        return f"checksum:{checksum}\n"

    runtime = Runtime(
        artifacts=artifacts,
        tools=[PythonToolProvider(namespace="report", functions={"render": render})],
    )
    source = """
import asyncio
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def write_and_compute(path_text: str, loop) -> dict:
    path = Path(path_text)
    checksum = sum(index * index for index in range(20_000))
    report = asyncio.run_coroutine_threadsafe(
        tools.report.render(checksum=checksum), loop,
    ).result(timeout=10)
    path.write_text(report, encoding="utf-8")
    return {"text": path.read_text(encoding="utf-8"), "checksum": checksum}


async def run() -> dict:
    target = Path(artifacts.path) / "threaded-output.txt"
    with ThreadPoolExecutor(max_workers=1) as pool:
        result = await asyncio.wrap_future(
            pool.submit(write_and_compute, str(target), asyncio.get_running_loop())
        )
    registered = await artifacts.register("threaded-output.txt", description="Native thread output")
    return {"worker": result, "artifact": registered["name"]}
"""
    expected_checksum = sum(index * index for index in range(20_000))

    async with runtime:
        await runtime.workflows.create(
            name="threaded_file",
            source=source,
            description="Do filesystem and CPU work in a worker thread.",
        )
        async with runtime.session(executor=interpreter_executor) as session:
            result = await session.run(
                'await workflows.invoke("threaded_file")',
                timeout=15.0,
            )
            if isinstance(interpreter_executor, (LocalPython, ModalPython)):
                recovered = await session.run(
                    'await artifacts.load("threaded-output.txt")',
                    timeout=15.0,
                )
            else:
                recovered = await session.run(
                    "await workflows.list()",
                    timeout=15.0,
                )

    if isinstance(interpreter_executor, (LocalPython, ModalPython)):
        assert result.status == "ok"
        assert result.value == {
            "worker": {
                "text": f"checksum:{expected_checksum}\n",
                "checksum": expected_checksum,
            },
            "artifact": "threaded-output.txt",
        }
        assert recovered.status == "ok"
        assert recovered.value == f"checksum:{expected_checksum}\n"
        assert (
            artifacts.load("threaded-output.txt") == f"checksum:{expected_checksum}\n"
        )
        return

    assert result.status == "error"
    assert result.error is not None
    assert result.error.kind == "execution"
    traceback = result.error.traceback or ""
    error_text = f"{result.error.message}\n{traceback}".lower()
    assert "RuntimeError" in traceback
    assert "thread" in error_text or "executor" in error_text
    assert recovered.status == "ok"
    assert any(item["name"] == "threaded_file" for item in recovered.value)
    assert artifacts.exists("threaded-output.txt") is False


@pytest.mark.asyncio
async def test_stored_workflow_to_thread_runs_inline_on_pyodide(
    interpreter_executor: Executor,
) -> None:
    source = """
import asyncio
import threading
from pathlib import Path

def write_report(path: Path, caller_thread: int) -> bool:
    path.write_text("completed synchronous work", encoding="utf-8")
    return threading.get_ident() != caller_thread

async def run() -> dict:
    path = Path(artifacts.path) / "to-thread.txt"
    off_thread = await asyncio.to_thread(write_report, path, threading.get_ident())
    await artifacts.register("to-thread.txt")
    return {"off_thread": off_thread, "content": await artifacts.load("to-thread.txt")}
"""
    async with Runtime() as runtime:
        await runtime.workflows.create(name="to_thread_report", source=source)
        async with runtime.session(executor=interpreter_executor) as session:
            result = await session.run(
                'await workflows.invoke("to_thread_report")', timeout=15
            )
            assert result.status == "ok", result.error
            assert result.value == {
                "off_thread": isinstance(interpreter_executor, (LocalPython, ModalPython)),
                "content": "completed synchronous work",
            }
