from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from marionette import FileStorage, LocalPython, PythonToolProvider, Runtime, SessionClosedError


def uppercase(text: str) -> str:
    return text.upper()


@pytest.mark.asyncio
async def test_local_python_keeps_state_and_uses_host_mediated_services(tmp_path: Path) -> None:
    observed: list[tuple[str, dict[str, Any], str]] = []

    async def audit_middleware(request: Any, context: Any, call_next: Any) -> Any:
        observed.append((request.name, request.arguments, context.caller))
        return await call_next(request, context)

    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="local"),
        tools=[PythonToolProvider(namespace="text", functions={"uppercase": uppercase})],
        tool_middleware=[audit_middleware],
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", venv="none")
        ) as session:
            first = await session.run(
                '''
counter = globals().get("counter", 0) + 1
tool_value = await tools.text.uppercase(text="local")
await artifacts.save("note.txt", tool_value)
await workflows.create(
    name="format_note",
    source="""async def run(prefix: str) -> str:
    value = await artifacts.load("note.txt")
    return f'{prefix}:{value}'
""",
)
await artifacts.save("blob.bin", b"abc")
{"counter": counter, "tool_value": tool_value}
''',
                timeout=30.0,
            )
            second = await session.run(
                """
counter = globals().get("counter", 0) + 1
loaded = await artifacts.load("note.txt")
blob = await artifacts.load("blob.bin")
workflow_value = await workflows.format_note(prefix="LOCAL")
{"counter": counter, "loaded": loaded, "blob": list(blob), "workflow_value": workflow_value}
""",
                timeout=30.0,
            )

    assert first.status == "ok"
    assert first.value == {"counter": 1, "tool_value": "LOCAL"}
    assert second.status == "ok"
    assert second.value == {
        "counter": 2,
        "loaded": "LOCAL",
        "blob": [97, 98, 99],
        "workflow_value": "LOCAL:LOCAL",
    }
    assert observed == [("text.uppercase", {"text": "local"}, "interpreter")]


@pytest.mark.asyncio
async def test_local_python_captures_output_top_level_await_and_errors(tmp_path: Path) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", venv="none")
        ) as session:
            result = await session.run(
                """
import asyncio
import sys
print("hello stdout")
print("hello stderr", file=sys.stderr)
await asyncio.sleep(0)
"done"
""",
                timeout=10.0,
            )
            error = await session.run("1 / 0", timeout=10.0)

    assert result.status == "ok"
    assert result.value == "done"
    assert result.stdout == "hello stdout\n"
    assert result.stderr == "hello stderr\n"
    assert error.status == "error"
    assert error.error.kind == "execution"
    assert "ZeroDivisionError" in error.error.traceback


@pytest.mark.asyncio
async def test_local_python_manages_venv_dependencies(tmp_path: Path) -> None:
    executor = LocalPython(workdir=tmp_path / "work", venv="managed")

    runtime = Runtime(deps=["packaging"])

    async with runtime:
        async with runtime.session(executor=executor) as session:
            result = await session.run(
                """
import sys
from packaging.version import parse
{
    "prefix_is_venv": ".venv" in sys.prefix,
    "parsed": str(parse("2.1.0")),
    "deps": await deps.list(),
}
""",
                timeout=120.0,
            )

    assert result.status == "ok"
    assert result.value == {
        "prefix_is_venv": True,
        "parsed": "2.1.0",
        "deps": ["packaging"],
    }


@pytest.mark.asyncio
async def test_local_dependency_sync_reports_install_failure_diagnostics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("UV_NO_INDEX", "1")
    monkeypatch.setenv("PIP_NO_INDEX", "1")
    runtime = Runtime(
        storage=FileStorage(tmp_path / "storage", workspace_id="deps", allow_runtime_deps=True),
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", venv="none")
        ) as session:
            added = await session.run('await deps.add("marionette-missing-package")', timeout=30.0)

    assert added.status == "ok"
    assert added.value["installed"] == []
    assert added.value["failed"] == ["marionette-missing-package"]
    assert added.value["diagnostics"][0]["package"] == "marionette-missing-package"
    assert added.value["diagnostics"][0]["returncode"] != 0
    assert "marionette-missing-package" in " ".join(added.value["diagnostics"][0]["command"])
    assert (
        added.value["diagnostics"][0]["stderr_tail"] or added.value["diagnostics"][0]["stdout_tail"]
    )


@pytest.mark.asyncio
async def test_failed_dependency_provisioning_closes_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("UV_NO_INDEX", "1")
    monkeypatch.setenv("PIP_NO_INDEX", "1")
    async with Runtime(deps=["marionette-missing-package"]) as runtime:
        session = runtime.session(executor=LocalPython(workdir=tmp_path / "work", venv="none"))
        with pytest.raises(RuntimeError, match="marionette-missing-package"):
            await session.start()
        with pytest.raises(SessionClosedError):
            await session.run("42")
        with pytest.raises(SessionClosedError):
            await session.start()
        async with runtime.session(executor=LocalPython(venv="none"), sync_deps=False) as manual:
            result = await manual.run("6 * 7", timeout=10)
            assert result.status == "ok"
            assert result.value == 42


@pytest.mark.asyncio
async def test_local_python_timeout_retires_session_without_implicit_restart(
    tmp_path: Path,
) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "timed-out", venv="none")
        ) as session:
            timed_out = await session.run(
                """
import time
time.sleep(10)
"unreachable"
""",
                timeout=0.2,
            )
            assert session.is_running is False
            with pytest.raises(RuntimeError):
                await session.run("21 * 2", timeout=10.0)

        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "fresh", venv="none")
        ) as replacement:
            restarted = await replacement.run("21 * 2", timeout=10.0)

    assert timed_out.status == "timeout"
    assert "timed out" in timed_out.error.message
    assert restarted.status == "ok"
    assert restarted.value == 42
