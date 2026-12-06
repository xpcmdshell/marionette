from __future__ import annotations

import sys
from pathlib import Path

import pytest

from marionette import (
    LocalPython,
    MicrosandboxPython,
    ModalPython,
    PythonToolProvider,
    RemotePython,
    Runtime,
    SpritePython,
    ToolConfig,
)


@pytest.mark.parametrize("options", [{"tools": []}, {"tool_middleware": []}])
def test_runtime_rejects_legacy_tool_options_even_when_empty(options) -> None:
    with pytest.raises(TypeError):
        Runtime(**options)


@pytest.mark.parametrize(
    "executor",
    [
        MicrosandboxPython(),
        ModalPython(),
        SpritePython(),
        RemotePython("http://127.0.0.1:1", token="not-used"),
    ],
    ids=["microsandbox", "modal", "sprite", "remote"],
)
def test_local_tools_are_rejected_when_configuring_a_nonlocal_session(executor) -> None:
    provider = PythonToolProvider(namespace="app", functions={"echo": lambda value: value})
    runtime = Runtime(tools=ToolConfig.local([provider]))

    # This synchronous check must happen before callers can start provisioning.
    with pytest.raises(ValueError):
        runtime.session(executor=executor)


@pytest.mark.parametrize("source", ["directory", "factory"])
def test_remote_sessions_reject_portable_sources_on_the_initiating_runtime(
    tmp_path: Path, source: str
) -> None:
    config = (
        ToolConfig.directory(tmp_path)
        if source == "directory"
        else ToolConfig.factory("unavailable_initiating_host_tools:create_tools")
    )
    runtime = Runtime(tools=config)

    with pytest.raises(ValueError):
        runtime.session(executor=RemotePython("http://127.0.0.1:1", token="not-used"))


@pytest.mark.asyncio
async def test_async_tool_factory_imports_only_when_a_local_session_starts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    imported = tmp_path / "factory-imported"
    module_name = "marionette_lazy_factory_test"
    (tmp_path / f"{module_name}.py").write_text(
        f"""
import asyncio
from pathlib import Path
from marionette import PythonToolProvider
from marionette.tools import ToolRegistry

Path({str(imported)!r}).touch()

async def create_tools():
    await asyncio.sleep(0)
    calls = 0

    def next_value():
        nonlocal calls
        calls += 1
        return calls

    return ToolRegistry(
        [PythonToolProvider(namespace="counter", functions={{"next_value": next_value}})],
        middleware=[],
    )
"""
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    try:
        config = ToolConfig.factory(f"{module_name}:create_tools")
        async with Runtime(tools=config) as runtime:
            assert not imported.exists()
            async with runtime.session(executor=LocalPython(python=sys.executable)) as first:
                assert await first.tools.call("counter.next_value") == 1
            async with runtime.session(executor=LocalPython(python=sys.executable)) as second:
                result = await second.run("await tools.counter.next_value()")
                result.raise_for_status()
                assert result.value == 2
        assert imported.exists()
    finally:
        sys.modules.pop(module_name, None)


def test_from_base_only_creates_tools_directory_when_auto_discovering(tmp_path: Path) -> None:
    base = tmp_path / "workspace"
    Runtime.from_base(base, tools=ToolConfig.factory("backend_tools:make_tools"))
    assert not (base / "tools").exists()


def test_tool_config_and_executor_validation_rejects_malformed_inputs() -> None:
    with pytest.raises(TypeError):
        ToolConfig.local("not-a-provider-sequence")
    with pytest.raises(ValueError):
        ModalPython(startup_timeout=True)
    with pytest.raises(ValueError):
        ModalPython(sandbox_timeout=True)
    with pytest.raises(ValueError):
        MicrosandboxPython(startup_timeout=True)
    with pytest.raises(ValueError):
        MicrosandboxPython(env={"BAD=NAME": "value"})
    with pytest.raises(TypeError):
        ModalPython(env=[("KEY", "value")])
