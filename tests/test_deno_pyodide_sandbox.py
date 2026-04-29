from __future__ import annotations

from pathlib import Path

import pytest

from marionette import CodeRuntime, DenoPyodideExecutor, FileStorage, Sandbox, check_runtime_health


@pytest.mark.asyncio
async def test_locked_sandbox_denies_direct_host_file_reads(tmp_path: Path) -> None:
    secret = tmp_path / "secret.txt"
    secret.write_text("host-secret-that-must-not-leak")

    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
    )

    async with runtime:
        result = await runtime.run(
            f"""
from js import Deno
await Deno.readTextFile({str(secret)!r})
""",
            timeout=120.0,
        )

    assert result.status == "error"
    assert "host-secret-that-must-not-leak" not in str(result.value)
    assert "host-secret-that-must-not-leak" not in (result.stdout + result.stderr)


@pytest.mark.asyncio
async def test_locked_sandbox_denies_direct_network_access(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
    )

    async with runtime:
        result = await runtime.run(
            """
from js import fetch
response = await fetch("https://example.com")
await response.text()
""",
            timeout=120.0,
        )

    assert result.status == "error"
    assert "Example Domain" not in str(result.value)
    assert "Example Domain" not in (result.stdout + result.stderr)


@pytest.mark.asyncio
async def test_locked_sandbox_denies_direct_command_execution(tmp_path: Path) -> None:
    runtime = CodeRuntime(
        executor=DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache"),
        sandbox=Sandbox.locked(),
    )

    async with runtime:
        result = await runtime.run(
            """
from js import Deno
command = Deno.Command.new("echo", {"args": ["command-escape"]})
output = await command.output()
output
""",
            timeout=120.0,
        )

    assert result.status == "error"
    assert "command-escape" not in str(result.value)
    assert "command-escape" not in (result.stdout + result.stderr)


@pytest.mark.asyncio
async def test_sandboxed_constructor_defaults_to_locked_deno_pyodide(tmp_path: Path) -> None:
    secret = tmp_path / "secret.txt"
    secret.write_text("locked-constructor-secret")

    runtime = CodeRuntime.sandboxed(tmp_path / ".marionette")

    async with runtime:
        result = await runtime.run(
            f"""
from js import Deno
await Deno.readTextFile({str(secret)!r})
""",
            timeout=120.0,
        )

    assert isinstance(runtime.executor, DenoPyodideExecutor)
    assert result.status == "error"
    assert "locked-constructor-secret" not in str(result.value)


@pytest.mark.asyncio
async def test_open_deno_pyodide_sandbox_allows_intentional_host_access(tmp_path: Path) -> None:
    readable = tmp_path / "readable.txt"
    readable.write_text("open-file-access")

    runtime = CodeRuntime.sandboxed(tmp_path / ".marionette", sandbox=Sandbox.open())

    async with runtime:
        result = await runtime.run(
            f"""
from js import Deno
file_text = await Deno.readTextFile({str(readable)!r})
command = Deno.Command.new("pwd")
output = await command.output()
file_text + ":command-exit-" + str(output.code)
""",
            timeout=120.0,
        )

    assert result.status == "ok"
    assert result.value == "open-file-access:command-exit-0"


@pytest.mark.asyncio
async def test_deno_pyodide_capabilities_and_health_report_configured_sandbox(tmp_path: Path) -> None:
    locked_capabilities = DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache").capabilities(Sandbox.locked())
    open_capabilities = DenoPyodideExecutor(deno_dir=tmp_path / "deno-cache").capabilities(Sandbox.open())

    assert locked_capabilities["executor"] == "deno-pyodide"
    assert locked_capabilities["enforced"] == {
        "files": "deno",
        "network": "deno",
        "commands": "deno",
        "resources": "timeout",
    }
    assert open_capabilities["enforced"] == {
        "files": "allow",
        "network": "allow",
        "commands": "allow",
        "resources": "timeout",
    }

    runtime = CodeRuntime.sandboxed(
        tmp_path / ".marionette",
        storage=FileStorage(tmp_path / "storage", workspace_id="sandboxed"),
    )

    health = await check_runtime_health(runtime)

    assert health["status"] == "healthy"
    assert health["executor"] == locked_capabilities
