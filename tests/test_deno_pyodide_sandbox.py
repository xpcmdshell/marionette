from __future__ import annotations

from pathlib import Path

import pytest

from marionette import CodeRuntime, DenoPyodideExecutor, Sandbox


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
