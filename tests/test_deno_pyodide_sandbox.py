from __future__ import annotations

from pathlib import Path

import pytest

from marionette import Pyodide, Runtime, Sandbox


@pytest.mark.asyncio
async def test_locked_sandbox_denies_direct_host_file_reads(tmp_path: Path) -> None:
    secret = tmp_path / "secret.txt"
    secret.write_text("host-secret-that-must-not-leak")

    runtime = Runtime()

    async with runtime:
        async with runtime.session(executor=Pyodide(deno_dir=tmp_path / "deno-cache")) as session:
            result = await session.run(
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
    runtime = Runtime()

    async with runtime:
        async with runtime.session(executor=Pyodide(deno_dir=tmp_path / "deno-cache")) as session:
            result = await session.run(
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
    runtime = Runtime()

    async with runtime:
        async with runtime.session(executor=Pyodide(deno_dir=tmp_path / "deno-cache")) as session:
            result = await session.run(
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
async def test_open_deno_pyodide_sandbox_allows_intentional_host_access(tmp_path: Path) -> None:
    readable = tmp_path / "readable.txt"
    readable.write_text("open-file-access")

    runtime = Runtime()
    async with runtime:
        async with runtime.session(
            executor=Pyodide(deno_dir=tmp_path / ".marionette-deno", sandbox=Sandbox.open())
        ) as session:
            result = await session.run(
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
