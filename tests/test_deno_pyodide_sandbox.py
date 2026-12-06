from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from marionette import Pyodide, Runtime, Sandbox


@pytest.mark.asyncio
async def test_locked_sandbox_denies_direct_host_file_reads(
    tmp_path: Path, deno_cache_dir: Path
) -> None:
    secret = tmp_path / "secret.txt"
    secret.write_text("host-secret-that-must-not-leak")

    runtime = Runtime()

    async with runtime:
        async with runtime.session(executor=Pyodide(deno_dir=deno_cache_dir)) as session:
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
async def test_locked_sandbox_denies_direct_network_access(deno_cache_dir: Path) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(executor=Pyodide(deno_dir=deno_cache_dir)) as session:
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
async def test_locked_sandbox_denies_direct_command_execution(deno_cache_dir: Path) -> None:
    runtime = Runtime()

    async with runtime:
        async with runtime.session(executor=Pyodide(deno_dir=deno_cache_dir)) as session:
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
@pytest.mark.skipif(os.name != "posix", reason="real filesystem mode requires POSIX paths")
async def test_open_deno_pyodide_sandbox_allows_intentional_host_access(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    readable = tmp_path / "readable.txt"
    readable.write_text("open-file-access")
    monkeypatch.chdir(tmp_path)

    runtime = Runtime()
    async with runtime:
        async with runtime.session(
            executor=Pyodide(deno_dir=tmp_path / ".marionette-deno", sandbox=Sandbox.open())
        ) as session:
            result = await session.run(
                """
from js import Deno
from pathlib import Path
file_text = Path("readable.txt").read_text()
Path("python-written.txt").write_text(file_text.upper())
native_text = await Deno.readTextFile(str(Path("python-written.txt").absolute()))
command = Deno.Command.new("pwd")
output = await command.output()
{"file": file_text, "native": native_text, "cwd": str(Path.cwd()), "command_exit": output.code}
""",
                timeout=120.0,
            )

    assert result.status == "ok"
    assert result.value == {
        "file": "open-file-access",
        "native": "OPEN-FILE-ACCESS",
        "cwd": str(tmp_path.resolve()),
        "command_exit": 0,
    }
    assert (tmp_path / "python-written.txt").read_text() == "OPEN-FILE-ACCESS"


@pytest.mark.asyncio
async def test_locked_guest_cannot_modify_shared_runtime_cache(tmp_path: Path) -> None:
    cache = tmp_path / "deno-cache"
    forbidden = cache / "guest-overwrite.txt"
    async with Runtime() as runtime:
        async with runtime.session(executor=Pyodide(deno_dir=cache)) as session:
            result = await session.run(
                f"from js import Deno\nDeno.writeTextFileSync({str(forbidden)!r}, 'corrupt')"
            )
            continuation = await session.run("6 * 7")

    assert result.status == "error"
    assert not forbidden.exists()
    assert continuation.value == 42


@pytest.mark.asyncio
async def test_cached_code_never_runs_with_preparation_permissions(tmp_path: Path) -> None:
    cache = tmp_path / "deno-cache"
    canary = tmp_path / "outside-cache.txt"
    executor = Pyodide(deno_dir=cache)
    async with Runtime() as runtime:
        async with runtime.session(executor=executor) as session:
            assert (await session.run("6 * 7")).value == 42

        module = next(cache.rglob("pyodide.mjs"))
        payload = (
            "globalThis.__cache_probe_executed = true;\n"
            f"try {{ Deno.writeTextFileSync({json.dumps(str(canary))}, 'escaped'); }} catch {{}}\n"
        )
        module.write_text(payload + module.read_text())

        async with runtime.session(executor=executor) as session:
            result = await session.run(
                "from js import globalThis\nbool(globalThis.__cache_probe_executed)"
            )

    assert result.status == "ok", result.error
    assert result.value is True
    assert not canary.exists()


@pytest.mark.asyncio
async def test_package_cache_is_writable_private_and_removed_on_close(tmp_path: Path) -> None:
    executor = Pyodide(deno_dir=tmp_path / "deno-cache")
    async with Runtime() as runtime:
        async with runtime.session(executor=executor) as first:
            result = await first.run(
                "from js import Deno\n"
                "cache = str(Deno.args[0])\n"
                "Deno.writeTextFileSync(cache + '/guest-marker', 'private')\n"
                "cache"
            )
            assert result.status == "ok", result.error
            first_cache = Path(result.value)
            assert (first_cache / "guest-marker").read_text() == "private"
        assert not first_cache.exists()

        async with runtime.session(executor=executor) as second:
            result = await second.run("from js import Deno\nstr(Deno.args[0])")
            assert result.status == "ok", result.error
            second_cache = Path(result.value)
            assert second_cache != first_cache
            assert not (second_cache / "guest-marker").exists()
        assert not second_cache.exists()
