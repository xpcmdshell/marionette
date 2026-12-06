from __future__ import annotations

import asyncio
import json
import os
import shutil
import socket
import subprocess
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from marionette import RuntimeClient
from marionette.guest import decode_wire

if os.environ.get("MARIONETTE_RUN_MICROSANDBOX_E2E") != "1":
    pytest.skip(
        "set MARIONETTE_RUN_MICROSANDBOX_E2E=1 for local microVM CLI tests",
        allow_module_level=True,
    )

import microsandbox

pytestmark = [pytest.mark.e2e, pytest.mark.network]


def _value(result: Any) -> Any:
    assert not result.isError, result
    payload = result.structuredContent
    if payload is None:
        return decode_wire(json.loads(result.content[0].text))
    return decode_wire(payload.get("result", payload))


async def _inventory() -> set[str]:
    if microsandbox.default_backend_kind() != microsandbox.BackendKind.LOCAL:
        pytest.fail("Microsandbox CLI tests require the local SDK backend")
    return {sandbox.name for sandbox in (await microsandbox.Sandbox.list()).sandboxes}


async def _wait_for_health(url: str, process: subprocess.Popen[str]) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=1) as client, asyncio.timeout(30):
        while True:
            if process.poll() is not None:
                stdout, stderr = process.communicate()
                pytest.fail(f"Satellite exited before readiness: {stdout}\n{stderr}")
            try:
                response = await client.get(f"{url}/health")
                response.raise_for_status()
                return response.json()
            except httpx.RequestError:
                await asyncio.sleep(0.05)


@pytest.mark.asyncio
@pytest.mark.parametrize("frontend", ["mcp-stdio", "satellite"])
@pytest.mark.parametrize("tool_source", ["directory", "factory"])
async def test_cli_provisions_vm_tools_and_explicit_script_permissions(
    frontend: str, tool_source: str, tmp_path: Path
) -> None:
    before = await _inventory()
    base = tmp_path / "base"
    tools = base / "tools"
    extra = tmp_path / "extra-tools"
    tools.mkdir(parents=True)
    extra.mkdir()
    caller_only = tmp_path / "caller-only"
    caller_only.write_text("caller secret")
    (base / "requirements.txt").write_text("packaging\n")
    script = (
        "import json, os, platform; print(json.dumps(dict("
        "system=platform.system(), explicit=os.environ.get('RESOLVED'), "
        "leaked=os.environ.get('MARIONETTE_TEST_CALLER_SECRET'), "
        f"caller_file=os.path.exists({str(caller_only)!r}))))"
    )
    for directory, namespace in ((tools, "base"), (extra, "extra")):
        (directory / "tools.json").write_text(
            json.dumps(
                {
                    "name": namespace,
                    "type": "cli",
                    "command": "python",
                    "args": ["-c", script],
                    "env": {"RESOLVED": "${MARIONETTE_TEST_GUEST_VALUE}"},
                    "recipes": {"probe": {"params": {}}},
                }
            )
        )
    tool_flags = [
        "--tools",
        str(extra),
        "--tools",
        str(tools),
        "--tools",
        str(extra),
    ]
    if tool_source == "factory":
        workspace = tmp_path / "factory-workspace"
        workspace.mkdir()
        shutil.copytree(tools, workspace / "tools")
        shutil.copytree(extra, workspace / "extra-tools")
        (workspace / "cli_factory.py").write_text(
            f"""
from pathlib import Path
from marionette.tools import ToolRegistry, load_tool_providers

if Path({str(caller_only)!r}).exists():
    raise RuntimeError("Tool factories must run inside the microVM")

async def create():
    root = Path(__file__).parent
    return ToolRegistry(
        [
            *load_tool_providers(root / "tools"),
            *load_tool_providers(root / "extra-tools"),
        ],
        (),
    )
""".lstrip()
        )
        (tools / "unused.json").write_text("not valid JSON")
        tool_flags = [
            "--tool-factory",
            "cli_factory:create",
            "--microsandbox-workspace",
            str(workspace),
        ]
    environment = {
        **os.environ,
        "MARIONETTE_TEST_GUEST_VALUE": "explicit",
        "MARIONETTE_TEST_CALLER_SECRET": "must-not-leak",
    }
    flags = [
        "--executor",
        "microsandbox",
        *tool_flags,
        "--microsandbox-env",
        "MARIONETTE_TEST_GUEST_VALUE",
        "--microsandbox-network",
        "public",
        "--sandbox-network",
        "deps-only",
        "--sandbox-fs",
        "real",
        "--sandbox-commands",
        "deny",
        "--startup-timeout",
        "120",
    ]
    expected = {"system": "Linux", "explicit": "explicit", "leaked": None, "caller_file": False}
    code = (
        "import sys\nfrom pathlib import Path\nfrom js import Deno\n"
        "Path('/tmp/cli-policy').write_text('vm-only')\n"
        "await artifacts.save('cli-result.json', await tools.base.probe())\n"
        "{'engine': sys.platform, 'base': await tools.base.probe(), 'extra': await tools.extra.probe(), "
        "'file': await Deno.readTextFile('/tmp/cli-policy')}"
    )
    if frontend == "mcp-stdio":
        parameters = StdioServerParameters(
            command=sys.executable,
            args=["-m", "marionette.cli.mcp", "--base", str(base), *flags],
            env=environment,
        )
        async with (
            stdio_client(parameters) as (reader, writer),
            ClientSession(reader, writer) as client,
        ):
            await client.initialize()
            groups = _value(await client.call_tool("list_tools", {}))
            assert {group["name"] for group in groups} == {"base", "extra"}
            assert _value(await client.call_tool("call_tool", {"name": "extra.probe"})) == expected
            result = _value(await client.call_tool("run_code", {"code": code}))["value"]
            installed = _value(
                await client.call_tool(
                    "run_code", {"code": "from packaging.version import parse\nstr(parse('1.2.3'))"}
                )
            )
            assert installed["value"] == "1.2.3"
            denied = await client.call_tool(
                "run_code", {"code": "await Deno.Command.new('pwd').output()"}
            )
            assert denied.isError
        assert json.loads((base / "artifacts" / "cli-result.json").read_text()) == expected
    else:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "marionette.cli.satellite",
                "serve",
                "--storage-root",
                str(base),
                "--port",
                str(port),
                "--auth-token",
                "test-token",
                *flags,
            ],
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            url = f"http://127.0.0.1:{port}"
            health = await _wait_for_health(url, process)
            assert health["tools"] == {"scope": "session"}
            async with RuntimeClient.connect(url, token="test-token") as client:
                async with client.session(timeout=30) as session:
                    groups = await session.tools.list()
                    assert {group["name"] for group in groups} == {"base", "extra"}
                    assert await session.tools.call("extra.probe") == expected
                    executed = await session.run(code)
                    executed.raise_for_status()
                    result = executed.value
                    denied = await session.run("await Deno.Command.new('pwd').output()")
                    assert denied.status == "error"
            assert (
                json.loads(
                    (base / "workspaces" / "default" / "artifacts" / "cli-result.json").read_text()
                )
                == expected
            )
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                await asyncio.to_thread(process.communicate, timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                await asyncio.to_thread(process.communicate, timeout=10)
    assert result == {
        "engine": "emscripten",
        "base": expected,
        "extra": expected,
        "file": "vm-only",
    }
    assert caller_only.read_text() == "caller secret"
    assert await _inventory() == before
