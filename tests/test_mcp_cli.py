from __future__ import annotations

import json
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import fakeredis
import httpx
import pytest
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.client.streamable_http import streamable_http_client

from marionette.cli.mcp import (
    ConfigError,
    _storage_from_args,
    build_parser,
    runtime_from_args,
    validate_args,
)
from marionette.dependencies import RuntimeDependenciesDisabledError


def write_workspace(base: Path) -> None:
    (base / "tools").mkdir(parents=True)
    (base / "workflows").mkdir(parents=True)
    (base / "requirements.txt").write_text("packaging\n")
    (base / "tools" / "text.yaml").write_text(
        f"""
name: text
description: Text utilities exposed through the MCP CLI
command:
  - {sys.executable}
  - -c
  - "import argparse,re; p=argparse.ArgumentParser(); p.add_argument('--text', required=True); a=p.parse_args(); print(re.sub(r'[^a-z0-9]+','-',a.text.lower()).strip('-'))"
recipes:
  slugify:
    description: Convert text to a slug
    params:
      text: {{}}
""".lstrip()
    )
    (base / "workflows" / "format_report.py").write_text(
        '''"""Format a report name."""

async def run(slug: str) -> str:
    return f"report:{slug}"
'''
    )


def _value(result: Any) -> Any:
    payload = result.structuredContent
    assert payload is not None
    return payload.get("result", payload)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_port(port: int, process: subprocess.Popen[str], *, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"MCP CLI exited with status {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"MCP CLI did not listen on port {port}")


@pytest.mark.asyncio
async def test_mcp_stdio_command_uses_official_client_and_persists_base_workspace(
    tmp_path: Path,
) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)
    params = StdioServerParameters(
        command=sys.executable,
        args=[
            "-m",
            "marionette.cli.mcp",
            "--base",
            str(base),
            "--executor",
            "local",
            "--python",
            sys.executable,
        ],
    )

    async with stdio_client(params) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as client:
            initialized = await client.initialize()
            listed = await client.list_tools()
            run = await client.call_tool(
                "run_code",
                {
                    "code": """
slug = await tools.text.slugify(text="MCP CLI Report")
formatted = await workflows.format_report(slug=slug)
await artifacts.save("reports/summary.json", {"slug": slug, "formatted": formatted})
{"slug": slug, "formatted": formatted, "deps": await deps.list()}
"""
                },
            )
            artifacts = await client.call_tool("list_artifacts", {})

    assert initialized.serverInfo.name == "marionette"
    assert {tool.name for tool in listed.tools} >= {"run_code", "list_tools", "list_workflows"}
    assert not run.isError
    assert _value(run)["status"] == "ok"
    assert _value(run)["value"] == {
        "slug": "mcp-cli-report",
        "formatted": "report:mcp-cli-report",
        "deps": ["packaging"],
    }
    assert _value(artifacts)[0]["name"] == "reports/summary.json"
    assert json.loads((base / "artifacts" / "reports" / "summary.json").read_text()) == {
        "slug": "mcp-cli-report",
        "formatted": "report:mcp-cli-report",
    }


@pytest.mark.asyncio
async def test_mcp_http_command_uses_official_streamable_http_client(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)
    port = free_port()
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.mcp",
            "--base",
            str(base),
            "--executor",
            "local",
            "--python",
            sys.executable,
            "--transport",
            "http",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--insecure-local-dev",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_for_port(port, process)
        async with streamable_http_client(f"http://127.0.0.1:{port}/mcp") as (
            read_stream,
            write_stream,
            _,
        ):
            async with ClientSession(read_stream, write_stream) as client:
                await client.initialize()
                listed = await client.list_tools()
                run = await client.call_tool(
                    "run_code", {"code": 'await workflows.format_report(slug="http")'}
                )

        assert listed.tools[0].name == "run_code"
        assert not run.isError
        assert _value(run)["status"] == "ok"
        assert _value(run)["value"] == "report:http"
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


@pytest.mark.asyncio
async def test_mcp_http_auth_protects_streamable_http_transport(tmp_path: Path) -> None:
    base = tmp_path / ".marionette"
    write_workspace(base)
    port = free_port()
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.mcp",
            "--base",
            str(base),
            "--executor",
            "local",
            "--python",
            sys.executable,
            "--transport",
            "http",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--http-auth-token",
            "secret",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    url = f"http://127.0.0.1:{port}/mcp"
    try:
        wait_for_port(port, process)
        async with httpx.AsyncClient() as http_client:
            unauthorized = await http_client.get(url)
            assert unauthorized.status_code == 401

        async with httpx.AsyncClient(headers={"Authorization": "Bearer secret"}) as http_client:
            async with streamable_http_client(url, http_client=http_client) as (
                read_stream,
                write_stream,
                _,
            ):
                async with ClientSession(read_stream, write_stream) as client:
                    await client.initialize()
                    run = await client.call_tool("run_code", {"code": "21 * 2"})

        assert not run.isError
        assert _value(run)["value"] == 42
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def test_mcp_remote_mode_rejects_local_workspace_configuration(tmp_path: Path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "marionette.cli.mcp",
            "--remote-url",
            "http://127.0.0.1:8080",
            "--base",
            str(tmp_path / "base"),
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    assert completed.returncode != 0
    assert "remote" in completed.stderr.lower()


def _parsed(*argv: str) -> Any:
    return build_parser().parse_args(list(argv))


def test_mcp_cli_requires_explicit_executor_selection() -> None:
    with pytest.raises(ConfigError):
        validate_args(_parsed("--base", "somewhere"))


def test_mcp_cli_rejects_inapplicable_flags_for_remote_mode(tmp_path: Path) -> None:
    url = "http://127.0.0.1:8080"
    with pytest.raises(ConfigError):
        validate_args(_parsed("--remote-url", url, "--executor", "local"))
    with pytest.raises(ConfigError):
        validate_args(_parsed("--remote-url", url, "--startup-timeout", "45"))
    with pytest.raises(ConfigError):
        validate_args(_parsed("--remote-url", url, "--tools", str(tmp_path)))
    with pytest.raises(ConfigError):
        validate_args(_parsed("--remote-url", url, "--microsandbox-network", "none"))
    with pytest.raises(ConfigError):
        validate_args(_parsed("--remote-url", url, "--sandbox-fs", "vfs"))


def test_mcp_cli_rejects_runtime_dependency_opt_in_for_remote_host() -> None:
    with pytest.raises(ConfigError, match="hosted satellite configures its own"):
        validate_args(
            _parsed(
                "--remote-url",
                "http://127.0.0.1:8080",
                "--dangerously-allow-runtime-deps",
            )
        )


@pytest.mark.parametrize("value", ["0", "-0.001", "inf", "nan"])
def test_mcp_cli_rejects_non_positive_or_non_finite_execution_timeout(value: str) -> None:
    with pytest.raises(ConfigError, match="--execution-timeout must be a finite positive"):
        validate_args(_parsed("--executor", "local", "--execution-timeout", value))


def test_mcp_cli_runtime_dependency_mutation_requires_dangerous_opt_in(tmp_path: Path) -> None:
    disabled = runtime_from_args(
        _parsed("--executor", "local", "--base", str(tmp_path / "disabled"))
    )
    with pytest.raises(RuntimeDependenciesDisabledError):
        disabled.storage.dependency_manager().add("packaging")

    enabled = runtime_from_args(
        _parsed(
            "--executor",
            "local",
            "--base",
            str(tmp_path / "enabled"),
            "--dangerously-allow-runtime-deps",
        )
    )
    assert enabled.storage.dependency_manager().add("packaging") == "packaging"


def test_mcp_cli_applies_runtime_dependency_policy_to_redis_storage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("marionette.redis_storage._redis_client", lambda url: fakeredis.FakeRedis())
    disabled = _storage_from_args(
        _parsed("--executor", "local", "--redis", "redis://localhost:6379/0")
    )
    enabled = _storage_from_args(
        _parsed(
            "--executor",
            "local",
            "--redis",
            "redis://localhost:6379/0",
            "--dangerously-allow-runtime-deps",
        )
    )
    try:
        with pytest.raises(RuntimeDependenciesDisabledError):
            disabled.dependency_manager().add("packaging")
        enabled.dependency_manager().add("packaging")
        assert enabled.dependency_manager().list() == ["packaging"]
    finally:
        disabled.close()
        enabled.close()


@pytest.mark.parametrize(
    "argv",
    [
        ("--executor", "pyodide", "--venv-path", "worker-venv"),
        ("--executor", "local", "--deno-executable", "deno"),
        ("--executor", "local", "--sandbox-fs", "vfs"),
        ("--executor", "local", "--microsandbox-cpus", "2"),
        ("--executor", "pyodide", "--microsandbox-network", "none"),
        ("--executor", "microsandbox", "--python", sys.executable),
        ("--executor", "microsandbox", "--venv-path", "worker-venv"),
    ],
)
def test_mcp_cli_rejects_flags_from_the_other_executor(argv: tuple[str, ...]) -> None:
    with pytest.raises(ConfigError):
        validate_args(_parsed(*argv))


def test_mcp_cli_rejects_fixed_venv_path_for_http_transport() -> None:
    with pytest.raises(
        ConfigError,
        match="--venv-path cannot be combined with --transport http",
    ):
        validate_args(
            _parsed(
                "--executor",
                "local",
                "--transport",
                "http",
                "--venv-path",
                "worker-venv",
            )
        )


def test_mcp_cli_rejects_local_auth_token() -> None:
    with pytest.raises(ConfigError, match="--auth-token requires --remote-url"):
        validate_args(_parsed("--executor", "local", "--auth-token", "secret"))


@pytest.mark.parametrize(
    ("flag", "value"),
    [
        ("--microsandbox-cpus", "0"),
        ("--microsandbox-cpus", "-1"),
        ("--microsandbox-memory-mb", "0"),
        ("--microsandbox-memory-mb", "-1"),
    ],
)
def test_mcp_cli_rejects_non_positive_microsandbox_resources(flag: str, value: str) -> None:
    with pytest.raises(ConfigError):
        validate_args(_parsed("--executor", "microsandbox", flag, value))
