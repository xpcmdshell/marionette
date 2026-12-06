from __future__ import annotations

import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

from marionette import LocalPython, MCPToolProvider, Runtime, ToolConfig
from marionette.tools import load_tool_providers


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_port(port: int, process: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate(timeout=1)
            raise RuntimeError(
                f"MCP server exited early with {process.returncode}: "
                f"{stdout.decode(errors='replace')} {stderr.decode(errors='replace')}"
            )
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"MCP server did not listen on port {port}")


def _terminate_process(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


@pytest.mark.asyncio
async def test_yaml_mcp_stdio_config_launches_server_and_generates_bindings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = tmp_path / "search_mcp.py"
    server.write_text(
        """
from __future__ import annotations

import os

from mcp.server.fastmcp import FastMCP

mcp = FastMCP("search")


@mcp.tool()
def search(query: str, limit: int = 5) -> dict[str, object]:
    "Search."
    return {
        "query": query,
        "limit": limit,
        "token": os.environ["MARIONETTE_MCP_TEST_TOKEN"],
    }


@mcp.tool()
def announce(text: str = "hello") -> str:
    "Announce text."
    return text


if __name__ == "__main__":
    mcp.run()
""".strip()
    )
    tools_path = tmp_path / "tools"
    tools_path.mkdir()
    monkeypatch.setenv("MARIONETTE_MCP_TEST_TOKEN", "configured-secret")
    (tools_path / "exa.yaml").write_text(
        f"""
name: exa
type: mcp
description: Exa-like search over stdio MCP
transport: stdio
command: {sys.executable}
args:
  - {server}
env:
  MARIONETTE_MCP_TEST_TOKEN: ${{MARIONETTE_MCP_TEST_TOKEN}}
timeout: 15
tags: [web, search]
""".strip()
    )

    runtime = Runtime(tools=ToolConfig.directory(tools_path))

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            result = await session.run(
                """
callables = await tools.exa.list()
value = await tools.exa.search(query="agent tool orchestration", limit=3)
{"callables": callables, "value": value}
""",
                timeout=30.0,
            )

    assert result.status == "ok"
    assert result.value["callables"] == [
        {
            "name": "search",
            "description": "Search.",
            "parameters": ["query", "limit"],
            "required": ["query"],
            "tags": ["mcp", "web", "search"],
        },
        {
            "name": "announce",
            "description": "Announce text.",
            "parameters": ["text"],
            "required": [],
            "tags": ["mcp", "web", "search"],
        },
    ]
    assert result.value["value"] == {
        "query": "agent tool orchestration",
        "limit": 3,
        "token": "configured-secret",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("transport", "server_transport", "url_path"),
    [
        ("streamable_http", "streamable-http", "/mcp"),
        ("sse", "sse", "/sse"),
    ],
)
async def test_yaml_mcp_remote_transports_connect_and_generate_bindings(
    tmp_path: Path, transport: str, server_transport: str, url_path: str
) -> None:
    port = _free_port()
    server = tmp_path / f"{transport}_mcp.py"
    server.write_text(
        f"""
from __future__ import annotations

from mcp.server.fastmcp import FastMCP

mcp = FastMCP("remote", host="127.0.0.1", port={port}, log_level="ERROR")


@mcp.tool()
def ping(text: str) -> dict[str, str]:
    "Echo text over a remote MCP transport."
    return {{"echo": text, "transport": {transport!r}}}


if __name__ == "__main__":
    mcp.run(transport={server_transport!r})
""".strip()
    )
    process = subprocess.Popen(
        [sys.executable, str(server)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        _wait_for_port(port, process)
        tools_path = tmp_path / "tools"
        tools_path.mkdir()
        (tools_path / "remote.yaml").write_text(
            f"""
name: remote
type: mcp
transport: {transport}
url: http://127.0.0.1:{port}{url_path}
timeout: 15
headers:
  x-test: marionette
tags: [remote]
""".strip()
        )

        runtime = Runtime(tools=ToolConfig.directory(tools_path))

        async with runtime:
            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / f"work-{transport}", python=sys.executable)
            ) as session:
                result = await session.run(
                    f"""
callables = await tools.remote.list()
value = await tools.remote.ping(text="hello {transport}")
{{"callables": callables, "value": value}}
""",
                    timeout=30.0,
                )

        assert result.status == "ok"
        assert result.value["callables"] == [
            {
                "name": "ping",
                "description": "Echo text over a remote MCP transport.",
                "parameters": ["text"],
                "required": ["text"],
                "tags": ["mcp", "remote"],
            }
        ]
        assert result.value["value"] == {"echo": f"hello {transport}", "transport": transport}
    finally:
        _terminate_process(process)


def test_yaml_mcp_stdio_config_reports_missing_interpolated_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tools_path = tmp_path / "tools"
    tools_path.mkdir()
    monkeypatch.delenv("MARIONETTE_MCP_REALLY_MISSING_TOKEN", raising=False)
    (tools_path / "exa.yaml").write_text(
        """
name: exa
type: mcp
transport: stdio
command: npx
args: ["-y", "exa-mcp-server"]
env:
  EXA_API_KEY: ${MARIONETTE_MCP_REALLY_MISSING_TOKEN}
""".strip()
    )

    with pytest.raises(ValueError, match="MARIONETTE_MCP_REALLY_MISSING_TOKEN"):
        load_tool_providers(tools_path)


@pytest.mark.asyncio
async def test_mcp_provider_stdio_factory_owns_connection(tmp_path: Path) -> None:
    server = tmp_path / "math_mcp.py"
    server.write_text(
        """
from __future__ import annotations

from mcp.server.fastmcp import FastMCP

mcp = FastMCP("math")


@mcp.tool()
def add(a: int, b: int) -> dict[str, int]:
    "Add two integers."
    return {"sum": a + b}


if __name__ == "__main__":
    mcp.run()
""".strip()
    )
    provider = MCPToolProvider.stdio("math", sys.executable, [str(server)], timeout=15)
    runtime = Runtime(tools=ToolConfig.local([provider]))

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
        ) as session:
            result = await session.run(
                """
callables = await tools.math.list()
value = await tools.math.add(a=2, b=3)
{"callables": callables, "value": value}
""",
                timeout=30.0,
            )

    assert result.status == "ok"
    assert result.value["callables"] == [
        {
            "name": "add",
            "description": "Add two integers.",
            "parameters": ["a", "b"],
            "required": ["a", "b"],
            "tags": ["mcp"],
        }
    ]
    assert result.value["value"] == {"sum": 5}


@pytest.mark.asyncio
async def test_mcp_provider_streamable_http_factory_owns_connection(tmp_path: Path) -> None:
    port = _free_port()
    server = tmp_path / "remote_mcp.py"
    server.write_text(
        f"""
from __future__ import annotations

from mcp.server.fastmcp import FastMCP

mcp = FastMCP("remote", host="127.0.0.1", port={port}, log_level="ERROR")


@mcp.tool()
def ping(text: str) -> dict[str, str]:
    "Echo text."
    return {{"echo": text}}


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
""".strip()
    )
    process = subprocess.Popen(
        [sys.executable, str(server)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        _wait_for_port(port, process)
        provider = MCPToolProvider.streamable_http(
            "remote",
            f"http://127.0.0.1:{port}/mcp",
            headers={"x-test": "marionette"},
            timeout=15,
        )
        runtime = Runtime(tools=ToolConfig.local([provider]))

        async with runtime:
            async with runtime.session(
                executor=LocalPython(workdir=tmp_path / "work", python=sys.executable)
            ) as session:
                result = await session.run(
                    'await tools.remote.ping(text="hello factory")',
                    timeout=30.0,
                )

        assert result.status == "ok"
        assert result.value == {"echo": "hello factory"}
    finally:
        _terminate_process(process)
