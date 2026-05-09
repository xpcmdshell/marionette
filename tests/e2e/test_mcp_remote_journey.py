from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from .conftest import assert_http_unauthorized, free_port, post_json, terminate_process, wait_for_json_url


pytestmark = pytest.mark.e2e


def test_mcp_http_server_can_front_a_remote_satellite_as_black_box_client(tmp_path: Path) -> None:
    satellite_port = free_port()
    mcp_port = free_port()
    satellite = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            str(satellite_port),
            "--storage-root",
            str(tmp_path / "satellite-storage"),
            "--workspace-id",
            "remote-mcp",
            "--venv",
            "none",
        ],
        env={**os.environ, "MARIONETTE_AUTH_TOKEN": "satellite-secret"},
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    mcp: subprocess.Popen[str] | None = None
    try:
        wait_for_json_url(f"http://127.0.0.1:{satellite_port}/health", timeout=30.0)
        mcp = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "marionette.cli.mcp",
                "--executor",
                "remote",
                "--remote-url",
                f"http://127.0.0.1:{satellite_port}",
                "--auth-token",
                "satellite-secret",
                "--transport",
                "http",
                "--host",
                "127.0.0.1",
                "--port",
                str(mcp_port),
                "--http-auth-token",
                "mcp-secret",
            ],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        wait_for_json_url(f"http://127.0.0.1:{mcp_port}/health", timeout=30.0)
        assert_http_unauthorized(f"http://127.0.0.1:{mcp_port}/tools")
        headers = {"authorization": "Bearer mcp-secret"}
        ready_event = wait_for_json_url(f"http://127.0.0.1:{mcp_port}/tools", headers=headers, timeout=10.0)
        initialized = _rpc(mcp_port, "initialize", headers=headers)
        tools = _rpc(mcp_port, "tools/list", headers=headers)
        run = _rpc(
            mcp_port,
            "tools/call",
            {
                "name": "run_code",
                "arguments": {
                    "code": '''
await artifacts.save("mcp/remote.json", {"source": "remote-satellite"})
await workflows.create(
    name="remote_summary",
    source="""async def run(prefix: str) -> str:
    data = await artifacts.load("mcp/remote.json")
    return f'{prefix}:{data["source"]}'
""",
)
await workflows.remote_summary(prefix="mcp")
'''
                },
            },
            headers=headers,
        )
        loaded = _rpc(
            mcp_port,
            "tools/call",
            {"name": "run_code", "arguments": {"code": 'await artifacts.load("mcp/remote.json")'}},
            headers=headers,
        )
        rerun = _rpc(
            mcp_port,
            "tools/call",
            {"name": "run_code", "arguments": {"code": 'await workflows.remote_summary(prefix="again")'}},
            headers=headers,
        )

        assert "tools" in ready_event
        assert initialized["result"]["serverInfo"]["name"] == "marionette"
        assert {tool["name"] for tool in tools["result"]["tools"]} >= {"run_code", "list_artifacts"}
        assert run["result"]["structuredContent"]["status"] == "ok"
        assert run["result"]["structuredContent"]["value"] == "mcp:remote-satellite"
        assert loaded["result"]["structuredContent"]["value"] == {"source": "remote-satellite"}
        assert rerun["result"]["structuredContent"]["value"] == "again:remote-satellite"
        assert _rpc(mcp_port, "shutdown", headers=headers)["result"] == {"ok": True}
    finally:
        if mcp is not None:
            terminate_process(mcp)
        terminate_process(satellite)


def _rpc(port: int, method: str, params: dict[str, object] | None = None, *, headers: dict[str, str]) -> dict[str, object]:
    return post_json(
        f"http://127.0.0.1:{port}/rpc",
        {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}},
        headers=headers,
    )
