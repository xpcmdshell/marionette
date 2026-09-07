from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import httpx
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from .conftest import free_port, terminate_process, wait_for_json_url, wait_for_port

pytestmark = pytest.mark.e2e


def _value(result: object) -> object:
    payload = getattr(result, "structuredContent", None)
    assert isinstance(payload, dict)
    return payload.get("result", payload)


@pytest.mark.asyncio
async def test_mcp_http_server_can_front_a_remote_satellite_as_black_box_client(
    tmp_path: Path,
) -> None:
    satellite_port = free_port()
    mcp_port = free_port()
    satellite = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "marionette.cli.satellite",
            "serve",
            "--executor",
            "local",
            "--host",
            "127.0.0.1",
            "--port",
            str(satellite_port),
            "--storage-root",
            str(tmp_path / "satellite-storage"),
            "--workspace-id",
            "remote-mcp",
            "--python",
            sys.executable,
        ],
        env={**os.environ, "MARIONETTE_AUTH_TOKEN": "satellite-secret"},
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    mcp: subprocess.Popen[str] | None = None
    try:
        satellite_url = f"http://127.0.0.1:{satellite_port}"
        wait_for_json_url(f"{satellite_url}/health", timeout=30.0)
        mcp = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "marionette.cli.mcp",
                "--remote-url",
                satellite_url,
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
        mcp_url = f"http://127.0.0.1:{mcp_port}/mcp"
        wait_for_port(mcp_port, mcp, timeout=30)

        async with httpx.AsyncClient() as http_client:
            unauthorized = await http_client.get(mcp_url)
            assert unauthorized.status_code == 401

        async with httpx.AsyncClient(headers={"Authorization": "Bearer mcp-secret"}) as http_client:
            async with (
                streamable_http_client(mcp_url, http_client=http_client) as (
                    read_stream,
                    write_stream,
                    _,
                ),
                ClientSession(read_stream, write_stream) as client,
            ):
                initialized = await client.initialize()
                tools = await client.list_tools()
                run = await client.call_tool(
                    "run_code",
                    {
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
                )
                loaded = await client.call_tool(
                    "run_code",
                    {"code": 'await artifacts.load("mcp/remote.json")'},
                )
                rerun = await client.call_tool(
                    "run_code",
                    {"code": 'await workflows.remote_summary(prefix="again")'},
                )

        assert initialized.serverInfo.name == "marionette"
        assert {tool.name for tool in tools.tools} >= {"run_code", "list_artifacts"}
        assert not run.isError
        assert _value(run)["status"] == "ok"  # type: ignore[index]
        assert _value(run)["value"] == "mcp:remote-satellite"  # type: ignore[index]
        assert _value(loaded)["value"] == {"source": "remote-satellite"}  # type: ignore[index]
        assert _value(rerun)["value"] == "again:remote-satellite"  # type: ignore[index]
    finally:
        if mcp is not None:
            terminate_process(mcp)
        terminate_process(satellite)
