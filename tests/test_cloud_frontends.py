from __future__ import annotations

import json
import os
from contextlib import AsyncExitStack
from pathlib import Path
from typing import Any

import pytest
from mcp.shared.memory import create_connected_server_and_client_session

from marionette import (
    ModalPython,
    RemotePython,
    Runtime,
    RuntimeClient,
    SatelliteServer,
    SpritePython,
    ToolConfig,
    create_mcp_server,
)
from marionette.guest import decode_wire, encode_wire

_BACKENDS = [
    name
    for name, flag in (
        ("modal", "MARIONETTE_RUN_MODAL_E2E"),
        ("sprite", "MARIONETTE_RUN_SPRITE_E2E"),
    )
    if os.environ.get(flag) == "1"
]
if not _BACKENDS:
    pytest.skip(
        "enable Modal or Sprite live checks for billable frontend journeys", allow_module_level=True
    )

pytestmark = [pytest.mark.e2e, pytest.mark.network]
_WORKSPACE = Path(__file__).parent / "fixtures" / "execution_host"


def _value(result: Any) -> Any:
    assert not result.isError, result
    payload = result.structuredContent
    if payload is None:
        return decode_wire(json.loads(result.content[0].text))
    return decode_wire(payload.get("result", payload))


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", _BACKENDS)
@pytest.mark.parametrize("frontend", ["mcp", "hosted-runtime", "remote-worker"])
async def test_cloud_frontends_keep_tools_local_and_replace_execution_state(
    backend: str, frontend: str
) -> None:
    options = {"workspace": _WORKSPACE}
    executor = (
        ModalPython(app_name="marionette-frontend-tests", sandbox_timeout=300, **options)
        if backend == "modal"
        else SpritePython(**options)
    )
    async with AsyncExitStack() as stack:
        tools = ToolConfig.factory("host_tools:create_tools")
        runtime = await stack.enter_async_context(
            Runtime(tools=None if frontend == "remote-worker" else tools)
        )
        if frontend == "hosted-runtime":
            satellite = await stack.enter_async_context(
                SatelliteServer(runtime, executor_factory=lambda: executor, auth_token="test-token")
            )
            remote = await stack.enter_async_context(
                RuntimeClient.connect(satellite.url, token="test-token")
            )
            server = create_mcp_server(remote)
        elif frontend == "remote-worker":
            worker_runtime = await stack.enter_async_context(Runtime(tools=tools))
            satellite = await stack.enter_async_context(
                SatelliteServer(
                    worker_runtime, executor_factory=lambda: executor, auth_token="test-token"
                )
            )
            server = create_mcp_server(
                runtime,
                executor=RemotePython(satellite.url, token="test-token", startup_timeout=300),
            )
        else:
            server = create_mcp_server(runtime, executor=executor)

        async with create_connected_server_and_client_session(server) as client:
            groups = _value(await client.call_tool("list_tools", {}))
            assert {group["name"] for group in groups} == {"native", "cli", "http", "mcp"}
            info = _value(await client.call_tool("call_tool", {"name": "native.info"}))
            payload = bytes(range(256)) * 4096
            exchanged = _value(
                await client.call_tool(
                    "call_tool",
                    {"name": "native.exchange", "arguments": encode_wire({"value": payload})},
                )
            )
            assert exchanged == {"value": payload, "buffer": b"wy"}
            created = _value(
                await client.call_tool(
                    "run_code",
                    {
                        "code": "private = 42\n"
                        "await tools.native.write(path='/tmp/mcp-marker', content='private')\n"
                        "await artifacts.save('mcp.bin', b'saved')\n"
                        "await tools.native.info()"
                    },
                )
            )
            assert created["value"]["identity"] == info["identity"]
            denied = await client.call_tool("call_tool", {"name": "native.forbidden"})
            assert denied.isError
            assert (
                _value(
                    await client.call_tool(
                        "call_tool",
                        {"name": "native.exists", "arguments": {"path": "forbidden-was-called"}},
                    )
                )
                is False
            )
            assert await runtime.artifacts.load("mcp.bin") == b"saved"
            if frontend == "remote-worker":
                assert await worker_runtime.artifacts.list() == []

            _value(await client.call_tool("reset_session", {}))
            fresh = _value(
                await client.call_tool(
                    "run_code",
                    {
                        "code": "{'fresh': 'private' not in globals(), "
                        "'disk': await tools.native.exists(path='/tmp/mcp-marker'), "
                        "'artifact': await artifacts.load('mcp.bin'), "
                        "'info': await tools.native.info()}"
                    },
                )
            )["value"]
            assert fresh["fresh"] is True
            assert fresh["disk"] is False
            assert fresh["artifact"] == b"saved"
            assert fresh["info"]["identity"] != info["identity"]
