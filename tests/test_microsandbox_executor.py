from __future__ import annotations

import asyncio
import os

import pytest

from marionette import (
    AuditLog,
    MicrosandboxPython,
    PolicyDecision,
    PythonToolProvider,
    Runtime,
    ToolContext,
    ToolRequest,
    policy_middleware,
)

if os.environ.get("MARIONETTE_RUN_MICROSANDBOX_E2E") != "1":
    pytest.skip(
        "set MARIONETTE_RUN_MICROSANDBOX_E2E=1 for local microVM tests",
        allow_module_level=True,
    )

import microsandbox

pytestmark = [pytest.mark.e2e, pytest.mark.network]


async def _sandbox_names() -> set[str]:
    if microsandbox.default_backend_kind() != "local":
        pytest.fail("Microsandbox tests require the local SDK backend")
    return {sandbox.name for sandbox in (await microsandbox.Sandbox.list()).sandboxes}


@pytest.mark.asyncio
@pytest.mark.parametrize("network", ["public", "none"])
async def test_native_microvm_sessions_preserve_host_capabilities_and_isolate_guest_state(
    network: str,
) -> None:
    before = await _sandbox_names()
    entered = 0
    concurrent = asyncio.Event()
    forbidden_calls = []

    async def reverse(text: str) -> str:
        nonlocal entered
        entered += 1
        if entered >= 3:
            concurrent.set()
        await concurrent.wait()
        return text[::-1]

    def forbidden() -> str:
        forbidden_calls.append("called")
        return "secret"

    def unsupported() -> object:
        return object()

    def policy(request: ToolRequest, context: ToolContext) -> PolicyDecision:
        if request.name == "host.forbidden":
            return PolicyDecision.deny(rule_id="deny-secret", reason="not permitted")
        return PolicyDecision.allow(rule_id="allow", reason="permitted")

    executor = MicrosandboxPython(network=network)
    packet = bytes(range(256)) * 4096
    # Offline synchronization targets the private venv, where bootstrap installs
    # msgpack. Image-managed dependencies use sync_deps=False below.
    dependencies = ["numpy"] if network == "public" else ["msgpack"]
    runtime = Runtime(
        deps=dependencies,
        tools=[
            PythonToolProvider(
                namespace="host",
                functions={"reverse": reverse, "forbidden": forbidden, "unsupported": unsupported},
            )
        ],
        tool_middleware=[policy_middleware(policy, audit_log=AuditLog())],
    )
    async with runtime:
        async with runtime.session(executor=executor, timeout=30) as session:
            result = await session.run(
                r"""
import asyncio
import os
from pathlib import Path
counter = 40
Path("/tmp/marionette-session-state").write_text("private")
values = await asyncio.gather(*[tools.host.reverse(text="microvm") for _ in range(3)])
await workflows.create(name="decorate", source='async def run(text: str):\n    return "report:" + await tools.host.reverse(text=text)')
report = await workflows.invoke("decorate", text="microvm")
await artifacts.save("packet.bin", bytes(range(256)) * 4096)
print("worker ready")
os.write(1, b"\x00\xff\n")
os.write(2, b"native stderr\n")
{"values": values, "report": report, "packet": await artifacts.load("packet.bin")}
"""
            )
            result.raise_for_status()
            assert result.value == {
                "values": ["mvorcim"] * 3,
                "report": "report:mvorcim",
                "packet": packet,
            }
            assert result.stdout == "worker ready\n\x00\ufffd\n"
            assert result.stderr == "native stderr\n"
            retained = await session.as_tool()(code="counter += 2\ncounter")
            assert retained["value"] == 42

            denied = await session.run("await tools.host.forbidden()")
            assert denied.status == "error"
            assert forbidden_calls == []
            unencodable = await session.run("await tools.host.unsupported()")
            assert unencodable.status == "error"
            ordinary = await session.run("raise ValueError('ordinary error')")
            assert ordinary.status == "error"
            continued = await session.run("counter")
            continued.raise_for_status()
            assert continued.value == 42

            if network == "public":
                native = await session.run("import numpy as np\nint(np.arange(1000).sum())")
                native.raise_for_status()
                assert native.value == 499500
                expired = await session.run("await asyncio.sleep(30)", timeout=0.1)
                assert expired.status == "timeout"
                assert await _sandbox_names() == before
            else:
                blocked = await session.run(
                    """
import socket
try:
    connection = socket.create_connection(("1.1.1.1", 443), timeout=0.5)
except OSError:
    blocked = True
else:
    connection.close()
    blocked = False
blocked
"""
                )
                blocked.raise_for_status()
                assert blocked.value is True
        assert await _sandbox_names() == before
        assert await runtime.artifacts.load("packet.bin") == packet

        async with runtime.session(executor=executor, timeout=30) as replacement:
            fresh = await replacement.run(
                """
from pathlib import Path
{
    "fresh": "counter" not in globals(),
    "disk_fresh": not Path("/tmp/marionette-session-state").exists(),
    "packet": await artifacts.load("packet.bin"),
    "workflow": await workflows.invoke("decorate", text="new"),
}
"""
            )
            fresh.raise_for_status()
            assert fresh.value == {
                "fresh": True,
                "disk_fresh": True,
                "packet": packet,
                "workflow": "report:wen",
            }
    if network == "none":
        async with Runtime(deps=["pip"]) as image_runtime:
            async with image_runtime.session(executor=executor, sync_deps=False) as image_session:
                installed = await image_session.run(
                    "import subprocess, sys\n"
                    "subprocess.run([sys.executable, '-m', 'pip', 'show', 'pip'], "
                    "check=True, capture_output=True, text=True).stdout"
                )
                installed.raise_for_status()
                assert "Name: pip" in installed.value
    assert await _sandbox_names() == before
