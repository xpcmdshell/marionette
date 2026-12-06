from __future__ import annotations

import asyncio
import json
import os
from contextlib import AsyncExitStack
from pathlib import Path
from typing import Any

import pytest
from mcp.shared.memory import create_connected_server_and_client_session

from marionette import (
    FileStorage,
    MicrosandboxPython,
    PythonToolProvider,
    RemotePython,
    Runtime,
    RuntimeClient,
    Sandbox,
    SatelliteServer,
    ToolConfig,
    create_mcp_server,
)
from marionette.client import RemoteRuntimeError
from marionette.guest import decode_wire, encode_wire

if os.environ.get("MARIONETTE_RUN_MICROSANDBOX_E2E") != "1":
    pytest.skip(
        "set MARIONETTE_RUN_MICROSANDBOX_E2E=1 for local microVM tests",
        allow_module_level=True,
    )

import microsandbox

pytestmark = [pytest.mark.e2e, pytest.mark.network]
_TOOL_WORKSPACE = Path(__file__).parent / "fixtures" / "execution_host"


async def _sandbox_names() -> set[str]:
    if microsandbox.default_backend_kind() != microsandbox.BackendKind.LOCAL:
        pytest.fail("Microsandbox tests require the local SDK backend")
    return {sandbox.name for sandbox in (await microsandbox.Sandbox.list()).sandboxes}


@pytest.fixture(autouse=True)
async def _owned_vms_are_reclaimed():
    before = await _sandbox_names()
    yield
    assert await _sandbox_names() == before


def _executor(**options: Any) -> MicrosandboxPython:
    return MicrosandboxPython(
        workspace=_TOOL_WORKSPACE,
        **options,
    )


def _value(result: Any) -> Any:
    assert not result.isError, result
    payload = result.structuredContent
    if payload is None:
        return decode_wire(json.loads(result.content[0].text))
    return decode_wire(payload.get("result", payload))


@pytest.mark.asyncio
@pytest.mark.parametrize("network", ["none", "public"])
async def test_restricted_scripts_use_native_vm_tools_without_caller_authority(
    network: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    caller_file = tmp_path / "caller-only.txt"
    caller_file.write_text("must remain on the caller")
    monkeypatch.setenv("MARIONETTE_TEST_CALLER_SECRET", "caller-secret")
    executor = _executor(
        network=network,
        sandbox=Sandbox(network="deps-only") if network == "public" else Sandbox.locked(),
        env={"MARIONETTE_TEST_GUEST_VALUE": "explicit"},
    )
    async with Runtime(
        deps=["numpy"] if network == "public" else [],
        tools=ToolConfig.factory("host_tools:create_tools"),
    ) as runtime:
        async with runtime.session(executor=executor, timeout=30) as session:
            groups = await session.tools.list()
            assert {group["name"] for group in groups} == {"native", "cli", "http", "mcp"}
            searched = await session.tools.search("reverse")
            assert [
                (group["name"], tool["name"])
                for group in searched
                for tool in group["callables"]
                if tool["name"] == "reverse"
            ] == [("native", "reverse")]
            result = await session.run(
                "import asyncio\nimport sys\n"
                "counter = 40\n"
                "{'engine': sys.platform, 'native': await tools.native.info(), "
                "'cli': await tools.cli.identity(), 'http': await tools.http.identity(), "
                "'mcp': await tools.mcp.identity(), 'groups': await tools.list(), "
                "'values': await asyncio.gather(*[tools.native.reverse(text=x) for x in ('one', 'two', 'three')])}"
            )
            result.raise_for_status()
            value = result.value
            assert value["engine"] == "emscripten"
            assert value["native"]["system"] == "Linux"
            assert value["native"]["explicit_env"] == "explicit"
            assert value["native"]["caller_env"] is None
            assert value["cli"] == {"system": "Linux"}
            assert value["http"] == {"identity": value["native"]["identity"], "system": "Linux"}
            assert value["mcp"] == {"system": "Linux", "cwd": value["native"]["cwd"]}
            assert value["groups"] == groups
            assert value["values"] == ["eno", "owt", "eerht"]
            assert await session.tools.call("native.exists", {"path": str(caller_file)}) is False
            assert await session.tools.call("native.network") is (network == "public")

            for code in (
                "from js import Deno\nawait Deno.readTextFile('/etc/hostname')",
                f"from js import fetch\nawait fetch({value['native']['http_url']!r})",
                "from js import Deno\nawait Deno.Command.new('pwd').output()",
            ):
                denied = await session.run(code)
                assert denied.status == "error", denied

            private = await session.run(
                """
from pathlib import Path

await tools.native.write(path="/tmp/native-only.txt", content="native authority")
ordinary = Path("/tmp/private.txt")
ordinary.write_text("private ordinary file")
await artifacts.save("reports/private.txt", b"private artifact")
staged = Path(artifacts.path, "reports/private.txt")
native_sees_saved = await tools.native.exists(path=str(staged))
staged.unlink()
loaded = await artifacts.load("reports/private.txt")
{
    "ordinary": ordinary.read_text(),
    "native_sees_ordinary": await tools.native.exists(path=str(ordinary)),
    "native_sees_saved": native_sees_saved,
    "native_sees_loaded": await tools.native.exists(path=str(staged)),
    "loaded": loaded,
    "staged": staged.read_bytes(),
    "python_sees_native": Path("/tmp/native-only.txt").exists(),
    "native": await tools.native.read(path="/tmp/native-only.txt"),
}
"""
            )
            private.raise_for_status()
            assert private.value == {
                "ordinary": "private ordinary file",
                "native_sees_ordinary": False,
                "native_sees_saved": False,
                "native_sees_loaded": False,
                "loaded": b"private artifact",
                "staged": b"private artifact",
                "python_sees_native": False,
                "native": "native authority",
            }

            packet = bytes(range(256)) * 4096
            noisy = await session.run("await tools.native.noisy()")
            noisy.raise_for_status()
            assert noisy.value == packet
            assert noisy.stdout == "native tool stdout\n\x00\ufffd\n"
            assert noisy.stderr == "native tool stderr\n"
            assert await session.tools.call("native.exchange", {"value": packet}) == {
                "value": packet,
                "buffer": b"wy",
            }
            forbidden = await session.run("await tools.native.forbidden()")
            assert forbidden.status == "error"
            with pytest.raises(RemoteRuntimeError):
                await session.tools.call("native.forbidden")
            assert (
                await session.tools.call("native.exists", {"path": "forbidden-was-called"}) is False
            )
            assert (await session.run("counter += 2\ncounter")).value == 42
            if network == "public":
                numeric = await session.run("import numpy as np\nint(np.arange(1000).sum())")
                numeric.raise_for_status()
                assert numeric.value == 499500
    assert caller_file.read_text() == "must remain on the caller"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "policy", [Sandbox.open(), Sandbox(fs="real")], ids=["open", "filesystem-only"]
)
async def test_script_permissions_apply_to_the_vm_not_its_tools(
    policy: Sandbox, tmp_path: Path
) -> None:
    caller_file = tmp_path / "caller-only.txt"
    caller_file.write_text("must remain on the caller")
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=_executor(network="none", sandbox=policy)) as session:
            info = await session.tools.call("native.info")
            await session.tools.call(
                "native.write", {"path": "/tmp/native-marker", "content": "vm-file"}
            )
            shared = await session.run(
                f"""
import json
from pathlib import Path
from js import Deno

info = await tools.native.info()
config = Path.cwd() / "script-config.json"
config.write_text(json.dumps({{"source": "python", "count": 42}}))
{{
    "cwd": str(Path.cwd()),
    "native": Path("/tmp/native-marker").read_text(),
    "direct": await Deno.readTextFile("/tmp/native-marker"),
    "config": json.loads(await tools.native.read(path=str(config))),
    "caller_visible": Path({str(caller_file)!r}).exists(),
}}
"""
            )
            shared.raise_for_status()
            assert shared.value == {
                "cwd": info["cwd"],
                "native": "vm-file",
                "direct": "vm-file",
                "config": {"source": "python", "count": 42},
                "caller_visible": False,
            }
            assert await session.tools.call("native.exists", {"path": str(caller_file)}) is False

            command = await session.run("(await Deno.Command.new('pwd').output()).code")
            network = await session.run(
                f"from js import fetch\nresponse = await fetch({info['http_url']!r})\nawait response.text()"
            )
            if policy.commands == "allow":
                command.raise_for_status()
                assert command.value == 0
                network.raise_for_status()
                assert info["identity"] in network.value
            else:
                assert command.status == "error"
                assert network.status == "error"
            # Explicit tools retain native command and network access in either policy.
            assert await session.tools.call("cli.identity") == {"system": "Linux"}
            assert (await session.tools.call("http.identity"))["identity"] == info["identity"]
    assert caller_file.read_text() == "must remain on the caller"


@pytest.mark.asyncio
async def test_jobs_have_distinct_vms_and_share_only_explicit_durable_storage(
    tmp_path: Path,
) -> None:
    storage = FileStorage(tmp_path / "storage")
    executor = _executor(network="none", sandbox=Sandbox(fs="real"))
    async with Runtime(
        storage=storage, tools=ToolConfig.factory("host_tools:create_tools")
    ) as runtime:
        async with AsyncExitStack() as sessions:
            first, second = await asyncio.gather(
                sessions.enter_async_context(runtime.session(executor=executor)),
                sessions.enter_async_context(runtime.session(executor=executor)),
            )
            first_info, second_info = await asyncio.gather(
                first.tools.call("native.info"), second.tools.call("native.info")
            )
            assert first_info["identity"] != second_info["identity"]
            first_result, second_result = await asyncio.gather(
                first.run(
                    "from pathlib import Path\n"
                    "private = 'first'\n"
                    "await tools.native.write(path='/tmp/job-marker', content='first')\n"
                    "await tools.native.write(path='/tmp/native-output', content='acknowledged')\n"
                    "await artifacts.save_file('/tmp/native-output', name='job.bin')\n"
                    "staged = str(Path(artifacts.path, 'job.bin'))\n"
                    "native_saved = await tools.native.read(path=staged)\n"
                    "await tools.native.write(path=staged, content='unsaved working-copy edit')\n"
                    "await workflows.create(name='reverse', source='async def run(text: str):\\n    return await tools.native.reverse(text=text)')\n"
                    "{'private': private, 'staged': native_saved}"
                ),
                second.run(
                    "from pathlib import Path\n"
                    "private = 'second'\n"
                    "await tools.native.write(path='/tmp/job-marker', content='second')\n"
                    "{'private': private, 'disk': Path('/tmp/job-marker').read_text()}"
                ),
            )
            first_result.raise_for_status()
            second_result.raise_for_status()
            assert first_result.value == {"private": "first", "staged": "acknowledged"}
            assert second_result.value == {"private": "second", "disk": "second"}
            await first.close()
            retained = await second.run(
                "{'private': private, 'disk': await tools.native.read(path='/tmp/job-marker'), "
                "'artifact': await artifacts.load('job.bin'), "
                "'staged': await tools.native.read(path=str(Path(artifacts.path, 'job.bin'))), "
                "'workflow': await workflows.reverse(text='second')}"
            )
            retained.raise_for_status()
            assert retained.value == {
                "private": "second",
                "disk": "second",
                "artifact": b"acknowledged",
                "staged": "acknowledged",
                "workflow": "dnoces",
            }

        async with runtime.session(executor=executor) as replacement:
            fresh = await replacement.run(
                "from pathlib import Path\n"
                "{'fresh': 'private' not in globals(), 'disk': await tools.native.exists(path='/tmp/job-marker'), "
                "'artifact': await artifacts.load('job.bin'), "
                "'staged': await tools.native.read(path=str(Path(artifacts.path, 'job.bin'))), "
                "'workflow': await workflows.reverse(text='new')}"
            )
            fresh.raise_for_status()
            assert fresh.value == {
                "fresh": True,
                "disk": False,
                "artifact": b"acknowledged",
                "staged": "acknowledged",
                "workflow": "wen",
            }
    async with Runtime(storage=storage) as reopened:
        assert await reopened.artifacts.load("job.bin") == b"acknowledged"


@pytest.mark.asyncio
async def test_vm_timeout_reclaims_native_tool_work_but_preserves_acknowledged_writes() -> None:
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=_executor(network="none")) as session:
            saved = await session.run("await artifacts.save('before-timeout', b'committed')")
            saved.raise_for_status()
            expired = await session.run("await tools.native.wait(label='timeout')", timeout=0.2)
            assert expired.status == "timeout"
            assert not session.is_running
            assert await runtime.artifacts.load("before-timeout") == b"committed"


@pytest.mark.asyncio
async def test_backend_tool_configuration_failures_never_fall_back_to_caller_tools(
    tmp_path: Path,
) -> None:
    invoked: list[str] = []

    def local() -> str:
        invoked.append("called")
        return "caller"

    async with Runtime(
        tools=ToolConfig.local([PythonToolProvider(namespace="caller", functions={"local": local})])
    ) as runtime:
        with pytest.raises(ValueError):
            runtime.session(executor=MicrosandboxPython(network="none"))
    assert invoked == []

    definitions = tmp_path / "tools"
    definitions.mkdir()
    (definitions / "broken.yaml").write_text("name: broken\ntype: unknown-provider\n")
    async with Runtime(tools=ToolConfig.directory(definitions)) as runtime:
        with pytest.raises((EOFError, RuntimeError, ValueError)):
            async with runtime.session(executor=MicrosandboxPython(network="none")):
                pytest.fail("Malformed backend tool configuration was accepted")
    async with Runtime(tools=ToolConfig.factory("missing_module:create_tools")) as runtime:
        with pytest.raises(Exception, match="ModuleNotFoundError"):
            async with runtime.session(executor=MicrosandboxPython(network="none")):
                pytest.fail("Missing backend factory was accepted")


@pytest.mark.asyncio
@pytest.mark.parametrize("frontend", ["direct", "satellite", "remote-worker"])
async def test_mcp_and_satellite_address_their_session_tools_and_reset_the_vm(
    frontend: str,
) -> None:
    async with AsyncExitStack() as stack:
        tools = ToolConfig.factory("host_tools:create_tools")
        runtime = await stack.enter_async_context(
            Runtime(tools=None if frontend == "remote-worker" else tools)
        )
        executor = _executor(network="none")
        if frontend == "satellite":
            satellite = await stack.enter_async_context(
                SatelliteServer(runtime, executor_factory=lambda: executor, auth_token="test-token")
            )
            remote = await stack.enter_async_context(
                RuntimeClient.connect(satellite.url, token="test-token")
            )
            async with remote.session() as session:
                info = await session.tools.call("native.info")
                assert info["system"] == "Linux"
                discovery = await session.tools.list()
                assert {group["name"] for group in discovery} == {"native", "cli", "http", "mcp"}
                executed = await session.run("await tools.native.info()")
                executed.raise_for_status()
                assert executed.value["identity"] == info["identity"]
                with pytest.raises(RemoteRuntimeError) as error:
                    await session.tools.call("native.unsupported", {"kind": "cycle"})
                assert error.value.kind == "EncodeError"
                pending = asyncio.create_task(
                    session.tools.call("native.wait", {"label": "remote-cancel"})
                )
                try:
                    async with asyncio.timeout(15):
                        while (
                            "remote-cancel"
                            not in (await session.tools.call("native.info"))["entered"]
                        ):
                            await asyncio.sleep(0.01)
                    pending.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await pending
                    assert not session.is_running
                finally:
                    pending.cancel()
                    await asyncio.gather(pending, return_exceptions=True)
            server = create_mcp_server(remote)
        elif frontend == "remote-worker":
            worker_runtime = await stack.enter_async_context(Runtime(tools=tools))
            satellite = await stack.enter_async_context(
                SatelliteServer(
                    worker_runtime, executor_factory=lambda: executor, auth_token="test-token"
                )
            )
            server = create_mcp_server(
                runtime, executor=RemotePython(satellite.url, token="test-token")
            )
        else:
            server = create_mcp_server(runtime, executor=executor)
        async with create_connected_server_and_client_session(server) as client:
            groups = _value(await client.call_tool("list_tools", {}))
            assert {group["name"] for group in groups} == {"native", "cli", "http", "mcp"}
            searched = _value(await client.call_tool("search_tools", {"query": "reverse"}))
            assert [
                (group["name"], tool["name"])
                for group in searched
                for tool in group["callables"]
                if tool["name"] == "reverse"
            ] == [("native", "reverse")]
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
                        "code": "private = 42\nawait tools.native.write(path='/tmp/mcp-marker', content='private')\nawait artifacts.save('mcp.bin', b'saved')\nawait tools.native.info()"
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
            _value(await client.call_tool("reset_session", {}))
            fresh = _value(
                await client.call_tool(
                    "run_code",
                    {
                        "code": "{'fresh': 'private' not in globals(), 'disk': await tools.native.exists(path='/tmp/mcp-marker'), 'artifact': await artifacts.load('mcp.bin'), 'info': await tools.native.info()}"
                    },
                )
            )["value"]
            assert fresh["fresh"] is True
            assert fresh["disk"] is False
            assert fresh["artifact"] == b"saved"
            assert fresh["info"]["identity"] != info["identity"]
