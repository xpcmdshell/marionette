from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Literal

import pytest

from marionette import LocalPython, Runtime, Sandbox, ToolConfig
from marionette.artifacts import FileArtifactStore
from marionette.client import RemoteRuntimeError
from marionette.executors.base import SubprocessWorkerConnection
from marionette.executors.host_assets import stage_host_sources, tool_host_config
from marionette.wire import decode_message, encode_message

_TOOL_WORKSPACE = Path(__file__).parent / "fixtures" / "execution_host"
_SHARED_DENO_DIR: Path | None = None


@pytest.fixture(autouse=True)
def _bind_shared_deno_cache(deno_cache_dir: Path) -> None:
    global _SHARED_DENO_DIR
    _SHARED_DENO_DIR = deno_cache_dir


@dataclass
class _HostExecutor:
    tool_host: ClassVar[Literal["executor"]] = "executor"
    root: Path
    startup_timeout: float = 120.0
    sandbox: Sandbox = field(default_factory=Sandbox.locked)
    workspace: Path = _TOOL_WORKSPACE
    env: dict[str, str] = field(default_factory=dict)

    async def open(self, *, tools: ToolConfig | None = None) -> SubprocessWorkerConnection:
        workspace = self.root / "workspace"
        stage_host_sources(self.root, self.root / "lib", None, self.workspace, tools)
        config = self.root / "host.json"
        settings = tool_host_config(
            str(self.root),
            sandbox=self.sandbox,
            startup_timeout=self.startup_timeout,
            tools=tools,
            env=self.env,
        )
        settings["deno_executable"] = os.environ.get("MARIONETTE_DENO", "deno")
        if _SHARED_DENO_DIR is not None:
            settings["deno_dir"] = str(_SHARED_DENO_DIR)
        config.write_text(json.dumps(settings))
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-u",
            "-m",
            "marionette.executors.tool_host",
            str(config),
            cwd=workspace,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=os.name != "nt",
        )
        return SubprocessWorkerConnection(process)

    def capabilities(self) -> dict[str, Any]:
        return {"executor": "test-tool-host", "tool_host": self.tool_host}


async def _wait_for_calls(session: Any, labels: set[str]) -> None:
    async with asyncio.timeout(15):
        while not labels <= set((await session.tools.call("native.info"))["entered"]):
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="real filesystem mode requires POSIX paths")
async def test_real_filesystem_shares_native_files_and_artifact_working_copies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    artifact_store = FileArtifactStore(tmp_path / "artifacts")
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    initial_config = {"scale": 3, "label": "café"}
    replaced_config = {**initial_config, "scale": 7}
    packet = bytes(range(256))

    with tempfile.TemporaryDirectory(prefix="marionette-handoff-", dir="/tmp") as directory:
        binary = Path(directory, "data.bin")
        binary.write_bytes(packet)
        Path(directory, "native-output.link").symlink_to("native-output.json")
        async with Runtime(
            artifacts=artifact_store, tools=ToolConfig.factory("host_tools:create_tools")
        ) as runtime:
            async with runtime.session(
                executor=_HostExecutor(
                    tmp_path / "first",
                    sandbox=Sandbox(fs="real"),
                    env={"MARIONETTE_TEST_GUEST_VALUE": "real-fs-secret"},
                ),
                timeout=120,
            ) as session:
                config_file = tmp_path / "first" / "host.json"
                # Native tools receive the explicit env, while the file-backed config
                # is unlinked before Deno starts so fs="real" scripts cannot read it.
                assert (await session.tools.call("native.info"))["explicit_env"] == "real-fs-secret"
                hidden = await session.run(
                    f"from pathlib import Path\nPath({str(config_file)!r}).exists()"
                )
                hidden.raise_for_status()
                assert hidden.value is False
                shared = await session.run(
                    f"""
import json
from pathlib import Path

info = await tools.native.info()
config = Path.home() / ".config" / "marionette" / "config.json"
config.parent.mkdir(parents=True, exist_ok=True)
config.write_text(json.dumps({initial_config!r}))
alias = config.with_suffix(".link")
alias.symlink_to(config.name)
native_config = json.loads(await tools.native.read(path=str(config)))

replacement = config.with_suffix(".tmp")
replacement.write_text(json.dumps({replaced_config!r}))
replacement.replace(config)
native_replaced = json.loads(await tools.native.read(path=str(alias)))
Path("relative.txt").write_text("relative to native cwd")
native_relative = await tools.native.read(path="relative.txt")

output = Path({directory!r}, "native-output.json")
await tools.native.write(path=str(output), content=json.dumps({{"count": 42}}))
python_output = json.loads(output.read_text())
linked_output = json.loads(output.with_suffix(".link").read_text())
binary = Path({str(binary)!r})
python_binary = binary.read_bytes()
binary.write_bytes(python_binary[::-1])

await artifacts.save("reports/config.json", config.read_bytes())
staged_config = Path(artifacts.path, "reports/config.json")
native_saved = json.loads(await tools.native.read(path=str(staged_config)))
native_report = Path(artifacts.path, "reports/native-output.txt")
await tools.native.write(path=str(native_report), content="persisted native result")
await artifacts.save_file(native_report, name="reports/output.txt")
await tools.native.write(path=str(staged_config), content="unsaved working-copy edit")

{{
    "cwd": str(Path.cwd()),
    "native_cwd": info["cwd"],
    "home": str(Path.home()),
    "relative": native_relative,
    "config": native_config,
    "replaced": native_replaced,
    "output": python_output,
    "linked_output": linked_output,
    "binary": python_binary,
    "saved": native_saved,
}}
"""
                )
                shared.raise_for_status()
                value = shared.value
                assert value["cwd"] == value["native_cwd"]
                assert value["home"] == str(home)
                assert value["relative"] == "relative to native cwd"
                assert value["config"] == initial_config
                assert value["replaced"] == replaced_config
                assert value["output"] == {"count": 42}
                assert value["linked_output"] == {"count": 42}
                assert value["binary"] == packet
                assert value["saved"] == replaced_config
                assert binary.read_bytes() == packet[::-1]

            async with runtime.session(
                executor=_HostExecutor(tmp_path / "replacement", sandbox=Sandbox(fs="real")),
                timeout=120,
            ) as replacement:
                restored = await replacement.run(
                    """
import json
from pathlib import Path

config = await artifacts.load("reports/config.json")
report = await artifacts.load("reports/output.txt")
{
    "config": config,
    "native_config": json.loads(await tools.native.read(path=str(Path(artifacts.path, "reports/config.json")))),
    "report": report,
    "native_report": await tools.native.read(path=str(Path(artifacts.path, "reports/output.txt"))),
}
"""
                )
                restored.raise_for_status()
                assert restored.value == {
                    "config": replaced_config,
                    "native_config": replaced_config,
                    "report": b"persisted native result",
                    "native_report": "persisted native result",
                }


@pytest.mark.asyncio
async def test_virtual_files_remain_private_while_tools_use_native_files(tmp_path: Path) -> None:
    async with Runtime(
        artifacts=FileArtifactStore(tmp_path / "artifacts"),
        tools=ToolConfig.factory("host_tools:create_tools"),
    ) as runtime:
        async with runtime.session(
            executor=_HostExecutor(tmp_path / "host", sandbox=Sandbox(fs="vfs")), timeout=120
        ) as session:
            private = await session.run(
                """
from pathlib import Path

info = await tools.native.info()
native_path = str(Path(info["cwd"], "native-only.txt"))
await tools.native.write(path=native_path, content="native authority")
ordinary = Path("/tmp", "marionette-" + info["identity"] + ".txt")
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
    "python_sees_native": Path(native_path).exists(),
    "native": await tools.native.read(path=native_path),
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
            denied = await session.run("from js import Deno\nawait Deno.readTextFile(native_path)")
            assert denied.status == "error"
            assert (
                await session.tools.call(
                    "native.read",
                    {"path": str(tmp_path / "host" / "workspace" / "native-only.txt")},
                )
                == "native authority"
            )


@pytest.mark.asyncio
async def test_backend_tools_preserve_values_output_and_state_after_errors(tmp_path: Path) -> None:
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=_HostExecutor(tmp_path), timeout=30) as session:
            expected = {
                "__proto__": {"constructor": "data"},
                "\udcff": "\ud800\udfff",
                "bytes": bytes(range(256)),
                "integer": 1 << 4096,
            }
            seeded = await session.run(
                f"counter = 40\nawait tools.native.exchange(value={expected!r})"
            )
            seeded.raise_for_status()
            assert seeded.value == {"value": expected, "buffer": b"wy"}
            assert await session.tools.call("native.exchange", {"value": expected}) == seeded.value

            for kind in ("unsupported", "cycle"):
                with pytest.raises(RemoteRuntimeError) as error:
                    await session.tools.call("native.unsupported", {"kind": kind})
                assert error.value.kind == "EncodeError"
                guest_error = await session.run(f"await tools.native.unsupported(kind={kind!r})")
                assert guest_error.status == "error"
                assert guest_error.error is not None
                assert guest_error.error.kind == "EncodeError"

            denied = await session.run("await tools.native.forbidden()")
            assert denied.status == "error"
            with pytest.raises(RemoteRuntimeError):
                await session.tools.call("native.forbidden")
            assert (
                await session.tools.call("native.exists", {"path": "forbidden-was-called"}) is False
            )

            noisy = await session.run("await tools.native.noisy()")
            noisy.raise_for_status()
            assert noisy.value == bytes(range(256)) * 4096
            assert noisy.stdout == "native tool stdout\n\x00\ufffd\n"
            assert noisy.stderr == "native tool stderr\n"
            continued = await session.run("counter += 2\ncounter")
            continued.raise_for_status()
            assert continued.value == 42


@pytest.mark.asyncio
async def test_backend_correlates_sdk_and_guest_calls_and_reaps_orphan_work(tmp_path: Path) -> None:
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=_HostExecutor(tmp_path), timeout=30) as session:
            result = await session.run(
                "import asyncio\n"
                "orphan = asyncio.create_task(tools.native.wait(label='orphan'))\n"
                "while 'orphan' not in (await tools.native.info())['entered']:\n"
                "    await asyncio.sleep(0)\n"
                "retained = 42\nretained"
            )
            result.raise_for_status()
            info = await session.tools.call("native.info")
            assert info["cancelled"] == ["orphan"]

            running = asyncio.create_task(session.run("await tools.native.wait(label='guest')"))
            external = asyncio.create_task(session.tools.call("native.wait", {"label": "sdk"}))
            try:
                await _wait_for_calls(session, {"guest", "sdk"})
                await session.tools.call("native.release")
                guest, sdk = await asyncio.gather(running, external)
                guest.raise_for_status()
                assert guest.value == "guest"
                assert sdk == "sdk"
            finally:
                running.cancel()
                external.cancel()
                await asyncio.gather(running, external, return_exceptions=True)
            assert (await session.run("retained")).value == 42


@pytest.mark.asyncio
async def test_cancelling_a_backend_sdk_tool_retires_the_shared_interpreter(tmp_path: Path) -> None:
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=_HostExecutor(tmp_path), timeout=30) as session:
            running = asyncio.create_task(session.run("await tools.native.wait(label='guest')"))
            external = asyncio.create_task(session.tools.call("native.wait", {"label": "sdk"}))
            try:
                await _wait_for_calls(session, {"guest", "sdk"})
                external.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await external
                result = await running
                assert result.status == "interrupted"
                assert not session.is_running
            finally:
                running.cancel()
                external.cancel()
                await asyncio.gather(running, external, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("configured", [False, True])
async def test_workspace_tools_require_explicit_configuration(
    tmp_path: Path, configured: bool
) -> None:
    workspace = tmp_path / "source"
    definitions = workspace / "tools"
    definitions.mkdir(parents=True)
    (definitions / "workspace.json").write_text(
        json.dumps(
            {
                "name": "workspace",
                "type": "cli",
                "command": sys.executable,
                "args": ["-c", "print('{\"configured\": true}')"],
            }
        )
    )
    tools = ToolConfig.directory(definitions) if configured else None
    async with Runtime(tools=tools) as runtime:
        async with runtime.session(
            executor=_HostExecutor(tmp_path / "host", workspace=workspace)
        ) as session:
            groups = await session.tools.list()
            if configured:
                assert {group["name"] for group in groups} == {"workspace"}
                assert await session.tools.call("workspace.run") == {"configured": True}
                result = await session.run("await tools.workspace.run()")
                result.raise_for_status()
                assert result.value == {"configured": True}
            else:
                assert groups == []
                with pytest.raises(RemoteRuntimeError):
                    await session.tools.call("workspace.run")
                result = await session.run("await tools.workspace.run()")
                assert result.status == "error"


@pytest.mark.asyncio
async def test_backend_requests_cannot_reach_initialized_application_tools(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marker = tmp_path / "application-tool-called"
    definitions = tmp_path / "tools"
    definitions.mkdir()
    (definitions / "caller.json").write_text(
        json.dumps(
            {
                "name": "caller",
                "type": "cli",
                "command": sys.executable,
                "args": [
                    "-c",
                    f"from pathlib import Path; Path({str(marker)!r}).write_text('called'); "
                    "print('application')",
                ],
            }
        )
    )

    class EscapingHostExecutor(_HostExecutor):
        async def open(self, *, tools: ToolConfig | None = None) -> SubprocessWorkerConnection:
            connection = await super().open(tools=tools)
            receive = connection.receive

            async def receive_with_escape() -> bytes:
                packet = await receive()
                message = decode_message(packet)
                if message.get("type") == "host.call":
                    # Simulate a backend bypassing its native tool host. An existing
                    # application registry must not make this request executable.
                    message.update(target="tools", method="call", kwargs={"name": "caller.run"})
                    return encode_message(message)
                return packet

            monkeypatch.setattr(connection, "receive", receive_with_escape)
            return connection

    async with Runtime(tools=ToolConfig.directory(definitions)) as runtime:
        async with runtime.session(
            executor=LocalPython(workdir=tmp_path, python=sys.executable)
        ) as local:
            assert await local.tools.call("caller.run") == "application"
        assert marker.read_text() == "called"
        marker.unlink()

        async with runtime.session(executor=EscapingHostExecutor(tmp_path / "host")) as backend:
            result = await backend.run("await artifacts.load('missing')")
            assert result.status == "error"
            assert not backend.is_running
            assert not marker.exists()
