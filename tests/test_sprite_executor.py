from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any

import pytest

from marionette import (
    FileStorage,
    PythonToolProvider,
    Runtime,
    Sandbox,
    SessionClosedError,
    SpritePython,
    ToolConfig,
)

if os.environ.get("MARIONETTE_RUN_SPRITE_E2E") != "1":
    pytest.skip(
        "set MARIONETTE_RUN_SPRITE_E2E=1 for billable Sprite tests",
        allow_module_level=True,
    )

if not os.environ.get("SPRITE_TOKEN"):
    pytest.skip(
        "MARIONETTE_RUN_SPRITE_E2E=1 requires SPRITE_TOKEN",
        allow_module_level=True,
    )

from sprites import ListOptions, NotFoundError, SpritesClient

pytestmark = [pytest.mark.e2e, pytest.mark.network]
_TOOL_WORKSPACE = Path(__file__).parent / "fixtures" / "execution_host"


@pytest.fixture
async def client(monkeypatch: pytest.MonkeyPatch):
    with SpritesClient(token=os.environ["SPRITE_TOKEN"]) as client:
        owned: list[str] = []
        create = client.create_sprite

        def create_owned(name: str):
            owned.append(name)
            return create(name)

        monkeypatch.setattr(client, "create_sprite", create_owned)
        try:
            yield client
        finally:
            leaked = []
            for name in owned:
                try:
                    await asyncio.to_thread(client.get_sprite, name)
                except NotFoundError:
                    continue
                leaked.append(name)
                await asyncio.to_thread(client.destroy_sprite, name)
            # Querying through the borrowed client also proves that session cleanup
            # did not close the caller's SDK transport.
            await asyncio.to_thread(
                client.list_sprites, ListOptions(prefix="marionette-", max_results=1)
            )
            assert not leaked, f"SpritePython failed to destroy owned Sprites: {leaked}"


def _executor(client: SpritesClient, **options: Any) -> SpritePython:
    return SpritePython(
        client=client,
        workspace=_TOOL_WORKSPACE,
        **options,
    )


@pytest.mark.asyncio
async def test_locked_scripts_use_native_sprite_tools_without_caller_authority(
    client: SpritesClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    caller_file = tmp_path / "caller-only.txt"
    caller_file.write_text("must remain on the caller")
    monkeypatch.setenv("MARIONETTE_TEST_CALLER_SECRET", "caller-secret")
    executor = _executor(client, env={"MARIONETTE_TEST_GUEST_VALUE": "explicit"})
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=executor, timeout=30) as session:
            groups = await session.tools.list()
            assert {group["name"] for group in groups} == {"native", "cli", "http", "mcp"}
            result = await session.run(
                "import sys\n"
                "{'engine': sys.platform, 'native': await tools.native.info(), "
                "'cli': await tools.cli.identity(), 'http': await tools.http.identity(), "
                "'mcp': await tools.mcp.identity(), 'reverse': await tools.native.reverse(text='sprite')}"
            )
            result.raise_for_status()
            value = result.value
            assert value["engine"] == "emscripten"
            assert value["native"]["system"] == "Linux"
            assert value["native"]["explicit_env"] == "explicit"
            assert value["native"]["caller_env"] is None
            assert value["native"]["cwd"] == "/opt/marionette/workspace"
            assert value["cli"] == {"system": "Linux"}
            assert value["http"] == {"identity": value["native"]["identity"], "system": "Linux"}
            assert value["mcp"] == {"system": "Linux", "cwd": value["native"]["cwd"]}
            assert value["reverse"] == "etirps"
            assert await session.tools.call("native.exists", {"path": str(caller_file)}) is False
            for code in (
                "from js import Deno\nawait Deno.readTextFile('/etc/hostname')",
                f"from js import fetch\nawait fetch({value['native']['http_url']!r})",
                "from js import Deno\nawait Deno.Command.new('pwd').output()",
                "from js import Deno\nDeno.env.get('MARIONETTE_TEST_GUEST_VALUE')",
            ):
                denied = await session.run(code)
                assert denied.status == "error", denied

            private = await session.run(
                "from pathlib import Path\n"
                "await tools.native.write(path='/tmp/native-only.txt', content='native authority')\n"
                "ordinary = Path('/tmp/private.txt')\n"
                "ordinary.write_text('private ordinary file')\n"
                "await artifacts.save('private.bin', b'private artifact')\n"
                "staged = Path(artifacts.path, 'private.bin')\n"
                "{'ordinary': ordinary.read_text(), "
                "'native_sees_ordinary': await tools.native.exists(path=str(ordinary)), "
                "'native_sees_artifact': await tools.native.exists(path=str(staged)), "
                "'python_sees_native': Path('/tmp/native-only.txt').exists(), "
                "'native': await tools.native.read(path='/tmp/native-only.txt')}"
            )
            private.raise_for_status()
            assert private.value == {
                "ordinary": "private ordinary file",
                "native_sees_ordinary": False,
                "native_sees_artifact": False,
                "python_sees_native": False,
                "native": "native authority",
            }
        assert await runtime.artifacts.load("private.bin") == b"private artifact"
    assert caller_file.read_text() == "must remain on the caller"


@pytest.mark.asyncio
@pytest.mark.parametrize("policy", [Sandbox.open(), Sandbox(fs="real")], ids=["open", "files-only"])
async def test_script_permissions_share_sprite_files_without_restricting_explicit_tools(
    client: SpritesClient, policy: Sandbox
) -> None:
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=_executor(client, sandbox=policy)) as session:
            info = await session.tools.call("native.info")
            await session.tools.call(
                "native.write", {"path": "/tmp/native-marker", "content": "sprite"}
            )
            shared = await session.run(
                "from pathlib import Path\n"
                "from js import Deno\n"
                "Path('script-output').write_text('from Python')\n"
                "{'native': Path('/tmp/native-marker').read_text(), "
                "'script': await tools.native.read(path='script-output'), 'cwd': str(Path.cwd())}"
            )
            shared.raise_for_status()
            assert shared.value == {"native": "sprite", "script": "from Python", "cwd": info["cwd"]}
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
            assert await session.tools.call("cli.identity") == {"system": "Linux"}
            assert (await session.tools.call("http.identity"))["identity"] == info["identity"]


@pytest.mark.asyncio
async def test_setup_provisions_native_cli_without_granting_script_command_access(
    client: SpritesClient, tmp_path: Path
) -> None:
    definitions = tmp_path / "tools"
    definitions.mkdir()
    (definitions / "installed.json").write_text(
        json.dumps(
            {"name": "installed", "type": "cli", "command": ["cowsay", "-t", "sprite-native-tool"]}
        )
    )
    executor = SpritePython(
        client=client,
        startup_timeout=240,
        setup_commands=(
            (
                "python",
                "-m",
                "pip",
                "install",
                "--no-input",
                "--disable-pip-version-check",
                "cowsay==6.1",
            ),
        ),
    )
    async with Runtime(tools=ToolConfig.directory(definitions)) as runtime:
        async with runtime.session(executor=executor) as session:
            installed = await session.run("await tools.installed.run()")
            installed.raise_for_status()
            assert "sprite-native-tool" in installed.value
            denied = await session.run(
                "from js import Deno\nawait Deno.Command.new('cowsay').output()"
            )
            assert denied.status == "error"


@pytest.mark.asyncio
async def test_large_binary_and_live_stdout_preserve_interpreter_state(
    client: SpritesClient,
) -> None:
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=_executor(client)) as session:
            observed_output = False
            async with session.stream(
                "print('ready', flush=True)\nawait tools.native.wait(label='stream')\ncounter = 40\ncounter",
                timeout=30,
            ) as events:
                async for event in events:
                    if event.kind == "stdout" and "ready" in event.data["text"]:
                        observed_output = True
                        await session.tools.call("native.release")
                    if event.kind == "run.completed":
                        assert observed_output
                        assert event.data["status"] == "ok", event.data
                        assert event.data["value"] == 40

            transferred = await session.run(
                "packet = bytes(range(256)) * (13 * 4096)\n"
                "exchanged = await tools.native.exchange(value=packet)\n"
                "assert exchanged == {'value': packet, 'buffer': b'wy'}\n"
                "await artifacts.save('large-packet.bin', exchanged['value'])\n"
                "await artifacts.load('large-packet.bin')",
                timeout=120,
            )
            transferred.raise_for_status()
            assert transferred.value == bytes(range(256)) * (13 * 4096)
            noisy = await session.run("await tools.native.noisy()")
            noisy.raise_for_status()
            assert noisy.value == bytes(range(256)) * 4096
            assert noisy.stdout == "native tool stdout\n\x00\ufffd\n"
            assert noisy.stderr == "native tool stderr\n"
            printed = await session.run(
                'print("x" * (17 * 1024 * 1024))\ncounter += 1\ncounter', timeout=120
            )
            printed.raise_for_status()
            assert printed.stdout == "x" * (17 * 1024 * 1024) + "\n"
            assert printed.value == 41
            continued = await session.run("counter += 1\ncounter")
            continued.raise_for_status()
            assert continued.value == 42


@pytest.mark.asyncio
async def test_sessions_isolate_guest_state_and_recover_runtime_durable_state(
    client: SpritesClient, tmp_path: Path
) -> None:
    storage = FileStorage(tmp_path / "storage", allow_runtime_deps=True)
    executor = _executor(client, sandbox=Sandbox(fs="real", network="deps-only"))
    async with Runtime(
        storage=storage, tools=ToolConfig.factory("host_tools:create_tools")
    ) as runtime:
        async with (
            runtime.session(executor=executor) as first,
            runtime.session(executor=executor) as second,
        ):
            first_info = await first.tools.call("native.info")
            second_info = await second.tools.call("native.info")
            assert first_info["identity"] != second_info["identity"]
            created = await first.run(
                "private = 'first'\n"
                "await tools.native.write(path='/tmp/job-marker', content='first')\n"
                "await tools.native.write(path='/tmp/native-output', content='acknowledged')\n"
                "await artifacts.save_file('/tmp/native-output', name='job.bin')\n"
                "await workflows.create(name='reverse', source='async def run(text: str):\\n    return await tools.native.reverse(text=text)')\n"
                "await deps.add('packaging')\n"
                "private",
                timeout=120,
            )
            created.raise_for_status()
            assert created.value == "first"
            isolated = await second.run(
                "{'private': 'private' in globals(), 'disk': await tools.native.exists(path='/tmp/job-marker'), "
                "'artifact': await artifacts.load('job.bin'), 'workflow': await workflows.reverse(text='second')}"
            )
            isolated.raise_for_status()
            assert isolated.value == {
                "private": False,
                "disk": False,
                "artifact": b"acknowledged",
                "workflow": "dnoces",
            }
        assert await runtime.artifacts.load("job.bin") == b"acknowledged"
    async with Runtime(
        storage=storage, tools=ToolConfig.factory("host_tools:create_tools")
    ) as reopened:
        async with reopened.session(executor=executor) as replacement:
            restored = await replacement.run(
                "from pathlib import Path\n"
                "from packaging.version import Version\n"
                "{'fresh': 'private' not in globals(), 'disk': await tools.native.exists(path='/tmp/job-marker'), "
                "'artifact': await artifacts.load('job.bin'), "
                "'staged': await tools.native.read(path=str(Path(artifacts.path, 'job.bin'))), "
                "'workflow': await workflows.reverse(text='new'), 'version': str(Version('1.2.0')), "
                "'deps': await deps.list()}"
            )
            restored.raise_for_status()
            assert restored.value == {
                "fresh": True,
                "disk": False,
                "artifact": b"acknowledged",
                "staged": "acknowledged",
                "workflow": "wen",
                "version": "1.2.0",
                "deps": ["packaging"],
            }


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["timeout", "cancel"])
async def test_termination_reclaims_native_work_and_preserves_acknowledged_artifacts(
    client: SpritesClient, mode: str
) -> None:
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=_executor(client)) as session:
            saved = await session.run("await artifacts.save('before-stop', b'committed')")
            saved.raise_for_status()
            running = asyncio.create_task(
                session.run(
                    f"await tools.native.wait(label={mode!r})",
                    timeout=5 if mode == "timeout" else 30,
                )
            )
            try:
                async with asyncio.timeout(20):
                    while mode not in (await session.tools.call("native.info"))["entered"]:
                        await asyncio.sleep(0.01)
                if mode == "cancel":
                    await session.cancel()
                result = await running
                assert result.status == ("timeout" if mode == "timeout" else "interrupted")
                assert not session.is_running
                with pytest.raises(SessionClosedError):
                    await session.run("42")
                assert await runtime.artifacts.load("before-stop") == b"committed"
            finally:
                running.cancel()
                await asyncio.gather(running, return_exceptions=True)


@pytest.mark.asyncio
async def test_tool_and_setup_failures_never_fall_back_to_caller_tools(
    client: SpritesClient, tmp_path: Path
) -> None:
    invoked = []

    def caller() -> str:
        invoked.append("called")
        return "caller"

    async with Runtime(
        tools=ToolConfig.local(
            [PythonToolProvider(namespace="caller", functions={"local": caller})]
        )
    ) as runtime:
        with pytest.raises(ValueError):
            runtime.session(executor=SpritePython(client=client))
    assert invoked == []

    definitions = tmp_path / "broken-tools"
    definitions.mkdir()
    (definitions / "broken.yaml").write_text("name: broken\ntype: unknown-provider\n")
    for tools, options in (
        (ToolConfig.directory(definitions), {}),
        (ToolConfig.factory("missing_module:create_tools"), {}),
        (None, {"setup_commands": (("python", "-c", "raise RuntimeError('setup rejected')"),)}),
    ):
        async with Runtime(tools=tools) as runtime:
            with pytest.raises((EOFError, RuntimeError)):
                async with runtime.session(executor=SpritePython(client=client, **options)):
                    pytest.fail("Invalid backend configuration was accepted")


@pytest.mark.asyncio
async def test_sprite_session_pool_context_binding_scoped_sandbox_workflow_and_approval(
    client: SpritesClient, tmp_path: Path
) -> None:
    from marionette import LayeredWorkflowStore
    from marionette.workflows import FileWorkflowStore, Workflow, WorkflowLibrary

    workspace = tmp_path / "workspace"
    (workspace / "ro").mkdir(parents=True)
    (workspace / "rw").mkdir(parents=True)
    (workspace / "ro" / "fixture.txt").write_text("hello-from-sprite-ro", encoding="utf-8")
    (workspace / "sprite_gov_tools.py").write_text(
        """
from marionette import PolicyDecision, policy_middleware
from marionette.approvals import MemoryApprovalStore
from marionette.tools import ToolContext, ToolRegistry, ToolRequest, ToolResult, ToolSpec


class ContextAwareProvider:
    namespace = "backend"

    async def specs(self):
        return [
            ToolSpec(
                name="backend.whoami",
                parameters=(),
                required=(),
                description="Return session context seen by backend tool_host",
            ),
            ToolSpec(
                name="backend.dangerous",
                parameters=("target",),
                required=("target",),
                description="Action requiring durable approval inside backend tool_host",
            ),
        ]

    async def call(self, request: ToolRequest, context: ToolContext):
        if request.name == "backend.whoami":
            return ToolResult(
                value={
                    "caller": context.caller,
                    "execution_id": context.execution_id,
                    "metadata": dict(context.metadata),
                }
            )
        return ToolResult(value={"acted_on": request.arguments["target"]})


def make_tools() -> ToolRegistry:
    store = MemoryApprovalStore()

    def policy(request: ToolRequest, context: ToolContext) -> PolicyDecision:
        del context
        if request.name == "backend.dangerous":
            return PolicyDecision.require_approval(
                rule_id="sprite-approval",
                reason="Sprite backend tool requires approval",
            )
        return PolicyDecision.allow(rule_id="ok", reason="allowed")

    return ToolRegistry(
        [ContextAwareProvider()],
        [policy_middleware(policy, approval_store=store)],
    )
""".lstrip(),
        encoding="utf-8",
    )

    approved = FileWorkflowStore(tmp_path / "approved")
    drafts = FileWorkflowStore(tmp_path / "drafts")
    approved.save(
        Workflow.from_source(
            name="sprite_report",
            source='''"""Report running on Sprite."""

async def run(label: str) -> dict:
    who = await tools.backend.whoami()
    return {"label": label, "user": who["metadata"].get("user_id")}
''',
        )
    )
    library = WorkflowLibrary(store=LayeredWorkflowStore(base=approved, overlay=drafts))
    sandbox = Sandbox(
        fs="vfs",
        network="deps-only",
        commands="deny",
        read_paths=("/opt/marionette/workspace/ro",),
        write_paths=("/opt/marionette/workspace/rw",),
    )

    async with Runtime(
        tools=ToolConfig.factory("sprite_gov_tools:make_tools"),
        workflows=library,
        deps=["packaging"],
    ) as runtime:
        async with runtime.session_pool(
            executor_factory=lambda: SpritePython(
                client=client,
                workspace=workspace,
                sandbox=sandbox,
                startup_timeout=300.0,
            ),
            min_warm=1,
            max_warm=2,
            sync_deps=True,
        ) as pool:
            async with pool.acquire(context={"user_id": "alice", "tenant_id": "acme"}) as alice:
                who = (
                    (await alice.run("import packaging\nawait tools.backend.whoami()", timeout=30))
                    .raise_for_status()
                    .value
                )
                assert who["metadata"] == {"user_id": "alice", "tenant_id": "acme"}
                assert who["execution_id"] is not None

                fs_res = (
                    (
                        await alice.run(
                            """
from pathlib import Path
ro = Path("/opt/marionette/workspace/ro/fixture.txt").read_text()
ro_blocked = False
try:
    Path("/opt/marionette/workspace/ro/hack.txt").write_text("no")
except PermissionError:
    ro_blocked = True
Path("/opt/marionette/workspace/rw/sprite_ok.txt").write_text("wrote-ok")
{
    "ro": ro,
    "ro_blocked": ro_blocked,
    "rw": Path("/opt/marionette/workspace/rw/sprite_ok.txt").read_text(),
}
""",
                            timeout=30,
                        )
                    )
                    .raise_for_status()
                    .value
                )
                assert fs_res == {
                    "ro": "hello-from-sprite-ro",
                    "ro_blocked": True,
                    "rw": "wrote-ok",
                }

                wf = (
                    (await alice.invoke_workflow("sprite_report", label="v1", timeout=30))
                    .raise_for_status()
                    .value
                )
                assert wf == {"label": "v1", "user": "alice"}

                gated = await alice.run(
                    'await tools.backend.dangerous(target="prod-db")', timeout=30
                )
                assert gated.status == "approval_required"
                assert gated.pending_approval is not None
                assert gated.pending_approval["action"] == "backend.dangerous"
                assert gated.pending_approval["arguments"] == {"target": "prod-db"}

        assert pool.warm_count == 0
