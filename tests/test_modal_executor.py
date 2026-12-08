from __future__ import annotations

import asyncio
import json
import os
import shutil
from pathlib import Path
from typing import Any

import pytest

if os.environ.get("MARIONETTE_RUN_MODAL_E2E") != "1":
    pytest.skip(
        "set MARIONETTE_RUN_MODAL_E2E=1 for billable Modal CPU tests", allow_module_level=True
    )

import modal

from marionette import ModalPython, Runtime, Sandbox, ToolConfig

pytestmark = [pytest.mark.e2e, pytest.mark.network]
_TOOL_WORKSPACE = Path(__file__).parent / "fixtures" / "execution_host"


@pytest.fixture
async def modal_app():
    app = await modal.App.lookup.aio("marionette-tests", create_if_missing=True)
    existing = {sb.object_id async for sb in modal.Sandbox.list.aio(app_id=app.app_id)}
    yield app
    async for sandbox in modal.Sandbox.list.aio(app_id=app.app_id):
        if sandbox.object_id not in existing:
            try:
                await sandbox.terminate.aio(wait=True)
            finally:
                await sandbox.detach.aio()


def _executor(app: Any, **options: Any) -> ModalPython:
    options.setdefault("workspace", _TOOL_WORKSPACE)
    return ModalPython(app_name=app.name, sandbox_timeout=180, **options)


async def _wait_for_calls(session: Any, labels: set[str]) -> None:
    async with asyncio.timeout(20):
        while not labels <= set((await session.tools.call("native.info"))["entered"]):
            await asyncio.sleep(0.02)


@pytest.mark.asyncio
async def test_modal_session_preserves_state_and_terminates_remote_compute(modal_app):
    existing = {sb.object_id async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)}
    executor = _executor(modal_app)
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=executor) as session:
            first = await session.run(
                "counter = 40\n"
                "await tools.native.write(path='/tmp/session-marker', content='first')\n"
                "await tools.native.info()",
                timeout=30,
            )
            second = await session.run("counter += 2\ncounter", timeout=30)
            first.raise_for_status()
            second.raise_for_status()
            assert second.value == 42
            async with runtime.session(executor=executor) as isolated:
                independent = await isolated.run(
                    "counter = 7\n"
                    "seen = await tools.native.exists(path='/tmp/session-marker')\n"
                    "await tools.native.write(path='/tmp/session-marker', content='second')\n"
                    "{'counter': counter, 'seen': seen, 'native': await tools.native.info()}",
                    timeout=30,
                )
                independent.raise_for_status()
                assert independent.value["counter"] == 7
                assert independent.value["seen"] is False
                assert independent.value["native"]["identity"] != first.value["identity"]
            retained = await session.run(
                "{'counter': counter, 'native': await tools.native.read(path='/tmp/session-marker')}"
            )
            retained.raise_for_status()
            assert retained.value == {"counter": 42, "native": "first"}
            sandboxes = [
                sb
                async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)
                if sb.object_id not in existing
            ]
            assert len(sandboxes) == 1
            sandbox = sandboxes[0]
            assert await sandbox.poll.aio() is None
        try:
            assert await sandbox.poll.aio() is not None
        finally:
            await sandbox.detach.aio()


@pytest.mark.asyncio
async def test_modal_restricts_scripts_without_restricting_explicit_native_tools(
    modal_app, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    caller_file = tmp_path / "caller-only.txt"
    caller_file.write_text("caller authority")
    monkeypatch.setenv("MARIONETTE_TEST_CALLER_SECRET", "not-forwarded")
    executor = _executor(modal_app, env={"MARIONETTE_TEST_GUEST_VALUE": "explicit"})
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=executor, timeout=30) as session:
            groups = await session.tools.list()
            assert {group["name"] for group in groups} == {"native", "cli", "http", "mcp"}
            result = await session.run(
                "import sys\n"
                "{'engine': sys.platform, 'native': await tools.native.info(), "
                "'cli': await tools.cli.identity(), 'http': await tools.http.identity(), "
                "'mcp': await tools.mcp.identity(), 'groups': await tools.list()}"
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
            assert await session.tools.call("native.exists", {"path": str(caller_file)}) is False
            assert await session.tools.call("native.network") is True

            for code in (
                "from js import Deno\nawait Deno.readTextFile('/etc/hostname')",
                f"from js import fetch\nawait fetch({value['native']['http_url']!r})",
                "from js import Deno\nawait Deno.Command.new('pwd').output()",
            ):
                denied = await session.run(code)
                assert denied.status == "error", denied

            private = await session.run(
                "from pathlib import Path\n"
                "Path('/tmp/private.txt').write_text('private')\n"
                "await tools.native.write(path='/tmp/native.txt', content='native')\n"
                "{'native_sees_private': await tools.native.exists(path='/tmp/private.txt'), "
                "'script_sees_native': Path('/tmp/native.txt').exists(), "
                "'native': await tools.native.read(path='/tmp/native.txt')}"
            )
            private.raise_for_status()
            assert private.value == {
                "native_sees_private": False,
                "script_sees_native": False,
                "native": "native",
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
            failed = await session.run("await tools.native.fail()")
            assert failed.status == "error"
            assert failed.error.kind == "ValueError"
            recovered = await session.run("await tools.native.reverse(text='recovered')")
            recovered.raise_for_status()
            assert recovered.value == "derevocer"
    assert caller_file.read_text() == "caller authority"


@pytest.mark.asyncio
async def test_modal_streams_before_completion_and_correlates_concurrent_tools(modal_app):
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        async with runtime.session(executor=_executor(modal_app)) as session:
            async with session.stream(
                """
import asyncio
tasks = [asyncio.create_task(tools.native.wait(label=name)) for name in ("first", "second")]
print("ready")
await asyncio.gather(*tasks)
""",
                timeout=30,
            ) as stream:
                events = []
                async for event in stream:
                    events.append(event)
                    if event.kind == "stdout" and "ready" in event.data["text"]:
                        await _wait_for_calls(session, {"first", "second"})
                        await session.tools.call("native.release")
            assert events[-1].data["status"] == "ok", events[-1]
            assert events[-1].data["value"] == ["first", "second"]


@pytest.mark.asyncio
async def test_modal_workflow_and_binary_artifact_survive_replacing_sandbox(modal_app):
    async with Runtime(tools=ToolConfig.factory("host_tools:create_tools")) as runtime:
        executor = _executor(modal_app)
        async with runtime.session(executor=executor) as writer:
            written = await writer.run(
                '''
private = 42
await tools.native.write(path="/tmp/session-marker", content="private")
await workflows.create(
    name="read_packet",
    description="Load a saved binary packet",
    source="""async def run():
    data = await artifacts.load("packet.bin")
    return {"size": len(data), "prefix": list(data[:4])}
""",
)
await artifacts.save("packet.bin", bytes(range(256)) * 256)
"saved"
''',
                timeout=30,
            )
            written.raise_for_status()
        assert await runtime.artifacts.load("packet.bin") == bytes(range(256)) * 256
        async with runtime.session(executor=executor) as reader:
            restored = await reader.run(
                """
matches = await workflows.search("saved binary packet", limit=1)
{
    "workflow": await workflows.invoke(matches[0]["name"]),
    "fresh": "private" not in globals(),
    "native_marker": await tools.native.exists(path="/tmp/session-marker"),
}
""",
                timeout=30,
            )
            restored.raise_for_status()
            assert restored.value == {
                "workflow": {"size": 65536, "prefix": [0, 1, 2, 3]},
                "fresh": True,
                "native_marker": False,
            }


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["cancel", "timeout", "worker-exit"])
async def test_modal_failed_execution_retires_session_and_terminates_sandbox(
    modal_app, tmp_path: Path, mode: str
):
    from marionette import SessionClosedError

    workspace = tmp_path / "workspace"
    shutil.copytree(_TOOL_WORKSPACE, workspace)
    (workspace / "crash_tools.py").write_text(
        """
import os

from host_tools import create_tools as base_tools
from marionette import PythonToolProvider
from marionette.tools import ToolRegistry


def crash():
    os.write(2, b"modal-crash-marker\\n")
    os._exit(7)


def create_tools():
    base = base_tools()
    crash_provider = PythonToolProvider(namespace="processes", functions={"crash": crash})
    return ToolRegistry((*base.providers, crash_provider), base.middleware)
"""
    )
    executor = _executor(modal_app, workspace=workspace)
    existing = {sb.object_id async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)}
    async with Runtime(tools=ToolConfig.factory("crash_tools:create_tools")) as runtime:
        async with runtime.session(executor=executor) as session:
            sandbox = await anext(
                sb
                async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)
                if sb.object_id not in existing
            )
            try:
                if mode == "worker-exit":
                    result = await session.run("await tools.processes.crash()", timeout=20)
                    assert result.status == "error"
                    assert result.error is not None
                    assert "modal-crash-marker" in result.error.message
                    assert sandbox.object_id in result.error.message
                else:
                    running = asyncio.create_task(
                        session.run(
                            "await tools.native.wait(label='pending')",
                            timeout=5 if mode == "timeout" else 30,
                        )
                    )
                    try:
                        await _wait_for_calls(session, {"pending"})
                        if mode == "cancel":
                            await session.cancel()
                        result = await running
                    finally:
                        running.cancel()
                        await asyncio.gather(running, return_exceptions=True)
                    assert result.status == ("interrupted" if mode == "cancel" else "timeout")
                with pytest.raises(SessionClosedError):
                    await session.run("42")
                assert await sandbox.poll.aio() is not None
            finally:
                await sandbox.detach.aio()


@pytest.mark.asyncio
async def test_modal_custom_image_native_packages_are_available_to_explicit_tools(
    modal_app, tmp_path: Path
):
    client = await modal.Client.from_env.aio()
    image = modal.Image.debian_slim(python_version="3.13").pip_install("humanize==4.11.0")
    definitions = tmp_path / "tools"
    definitions.mkdir()
    (definitions / "image.json").write_text(
        json.dumps(
            {
                "name": "image",
                "type": "cli",
                "command": "python",
                "args": [
                    "-c",
                    "import json, sys, urllib.request, humanize\n"
                    "with urllib.request.urlopen('https://pypi.org/simple/humanize/', timeout=10) as response:\n"
                    "    status = response.status\n"
                    "print(json.dumps({'network_status': status, 'value': humanize.intcomma(1234567), "
                    "'python_version': list(sys.version_info[:2])}))",
                ],
                "recipes": {"inspect": {}},
            }
        )
    )
    executor = ModalPython(
        app_name=modal_app.name,
        image=image,
        client=client,
        sandbox_timeout=180,
    )
    async with Runtime(tools=ToolConfig.directory(definitions)) as runtime:
        async with runtime.session(executor=executor) as session:
            result = await session.run("await tools.image.inspect()", timeout=30)
            result.raise_for_status()
            assert result.value["network_status"] == 200
            assert result.value["value"] == "1,234,567"
            assert tuple(result.value["python_version"]) >= (3, 13)
            unavailable = await session.run(
                "import importlib.util\nimportlib.util.find_spec('humanize') is None"
            )
            unavailable.raise_for_status()
            assert unavailable.value is True
    await client.hello.aio()


@pytest.mark.asyncio
async def test_modal_provisions_pyodide_dependencies_before_session_starts(modal_app):
    executor = ModalPython(
        app_name=modal_app.name,
        sandbox_timeout=180,
        sandbox=Sandbox(network="deps-only"),
    )
    async with Runtime(deps=["packaging==25.0"]) as runtime:
        async with runtime.session(executor=executor) as session:
            used = await session.run(
                'from packaging.version import Version\n[str(v) for v in sorted(map(Version, ["10.0", "2.0", "1.9"]))]',
                timeout=15,
            )
            used.raise_for_status()
            assert used.value == ["1.9", "2.0", "10.0"]


@pytest.mark.asyncio
async def test_modal_incompatible_native_python_fails_before_allocating_sandbox(modal_app):
    image = modal.Image.debian_slim(python_version="3.12")
    existing = {sb.object_id async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)}
    async with Runtime() as runtime:
        executor = ModalPython(app_name=modal_app.name, image=image, sandbox_timeout=180)
        with pytest.raises(modal.exception.ImageBuildError):
            async with runtime.session(executor=executor):
                pytest.fail("incompatible native Python created a session")
    running = {sb.object_id async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)}
    assert running == existing


@pytest.mark.asyncio
async def test_modal_session_pool_context_binding_scoped_sandbox_workflow_and_approval(
    modal_app, tmp_path: Path
):
    from marionette import LayeredWorkflowStore
    from marionette.workflows import FileWorkflowStore, Workflow, WorkflowLibrary

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "ro_fixture.txt").write_text("hello-from-modal-ro", encoding="utf-8")
    (workspace / "modal_gov_tools.py").write_text(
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
                rule_id="backend-approval",
                reason="Backend tool requires approval",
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
            name="modal_report",
            source='''"""Report running on Modal."""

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
        read_paths=("/opt/marionette/workspace",),
        write_paths=("/var/tmp",),
    )

    existing = {sb.object_id async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)}
    async with Runtime(
        tools=ToolConfig.factory("modal_gov_tools:make_tools"),
        workflows=library,
        deps=["packaging"],
    ) as runtime:
        async with runtime.session_pool(
            executor_factory=lambda: ModalPython(
                app_name=modal_app.name,
                workspace=workspace,
                sandbox=sandbox,
                sandbox_timeout=300,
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
ro = Path("/opt/marionette/workspace/ro_fixture.txt").read_text()
ro_blocked = False
try:
    Path("/opt/marionette/workspace/hack.txt").write_text("no")
except PermissionError:
    ro_blocked = True
Path("/var/tmp/modal_ok.txt").write_text("wrote-ok")
{"ro": ro, "ro_blocked": ro_blocked, "rw": Path("/var/tmp/modal_ok.txt").read_text()}
""",
                            timeout=30,
                        )
                    )
                    .raise_for_status()
                    .value
                )
                assert fs_res == {"ro": "hello-from-modal-ro", "ro_blocked": True, "rw": "wrote-ok"}

                wf = (
                    (await alice.invoke_workflow("modal_report", label="v1", timeout=30))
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
    running = {sb.object_id async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)}
    assert running == existing
