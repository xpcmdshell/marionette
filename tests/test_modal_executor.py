from __future__ import annotations

import asyncio
import os

import pytest

if os.environ.get("MARIONETTE_RUN_MODAL_E2E") != "1":
    pytest.skip(
        "set MARIONETTE_RUN_MODAL_E2E=1 for billable Modal CPU tests", allow_module_level=True
    )

import modal

from marionette import ModalPython, PythonToolProvider, Runtime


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


@pytest.mark.asyncio
async def test_modal_session_preserves_state_and_terminates_remote_compute(modal_app):
    executor = ModalPython(app_name=modal_app.name, sandbox_timeout=180)
    async with Runtime() as runtime:
        async with runtime.session(executor=executor) as session:
            first = await session.run("counter = 40", timeout=30)
            second = await session.run("counter += 2\ncounter", timeout=30)
            assert first.status == "ok", first.error
            assert second.status == "ok", second.error
            assert second.value == 42
            sandboxes = [sb async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)]
            assert len(sandboxes) == 1
            sandbox = sandboxes[0]
            assert await sandbox.poll.aio() is None
        try:
            assert await sandbox.poll.aio() is not None
        finally:
            await sandbox.detach.aio()


@pytest.mark.asyncio
async def test_modal_streams_before_completion_and_correlates_concurrent_tools(modal_app):
    arrived = set()
    all_arrived = asyncio.Event()
    second_done = asyncio.Event()
    release = {name: asyncio.Event() for name in ("first", "second")}

    async def lookup(name: str) -> str:
        arrived.add(name)
        if len(arrived) == 2:
            all_arrived.set()
        await release[name].wait()
        if name == "second":
            second_done.set()
        return f"reply:{name}"

    provider = PythonToolProvider(namespace="data", functions={"lookup": lookup})
    async with Runtime(tools=[provider]) as runtime:
        async with runtime.session(
            executor=ModalPython(app_name=modal_app.name, sandbox_timeout=180)
        ) as session:
            async with session.stream(
                """
import asyncio
tasks = [asyncio.create_task(tools.data.lookup(name=name)) for name in ("first", "second")]
print("ready")
await asyncio.gather(*tasks)
""",
                timeout=30,
            ) as stream:
                events = []
                async for event in stream:
                    events.append(event)
                    if event.kind == "stdout" and "ready" in event.data["text"]:
                        async with asyncio.timeout(20):
                            await all_arrived.wait()
                            release["second"].set()
                            await second_done.wait()
                            release["first"].set()
            assert events[-1].data["status"] == "ok", events[-1]
            assert events[-1].data["value"] == ["reply:first", "reply:second"]


@pytest.mark.asyncio
async def test_modal_workflow_and_binary_artifact_survive_replacing_sandbox(modal_app):
    async with Runtime() as runtime:
        executor = ModalPython(app_name=modal_app.name, sandbox_timeout=180)
        async with runtime.session(executor=executor) as writer:
            written = await writer.run(
                '''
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
            assert written.status == "ok", written.error
        async with runtime.session(executor=executor) as reader:
            restored = await reader.run(
                """
matches = await workflows.search("saved binary packet", limit=1)
await workflows.invoke(matches[0]["name"])
""",
                timeout=30,
            )
            assert restored.status == "ok", restored.error
            assert restored.value == {"size": 65536, "prefix": [0, 1, 2, 3]}


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["cancel", "timeout", "worker-exit"])
async def test_modal_failed_execution_retires_session_and_terminates_sandbox(modal_app, mode):
    from marionette import SessionClosedError

    entered = asyncio.Event()

    async def ready():
        entered.set()

    provider = PythonToolProvider(namespace="control", functions={"ready": ready})
    async with Runtime(tools=[provider]) as runtime:
        async with runtime.session(
            executor=ModalPython(app_name=modal_app.name, sandbox_timeout=180)
        ) as session:
            sandbox = next(
                iter([sb async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)])
            )
            try:
                if mode == "worker-exit":
                    result = await session.run("import os; os._exit(7)", timeout=20)
                    assert result.status == "error"
                else:
                    running = asyncio.create_task(
                        session.run(
                            "await tools.control.ready()\nwhile True: pass",
                            timeout=5 if mode == "timeout" else 30,
                        )
                    )
                    await asyncio.wait_for(entered.wait(), timeout=20)
                    if mode == "cancel":
                        await session.cancel()
                    result = await running
                    assert result.status == ("interrupted" if mode == "cancel" else "timeout")
                with pytest.raises(SessionClosedError):
                    await session.run("42")
                assert await sandbox.poll.aio() is not None
            finally:
                await sandbox.detach.aio()


@pytest.mark.asyncio
async def test_modal_custom_image_and_client_work_with_guest_network_blocked(modal_app):
    client = await modal.Client.from_env.aio()
    image = modal.Image.debian_slim(python_version="3.12").pip_install("packaging==25.0")

    async def host_value() -> str:
        return "host capability"

    provider = PythonToolProvider(namespace="host", functions={"value": host_value})
    executor = ModalPython(app_name=modal_app.name, image=image, client=client, sandbox_timeout=180)
    async with Runtime(tools=[provider]) as runtime:
        async with runtime.session(executor=executor) as session:
            result = await session.run(
                """
import socket
from packaging.version import Version
with socket.socket() as connection:
    connection.settimeout(1)
    try:
        connection.connect(("1.1.1.1", 443))
        blocked = False
    except OSError:
        blocked = True
{"blocked": blocked, "version": str(Version("v2.0")), "tool": await tools.host.value()}
""",
                timeout=30,
            )
            assert result.status == "ok", result.error
            assert result.value == {"blocked": True, "version": "2.0", "tool": "host capability"}
    await client.hello.aio()


@pytest.mark.asyncio
@pytest.mark.parametrize("block_network", [True, False], ids=["blocked", "allowed"])
async def test_modal_dependency_sync_obeys_explicit_network_policy(modal_app, block_network):
    from marionette import DependencyManager, MemoryDependencyStore

    image = modal.Image.debian_slim(python_version="3.12").env(
        {"PIP_RETRIES": "0", "PIP_TIMEOUT": "2"}
    )
    executor = ModalPython(
        app_name=modal_app.name,
        image=image,
        block_network=block_network,
        sandbox_timeout=180,
    )
    dependencies = DependencyManager(store=MemoryDependencyStore(["packaging==25.0"]))
    async with Runtime(deps=dependencies) as runtime:
        async with runtime.session(executor=executor, sync_deps=False) as session:
            synced = await session.run("await deps.sync()", timeout=30)
            assert synced.status == "ok", synced.error
            if block_network:
                assert synced.value["failed"] == ["packaging==25.0"]
                assert synced.value["installed"] == []
            else:
                assert synced.value["failed"] == []
                used = await session.run(
                    'from packaging.version import Version\n[str(v) for v in sorted(map(Version, ["10.0", "2.0", "1.9"]))]',
                    timeout=15,
                )
                assert used.status == "ok", used.error
                assert used.value == ["1.9", "2.0", "10.0"]


@pytest.mark.asyncio
async def test_modal_worker_startup_failure_stops_the_sandbox(modal_app):
    image = modal.Image.debian_slim(python_version="3.12").run_commands("rm /usr/local/bin/python")
    existing = {sb.object_id async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)}
    async with Runtime() as runtime:
        executor = ModalPython(app_name=modal_app.name, image=image, sandbox_timeout=180)
        with pytest.raises((EOFError, modal.exception.ConflictError)):
            async with runtime.session(executor=executor):
                pytest.fail("worker without Python started")
    running = {sb.object_id async for sb in modal.Sandbox.list.aio(app_id=modal_app.app_id)}
    assert running == existing
