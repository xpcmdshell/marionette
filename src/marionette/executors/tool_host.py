"""Host explicit tools beside a Deno worker, preserving its packet protocol."""

from __future__ import annotations

import asyncio
import io
import json
import os
import signal
import sys
from pathlib import Path
from typing import Any

from marionette import wire
from marionette.approvals import ApprovalRequiredError
from marionette.boundary import validate_session_context
from marionette.executors import native_stdio
from marionette.executors._process import _finish_cleanup
from marionette.executors.base import WorkerConnection
from marionette.executors.deno import Pyodide
from marionette.guest import search_tools, tool_groups
from marionette.sandbox import Sandbox
from marionette.tool_config import ToolConfig
from marionette.tools import ToolContext, ToolRegistry, ToolRequest


class _Control:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer
        self.decoder = wire.FrameDecoder()
        self.lock = asyncio.Lock()

    async def receive(self) -> bytes:
        while True:
            packet = self.decoder.pop()
            if packet is not None:
                return packet
            chunk = await self.reader.read(wire.CHUNK_BYTES)
            if not chunk:
                self.decoder.eof()
            self.decoder.feed(chunk)

    async def send(self, packet: bytes) -> None:
        async with self.lock:
            try:
                self.writer.write(wire.frame_header(len(packet)))
                for offset in range(0, len(packet), wire.CHUNK_BYTES):
                    self.writer.write(memoryview(packet)[offset : offset + wire.CHUNK_BYTES])
                    await self.writer.drain()
            except BaseException:
                self.writer.close()
                raise

    async def message(self, message: dict[str, Any]) -> None:
        await self.send(wire.encode_message(message))


async def _registry(config: dict[str, Any]) -> ToolRegistry:
    factory_name = config.get("tool_factory")
    if factory_name is not None:
        # Workspace modules are available only on this native tool host. The
        # application never imports user code while staging a portable config.
        sys.path.insert(0, str(Path.cwd()))
        tools = ToolConfig.factory(factory_name)
    elif directories := config.get("tools"):
        tools = ToolConfig.directory(directories[0], *directories[1:])
    else:
        tools = ToolConfig.local()
    return await tools._create_registry()


class _ToolHost:
    def __init__(self, control: _Control, config: dict[str, Any]) -> None:
        self.control = control
        self.config = config
        self.registry: ToolRegistry | None = None
        self.worker: WorkerConnection | None = None
        self.manifest: list[dict[str, Any]] = []
        self.session_id = ""
        self.session_context = validate_session_context(None)
        self._context_bound = False
        self._has_executed = False
        self.execution_id: str | None = None
        self.calls: set[asyncio.Task[None]] = set()
        self.guest_calls: set[asyncio.Task[None]] = set()
        self.sending: set[asyncio.Task[None]] = set()
        self.failure: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    async def initialize(self) -> None:
        message = wire.decode_message(await self.control.receive())
        if message.get("type") != "init":
            raise ValueError("Tool host requires initialization before execution")
        if (message.get("manifest") or {}).get("tools"):
            raise ValueError(
                "Backend-hosted sessions cannot use application-local Runtime tools. "
                "Configure Runtime with ToolConfig.directory() or ToolConfig.factory() instead."
            )
        self.session_id = str(message.get("session_id") or message["id"])
        self.session_context = validate_session_context(message.get("context"))
        self._context_bound = bool(self.session_context)
        self.registry = await _registry(self.config)
        self.manifest = list((await self.registry.manifest())["tools"])
        executor = Pyodide(
            deno_executable=str(self.config["deno_executable"]),
            deno_dir=Path(self.config["deno_dir"]),
            sandbox=Sandbox(**self.config["sandbox"]),
            startup_timeout=float(self.config["startup_timeout"]),
        )
        self.worker = await executor.open()
        message["manifest"] = {
            **dict(message.get("manifest") or {}),
            "tools": self.manifest,
        }
        await self.worker.send(wire.encode_message(message))
        ready = wire.decode_message(await self.worker.receive())
        if ready.get("type") != "ready" or ready.get("id") != message["id"]:
            raise RuntimeError(f"Deno worker initialization failed: {ready!r}")
        ready["tool_host"] = "executor"
        await self.control.message(ready)

    def _start_call(self, message: dict[str, Any], *, guest: bool) -> None:
        task = asyncio.create_task(self._call(message, guest=guest))
        self.calls.add(task)
        if guest:
            self.guest_calls.add(task)

        def finished(completed: asyncio.Task[None]) -> None:
            self.calls.discard(completed)
            self.guest_calls.discard(completed)
            if not completed.cancelled():
                error = completed.exception()
                if error is not None and not self.failure.done():
                    self.failure.set_exception(error)

        task.add_done_callback(finished)

    async def _dispatch(
        self, method: str, arguments: dict[str, Any], *, guest: bool, request_id: str
    ) -> Any:
        if method == "list":
            return tool_groups(self.manifest)
        if method == "search":
            return search_tools(
                self.manifest, str(arguments["query"]), int(arguments.get("limit", 10))
            )
        if method != "call":
            raise ValueError(f"Unsupported tool operation: {method}")
        assert self.registry is not None
        return await self.registry.call(
            ToolRequest(
                str(arguments["name"]),
                dict(arguments.get("arguments") or {}),
                request_id=request_id,
            ),
            ToolContext(
                caller="interpreter" if guest else "sdk",
                session_id=self.session_id,
                execution_id=self.execution_id if guest else None,
                metadata=self.session_context,
            ),
        )

    async def _call(self, message: dict[str, Any], *, guest: bool) -> None:
        method = str(message["method"])
        arguments = dict(message.get("kwargs" if guest else "arguments") or {})
        execution_id = self.execution_id if guest else None
        event_data = {
            "target": "tools",
            "method": method,
            "arguments": arguments,
            "request_id": message["id"],
        }
        if method == "call":
            event_data["name"] = arguments.get("name")

        async def emit(suffix: str, **extra: Any) -> None:
            if execution_id is not None:
                await self.control.message(
                    {
                        "type": "event",
                        "id": execution_id,
                        "kind": f"tools.{method}.{suffix}",
                        "data": {**event_data, **extra},
                    }
                )

        response: dict[str, Any] = {
            "type": "host.result" if guest else "tools.result",
            "id": message["id"],
        }
        await emit("started")
        try:
            value = await self._dispatch(
                method, arguments, guest=guest, request_id=str(message["id"])
            )
            packet = wire.encode_message({**response, "ok": True, "value": value})
        except ApprovalRequiredError as exc:
            error = {
                "kind": "approval_required",
                "message": str(exc),
                "traceback": None,
            }
            packet = wire.encode_message({**response, "ok": False, "error": error})
            await emit("approval_required", approval=exc.approval.to_dict(), error=error)
        except Exception as exc:
            error = {
                "kind": str(getattr(exc, "kind", type(exc).__name__)),
                "message": str(exc),
                "traceback": None,
            }
            packet = wire.encode_message({**response, "ok": False, "error": error})
            await emit("failed", error=error)
        else:
            await emit("completed")
        task = asyncio.current_task()
        assert task is not None
        self.sending.add(task)
        try:
            if guest:
                assert self.worker is not None
                await self.worker.send(packet)
            else:
                await self.control.send(packet)
        finally:
            self.sending.discard(task)

    async def _from_application(self) -> None:
        assert self.worker is not None
        while True:
            packet = await self.control.receive()
            message = wire.decode_message(packet)
            kind = message.get("type")
            if kind == "tools.request":
                self._start_call(message, guest=False)
                continue
            if kind == "session.bind":
                if self._context_bound or self._has_executed or self.execution_id is not None:
                    raise RuntimeError(
                        "Cannot bind context on a session that is already bound or has executed"
                    )
                self.session_context = validate_session_context(message.get("context"))
                self._context_bound = True
                await self.control.message({"type": "session.bound", "id": message["id"]})
                continue
            if kind == "exec":
                if self.execution_id is not None:
                    raise RuntimeError("Tool host already has an active execution")
                if not message.get("startup_sync"):
                    self._has_executed = True
                self.execution_id = str(message["id"])
            elif kind != "host.result":
                raise ValueError(f"Unexpected application message: {kind}")
            await self.worker.send(packet)

    async def _from_worker(self) -> None:
        assert self.worker is not None
        while True:
            packet = await self.worker.receive()
            message = wire.decode_message(packet)
            kind = message.get("type")
            if kind == "host.call":
                if self.execution_id is None:
                    raise RuntimeError("Worker attempted a host operation outside execution")
                if message.get("target") == "tools":
                    self._start_call(message, guest=True)
                    continue
                if message.get("target") not in {"artifacts", "workflows", "deps"}:
                    raise ValueError("Worker requested an unsupported application capability")
            elif kind == "exec.result":
                # Drain started replies before the interpreter may be reused.
                # Unfinished tool work belongs to this run, not the next one.
                tasks = tuple(self.guest_calls)
                for task in tasks:
                    if task not in self.sending:
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                self.execution_id = None
            elif kind != "event":
                raise ValueError(f"Unexpected Deno worker message: {kind}")
            await self.control.send(packet)

    async def run(self) -> None:
        pumps: list[asyncio.Task[None]] = []
        try:
            async with asyncio.timeout(float(self.config["startup_timeout"])):
                await self.initialize()
            pumps = [
                asyncio.create_task(self._from_application()),
                asyncio.create_task(self._from_worker()),
            ]
            done, _ = await asyncio.wait(
                (*pumps, self.failure), return_when=asyncio.FIRST_COMPLETED
            )
            for finished in done:
                await finished
        finally:
            for task in (*pumps, *tuple(self.calls)):
                task.cancel()
            await _finish_cleanup(asyncio.create_task(self._close(pumps)))

    async def _close(self, pumps: list[asyncio.Task[None]]) -> None:
        try:
            if self.worker is not None:
                await self.worker.close()
        finally:
            await asyncio.gather(*pumps, *tuple(self.calls), return_exceptions=True)
            if self.failure.done() and not self.failure.cancelled():
                self.failure.exception()
            else:
                self.failure.cancel()
            if self.registry is not None:
                await self.registry.close()


async def _run_guest(port: int, token: str, config_path: Path) -> None:
    try:
        config = json.loads(config_path.read_text(encoding="utf-8"))
    finally:
        # Remove file-backed config before starting Deno so explicit env secrets
        # are not readable from disk when Sandbox(fs="real") mounts /opt.
        config_path.unlink(missing_ok=True)
    # Explicit variables belong to native tools. Deno still denies script env
    # access. File-backed configuration keeps credentials out of exec URLs.
    os.environ.update(config.get("env", {}))
    os.environ["PATH"] = os.pathsep.join(
        (
            str(Path(sys.executable).parent),
            str(Path(config["deno_executable"]).parent),
            os.environ.get("PATH", ""),
        )
    )
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    owner = asyncio.current_task()
    assert owner is not None
    loop = asyncio.get_running_loop()
    if os.name != "nt":
        # The nested Deno worker owns a process group. Let normal termination
        # reach its close path instead of orphaning that group.
        loop.add_signal_handler(signal.SIGTERM, owner.cancel)
    try:
        writer.write((token + "\n").encode("ascii"))
        await writer.drain()
        await _ToolHost(_Control(reader, writer), config).run()
    finally:
        if os.name != "nt":
            loop.remove_signal_handler(signal.SIGTERM)
        writer.close()
        await writer.wait_closed()


def main() -> None:
    if len(sys.argv) == 5 and sys.argv[1] == "--guest":
        if isinstance(sys.stdout, io.TextIOWrapper):
            sys.stdout.reconfigure(encoding="utf-8", errors="surrogatepass")
        if isinstance(sys.stderr, io.TextIOWrapper):
            sys.stderr.reconfigure(encoding="utf-8", errors="surrogatepass")
        asyncio.run(_run_guest(int(sys.argv[2]), sys.argv[3], Path(sys.argv[4])))
    elif len(sys.argv) == 2:
        # Native tool output must never share the framed control stream. Reuse
        # the same output-isolating supervisor as the native Python worker.
        raise SystemExit(native_stdio.run(Path(__file__).resolve(), wire, args=(sys.argv[1],)))
    else:
        raise SystemExit("usage: python -m marionette.executors.tool_host CONFIG_PATH")


if __name__ == "__main__":
    main()
