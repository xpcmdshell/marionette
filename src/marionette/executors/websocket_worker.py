"""Expose the native tool host byte stream over one WebSocket connection."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import os
import socket
import sys
from http import HTTPStatus
from pathlib import Path

from websockets.asyncio.server import Server, ServerConnection, serve
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request, Response

from marionette.executors._process import _finish_cleanup, _terminate_process

_CHUNK_BYTES = 64 * 1024
_DIAGNOSTIC_BYTES = 64 * 1024


class WorkerRelay:
    """Relay one WebSocket session to an owned native tool host process."""

    def __init__(
        self,
        stdin: asyncio.StreamWriter,
        stdout: asyncio.StreamReader,
        stderr: asyncio.StreamReader,
    ) -> None:
        self.stdin = stdin
        self.stdout = stdout
        self.stderr = stderr
        self.session_done = asyncio.Event()
        self.diagnostics = bytearray()
        self._claimed = False
        self.worker_stopped = False

    async def drain_stderr(self) -> None:
        """Drain diagnostics independently so worker protocol output cannot block."""

        try:
            while True:
                chunk = await self.stderr.read(_CHUNK_BYTES)
                if not chunk:
                    return
                self.diagnostics.extend(chunk)
                if len(self.diagnostics) > _DIAGNOSTIC_BYTES:
                    del self.diagnostics[: len(self.diagnostics) - _DIAGNOSTIC_BYTES]
        except asyncio.CancelledError:
            raise
        except Exception:
            return

    async def handle(self, websocket: ServerConnection) -> None:
        if websocket.request is None or websocket.request.path != "/":
            await websocket.close(1008, "unsupported relay path")
            return
        if self._claimed:
            await websocket.close(1013, "relay already claimed")
            return

        # The claim is lifetime ownership, not a lock. Setting it before the
        # first await prevents concurrent handshakes from sharing one worker.
        self._claimed = True
        try:
            await self._bridge(websocket)
        finally:
            self.session_done.set()

    async def _bridge(self, websocket: ServerConnection) -> None:
        from_client = asyncio.create_task(self._client_to_worker(websocket))
        from_worker = asyncio.create_task(self._worker_to_client(websocket))
        tasks = (from_client, from_worker)
        close_code = 1000
        close_reason = ""
        try:
            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            results = await asyncio.gather(*tasks, return_exceptions=True)

            worker_stopped = from_worker in done and results[1] is None
            pump_failed = any(
                isinstance(result, BaseException)
                and not isinstance(result, (asyncio.CancelledError, ConnectionClosed))
                for result in results
            )
            if worker_stopped:
                self.worker_stopped = True
                close_code = 1011
                close_reason = "worker exited"
            elif pump_failed:
                close_code = 1011
                close_reason = "relay failure"
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            with contextlib.suppress(ConnectionClosed):
                await websocket.close(close_code, close_reason)

    async def _client_to_worker(self, websocket: ServerConnection) -> None:
        async for chunk in websocket:
            if isinstance(chunk, str):
                await websocket.close(1003, "binary messages required")
                return
            self.stdin.write(chunk)
            await self.stdin.drain()

    async def _worker_to_client(self, websocket: ServerConnection) -> None:
        while True:
            chunk = await self.stdout.read(_CHUNK_BYTES)
            if not chunk:
                return
            await websocket.send(chunk)


def _process_request(connection: ServerConnection, request: Request) -> Response | None:
    if request.path == "/health":
        return connection.respond(HTTPStatus.OK, "OK\n")
    return None


async def _close_stream(writer: asyncio.StreamWriter) -> None:
    # Discard pending input during shutdown. An escaped descendant may retain
    # the peer socket without reading, so flushing could prevent teardown.
    writer.transport.abort()
    with contextlib.suppress(OSError):
        await writer.wait_closed()


async def _open_stream(sock: socket.socket) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    try:
        return await asyncio.open_connection(sock=sock)
    except BaseException:
        sock.close()
        raise


async def _spawn_worker(
    config_path: Path, control: socket.socket, stderr: socket.socket
) -> asyncio.subprocess.Process:
    creation = asyncio.create_task(
        asyncio.create_subprocess_exec(
            sys.executable,
            "-u",
            "-m",
            "marionette.executors.tool_host",
            str(config_path),
            stdin=control.fileno(),
            stdout=control.fileno(),
            stderr=stderr.fileno(),
            start_new_session=True,
        )
    )
    try:
        return await asyncio.shield(creation)
    except asyncio.CancelledError:
        # Keep the child descriptors alive until spawn settles, then reclaim any
        # accepted process before the caller releases those descriptors.
        async def reclaim() -> None:
            try:
                process = await creation
            except Exception:
                return
            await _terminate_process(process, process_group=process.pid)

        await _finish_cleanup(asyncio.create_task(reclaim()))
        raise


async def _shutdown(
    server: Server | None,
    process: asyncio.subprocess.Process,
    stderr_task: asyncio.Task[None],
    streams: contextlib.AsyncExitStack,
) -> None:
    if server is not None:
        server.close()
    try:
        await _terminate_process(process, process_group=process.pid)
        # An escaped descendant may still hold stderr. Preserve available
        # diagnostics without making cleanup depend on that descendant's EOF.
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stderr_task, timeout=1)
    finally:
        stderr_task.cancel()
        await asyncio.gather(stderr_task, return_exceptions=True)
        # Closing the streams unblocks backpressured handlers before joining them.
        await streams.aclose()
        if server is not None:
            await server.wait_closed()


async def run(port: int, config_path: Path) -> None:
    if os.name != "posix":
        raise RuntimeError("The container worker relay requires POSIX socket stdio")
    config_path = config_path.resolve(strict=True)

    with contextlib.ExitStack() as child_handles:
        async with contextlib.AsyncExitStack() as streams:
            control_parent, control_child = socket.socketpair()
            child_handles.callback(control_child.close)
            stdout, stdin = await _open_stream(control_parent)
            streams.push_async_callback(_close_stream, stdin)

            stderr_parent, stderr_child = socket.socketpair()
            child_handles.callback(stderr_child.close)
            stderr, stderr_writer = await _open_stream(stderr_parent)
            streams.push_async_callback(_close_stream, stderr_writer)

            # The relay owns byte streams independently of subprocess lifetime.
            # Explicit descriptors keep asyncio's Process.wait() tied to leader
            # exit, not EOF on output channels inherited by surviving children.
            process = await _spawn_worker(config_path, control_child, stderr_child)
            child_handles.close()
            relay = WorkerRelay(stdin, stdout, stderr)
            stderr_task = asyncio.create_task(relay.drain_stderr())
            server: Server | None = None
            session_wait: asyncio.Task[bool] | None = None
            worker_wait: asyncio.Task[int] | None = None
            unexpected_exit = False
            try:
                server = await serve(
                    relay.handle,
                    "0.0.0.0",
                    port,
                    process_request=_process_request,
                    compression=None,
                    max_queue=16,
                    max_size=None,
                    close_timeout=2.0,
                )
                session_wait = asyncio.create_task(relay.session_done.wait())
                worker_wait = asyncio.create_task(process.wait())
                await asyncio.wait(
                    {session_wait, worker_wait},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                unexpected_exit = relay.worker_stopped or worker_wait.done()
            finally:
                for task in (session_wait, worker_wait):
                    if task is not None and not task.done():
                        task.cancel()
                await asyncio.gather(
                    *(task for task in (session_wait, worker_wait) if task is not None),
                    return_exceptions=True,
                )
                await _finish_cleanup(
                    asyncio.create_task(_shutdown(server, process, stderr_task, streams))
                )
            if unexpected_exit:
                details = relay.diagnostics.decode(errors="replace").strip()
                raise RuntimeError(
                    f"Native worker exited with status {process.returncode}: {details}"
                )


def _port(value: str) -> int:
    port = int(value)
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be between 1 and 65535")
    return port


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", required=True, type=_port)
    parser.add_argument("config", type=Path)
    args = parser.parse_args()
    asyncio.run(run(args.port, args.config))


if __name__ == "__main__":
    main()
