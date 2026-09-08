from __future__ import annotations

import asyncio
import json
import math
import shutil
import tarfile
import tempfile
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, TypeVar
from uuid import uuid4

import uv

from marionette.executors._process import _finish_cleanup
from marionette.executors.local import _run_checked
from marionette.executors.python_env import WORKER_PACKAGES
from marionette.executors.remote import RemoteError
from marionette.wire import CHUNK_BYTES, FrameDecoder, frame_header

if TYPE_CHECKING:
    import microsandbox

_T = TypeVar("_T")
_STDERR_BYTES = 64 * 1024
_GUEST_ROOT = "/tmp/marionette"
_GUEST_VENV = f"{_GUEST_ROOT}/venv"


def _sdk() -> Any:
    try:
        import microsandbox
    except ImportError as exc:
        raise ImportError(
            'MicrosandboxPython requires the optional SDK: pip install "marionette[microsandbox]"'
        ) from exc
    return microsandbox


def _remaining_startup_time(deadline: float) -> float:
    remaining = deadline - asyncio.get_running_loop().time()
    if remaining <= 0:
        raise TimeoutError("Microsandbox startup deadline expired")
    return remaining


async def _await_sdk(awaitable: Awaitable[_T]) -> _T:
    """Turn an SDK Future into a coroutine suitable for create_task."""
    return await awaitable


async def _settle(task: asyncio.Task[_T]) -> tuple[_T | None, BaseException | None]:
    """Wait through cancellation and report a task result without raising it."""
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            continue
        except BaseException:
            break
    if task.cancelled():
        return None, None
    error = task.exception()
    if error is not None:
        return None, error
    return task.result(), None


async def _call_before(deadline: float, start: Callable[[], Awaitable[_T]]) -> _T:
    """Start one SDK operation before the deadline and settle it before cleanup."""
    await asyncio.sleep(0)
    timeout = _remaining_startup_time(deadline)
    task = asyncio.create_task(_await_sdk(start()))
    try:
        return await asyncio.wait_for(asyncio.shield(task), timeout=timeout)
    except BaseException:
        task.cancel()
        _, operation_error = await _settle(task)
        if operation_error is not None:
            raise operation_error
        raise


async def _thread_before(deadline: float, function: Callable[..., _T], *args: Any) -> _T:
    """Run blocking host work without letting it outlive its temporary files."""
    await asyncio.sleep(0)
    timeout = _remaining_startup_time(deadline)
    task = asyncio.create_task(asyncio.to_thread(function, *args))
    try:
        return await asyncio.wait_for(asyncio.shield(task), timeout=timeout)
    except BaseException:
        _, operation_error = await _settle(task)
        if operation_error is not None:
            raise operation_error
        raise


class _MicrosandboxConnection:
    """Adapt one Microsandbox streamed execution to opaque framed packets."""

    def __init__(self, sandbox: Any, execution: Any, stdin: Any) -> None:
        self._sandbox = sandbox
        self._execution = execution
        self._stdin = stdin
        self._decoder = FrameDecoder()
        self._diagnostics = bytearray()
        self._send_lock = asyncio.Lock()
        self._close_task: asyncio.Task[None] | None = None

    async def send(self, packet: bytes) -> None:
        if self._close_task is not None:
            raise EOFError("Microsandbox worker connection is closed")
        async with self._send_lock:
            if self._close_task is not None:
                raise EOFError("Microsandbox worker connection is closed")
            try:
                await self._stdin.write(frame_header(len(packet)))
                for offset in range(0, len(packet), CHUNK_BYTES):
                    if self._close_task is not None:
                        raise EOFError("Microsandbox worker connection is closed")
                    await self._stdin.write(packet[offset : offset + CHUNK_BYTES])
            except BaseException:
                await _finish_cleanup(asyncio.create_task(self.close()))
                raise

    async def receive(self) -> bytes:
        while self._close_task is None:
            try:
                packet = self._decoder.pop()
            except ValueError as exc:
                raise RemoteError(f"Invalid Microsandbox worker frame: {exc}") from exc
            if packet is not None:
                return packet

            event = await self._execution.recv()
            if self._close_task is not None:
                raise EOFError("Microsandbox worker connection is closed")
            if event is None:
                raise self._terminal_error("Microsandbox worker event stream ended")

            kind = event.event_type
            if kind == "started":
                continue
            if kind == "stdout":
                data = event.data
                if data:
                    self._decoder.feed(data)
                continue
            if kind == "stderr":
                self._diagnostics.extend(event.data or b"")
                if len(self._diagnostics) > _STDERR_BYTES:
                    del self._diagnostics[:-_STDERR_BYTES]
                continue
            if kind == "failed":
                detail = (event.data or b"").decode(errors="replace").strip()
                message = "Microsandbox worker failed to start"
                if detail:
                    message += f": {detail}"
                raise self._terminal_error(message)
            if kind == "stdin_error":
                detail = (event.data or b"").decode(errors="replace").strip()
                message = "Microsandbox worker stdin failed"
                if detail:
                    message += f": {detail}"
                raise self._terminal_error(message)
            if kind == "exited":
                raise self._terminal_error(f"Microsandbox worker exited with code {event.code}")
            raise RemoteError(f"Unexpected Microsandbox execution event: {kind}")
        raise EOFError("Microsandbox worker connection is closed")

    def _terminal_error(self, message: str) -> EOFError:
        details: list[str] = []
        try:
            self._decoder.eof()
        except EOFError as exc:
            details.append(str(exc))
        stderr = self._diagnostics.decode(errors="replace").strip()
        if stderr:
            details.append(stderr[-4000:])
        if details:
            message += ": " + "; ".join(details)
        return EOFError(message)

    async def close(self) -> None:
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
        await _finish_cleanup(self._close_task)

    async def _close(self) -> None:
        sandbox = self._sandbox
        try:
            if sandbox is not None:
                try:
                    await sandbox.destroy(force=True)
                except Exception as exc:
                    if not _is_not_found(exc):
                        raise RemoteError(
                            "Microsandbox cleanup incomplete: sandbox deletion failed "
                            f"({type(exc).__name__}: {exc})"
                        ) from exc
        finally:
            self._sandbox = None
            self._execution = None
            self._stdin = None
            self._decoder.clear()
            self._diagnostics.clear()


def _is_not_found(error: BaseException) -> bool:
    not_found = getattr(_sdk(), "SandboxNotFoundError", None)
    return isinstance(not_found, type) and isinstance(error, not_found)


async def _run_guest(
    sandbox: Any,
    deadline: float,
    command: str,
    *args: str,
    description: str,
) -> bytes:
    timeout = _remaining_startup_time(deadline)
    output = await _call_before(
        deadline,
        lambda: sandbox.exec(command, list(args), timeout=timeout, tty=False),
    )
    if not output.success:
        details = (output.stderr_bytes or output.stdout_bytes).decode(errors="replace").strip()
        raise RuntimeError(f"Unable to {description}: {details[-4000:]}")
    return bytes(output.stdout_bytes)


def _inspect_guest_output(data: bytes) -> tuple[str, str]:
    try:
        details = json.loads(data)
        version = details["version"]
        machine = details["machine"]
        system = details["system"]
        libc = details["libc"]
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("Unable to inspect the Microsandbox guest Python runtime") from exc
    if not (
        isinstance(version, list)
        and len(version) >= 2
        and all(isinstance(item, int) for item in version[:2])
    ):
        raise RuntimeError("Microsandbox guest reported an invalid Python version")
    if tuple(version[:2]) < (3, 13):
        raise RuntimeError(
            f"MicrosandboxPython requires guest Python 3.13 or newer, found {version[0]}.{version[1]}"
        )
    if system != "Linux" or libc != "glibc":
        raise RuntimeError(
            "MicrosandboxPython requires a Linux image using glibc with Python 3.13 or newer"
        )
    platforms = {
        "aarch64": "aarch64-unknown-linux-gnu",
        "arm64": "aarch64-unknown-linux-gnu",
        "x86_64": "x86_64-unknown-linux-gnu",
        "amd64": "x86_64-unknown-linux-gnu",
    }
    try:
        python_platform = platforms[str(machine).lower()]
    except KeyError as exc:
        raise RuntimeError(f"Unsupported Microsandbox guest architecture: {machine}") from exc
    return f"{version[0]}.{version[1]}", python_platform


def _build_archive(target: Path, archive: Path) -> None:
    with tarfile.open(archive, mode="w", dereference=False) as bundle:
        for path in sorted(target.iterdir(), key=lambda item: item.name):
            bundle.add(path, arcname=path.name, recursive=True)


async def _remove_staging(path: Path) -> None:
    task = asyncio.create_task(asyncio.to_thread(shutil.rmtree, path, True))
    await _finish_cleanup(task)


async def _prepare(sandbox: Any, deadline: float) -> str:
    inspect_script = (
        "import json, platform, sys\n"
        "print(json.dumps({'version': list(sys.version_info[:2]), "
        "'machine': platform.machine(), 'system': platform.system(), "
        "'libc': platform.libc_ver()[0]}))\n"
    )
    inspected = await _run_guest(
        sandbox,
        deadline,
        "python",
        "-c",
        inspect_script,
        description="inspect the guest Python runtime",
    )
    python_version, python_platform = _inspect_guest_output(inspected)

    await _run_guest(
        sandbox,
        deadline,
        "python",
        "-m",
        "venv",
        "--without-pip",
        "--system-site-packages",
        _GUEST_VENV,
        description="create the guest Python environment",
    )
    guest_python = f"{_GUEST_VENV}/bin/python"
    purelib = (
        (
            await _run_guest(
                sandbox,
                deadline,
                guest_python,
                "-c",
                "import sysconfig; print(sysconfig.get_path('purelib'))",
                description="locate the guest Python package directory",
            )
        )
        .decode()
        .strip()
    )
    if not purelib.startswith(f"{_GUEST_VENV}/"):
        raise RuntimeError(f"Guest virtual environment reported an invalid package path: {purelib}")

    await _run_guest(
        sandbox,
        deadline,
        guest_python,
        "-c",
        "from pathlib import Path; Path('/tmp/marionette/executors').mkdir(parents=True, exist_ok=True)",
        description="create the guest worker directory",
    )
    source = Path(__file__).resolve().parent
    uploads = (
        (f"{_GUEST_ROOT}/guest.py", source.parent / "guest.py"),
        (f"{_GUEST_ROOT}/wire.py", source.parent / "wire.py"),
        (f"{_GUEST_ROOT}/executors/local_worker.py", source / "local_worker.py"),
        (f"{_GUEST_ROOT}/executors/native_stdio.py", source / "native_stdio.py"),
    )
    for destination, local_path in uploads:
        await _call_before(
            deadline, lambda d=destination, p=local_path: sandbox.fs.write(d, p.read_bytes())
        )

    staging = Path(tempfile.mkdtemp(prefix="marionette-microsandbox-"))
    try:
        target = staging / "target"
        archive = staging / "worker-packages.tar"
        await _call_before(
            deadline,
            lambda: _run_checked(
                str(uv.find_uv_bin()),
                "pip",
                "install",
                "--no-config",
                "--only-binary",
                ":all:",
                "--python-platform",
                python_platform,
                "--python-version",
                python_version,
                "--target",
                str(target),
                *WORKER_PACKAGES,
                description="stage Microsandbox worker dependencies",
            ),
        )
        await _thread_before(deadline, _build_archive, target, archive)
        guest_archive = f"{_GUEST_ROOT}/worker-packages.tar"
        await _call_before(deadline, lambda: sandbox.fs.copy_from_host(str(archive), guest_archive))
        extract_script = (
            "import sys, tarfile\n"
            "with tarfile.open(sys.argv[1]) as bundle:\n"
            "    bundle.extractall(sys.argv[2], filter='data')\n"
        )
        await _run_guest(
            sandbox,
            deadline,
            guest_python,
            "-c",
            extract_script,
            guest_archive,
            purelib,
            description="install guest worker dependencies",
        )
        check_script = (
            "from importlib.metadata import version\n"
            "import sys\n"
            "for spec in sys.argv[1:]:\n"
            "    name, expected = spec.split('==', 1)\n"
            "    if version(name) != expected:\n"
            "        raise SystemExit(1)\n"
        )
        await _run_guest(
            sandbox,
            deadline,
            guest_python,
            "-c",
            check_script,
            *WORKER_PACKAGES,
            description="verify guest worker dependencies",
        )
        await _call_before(deadline, lambda: sandbox.fs.remove(guest_archive))
    finally:
        await _remove_staging(staging)
    return guest_python


async def _destroy_sandbox(sandbox: Any) -> None:
    try:
        await sandbox.destroy(force=True)
    except BaseException as exc:
        if _is_not_found(exc):
            return
        raise


@dataclass(frozen=True, slots=True)
class MicrosandboxPython:
    """Run native Python in a fresh, locally hosted Microsandbox microVM."""

    image: str = "python:3.13-slim"
    cpus: int = 1
    memory_mb: int = 1024
    network: Literal["public", "none"] = "public"
    startup_timeout: float = 120.0

    def __post_init__(self) -> None:
        if not isinstance(self.image, str) or not self.image.strip():
            raise ValueError("image must not be empty")
        if isinstance(self.cpus, bool) or not isinstance(self.cpus, int) or self.cpus <= 0:
            raise ValueError("cpus must be a positive integer")
        if (
            isinstance(self.memory_mb, bool)
            or not isinstance(self.memory_mb, int)
            or self.memory_mb <= 0
        ):
            raise ValueError("memory_mb must be a positive integer")
        if self.network not in {"public", "none"}:
            raise ValueError("network must be 'public' or 'none'")
        if not math.isfinite(self.startup_timeout) or self.startup_timeout <= 0:
            raise ValueError("startup_timeout must be finite and positive")

    async def open(self) -> _MicrosandboxConnection:
        sdk = _sdk()
        backend = sdk.default_backend_kind()
        if backend != sdk.BackendKind.LOCAL:
            raise RuntimeError(
                "MicrosandboxPython requires the resolved Microsandbox backend to be local; "
                "select the local backend before opening a Marionette session"
            )

        deadline = asyncio.get_running_loop().time() + self.startup_timeout
        name = f"marionette-{uuid4().hex}"
        sandbox: microsandbox.Sandbox | None = None
        create_task: asyncio.Task[Any] | None = None
        try:
            network = (
                sdk.Network.none()
                if self.network == "none"
                else sdk.Network.from_profiles(sdk.NetworkProfile.PUBLIC)
            )

            async def create() -> Any:
                return await sdk.Sandbox.create(
                    name,
                    image=self.image,
                    cpus=self.cpus,
                    memory=self.memory_mb,
                    network=network,
                    ephemeral=True,
                    detached=False,
                )

            timeout = _remaining_startup_time(deadline)
            create_task = asyncio.create_task(create())
            try:
                sandbox = await asyncio.wait_for(asyncio.shield(create_task), timeout=timeout)
            except BaseException:
                create_task.cancel()
                late_sandbox, _ = await _settle(create_task)
                if late_sandbox is not None:
                    sandbox = late_sandbox
                raise

            guest_python = await _prepare(sandbox, deadline)
            execution = await _call_before(
                deadline,
                lambda: sandbox.exec_stream(
                    guest_python,
                    ["-u", f"{_GUEST_ROOT}/executors/local_worker.py"],
                    cwd=_GUEST_ROOT,
                    env={"PYTHONUNBUFFERED": "1"},
                    stdin=sdk.Stdin.pipe(),
                    tty=False,
                ),
            )
            stdin = execution.take_stdin()
            if stdin is None:
                raise RuntimeError("Microsandbox worker did not expose piped stdin")
            return _MicrosandboxConnection(sandbox, execution, stdin)
        except BaseException as opening_error:
            if sandbox is not None:
                try:
                    await _finish_cleanup(asyncio.create_task(_destroy_sandbox(sandbox)))
                except Exception as cleanup_error:
                    raise RemoteError(
                        "Microsandbox startup failed "
                        f"({type(opening_error).__name__}: {opening_error}); "
                        "sandbox cleanup failed "
                        f"({type(cleanup_error).__name__}: {cleanup_error})"
                    ) from opening_error
            raise

    def capabilities(self) -> dict[str, Any]:
        return {
            "executor": "microsandbox-python",
            "transport": "microsandbox-exec-messagepack",
            "enforced": {
                "files": "vm",
                "commands": "vm",
                "network": self.network,
                "dependencies": "managed-venv",
            },
        }


__all__ = ["MicrosandboxPython"]
