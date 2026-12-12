from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar, Literal

import uv

from marionette.executors._process import _finish_cleanup, _terminate_process
from marionette.executors.base import (
    SubprocessWorkerConnection,
    WorkerConnection,
)
from marionette.executors.python_env import MSGPACK_PACKAGE, WORKER_PACKAGES
from marionette.tool_config import ToolConfig


@dataclass(frozen=True, slots=True)
class LocalPython:
    """Open a native Python worker in an owned environment by default.

    Supplying ``python`` opts out of environment ownership. A supplied virtual
    environment receives worker dependencies through uv, while a non-virtual-
    environment interpreter is only inspected and is never modified.
    """

    tool_host: ClassVar[Literal["application"]] = "application"

    workdir: Path | str | None = None
    python: Path | str | None = None
    venv_path: Path | str | None = None
    startup_timeout: float = 30.0

    async def open(self, *, tools: ToolConfig | None = None) -> WorkerConnection:
        if tools is not None:
            raise ValueError("LocalPython tools must be configured on Runtime, not executor.open()")
        if self.python is not None and self.venv_path is not None:
            raise ValueError("python and venv_path are mutually exclusive")

        # The caller's workdir may be shared or contain the Runtime's durable store.
        # Keep staged files in an owned directory even when the workdir is borrowed.
        session_dir = Path(tempfile.mkdtemp(prefix="marionette-work-")).resolve()
        owned_venv: Path | None = None
        process: asyncio.subprocess.Process | None = None
        try:
            workdir = session_dir / "work"
            if self.workdir is not None:
                workdir = Path(self.workdir).expanduser().resolve()
            workdir.mkdir(parents=True, exist_ok=True)
            if self.python is None:
                if self.venv_path is None:
                    owned_venv = Path(tempfile.mkdtemp(prefix="marionette-venv-"))
                else:
                    candidate = Path(self.venv_path).expanduser().absolute()
                    candidate.parent.mkdir(parents=True, exist_ok=True)
                    # Claim ownership atomically, before registering cleanup.
                    # A pre-existing directory or symlink belongs to the caller.
                    candidate.mkdir()
                    owned_venv = candidate
                python = await asyncio.wait_for(
                    self._create_owned_venv(owned_venv), timeout=self.startup_timeout
                )
            else:
                python = Path(self.python).expanduser().absolute()
                if not python.is_file():
                    raise FileNotFoundError(f"Python executable not found: {python}")
                in_venv = await asyncio.wait_for(
                    self._is_venv(python), timeout=self.startup_timeout
                )
                await asyncio.wait_for(
                    self._ensure_worker_packages(python, install=in_venv),
                    timeout=self.startup_timeout,
                )

            worker_script = Path(__file__).with_name("local_worker.py").resolve()
            process = await asyncio.create_subprocess_exec(
                str(python),
                str(worker_script),
                str(session_dir / "artifacts"),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=workdir,
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
                start_new_session=os.name != "nt",
            )
            cleanup = tuple(path for path in (session_dir, owned_venv) if path is not None)
            return SubprocessWorkerConnection(process, cleanup_paths=cleanup)
        except BaseException:
            cleanup_task = asyncio.create_task(
                _cleanup_failed_open(process, session_dir, owned_venv)
            )
            await _finish_cleanup(cleanup_task)
            raise

    def capabilities(self) -> dict[str, Any]:
        return {
            "executor": "local-python",
            "transport": "subprocess-msgpack",
            "enforced": {
                "files": "policy-only",
                "network": "policy-only",
                "commands": "policy-only",
                "dependencies": "owned-venv" if self.python is None else "supplied-interpreter",
            },
        }

    async def _create_owned_venv(self, venv_path: Path) -> Path:
        await _run_checked(
            str(uv.find_uv_bin()),
            "venv",
            "--no-config",
            "--no-python-downloads",
            "--python",
            sys.executable,
            str(venv_path),
            description="create Python environment",
        )
        python = _venv_python(venv_path)
        if not python.is_file():
            raise FileNotFoundError(f"Owned environment did not create Python: {python}")
        await _install_worker_packages(python)
        return python

    async def _is_venv(self, python: Path) -> bool:
        output = await _run_checked(
            str(python),
            "-c",
            "import sys; print(int(sys.prefix != sys.base_prefix))",
            description="inspect supplied Python interpreter",
        )
        return output.strip() == "1"

    async def _ensure_worker_packages(self, python: Path, *, install: bool) -> None:
        packages = WORKER_PACKAGES if install else (MSGPACK_PACKAGE,)
        check = (
            "from importlib.metadata import version\n"
            "import sys\n"
            "for spec in sys.argv[1:]:\n"
            "    name, expected = spec.split('==', 1)\n"
            "    if version(name) != expected:\n"
            "        raise SystemExit(1)\n"
        )
        if await _run_status(str(python), "-c", check, *packages) == 0:
            return
        if not install:
            raise RuntimeError(
                f"Supplied non-venv Python is missing required dependency {MSGPACK_PACKAGE}; "
                "install it yourself or omit python to use an owned environment"
            )
        await _install_worker_packages(python)


async def _install_worker_packages(python: Path) -> None:
    await _run_checked(
        str(uv.find_uv_bin()),
        "pip",
        "install",
        "--no-config",
        "--no-python-downloads",
        "--python",
        str(python),
        *WORKER_PACKAGES,
        description="install worker runtime dependencies",
    )


async def _cleanup_failed_open(
    process: asyncio.subprocess.Process | None,
    session_dir: Path,
    owned_venv: Path | None,
) -> None:
    if process is not None:
        await _terminate_process(process)
    for path in (session_dir, owned_venv):
        if path is not None:
            shutil.rmtree(path, ignore_errors=True)


async def _run_status(*argv: str) -> int:
    process = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=os.name != "nt",
    )
    try:
        await process.communicate()
    except BaseException:
        await _terminate_process(process)
        raise
    return int(process.returncode or 0)


async def _run_checked(*argv: str, description: str) -> str:
    process = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=os.name != "nt",
    )
    try:
        stdout, stderr = await process.communicate()
    except BaseException:
        await _terminate_process(process)
        raise
    if process.returncode:
        details = (stderr or stdout).decode(errors="replace").strip()
        raise RuntimeError(f"Unable to {description}: {details}")
    return stdout.decode(errors="replace")


def _venv_python(venv_path: Path) -> Path:
    if os.name == "nt":
        return venv_path / "Scripts" / "python.exe"
    return venv_path / "bin" / "python"


__all__ = ["LocalPython"]
