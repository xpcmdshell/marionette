from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from marionette.executors.base import (
    SubprocessWorkerConnection,
    WorkerConnection,
    _terminate_process,
)

VenvMode = Literal["managed", "existing", "ephemeral", "none"]


@dataclass(frozen=True, slots=True)
class LocalPython:
    """Open a native Python worker using the shared portable guest."""

    workdir: Path | str | None = None
    venv: VenvMode = "managed"
    python: Path | str | None = None
    startup_timeout: float = 30.0

    async def open(self) -> WorkerConnection:
        temporary_root: Path | None = None
        if self.workdir is None:
            temporary_root = Path(tempfile.mkdtemp(prefix="marionette-local-"))
            workdir = temporary_root
        else:
            workdir = Path(self.workdir).expanduser().resolve()
            workdir.mkdir(parents=True, exist_ok=True)

        process: asyncio.subprocess.Process | None = None
        try:
            python = await asyncio.wait_for(
                self._python_executable(workdir),
                timeout=self.startup_timeout,
            )
            worker_script = Path(__file__).with_name("local_worker.py").resolve()
            process = await asyncio.create_subprocess_exec(
                str(python),
                str(worker_script),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=workdir,
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
                start_new_session=os.name != "nt",
            )
            return SubprocessWorkerConnection(
                process,
                cleanup_paths=(temporary_root,) if temporary_root is not None else (),
            )
        except BaseException:
            if process is not None:
                await _terminate_process(process)
            if temporary_root is not None:
                shutil.rmtree(temporary_root, ignore_errors=True)
            raise

    def capabilities(self) -> dict[str, Any]:
        dependencies = "managed-venv" if self.venv in {"managed", "ephemeral"} else self.venv
        return {
            "executor": "local-python",
            "transport": "subprocess-json-lines",
            "enforced": {
                "files": "policy-only",
                "network": "policy-only",
                "commands": "policy-only",
                "dependencies": dependencies,
            },
        }

    async def _python_executable(self, workdir: Path) -> Path:
        if self.venv == "none":
            return Path(self.python or sys.executable)
        if self.venv == "existing":
            if self.python is None:
                raise ValueError("python must be provided when venv='existing'")
            executable = Path(self.python).expanduser()
            if not executable.exists():
                raise FileNotFoundError(f"Python executable not found: {executable}")
            return executable
        if self.venv not in {"managed", "ephemeral"}:
            raise ValueError(f"Unsupported venv mode: {self.venv}")

        venv_path = workdir / ".venv"
        if self.venv == "ephemeral" and venv_path.exists():
            shutil.rmtree(venv_path)
        executable = _venv_python(venv_path)
        if not executable.exists():
            await self._create_venv(venv_path)
        if not executable.exists():
            raise FileNotFoundError(f"Managed environment did not create Python: {executable}")
        return executable

    async def _create_venv(self, venv_path: Path) -> None:
        python = str(self.python or sys.executable)
        uv = shutil.which("uv")
        argv = (
            [uv, "venv", "--python", python, str(venv_path)]
            if uv
            else [python, "-m", "venv", str(venv_path)]
        )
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
            raise RuntimeError(
                f"Unable to create Python environment: {(stderr or stdout).decode(errors='replace').strip()}"
            )


def _venv_python(venv_path: Path) -> Path:
    if os.name == "nt":
        return venv_path / "Scripts" / "python.exe"
    return venv_path / "bin" / "python"


__all__ = ["LocalPython"]
