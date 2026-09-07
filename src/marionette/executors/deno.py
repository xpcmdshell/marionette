from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from marionette.executors.base import (
    SubprocessWorkerConnection,
    WorkerConnection,
    _terminate_process,
)
from marionette.sandbox import Sandbox


@dataclass(frozen=True, slots=True)
class Pyodide:
    """Open a Deno/Pyodide worker; host operations stay in Runtime."""

    deno_executable: str = "deno"
    deno_dir: Path | None = None
    sandbox: Sandbox = Sandbox.locked()
    startup_timeout: float = 120.0

    async def open(self) -> WorkerConnection:
        executable = Path(self.deno_executable)
        if shutil.which(self.deno_executable) is None and not executable.exists():
            raise RuntimeError(f"Deno executable not found: {self.deno_executable}")

        temporary_cache: Path | None = None
        if self.deno_dir is None:
            temporary_cache = Path(tempfile.mkdtemp(prefix="marionette-deno-"))
            deno_dir = temporary_cache
        else:
            deno_dir = Path(self.deno_dir).expanduser().resolve()
            deno_dir.mkdir(parents=True, exist_ok=True)
        runner = Path(__file__).with_name("deno_runner").joinpath("main.ts").resolve()
        worker = runner.with_name("worker.ts")
        env = {**os.environ, "DENO_DIR": str(deno_dir)}
        process: asyncio.subprocess.Process | None = None
        try:
            await _run_command(
                [
                    self.deno_executable,
                    "cache",
                    "--quiet",
                    "--no-check",
                    "--no-config",
                    "--no-lock",
                    "--node-modules-dir=none",
                    str(runner),
                    str(worker),
                ],
                env=env,
                timeout=self.startup_timeout,
            )
            process = await asyncio.create_subprocess_exec(
                *self._run_argv(runner, deno_dir),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
                start_new_session=os.name != "nt",
            )
            return SubprocessWorkerConnection(
                process,
                cleanup_paths=(temporary_cache,) if temporary_cache is not None else (),
            )
        except BaseException:
            if process is not None:
                await _terminate_process(process)
            if temporary_cache is not None:
                shutil.rmtree(temporary_cache, ignore_errors=True)
            raise

    def capabilities(self) -> dict[str, Any]:
        return {
            "executor": "pyodide",
            "transport": "deno-subprocess-json-lines",
            "enforced": {
                "files": "allow" if self.sandbox.files == "allow" else "deno",
                "network": "allow" if self.sandbox.network == "allow" else "deno",
                "commands": "allow" if self.sandbox.commands == "allow" else "deno",
                "resources": "timeout",
            },
        }

    def _run_argv(self, runner: Path, deno_dir: Path) -> list[str]:
        argv = [
            self.deno_executable,
            "run",
            "--quiet",
            "--no-check",
            "--no-config",
            "--no-lock",
            "--node-modules-dir=none",
            "--no-prompt",
            "--cached-only",
            "--deny-env",
        ]
        if self.sandbox.commands == "allow":
            argv.append("--allow-run")
        else:
            argv.append("--deny-run")
        if self.sandbox.files == "allow":
            argv.extend(["--allow-read", "--allow-write"])
        else:
            guest_source = runner.parents[2] / "guest.py"
            argv.extend(
                [
                    f"--allow-read={runner.parent},{guest_source},{deno_dir}",
                    f"--allow-write={deno_dir}",
                ]
            )
        if self.sandbox.network == "deny":
            argv.append("--deny-net")
        elif self.sandbox.network == "deps-only":
            argv.append("--allow-net=cdn.jsdelivr.net,pypi.org,files.pythonhosted.org")
        elif self.sandbox.network == "allow":
            argv.append("--allow-net")
        argv.append(str(runner))
        return argv


async def _run_command(argv: list[str], *, env: dict[str, str], timeout: float) -> None:
    process: asyncio.subprocess.Process | None = None
    process_group: int | None = None
    try:
        process = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
            start_new_session=os.name != "nt",
        )
        if os.name != "nt":
            with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                process_group = os.getpgid(process.pid)
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=timeout)
    except BaseException:
        if process is not None:
            await _terminate_process(process, process_group=process_group)
        raise
    if process.returncode != 0:
        raise RuntimeError(
            f"Command failed: {' '.join(argv)}\n"
            f"stdout: {stdout.decode(errors='replace')}\n"
            f"stderr: {stderr.decode(errors='replace')}"
        )


__all__ = ["Pyodide"]
