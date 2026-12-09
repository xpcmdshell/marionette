from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Literal

from marionette.executors._process import _terminate_process
from marionette.executors.base import (
    SubprocessWorkerConnection,
    WorkerConnection,
)
from marionette.sandbox import _RESERVED_MOUNT_ROOTS, Sandbox
from marionette.tool_config import ToolConfig


@dataclass(frozen=True, slots=True)
class Pyodide:
    """Open a Deno/Pyodide worker; host operations stay in Runtime."""

    tool_host: ClassVar[Literal["application"]] = "application"

    deno_executable: str = "deno"
    deno_dir: Path | str | None = None
    sandbox: Sandbox = field(default_factory=Sandbox.locked)
    startup_timeout: float = 120.0

    async def open(self, *, tools: ToolConfig | None = None) -> WorkerConnection:
        if tools is not None:
            raise ValueError("Pyodide tools must be configured on Runtime, not executor.open()")
        if (
            self.sandbox.fs == "real" or self.sandbox.read_paths or self.sandbox.write_paths
        ) and os.name == "nt":
            raise RuntimeError("Pyodide's native filesystem mounts require a POSIX execution host")
        resolved_read = self._resolve_scoped_paths(self.sandbox.read_paths, label="read_paths")
        resolved_write = self._resolve_scoped_paths(self.sandbox.write_paths, label="write_paths")
        executable = Path(self.deno_executable)
        if shutil.which(self.deno_executable) is None and not executable.exists():
            raise RuntimeError(f"Deno executable not found: {self.deno_executable}")

        temporary_cache: Path | None = None
        if self.deno_dir is None:
            temporary_cache = Path(tempfile.mkdtemp(prefix="marionette-deno-")).resolve()
            deno_dir = temporary_cache
        else:
            deno_dir = Path(self.deno_dir).expanduser().resolve()
            deno_dir.mkdir(parents=True, exist_ok=True)
        runner_dir = Path(__file__).with_name("deno_runner").resolve()
        runner = runner_dir / "main.ts"
        env = {**os.environ, "DENO_DIR": str(deno_dir)}
        process: asyncio.subprocess.Process | None = None
        package_cache: Path | None = None
        try:
            package_cache = Path(tempfile.mkdtemp(prefix="marionette-packages-")).resolve()
            await _prepare_runtime(
                self.deno_executable, deno_dir, package_cache, self.startup_timeout
            )
            process = await asyncio.create_subprocess_exec(
                *self._run_argv(
                    runner,
                    deno_dir,
                    package_cache,
                    read_paths=resolved_read,
                    write_paths=resolved_write,
                ),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
                start_new_session=os.name != "nt",
            )
            return SubprocessWorkerConnection(
                process,
                cleanup_paths=(
                    (temporary_cache, package_cache)
                    if temporary_cache is not None
                    else (package_cache,)
                ),
            )
        except BaseException:
            if process is not None:
                await _terminate_process(process)
            if temporary_cache is not None:
                shutil.rmtree(temporary_cache, ignore_errors=True)
            if package_cache is not None:
                shutil.rmtree(package_cache, ignore_errors=True)
            raise

    def capabilities(self) -> dict[str, Any]:
        return {
            "executor": "pyodide",
            "transport": "deno-subprocess-msgpack",
            "fs": self.sandbox.fs,
            "enforced": {
                "files": "allow" if self.sandbox.fs == "real" else "deno",
                "network": "allow" if self.sandbox.network == "allow" else "deno",
                "commands": "allow" if self.sandbox.commands == "allow" else "deno",
                "resources": "timeout",
            },
        }

    @staticmethod
    def _resolve_scoped_paths(paths: Sequence[Path | str], *, label: str) -> tuple[str, ...]:
        resolved: list[str] = []
        for raw in paths:
            target = Path(raw).expanduser().resolve()
            text = str(target)
            if text in _RESERVED_MOUNT_ROOTS or text.startswith("/marionette/"):
                raise ValueError(f"Sandbox {label} cannot mount reserved path: {target}")
            if not target.is_dir():
                raise ValueError(
                    f"Sandbox mounted path does not exist or is not a directory: {target}"
                )
            if text not in resolved:
                resolved.append(text)
        return tuple(resolved)

    def _run_argv(
        self,
        runner: Path,
        deno_dir: Path,
        package_cache: Path,
        *,
        read_paths: tuple[str, ...] = (),
        write_paths: tuple[str, ...] = (),
    ) -> list[str]:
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
            "--deny-ffi",
            "--deny-sys",
        ]
        if self.sandbox.commands == "allow":
            argv.append("--allow-run")
        else:
            argv.append("--deny-run")
        if self.sandbox.fs == "real":
            argv.extend(["--allow-read", "--allow-write"])
        else:
            source_dir = runner.parents[2]
            guest_source = source_dir / "guest.py"
            wire_source = source_dir / "wire.py"
            read_grants = [
                runner.parent,
                guest_source,
                wire_source,
                deno_dir,
                package_cache,
                *(Path(path) for path in read_paths),
                *(Path(path) for path in write_paths),
            ]
            write_grants = [
                package_cache,
                *(Path(path) for path in write_paths),
            ]
            argv.extend(
                [
                    "--allow-read="
                    + ",".join(str(path).replace(",", ",,") for path in read_grants),
                    "--allow-write="
                    + ",".join(str(path).replace(",", ",,") for path in write_grants),
                ]
            )
        if self.sandbox.network == "deny":
            argv.append("--deny-net")
        elif self.sandbox.network == "deps-only":
            argv.append("--allow-net=cdn.jsdelivr.net,pypi.org,files.pythonhosted.org")
        elif self.sandbox.network == "allow":
            argv.append("--allow-net")
        argv.extend((str(runner), str(package_cache), self.sandbox.fs))
        if self.sandbox.fs == "real":
            argv.append(str(Path.home()))
        elif read_paths or write_paths:
            argv.append(
                json.dumps(
                    {
                        "read": list(read_paths),
                        "write": list(write_paths),
                    }
                )
            )
        return argv


async def _prepare_runtime(
    executable: str, deno_dir: Path, package_cache: Path, timeout: float
) -> None:
    """Populate reusable bootstrap assets without applying script permissions."""
    runner_dir = Path(__file__).with_name("deno_runner").resolve()
    deno_dir.mkdir(parents=True, exist_ok=True)
    bootstrap_cache = deno_dir / "marionette-runtime"
    if bootstrap_cache.is_symlink():
        raise RuntimeError("Pyodide bootstrap cache must not be a symlink")
    bootstrap_cache.mkdir(exist_ok=True)
    env = {**os.environ, "DENO_DIR": str(deno_dir)}
    await _run_command(
        [
            executable,
            "cache",
            "--quiet",
            "--no-check",
            "--no-config",
            "--no-lock",
            "--node-modules-dir=none",
            str(runner_dir / "main.ts"),
            str(runner_dir / "worker.ts"),
            str(runner_dir / "prepare.ts"),
        ],
        env=env,
        timeout=timeout,
    )
    await _run_command(
        [
            executable,
            "run",
            "--quiet",
            "--no-check",
            "--no-config",
            "--no-lock",
            "--node-modules-dir=none",
            "--no-prompt",
            "--cached-only",
            "--deny-env",
            "--deny-run",
            "--deny-ffi",
            "--deny-sys",
            f"--allow-read={str(bootstrap_cache).replace(',', ',,')}",
            "--allow-write="
            + ",".join(str(path).replace(",", ",,") for path in (bootstrap_cache, package_cache)),
            "--allow-net=cdn.jsdelivr.net",
            str(runner_dir / "prepare.ts"),
            str(bootstrap_cache),
            str(package_cache),
        ],
        env=env,
        timeout=timeout,
    )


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
