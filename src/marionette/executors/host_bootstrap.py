"""Provision a cloud tool host using only the guest's standard-library Python.

Run this file directly with its uploaded JSON configuration. Importing the
marionette package is deferred to the provisioned virtual environment.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import math
import os
import platform
import shutil
import signal
import subprocess
import sys
import sysconfig
import tempfile
import time
import zipfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

_DOWNLOAD_DENO = """
import shutil
import sys
import urllib.request

with urllib.request.urlopen(sys.argv[1], timeout=float(sys.argv[3])) as response:
    with open(sys.argv[2], "wb") as output:
        shutil.copyfileobj(response, output)
"""

_PREPARE_RUNTIME = """
import asyncio
import signal
import sys
import tempfile
import time
from pathlib import Path

from marionette.executors.deno import _prepare_runtime

async def prepare():
    task = asyncio.current_task()

    def interrupt():
        if not task.cancelling():
            task.cancel()

    asyncio.get_running_loop().add_signal_handler(signal.SIGINT, interrupt)
    timeout = float(sys.argv[3]) - time.monotonic()
    with tempfile.TemporaryDirectory(prefix="marionette-packages-") as scratch:
        async with asyncio.timeout(timeout):
            await _prepare_runtime(sys.argv[1], Path(sys.argv[2]), Path(scratch), timeout)

asyncio.run(prepare())
"""


def _remaining(deadline: float, description: str) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError(f"Native host bootstrap timed out while attempting to {description}")
    return remaining


def _run_command(
    argv: Sequence[str],
    *,
    cwd: Path,
    env: Mapping[str, str],
    deadline: float,
    description: str,
) -> None:
    _remaining(deadline, description)
    try:
        # Provisioning diagnostics belong in provider logs, outside the tool protocol.
        process = subprocess.Popen(
            argv,
            cwd=cwd,
            env=env,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError as exc:
        raise RuntimeError(
            f"Native host bootstrap could not {description}: {exc.strerror} (OS error {exc.errno})"
        ) from None
    try:
        returncode = process.wait(timeout=_remaining(deadline, description))
        if returncode != 0:
            # Setup argv may contain credentials. Keep our error to phase and
            # status, while the command's own diagnostics remain in provider logs.
            raise RuntimeError(
                f"Native host bootstrap failed to {description} (exit status {returncode})"
            )
    except BaseException as exc:
        # SIGINT lets asyncio.run cancel Pyodide preparation and reap Deno's
        # separate process group. Its handler keeps a second signal from
        # interrupting cleanup after the preparation deadline has expired.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGINT)
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(timeout=2.0)
        # A command's leader can exit while its children ignore the signal.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(timeout=2.0)
        if isinstance(exc, subprocess.TimeoutExpired):
            raise TimeoutError(
                f"Native host bootstrap timed out while attempting to {description}"
            ) from None
        raise


def _guest_platform() -> str:
    if sys.version_info < (3, 13):
        raise RuntimeError("Native host bootstrap requires Python 3.13 or newer")
    if platform.system() != "Linux" or platform.libc_ver()[0] != "glibc":
        raise RuntimeError("Native host bootstrap requires a Linux image using glibc")
    platforms = {
        "aarch64": "aarch64-unknown-linux-gnu",
        "arm64": "aarch64-unknown-linux-gnu",
        "x86_64": "x86_64-unknown-linux-gnu",
        "amd64": "x86_64-unknown-linux-gnu",
    }
    machine = platform.machine().lower()
    if machine not in platforms:
        raise RuntimeError(f"Unsupported native host architecture: {machine}")
    return platforms[machine]


def _install_deno(
    root: Path,
    config: dict[str, Any],
    guest_platform: str,
    env: Mapping[str, str],
    deadline: float,
) -> None:
    archive_name = f"deno-{guest_platform}.zip"
    url = (
        "https://github.com/denoland/deno/releases/download/"
        f"v{config['deno_version']}/{archive_name}"
    )
    with tempfile.TemporaryDirectory(prefix="marionette-deno-", dir=root) as scratch:
        archive = Path(scratch) / archive_name
        # A supervising process bounds the complete download, including slow
        # responses whose individual reads never reach a socket timeout.
        _run_command(
            (
                sys.executable,
                "-c",
                _DOWNLOAD_DENO,
                url,
                str(archive),
                str(_remaining(deadline, "download pinned Deno")),
            ),
            cwd=root,
            env=env,
            deadline=deadline,
            description="download pinned Deno",
        )
        with archive.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        if digest != config["deno_archives"][guest_platform]:
            raise RuntimeError("Downloaded Deno archive failed its integrity check")
        _remaining(deadline, "install pinned Deno")
        executable = Path(scratch) / "deno"
        with (
            zipfile.ZipFile(archive) as bundle,
            bundle.open("deno") as source,
            executable.open("wb") as output,
        ):
            shutil.copyfileobj(source, output)
        executable.chmod(0o755)
        destination = root / "bin" / "deno"
        destination.parent.mkdir(parents=True, exist_ok=True)
        os.replace(executable, destination)


def bootstrap(config: dict[str, Any]) -> None:
    """Install the native environment, pinned Deno, and explicit setup commands."""
    timeout = float(config["timeout"])
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("Native host bootstrap timeout must be finite and positive")
    deadline = time.monotonic() + timeout
    guest_platform = _guest_platform()
    root = Path(config["root"])
    if not root.is_absolute():
        raise ValueError("Native host bootstrap root must be an absolute path")
    workspace = root / "workspace"
    workspace.mkdir(parents=True, exist_ok=True)
    venv = root / "venv"
    python = venv / "bin" / "python"
    env = {**os.environ, **config["env"]}
    env["VIRTUAL_ENV"] = str(venv)
    env["PATH"] = os.pathsep.join(
        (str(venv / "bin"), str(root / "bin"), env.get("PATH", os.defpath))
    )
    _run_command(
        (sys.executable, "-m", "venv", "--system-site-packages", str(venv)),
        cwd=workspace,
        env=env,
        deadline=deadline,
        description="create the native virtual environment",
    )
    _run_command(
        (
            str(python),
            "-m",
            "pip",
            "install",
            "--disable-pip-version-check",
            "--no-input",
            "--only-binary=:all:",
            *config["packages"],
        ),
        cwd=workspace,
        env=env,
        deadline=deadline,
        description="install pinned native host dependencies",
    )
    # venv uses this sysconfig scheme with the same Python interpreter, including
    # its ABI flags. The .pth makes staged sources visible before image packages.
    packages = Path(
        sysconfig.get_path(
            "purelib", scheme="venv", vars={"base": str(venv), "platbase": str(venv)}
        )
    )
    (packages / "marionette-source.pth").write_text(str(root / "lib") + "\n", encoding="utf-8")
    _install_deno(root, config, guest_platform, env, deadline)
    _run_command(
        (
            str(python),
            "-c",
            _PREPARE_RUNTIME,
            str(root / "bin" / "deno"),
            str(root / "deno-cache"),
            str(deadline),
        ),
        cwd=workspace,
        env=env,
        deadline=deadline,
        description="prepare the existing Pyodide runtime",
    )
    for index, command in enumerate(config["setup_commands"], start=1):
        if (
            not isinstance(command, list)
            or not command
            or not all(isinstance(argument, str) for argument in command)
        ):
            raise ValueError("Native host setup commands must be nonempty argv lists")
        _run_command(
            command,
            cwd=workspace,
            env=env,
            deadline=deadline,
            description=f"run setup command {index}",
        )
    _remaining(deadline, "finish native host bootstrap")


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("Usage: host_bootstrap.py <bootstrap.json>")
    config_path = Path(sys.argv[1])
    try:
        config = json.loads(config_path.read_text(encoding="utf-8"))
        # Remove bootstrap config immediately after reading so env secrets and
        # setup arguments are not left on disk for scripts using fs="real".
        config_path.unlink(missing_ok=True)
        bootstrap(config)
    except (RuntimeError, TimeoutError) as exc:
        raise SystemExit(str(exc)) from None
    except Exception as exc:
        raise SystemExit(f"Native host bootstrap failed ({type(exc).__name__}): {exc}") from None
    finally:
        config_path.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
