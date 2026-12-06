"""Prepare private copies of the native tool host and existing Deno runtime."""

from __future__ import annotations

import hashlib
import json
import math
import os
import shutil
import tempfile
import urllib.request
import zipfile
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path, PurePosixPath
from typing import Any

import uv

from marionette.executors.deno import _prepare_runtime
from marionette.executors.local import _run_checked
from marionette.executors.python_env import WORKER_PACKAGES
from marionette.sandbox import Sandbox
from marionette.tool_config import ToolConfig

DENO_VERSION = "2.9.6"
_DENO_ARCHIVES = {
    "aarch64-unknown-linux-gnu": "9a46afc6c392c7cd2ff71a31558935545b46408d0e87f7a86908c712721c046e",
    "x86_64-unknown-linux-gnu": "394f07f4da2bebe6ce6f1e7ce0fa16429b29b08c35e3fac3fe25972676dff4b2",
}


async def prepare_deno_cache(executable: str, directory: Path | None, timeout: float) -> Path:
    installed = await _run_checked(executable, "--version", description="inspect host Deno")
    parts = installed.split()
    if len(parts) < 2 or parts[0] != "deno" or parts[1] != DENO_VERSION:
        raise RuntimeError(f"Microsandbox bootstrap requires Deno {DENO_VERSION}")
    if directory is None:
        info = await _run_checked(executable, "info", "--json", description="locate Deno cache")
        directory = Path(json.loads(info)["denoDir"])
    root = directory.expanduser().resolve() / "marionette-host"
    cache = root / "deno"
    with tempfile.TemporaryDirectory(prefix="marionette-codec-") as scratch:
        await _prepare_runtime(executable, cache, Path(scratch), timeout)
    return root


def host_packages() -> tuple[str, ...]:
    """Pin native host dependencies to the application's installed versions."""
    return (
        *WORKER_PACKAGES,
        *(
            f"{name}=={version(name)}"
            for name in ("httpx", "mcp", "PyYAML", "starlette", "uvicorn", "websockets")
        ),
    )


async def prepare_host_packages(target: Path, python_version: str, python_platform: str) -> None:
    # Stage native Linux wheels, not packages granted to Pyodide scripts.
    await _run_checked(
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
        *host_packages(),
        description="stage backend host dependencies",
    )


def _digest(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def stage_deno(root: Path, target: Path, platform: str, timeout: float) -> None:
    expected = _DENO_ARCHIVES[platform]
    archive_name = f"deno-{platform}.zip"
    archive = root / f"{DENO_VERSION}-{archive_name}"
    if not archive.exists():
        descriptor, temporary_name = tempfile.mkstemp(prefix="deno-download-", dir=root)
        temporary = Path(temporary_name)
        try:
            with os.fdopen(descriptor, "wb") as output:
                with urllib.request.urlopen(
                    f"https://github.com/denoland/deno/releases/download/v{DENO_VERSION}/{archive_name}",
                    timeout=timeout,
                ) as response:
                    shutil.copyfileobj(response, output)
            if _digest(temporary) != expected:
                raise RuntimeError("Downloaded Deno archive failed its integrity check")
            os.replace(temporary, archive)
        finally:
            temporary.unlink(missing_ok=True)
    if archive.is_symlink() or _digest(archive) != expected:
        raise RuntimeError(f"Deno archive integrity check failed: {archive}")
    target.parent.mkdir(parents=True, exist_ok=True)
    with (
        zipfile.ZipFile(archive) as bundle,
        bundle.open("deno") as source,
        target.open("wb") as output,
    ):
        shutil.copyfileobj(source, output)
    target.chmod(0o755)


def validate_positive_timeout(value: Any, name: str = "startup_timeout") -> float:
    """Require a finite positive numeric timeout, rejecting booleans."""
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError(f"{name} must be finite and positive")
    return float(value)


def validate_positive_int(value: Any, name: str, *, maximum: int | None = None) -> int:
    """Require a positive integer (excluding booleans), with an optional upper bound."""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        if maximum is not None:
            raise ValueError(f"{name} must be an integer between 1 and {maximum}")
        raise ValueError(f"{name} must be a positive integer")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} must be an integer between 1 and {maximum}")
    return value


def validate_env(env: Any) -> dict[str, str]:
    """Validate and copy explicit guest environment variables."""
    if not isinstance(env, Mapping):
        raise TypeError("env must be a mapping of strings")
    validated: dict[str, str] = {}
    for key, value in env.items():
        if not isinstance(key, str) or not key or "=" in key or "\0" in key:
            raise ValueError("env keys must be nonempty environment variable names")
        if not isinstance(value, str) or "\0" in value:
            raise ValueError("env values must be strings without NUL characters")
        validated[key] = value
    return validated


def _copy_directory(
    source: Path,
    destination: Path,
    *,
    ignore: Callable[[str, list[str]], Iterable[str]] | None = None,
) -> None:
    if not source.is_dir():
        raise ValueError(f"Backend source directory does not exist: {source}")
    # The caller chose the root path, which may already be resolved. Inside the
    # tree, reject symlinks and special files rather than uploading their targets.
    for root, directories, filenames in os.walk(source, followlinks=False):
        for name in (*directories, *filenames):
            path = Path(root) / name
            if path.is_symlink() or (not path.is_dir() and not path.is_file()):
                raise ValueError(
                    f"Backend sources must contain regular files and directories: {path}"
                )
    shutil.copytree(source, destination, dirs_exist_ok=True, symlinks=True, ignore=ignore)


def require_portable_tools(tools: ToolConfig | None) -> None:
    """Reject application objects before staging sources or provisioning a backend."""
    if tools is not None:
        if not isinstance(tools, ToolConfig):
            raise TypeError("tools must be a ToolConfig or None")
        if tools.local_only:
            raise ValueError(
                "Executor-hosted tools require ToolConfig.directory() or ToolConfig.factory(), "
                "not ToolConfig.local()"
            )


def stage_runtime_sources(library: Path) -> None:
    """Copy Marionette's own Python package for guest-side bootstrap and execution."""
    source = Path(__file__).resolve().parents[1]
    _copy_directory(
        source,
        library / "marionette",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )


def stage_session_sources(
    target: Path,
    workspace: Path | str | None,
    tools: ToolConfig | None,
) -> None:
    """Copy caller-selected workspace files and portable tool definition directories."""
    require_portable_tools(tools)
    if workspace is not None:
        _copy_directory(Path(workspace), target / "workspace")
    (target / "workspace").mkdir(parents=True, exist_ok=True)
    if tools is not None:
        for index, path in enumerate(tools.directories):
            _copy_directory(path, target / "tool-definitions" / str(index))


def stage_host_sources(
    target: Path,
    library: Path,
    cache: Path | None,
    workspace: Path | str | None,
    tools: ToolConfig | None,
) -> None:
    require_portable_tools(tools)
    stage_runtime_sources(library)
    if cache is not None:
        # Copy-only cache inputs: no guest-modified executable data returns to the
        # application cache, and no SQLite/native compilation caches cross platforms.
        shutil.copytree(cache / "deno" / "npm", target / "deno-cache" / "npm")
        shutil.copytree(
            cache / "deno" / "marionette-runtime", target / "deno-cache" / "marionette-runtime"
        )
    stage_session_sources(target, workspace, tools)


def tool_host_config(
    root: str,
    *,
    sandbox: Sandbox,
    startup_timeout: float,
    tools: ToolConfig | None,
    env: Mapping[str, str],
) -> dict[str, Any]:
    """Describe native tools and the separately restricted Deno worker."""
    require_portable_tools(tools)
    guest = PurePosixPath(root)
    return {
        "deno_executable": str(guest / "bin" / "deno"),
        "deno_dir": str(guest / "deno-cache"),
        "sandbox": asdict(sandbox),
        "startup_timeout": startup_timeout,
        "tools": [
            str(guest / "tool-definitions" / str(index)) for index in range(len(tools.directories))
        ]
        if tools is not None
        else [],
        "tool_factory": tools.factory_name if tools is not None else None,
        "env": dict(env),
    }


def bootstrap_config(
    root: str,
    *,
    timeout: float,
    setup_commands: tuple[tuple[str, ...], ...] = (),
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Configure guest-side provisioning without an application-local Deno."""
    return {
        "root": str(PurePosixPath(root)),
        "timeout": timeout,
        "packages": list(host_packages()),
        "deno_version": DENO_VERSION,
        "deno_archives": dict(_DENO_ARCHIVES),
        "setup_commands": [list(command) for command in setup_commands],
        "env": dict(env) if env is not None else {},
    }
