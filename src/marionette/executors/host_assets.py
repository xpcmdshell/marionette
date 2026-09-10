"""Prepare private copies of the native tool host and existing Deno runtime."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import urllib.request
import zipfile
from importlib.metadata import version
from pathlib import Path

import uv

from marionette.executors.deno import _prepare_runtime
from marionette.executors.local import _run_checked
from marionette.executors.python_env import WORKER_PACKAGES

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


async def prepare_host_packages(target: Path, python_version: str, python_platform: str) -> None:
    # These are the application's native host dependencies, not packages granted
    # to Pyodide scripts. Resolve Linux wheels using the installed host versions.
    packages = (
        *WORKER_PACKAGES,
        *(
            f"{name}=={version(name)}"
            for name in ("httpx", "mcp", "PyYAML", "starlette", "uvicorn", "websockets")
        ),
    )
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
        *packages,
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


def _copy_directory(source: Path, destination: Path) -> None:
    if not source.is_dir():
        raise ValueError(f"Backend source directory does not exist: {source}")
    # A source upload is not permission to follow links into unrelated host files.
    # Reject links rather than silently uploading their targets or truncating input.
    for root, directories, filenames in os.walk(source, followlinks=False):
        for name in (*directories, *filenames):
            path = Path(root) / name
            if path.is_symlink() or (not path.is_dir() and not path.is_file()):
                raise ValueError(
                    f"Backend sources must contain regular files and directories: {path}"
                )
    shutil.copytree(source, destination, dirs_exist_ok=True, symlinks=True)


def stage_host_sources(
    target: Path,
    library: Path,
    cache: Path,
    workspace: Path | None,
    tools: tuple[Path, ...],
) -> None:
    source = Path(__file__).resolve().parents[1]
    shutil.copytree(
        source,
        library / "marionette",
        dirs_exist_ok=True,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )
    # Copy-only cache inputs: no guest-modified executable data returns to the
    # application cache, and no SQLite/native compilation caches cross platforms.
    shutil.copytree(cache / "deno" / "npm", target / "deno-cache" / "npm")
    shutil.copytree(
        cache / "deno" / "marionette-runtime", target / "deno-cache" / "marionette-runtime"
    )
    if workspace is not None:
        _copy_directory(workspace, target / "workspace")
    (target / "workspace").mkdir(exist_ok=True)
    for index, path in enumerate(tools):
        _copy_directory(path, target / "tool-definitions" / str(index))
