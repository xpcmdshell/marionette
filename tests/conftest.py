from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

import pytest

from marionette import Executor, LocalPython, Pyodide
from marionette.executors.deno import _prepare_runtime


def _prepare_shared_deno_cache(cache_dir: Path) -> None:
    """Populate the shared Deno/Pyodide cache once safely across pytest-xdist workers."""
    marker = cache_dir / ".marionette-prepared"
    if marker.exists():
        return
    cache_dir.parent.mkdir(parents=True, exist_ok=True)
    lock_path = cache_dir.parent / f".{cache_dir.name}.lock"
    deno_executable = os.environ.get("MARIONETTE_DENO", "deno")
    if shutil.which(deno_executable) is None and not Path(deno_executable).exists():
        cache_dir.mkdir(parents=True, exist_ok=True)
        return

    deadline = time.monotonic() + 180.0
    fd: int | None = None
    while fd is None:
        if marker.exists():
            return
        try:
            fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Timed out waiting for shared Deno cache lock: {lock_path}"
                ) from None
            time.sleep(0.1)
    try:
        os.close(fd)
        fd = None
        if not marker.exists():
            cache_dir.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(prefix="marionette-prep-") as scratch:
                asyncio.run(_prepare_runtime(deno_executable, cache_dir, Path(scratch), 120.0))
            marker.write_text("ok\n", encoding="utf-8")
    finally:
        if fd is not None:
            os.close(fd)
        lock_path.unlink(missing_ok=True)


@pytest.fixture(scope="session")
def deno_cache_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Share one prepared Deno/Pyodide runtime cache across workers without touching user state."""
    override = os.environ.get("MARIONETTE_TEST_DENO_CACHE")
    if override:
        cache_dir = Path(override).expanduser().resolve()
    elif os.environ.get("PYTEST_XDIST_WORKER"):
        # Under pytest-xdist, all workers share the parent of their per-worker basetemp.
        cache_dir = tmp_path_factory.getbasetemp().parent / "marionette-deno-cache"
    else:
        cache_dir = tmp_path_factory.mktemp("marionette-deno-cache")
    _prepare_shared_deno_cache(cache_dir)
    return cache_dir


@pytest.fixture(params=["local", "pyodide"])
def interpreter_executor(
    request: pytest.FixtureRequest, tmp_path: Path, deno_cache_dir: Path
) -> Executor:
    if request.param == "local":
        return LocalPython(workdir=tmp_path / "work", python=sys.executable)
    return Pyodide(
        deno_executable=os.environ.get("MARIONETTE_DENO", "deno"),
        deno_dir=deno_cache_dir,
    )
