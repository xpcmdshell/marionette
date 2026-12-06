"""Subprocess cleanup shared by host executors and standalone worker transports."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
from typing import Any


async def _finish_cleanup(task: asyncio.Task[Any]) -> None:
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    task.result()
    if cancelled:
        raise asyncio.CancelledError


async def _terminate_process(
    process: asyncio.subprocess.Process,
    *,
    grace: float = 0.75,
    process_group: int | None = None,
) -> None:
    """Terminate a process tree with bounded escalation and reap its leader."""

    if process_group is None and os.name != "nt":
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            process_group = os.getpgid(process.pid)
    if process.returncode is not None:
        if process_group is not None:
            with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                os.killpg(process_group, signal.SIGKILL)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(process.wait(), timeout=grace)
        return

    if process_group is not None:
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(process_group, signal.SIGTERM)
    else:
        with contextlib.suppress(ProcessLookupError):
            process.terminate()
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(process.wait(), timeout=grace)

    # The leader can exit while a child ignores SIGTERM.  Escalate the saved
    # process group even after wait() reports the leader as reaped.
    if process_group is not None:
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(process_group, signal.SIGKILL)
    elif process.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
    with contextlib.suppress(Exception):
        await asyncio.wait_for(process.wait(), timeout=grace)
