"""Shared executor and sandbox CLI options, validation, and builders."""

from __future__ import annotations

import argparse
import math
import os
from pathlib import Path
from typing import Any

from marionette.executors.deno import Pyodide
from marionette.sandbox import Sandbox

LOCAL_STARTUP_TIMEOUT = 30.0
PYODIDE_STARTUP_TIMEOUT = 120.0
MICROSANDBOX_STARTUP_TIMEOUT = 120.0


def add_executor_options(parser: argparse.ArgumentParser) -> None:
    """Register Deno, sandbox, and Microsandbox options shared across server CLIs."""
    parser.add_argument(
        "--startup-timeout",
        type=float,
        help=(
            f"Executor startup deadline in seconds; defaults to {LOCAL_STARTUP_TIMEOUT:g} (local) "
            f"or {PYODIDE_STARTUP_TIMEOUT:g} (pyodide and microsandbox)."
        ),
    )
    parser.add_argument(
        "--deno-executable",
        help="Host Deno binary for Pyodide or Microsandbox; defaults to 'deno'.",
    )
    parser.add_argument(
        "--deno-dir", type=Path, help="Host Deno cache directory for Pyodide or Microsandbox."
    )
    parser.add_argument(
        "--sandbox-fs",
        choices=("vfs", "real"),
        help=(
            "Pyodide filesystem: private vfs (default) or real paths shared with native tools. "
            "Real exposes the local host for Pyodide, only the VM for Microsandbox."
        ),
    )
    parser.add_argument(
        "--sandbox-network",
        choices=("deny", "deps-only", "allow"),
        help="Deno script network access; defaults to deny. Use deps-only for package downloads.",
    )
    parser.add_argument(
        "--sandbox-commands",
        choices=("deny", "allow"),
        help=(
            "Deno script subprocess access; defaults to deny. "
            "Explicit tools are not restricted by this flag."
        ),
    )
    parser.add_argument(
        "--microsandbox-image",
        help="Microsandbox guest image; defaults to 'python:3.13-slim'.",
    )
    parser.add_argument(
        "--microsandbox-cpus",
        type=int,
        help="Positive virtual CPU count for the Microsandbox guest; defaults to 1.",
    )
    parser.add_argument(
        "--microsandbox-memory-mb",
        type=int,
        help="Positive guest memory allocation in MiB for Microsandbox; defaults to 1024.",
    )
    parser.add_argument(
        "--microsandbox-network",
        choices=("public", "none"),
        help="Microsandbox guest network policy; defaults to 'public'.",
    )
    parser.add_argument(
        "--microsandbox-workspace",
        type=Path,
        help="Source directory copied to each microVM's private tool workspace.",
    )
    parser.add_argument(
        "--microsandbox-env",
        action="append",
        metavar="NAME",
        help="Copy this named environment variable into each microVM. May be repeated.",
    )


def validate_startup_timeout(value: float | None, error_cls: type[ValueError]) -> None:
    if value is not None and (not math.isfinite(value) or value <= 0):
        raise error_cls("--startup-timeout must be a finite positive number of seconds")


def validate_executor_options(
    args: argparse.Namespace,
    *,
    local_flags: bool,
    local_flag_names: str,
    error_cls: type[ValueError],
) -> None:
    """Validate executor-specific flag combinations and resource bounds."""
    if args.tool_factory is not None and args.tools:
        raise error_cls("--tool-factory and --tools are mutually exclusive")
    deno_flags = args.deno_executable is not None or args.deno_dir is not None
    sandbox_flags = any(
        value is not None
        for value in (args.sandbox_fs, args.sandbox_network, args.sandbox_commands)
    )
    microsandbox_flags = any(
        value is not None
        for value in (
            args.microsandbox_image,
            args.microsandbox_cpus,
            args.microsandbox_memory_mb,
            args.microsandbox_network,
            args.microsandbox_workspace,
            args.microsandbox_env,
        )
    )
    if args.executor == "pyodide" and local_flags:
        raise error_cls(
            f"{local_flag_names} configure the local Python executor and cannot be combined with "
            "--executor pyodide"
        )
    if args.executor == "local" and deno_flags:
        raise error_cls(
            "--deno-executable and --deno-dir require --executor pyodide or microsandbox"
        )
    if args.executor == "local" and sandbox_flags:
        raise error_cls("--sandbox-* options require --executor pyodide or microsandbox")
    if args.executor != "microsandbox" and microsandbox_flags:
        raise error_cls("--microsandbox-* options require --executor microsandbox")
    if args.executor == "microsandbox":
        if local_flags:
            raise error_cls(
                f"{local_flag_names} configure the local Python executor and cannot be combined "
                "with --executor microsandbox"
            )
        if args.microsandbox_cpus is not None and args.microsandbox_cpus <= 0:
            raise error_cls("--microsandbox-cpus must be a positive integer")
        if args.microsandbox_memory_mb is not None and args.microsandbox_memory_mb <= 0:
            raise error_cls("--microsandbox-memory-mb must be a positive integer")
        for name in args.microsandbox_env or ():
            if name not in os.environ:
                raise error_cls(f"Guest environment variable is not set: {name}")


def build_sandbox(args: argparse.Namespace) -> Sandbox:
    return Sandbox(
        fs=args.sandbox_fs or "vfs",
        network=args.sandbox_network or "deny",
        commands=args.sandbox_commands or "deny",
    )


def build_pyodide_executor(args: argparse.Namespace) -> Pyodide:
    return Pyodide(
        deno_executable=args.deno_executable or "deno",
        deno_dir=args.deno_dir,
        sandbox=build_sandbox(args),
        startup_timeout=(
            PYODIDE_STARTUP_TIMEOUT if args.startup_timeout is None else args.startup_timeout
        ),
    )


def build_microsandbox_executor(args: argparse.Namespace) -> Any:
    from marionette.executors.microsandbox import MicrosandboxPython

    return MicrosandboxPython(
        image=args.microsandbox_image or "python:3.13-slim",
        cpus=1 if args.microsandbox_cpus is None else args.microsandbox_cpus,
        memory_mb=1024 if args.microsandbox_memory_mb is None else args.microsandbox_memory_mb,
        network=args.microsandbox_network or "public",
        sandbox=build_sandbox(args),
        workspace=args.microsandbox_workspace,
        env={name: os.environ[name] for name in args.microsandbox_env or ()},
        deno_executable=args.deno_executable or "deno",
        deno_dir=args.deno_dir,
        startup_timeout=(
            MICROSANDBOX_STARTUP_TIMEOUT if args.startup_timeout is None else args.startup_timeout
        ),
    )
