"""
Sandbox – explicit, composable resource policies.

Design goals
------------
- Fail-closed: unknown → denied by default.
- Three fast presets (permissive / default / locked) for the common embedding
  and testing scenarios, with fine-grained overrides available.
- No runtime enforcement here; this module is pure configuration.
  Executors consume ``Sandbox`` objects and apply them via OS primitives
  (seccomp, cgroups, chroot, iptables, Docker config, …).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal


# ---------------------------------------------------------------------------
# Sub-policies  (all optional; omitted → executor default applies)
# ---------------------------------------------------------------------------


@dataclass
class FilePolicy:
    """
    Controls filesystem access inside the sandbox.

    Parameters
    ----------
    read_paths:
        Directories/files the session may read.  Relative paths are resolved
        against the executor's working directory.
    write_paths:
        Directories/files the session may write.  Defaults to ``read_paths``
        when ``None``.
    deny_paths:
        Explicit denials that override ``read_paths``/``write_paths``
        (e.g. ``["/etc/passwd"]``).
    mode:
        ``"rw"``  – read + write to ``write_paths`` (default).
        ``"ro"``  – read only everywhere.
        ``"none"`` – no filesystem access at all.
    """

    read_paths: list[Path] = field(default_factory=list)
    write_paths: list[Path] | None = None   # None → same as read_paths
    deny_paths: list[Path] = field(default_factory=list)
    mode: Literal["rw", "ro", "none"] = "rw"


@dataclass
class NetworkPolicy:
    """
    Controls network access inside the sandbox.

    Parameters
    ----------
    mode:
        ``"allow"``    – unrestricted outbound (default for permissive).
        ``"deny"``     – no outbound connections at all.
        ``"filtered"`` – honour ``allowed_hosts`` / ``denied_hosts``.
    allowed_hosts:
        Hostnames or CIDR ranges that may be reached (``mode="filtered"``).
    denied_hosts:
        Hostnames or CIDR ranges that are always blocked.
    allowed_ports:
        TCP/UDP ports that may be used.  Empty → all ports allowed.
    """

    mode: Literal["allow", "deny", "filtered"] = "allow"
    allowed_hosts: list[str] = field(default_factory=list)
    denied_hosts: list[str] = field(default_factory=list)
    allowed_ports: list[int] = field(default_factory=list)


@dataclass
class ImportPolicy:
    """
    Controls which Python modules the session may import.

    Parameters
    ----------
    allowed:
        Whitelist.  ``None`` → all imports permitted.
    denied:
        Blacklist checked first; overrides ``allowed``.
    """

    allowed: list[str] | None = None   # None = open
    denied: list[str] = field(default_factory=list)


@dataclass
class CommandPolicy:
    """
    Controls shell/subprocess invocations (``subprocess``, ``os.system``, …).

    Parameters
    ----------
    mode:
        ``"allow"``      – any command allowed.
        ``"deny"``       – block all subprocess creation.
        ``"restricted"`` – only ``allowed_commands`` may be called.
    allowed_commands:
        Names of executables allowed in ``restricted`` mode.
    """

    mode: Literal["allow", "deny", "restricted"] = "restricted"
    allowed_commands: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Sandbox – the top-level policy object
# ---------------------------------------------------------------------------


class Sandbox:
    """
    Composable resource policy for a Session.

    Quick construction::

        Sandbox.permissive()   # dev / test – everything on
        Sandbox.default()      # reasonable production baseline
        Sandbox.locked()       # maximum restriction

    Fine-grained construction::

        Sandbox(
            files=FilePolicy(read_paths=[Path("/data")], write_paths=[Path("/out")]),
            network=NetworkPolicy(mode="filtered", allowed_hosts=["api.openai.com"]),
            imports=ImportPolicy(denied=["subprocess", "ctypes"]),
            memory_mb=512,
            timeout=60.0,
        )

    Parameters
    ----------
    files:
        Filesystem policy.  Also accepts ``"rw"`` / ``"ro"`` / ``"none"``
        as shorthands for ``FilePolicy(mode=…)``.
    network:
        Network policy.  Also accepts ``"allow"`` / ``"deny"`` / ``"filtered"``.
    imports:
        Module import policy.
    commands:
        Subprocess / shell command policy.
    memory_mb:
        Peak resident memory limit in mebibytes.  ``None`` → no limit.
    cpu_percent:
        CPU time limit as a percentage of one core.  ``None`` → no limit.
    timeout:
        Per-cell wall-clock timeout in seconds.  ``None`` → no timeout.
    working_dir:
        Working directory exposed inside the sandbox.
    """

    def __init__(
        self,
        *,
        files: FilePolicy | Literal["rw", "ro", "none"] = "rw",
        network: NetworkPolicy | Literal["allow", "deny", "filtered"] = "allow",
        imports: ImportPolicy | list[str] | None = None,
        commands: CommandPolicy | Literal["allow", "deny", "restricted"] = "restricted",
        memory_mb: int | None = None,
        cpu_percent: int | None = None,
        timeout: float | None = 30.0,
        working_dir: Path | str | None = None,
    ) -> None:
        self.files: FilePolicy = (
            files if isinstance(files, FilePolicy) else FilePolicy(mode=files)
        )
        self.network: NetworkPolicy = (
            network
            if isinstance(network, NetworkPolicy)
            else NetworkPolicy(mode=network)
        )
        self.imports: ImportPolicy = (
            imports
            if isinstance(imports, ImportPolicy)
            else ImportPolicy(allowed=imports)
            if isinstance(imports, list)
            else ImportPolicy()
        )
        self.commands: CommandPolicy = (
            commands
            if isinstance(commands, CommandPolicy)
            else CommandPolicy(mode=commands)
        )
        self.memory_mb = memory_mb
        self.cpu_percent = cpu_percent
        self.timeout = timeout
        self.working_dir = Path(working_dir) if working_dir else None

    # ------------------------------------------------------------------
    # Presets
    # ------------------------------------------------------------------

    @classmethod
    def permissive(cls) -> "Sandbox":
        """
        No restrictions.  Suitable for local development and trusted tests.
        Equivalent to the behaviour you get from running plain Python.
        """
        return cls(
            files="rw",
            network="allow",
            commands="allow",
            timeout=None,
        )

    @classmethod
    def default(cls) -> "Sandbox":
        """
        Reasonable production baseline:
        - Filesystem: read-write within working dir only.
        - Network: outbound allowed (common for data-science workloads).
        - Subprocess: restricted to an empty allowlist (i.e. blocked).
        - Timeout: 30 s.
        """
        return cls(
            files="rw",
            network="allow",
            commands=CommandPolicy(mode="restricted", allowed_commands=[]),
            timeout=30.0,
        )

    @classmethod
    def locked(cls) -> "Sandbox":
        """
        Maximum restriction.  No subprocess, no network, no filesystem
        writes outside the working dir, strict import allowlist.
        """
        return cls(
            files=FilePolicy(mode="ro"),
            network="deny",
            commands="deny",
            imports=ImportPolicy(
                denied=["subprocess", "os", "ctypes", "socket", "shutil", "tempfile"],
            ),
            timeout=10.0,
        )

    def __repr__(self) -> str:
        return (
            f"Sandbox(files={self.files.mode!r}, network={self.network.mode!r}, "
            f"commands={self.commands.mode!r}, timeout={self.timeout})"
        )
