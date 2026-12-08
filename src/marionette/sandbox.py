from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Literal

_RESERVED_MOUNT_ROOTS = frozenset({"/", "/lib", "/dev", "/proc", "/sys", "/marionette"})


def _normalize_paths(paths: Sequence[Path | str], *, field_name: str) -> tuple[str, ...]:
    if isinstance(paths, (str, bytes, Path)) or not isinstance(paths, Sequence):
        raise TypeError(f"{field_name} must be a sequence of directory paths")
    normalized: list[str] = []
    for item in paths:
        if not isinstance(item, (str, Path)) or not str(item).strip():
            raise ValueError(f"{field_name} entries must be non-empty paths")
        raw = str(item)
        posix_norm = str(PurePosixPath(raw))
        if posix_norm in _RESERVED_MOUNT_ROOTS or posix_norm.startswith("/marionette/"):
            raise ValueError(f"{field_name} cannot mount reserved path: {raw!r}")
        if raw not in normalized:
            normalized.append(raw)
    return tuple(normalized)


@dataclass(frozen=True, slots=True)
class Sandbox:
    """Configure script filesystem sharing and Deno permissions.

    ``vfs`` keeps Python files private and restricts native filesystem access,
    with optional scoped ``read_paths`` (read-only) and ``write_paths``
    (read-write) directory mounts enforced by Deno.
    ``real`` shares ordinary execution-host directories with native tools.
    """

    fs: Literal["vfs", "real"] = "vfs"
    network: str = "deny"
    commands: str = "deny"
    read_paths: tuple[str, ...] | Sequence[Path | str] = ()
    write_paths: tuple[str, ...] | Sequence[Path | str] = ()

    def __post_init__(self) -> None:
        if self.fs not in ("vfs", "real"):
            raise ValueError("fs must be 'vfs' or 'real'")
        read_paths = _normalize_paths(self.read_paths, field_name="read_paths")
        write_paths = _normalize_paths(self.write_paths, field_name="write_paths")
        if self.fs == "real" and (read_paths or write_paths):
            raise ValueError(
                "read_paths and write_paths require fs='vfs'; fs='real' already exposes the execution host"
            )
        object.__setattr__(self, "read_paths", read_paths)
        object.__setattr__(self, "write_paths", write_paths)

    @classmethod
    def locked(cls) -> Sandbox:
        return cls(fs="vfs", network="deny", commands="deny")

    @classmethod
    def open(cls) -> Sandbox:
        return cls(fs="real", network="allow", commands="allow")
