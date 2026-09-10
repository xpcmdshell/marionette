from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class Sandbox:
    """Configure script filesystem sharing and Deno permissions.

    ``vfs`` keeps Python files private and restricts native filesystem access.
    ``real`` shares ordinary execution-host directories with native tools.
    """

    fs: Literal["vfs", "real"] = "vfs"
    network: str = "deny"
    commands: str = "deny"

    def __post_init__(self) -> None:
        if self.fs not in ("vfs", "real"):
            raise ValueError("fs must be 'vfs' or 'real'")

    @classmethod
    def locked(cls) -> Sandbox:
        return cls(fs="vfs", network="deny", commands="deny")

    @classmethod
    def open(cls) -> Sandbox:
        return cls(fs="real", network="allow", commands="allow")
