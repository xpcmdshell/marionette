from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Sandbox:
    files: str = "deny"
    network: str = "deny"
    commands: str = "deny"

    @classmethod
    def locked(cls) -> Sandbox:
        return cls(files="deny", network="deny", commands="deny")

    @classmethod
    def open(cls) -> Sandbox:
        return cls(files="allow", network="allow", commands="allow")
