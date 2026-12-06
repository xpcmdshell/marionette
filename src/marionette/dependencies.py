from __future__ import annotations

import builtins
import hashlib
import json
import re
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

_VALID_PACKAGE_PATTERN = re.compile(
    r"^[a-zA-Z0-9]"
    r"[a-zA-Z0-9._-]*"
    r"(?:\[[a-zA-Z0-9,._-]+\])?"
    r"(?:[<>=!~][a-zA-Z0-9.*,<>=!~ ]+)?$"
)
_BLOCKED_CHARACTERS = frozenset({"@", ";", "(", ")"})
_SHELL_METACHARACTERS = re.compile(r"[;|&`$()]")


class RuntimeDependenciesDisabledError(Exception):
    pass


@runtime_checkable
class DependencyStore(Protocol):
    def list(self) -> builtins.list[str]: ...

    def add(self, package: str) -> str: ...

    def remove(self, package: str) -> bool: ...

    def clear(self) -> None: ...

    def hash(self) -> str: ...


class MemoryDependencyStore:
    def __init__(self, packages: builtins.list[str] | tuple[str, ...] = ()) -> None:
        self._packages: set[str] = set()
        for package in packages:
            self.add(package)

    def list(self) -> builtins.list[str]:
        return sorted(self._packages)

    def add(self, package: str) -> str:
        normalized = _normalize_package_spec(package)
        base_name = _package_base_name(normalized)
        self._packages = {
            existing for existing in self._packages if _package_base_name(existing) != base_name
        }
        self._packages.add(normalized)
        return normalized

    def remove(self, package: str) -> bool:
        if not package or not package.strip():
            return False
        base_name = _package_base_name(package)
        before = len(self._packages)
        self._packages = {
            existing for existing in self._packages if _package_base_name(existing) != base_name
        }
        return len(self._packages) != before

    def clear(self) -> None:
        self._packages.clear()

    def hash(self) -> str:
        return _hash_packages(self.list())

    def metadata(self) -> dict[str, Any]:
        packages = self.list()
        return _dependency_metadata(packages)


class FileDependencyStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path).resolve()
        self.path.mkdir(parents=True, exist_ok=True)
        self.requirements_path = self.path / "requirements.txt"
        self.metadata_path = self.path / "requirements.lock.json"

    def list(self) -> builtins.list[str]:
        return sorted(self._read())

    def add(self, package: str) -> str:
        normalized = _normalize_package_spec(package)
        base_name = _package_base_name(normalized)
        packages = {
            existing for existing in self._read() if _package_base_name(existing) != base_name
        }
        packages.add(normalized)
        self._write(packages)
        return normalized

    def remove(self, package: str) -> bool:
        if not package or not package.strip():
            return False
        base_name = _package_base_name(package)
        packages = self._read()
        updated = {existing for existing in packages if _package_base_name(existing) != base_name}
        if updated == packages:
            return False
        self._write(updated)
        return True

    def clear(self) -> None:
        self._write(set())

    def hash(self) -> str:
        return _hash_packages(self.list())

    def metadata(self) -> dict[str, Any]:
        current = _dependency_metadata(self.list())
        if self.metadata_path.exists():
            persisted = dict(json.loads(self.metadata_path.read_text()))
            if persisted == current:
                return persisted
        self.metadata_path.write_text(json.dumps(current, sort_keys=True, indent=2) + "\n")
        return current

    def _read(self) -> set[str]:
        if not self.requirements_path.exists():
            return set()
        packages: set[str] = set()
        for line in self.requirements_path.read_text().splitlines():
            stripped = line.strip()
            if stripped and not stripped.startswith("#"):
                packages.add(stripped)
        return packages

    def _write(self, packages: set[str]) -> None:
        sorted_packages = sorted(packages)
        content = "".join(f"{package}\n" for package in sorted_packages)
        self.requirements_path.write_text(content)
        self.metadata_path.write_text(
            json.dumps(_dependency_metadata(sorted_packages), sort_keys=True, indent=2) + "\n"
        )


class DependencyManager:
    def __init__(
        self,
        *,
        store: DependencyStore | None = None,
        allow_runtime: bool = False,
    ) -> None:
        self.store = store or MemoryDependencyStore()
        self.allow_runtime = allow_runtime

    def list(self) -> builtins.list[str]:
        return self.store.list()

    def add(self, package: str) -> str:
        if not self.allow_runtime:
            raise RuntimeDependenciesDisabledError(
                "Runtime dependency installation is disabled. "
                "Dependencies must be pre-configured before session start."
            )
        return self.store.add(package)

    def remove(self, package: str) -> bool:
        if not self.allow_runtime:
            raise RuntimeDependenciesDisabledError(
                "Runtime dependency modification is disabled. "
                "Dependencies must be pre-configured before session start."
            )
        return self.store.remove(package)

    def clear(self) -> None:
        if not self.allow_runtime:
            raise RuntimeDependenciesDisabledError(
                "Runtime dependency modification is disabled. "
                "Dependencies must be pre-configured before session start."
            )
        self.store.clear()

    def status(self) -> dict[str, Any]:
        packages = self.list()
        metadata_fn = getattr(self.store, "metadata", None)
        metadata = metadata_fn() if callable(metadata_fn) else _dependency_metadata(packages)
        return {
            "packages": packages,
            "hash": _hash_packages(packages),
            "runtime_mutation": "enabled" if self.allow_runtime else "disabled",
            "store": type(self.store).__name__,
            "metadata": metadata,
        }


def _normalize_package_spec(package: str) -> str:
    spec = package.strip()
    _validate_package_spec(spec)
    split = re.search(r"[\[<>=!~]", spec)
    index = split.start() if split else len(spec)
    return spec[:index].lower().replace("_", "-") + spec[index:]


def _package_base_name(package: str) -> str:
    normalized = package.strip().lower().replace("_", "-")
    return re.split(r"[\[<>=!~]", normalized, maxsplit=1)[0]


def _validate_package_spec(package: str) -> None:
    if not package:
        raise ValueError("Invalid package: empty or whitespace-only")
    if package.startswith("-"):
        raise ValueError(f"Invalid package: command-line options are not allowed: {package}")
    if "\n" in package or "\r" in package or "\x00" in package:
        raise ValueError("Invalid package: contains control characters")
    if len(package) > 256:
        raise ValueError("Invalid package: name too long (max 256 characters)")
    for character in _BLOCKED_CHARACTERS:
        if character in package:
            raise ValueError(f"Invalid package: contains blocked character '{character}'")
    if _SHELL_METACHARACTERS.search(package):
        raise ValueError(f"Invalid package: contains shell metacharacters: {package}")
    if not _VALID_PACKAGE_PATTERN.match(package):
        raise ValueError(f"Invalid package: {package}")


def _hash_packages(packages: list[str]) -> str:
    return hashlib.sha256("\n".join(sorted(packages)).encode()).hexdigest()


def _dependency_metadata(packages: list[str]) -> dict[str, Any]:
    sorted_packages = sorted(packages)
    return {"version": 1, "packages": sorted_packages, "hash": _hash_packages(sorted_packages)}
