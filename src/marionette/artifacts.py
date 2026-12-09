from __future__ import annotations

import builtins
import json
import os
import tempfile
import time
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

_RESERVED_ARTIFACT_FILES = frozenset({".artifacts.json", ".artifacts.lock"})


@contextmanager
def _artifact_file_lock(path: Path, *, timeout: float = 10.0) -> Generator[None]:
    deadline = time.monotonic() + timeout
    descriptor: int | None = None
    while descriptor is None:
        try:
            descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Timed out waiting for artifact store lock: {path}") from None
            time.sleep(0.01)
    try:
        os.close(descriptor)
        descriptor = None
        yield
    finally:
        if descriptor is not None:
            os.close(descriptor)
        path.unlink(missing_ok=True)


@dataclass(frozen=True, slots=True)
class Artifact:
    name: str
    path: str
    description: str = ""
    created_at: str = ""
    metadata: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "path": self.path,
            "description": self.description,
            "created_at": self.created_at,
            "metadata": self.metadata or {},
        }


@runtime_checkable
class ArtifactStore(Protocol):
    def save(
        self,
        name: str,
        data: Any,
        *,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...

    def load(self, name: str) -> Any: ...

    def exists(self, name: str) -> bool: ...

    def get(self, name: str) -> dict[str, Any] | None: ...

    def list(self) -> builtins.list[dict[str, Any]]: ...

    def delete(self, name: str) -> None: ...


class FileArtifactStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path).resolve()
        self.path.mkdir(parents=True, exist_ok=True)
        self._index_path = self.path / ".artifacts.json"
        self._lock_path = self.path / ".artifacts.lock"

    def save(
        self,
        name: str,
        data: Any,
        *,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with _artifact_file_lock(self._lock_path):
            artifact_path = self._safe_path(name)
            artifact_path.parent.mkdir(parents=True, exist_ok=True)
            data_type = self._write_data(artifact_path, data)
            return self._track(
                name,
                description=description,
                metadata={**(metadata or {}), "_data_type": data_type},
            )

    def load(self, name: str) -> Any:
        artifact_path = self._safe_path(name)
        index = self._load_index()
        if name not in index or not artifact_path.exists():
            raise FileNotFoundError(f"Artifact not found: {name}")
        data_type = index[name].get("metadata", {}).get("_data_type")
        if data_type == "json" or name.endswith(".json"):
            return json.loads(artifact_path.read_text())
        if data_type == "bytes":
            return artifact_path.read_bytes()
        return artifact_path.read_text()

    def exists(self, name: str) -> bool:
        try:
            artifact_path = self._safe_path(name)
        except ValueError:
            return False
        return name in self._load_index() and artifact_path.exists()

    def get(self, name: str) -> dict[str, Any] | None:
        try:
            artifact_path = self._safe_path(name)
        except ValueError:
            return None
        index = self._load_index()
        if name not in index or not artifact_path.exists():
            return None
        return Artifact(name=name, path=name, **index[name]).to_dict()

    def list(self) -> builtins.list[dict[str, Any]]:
        index = self._load_index()
        items: list[dict[str, Any]] = []
        for name, entry in index.items():
            try:
                artifact_path = self._safe_path(name)
            except ValueError:
                continue
            if artifact_path.exists():
                items.append(Artifact(name=name, path=name, **entry).to_dict())
        return items

    def delete(self, name: str) -> None:
        with _artifact_file_lock(self._lock_path):
            artifact_path = self._safe_path(name)
            if artifact_path.exists():
                artifact_path.unlink()
            index = self._load_index()
            index.pop(name, None)
            self._save_index(index)

    def _safe_path(self, name: str) -> Path:
        if not isinstance(name, str) or not name or "\x00" in name:
            raise ValueError(f"Invalid artifact name: {name!r}")
        if name.startswith(("/", "\\")) or "\\" in name:
            raise ValueError(f"Artifact path escapes storage root: {name!r}")
        parts = name.split("/")
        if any(part in {"", ".", ".."} for part in parts):
            raise ValueError(f"Artifact path escapes storage root: {name!r}")
        top = parts[0].lower()
        if top in _RESERVED_ARTIFACT_FILES or (
            top.startswith(".artifacts-") and top.endswith(".tmp")
        ):
            raise ValueError(f"Artifact name is reserved for store metadata: {name!r}")
        current = self.path
        for part in parts:
            current = current / part
            if current.is_symlink():
                raise ValueError(f"Artifact path must not traverse a symlink: {name!r}")
        resolved = current.resolve()
        if (
            not resolved.is_relative_to(self.path)
            or resolved == self.path
            or resolved in {self._index_path, self._lock_path}
        ):
            raise ValueError(f"Artifact path escapes storage root: {name!r}")
        return resolved

    def _write_data(self, artifact_path: Path, data: Any) -> str:
        if isinstance(data, bytes):
            artifact_path.write_bytes(data)
            return "bytes"
        if isinstance(data, dict | list):
            artifact_path.write_text(json.dumps(data, indent=2))
            return "json"
        artifact_path.write_text(str(data))
        return "text"

    def _track(self, name: str, *, description: str, metadata: dict[str, Any]) -> dict[str, Any]:
        index = self._load_index()
        created_at = datetime.now(UTC).isoformat()
        index[name] = {"description": description, "created_at": created_at, "metadata": metadata}
        self._save_index(index)
        return Artifact(
            name=name,
            path=name,
            description=description,
            created_at=created_at,
            metadata={key: value for key, value in metadata.items() if not key.startswith("_")},
        ).to_dict()

    def _load_index(self) -> dict[str, Any]:
        if not self._index_path.exists():
            return {}
        return json.loads(self._index_path.read_text())

    def _save_index(self, index: dict[str, Any]) -> None:
        payload = json.dumps(index, indent=2)
        fd, temp_name = tempfile.mkstemp(dir=self.path, prefix=".artifacts-", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(payload)
            os.replace(temp_name, self._index_path)
        except BaseException:
            if os.path.exists(temp_name):
                os.unlink(temp_name)
            raise


class MemoryArtifactStore:
    def __init__(self) -> None:
        self._values: dict[str, Any] = {}
        self._metadata: dict[str, dict[str, Any]] = {}

    def save(
        self,
        name: str,
        data: Any,
        *,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        self._validate_name(name)
        self._values[name] = data
        return self._track(name, description=description, metadata=metadata or {})

    def load(self, name: str) -> Any:
        self._validate_name(name)
        try:
            return self._values[name]
        except KeyError as exc:
            raise FileNotFoundError(f"Artifact not found: {name}") from exc

    def exists(self, name: str) -> bool:
        self._validate_name(name)
        return name in self._values

    def get(self, name: str) -> dict[str, Any] | None:
        self._validate_name(name)
        if name not in self._values:
            return None
        return Artifact(name=name, path=name, **self._metadata[name]).to_dict()

    def list(self) -> builtins.list[dict[str, Any]]:
        return [
            Artifact(name=name, path=name, **metadata).to_dict()
            for name, metadata in self._metadata.items()
        ]

    def delete(self, name: str) -> None:
        self._validate_name(name)
        self._values.pop(name, None)
        self._metadata.pop(name, None)

    def _track(self, name: str, *, description: str, metadata: dict[str, Any]) -> dict[str, Any]:
        created_at = datetime.now(UTC).isoformat()
        self._metadata[name] = {
            "description": description,
            "created_at": created_at,
            "metadata": metadata,
        }
        return Artifact(
            name=name, path=name, description=description, created_at=created_at, metadata=metadata
        ).to_dict()

    def _validate_name(self, name: str) -> None:
        resolved = Path("/") / name
        if ".." in resolved.parts:
            raise ValueError(f"Artifact path escapes storage root: {name!r}")
