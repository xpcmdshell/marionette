from __future__ import annotations

import builtins
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any

OperationCall = Callable[[str, str, dict[str, Any]], Awaitable[Any]]


class Tools:
    def __init__(self, call: OperationCall) -> None:
        self._call = call

    async def list(self) -> builtins.list[dict[str, Any]]:
        return await self._call("tools", "list", {})

    async def search(self, query: str, *, limit: int = 10) -> builtins.list[dict[str, Any]]:
        return await self._call("tools", "search", {"query": query, "limit": limit})

    async def call(self, name: str, arguments: dict[str, Any] | None = None) -> Any:
        return await self._call("tools", "call", {"name": name, "arguments": arguments or {}})


class Artifacts:
    def __init__(self, call: OperationCall) -> None:
        self._call = call

    async def save(
        self, name: str, data: Any, *, description: str = "", metadata: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        return await self._call(
            "artifacts",
            "save",
            {"name": name, "data": data, "description": description, "metadata": metadata or {}},
        )

    async def save_file(
        self,
        path: str | Path,
        *,
        name: str | None = None,
        description: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Read a caller-local file and save its bytes through the artifact boundary."""
        source = Path(path)
        data = source.read_bytes()
        return await self.save(
            source.name if name is None else name, data, description=description, metadata=metadata
        )

    async def load(self, name: str) -> Any:
        return await self._call("artifacts", "load", {"name": name})

    async def list(self) -> builtins.list[dict[str, Any]]:
        return await self._call("artifacts", "list", {})

    async def search(
        self,
        pattern: str = "**",
        *,
        prefix: str | None = None,
        metadata: dict[str, Any] | None = None,
        limit: int | None = None,
    ) -> builtins.list[dict[str, Any]]:
        """Match names with Python glob patterns, recursively and including hidden names."""
        return await self._call(
            "artifacts",
            "search",
            {"pattern": pattern, "prefix": prefix, "metadata": metadata or {}, "limit": limit},
        )

    async def get(self, name: str) -> dict[str, Any] | None:
        return await self._call("artifacts", "get", {"name": name})

    async def exists(self, name: str) -> bool:
        return await self._call("artifacts", "exists", {"name": name})

    async def delete(self, name: str) -> None:
        await self._call("artifacts", "delete", {"name": name})

    async def export(self, name: str) -> dict[str, Any]:
        return await self._call("artifacts", "export", {"name": name})

    async def import_artifact(
        self, record: dict[str, Any], *, overwrite: bool = False
    ) -> dict[str, Any]:
        return await self._call("artifacts", "import", {"record": record, "overwrite": overwrite})


class Workflows:
    def __init__(self, call: OperationCall) -> None:
        self._call = call

    async def create(
        self, name: str, source: str, *, description: str = "", tags: Sequence[str] = ()
    ) -> dict[str, Any]:
        return await self._call(
            "workflows",
            "create",
            {"name": name, "source": source, "description": description, "tags": list(tags)},
        )

    async def update(
        self,
        name: str,
        *,
        source: str | None = None,
        description: str | None = None,
        tags: Sequence[str] | None = None,
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        return await self._call(
            "workflows",
            "update",
            {
                "name": name,
                "source": source,
                "description": description,
                "tags": None if tags is None else list(tags),
                "expected_version": expected_version,
            },
        )

    async def get(self, name: str) -> dict[str, Any] | None:
        return await self._call("workflows", "get", {"name": name})

    async def list(self) -> builtins.list[dict[str, Any]]:
        return await self._call("workflows", "list", {})

    async def search(self, query: str, *, limit: int = 5) -> builtins.list[dict[str, Any]]:
        return await self._call("workflows", "search", {"query": query, "limit": limit})

    async def history(self, name: str) -> builtins.list[dict[str, Any]]:
        return await self._call("workflows", "history", {"name": name})

    async def export(self, name: str, *, version: int | None = None) -> dict[str, Any]:
        return await self._call("workflows", "export", {"name": name, "version": version})

    async def import_workflow(
        self, record: dict[str, Any], *, overwrite: bool = False
    ) -> dict[str, Any]:
        return await self._call("workflows", "import", {"record": record, "overwrite": overwrite})

    async def delete(self, name: str) -> bool:
        return await self._call("workflows", "delete", {"name": name})


class Dependencies:
    def __init__(self, call: OperationCall) -> None:
        self._call = call

    async def list(self) -> builtins.list[str]:
        return await self._call("deps", "list", {})

    async def status(self) -> dict[str, Any]:
        return await self._call("deps", "status", {})

    async def add(self, package: str) -> str:
        return await self._call("deps", "add", {"package": package})

    async def remove(self, package: str) -> dict[str, Any]:
        return await self._call("deps", "remove", {"package": package})


def make_services(call: OperationCall) -> tuple[Artifacts, Workflows, Dependencies]:
    return Artifacts(call), Workflows(call), Dependencies(call)
