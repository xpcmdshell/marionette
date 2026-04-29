from __future__ import annotations

from dataclasses import dataclass, field
from types import TracebackType
from typing import Any, Self

from marionette.agent_tool import serialize_run_result


@dataclass(slots=True)
class MarionetteMCPServer:
    runtime: Any
    _opened_runtime: bool = field(default=False, init=False)

    async def __aenter__(self) -> Self:
        self._opened_runtime = not self.runtime.is_running
        if self._opened_runtime:
            await self.runtime.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._opened_runtime:
            self._opened_runtime = False
            await self.runtime.close()

    async def list_tools(self) -> list[dict[str, Any]]:
        return [
            _tool("run_code", "Execute Python code in the Marionette runtime.", {"code": "string", "timeout": "number"}),
            _tool("list_tools", "List runtime tool namespaces.", {}),
            _tool("search_tools", "Search runtime tools by query.", {"query": "string", "limit": "number"}),
            _tool("list_workflows", "List persisted workflows.", {}),
            _tool("search_workflows", "Search persisted workflows by query.", {"query": "string", "limit": "number"}),
            _tool("create_workflow", "Create a persisted workflow.", {"name": "string", "source": "string", "description": "string"}),
            _tool("delete_workflow", "Delete a persisted workflow.", {"name": "string"}),
            _tool("list_artifacts", "List stored artifacts.", {}),
            _tool("list_deps", "List configured dependencies.", {}),
            _tool("add_dep", "Add a runtime dependency to configuration.", {"package": "string"}),
            _tool("remove_dep", "Remove a runtime dependency from configuration.", {"package": "string"}),
        ]

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        try:
            if name == "run_code":
                return serialize_run_result(await self.runtime.run(str(arguments["code"]), timeout=arguments.get("timeout")))
            if name == "list_tools":
                return _ok(_tool_groups((await self.runtime.tool_registry.manifest()).get("tools", [])))
            if name == "search_tools":
                return _ok(_search_tools((await self.runtime.tool_registry.manifest()).get("tools", []), str(arguments["query"]), int(arguments.get("limit") or 10)))
            if name == "list_workflows":
                return _ok([] if self.runtime.workflows is None else self.runtime.workflows.list())
            if name == "search_workflows":
                return _ok([] if self.runtime.workflows is None else self.runtime.workflows.search(str(arguments["query"]), limit=int(arguments.get("limit") or 5)))
            if name == "create_workflow":
                if self.runtime.workflows is None:
                    raise RuntimeError("No workflow library configured")
                created = self.runtime.workflows.create(
                    name=str(arguments["name"]),
                    source=str(arguments["source"]),
                    description=str(arguments.get("description") or ""),
                    tags=list(arguments.get("tags") or ()),
                )
                await self._refresh_workflow_bindings()
                return _ok(created)
            if name == "delete_workflow":
                if self.runtime.workflows is None:
                    raise RuntimeError("No workflow library configured")
                deleted = self.runtime.workflows.delete(str(arguments["name"]))
                await self._refresh_workflow_bindings()
                return _ok(deleted)
            if name == "list_artifacts":
                return _ok([] if self.runtime.artifacts is None else self.runtime.artifacts.list())
            if name == "list_deps":
                return _ok([] if self.runtime.deps is None else self.runtime.deps.list())
            if name == "add_dep":
                if self.runtime.deps is None:
                    raise RuntimeError("No dependency manager configured")
                return _ok(self.runtime.deps.add(str(arguments["package"])))
            if name == "remove_dep":
                if self.runtime.deps is None:
                    raise RuntimeError("No dependency manager configured")
                return _ok(self.runtime.deps.remove(str(arguments["package"])))
            raise LookupError(f"MCP tool not found: {name}")
        except Exception as exc:
            return _error(type(exc).__name__, str(exc))

    async def _refresh_workflow_bindings(self) -> None:
        if self.runtime.is_running:
            await self.runtime.run("await workflows.refresh()")


def create_mcp_server(runtime: Any) -> MarionetteMCPServer:
    return MarionetteMCPServer(runtime)


def _ok(value: Any) -> dict[str, Any]:
    return {"status": "ok", "value": value, "error": None}


def _error(kind: str, message: str) -> dict[str, Any]:
    return {"status": "error", "value": None, "error": {"kind": kind, "message": message, "traceback": None}}


def _tool(name: str, description: str, parameters: dict[str, str]) -> dict[str, Any]:
    return {
        "name": name,
        "description": description,
        "input_schema": {
            "type": "object",
            "properties": {key: {"type": value} for key, value in parameters.items()},
            "required": [key for key, value in parameters.items() if value == "string"],
            "additionalProperties": False,
        },
    }


def _tool_groups(manifest: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[str, dict[str, Any]] = {}
    for tool in manifest:
        namespace, method = str(tool["name"]).rsplit(".", 1)
        group = groups.setdefault(
            namespace,
            {"name": namespace, "description": tool.get("namespace_description") or "", "tags": [], "callables": []},
        )
        for tag in list(tool.get("tags") or []):
            if tag not in group["tags"]:
                group["tags"].append(tag)
        group["callables"].append(
            {
                "name": method,
                "description": tool.get("description") or "",
                "parameters": list(tool.get("parameters") or []),
                "required": list(tool.get("required") or []),
                "tags": list(tool.get("tags") or []),
            }
        )
    return [groups[name] for name in sorted(groups)]


def _search_tools(manifest: list[dict[str, Any]], query: str, limit: int) -> list[dict[str, Any]]:
    tokens = {part.lower() for part in query.replace("_", " ").split() if part}
    matches: list[tuple[int, str, dict[str, Any]]] = []
    for group in _tool_groups(manifest):
        text = " ".join(
            [
                group["name"],
                group.get("description") or "",
                " ".join(group.get("tags") or []),
                " ".join(callable_.get("description") or "" for callable_ in group.get("callables") or []),
            ]
        ).lower()
        score = sum(1 for token in tokens if token in text)
        if score:
            matches.append((score, group["name"], group))
    matches.sort(key=lambda item: (-item[0], item[1]))
    return [group for _, _, group in matches[:limit]]
