from __future__ import annotations

import ast
import asyncio
import base64
import contextlib
import io
import inspect
import json
import pathlib
import shutil
import subprocess
import sys
import traceback
from typing import Any


_globals: dict[str, Any] = {
    "__name__": "__marionette_local__",
}
_next_rpc_id = 0
_host_lock = asyncio.Lock()
_control_stdout = sys.stdout
_artifact_root = pathlib.Path.cwd() / ".marionette" / "artifacts"
_artifact_root.mkdir(parents=True, exist_ok=True)


def _write(message: dict[str, Any]) -> None:
    _control_stdout.write(json.dumps(_encode_json(message)) + "\n")
    _control_stdout.flush()


class _EventWriter(io.TextIOBase):
    def __init__(self, *, request_id: str, kind: str) -> None:
        self.request_id = request_id
        self.kind = kind
        self._buffer = ""
        self._captured = io.StringIO()

    def writable(self) -> bool:
        return True

    def write(self, text: str) -> int:
        self._captured.write(text)
        self._buffer += text
        if "\n" in self._buffer:
            self.flush()
        return len(text)

    def flush(self) -> None:
        if not self._buffer:
            return
        _write({"id": self.request_id, "type": "event", "kind": self.kind, "data": {"text": self._buffer}})
        self._buffer = ""

    def getvalue(self) -> str:
        return self._captured.getvalue()


async def _read_message() -> dict[str, Any]:
    line = await asyncio.to_thread(sys.stdin.readline)
    if not line:
        raise EOFError("stdin closed")
    return _decode_json(json.loads(line))


async def _host_call(target: str, method: str, kwargs: dict[str, Any]) -> Any:
    global _next_rpc_id
    async with _host_lock:
        _next_rpc_id += 1
        request_id = f"rpc-{_next_rpc_id}"
        _write({"id": request_id, "type": "host.call", "target": target, "method": method, "kwargs": kwargs})
        while True:
            message = await _read_message()
            if message.get("type") == "host.result" and message.get("id") == request_id:
                if message.get("ok"):
                    return message.get("value")
                error = dict(message.get("error") or {})
                raise RuntimeError(str(error.get("message") or "host call failed"))


async def _call_tool(name: str, arguments: dict[str, Any]) -> Any:
    return await _host_call("tools", "call", {"name": name, "arguments": arguments})


async def _call_artifact(method: str, arguments: dict[str, Any]) -> Any:
    return await _host_call("artifacts", method, arguments)


async def _call_workflow(method: str, arguments: dict[str, Any]) -> Any:
    return await _host_call("workflows", method, arguments)


async def _call_deps(method: str, arguments: dict[str, Any]) -> Any:
    return await _host_call("deps", method, arguments)


class _Tools:
    def __init__(self, manifest: list[dict[str, Any]]) -> None:
        self._manifest = manifest
        self._install_bindings()

    async def call(self, name: str, arguments: dict[str, Any] | None = None) -> Any:
        return await _call_tool(name, dict(arguments or {}))

    async def list(self) -> list[dict[str, Any]]:
        return _tool_groups(self._manifest)

    async def search(self, query: str, limit: int = 5) -> list[dict[str, Any]]:
        return _search_tools(self._manifest, query, limit=limit)

    def _install_bindings(self) -> None:
        namespaces: dict[str, list[dict[str, Any]]] = {}
        for tool in self._manifest:
            namespace, method = str(tool["name"]).rsplit(".", 1)
            namespaces.setdefault(namespace, []).append({**tool, "_method": method})
        for namespace, tools in namespaces.items():
            setattr(self, _identifier(namespace), _ToolNamespace(namespace, tools))


class _ToolNamespace:
    def __init__(self, namespace: str, tools: list[dict[str, Any]]) -> None:
        self._namespace = namespace
        self._tools = tools
        for tool in tools:
            setattr(self, _identifier(str(tool["_method"])), self._make_binding(tool))

    async def list(self) -> list[dict[str, Any]]:
        return [_callable_summary(str(tool["_method"]), tool) for tool in self._tools]

    def _make_binding(self, tool: dict[str, Any]) -> Any:
        name = str(tool["name"])
        parameters = list(tool.get("parameters") or [])
        required = set(tool.get("required") or [])

        async def binding(*args: Any, **kwargs: Any) -> Any:
            ordered = [parameter for parameter in parameters if parameter in required] + [
                parameter for parameter in parameters if parameter not in required
            ]
            if len(args) > len(ordered):
                raise TypeError(f"{name}() takes at most {len(ordered)} positional arguments ({len(args)} given)")
            arguments = dict(kwargs)
            for parameter, value in zip(ordered, args, strict=False):
                if parameter in arguments:
                    raise TypeError(f"{name}() got multiple values for argument {parameter!r}")
                arguments[parameter] = value
            return await _call_tool(name, arguments)

        binding.__name__ = name.rsplit(".", 1)[1]
        binding.__doc__ = (
            str(tool.get("description") or "")
            + f"\n\nEquivalent: await tools.call('{name}', ...)"
        ).strip()
        ordered = [parameter for parameter in parameters if parameter in required] + [
            parameter for parameter in parameters if parameter not in required
        ]
        binding.__signature__ = inspect.Signature(
            [
                inspect.Parameter(
                    parameter,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=inspect.Parameter.empty if parameter in required else None,
                )
                for parameter in ordered
            ]
        )
        return binding


class _Artifacts:
    path = str(_artifact_root)

    def _path_for(self, name: str) -> pathlib.Path:
        root = pathlib.Path(self.path).resolve()
        candidate = (root / name).resolve()
        if root != candidate and root not in candidate.parents:
            raise ValueError(f"artifact path escapes root: {name!r}")
        return candidate

    async def register(self, name: str, description: str = "", metadata: dict[str, Any] | None = None) -> Any:
        candidate = self._path_for(name)
        if not candidate.exists():
            raise FileNotFoundError(name)
        try:
            data: Any = candidate.read_text()
        except UnicodeDecodeError:
            data = candidate.read_bytes()
        return await _call_artifact(
            "register",
            {"name": name, "data": data, "description": description, "metadata": dict(metadata or {})},
        )

    async def save(self, name: str, data: Any, description: str = "", metadata: dict[str, Any] | None = None) -> Any:
        candidate = self._path_for(name)
        candidate.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(data, dict | list):
            candidate.write_text(json.dumps(data, indent=2))
        elif isinstance(data, bytes):
            candidate.write_bytes(data)
        else:
            candidate.write_text(str(data))
        return await _call_artifact(
            "save",
            {"name": name, "data": data, "description": description, "metadata": dict(metadata or {})},
        )

    async def load(self, name: str) -> Any:
        data = await _call_artifact("load", {"name": name})
        candidate = self._path_for(name)
        candidate.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(data, dict | list):
            candidate.write_text(json.dumps(data, indent=2))
        elif isinstance(data, bytes):
            candidate.write_bytes(data)
        else:
            candidate.write_text(str(data))
        return data

    async def list(self) -> Any:
        return await _call_artifact("list", {})

    async def search(
        self,
        query: str = "",
        prefix: str | None = None,
        metadata: dict[str, Any] | None = None,
        limit: int | None = None,
    ) -> Any:
        return await _call_artifact(
            "search",
            {"query": query, "prefix": prefix, "metadata": dict(metadata or {}), "limit": limit},
        )

    async def get(self, name: str) -> Any:
        return await _call_artifact("get", {"name": name})

    async def exists(self, name: str) -> Any:
        return await _call_artifact("exists", {"name": name})

    async def delete(self, name: str) -> Any:
        return await _call_artifact("delete", {"name": name})

    async def export(self, name: str) -> Any:
        return await _call_artifact("export", {"name": name})

    async def import_artifact(self, record: dict[str, Any], overwrite: bool = False) -> Any:
        return await _call_artifact("import", {"record": dict(record), "overwrite": overwrite})


class _Workflows:
    _reserved_names = frozenset({
        "call",
        "create",
        "delete",
        "export",
        "get",
        "history",
        "import_workflow",
        "invoke",
        "list",
        "refresh",
        "search",
        "update",
    })

    def __init__(self, records: list[dict[str, Any]]) -> None:
        self._generated_binding_names: set[str] = set()
        self._install_generated_bindings(records)

    def _install_generated_bindings(self, records: list[dict[str, Any]]) -> None:
        next_names: set[str] = set()
        for workflow in records:
            name = str(workflow.get("name") or "")
            if not name.isidentifier() or name.startswith("_") or name in self._reserved_names:
                continue
            next_names.add(name)
            setattr(self, name, self._make_binding(workflow))
        for stale in sorted(self._generated_binding_names - next_names):
            if hasattr(self, stale):
                delattr(self, stale)
        self._generated_binding_names = next_names

    def _make_binding(self, workflow: dict[str, Any]) -> Any:
        owner = self
        name = str(workflow["name"])

        async def binding(**kwargs: Any) -> Any:
            return await owner.invoke(name, **kwargs)

        binding.__name__ = name
        binding.__doc__ = str(workflow.get("description") or "") + f"\n\nEquivalent: await workflows.invoke('{name}', ...)"
        return binding

    async def refresh(self) -> None:
        self._install_generated_bindings(await self.list())

    async def create(self, name: str, source: str, description: str = "", tags: list[str] | None = None) -> Any:
        created = await _call_workflow(
            "create",
            {"name": name, "source": source, "description": description, "tags": list(tags or [])},
        )
        await self.refresh()
        return created

    async def update(
        self,
        name: str,
        source: str | None = None,
        description: str | None = None,
        tags: list[str] | None = None,
        expected_version: int | None = None,
    ) -> Any:
        updated = await _call_workflow(
            "update",
            {
                "name": name,
                "source": source,
                "description": description,
                "tags": tags,
                "expected_version": expected_version,
            },
        )
        await self.refresh()
        return updated

    async def history(self, name: str) -> Any:
        return await _call_workflow("history", {"name": name})

    async def export(self, name: str, version: int | None = None) -> Any:
        return await _call_workflow("export", {"name": name, "version": version})

    async def import_workflow(self, record: dict[str, Any], overwrite: bool = False) -> Any:
        imported = await _call_workflow("import", {"record": dict(record), "overwrite": overwrite})
        await self.refresh()
        return imported

    async def search(self, query: str, limit: int = 5) -> Any:
        return await _call_workflow("search", {"query": query, "limit": limit})

    async def get(self, name: str) -> Any:
        return await _call_workflow("get", {"name": name})

    async def list(self) -> Any:
        return await _call_workflow("list", {})

    async def delete(self, name: str) -> Any:
        deleted = await _call_workflow("delete", {"name": name})
        await self.refresh()
        return deleted

    async def invoke(self, workflow_name: str, **kwargs: Any) -> Any:
        workflow = await self.get(workflow_name)
        if workflow is None:
            raise ValueError(f"Workflow not found: {workflow_name}")
        namespace = {"tools": _globals["tools"], "artifacts": _globals["artifacts"], "workflows": self, "deps": _globals["deps"]}
        exec(str(workflow["source"]), namespace, namespace)
        run = namespace.get("run")
        if not callable(run):
            raise ValueError(f"Workflow {workflow_name} has no run() function")
        result = run(**kwargs)
        if asyncio.iscoroutine(result):
            result = await result
        return result


class _Deps:
    async def list(self) -> Any:
        return await _call_deps("list", {})

    async def status(self) -> Any:
        return await _call_deps("status", {})

    async def add(self, package: str) -> Any:
        normalized = await _call_deps("add", {"package": package})
        return await _install_package(str(normalized))

    async def remove(self, package: str) -> Any:
        return await _call_deps("remove", {"package": package})

    async def sync(self) -> Any:
        packages = await self.list()
        return await _install_packages(list(packages))


async def _install_package(spec: str) -> dict[str, Any]:
    if not spec.strip():
        return {
            "installed": [],
            "already_present": [],
            "failed": [spec],
            "diagnostics": [{"package": spec, "error": "empty package spec"}],
        }
    command = _install_command(spec)
    process = await asyncio.create_subprocess_exec(
        *command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _stdout, _stderr = await process.communicate()
    if process.returncode == 0:
        return {"installed": [spec], "already_present": [], "failed": [], "diagnostics": []}
    return {
        "installed": [],
        "already_present": [],
        "failed": [spec],
        "diagnostics": [
            {
                "package": spec,
                "command": command,
                "returncode": process.returncode,
                "stdout_tail": _stdout.decode(errors="replace")[-4000:],
                "stderr_tail": _stderr.decode(errors="replace")[-4000:],
            }
        ],
    }


async def _install_packages(packages: list[str]) -> dict[str, Any]:
    installed: list[str] = []
    already_present: list[str] = []
    failed: list[str] = []
    diagnostics: list[dict[str, Any]] = []
    for package in packages:
        result = await _install_package(package)
        installed.extend(result["installed"])
        already_present.extend(result["already_present"])
        failed.extend(result["failed"])
        diagnostics.extend(result.get("diagnostics", []))
    return {"installed": installed, "already_present": already_present, "failed": failed, "diagnostics": diagnostics}


def _install_command(spec: str) -> list[str]:
    uv = shutil.which("uv")
    if uv is not None:
        return [uv, "pip", "install", "--python", sys.executable, spec]
    return [sys.executable, "-m", "pip", "install", spec]


def _install_runtime(manifest: dict[str, Any]) -> None:
    _globals["tools"] = _Tools(list(manifest.get("tools") or []))
    _globals["artifacts"] = _Artifacts()
    _globals["workflows"] = _Workflows(list(manifest.get("workflows") or []))
    _globals["deps"] = _Deps()


async def _execute(code: str, *, request_id: str) -> dict[str, Any]:
    stdout = _EventWriter(request_id=request_id, kind="stdout")
    stderr = _EventWriter(request_id=request_id, kind="stderr")
    value: Any = None
    error = None
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        try:
            tree = ast.parse(code)
            if tree.body and isinstance(tree.body[-1], ast.Expr):
                expression = tree.body[-1].value
                tree.body[-1] = ast.copy_location(
                    ast.Assign(
                        targets=[ast.Name(id="__marionette_last_value__", ctx=ast.Store())],
                        value=expression,
                    ),
                    tree.body[-1],
                )
                ast.fix_missing_locations(tree)
                compiled = compile(tree, "<marionette-local>", "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
                result = eval(compiled, _globals, _globals)
                if inspect.isawaitable(result):
                    await result
                value = _globals.pop("__marionette_last_value__", None)
            else:
                compiled = compile(tree, "<marionette-local>", "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
                result = eval(compiled, _globals, _globals)
                if inspect.isawaitable(result):
                    await result
        except Exception:
            error = traceback.format_exc()
    stdout.flush()
    stderr.flush()
    return {
        "stdout": stdout.getvalue(),
        "stderr": stderr.getvalue(),
        "value": _jsonable(value),
        "error": error,
    }


def _jsonable(value: Any) -> Any:
    try:
        return json.loads(json.dumps(_encode_json(value)))
    except TypeError:
        return {"repr": repr(value), "serializable": False}


def _encode_json(value: Any) -> Any:
    if isinstance(value, bytes):
        return {"__marionette_bytes__": base64.b64encode(value).decode()}
    if isinstance(value, dict):
        return {key: _encode_json(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_encode_json(item) for item in value]
    if isinstance(value, tuple):
        return [_encode_json(item) for item in value]
    return value


def _decode_json(value: Any) -> Any:
    if isinstance(value, dict):
        if set(value) == {"__marionette_bytes__"}:
            return base64.b64decode(str(value["__marionette_bytes__"]))
        return {key: _decode_json(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_decode_json(item) for item in value]
    return value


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
        group["callables"].append(_callable_summary(method, tool))
    return [groups[name] for name in sorted(groups)]


def _callable_summary(method: str, tool: dict[str, Any]) -> dict[str, Any]:
    return {
        "name": method,
        "description": tool.get("description") or "",
        "parameters": list(tool.get("parameters") or []),
        "required": list(tool.get("required") or []),
        "tags": list(tool.get("tags") or []),
    }


def _search_tools(manifest: list[dict[str, Any]], query: str, *, limit: int) -> list[dict[str, Any]]:
    tokens = {part.lower() for part in str(query).replace("_", " ").split() if part}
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


def _identifier(value: str) -> str:
    normalized = "".join(character if character.isalnum() or character == "_" else "_" for character in value)
    return normalized if normalized and (normalized[0].isalpha() or normalized[0] == "_") else "_" + normalized


async def main() -> None:
    while True:
        try:
            message = await _read_message()
        except EOFError:
            break
        request_id = str(message.get("id") or "unknown")
        try:
            if message.get("type") == "init":
                _install_runtime(dict(message.get("manifest") or {}))
                _write({"id": request_id, "type": "ready"})
            elif message.get("type") == "deps.sync":
                packages = [str(package) for package in message.get("packages") or []]
                value = await _install_packages(packages)
                _write({"id": request_id, "type": "deps.sync.result", "value": value})
            elif message.get("type") == "exec":
                result = await _execute(str(message.get("code") or ""), request_id=request_id)
                _write({"id": request_id, "type": "exec.result", **result})
            elif message.get("type") == "close":
                _write({"id": request_id, "type": "ready"})
                break
            else:
                raise ValueError(f"unknown message type: {message.get('type')}")
        except Exception as exc:
            _write({"id": request_id, "type": "error", "message": str(exc)})


if __name__ == "__main__":
    asyncio.run(main())
