from __future__ import annotations

import asyncio
import importlib
import inspect
import json
import re
import subprocess
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Protocol, runtime_checkable
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

TOOL_DEFINITION_SUFFIXES = (".yaml", ".yml", ".json")


@dataclass(frozen=True, slots=True)
class ToolRequest:
    name: str
    arguments: dict[str, Any]
    request_id: str | None = None


@dataclass(frozen=True, slots=True)
class ToolContext:
    caller: str
    session_id: str


@dataclass(frozen=True, slots=True)
class ToolResult:
    value: Any


@dataclass(frozen=True, slots=True)
class ToolSpec:
    name: str
    parameters: tuple[str, ...] = ()
    required: tuple[str, ...] = ()
    description: str = ""
    tags: tuple[str, ...] = ()
    namespace_description: str = ""


ToolMiddleware = Callable[
    [ToolRequest, ToolContext, Callable[[ToolRequest, ToolContext], Awaitable[ToolResult]]],
    Awaitable[ToolResult],
]


@runtime_checkable
class ToolProvider(Protocol):
    namespace: str

    async def specs(self) -> list[ToolSpec]:
        ...

    async def call(self, request: ToolRequest, context: ToolContext) -> ToolResult:
        ...


class PythonToolProvider:
    def __init__(
        self,
        *,
        namespace: str,
        functions: dict[str, Callable[..., Any]],
        description: str = "",
        tags: Sequence[str] = (),
    ) -> None:
        self.namespace = namespace
        self.functions = dict(functions)
        self.description = description
        self.tags = tuple(tags)

    async def specs(self) -> list[ToolSpec]:
        return [self._spec(name, function) for name, function in self.functions.items()]

    async def call(self, request: ToolRequest, context: ToolContext) -> ToolResult:
        del context
        local_name = _local_tool_name(self.namespace, request.name)
        try:
            function = self.functions[local_name]
        except KeyError as exc:
            raise LookupError(f"Tool not found: {request.name}") from exc
        value = function(**request.arguments)
        if inspect.isawaitable(value):
            value = await value
        return ToolResult(value=value)

    def _spec(self, name: str, function: Callable[..., Any]) -> ToolSpec:
        signature = inspect.signature(function)
        parameters = tuple(
            parameter.name
            for parameter in signature.parameters.values()
            if parameter.kind
            in (
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            )
        )
        required = tuple(
            parameter.name
            for parameter in signature.parameters.values()
            if parameter.default is inspect.Parameter.empty
            and parameter.kind
            in (
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            )
        )
        return ToolSpec(
            name=f"{self.namespace}.{name}",
            parameters=parameters,
            required=required,
            description=inspect.getdoc(function) or "",
            tags=self.tags,
            namespace_description=self.description,
        )


@dataclass(frozen=True, slots=True)
class CLICommand:
    argv: Sequence[str]
    description: str = ""
    parameters: tuple[str, ...] = ()
    required: tuple[str, ...] | None = None
    preset: Mapping[str, Any] = field(default_factory=dict)
    tags: tuple[str, ...] = ("cli",)
    timeout: float = 30.0

    def required_parameters(self) -> tuple[str, ...]:
        return self.parameters if self.required is None else self.required


class CLIToolProvider:
    def __init__(
        self,
        *,
        namespace: str,
        commands: Mapping[str, CLICommand],
        description: str = "",
        tags: Sequence[str] = ("cli",),
    ) -> None:
        self.namespace = namespace
        self.commands = dict(commands)
        self.description = description
        self.tags = tuple(tags)

    async def specs(self) -> list[ToolSpec]:
        return [
            ToolSpec(
                name=f"{self.namespace}.{name}",
                parameters=tuple(command.parameters),
                required=command.required_parameters(),
                description=command.description,
                tags=_merge_tags(self.tags, command.tags),
                namespace_description=self.description,
            )
            for name, command in self.commands.items()
        ]

    async def call(self, request: ToolRequest, context: ToolContext) -> ToolResult:
        del context
        command_name = _local_tool_name(self.namespace, request.name)
        try:
            command = self.commands[command_name]
        except KeyError as exc:
            raise LookupError(f"Tool not found: {request.name}") from exc
        arguments = {**dict(command.preset), **request.arguments}
        argv = _build_cli_argv(command.argv, arguments)
        process = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=command.timeout)
        if process.returncode != 0:
            raise RuntimeError(
                f"CLI tool {request.name} failed with exit code {process.returncode}: "
                f"{stderr.decode(errors='replace').strip()}"
            )
        return ToolResult(value=_parse_cli_output(stdout.decode(errors="replace")))


@dataclass(frozen=True, slots=True)
class HTTPEndpoint:
    name: str
    method: str
    path: str
    description: str = ""
    parameters: tuple[str, ...] = ()
    required: tuple[str, ...] | None = None
    preset: Mapping[str, Any] = field(default_factory=dict)
    tags: tuple[str, ...] = ("http",)

    def required_parameters(self) -> tuple[str, ...]:
        return self.parameters if self.required is None else self.required


class HTTPToolProvider:
    def __init__(
        self,
        *,
        namespace: str,
        base_url: str,
        endpoints: Sequence[HTTPEndpoint],
        description: str = "",
        headers: Mapping[str, str] | None = None,
        timeout: float = 30.0,
        tags: Sequence[str] = ("http",),
    ) -> None:
        self.namespace = namespace
        self.base_url = base_url.rstrip("/")
        self.endpoints = {endpoint.name: endpoint for endpoint in endpoints}
        self.description = description
        self.headers = dict(headers or {})
        self.timeout = timeout
        self.tags = tuple(tags)

    async def specs(self) -> list[ToolSpec]:
        return [
            ToolSpec(
                name=f"{self.namespace}.{endpoint.name}",
                parameters=tuple(dict.fromkeys((*endpoint.parameters, "query_params"))),
                required=endpoint.required_parameters(),
                description=endpoint.description,
                tags=_merge_tags(self.tags, endpoint.tags),
                namespace_description=self.description,
            )
            for endpoint in self.endpoints.values()
        ]

    async def call(self, request: ToolRequest, context: ToolContext) -> ToolResult:
        del context
        endpoint_name = _local_tool_name(self.namespace, request.name)
        try:
            endpoint = self.endpoints[endpoint_name]
        except KeyError as exc:
            raise LookupError(f"Tool not found: {request.name}") from exc
        arguments = {**dict(endpoint.preset), **request.arguments}
        return ToolResult(value=await asyncio.to_thread(self._call_sync, endpoint, arguments))

    def _call_sync(self, endpoint: HTTPEndpoint, arguments: dict[str, Any]) -> Any:
        url = self._url(endpoint, arguments)
        body = None
        method = endpoint.method.upper()
        path_params = set(_path_parameters(endpoint.path))
        body_params = {
            key: value
            for key, value in arguments.items()
            if key not in path_params and key != "query_params"
        }
        if method in {"POST", "PUT", "PATCH"} and body_params:
            body = json.dumps(body_params).encode()
        headers = dict(self.headers)
        if body is not None:
            headers.setdefault("content-type", "application/json")
        request = Request(url, data=body, headers=headers, method=method)
        with urlopen(request, timeout=self.timeout) as response:
            data = response.read()
            text = data.decode()
            content_type = response.headers.get("content-type", "")
        if "json" in content_type:
            return json.loads(text)
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text

    def _url(self, endpoint: HTTPEndpoint, arguments: dict[str, Any]) -> str:
        path = endpoint.path
        for parameter in _path_parameters(path):
            if parameter not in arguments:
                raise ValueError(f"Missing required path parameter: {parameter}")
            path = path.replace("{" + parameter + "}", quote(str(arguments[parameter]), safe=""))
        url = self.base_url + path
        query_params = dict(arguments.get("query_params") or {})
        if endpoint.method.upper() == "GET":
            path_params = set(_path_parameters(endpoint.path))
            for key, value in arguments.items():
                if key not in path_params and key != "query_params" and value is not None:
                    query_params.setdefault(key, value)
        if query_params:
            url += "?" + urlencode(query_params, doseq=True)
        return url


class MCPToolProvider:
    def __init__(self, *, namespace: str, session: Any, description: str = "", tags: Sequence[str] = ("mcp",)) -> None:
        self.namespace = namespace
        self.session = session
        self.description = description
        self.tags = tuple(tags)
        self._spec_cache: list[ToolSpec] | None = None

    async def specs(self) -> list[ToolSpec]:
        if self._spec_cache is not None:
            return self._spec_cache
        raw_tools = await self.session.list_tools()
        if hasattr(raw_tools, "tools"):
            raw_tools = raw_tools.tools
        specs: list[ToolSpec] = []
        for raw_tool in raw_tools:
            tool = _object_to_dict(raw_tool)
            name = str(tool["name"])
            input_schema = dict(tool.get("input_schema") or tool.get("inputSchema") or {})
            properties = dict(input_schema.get("properties") or {})
            required = tuple(input_schema.get("required") or properties.keys())
            specs.append(
                ToolSpec(
                    name=f"{self.namespace}.{name}",
                    parameters=tuple(properties.keys()),
                    required=required,
                    description=str(tool.get("description") or ""),
                    tags=_merge_tags(self.tags, tuple(tool.get("tags") or ())),
                    namespace_description=self.description,
                )
            )
        self._spec_cache = specs
        return specs

    async def call(self, request: ToolRequest, context: ToolContext) -> ToolResult:
        del context
        name = _local_tool_name(self.namespace, request.name)
        result = await self.session.call_tool(name, request.arguments)
        return ToolResult(value=_normalize_mcp_result(result))


class _DeclarativeMCPToolProvider:
    def __init__(
        self,
        *,
        namespace: str,
        session_factory: Callable[..., Any],
        session_kwargs: Mapping[str, Any],
        description: str = "",
        tags: Sequence[str] = ("mcp",),
    ) -> None:
        self.namespace = namespace
        self.session_factory = session_factory
        self.session_kwargs = dict(session_kwargs)
        self.description = description
        self.tags = tuple(tags)
        self._provider: MCPToolProvider | None = None

    async def specs(self) -> list[ToolSpec]:
        return await (await self._provider_instance()).specs()

    async def call(self, request: ToolRequest, context: ToolContext) -> ToolResult:
        return await (await self._provider_instance()).call(request, context)

    async def _provider_instance(self) -> MCPToolProvider:
        if self._provider is None:
            session = self.session_factory(**self.session_kwargs)
            if inspect.isawaitable(session):
                session = await session
            self._provider = MCPToolProvider(
                namespace=self.namespace,
                session=session,
                description=self.description,
                tags=self.tags,
            )
        return self._provider


class ToolRegistry:
    def __init__(self, providers: Sequence[ToolProvider], middleware: Sequence[ToolMiddleware]) -> None:
        self.providers = tuple(providers)
        self.middleware = tuple(middleware)

    async def manifest(self) -> dict[str, Any]:
        specs = []
        for provider in self.providers:
            specs.extend(await provider.specs())
        return {"tools": [asdict(spec) for spec in specs]}

    async def call(self, request: ToolRequest, context: ToolContext) -> Any:
        async def provider_call(inner_request: ToolRequest, inner_context: ToolContext) -> ToolResult:
            for provider in self.providers:
                if inner_request.name.startswith(f"{provider.namespace}."):
                    return await provider.call(inner_request, inner_context)
            raise LookupError(f"Tool not found: {inner_request.name}")

        call_next = provider_call
        for middleware in reversed(self.middleware):
            next_call = call_next

            async def wrapped(
                inner_request: ToolRequest,
                inner_context: ToolContext,
                *,
                current_middleware: ToolMiddleware = middleware,
                current_next: Callable[[ToolRequest, ToolContext], Awaitable[ToolResult]] = next_call,
            ) -> ToolResult:
                return await current_middleware(inner_request, inner_context, current_next)

            call_next = wrapped

        return (await call_next(request, context)).value


def load_tool_providers(path: str | Path) -> list[ToolProvider]:
    try:
        import yaml
    except ImportError as exc:
        raise ImportError("YAML tool definitions require PyYAML") from exc
    providers: list[ToolProvider] = []
    for definition_path in supported_tool_definition_paths(path):
        definition = _load_tool_definition(definition_path, yaml)
        definition_type = str(definition.get("type") or "cli").lower()
        if definition_type == "cli":
            providers.append(_cli_provider_from_yaml(definition, definition_path))
        elif definition_type == "http":
            providers.append(_http_provider_from_yaml(definition, definition_path))
        elif definition_type == "mcp":
            providers.append(_mcp_provider_from_yaml(definition, definition_path))
        else:
            raise ValueError(f"Unsupported tool definition type in {definition_path}: {definition.get('type')!r}")
    return providers


def supported_tool_definition_paths(path: str | Path) -> list[Path]:
    root = Path(path)
    return sorted(item for item in root.iterdir() if item.is_file() and item.suffix in TOOL_DEFINITION_SUFFIXES) if root.exists() else []


def _load_tool_definition(definition_path: Path, yaml_module: Any) -> dict[str, Any]:
    if definition_path.suffix == ".json":
        raw_definition = json.loads(definition_path.read_text())
    else:
        raw_definition = yaml_module.safe_load(definition_path.read_text()) or {}
    if not isinstance(raw_definition, dict):
        raise ValueError(f"Tool definition in {definition_path} must be an object")
    return raw_definition


def _cli_provider_from_yaml(definition: dict[str, Any], definition_path: Path) -> CLIToolProvider:
    name = str(definition["name"])
    command = definition.get("command")
    if isinstance(command, str):
        argv = (command,)
    else:
        argv = tuple(str(part) for part in command)
    schema_options = dict((definition.get("schema") or {}).get("options") or {})
    recipes = dict(definition.get("recipes") or {})
    commands: dict[str, CLICommand] = {}
    if recipes:
        for recipe_name, recipe in recipes.items():
            params = dict(recipe.get("params") or {})
            required = tuple(key for key, value in params.items() if "default" not in dict(value or {}))
            preset = dict(recipe.get("preset") or {})
            for key, value in params.items():
                value_dict = dict(value or {})
                if "default" in value_dict:
                    preset.setdefault(key, value_dict["default"])
            commands[str(recipe_name)] = CLICommand(
                argv=argv,
                description=str(recipe.get("description") or ""),
                parameters=tuple(params.keys()),
                required=required,
                preset=preset,
                tags=("cli", "yaml", *tuple(definition.get("tags") or ())),
                timeout=float(definition.get("timeout") or 30.0),
            )
    else:
        commands["run"] = CLICommand(
            argv=argv,
            description=str(definition.get("description") or ""),
            parameters=tuple(schema_options.keys()),
            required=tuple(schema_options.keys()),
            tags=("cli", "yaml", *tuple(definition.get("tags") or ())),
            timeout=float(definition.get("timeout") or 30.0),
        )
    return CLIToolProvider(
        namespace=name,
        description=str(definition.get("description") or f"CLI tools from {definition_path.name}"),
        commands=commands,
        tags=("cli", "yaml", *tuple(definition.get("tags") or ())),
    )


def _http_provider_from_yaml(definition: dict[str, Any], definition_path: Path) -> HTTPToolProvider:
    name = _required_string(definition, "name", definition_path)
    base_url = _required_string(definition, "base_url", definition_path)
    raw_endpoints = definition.get("endpoints")
    if not isinstance(raw_endpoints, dict) or not raw_endpoints:
        raise ValueError(f"HTTP tool definition {definition_path} must define one or more endpoints")
    endpoints = [
        _http_endpoint_from_yaml(endpoint_name=str(endpoint_name), definition=dict(endpoint_definition or {}), path=definition_path)
        for endpoint_name, endpoint_definition in raw_endpoints.items()
    ]
    return HTTPToolProvider(
        namespace=name,
        base_url=base_url,
        endpoints=endpoints,
        description=str(definition.get("description") or f"HTTP tools from {definition_path.name}"),
        headers={str(key): str(value) for key, value in dict(definition.get("headers") or {}).items()},
        timeout=float(definition.get("timeout") or 30.0),
        tags=("http", *tuple(str(tag) for tag in definition.get("tags") or ())),
    )


def _http_endpoint_from_yaml(*, endpoint_name: str, definition: dict[str, Any], path: Path) -> HTTPEndpoint:
    http_path = _required_string(definition, "path", path)
    method = str(definition.get("method") or "GET").upper()
    if method not in {"GET", "POST", "PUT", "PATCH", "DELETE"}:
        raise ValueError(f"HTTP endpoint {endpoint_name!r} in {path} has unsupported method {method!r}")
    raw_params = dict(definition.get("params") or definition.get("parameters") or {})
    params = {key: _parameter_config(value, path) for key, value in raw_params.items()}
    for path_parameter in _path_parameters(http_path):
        if path_parameter not in params:
            raise ValueError(
                f"HTTP endpoint {endpoint_name!r} in {path} uses path parameter "
                f"{path_parameter!r} but does not declare it in params"
            )
    parameters = tuple(str(key) for key in params.keys())
    required = tuple(
        str(key)
        for key, value in params.items()
        if bool(dict(value or {}).get("required", True)) and "default" not in dict(value or {})
    )
    return HTTPEndpoint(
        name=endpoint_name,
        method=method,
        path=http_path,
        description=str(definition.get("description") or ""),
        parameters=parameters,
        required=required,
        preset={str(key): value["default"] for key, value in params.items() if "default" in value},
        tags=("http", *tuple(str(tag) for tag in definition.get("tags") or ())),
    )


def _mcp_provider_from_yaml(definition: dict[str, Any], definition_path: Path) -> MCPToolProvider:
    name = _required_string(definition, "name", definition_path)
    session_factory_path = _required_string(definition, "session_factory", definition_path)
    session_factory = _load_dotted_object(session_factory_path, definition_path)
    if not callable(session_factory):
        raise ValueError(f"MCP session_factory in {definition_path} must resolve to a callable")
    session_kwargs = definition.get("session_kwargs") or {}
    if not isinstance(session_kwargs, dict):
        raise ValueError(f"MCP session_kwargs in {definition_path} must be an object")
    return _DeclarativeMCPToolProvider(
        namespace=name,
        session_factory=session_factory,
        session_kwargs=session_kwargs,
        description=str(definition.get("description") or f"MCP tools from {definition_path.name}"),
        tags=("mcp", *tuple(str(tag) for tag in definition.get("tags") or ())),
    )


def _required_string(definition: Mapping[str, Any], key: str, definition_path: Path) -> str:
    value = definition.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(f"Tool definition {definition_path} must define a non-empty {key!r}")
    return value


def _parameter_config(value: Any, definition_path: Path) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise ValueError(f"Tool parameter entries in {definition_path} must be objects")
    return dict(value)


def _load_dotted_object(dotted_path: str, definition_path: Path) -> Any:
    module_name, separator, attribute_name = dotted_path.partition(":")
    if not separator:
        module_name, separator, attribute_name = dotted_path.rpartition(".")
    if not module_name or not attribute_name:
        raise ValueError(f"Invalid dotted path {dotted_path!r} in {definition_path}")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise ValueError(f"Could not import {module_name!r} from {definition_path}") from exc
    try:
        return getattr(module, attribute_name)
    except AttributeError as exc:
        raise ValueError(f"Could not find {attribute_name!r} in {module_name!r} from {definition_path}") from exc


def _local_tool_name(namespace: str, name: str) -> str:
    prefix = f"{namespace}."
    if not name.startswith(prefix):
        raise LookupError(f"Tool not found: {name}")
    return name.removeprefix(prefix)


def _build_cli_argv(base_argv: Sequence[str], arguments: Mapping[str, Any]) -> list[str]:
    argv = [str(part) for part in base_argv]
    for key, value in arguments.items():
        if value is None or value is False:
            continue
        flag = "--" + key.replace("_", "-")
        if value is True:
            argv.append(flag)
        elif isinstance(value, list | tuple):
            for item in value:
                argv.extend([flag, str(item)])
        else:
            argv.extend([flag, str(value)])
    return argv


def _parse_cli_output(stdout: str) -> Any:
    stripped = stdout.rstrip("\n")
    try:
        return json.loads(stripped)
    except json.JSONDecodeError:
        return stripped


def _path_parameters(path: str) -> list[str]:
    parameters: list[str] = []
    position = 0
    while position < len(path):
        start = path.find("{", position)
        close = path.find("}", position)
        if close != -1 and (start == -1 or close < start):
            raise ValueError(f"Invalid HTTP path parameter in {path!r}: unmatched '}}'")
        if start == -1:
            break
        end = path.find("}", start + 1)
        if end == -1:
            raise ValueError(f"Invalid HTTP path parameter in {path!r}: unmatched '{{'")
        name = path[start + 1 : end]
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise ValueError(f"Invalid HTTP path parameter {name!r} in {path!r}")
        parameters.append(name)
        position = end + 1
    return parameters


def _object_to_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    return {
        key: getattr(value, key)
        for key in ("name", "description", "input_schema", "inputSchema", "tags")
        if hasattr(value, key)
    }


def _normalize_mcp_result(result: Any) -> Any:
    if isinstance(result, dict | list | str | int | float | bool) or result is None:
        return result
    if hasattr(result, "structuredContent"):
        return result.structuredContent
    if hasattr(result, "content"):
        content = result.content
        if len(content) == 1 and hasattr(content[0], "text"):
            try:
                return json.loads(content[0].text)
            except json.JSONDecodeError:
                return content[0].text
        return [_object_to_dict(item) for item in content]
    return _object_to_dict(result)


def _merge_tags(*tag_groups: Sequence[str]) -> tuple[str, ...]:
    tags: list[str] = []
    for group in tag_groups:
        for tag in group:
            if tag not in tags:
                tags.append(str(tag))
    return tuple(tags)
