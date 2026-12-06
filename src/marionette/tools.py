from __future__ import annotations

import asyncio
import contextlib
import importlib
import inspect
import json
import keyword
import os
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any, Protocol, runtime_checkable
from urllib.parse import quote, urlencode

import httpx

from marionette.executors._process import _terminate_process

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

    async def specs(self) -> list[ToolSpec]: ...

    async def call(self, request: ToolRequest, context: ToolContext) -> ToolResult: ...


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
    options: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    positionals: tuple[Mapping[str, Any], ...] = ()
    env: Mapping[str, str] = field(default_factory=dict)
    cwd: str | None = None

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
        argv = _build_cli_argv(command, arguments)
        process = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=command.cwd,
            env={**os.environ, **dict(command.env)} if command.env else None,
            start_new_session=os.name != "nt",
        )
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=command.timeout)
        finally:
            await _terminate_process(
                process, process_group=process.pid if os.name != "nt" else None
            )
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
    param_config: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    include_query_params: bool = True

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
        self._client = httpx.AsyncClient(timeout=timeout, follow_redirects=True)

    async def close(self) -> None:
        await self._client.aclose()

    async def specs(self) -> list[ToolSpec]:
        return [
            ToolSpec(
                name=f"{self.namespace}.{endpoint.name}",
                parameters=tuple(
                    dict.fromkeys(
                        (
                            *endpoint.parameters,
                            *(("query_params",) if endpoint.include_query_params else ()),
                        )
                    )
                ),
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
        return ToolResult(value=await self._call(endpoint, arguments))

    async def _call(self, endpoint: HTTPEndpoint, arguments: dict[str, Any]) -> Any:
        self._validate_http_arguments(endpoint, arguments)
        body = None
        method = endpoint.method.upper()
        body_params: dict[str, Any] = {}
        query_params = (
            dict(arguments.get("query_params") or {}) if endpoint.include_query_params else {}
        )
        headers = dict(self.headers)
        for key, spec in endpoint.param_config.items():
            if key not in arguments or arguments[key] is None:
                continue
            location = str(spec.get("in") or self._default_param_location(endpoint, key))
            if location == "path":
                continue
            if location == "query":
                query_params[key] = arguments[key]
            elif location == "body":
                body_params[key] = arguments[key]
            elif location == "header":
                headers[str(spec.get("header") or key)] = str(arguments[key])
            else:
                raise ValueError(
                    f"HTTP endpoint {endpoint.name!r} has unsupported parameter location {location!r}"
                )
        url = self._url(endpoint, arguments, query_params)
        if method in {"POST", "PUT", "PATCH"} and body_params:
            body = json.dumps(body_params).encode()
        if body is not None:
            headers.setdefault("content-type", "application/json")
        response = await self._client.request(method, url, content=body, headers=headers)
        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise RuntimeError(
                f"HTTP tool {self.namespace}.{endpoint.name} failed with status {response.status_code}: {response.text}"
            ) from exc
        text = response.content.decode()
        content_type = response.headers.get("content-type", "")
        if "json" in content_type:
            return json.loads(text)
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text

    def _validate_http_arguments(
        self, endpoint: HTTPEndpoint, arguments: Mapping[str, Any]
    ) -> None:
        allowed = set(endpoint.parameters)
        if endpoint.include_query_params:
            allowed.add("query_params")
        unexpected = sorted(key for key in arguments if key not in allowed)
        if unexpected:
            raise ValueError(
                f"Unexpected argument(s) for HTTP tool {self.namespace}.{endpoint.name}: {', '.join(unexpected)}"
            )
        for required in endpoint.required_parameters():
            if required not in arguments or arguments[required] is None:
                raise ValueError(
                    f"Missing required argument for HTTP tool {self.namespace}.{endpoint.name}: {required}"
                )

    def _default_param_location(self, endpoint: HTTPEndpoint, parameter: str) -> str:
        if parameter in set(_path_parameters(endpoint.path)):
            return "path"
        return "query" if endpoint.method.upper() == "GET" else "body"

    def _url(
        self, endpoint: HTTPEndpoint, arguments: dict[str, Any], query_params: Mapping[str, Any]
    ) -> str:
        path = endpoint.path
        for parameter in _path_parameters(path):
            if parameter not in arguments:
                raise ValueError(f"Missing required path parameter: {parameter}")
            path = path.replace("{" + parameter + "}", quote(str(arguments[parameter]), safe=""))
        url = self.base_url + path
        if query_params:
            url += "?" + urlencode(query_params, doseq=True)
        return url


class MCPToolProvider:
    def __init__(
        self, *, namespace: str, session: Any, description: str = "", tags: Sequence[str] = ("mcp",)
    ) -> None:
        self.namespace = namespace
        self.session = session
        self.description = description
        self.tags = tuple(tags)
        self._spec_cache: list[ToolSpec] | None = None

    @classmethod
    def stdio(
        cls,
        namespace: str,
        command: str,
        args: Sequence[str] = (),
        *,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        timeout: float = 30.0,
        sse_read_timeout: float = 300.0,
        description: str = "",
        tags: Sequence[str] = ("mcp",),
    ) -> ToolProvider:
        """Own an MCP connection launched as a local subprocess.

        The provider starts ``command`` over the MCP stdio transport on first
        use and closes it when the runtime closes its tool registry, unlike
        the borrowed-session constructor that wraps a caller-managed session.
        ``timeout`` bounds each request; ``sse_read_timeout`` bounds stream
        idleness.
        """
        return _MCPTransportToolProvider(
            namespace=namespace,
            transport="stdio",
            description=description,
            tags=tags,
            command=command,
            args=args,
            env=env,
            cwd=cwd,
            timeout=timeout,
            sse_read_timeout=sse_read_timeout,
        )

    @classmethod
    def streamable_http(
        cls,
        namespace: str,
        url: str,
        headers: Mapping[str, str] | None = None,
        *,
        timeout: float = 30.0,
        sse_read_timeout: float = 300.0,
        description: str = "",
        tags: Sequence[str] = ("mcp",),
    ) -> ToolProvider:
        """Own an MCP connection to a Streamable HTTP server at ``url``.

        The provider opens and closes the HTTP transport itself; ``headers``
        carry auth or routing metadata, ``timeout`` bounds each request, and
        ``sse_read_timeout`` bounds stream idleness.
        """
        return _MCPTransportToolProvider(
            namespace=namespace,
            transport="streamable_http",
            description=description,
            tags=tags,
            url=url,
            headers=headers,
            timeout=timeout,
            sse_read_timeout=sse_read_timeout,
        )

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
            required = tuple(input_schema.get("required") or ())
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


class _MCPTransportToolProvider:
    def __init__(
        self,
        *,
        namespace: str,
        transport: str,
        description: str = "",
        tags: Sequence[str] = ("mcp",),
        command: str | None = None,
        args: Sequence[str] = (),
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        url: str | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = 30.0,
        sse_read_timeout: float = 300.0,
    ) -> None:
        self.namespace = namespace
        self.transport = transport
        self.description = description
        self.tags = tuple(tags)
        self.command = command
        self.args = tuple(args)
        self.env = dict(env or {})
        self.cwd = cwd
        self.url = url
        self.headers = dict(headers or {})
        self.timeout = timeout
        self.sse_read_timeout = sse_read_timeout
        self._stack: contextlib.AsyncExitStack | None = None
        self._provider: MCPToolProvider | None = None

    async def specs(self) -> list[ToolSpec]:
        return await (await self._provider_instance()).specs()

    async def call(self, request: ToolRequest, context: ToolContext) -> ToolResult:
        return await (await self._provider_instance()).call(request, context)

    async def close(self) -> None:
        if self._stack is not None:
            await self._stack.aclose()
            self._stack = None
            self._provider = None

    async def _provider_instance(self) -> MCPToolProvider:
        if self._provider is not None:
            return self._provider
        session = await self._connect()
        self._provider = MCPToolProvider(
            namespace=self.namespace,
            session=session,
            description=self.description,
            tags=self.tags,
        )
        return self._provider

    async def _connect(self) -> Any:
        try:
            import httpx
            from mcp import ClientSession, StdioServerParameters
            from mcp.client.sse import sse_client
            from mcp.client.stdio import stdio_client
            from mcp.client.streamable_http import streamable_http_client
        except ImportError as exc:
            raise ImportError("Declarative MCP transport tools require the 'mcp' package") from exc

        stack = contextlib.AsyncExitStack()
        self._stack = stack
        try:
            if self.transport == "stdio":
                if self.command is None:
                    raise ValueError(f"MCP stdio tool {self.namespace!r} requires a command")
                streams = await stack.enter_async_context(
                    stdio_client(
                        StdioServerParameters(
                            command=self.command,
                            args=list(self.args),
                            env=self.env or None,
                            cwd=self.cwd,
                        )
                    )
                )
                read_stream, write_stream = streams
            elif self.transport == "sse":
                if self.url is None:
                    raise ValueError(f"MCP SSE tool {self.namespace!r} requires a url")
                streams = await stack.enter_async_context(
                    sse_client(
                        self.url,
                        headers=self.headers or None,
                        timeout=self.timeout,
                        sse_read_timeout=self.sse_read_timeout,
                    )
                )
                read_stream, write_stream = streams
            elif self.transport == "streamable_http":
                if self.url is None:
                    raise ValueError(f"MCP streamable_http tool {self.namespace!r} requires a url")
                http_client = await stack.enter_async_context(
                    httpx.AsyncClient(headers=self.headers or None, timeout=self.timeout)
                )
                streams = await stack.enter_async_context(
                    streamable_http_client(
                        self.url,
                        http_client=http_client,
                        terminate_on_close=True,
                    )
                )
                read_stream, write_stream = streams[0], streams[1]
            else:
                raise ValueError(
                    f"Unsupported MCP transport for {self.namespace!r}: {self.transport!r}"
                )

            session = await stack.enter_async_context(
                ClientSession(
                    read_stream,
                    write_stream,
                    read_timeout_seconds=timedelta(seconds=self.timeout),
                )
            )
            await session.initialize()
            return session
        except BaseException:
            await stack.aclose()
            self._stack = None
            raise


class ToolRegistry:
    def __init__(
        self, providers: Sequence[ToolProvider], middleware: Sequence[ToolMiddleware]
    ) -> None:
        self.providers = tuple(providers)
        self.middleware = tuple(middleware)
        self._routes: dict[str, ToolProvider] = {}
        self._ready: asyncio.Future[dict[str, Any]] | None = None
        self._owner: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    async def _own_providers(self) -> None:
        assert self._ready is not None
        try:
            specs = []
            for provider in self.providers:
                discovered = await provider.specs()
                specs.extend(discovered)
                for spec in discovered:
                    if spec.name in self._routes:
                        raise ValueError(f"Duplicate tool: {spec.name}")
                    self._routes[spec.name] = provider
            _validate_tool_binding_names(specs)
            self._ready.set_result({"tools": [asdict(spec) for spec in specs]})
            await self._stop.wait()
        except asyncio.CancelledError:
            if not self._ready.done():
                self._ready.cancel()
        except Exception as exc:
            if not self._ready.done():
                self._ready.set_exception(exc)
            else:
                raise
        finally:
            errors = []
            for provider in reversed(self.providers):
                close = getattr(provider, "close", None)
                if close is not None:
                    try:
                        result = close()
                        if inspect.isawaitable(result):
                            await result
                    except Exception as exc:
                        errors.append(exc)
            if errors:
                raise ExceptionGroup("Failed to close tool providers", errors)

    async def manifest(self) -> dict[str, Any]:
        if self._stop.is_set():
            raise RuntimeError("Tool registry is closed")
        if self._owner is None:
            self._ready = asyncio.get_running_loop().create_future()
            # MCP transport scopes must be opened and closed by the same task.
            self._owner = asyncio.create_task(self._own_providers())
        assert self._ready is not None
        return await asyncio.shield(self._ready)

    async def call(self, request: ToolRequest, context: ToolContext) -> Any:
        await self.manifest()

        async def provider_call(
            inner_request: ToolRequest, inner_context: ToolContext
        ) -> ToolResult:
            provider = self._routes.get(inner_request.name)
            if provider is None:
                raise LookupError(f"Tool not found: {inner_request.name}")
            return await provider.call(inner_request, inner_context)

        call_next = provider_call
        for middleware in reversed(self.middleware):
            next_call = call_next

            async def wrapped(
                inner_request: ToolRequest,
                inner_context: ToolContext,
                *,
                current_middleware: ToolMiddleware = middleware,
                current_next: Callable[
                    [ToolRequest, ToolContext], Awaitable[ToolResult]
                ] = next_call,
            ) -> ToolResult:
                return await current_middleware(inner_request, inner_context, current_next)

            call_next = wrapped

        return (await call_next(request, context)).value

    async def close(self) -> None:
        self._stop.set()
        if self._owner is not None:
            if self._ready is not None and not self._ready.done():
                self._owner.cancel()
            await asyncio.shield(self._owner)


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
            raise ValueError(
                f"Unsupported tool definition type in {definition_path}: {definition.get('type')!r}"
            )
    return providers


def supported_tool_definition_paths(path: str | Path) -> list[Path]:
    root = Path(path)
    return (
        sorted(
            item
            for item in root.iterdir()
            if item.is_file() and item.suffix in TOOL_DEFINITION_SUFFIXES
        )
        if root.exists()
        else []
    )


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
        argv = (_interpolate_env(command, definition_path),)
    elif isinstance(command, Sequence) and not isinstance(command, (str, bytes)):
        argv = tuple(_interpolate_env(str(part), definition_path) for part in command)
    else:
        raise ValueError(f"CLI tool definition {definition_path} requires a command string or list")
    argv = (
        *argv,
        *tuple(
            _interpolate_env(str(part), definition_path)
            for part in _string_sequence(definition.get("args") or (), "args", definition_path)
        ),
    )
    schema = dict(definition.get("schema") or {})
    schema_options = {
        str(key): _parameter_config(value, definition_path)
        for key, value in dict(schema.get("options") or {}).items()
    }
    schema_positionals = tuple(
        _cli_positional_config(value, definition_path)
        for value in list(schema.get("positional") or ())
    )
    env = {
        key: _interpolate_env(value, definition_path)
        for key, value in _string_mapping(
            definition.get("env") or {}, "env", definition_path
        ).items()
    }
    cwd = _optional_interpolated_string(definition.get("cwd"), "cwd", definition_path)
    recipes = dict(definition.get("recipes") or {})
    commands: dict[str, CLICommand] = {}
    if recipes:
        for recipe_name, recipe in recipes.items():
            params = dict(recipe.get("params") or {})
            required = tuple(
                key
                for key, value in params.items()
                if bool(dict(value or {}).get("required", True))
                and "default" not in dict(value or {})
            )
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
                options=schema_options,
                positionals=schema_positionals,
                env=env,
                cwd=cwd,
            )
    else:
        commands["run"] = CLICommand(
            argv=argv,
            description=str(definition.get("description") or ""),
            parameters=tuple(
                (*schema_options.keys(), *(str(item["name"]) for item in schema_positionals))
            ),
            required=tuple(
                key
                for key, value in {
                    **schema_options,
                    **{str(item["name"]): item for item in schema_positionals},
                }.items()
                if bool(dict(value or {}).get("required", True))
                and "default" not in dict(value or {})
            ),
            tags=("cli", "yaml", *tuple(definition.get("tags") or ())),
            timeout=float(definition.get("timeout") or 30.0),
            preset={
                str(key): value["default"]
                for key, value in {
                    **schema_options,
                    **{str(item["name"]): item for item in schema_positionals},
                }.items()
                if "default" in value
            },
            options=schema_options,
            positionals=schema_positionals,
            env=env,
            cwd=cwd,
        )
    return CLIToolProvider(
        namespace=name,
        description=str(definition.get("description") or f"CLI tools from {definition_path.name}"),
        commands=commands,
        tags=("cli", "yaml", *tuple(definition.get("tags") or ())),
    )


def _http_provider_from_yaml(definition: dict[str, Any], definition_path: Path) -> HTTPToolProvider:
    name = _required_string(definition, "name", definition_path)
    base_url = _required_interpolated_string(definition, "base_url", definition_path)
    raw_endpoints = definition.get("endpoints")
    if not isinstance(raw_endpoints, dict) or not raw_endpoints:
        raise ValueError(
            f"HTTP tool definition {definition_path} must define one or more endpoints"
        )
    endpoints = [
        _http_endpoint_from_yaml(
            endpoint_name=str(endpoint_name),
            definition=dict(endpoint_definition or {}),
            path=definition_path,
        )
        for endpoint_name, endpoint_definition in raw_endpoints.items()
    ]
    headers = {
        str(key): _interpolate_env(str(value), definition_path)
        for key, value in dict(definition.get("headers") or {}).items()
    }
    headers.update(_http_auth_headers(definition.get("auth") or {}, definition_path))
    return HTTPToolProvider(
        namespace=name,
        base_url=base_url,
        endpoints=endpoints,
        description=str(definition.get("description") or f"HTTP tools from {definition_path.name}"),
        headers=headers,
        timeout=float(definition.get("timeout") or 30.0),
        tags=("http", *tuple(str(tag) for tag in definition.get("tags") or ())),
    )


def _http_endpoint_from_yaml(
    *, endpoint_name: str, definition: dict[str, Any], path: Path
) -> HTTPEndpoint:
    http_path = _required_string(definition, "path", path)
    method = str(definition.get("method") or "GET").upper()
    if method not in {"GET", "POST", "PUT", "PATCH", "DELETE"}:
        raise ValueError(
            f"HTTP endpoint {endpoint_name!r} in {path} has unsupported method {method!r}"
        )
    raw_params = dict(definition.get("params") or definition.get("parameters") or {})
    params = {key: _parameter_config(value, path) for key, value in raw_params.items()}
    has_explicit_locations = any("in" in config for config in params.values())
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
        param_config=params,
        include_query_params=bool(definition.get("allow_query_params", not has_explicit_locations)),
    )


def _http_auth_headers(raw_auth: Any, definition_path: Path) -> dict[str, str]:
    if not raw_auth:
        return {}
    if not isinstance(raw_auth, Mapping):
        raise ValueError(f"HTTP auth in {definition_path} must be an object")
    auth = dict(raw_auth)
    auth_type = str(auth.get("type") or "")
    if auth_type != "bearer":
        raise ValueError(f"HTTP auth in {definition_path} has unsupported type {auth_type!r}")
    if "env" in auth:
        env_name = str(auth["env"])
        if env_name not in os.environ:
            raise ValueError(
                f"Tool definition {definition_path} references missing environment variable {env_name!r}"
            )
        token = os.environ[env_name]
    elif "token" in auth:
        token = _interpolate_env(str(auth["token"]), definition_path)
    else:
        raise ValueError(f"HTTP bearer auth in {definition_path} must define 'env' or 'token'")
    return {"Authorization": f"Bearer {token}"}


def _mcp_provider_from_yaml(definition: dict[str, Any], definition_path: Path) -> ToolProvider:
    name = _required_string(definition, "name", definition_path)
    tags = ("mcp", *tuple(str(tag) for tag in definition.get("tags") or ()))
    description = str(definition.get("description") or f"MCP tools from {definition_path.name}")
    if "session_factory" not in definition:
        if "transport" not in definition:
            raise ValueError(
                f"MCP tool definition {definition_path} must define either 'transport' or 'session_factory'"
            )
        transport = str(definition.get("transport") or "")
        if transport not in {"stdio", "sse", "streamable_http"}:
            raise ValueError(
                f"MCP tool definition {definition_path} has unsupported transport {transport!r}; "
                "expected 'stdio', 'sse', or 'streamable_http'"
            )
        env = _string_mapping(definition.get("env") or {}, "env", definition_path)
        headers = _string_mapping(definition.get("headers") or {}, "headers", definition_path)
        return _MCPTransportToolProvider(
            namespace=name,
            transport=transport,
            description=description,
            tags=tags,
            command=_optional_interpolated_string(
                definition.get("command"), "command", definition_path
            )
            if transport != "stdio"
            else _required_interpolated_string(definition, "command", definition_path),
            args=tuple(
                _interpolate_env(str(arg), definition_path)
                for arg in _string_sequence(definition.get("args") or (), "args", definition_path)
            ),
            env={key: _interpolate_env(value, definition_path) for key, value in env.items()},
            cwd=_optional_interpolated_string(definition.get("cwd"), "cwd", definition_path),
            url=_optional_interpolated_string(definition.get("url"), "url", definition_path)
            if transport == "stdio"
            else _required_interpolated_string(definition, "url", definition_path),
            headers={
                key: _interpolate_env(value, definition_path) for key, value in headers.items()
            },
            timeout=float(definition.get("timeout") or 30.0),
            sse_read_timeout=float(definition.get("sse_read_timeout") or 300.0),
        )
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
        description=description,
        tags=tags,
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


def _cli_positional_config(value: Any, definition_path: Path) -> dict[str, Any]:
    config = _parameter_config(value, definition_path)
    if "name" not in config or not str(config["name"]):
        raise ValueError(
            f"CLI positional entries in {definition_path} must define a non-empty name"
        )
    return config


def _string_mapping(value: Any, key: str, definition_path: Path) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise ValueError(f"Tool definition {definition_path} field {key!r} must be an object")
    return {str(map_key): str(map_value) for map_key, map_value in value.items()}


def _string_sequence(value: Any, key: str, definition_path: Path) -> tuple[str, ...]:
    if isinstance(value, str) or not isinstance(value, Sequence):
        raise ValueError(f"Tool definition {definition_path} field {key!r} must be a list")
    return tuple(str(item) for item in value)


def _optional_interpolated_string(value: Any, key: str, definition_path: Path) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise ValueError(
            f"Tool definition {definition_path} field {key!r} must be a non-empty string"
        )
    return _interpolate_env(value, definition_path)


def _required_interpolated_string(
    definition: Mapping[str, Any], key: str, definition_path: Path
) -> str:
    return _interpolate_env(_required_string(definition, key, definition_path), definition_path)


_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _interpolate_env(value: str, definition_path: Path) -> str:
    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in os.environ:
            raise ValueError(
                f"Tool definition {definition_path} references missing environment variable {name!r}"
            )
        return os.environ[name]

    return _ENV_PATTERN.sub(replace, value)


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
        raise ValueError(
            f"Could not find {attribute_name!r} in {module_name!r} from {definition_path}"
        ) from exc


def _local_tool_name(namespace: str, name: str) -> str:
    prefix = f"{namespace}."
    if not name.startswith(prefix):
        raise LookupError(f"Tool not found: {name}")
    return name.removeprefix(prefix)


def _build_cli_argv(command: CLICommand, arguments: Mapping[str, Any]) -> list[str]:
    argv = [str(part) for part in command.argv]
    options = {str(key): dict(value) for key, value in command.options.items()}
    positionals = [dict(value) for value in command.positionals]
    positional_names = tuple(str(item["name"]) for item in positionals)
    allowed = set(command.parameters)
    allowed.update(options)
    allowed.update(positional_names)
    unexpected = sorted(str(key) for key in arguments if str(key) not in allowed)
    if unexpected:
        raise ValueError(f"Unexpected argument(s) for CLI tool: {', '.join(unexpected)}")
    for required in command.required_parameters():
        if required not in arguments or arguments[required] is None:
            raise ValueError(f"Missing required argument for CLI tool: {required}")

    if not options and not positionals:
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

    for name, spec in options.items():
        if name not in arguments:
            continue
        value = arguments[name]
        if value is None or value is False:
            continue
        if spec.get("flag"):
            flag = str(spec["flag"])
        elif spec.get("short"):
            flag = f"-{spec['short']}"
        else:
            flag = "--" + name.replace("_", "-")
        option_type = str(spec.get("type") or "string")
        if option_type == "boolean":
            if value:
                argv.append(flag)
        elif option_type == "array":
            if not isinstance(value, list | tuple):
                raise ValueError(f"CLI option {name!r} must be a list")
            for item in value:
                argv.extend([flag, str(item)])
        else:
            argv.extend([flag, str(value)])

    for positional in positionals:
        name = str(positional["name"])
        if name in arguments and arguments[name] is not None:
            argv.append(str(arguments[name]))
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


_TOOL_NAMESPACE_RESERVED = frozenset({"call", "list", "search"})
_TOOL_METHOD_RESERVED = frozenset({"list"})
_TOOL_PARAMETER_RESERVED = frozenset({"self"})


def _validate_tool_binding_names(specs: Sequence[ToolSpec]) -> None:
    seen: set[tuple[str, str]] = set()
    for spec in specs:
        if "." not in spec.name:
            raise ValueError(f"Tool name {spec.name!r} must include a namespace and method")
        namespace, method = spec.name.rsplit(".", 1)
        for label, value in (("namespace", namespace), ("method", method)):
            if not value.isidentifier() or value.startswith("_") or keyword.iskeyword(value):
                raise ValueError(
                    f"Tool binding {spec.name!r} has invalid {label} {value!r}; "
                    "tool binding names must be valid Python identifiers"
                )
        for parameter in spec.parameters:
            if (
                not parameter.isidentifier()
                or parameter.startswith("_")
                or keyword.iskeyword(parameter)
                or parameter in _TOOL_PARAMETER_RESERVED
            ):
                raise ValueError(
                    f"Tool binding {spec.name!r} has invalid parameter {parameter!r}; "
                    "tool binding parameters must be valid Python identifiers"
                )
        if namespace in _TOOL_NAMESPACE_RESERVED:
            raise ValueError(f"Tool namespace {namespace!r} in {spec.name!r} is reserved")
        if method in _TOOL_METHOD_RESERVED:
            raise ValueError(f"Tool method {method!r} in {spec.name!r} is reserved")
        binding = (namespace, method)
        if binding in seen:
            raise ValueError(f"Duplicate tool binding name: {namespace}.{method}")
        seen.add(binding)
