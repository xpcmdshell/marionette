from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import os
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any
from urllib.parse import quote, urlencode

import httpx

from marionette.executors._process import _terminate_process
from marionette.tools.registry import ToolContext, ToolProvider, ToolRequest, ToolResult, ToolSpec


def _format_annotation(annotation: Any) -> str:
    if isinstance(annotation, str):
        return annotation
    return inspect.formatannotation(annotation)


def _format_signature(signature: inspect.Signature) -> str:
    parts: list[str] = []
    for parameter in signature.parameters.values():
        chunk = parameter.name
        if parameter.kind is inspect.Parameter.VAR_POSITIONAL:
            chunk = f"*{chunk}"
        elif parameter.kind is inspect.Parameter.VAR_KEYWORD:
            chunk = f"**{chunk}"
        if parameter.annotation is not inspect.Parameter.empty:
            chunk = f"{chunk}: {_format_annotation(parameter.annotation)}"
        if parameter.default is not inspect.Parameter.empty:
            chunk = f"{chunk} = {parameter.default!r}"
        parts.append(chunk)
    formatted = f"({', '.join(parts)})"
    if signature.return_annotation is not inspect.Signature.empty:
        formatted = f"{formatted} -> {_format_annotation(signature.return_annotation)}"
    return formatted


_TOOL_METADATA_ATTR = "__marionette_tool__"


@dataclass(frozen=True, slots=True)
class _ToolMetadata:
    namespace: str
    name: str | None = None
    description: str | None = None
    tags: tuple[str, ...] = ()


def tool(
    function_or_namespace: Callable[..., Any] | str | None = None,
    *,
    namespace: str | None = None,
    name: str | None = None,
    description: str | None = None,
    tags: Sequence[str] = (),
) -> Any:
    """Mark a Python function as an agent-callable tool for ``ToolConfig.local(...)``.

    Use as ``@tool`` (default namespace ``"app"``), ``@tool("ops")``, or
    ``@tool(namespace="ops", name="status", description="...", tags=("read",))``.
    The decorated function remains an ordinary Python callable.
    """
    if callable(function_or_namespace):
        if namespace is not None:
            raise TypeError("Pass namespace as a decorator argument, e.g. @tool('ops')")
        return _attach_tool_metadata(
            function_or_namespace,
            namespace="app",
            name=name,
            description=description,
            tags=tags,
        )

    if function_or_namespace is not None and namespace is not None:
        raise TypeError("Specify namespace positionally or by keyword, not both")

    resolved_namespace = (
        function_or_namespace
        if isinstance(function_or_namespace, str)
        else ("app" if namespace is None else namespace)
    )
    if not isinstance(resolved_namespace, str) or not resolved_namespace.isidentifier():
        raise ValueError(f"Tool namespace {resolved_namespace!r} must be a valid Python identifier")

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        return _attach_tool_metadata(
            fn,
            namespace=resolved_namespace,
            name=name,
            description=description,
            tags=tags,
        )

    return decorator


def _attach_tool_metadata(
    fn: Callable[..., Any],
    *,
    namespace: str,
    name: str | None,
    description: str | None,
    tags: Sequence[str],
) -> Callable[..., Any]:
    if not callable(fn):
        raise TypeError(f"@tool expects a callable, got {type(fn).__name__}")
    resolved_name = getattr(fn, "__name__", "") if name is None else name
    if not isinstance(resolved_name, str) or not resolved_name.isidentifier():
        raise ValueError(
            f"Tool name {resolved_name!r} must be a valid Python identifier; "
            "pass an explicit name for lambdas or callable objects"
        )
    metadata = _ToolMetadata(
        namespace=namespace,
        name=resolved_name,
        description=description,
        tags=tuple(tags),
    )
    setattr(fn, _TOOL_METADATA_ATTR, metadata)
    return fn


def _tool_metadata(obj: Any) -> _ToolMetadata | None:
    metadata = getattr(obj, _TOOL_METADATA_ATTR, None)
    return metadata if isinstance(metadata, _ToolMetadata) else None


class PythonToolProvider:
    def __init__(
        self,
        namespace: str,
        functions: Mapping[str, Callable[..., Any]] | Sequence[Callable[..., Any]] = (),
        *,
        description: str = "",
        tags: Sequence[str] = (),
    ) -> None:
        self.namespace = namespace
        self.functions: dict[str, Callable[..., Any]] = {}
        self._overrides: dict[str, tuple[str | None, tuple[str, ...]]] = {}
        self.description = description
        self.tags = tuple(tags)
        if isinstance(functions, Mapping):
            for name, fn in functions.items():
                self._register(name, fn)
        elif isinstance(functions, Sequence) and not isinstance(functions, (str, bytes)):
            for fn in functions:
                self._register(None, fn)
        else:
            raise TypeError(
                "functions must be a mapping of name -> callable or a sequence of callables"
            )

    def _register(
        self,
        name: str | None,
        function: Callable[..., Any],
        *,
        description: str | None = None,
        tags: Sequence[str] = (),
    ) -> None:
        if not callable(function):
            raise TypeError(
                f"PythonToolProvider tool must be callable, got {type(function).__name__}"
            )
        meta = _tool_metadata(function)
        resolved = (
            (meta.name if meta is not None and meta.name else getattr(function, "__name__", ""))
            if name is None
            else name
        )
        if not isinstance(resolved, str) or not resolved.isidentifier():
            raise ValueError(
                f"Tool name {resolved!r} must be a valid Python identifier; "
                "pass an explicit name for lambdas or callable objects"
            )
        if resolved in self.functions:
            raise ValueError(
                f"Duplicate tool function {resolved!r} in namespace {self.namespace!r}"
            )
        resolved_description = (
            description
            if description is not None
            else (meta.description if meta is not None else None)
        )
        resolved_tags = _merge_tags(meta.tags if meta is not None else (), tags)
        self.functions[resolved] = function
        self._overrides[resolved] = (resolved_description, resolved_tags)

    def tool(
        self,
        function: Callable[..., Any] | None = None,
        *,
        name: str | None = None,
        description: str | None = None,
        tags: Sequence[str] = (),
    ) -> Any:
        """Register a function on this provider as ``@provider.tool`` or ``@provider.tool(name=...)``."""

        def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
            self._register(name, fn, description=description, tags=tags)
            return fn

        if function is not None:
            return decorator(function)
        return decorator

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
        override_description, extra_tags = self._overrides.get(name, (None, ()))
        resolved_description = (
            override_description
            if override_description is not None
            else (inspect.getdoc(function) or "")
        )
        return ToolSpec(
            name=f"{self.namespace}.{name}",
            parameters=parameters,
            required=required,
            description=resolved_description,
            tags=_merge_tags(self.tags, extra_tags),
            namespace_description=self.description,
            signature=_format_signature(signature),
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


HTTPAuthResolver = Callable[
    [ToolRequest, ToolContext],
    Mapping[str, str] | Awaitable[Mapping[str, str]],
]


class HTTPToolProvider:
    def __init__(
        self,
        *,
        namespace: str,
        base_url: str,
        endpoints: Sequence[HTTPEndpoint],
        description: str = "",
        headers: Mapping[str, str] | None = None,
        auth: HTTPAuthResolver | None = None,
        timeout: float = 30.0,
        tags: Sequence[str] = ("http",),
    ) -> None:
        self.namespace = namespace
        self.base_url = base_url.rstrip("/")
        self.endpoints = {endpoint.name: endpoint for endpoint in endpoints}
        self.description = description
        self.headers = dict(headers or {})
        self.auth = auth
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
        endpoint_name = _local_tool_name(self.namespace, request.name)
        try:
            endpoint = self.endpoints[endpoint_name]
        except KeyError as exc:
            raise LookupError(f"Tool not found: {request.name}") from exc
        arguments = {**dict(endpoint.preset), **request.arguments}
        dynamic_headers: Mapping[str, str] = {}
        if self.auth is not None:
            resolved = self.auth(request, context)
            if inspect.isawaitable(resolved):
                resolved = await resolved
            dynamic_headers = dict(resolved)
        return ToolResult(value=await self._call(endpoint, arguments, dynamic_headers))

    async def _call(
        self,
        endpoint: HTTPEndpoint,
        arguments: dict[str, Any],
        dynamic_headers: Mapping[str, str] | None = None,
    ) -> Any:
        self._validate_http_arguments(endpoint, arguments)
        body = None
        method = endpoint.method.upper()
        body_params: dict[str, Any] = {}
        query_params = (
            dict(arguments.get("query_params") or {}) if endpoint.include_query_params else {}
        )
        headers = httpx.Headers(self.headers)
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
        # Apply dynamically resolved auth headers last (case-insensitively) so endpoint
        # header parameters cannot overwrite per-session credentials.
        for key, value in dict(dynamic_headers or {}).items():
            headers[str(key)] = str(value)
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
                f"HTTP tool {self.namespace}.{endpoint.name} failed with status "
                f"{response.status_code}: {response.text}"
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
                f"Unexpected argument(s) for HTTP tool {self.namespace}.{endpoint.name}: "
                f"{', '.join(unexpected)}"
            )
        for required in endpoint.required_parameters():
            if required not in arguments or arguments[required] is None:
                raise ValueError(
                    f"Missing required argument for HTTP tool {self.namespace}.{endpoint.name}: "
                    f"{required}"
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


def _local_tool_name(namespace: str, name: str) -> str:
    prefix = f"{namespace}."
    if not name.startswith(prefix):
        raise LookupError(f"Tool not found: {name}")
    return name.removeprefix(prefix)


def _validate_cli_arguments(
    command: CLICommand,
    arguments: Mapping[str, Any],
    options: Mapping[str, Mapping[str, Any]],
    positional_names: tuple[str, ...],
) -> None:
    allowed = set(command.parameters) | set(options) | set(positional_names)
    unexpected = sorted(str(key) for key in arguments if str(key) not in allowed)
    if unexpected:
        raise ValueError(f"Unexpected argument(s) for CLI tool: {', '.join(unexpected)}")
    for required in command.required_parameters():
        if required not in arguments or arguments[required] is None:
            raise ValueError(f"Missing required argument for CLI tool: {required}")


def _append_default_cli_args(argv: list[str], arguments: Mapping[str, Any]) -> None:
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


def _cli_option_flag(name: str, spec: Mapping[str, Any]) -> str:
    if spec.get("flag"):
        return str(spec["flag"])
    if spec.get("short"):
        return f"-{spec['short']}"
    return "--" + name.replace("_", "-")


def _append_schema_cli_options(
    argv: list[str],
    options: Mapping[str, Mapping[str, Any]],
    arguments: Mapping[str, Any],
) -> None:
    for name, spec in options.items():
        if name not in arguments:
            continue
        value = arguments[name]
        if value is None or value is False:
            continue
        flag = _cli_option_flag(name, spec)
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


def _build_cli_argv(command: CLICommand, arguments: Mapping[str, Any]) -> list[str]:
    argv = [str(part) for part in command.argv]
    options = {str(key): dict(value) for key, value in command.options.items()}
    positionals = [dict(value) for value in command.positionals]
    positional_names = tuple(str(item["name"]) for item in positionals)
    _validate_cli_arguments(command, arguments, options, positional_names)

    if not options and not positionals:
        _append_default_cli_args(argv, arguments)
        return argv

    _append_schema_cli_options(argv, options, arguments)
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
