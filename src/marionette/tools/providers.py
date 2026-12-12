from __future__ import annotations

import asyncio
import contextlib
import fnmatch
import http.cookiejar
import inspect
import json
import keyword
import os
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Any, get_args, get_origin, get_type_hints, overload
from urllib.parse import quote, urlencode, urljoin, urlsplit

import httpx
import yaml

from marionette.executors._process import _terminate_process
from marionette.tools.registry import ToolContext, ToolProvider, ToolRequest, ToolResult, ToolSpec


def _format_annotation(annotation: Any) -> str:
    if isinstance(annotation, str):
        return annotation
    return inspect.formatannotation(annotation)


def _resolve_annotation(raw_hint: Any, *, globalns: dict[str, Any], localns: dict[str, Any]) -> Any:
    if not isinstance(raw_hint, str):
        return raw_hint
    try:
        return eval(raw_hint, globalns, localns)
    except Exception:
        return None


def _extract_parameter_docs(
    function: Callable[..., Any], parameter_names: Sequence[str]
) -> dict[str, Any]:
    """Extract descriptions from Annotated[...] and JSON schemas from Pydantic-like models."""
    globalns = getattr(function, "__globals__", None)
    localns: dict[str, Any] = {}
    with contextlib.suppress(Exception):
        localns = dict(inspect.getclosurevars(function).nonlocals)
    try:
        hints: dict[str, Any] = dict(
            get_type_hints(function, globalns, localns, include_extras=True)
        )
    except Exception:
        target = function if inspect.isroutine(function) else type(function).__call__
        fallback_globals = (
            globalns if globalns is not None else (getattr(target, "__globals__", None) or {})
        )
        raw = getattr(function, "__annotations__", None)
        if raw is None:
            raw = getattr(target, "__annotations__", None) or {}
        hints = {
            name: _resolve_annotation(raw[name], globalns=fallback_globals, localns=localns)
            for name in parameter_names
            if name in raw
        }
    docs: dict[str, Any] = {}
    for name in parameter_names:
        hint = hints.get(name)
        if hint is None:
            continue
        entry: dict[str, Any] = {}
        base_type = hint
        if get_origin(hint) is Annotated:
            args = get_args(hint)
            if args:
                base_type = args[0]
                for extra in args[1:]:
                    if isinstance(extra, str) and extra.strip():
                        entry.setdefault("description", extra.strip())
                    else:
                        desc = getattr(extra, "description", None)
                        if isinstance(desc, str) and desc.strip():
                            entry.setdefault("description", desc.strip())
        # Duck-type Pydantic BaseModel (v2) without adding pydantic as a core dependency.
        schema_fn = getattr(base_type, "model_json_schema", None)
        if callable(schema_fn):
            with contextlib.suppress(Exception):
                schema = schema_fn()
                if isinstance(schema, Mapping):
                    entry["schema"] = dict(schema)
        if entry:
            docs[name] = entry
    return docs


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
    namespace: str | None
    name: str | None = None
    description: str | None = None
    tags: tuple[str, ...] = ()


@overload
def tool[F: Callable[..., Any]](
    function_or_namespace: F,
    *,
    name: str | None = None,
    description: str | None = None,
    tags: Sequence[str] = (),
) -> F: ...


@overload
def tool[**P, R](
    function_or_namespace: str | None = None,
    *,
    namespace: str | None = None,
    name: str | None = None,
    description: str | None = None,
    tags: Sequence[str] = (),
) -> Callable[[Callable[P, R]], Callable[P, R]]: ...


def tool(
    function_or_namespace: Callable[..., Any] | str | None = None,
    *,
    namespace: str | None = None,
    name: str | None = None,
    description: str | None = None,
    tags: Sequence[str] = (),
) -> Any:
    """Mark a Python function as an agent-callable tool for ``ToolConfig.local(...)``.

    Use as ``@tool``, ``@tool("ops")``, or
    ``@tool(namespace="ops", name="status", description="...", tags=("read",))``.
    Without an explicit namespace, the function uses the group supplied to
    ``ToolConfig.local`` or ``"app"`` for an ungrouped function.
    The decorated function remains an ordinary Python callable.
    """
    if callable(function_or_namespace):
        if namespace is not None:
            raise TypeError("Pass namespace as a decorator argument, e.g. @tool('ops')")
        return _attach_tool_metadata(
            function_or_namespace,
            namespace=None,
            name=name,
            description=description,
            tags=tags,
        )

    if function_or_namespace is not None and namespace is not None:
        raise TypeError("Specify namespace positionally or by keyword, not both")

    resolved_namespace = function_or_namespace if function_or_namespace is not None else namespace
    if resolved_namespace is not None and (
        not isinstance(resolved_namespace, str) or not resolved_namespace.isidentifier()
    ):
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
    namespace: str | None,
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
            parameter_docs=_extract_parameter_docs(function, parameters),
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
    end_of_options: bool = False

    def required_parameters(self) -> tuple[str, ...]:
        return self.parameters if self.required is None else self.required


class _NoStoreCookieJar(http.cookiejar.CookieJar):
    """Disable implicit response cookie persistence across multi-tenant HTTP tool calls."""

    def extract_cookies(self, response: Any, request: Any) -> None:
        del response, request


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
        _validate_cli_request_arguments(command, request.arguments)
        # Fixed operator presets (keys not exposed in command.parameters) cannot be
        # overridden by callers; parameter defaults listed in parameters remain overridable.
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
        # Follow only same-origin redirects manually and disable implicit cookie storage
        # so neither custom auth headers nor upstream Set-Cookie sessions leak across principals.
        self._client = httpx.AsyncClient(
            timeout=timeout, follow_redirects=False, cookies=_NoStoreCookieJar()
        )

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
                query_params[str(spec.get("name") or key)] = arguments[key]
            elif location == "body":
                body_params[str(spec.get("name") or key)] = arguments[key]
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
        response = await self._request_same_origin(method, url, content=body, headers=headers)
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

    async def _request_same_origin(
        self,
        method: str,
        url: str,
        *,
        content: bytes | None,
        headers: httpx.Headers,
    ) -> httpx.Response:
        current_method = method
        current_body = content
        current_headers = httpx.Headers(headers)
        try:
            expected_origin = _httpx_origin(httpx.URL(self.base_url))
            current_url = httpx.URL(url)
        except httpx.InvalidURL as exc:
            raise RuntimeError(
                f"HTTP tool {self.namespace} constructed invalid URL: {exc}"
            ) from exc
        if current_url.userinfo or _httpx_origin(current_url) != expected_origin:
            raise RuntimeError(
                f"HTTP tool {self.namespace} refused request outside configured base_url origin"
            )
        for _ in range(10):
            response = await self._client.request(
                current_method, current_url, content=current_body, headers=current_headers
            )
            if response.status_code not in {301, 302, 303, 307, 308}:
                return response
            location = response.headers.get("location")
            if not location:
                return response
            try:
                next_url = current_url.join(location)
            except httpx.InvalidURL as exc:
                raise RuntimeError(
                    f"HTTP tool {self.namespace} refused malformed redirect location {location!r}"
                ) from exc
            if next_url.userinfo or _httpx_origin(next_url) != expected_origin:
                raise RuntimeError(
                    f"HTTP tool {self.namespace} refused cross-origin redirect from "
                    f"{current_url} to {next_url}"
                )
            if (response.status_code == 303 and current_method != "HEAD") or (
                response.status_code in {301, 302} and current_method == "POST"
            ):
                current_method = "GET"
                current_body = None
                for drop_header in ("content-type", "content-length", "transfer-encoding"):
                    current_headers.pop(drop_header, None)
            current_url = next_url
        raise RuntimeError(f"HTTP tool {self.namespace} exceeded maximum same-origin redirects")

    def _url(
        self, endpoint: HTTPEndpoint, arguments: dict[str, Any], query_params: Mapping[str, Any]
    ) -> str:
        path = endpoint.path
        for parameter in _path_parameters(path):
            if parameter not in arguments:
                raise ValueError(f"Missing required path parameter: {parameter}")
            raw_value = str(arguments[parameter])
            if (
                raw_value in {".", ".."}
                or "/" in raw_value
                or "\\" in raw_value
                or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw_value)
            ):
                raise ValueError(
                    f"Invalid path parameter {parameter!r} for HTTP tool "
                    f"{self.namespace}.{endpoint.name}: dot-segments, slashes, and control characters are not allowed"
                )
            path = path.replace("{" + parameter + "}", quote(raw_value, safe=""))
        # Also validate post-substitution segments against compound dot-segments like /{a}.{b}/.
        if any(segment in {".", ".."} for segment in path.split("/")):
            raise ValueError(
                f"Invalid path for HTTP tool {self.namespace}.{endpoint.name}: "
                "dot-segments are not allowed"
            )
        url = self.base_url + path
        if query_params:
            url += "?" + urlencode(query_params, doseq=True)
        return url

    @classmethod
    def from_openapi(
        cls,
        namespace: str,
        spec: Mapping[str, Any] | str | Path,
        *,
        base_url: str | None = None,
        include: Sequence[str] = (),
        exclude: Sequence[str] = (),
        read_only: bool = False,
        allow_all: bool = False,
        operation_names: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        auth: HTTPAuthResolver | None = None,
        description: str = "",
        timeout: float = 30.0,
        tags: Sequence[str] = ("http", "openapi"),
    ) -> HTTPToolProvider:
        """Build an HTTPToolProvider from an OpenAPI 3.x specification dict, file, or URL.

        Requires at least one of ``include``, ``read_only=True``, or ``allow_all=True``
        so large APIs are not accidentally exposed wholesale.
        """
        if isinstance(include, (str, bytes)) or not isinstance(include, Sequence):
            raise TypeError("include must be a sequence of route patterns like 'GET /items/*'")
        if isinstance(exclude, (str, bytes)) or not isinstance(exclude, Sequence):
            raise TypeError("exclude must be a sequence of route patterns like 'DELETE *'")
        if not include and not read_only and not allow_all:
            raise ValueError(
                "HTTPToolProvider.from_openapi requires include=[...], read_only=True, "
                "or explicit allow_all=True to avoid exposing an entire OpenAPI spec accidentally"
            )

        document = _load_openapi_document(spec, timeout=timeout)
        if document.get("swagger") is not None and document.get("openapi") is None:
            raise ValueError(
                "HTTPToolProvider.from_openapi supports OpenAPI 3.x specs; Swagger 2.0 is not supported"
            )
        resolved_base = base_url
        if resolved_base is None:
            servers = document.get("servers")
            if isinstance(servers, list) and servers and isinstance(servers[0], Mapping):
                server_url = str(servers[0].get("url") or "").strip()
                if server_url:
                    parsed_server = urlsplit(server_url)
                    if parsed_server.scheme in {"http", "https"} and parsed_server.netloc:
                        resolved_base = server_url
                    elif isinstance(spec, str) and spec.startswith(("http://", "https://")):
                        resolved_base = urljoin(spec, server_url)
                    else:
                        raise ValueError(
                            f"base_url is required when servers[0].url ({server_url!r}) is relative "
                            "and spec is not an HTTP(S) URL"
                        )
        if not resolved_base:
            raise ValueError(
                "base_url is required when the OpenAPI spec does not define servers[0].url"
            )

        raw_info = document.get("info")
        info = raw_info if isinstance(raw_info, Mapping) else {}
        resolved_description = description or str(
            info.get("description") or info.get("title") or ""
        )
        name_overrides = dict(operation_names or {})
        paths = document.get("paths")
        if not isinstance(paths, Mapping):
            raise ValueError("OpenAPI spec must define a 'paths' mapping")

        http_methods = ("get", "head", "post", "put", "patch", "delete")
        endpoints: list[HTTPEndpoint] = []
        seen_names: set[str] = set()
        for route_path, raw_item in paths.items():
            if not isinstance(route_path, str) or not isinstance(raw_item, Mapping):
                continue
            path_item = _resolve_openapi_ref(document, raw_item)
            if not isinstance(path_item, Mapping):
                continue
            path_level_params = path_item.get("parameters") or []
            for method in http_methods:
                raw_op = path_item.get(method)
                if not isinstance(raw_op, Mapping):
                    continue
                upper = method.upper()
                if read_only and upper not in {"GET", "HEAD"}:
                    continue
                route_key = f"{upper} {route_path}"
                if include and not any(
                    fnmatch.fnmatchcase(route_key, pattern) for pattern in include
                ):
                    continue
                if exclude and any(fnmatch.fnmatchcase(route_key, pattern) for pattern in exclude):
                    continue

                op = _resolve_openapi_ref(document, raw_op)
                if not isinstance(op, Mapping):
                    continue
                op_id = str(op.get("operationId") or "").strip()
                raw_name = (
                    name_overrides.get(route_key)
                    or (name_overrides.get(op_id) if op_id else None)
                    or op_id
                    or f"{method}_{route_path}"
                )
                endpoint_name = _normalize_openapi_identifier(raw_name, avoid=("list",))
                if endpoint_name in seen_names:
                    raise ValueError(
                        f"Duplicate OpenAPI endpoint name {endpoint_name!r} for {route_key}; "
                        "pass operation_names={...} to disambiguate"
                    )
                seen_names.add(endpoint_name)
                endpoints.append(
                    _openapi_operation_to_endpoint(
                        document=document,
                        name=endpoint_name,
                        method=upper,
                        route_path=route_path,
                        path_params=path_level_params,
                        operation=op,
                    )
                )

        if not endpoints:
            raise ValueError(
                "No OpenAPI operations matched the configured include/exclude/read_only filters"
            )
        return cls(
            namespace=namespace,
            base_url=resolved_base,
            endpoints=endpoints,
            description=resolved_description,
            headers=headers,
            auth=auth,
            timeout=timeout,
            tags=tags,
        )


def _load_openapi_document(
    spec: Mapping[str, Any] | str | Path, *, timeout: float
) -> Mapping[str, Any]:
    if isinstance(spec, Mapping):
        return spec
    if isinstance(spec, str) and spec.startswith(("http://", "https://")):
        response = httpx.get(spec, timeout=timeout, follow_redirects=True)
        response.raise_for_status()
        raw_text = response.text
    else:
        path = Path(spec).expanduser().resolve()
        if not path.is_file():
            raise FileNotFoundError(f"OpenAPI spec file not found: {path}")
        raw_text = path.read_text(encoding="utf-8")
    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError:
        parsed = yaml.safe_load(raw_text)
    if not isinstance(parsed, Mapping):
        raise ValueError("OpenAPI specification must decode to a mapping object")
    return parsed


def _resolve_openapi_ref(
    document: Mapping[str, Any], value: Any, *, seen: frozenset[str] = frozenset()
) -> Any:
    if not isinstance(value, Mapping):
        return value
    ref = value.get("$ref")
    if not isinstance(ref, str):
        return value
    if not ref.startswith("#/"):
        raise ValueError(f"Only local OpenAPI $ref pointers (#/...) are supported, got {ref!r}")
    if ref in seen:
        return {}
    current: Any = document
    for raw_part in ref[2:].split("/"):
        part = raw_part.replace("~1", "/").replace("~0", "~")
        if not isinstance(current, Mapping) or part not in current:
            raise ValueError(f"Unresolvable OpenAPI $ref: {ref!r}")
        current = current[part]
    return _resolve_openapi_ref(document, current, seen=seen | {ref})


def _normalize_openapi_identifier(raw: str, *, avoid: Sequence[str] = ()) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_]+", "_", raw.strip()).strip("_")
    if not cleaned:
        raise ValueError(f"Cannot derive a valid Python identifier from {raw!r}")
    if cleaned[0].isdigit():
        cleaned = f"op_{cleaned}"
    while keyword.iskeyword(cleaned) or cleaned in avoid or cleaned.startswith("_"):
        cleaned = cleaned.lstrip("_") or "param"
        if keyword.iskeyword(cleaned) or cleaned in avoid:
            cleaned = f"{cleaned}_"
    return cleaned


def _openapi_operation_to_endpoint(
    *,
    document: Mapping[str, Any],
    name: str,
    method: str,
    route_path: str,
    path_params: Sequence[Any],
    operation: Mapping[str, Any],
) -> HTTPEndpoint:
    param_config: dict[str, dict[str, Any]] = {}
    ordered_params: list[str] = []
    required_params: list[str] = []
    resolved_path = route_path

    def allocate_param_name(candidate: str, *, location: str) -> str:
        if candidate not in param_config:
            return candidate
        disambiguated = _normalize_openapi_identifier(f"{location}_{candidate}", avoid=("self",))
        suffix = 2
        while disambiguated in param_config:
            disambiguated = f"{location}_{candidate}_{suffix}"
            suffix += 1
        return disambiguated

    def add_param(
        param_name: str,
        *,
        location: str,
        required: bool,
        wire_name: str,
        header_name: str | None = None,
    ) -> str:
        final_name = allocate_param_name(param_name, location=location)
        ordered_params.append(final_name)
        spec_entry: dict[str, Any] = {"in": location}
        if header_name is not None:
            spec_entry["header"] = header_name
        elif location in {"query", "body"} and wire_name != final_name:
            spec_entry["name"] = wire_name
        param_config[final_name] = spec_entry
        if required and final_name not in required_params:
            required_params.append(final_name)
        return final_name

    combined = [*path_params, *(operation.get("parameters") or ())]
    for raw_param in combined:
        param = _resolve_openapi_ref(document, raw_param)
        if not isinstance(param, Mapping):
            continue
        location = str(param.get("in") or "")
        if location not in {"path", "query", "header"}:
            continue
        wire_name = str(param.get("name") or "").strip()
        if not wire_name:
            continue
        py_name = _normalize_openapi_identifier(wire_name, avoid=("self",))
        is_required = location == "path" or bool(param.get("required", False))
        final_name = add_param(
            py_name,
            location=location,
            required=is_required,
            wire_name=wire_name,
            header_name=wire_name if location == "header" else None,
        )
        if location == "path" and final_name != wire_name:
            resolved_path = resolved_path.replace("{" + wire_name + "}", "{" + final_name + "}")

    raw_body = operation.get("requestBody")
    if isinstance(raw_body, Mapping):
        body = _resolve_openapi_ref(document, raw_body)
        body_is_required = bool(body.get("required", False)) if isinstance(body, Mapping) else False
        content = body.get("content") if isinstance(body, Mapping) else None
        if isinstance(content, Mapping):
            json_media = content.get("application/json")
            if isinstance(json_media, Mapping):
                schema = _resolve_openapi_ref(document, json_media.get("schema"))
                if isinstance(schema, Mapping):
                    body_required = set(schema.get("required") or ()) if body_is_required else set()
                    properties = schema.get("properties")
                    if isinstance(properties, Mapping):
                        for prop_name in properties:
                            if not isinstance(prop_name, str) or not prop_name.strip():
                                continue
                            py_name = _normalize_openapi_identifier(prop_name, avoid=("self",))
                            add_param(
                                py_name,
                                location="body",
                                required=prop_name in body_required,
                                wire_name=prop_name,
                            )

    op_tags = tuple(
        str(tag) for tag in (operation.get("tags") or ()) if isinstance(tag, str) and tag.strip()
    )
    summary = str(operation.get("summary") or operation.get("description") or "").strip()
    return HTTPEndpoint(
        name=name,
        method=method,
        path=resolved_path,
        description=summary,
        parameters=tuple(ordered_params),
        required=tuple(required_params),
        tags=_merge_tags(("http", "openapi"), op_tags),
        param_config=param_config,
    )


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


def _validate_cli_request_arguments(
    command: CLICommand,
    request_arguments: Mapping[str, Any],
) -> None:
    """Validate caller-supplied arguments strictly against the command's public parameters."""
    if command.parameters or command.preset or (not command.options and not command.positionals):
        allowed = set(command.parameters)
    else:
        allowed = set(command.options) | {str(item["name"]) for item in command.positionals}
    unexpected = sorted(str(key) for key in request_arguments if str(key) not in allowed)
    if unexpected:
        raise ValueError(f"Unexpected argument(s) for CLI tool: {', '.join(unexpected)}")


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


def _httpx_origin(url: httpx.URL) -> tuple[str, str, int | None]:
    scheme = url.scheme.lower()
    host = (url.host or "").lower()
    port = url.port
    if port is None:
        if scheme == "http":
            port = 80
        elif scheme == "https":
            port = 443
    return (scheme, host, port)


def _check_cli_value(name: str, value: str) -> str:
    if "\x00" in value:
        raise ValueError(f"CLI argument {name!r} must not contain NUL bytes")
    return value


def _append_default_cli_args(argv: list[str], arguments: Mapping[str, Any]) -> None:
    for key, value in arguments.items():
        if value is None or value is False:
            continue
        flag = "--" + key.replace("_", "-")
        if value is True:
            argv.append(flag)
        elif isinstance(value, list | tuple):
            for item in value:
                argv.extend([flag, _check_cli_value(str(key), str(item))])
        else:
            argv.extend([flag, _check_cli_value(str(key), str(value))])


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
                argv.extend([flag, _check_cli_value(name, str(item))])
        else:
            argv.extend([flag, _check_cli_value(name, str(value))])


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
    positional_values: list[str] = []
    for positional in positionals:
        name = str(positional["name"])
        if name in arguments and arguments[name] is not None:
            rendered = _check_cli_value(name, str(arguments[name]))
            if (
                rendered.startswith("-")
                and not command.end_of_options
                and not bool(positional.get("allow_leading_dash", False))
            ):
                raise ValueError(
                    f"CLI positional argument {name!r} cannot start with '-' "
                    "(configure end_of_options=True or allow_leading_dash=True if intended)"
                )
            positional_values.append(rendered)
    if positional_values:
        if command.end_of_options:
            argv.append("--")
        argv.extend(positional_values)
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
    is_error = bool(getattr(result, "isError", False))
    structured = getattr(result, "structuredContent", None)
    if is_error:
        detail = _extract_mcp_content(result)
        raise RuntimeError(f"MCP tool call failed: {detail if detail is not None else structured}")
    if structured is not None:
        return structured
    if hasattr(result, "content"):
        return _extract_mcp_content(result)
    return _object_to_dict(result)


def _extract_mcp_content(result: Any) -> Any:
    content = getattr(result, "content", None)
    if not content:
        return None
    if len(content) == 1 and hasattr(content[0], "text"):
        text = content[0].text
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text
    return [item.text if hasattr(item, "text") else _object_to_dict(item) for item in content]


def _merge_tags(*tag_groups: Sequence[str]) -> tuple[str, ...]:
    tags: list[str] = []
    for group in tag_groups:
        for tag in group:
            if tag not in tags:
                tags.append(str(tag))
    return tuple(tags)
