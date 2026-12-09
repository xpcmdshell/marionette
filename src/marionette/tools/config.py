from __future__ import annotations

import importlib
import json
import os
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from marionette.tools.providers import (
    CLICommand,
    CLIToolProvider,
    HTTPEndpoint,
    HTTPToolProvider,
    _DeclarativeMCPToolProvider,
    _MCPTransportToolProvider,
    _path_parameters,
)
from marionette.tools.registry import ToolProvider

TOOL_DEFINITION_SUFFIXES = (".yaml", ".yml", ".json")
_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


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
    end_of_options = bool(definition.get("end_of_options", False))
    tags = ("cli", "yaml", *tuple(definition.get("tags") or ()))
    timeout = float(definition.get("timeout") or 30.0)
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
                tags=tags,
                timeout=timeout,
                options=schema_options,
                positionals=schema_positionals,
                env=env,
                cwd=cwd,
                end_of_options=bool(recipe.get("end_of_options", end_of_options)),
            )
    else:
        combined_schema = {
            **schema_options,
            **{str(item["name"]): item for item in schema_positionals},
        }
        commands["run"] = CLICommand(
            argv=argv,
            description=str(definition.get("description") or ""),
            parameters=(
                *schema_options.keys(),
                *(str(item["name"]) for item in schema_positionals),
            ),
            required=tuple(
                key
                for key, value in combined_schema.items()
                if bool(dict(value or {}).get("required", True))
                and "default" not in dict(value or {})
            ),
            tags=tags,
            timeout=timeout,
            preset={
                str(key): value["default"]
                for key, value in combined_schema.items()
                if "default" in value
            },
            options=schema_options,
            positionals=schema_positionals,
            env=env,
            cwd=cwd,
            end_of_options=end_of_options,
        )
    return CLIToolProvider(
        namespace=name,
        description=str(definition.get("description") or f"CLI tools from {definition_path.name}"),
        commands=commands,
        tags=tags,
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
    parameters = tuple(str(key) for key in params)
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
                f"Tool definition {definition_path} references missing environment variable "
                f"{env_name!r}"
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
                f"MCP tool definition {definition_path} must define either "
                "'transport' or 'session_factory'"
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


def _interpolate_env(value: str, definition_path: Path) -> str:
    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in os.environ:
            raise ValueError(
                f"Tool definition {definition_path} references missing environment variable "
                f"{name!r}"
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
