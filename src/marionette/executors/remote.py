from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from marionette.results import ErrorInfo, RunEvent, RunResult
from marionette.sandbox import Sandbox


class RemoteSatelliteError(RuntimeError):
    kind = "remote_error"


class RemoteSatelliteUnauthorizedError(RemoteSatelliteError):
    kind = "unauthorized"


@dataclass(frozen=True, slots=True)
class ContainerRunPlan:
    image: str
    host: str = "127.0.0.1"
    container_port: int = 8080
    host_port: int = 8080
    auth_token: str | None = None
    storage_mount: Path | str | None = None
    memory: str | None = None
    cpus: float | None = None
    runtime: str = "docker"

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.host_port}"

    def argv(self) -> list[str]:
        argv = [
            self.runtime,
            "run",
            "--rm",
            "-p",
            f"{self.host}:{self.host_port}:{self.container_port}",
        ]
        if self.auth_token is not None:
            argv.extend(["-e", f"MARIONETTE_AUTH_TOKEN={self.auth_token}"])
        if self.storage_mount is not None:
            argv.extend(["-v", f"{Path(self.storage_mount)}:/marionette/storage"])
        if self.memory is not None:
            argv.extend(["--memory", self.memory])
        if self.cpus is not None:
            argv.extend(["--cpus", str(self.cpus)])
        argv.append(self.image)
        return argv


@dataclass(frozen=True, slots=True)
class RemoteSatelliteExecutor:
    base_url: str
    auth_token: str | None = None
    request_timeout: float = 30.0

    async def open(self, **_: Any) -> RemoteSatelliteSession:
        response = await self._request("POST", "/sessions", {"session_id": f"remote-{uuid4()}"})
        return RemoteSatelliteSession(executor=self, session_id=str(response["session_id"]))

    def capabilities(self, sandbox: Sandbox | None = None) -> dict[str, Any]:
        del sandbox
        return {
            "executor": "remote-satellite",
            "transport": "http",
            "auth": "bearer-token" if self.auth_token else "none",
            "enforced": {
                "files": "satellite",
                "network": "satellite",
                "commands": "satellite",
                "resources": "satellite",
            },
        }

    async def _request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        return await asyncio.to_thread(self._request_sync, method, path, body)

    def _request_sync(self, method: str, path: str, body: dict[str, Any] | None) -> dict[str, Any]:
        data = None if body is None else json.dumps(body).encode()
        headers = {"content-type": "application/json"}
        if self.auth_token:
            headers["authorization"] = f"Bearer {self.auth_token}"
        request = Request(
            self.base_url.rstrip("/") + path,
            data=data,
            headers=headers,
            method=method,
        )
        try:
            with urlopen(request, timeout=self.request_timeout) as response:
                return dict(json.loads(response.read().decode()))
        except HTTPError as exc:
            payload = json.loads(exc.read().decode() or "{}")
            if exc.code == 401:
                raise RemoteSatelliteUnauthorizedError(str(payload.get("message") or "Unauthorized")) from exc
            raise RemoteSatelliteError(str(payload.get("message") or f"HTTP {exc.code}")) from exc


@dataclass(slots=True)
class RemoteSatelliteSession:
    executor: RemoteSatelliteExecutor
    session_id: str

    async def run(self, code: str, *, timeout: float | None) -> RunResult:
        response = await self.executor._request("POST", f"/sessions/{self.session_id}/run", {"code": code, "timeout": timeout})
        return _deserialize_result(response)

    async def close(self) -> None:
        await self.executor._request("DELETE", f"/sessions/{self.session_id}", None)


def _deserialize_result(value: dict[str, Any]) -> RunResult:
    error_data = value.get("error")
    events = tuple(RunEvent(kind=str(event["kind"]), data=dict(event.get("data") or {})) for event in value.get("events") or ())
    return RunResult(
        status=str(value.get("status") or "error"),
        value=value.get("value"),
        stdout=str(value.get("stdout") or ""),
        stderr=str(value.get("stderr") or ""),
        error=None if error_data is None else ErrorInfo(**dict(error_data)),
        events=events,
    )
