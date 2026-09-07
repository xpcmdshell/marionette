from __future__ import annotations

from importlib.metadata import version

MSGPACK_PACKAGE = f"msgpack=={version('msgpack')}"
UV_PACKAGE = f"uv=={version('uv')}"
WORKER_PACKAGES = (MSGPACK_PACKAGE, UV_PACKAGE)

__all__ = ["MSGPACK_PACKAGE", "UV_PACKAGE", "WORKER_PACKAGES"]
