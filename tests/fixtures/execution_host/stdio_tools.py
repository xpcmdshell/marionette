from __future__ import annotations

import platform
from pathlib import Path

from mcp.server.fastmcp import FastMCP

server = FastMCP("backend-tools")


@server.tool()
def identity() -> dict[str, str]:
    return {"system": platform.system(), "cwd": str(Path.cwd())}


if __name__ == "__main__":
    server.run()
