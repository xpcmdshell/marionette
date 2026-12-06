from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any

from marionette import (
    AuditLog,
    LocalPython,
    PolicyDecision,
    PythonToolProvider,
    Runtime,
    ToolConfig,
    policy_middleware,
)


async def status(scope: str) -> str:
    return f"{scope}:status"


async def secret(scope: str) -> str:
    return f"{scope}:secret"


def make_policy(audit_log: AuditLog) -> Any:
    def policy(request: Any, _context: Any) -> PolicyDecision:
        if request.name == "ops.secret":
            return PolicyDecision.deny(
                rule_id="no-secrets",
                reason="agents may not read secrets",
                metadata={"tool": request.name},
            )
        return PolicyDecision.allow(
            rule_id="approved",
            reason="tool is allowed",
            metadata={"tool": request.name},
        )

    return policy_middleware(policy, audit_log=audit_log)


async def run(workspace: Path) -> dict[str, object]:
    audit_log = AuditLog()
    runtime = Runtime.from_base(
        workspace,
        allow_runtime_deps=False,
        tools=ToolConfig.local(
            [
                PythonToolProvider(
                    namespace="ops",
                    functions={"status": status, "secret": secret},
                )
            ],
            middleware=[make_policy(audit_log)],
        ),
    )

    async with runtime:
        async with runtime.session(
            executor=LocalPython(workdir=workspace / "work", python=sys.executable),
            timeout=10,
        ) as session:
            allowed = await session.run('await tools.ops.status(scope="public")')
            denied = await session.run('await tools.ops.secret(scope="private")')

    entries = audit_log.entries()
    denied_rule = next(
        (
            entry["decision"]["rule_id"]
            for entry in entries
            if entry["kind"] == "tool.policy.denied"
        ),
        None,
    )
    allowed.raise_for_status()
    return {
        "denied_status": denied.status,
        "denied_error_kind": None if denied.error is None else denied.error.kind,
        "audit_kinds": [entry["kind"] for entry in entries],
        "denied_rule": denied_rule,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Marionette production policy example.")
    parser.add_argument("--workspace", type=Path, default=Path(".marionette-production"))
    args = parser.parse_args()
    print(json.dumps(asyncio.run(run(args.workspace)), sort_keys=True))


if __name__ == "__main__":
    main()
