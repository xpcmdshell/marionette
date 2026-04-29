from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from marionette import AuditLog, CodeRuntime, PolicyDecision, PythonToolProvider, policy_middleware


async def status(scope: str) -> str:
    return f"{scope}:status"


async def secret(scope: str) -> str:
    return f"{scope}:secret"


async def run(workspace: Path) -> dict[str, object]:
    audit_log = AuditLog()

    def policy(request, _context):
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

    runtime = CodeRuntime.from_base(
        workspace,
        venv="none",
        tools=[PythonToolProvider(namespace="ops", functions={"status": status, "secret": secret})],
        middleware=[policy_middleware(policy, audit_log=audit_log)],
    )

    async with runtime:
        allowed = await runtime.run('await tools.ops.status(scope="public")')
        denied = await runtime.run('await tools.ops.secret(scope="private")')

    denied_rule = None
    entries = audit_log.entries()
    for event in entries:
        if event["kind"] == "tool.policy.denied":
            denied_rule = event["decision"]["rule_id"]

    return {
        "allowed": allowed.value,
        "denied_status": denied.status,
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
