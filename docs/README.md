# Marionette documentation

[Project overview](../README.md)

Marionette gives agents a persistent Python interpreter with host-provided tools,
stored artifacts, and reusable workflows. These guides cover the APIs and
configuration behind the examples on the project landing page.

## Start here

- [Python getting started](getting-started.md): create a runtime, open a session,
  expose tools, and keep results across executions.
- [Agent frameworks](integrations.md): bind an interpreter to an existing agent
  (LangChain / Deep Agents, Pydantic AI, OpenAI Agents SDK, GitHub Copilot SDK).
- [Use with a coding agent](mcp.md): launch the MCP server, connect an agent, and
  configure execution deadlines and dependency permissions.
- [Agent getting-started resource](../src/marionette/getting_started.md): the concise
  Python guide exposed to agents over MCP.

## Build on the runtime

- [Lifecycle and execution](runtime.md): session ownership, scoped streaming,
  results, failures, cancellation, and concurrency.
- [Capabilities and storage](capabilities.md): tool providers, workflows, artifacts,
  dependencies, Redis storage, policy, and audit.
- [Declarative tool definitions](tool-definitions.md): YAML/JSON schemas for CLI, HTTP,
  and MCP tools plus `marionette-tools` validation.

## Choose an execution environment

- [Execution environments](execution.md): local Python, Pyodide, Microsandbox, Sprite setup,
  remote workers, and their capability boundaries.
- [Modal sandboxes](modal.md): setup, authentication, package provisioning, and
  lifecycle controls for managed cloud execution.
- [Hosted runtimes](deployment.md): remote workers versus hosted runtime clients,
  server configuration, and container deployment.

## Runnable examples

Run example commands from the repository root. Each example's guide or command
help describes its prerequisites and available options.

- [Examples index](../examples/README.md): framework integrations, a plain ReAct loop,
  quickstart, policy/audit, and hosted deployment.
- [Quickstart](../examples/quickstart.py): a declarative tool, workflow, artifact,
  and local Python session.
- [Policy and audit](../examples/production_policy.py): tool middleware and audit
  evidence.
- [Copilot SDK agent](../examples/copilot_sdk_agent/README.md): a coding agent using
  Marionette as a tool.
- [Hosted deployment](../examples/hosted_deployment/README.md): an authenticated
  satellite with Redis persistence and a Docker Compose example.
