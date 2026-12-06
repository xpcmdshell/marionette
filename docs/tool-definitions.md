# Declarative tool definitions

[Documentation](README.md) · [Capabilities and storage](capabilities.md)

Store CLI, HTTP, and MCP tool definitions as `.yaml`, `.yml`, or `.json` files in a directory and load them with `ToolConfig.directory("./tools")` (or `Runtime.from_base(".marionette")`, which loads `.marionette/tools`).

Each file defines one tool namespace (`name`) exposed to scripts as `tools.<name>.<callable>(...)` and to host code as `session.tools.call("<name>.<callable>", {...})`.

## Validate and inspect definitions

Check syntax, environment variables, and generated Python bindings before starting a session:

```bash
marionette-tools validate .marionette/tools
marionette-tools inspect .marionette/tools
```

## Environment variable interpolation

String fields support `${VAR_NAME}` placeholders resolved from the execution host's environment when the tool registry initializes. Missing variables raise a configuration error rather than substituting an empty string.

For VM and container executors (`MicrosandboxPython`, `ModalPython`, `SpritePython`), pass required variables explicitly through `env={...}` on the executor; application-host variables are not inherited.

---

## CLI tools (`type: cli`)

`type` defaults to `cli` when omitted. Expose either a single `run` callable backed by `schema`, or named `recipes` sharing one base command.

### Named recipes

```yaml
name: text
type: cli
description: Text formatting utilities
command:
  - python3
  - /opt/tools/slugify.py
timeout: 30
recipes:
  slugify:
    description: Convert a title into a URL slug
    params:
      text:
        required: true
      prefix:
        default: ""
```

Guest usage:

```python
slug = await tools.text.slugify(text="Release Notes")
```

### Options and positional arguments

Use `schema` to control flag spelling (`flag`, `short`), boolean flags, repeatable `array` options, and positional arguments:

```yaml
name: search
type: cli
description: Search files with ripgrep
command: rg
args:
  - --json
cwd: /workspace
env:
  RIPGREP_CONFIG_PATH: "${RG_CONFIG}"
schema:
  options:
    ignore_case:
      short: i
      type: boolean
      required: false
    glob:
      flag: --glob
      type: array
      required: false
  positional:
    - name: pattern
      required: true
    - name: path
      default: "."
```

- Without `recipes`, the provider exposes a single `run` callable (for example `await tools.search.run(pattern="TODO", ignore_case=True)`).
- Option values default to `--<param-name>` with underscores replaced by hyphens.
- If stdout is valid JSON, the parsed value is returned; otherwise the trimmed string is returned. Non-zero exit codes raise a tool error with stderr attached.

---

## HTTP tools (`type: http`)

```yaml
name: github
type: http
description: Internal release API
base_url: "https://api.example.com"
timeout: 30
auth:
  type: bearer
  env: API_TOKEN
headers:
  X-Client: marionette
endpoints:
  get_release:
    method: GET
    path: "/services/{service}/releases"
    description: Fetch recent releases for a service
    params:
      service:
        in: path
        required: true
      limit:
        in: query
        default: 10
  create_incident:
    method: POST
    path: "/incidents"
    description: Open a new incident record
    params:
      title:
        in: body
        required: true
      severity:
        in: body
        default: high
```

- Supported methods: `GET`, `POST`, `PUT`, `PATCH`, `DELETE`.
- `auth` supports `type: bearer` with either `env: VAR_NAME` or `token: "${VAR_NAME}"`.
- Parameter locations (`in`): `path`, `query`, `body`, or `header` (optional `header: X-Custom-Name` overrides the header key). When omitted, path placeholders default to `path`, `GET` parameters default to `query`, and other methods default to `body`.
- JSON responses are parsed automatically; non-JSON responses return decoded text.

---

## MCP server tools (`type: mcp`)

Expose tools from an external MCP server over `stdio`, `streamable_http`, or `sse`:

### Stdio MCP server

```yaml
name: exa
type: mcp
transport: stdio
description: Web search over MCP
command: npx
args:
  - -y
  - exa-mcp-server
env:
  EXA_API_KEY: "${EXA_API_KEY}"
timeout: 30
```

### Streamable HTTP MCP server

```yaml
name: weather
type: mcp
transport: streamable_http
description: Weather forecast service
url: "https://mcp.example.com/mcp"
headers:
  Authorization: "Bearer ${WEATHER_TOKEN}"
timeout: 30
sse_read_timeout: 300
```

MCP connections open on first use and close when their owning `Runtime` (for local executors) or `Session` (for VM/container executors) closes.
