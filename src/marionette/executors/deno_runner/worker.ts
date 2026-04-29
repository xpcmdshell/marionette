import { loadPyodide } from "npm:pyodide@0.29.3";

type ToolManifest = {
  tools: Array<{
    name: string;
    parameters: string[];
    required: string[];
    description?: string;
    tags?: string[];
    namespace_description?: string;
  }>;
  workflows?: Array<Record<string, unknown>>;
};

const noop = () => {};
console.log = noop;
console.info = noop;
console.warn = noop;
console.debug = noop;
console.error = noop;

let pyodide: any = null;
let manifest: ToolManifest = { tools: [] };
let bindingsGeneration = 0;
let nextRpcId = 0;
let micropipLoaded = false;
const attemptedInstalls = new Set<string>();
const pendingRpc = new Map<string, { resolve: (value: unknown) => void; reject: (reason: Error) => void }>();

function packageDir(): string {
  const resolved = import.meta.resolve("npm:pyodide@0.29.3/pyodide.asm.js");
  if (!resolved.startsWith("file:")) return resolved.slice(0, resolved.lastIndexOf("/") + 1);
  const url = new URL(resolved);
  return decodeURIComponent(url.pathname).replace(/pyodide\.asm\.js$/, "");
}

async function boot(nextManifest: ToolManifest) {
  manifest = nextManifest;
  bindingsGeneration += 1;
  if (!pyodide) {
    const pyodidePackageDir = packageDir();
    pyodide = await loadPyodide({
      indexURL: pyodidePackageDir,
      packageBaseUrl: "https://cdn.jsdelivr.net/pyodide/v0.29.3/full/",
      packageCacheDir: pyodidePackageDir,
      stdout: noop,
      stderr: noop,
    });
    pyodide.globals.set("__marionette_host_call_js", hostCall);
    pyodide.globals.set("__marionette_install_package_js", installPackage);
    pyodide.globals.set("__marionette_install_packages_js", installPackages);
  }
  await installBindings();
}

async function installBindings() {
  pyodide.globals.set("__MARIONETTE_BINDINGS_CODE__", generateBindings(manifest));
  await pyodide.runPythonAsync("__MARIONETTE_BINDINGS_GENERATION__ = " + bindingsGeneration);
  await pyodide.runPythonAsync(pyodide.globals.get("__MARIONETTE_BINDINGS_CODE__"));
}

async function execute(code: string) {
  if (!pyodide) await boot(manifest);
  pyodide.globals.set("__MARIONETTE_CODE__", code);
  await pyodide.runPythonAsync(`
import ast
import asyncio
import io
import json
import sys
import traceback

__marionette_stdout__ = io.StringIO()
__marionette_stderr__ = io.StringIO()
__marionette_value__ = None
__marionette_error__ = None

async def __marionette_exec__(code: str):
    global __marionette_value__, __marionette_error__
    old_stdout, old_stderr = sys.stdout, sys.stderr
    sys.stdout, sys.stderr = __marionette_stdout__, __marionette_stderr__
    try:
        tree = ast.parse(code)
        if tree.body and isinstance(tree.body[-1], ast.Expr):
            statements = tree.body[:-1]
            expression = tree.body[-1].value
            if statements:
                module = ast.Module(body=statements, type_ignores=[])
                compiled = compile(module, "<marionette>", "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
                value = eval(compiled, globals(), globals())
                if asyncio.iscoroutine(value):
                    await value
            expr = compile(ast.Expression(expression), "<marionette>", "eval", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
            value = eval(expr, globals(), globals())
            if asyncio.iscoroutine(value):
                value = await value
            __marionette_value__ = value
        else:
            compiled = compile(tree, "<marionette>", "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
            value = eval(compiled, globals(), globals())
            if asyncio.iscoroutine(value):
                await value
            __marionette_value__ = None
    except Exception:
        __marionette_error__ = traceback.format_exc()
    finally:
        sys.stdout, sys.stderr = old_stdout, old_stderr

await __marionette_exec__(__MARIONETTE_CODE__)
`);

  let value: unknown = null;
  try {
    value = JSON.parse(String(pyodide.runPython("json.dumps(__marionette_value__)")));
  } catch {
    value = { repr: String(pyodide.runPython("repr(__marionette_value__)")), serializable: false };
  }
  return {
    stdout: String(pyodide.runPython("__marionette_stdout__.getvalue()") ?? ""),
    stderr: String(pyodide.runPython("__marionette_stderr__.getvalue()") ?? ""),
    value,
    error: pyodide.runPython("__marionette_error__"),
  };
}

function generateBindings(currentManifest: ToolManifest): string {
  const namespaces = new Map<string, Array<{ method: string; name: string; parameters: string[]; raw: Record<string, unknown> }>>();
  for (const tool of currentManifest.tools) {
    const [namespace, method] = splitToolName(tool.name);
    const tools = namespaces.get(namespace) ?? [];
    tools.push({ method, name: tool.name, parameters: tool.parameters, raw: tool as unknown as Record<string, unknown> });
    namespaces.set(namespace, tools);
  }
  const lines = [
    "from pyodide.ffi import to_js",
    "from js import Object",
    "import asyncio",
    "import json",
    "import pathlib",
    "",
    "pathlib.Path('/marionette/artifacts').mkdir(parents=True, exist_ok=True)",
    "",
    `_TOOL_MANIFEST = ${JSON.stringify(currentManifest.tools ?? [])}`,
    "",
    "def _tool_groups():",
    "    groups = {}",
    "    for tool in _TOOL_MANIFEST:",
    "        namespace = tool['name'].rsplit('.', 1)[0]",
    "        method = tool['name'].rsplit('.', 1)[1]",
    "        group = groups.setdefault(namespace, {'name': namespace, 'description': tool.get('namespace_description') or '', 'tags': [], 'callables': []})",
    "        for tag in list(tool.get('tags') or []):",
    "            if tag not in group['tags']:",
    "                group['tags'].append(tag)",
    "        group['callables'].append(_callable_summary(method, tool))",
    "    return [groups[name] for name in sorted(groups)]",
    "",
    "def _callable_summary(method, tool):",
    "    return {'name': method, 'description': tool.get('description') or '', 'parameters': list(tool.get('parameters') or []), 'required': list(tool.get('required') or []), 'tags': list(tool.get('tags') or [])}",
    "",
    "def _search_tools(query, limit=5):",
    "    tokens = {part.lower() for part in str(query).replace('_', ' ').split() if part}",
    "    matches = []",
    "    for group in _tool_groups():",
    "        text = ' '.join([group['name'], group.get('description') or '', ' '.join(group.get('tags') or []), ' '.join(c.get('description') or '' for c in group.get('callables') or [])]).lower()",
    "        score = sum(1 for token in tokens if token in text)",
    "        if score:",
    "            matches.append((score, group['name'], group))",
    "    matches.sort(key=lambda item: (-item[0], item[1]))",
    "    return [group for _, _, group in matches[:limit]]",
    "",
    "async def _marionette_call_tool(name, arguments):",
    "    result = await __marionette_host_call_js('tools', 'call', to_js({'name': name, 'arguments': arguments}, dict_converter=Object.fromEntries))",
    "    return result.to_py() if hasattr(result, 'to_py') else result",
    "",
    "async def _marionette_call_artifact(method, arguments):",
    "    result = await __marionette_host_call_js('artifacts', method, to_js(arguments, dict_converter=Object.fromEntries))",
    "    return result.to_py() if hasattr(result, 'to_py') else result",
    "",
    "async def _marionette_call_workflow(method, arguments):",
    "    result = await __marionette_host_call_js('workflows', method, to_js(arguments, dict_converter=Object.fromEntries))",
    "    return result.to_py() if hasattr(result, 'to_py') else result",
    "",
    "async def _marionette_call_deps(method, arguments):",
    "    result = await __marionette_host_call_js('deps', method, to_js(arguments, dict_converter=Object.fromEntries))",
    "    return result.to_py() if hasattr(result, 'to_py') else result",
    "",
    "async def _marionette_install_package(spec):",
    "    result = await __marionette_install_package_js(spec)",
    "    return result.to_py() if hasattr(result, 'to_py') else result",
    "",
    "async def _marionette_install_packages(specs):",
    "    result = await __marionette_install_packages_js(to_js(list(specs)))",
    "    return result.to_py() if hasattr(result, 'to_py') else result",
    "",
    "class _Tools:",
    "    async def call(self, name, arguments=None):",
    "        return await _marionette_call_tool(name, dict(arguments or {}))",
    "    async def list(self):",
    "        return _tool_groups()",
    "    async def search(self, query, limit=5):",
    "        return _search_tools(query, limit)",
  ];
  for (const [namespace, tools] of namespaces) {
    const className = `_Tools_${namespace}`;
    lines.push("", `class ${className}:`);
    lines.push(
      `    async def list(self):`,
      `        return [_callable_summary(tool['name'].rsplit('.', 1)[1], tool) for tool in _TOOL_MANIFEST if tool['name'].startswith(${JSON.stringify(namespace + ".")})]`,
    );
    for (const tool of tools) {
      const required = new Set(((tool.raw.required as string[] | undefined) ?? []).map(String));
      const orderedParameters = [
        ...tool.parameters.filter((parameter) => required.has(parameter)),
        ...tool.parameters.filter((parameter) => !required.has(parameter)),
      ];
      const params = orderedParameters.length
        ? ", " + orderedParameters.map((parameter) => required.has(parameter) ? parameter : `${parameter}=None`).join(", ")
        : "";
      const argLines = orderedParameters.flatMap((parameter) => {
        if (required.has(parameter)) return [`        arguments[${JSON.stringify(parameter)}] = ${parameter}`];
        return [`        if ${parameter} is not None:`, `            arguments[${JSON.stringify(parameter)}] = ${parameter}`];
      });
      lines.push(
        `    async def ${tool.method}(self${params}):`,
        `        arguments = {}`,
        ...argLines,
        `        return await _marionette_call_tool(${JSON.stringify(tool.name)}, arguments)`,
      );
    }
    lines.push("", `_Tools.${namespace} = ${className}()`);
  }
  lines.push(
    "",
    "class _Artifacts:",
    "    path = '/marionette/artifacts'",
    "    def _path_for(self, name):",
    "        root = pathlib.Path(self.path).resolve()",
    "        candidate = (root / name).resolve()",
    "        if root != candidate and root not in candidate.parents:",
    "            raise ValueError(f'artifact path escapes root: {name!r}')",
    "        return candidate",
    "    async def register(self, name, description='', metadata=None):",
    "        candidate = self._path_for(name)",
    "        if not candidate.exists():",
    "            raise FileNotFoundError(name)",
    "        try:",
    "            data = candidate.read_text()",
    "        except UnicodeDecodeError:",
    "            data = bytes(candidate.read_bytes())",
    "        return await _marionette_call_artifact('register', {'name': name, 'data': data, 'description': description, 'metadata': dict(metadata or {})})",
    "    async def save(self, name, data, description='', metadata=None):",
    "        candidate = self._path_for(name)",
    "        candidate.parent.mkdir(parents=True, exist_ok=True)",
    "        if isinstance(data, (dict, list)):",
    "            candidate.write_text(json.dumps(data, indent=2))",
    "        elif isinstance(data, bytes):",
    "            candidate.write_bytes(data)",
    "        else:",
    "            candidate.write_text(str(data))",
    "        return await _marionette_call_artifact('save', {'name': name, 'data': data, 'description': description, 'metadata': dict(metadata or {})})",
    "    async def load(self, name):",
    "        data = await _marionette_call_artifact('load', {'name': name})",
    "        candidate = self._path_for(name)",
    "        candidate.parent.mkdir(parents=True, exist_ok=True)",
    "        if isinstance(data, (dict, list)):",
    "            candidate.write_text(json.dumps(data, indent=2))",
    "        elif isinstance(data, bytes):",
    "            candidate.write_bytes(data)",
    "        else:",
    "            candidate.write_text(str(data))",
    "        return data",
    "    async def list(self):",
    "        return await _marionette_call_artifact('list', {})",
    "    async def search(self, query='', prefix=None, metadata=None, limit=None):",
    "        return await _marionette_call_artifact('search', {'query': query, 'prefix': prefix, 'metadata': dict(metadata or {}), 'limit': limit})",
    "    async def get(self, name):",
    "        return await _marionette_call_artifact('get', {'name': name})",
    "    async def exists(self, name):",
    "        return await _marionette_call_artifact('exists', {'name': name})",
    "    async def delete(self, name):",
    "        return await _marionette_call_artifact('delete', {'name': name})",
    "    async def export(self, name):",
    "        return await _marionette_call_artifact('export', {'name': name})",
    "    async def import_artifact(self, record, overwrite=False):",
    "        return await _marionette_call_artifact('import', {'record': dict(record), 'overwrite': overwrite})",
    "",
    "class _Workflows:",
    "    _reserved_names = frozenset({'call', 'create', 'delete', 'export', 'get', 'history', 'import_workflow', 'invoke', 'list', 'refresh', 'search', 'update'})",
    "    def __init__(self):",
    "        self._generated_binding_names = set()",
    `        self._install_generated_bindings(${JSON.stringify(currentManifest.workflows ?? [])})`,
    "    def _install_generated_bindings(self, workflow_records):",
    "        next_names = set()",
    "        for workflow in list(workflow_records or []):",
    "            name = str(workflow.get('name') or '')",
    "            if not name.isidentifier() or name.startswith('_') or name in self._reserved_names:",
    "                continue",
    "            next_names.add(name)",
    "            setattr(self, name, self._make_binding(workflow))",
    "        for stale in sorted(self._generated_binding_names - next_names):",
    "            if hasattr(self, stale):",
    "                delattr(self, stale)",
    "        self._generated_binding_names = next_names",
    "    def _make_binding(self, workflow):",
    "        owner = self",
    "        name = str(workflow.get('name'))",
    "        description = str(workflow.get('description') or '')",
    "        input_schema = dict(workflow.get('input_schema') or {})",
    "        properties = dict(input_schema.get('properties') or {})",
    "        parameter_names = list(properties.keys())",
    "        async def generated_workflow_binding(*args, **kwargs):",
    "            if len(args) > len(parameter_names):",
    "                raise TypeError(f'{name}() takes at most {len(parameter_names)} positional arguments ({len(args)} given)')",
    "            call_kwargs = dict(kwargs)",
    "            for parameter_name, value in zip(parameter_names, args):",
    "                if parameter_name in call_kwargs:",
    "                    raise TypeError(f'{name}() got multiple values for argument {parameter_name!r}')",
    "                call_kwargs[parameter_name] = value",
    "            return await owner.invoke(name, **call_kwargs)",
    "        generated_workflow_binding.__name__ = name",
    "        generated_workflow_binding.__qualname__ = f'workflows.{name}'",
    "        generated_workflow_binding.__doc__ = _workflow_binding_doc(name, description, input_schema, workflow.get('output_schema'))",
    "        return generated_workflow_binding",
    "    async def refresh(self):",
    "        self._install_generated_bindings(await self.list())",
    "        return None",
    "    async def create(self, name, source, description='', tags=None):",
    "        created = await _marionette_call_workflow('create', {'name': name, 'source': source, 'description': description, 'tags': list(tags or [])})",
    "        await self.refresh()",
    "        return created",
    "    async def update(self, name, source=None, description=None, tags=None, expected_version=None):",
    "        updated = await _marionette_call_workflow('update', {'name': name, 'source': source, 'description': description, 'tags': None if tags is None else list(tags), 'expected_version': expected_version})",
    "        await self.refresh()",
    "        return updated",
    "    async def history(self, name):",
    "        return await _marionette_call_workflow('history', {'name': name})",
    "    async def export(self, name, version=None):",
    "        return await _marionette_call_workflow('export', {'name': name, 'version': version})",
    "    async def import_workflow(self, record, overwrite=False):",
    "        imported = await _marionette_call_workflow('import', {'record': dict(record), 'overwrite': overwrite})",
    "        await self.refresh()",
    "        return imported",
    "    async def search(self, query, limit=5):",
    "        return await _marionette_call_workflow('search', {'query': query, 'limit': limit})",
    "    async def get(self, name):",
    "        return await _marionette_call_workflow('get', {'name': name})",
    "    async def list(self):",
    "        return await _marionette_call_workflow('list', {})",
    "    async def delete(self, name):",
    "        deleted = await _marionette_call_workflow('delete', {'name': name})",
    "        await self.refresh()",
    "        return deleted",
    "    async def invoke(self, workflow_name, **kwargs):",
    "        workflow = await self.get(workflow_name)",
    "        if workflow is None:",
    "            raise ValueError(f'Workflow not found: {workflow_name}')",
    "        source = workflow.get('source')",
    "        if not source:",
    "            raise ValueError(f'Workflow has no source: {workflow_name}')",
    "        namespace = {'tools': tools, 'artifacts': artifacts, 'workflows': self}",
    "        exec(source, namespace, namespace)",
    "        run = namespace.get('run')",
    "        if not callable(run):",
    "            raise ValueError(f'Workflow {workflow_name} has no run() function')",
    "        result = run(**kwargs)",
    "        if asyncio.iscoroutine(result):",
    "            result = await result",
    "        return result",
    "",
    "def _workflow_binding_doc(name, description, input_schema, output_schema):",
    "    lines = []",
    "    if description:",
    "        lines.append(description)",
    "        lines.append('')",
    "    required = ', '.join(input_schema.get('required') or []) if isinstance(input_schema, dict) else ''",
    "    if required:",
    "        lines.append(f'Required parameters: {required}')",
    "    lines.append(f\"Equivalent: await workflows.invoke('{name}', ...)\")",
    "    return '\\n'.join(lines)",
    "",
    "class _Deps:",
    "    async def list(self):",
    "        return await _marionette_call_deps('list', {})",
    "    async def status(self):",
    "        return await _marionette_call_deps('status', {})",
    "    async def add(self, package):",
    "        normalized = await _marionette_call_deps('add', {'package': package})",
    "        return await _marionette_install_package(normalized)",
    "    async def remove(self, package):",
    "        return await _marionette_call_deps('remove', {'package': package})",
    "    async def sync(self):",
    "        packages = await self.list()",
    "        return await _marionette_install_packages(packages)",
    "",
    "tools = _Tools()",
    "artifacts = _Artifacts()",
    "workflows = _Workflows()",
    "deps = _Deps()",
  );
  return lines.join("\n");
}

async function ensureMicropipLoaded(): Promise<void> {
  if (micropipLoaded) return;
  if (!pyodide) throw new Error("pyodide not initialized");
  await pyodide.loadPackage("micropip");
  micropipLoaded = true;
}

async function installPackage(spec: string): Promise<{ installed: string[]; already_present: string[]; failed: string[]; diagnostics: Record<string, unknown>[] }> {
  const packageSpec = String(spec ?? "").trim();
  if (!packageSpec) {
    return { installed: [], already_present: [], failed: [packageSpec], diagnostics: [{ package: packageSpec, error: "empty package spec" }] };
  }
  if (attemptedInstalls.has(packageSpec)) return { installed: [], already_present: [packageSpec], failed: [], diagnostics: [] };
  if (/^[A-Za-z0-9._-]+$/.test(packageSpec)) {
    try {
      await pyodide.loadPackage(packageSpec.toLowerCase());
      attemptedInstalls.add(packageSpec);
      return { installed: [packageSpec], already_present: [], failed: [], diagnostics: [] };
    } catch (error) {
      // Fall back to micropip for packages that are not distributed with Pyodide.
    }
  }
  try {
    await ensureMicropipLoaded();
    pyodide.globals.set("__MARIONETTE_DEP_SPEC__", packageSpec);
    await pyodide.runPythonAsync(`
import micropip
await micropip.install(__MARIONETTE_DEP_SPEC__)
`);
    attemptedInstalls.add(packageSpec);
    return { installed: [packageSpec], already_present: [], failed: [], diagnostics: [] };
  } catch (error) {
    return {
      installed: [],
      already_present: [],
      failed: [packageSpec],
      diagnostics: [{ package: packageSpec, error: error instanceof Error ? error.message : String(error) }],
    };
  }
}

async function installPackages(specs: string[]): Promise<{ installed: string[]; already_present: string[]; failed: string[]; diagnostics: Record<string, unknown>[] }> {
  const installed: string[] = [];
  const already_present: string[] = [];
  const failed: string[] = [];
  const diagnostics: Record<string, unknown>[] = [];
  for (const spec of specs ?? []) {
    const result = await installPackage(String(spec ?? ""));
    installed.push(...result.installed);
    already_present.push(...result.already_present);
    failed.push(...result.failed);
    diagnostics.push(...result.diagnostics);
  }
  return { installed, already_present, failed, diagnostics };
}

function splitToolName(name: string): [string, string] {
  const dot = name.lastIndexOf(".");
  if (dot < 1 || dot === name.length - 1) throw new Error(`Invalid tool name: ${name}`);
  return [pythonIdentifier(name.slice(0, dot)), pythonIdentifier(name.slice(dot + 1))];
}

function pythonIdentifier(value: string): string {
  const normalized = value.replace(/[^A-Za-z0-9_]/g, "_");
  return /^[A-Za-z_]/.test(normalized) ? normalized : "_" + normalized;
}

function hostCall(target: string, method: string, kwargs: Record<string, unknown>): Promise<unknown> {
  const id = `rpc-${++nextRpcId}`;
  (self as any).postMessage({ id, type: "rpc.request", target, method, kwargs });
  return new Promise((resolve, reject) => pendingRpc.set(id, { resolve, reject }));
}

self.onmessage = async (event: MessageEvent) => {
  const message = event.data;
  try {
    if (message.type === "host.result") {
      const entry = pendingRpc.get(String(message.id));
      if (!entry) return;
      pendingRpc.delete(String(message.id));
      if (message.ok) entry.resolve(message.value ?? null);
      else entry.reject(new Error(String(message.error?.message ?? "host call failed")));
      return;
    }
    if (message.type === "boot") {
      await boot(message.manifest ?? { tools: [] });
      (self as any).postMessage({ id: message.id, type: "ready" });
      return;
    }
    if (message.type === "exec") {
      const result = await execute(String(message.code ?? ""));
      (self as any).postMessage({ id: message.id, type: "exec.result", ...result });
    }
  } catch (error) {
    (self as any).postMessage({ id: message.id, type: "error", message: String((error as Error)?.stack ?? error) });
  }
};
