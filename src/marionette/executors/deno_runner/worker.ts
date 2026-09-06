import { loadPyodide } from "npm:pyodide@0.29.3";

type Manifest = {
  tools: Array<Record<string, unknown>>;
  workflows?: Array<Record<string, unknown>>;
};

type PendingRpc = { resolve: (value: unknown) => void; reject: (reason: Error) => void };

const noop = () => {};
let pyodide: any = null;
let manifest: Manifest = { tools: [] };
let nextRpcId = 0;
let micropipLoaded = false;
let currentExecutionId = "";
const attemptedInstalls = new Set<string>();
const pendingRpc = new Map<string, PendingRpc>();

function packageDir(): string {
  const resolved = import.meta.resolve("npm:pyodide@0.29.3/pyodide.asm.js");
  if (!resolved.startsWith("file:")) return resolved.slice(0, resolved.lastIndexOf("/") + 1);
  const url = new URL(resolved);
  return decodeURIComponent(url.pathname).replace(/pyodide\.asm\.js$/, "");
}

function toPlain(value: any): any {
  if (value === null || value === undefined) return value ?? null;
  if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") return value;
  if (typeof value.toJs === "function") {
    let converted: any;
    try {
      converted = value.toJs({ dict_converter: Object.fromEntries });
    } finally {
      try {
        value.destroy();
      } catch {
        // Primitive JS values do not have a destroy method.
      }
    }
    return toPlain(converted);
  }
  if (Array.isArray(value)) return value.map((item) => toPlain(item));
  if (typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, toPlain(item)]));
  }
  return value;
}

function emitEvent(kind: string, data: unknown) {
  (self as any).postMessage({ id: currentExecutionId, type: "event", kind, data: toPlain(data) });
}

function hostCall(target: string, method: string, kwargs: unknown): Promise<unknown> {
  const id = `rpc-${++nextRpcId}`;
  (self as any).postMessage({ id, type: "rpc.request", target, method, kwargs: toPlain(kwargs) ?? {} });
  return new Promise((resolve, reject) => pendingRpc.set(id, { resolve, reject }));
}

const pythonAdapter = `
import json
from js import Object
from pyodide.ffi import to_js


def __marionette_from_js(value):
    if hasattr(value, "to_py"):
        return value.to_py()
    return value


async def __marionette_host_call(target, method, kwargs):
    encoded = encode_wire(kwargs)
    response = await __marionette_host_call_js(
        target,
        method,
        to_js(encoded, dict_converter=Object.fromEntries),
    )
    response = json.loads(str(response))
    if response.get("ok") is not True:
        error = response.get("error") or {}
        raise HostCallError(
            str(error.get("kind") or "host_error"),
            str(error.get("message") or "host call failed"),
            error.get("traceback"),
        )
    return decode_wire(response.get("value"))


def __marionette_emit(kind, data):
    __marionette_emit_js(kind, to_js(encode_wire(data), dict_converter=Object.fromEntries))


async def __marionette_install_packages(packages):
    response = await __marionette_install_packages_js(to_js(list(packages)))
    return __marionette_from_js(response)


__marionette_guest = Guest(
    json.loads(__MARIONETTE_MANIFEST_JSON__),
    host_call=__marionette_host_call,
    install_packages=__marionette_install_packages,
    emit=__marionette_emit,
    artifact_path="/marionette/artifacts",
)
`;

async function boot(nextManifest: Manifest) {
  manifest = nextManifest;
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
    pyodide.globals.set("__marionette_emit_js", emitEvent);
    pyodide.globals.set("__marionette_install_packages_js", installPackages);
    const sourceUrl = new URL("../../guest.py", import.meta.url);
    pyodide.globals.set("__MARIONETTE_GUEST_SOURCE__", await Deno.readTextFile(sourceUrl));
    await pyodide.runPythonAsync("exec(__MARIONETTE_GUEST_SOURCE__, globals(), globals())");
  }
  pyodide.globals.set("__MARIONETTE_MANIFEST_JSON__", JSON.stringify(manifest));
  await pyodide.runPythonAsync(pythonAdapter);
}

async function execute(code: string, requestId: string) {
  if (!pyodide) await boot(manifest);
  currentExecutionId = requestId;
  pyodide.globals.set("__MARIONETTE_CODE__", code);
  pyodide.globals.set("__MARIONETTE_REQUEST_ID__", requestId);
  try {
    const result = await pyodide.runPythonAsync(
      "await __marionette_guest.execute(__MARIONETTE_CODE__, request_id=__MARIONETTE_REQUEST_ID__)",
    );
    return toPlain(result) as Record<string, unknown>;
  } finally {
    currentExecutionId = "";
  }
}

async function ensureMicropipLoaded(): Promise<void> {
  if (micropipLoaded) return;
  if (!pyodide) throw new Error("pyodide not initialized");
  await pyodide.loadPackage("micropip");
  if (!Object.hasOwn(pyodide.loadedPackages, "micropip")) {
    throw new Error("Pyodide could not load micropip");
  }
  micropipLoaded = true;
}

async function installPackage(spec: string): Promise<Record<string, unknown>> {
  const packageSpec = String(spec ?? "").trim();
  if (!packageSpec) {
    return { installed: [], already_present: [], failed: [packageSpec], diagnostics: [{ package: packageSpec, error: "empty package spec" }] };
  }
  if (attemptedInstalls.has(packageSpec)) {
    return { installed: [], already_present: [packageSpec], failed: [], diagnostics: [] };
  }
  if (/^[A-Za-z0-9._-]+$/.test(packageSpec)) {
    try {
      await pyodide.loadPackage(packageSpec.toLowerCase());
      if (!Object.hasOwn(pyodide.loadedPackages, packageSpec.toLowerCase())) {
        throw new Error(`Pyodide could not load ${packageSpec}`);
      }
      attemptedInstalls.add(packageSpec);
      return { installed: [packageSpec], already_present: [], failed: [], diagnostics: [] };
    } catch {
      // Packages outside the Pyodide distribution use micropip below.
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

async function installPackages(specs: string[]): Promise<Record<string, unknown>> {
  const installed: string[] = [];
  const already_present: string[] = [];
  const failed: string[] = [];
  const diagnostics: Record<string, unknown>[] = [];
  for (const spec of specs ?? []) {
    const result = await installPackage(String(spec ?? ""));
    installed.push(...(result.installed as string[]));
    already_present.push(...(result.already_present as string[]));
    failed.push(...(result.failed as string[]));
    diagnostics.push(...(result.diagnostics as Record<string, unknown>[]));
  }
  return { installed, already_present, failed, diagnostics };
}

self.onmessage = async (event: MessageEvent) => {
  const message = event.data;
  try {
    if (message.type === "host.result") {
      const entry = pendingRpc.get(String(message.id));
      if (!entry) return;
      pendingRpc.delete(String(message.id));
      entry.resolve(JSON.stringify({
        ok: Boolean(message.ok),
        value: toPlain(message.value),
        error: toPlain(message.error),
      }));
      return;
    }
    if (message.type === "boot") {
      await boot(message.manifest ?? { tools: [] });
      (self as any).postMessage({ id: message.id, type: "ready" });
      return;
    }
    if (message.type === "exec") {
      const result = await execute(String(message.code ?? ""), String(message.id));
      (self as any).postMessage({ id: message.id, type: "exec.result", ...result });
    }
  } catch (error) {
    (self as any).postMessage({ id: message.id, type: "error", message: String((error as Error)?.stack ?? error) });
  }
};
