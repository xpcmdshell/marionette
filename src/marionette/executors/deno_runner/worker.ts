/// <reference no-default-lib="true" />
/// <reference lib="deno.worker" />

import { loadPyodide, type PyodideInterface } from "npm:pyodide@0.29.3";

type PendingRpc = {
  resolve: (value: Uint8Array) => void;
  reject: (reason: Error) => void;
};

const noop = () => {};
let pyodide: PyodideInterface | null = null;
let initialization: Promise<PyodideInterface> | null = null;
let micropipLoaded = false;
let depsEnabled = false;
let depsConfigured = false;
const attemptedInstalls = new Set<string>();
const pendingRpc = new Map<string, PendingRpc>();

function packageDir(): string {
  const resolved = import.meta.resolve("npm:pyodide@0.29.3/pyodide.asm.js");
  if (!resolved.startsWith("file:")) {
    return resolved.slice(0, resolved.lastIndexOf("/") + 1);
  }
  return decodeURIComponent(new URL(resolved).pathname).replace(
    /pyodide\.asm\.js$/,
    "",
  );
}

function requirePacket(value: unknown): Uint8Array<ArrayBuffer> {
  if (
    !(value instanceof Uint8Array) || !(value.buffer instanceof ArrayBuffer)
  ) {
    throw new Error("Pyodide codec did not return an owned byte array");
  }
  return value as Uint8Array<ArrayBuffer>;
}

function postPythonPacket(value: unknown): void {
  const packet = requirePacket(value);
  const ackBuffer = new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT);
  const ack = new Int32Array(ackBuffer);
  self.postMessage({ packet, ack: ackBuffer }, [packet.buffer]);
  // Python callbacks are synchronous. Wait for stdout to drain so a slow
  // reader cannot accumulate event packets in the worker message queue.
  Atomics.wait(ack, 0, 0);
  if (Atomics.load(ack, 0) < 0) throw new Error("host rejected worker packet");
}

function hostCall(
  rpcId: string,
  packetValue: unknown,
): Promise<Uint8Array> {
  const { promise, resolve, reject } = Promise.withResolvers<Uint8Array>();
  pendingRpc.set(rpcId, { resolve, reject });
  postPythonPacket(packetValue);
  return promise;
}

const pythonAdapter = `
from pyodide.ffi import to_js


def __marionette_buffer(value):
    if hasattr(value, "to_py"):
        return value.to_py()
    return value


def __marionette_post(message):
    __marionette_post_packet_js(to_js(encode_message(message)))


def __marionette_report_error(request_id, request_type, message):
    if request_type == "exec":
        __marionette_post({
            "id": request_id,
            "type": "exec.result",
            "status": "error",
            "value": None,
            "error": {
                "kind": "worker",
                "message": message,
                "traceback": None,
            },
        })
        return
    __marionette_post({
        "id": request_id,
        "type": "error",
        "message": message,
    })


async def __marionette_host_call(target, method, kwargs):
    global __marionette_next_rpc_id
    __marionette_next_rpc_id += 1
    rpc_id = f"rpc-{__marionette_next_rpc_id}"
    message = {
        "id": rpc_id,
        "type": "host.call",
        "target": target,
        "method": method,
        "kwargs": kwargs,
    }
    response_packet = await __marionette_host_call_js(
        rpc_id,
        to_js(encode_message(message)),
    )
    response = decode_message(__marionette_buffer(response_packet))
    if response.get("ok") is not True:
        error = response.get("error") or {}
        raise HostCallError(
            str(error.get("kind") or "host_error"),
            str(error.get("message") or "host call failed"),
            error.get("traceback"),
        )
    return response.get("value")


def __marionette_emit(kind, data):
    __marionette_post({
        "id": __marionette_execution_id,
        "type": "event",
        "kind": kind,
        "data": data,
    })


async def __marionette_install_packages(packages):
    response = await __marionette_install_packages_js(to_js(list(packages)))
    if hasattr(response, "to_py"):
        return response.to_py()
    return response


async def __marionette_handle_packet(packet):
    global __marionette_execution_id, __marionette_guest
    message = decode_message(__marionette_buffer(packet))
    message_type = message.get("type")
    request_id = str(message.get("id") or "")
    if message_type == "init":
        manifest = message.get("manifest") or {"tools": []}
        namespaces = set(manifest.get("namespaces") or ())
        __marionette_configure_deps_js("deps" in namespaces)
        __marionette_guest = Guest(
            manifest,
            host_call=__marionette_host_call,
            install_packages=__marionette_install_packages if "deps" in namespaces else None,
            emit=__marionette_emit,
            prepare_result=prepare_result,
            artifact_path=__MARIONETTE_ARTIFACT_PATH__,
        )
        if "deps" not in namespaces:
            globals().pop("__marionette_install_packages", None)
        __marionette_post({"id": request_id, "type": "ready"})
        return
    if message_type == "exec":
        __marionette_execution_id = request_id
        try:
            result = await __marionette_guest.execute(
                str(message.get("code") or ""), request_id=request_id
            )
            try:
                __marionette_post({"id": request_id, "type": "exec.result", **result})
            except EncodeError as error:
                __marionette_post({
                    "id": request_id,
                    "type": "exec.result",
                    "status": "error",
                    "value": None,
                    "error": {
                        "kind": "EncodeError",
                        "message": str(error),
                        "traceback": None,
                    },
                })
        finally:
            __marionette_execution_id = ""
`;

function mountNativeDirectories(runtime: PyodideInterface): void {
  const { FS } = runtime;
  // Preserve Pyodide's libraries and devices. Linux /sys is also excluded:
  // Deno requires --allow-all for it, which would bypass script restrictions.
  const excludedRoots = new Set(["lib", "dev", "proc", "sys"]);
  for (const entry of Deno.readDirSync("/")) {
    if (excludedRoots.has(entry.name)) continue;
    const mountpoint = `/${entry.name}`;
    let nativeRoot: string;
    try {
      if (!Deno.statSync(mountpoint).isDirectory) continue;
      // NODEFS requires a directory, not a symlink such as macOS's /tmp.
      nativeRoot = Deno.realPathSync(mountpoint);
    } catch (error) {
      if (
        error instanceof Deno.errors.NotFound ||
        error instanceof Deno.errors.PermissionDenied
      ) {
        continue;
      }
      throw error;
    }
    FS.mkdirTree(mountpoint);
    FS.mount(FS.filesystems.NODEFS, { root: nativeRoot }, mountpoint);
  }
  FS.chdir(Deno.cwd());
}

type ScopedMounts = { read: string[]; write: string[] };

const RESERVED_MOUNT_ROOTS = new Set(["/", "/lib", "/dev", "/proc", "/sys", "/marionette"]);

function isWithinDirectory(path: string, directory: string): boolean {
  const normalizedDir = directory.endsWith("/") ? directory.slice(0, -1) : directory;
  if (!normalizedDir) return false;
  return path === normalizedDir || path.startsWith(`${normalizedDir}/`);
}

function mountScopedDirectories(runtime: PyodideInterface, mounts: ScopedMounts): void {
  // deno-lint-ignore no-explicit-any
  const FS = runtime.FS as any;
  const writeRoots = mounts.write.map((dir) => Deno.realPathSync(dir));
  const allDirs = Array.from(new Set([...mounts.read, ...mounts.write]));
  for (const mountpoint of allDirs) {
    if (!mountpoint.startsWith("/")) continue;
    const nativeRoot = Deno.realPathSync(mountpoint);
    if (
      RESERVED_MOUNT_ROOTS.has(mountpoint) ||
      RESERVED_MOUNT_ROOTS.has(nativeRoot) ||
      mountpoint.startsWith("/marionette/")
    ) {
      throw new Error(`Refusing to mount reserved directory: ${mountpoint}`);
    }
    FS.mkdirTree(mountpoint);
    FS.mount(FS.filesystems.NODEFS, { root: nativeRoot }, mountpoint);
  }
  const readOnlyRoots = mounts.read
    .map((dir) => Deno.realPathSync(dir))
    .filter((dir) => !writeRoots.some((writable) => isWithinDirectory(dir, writable)));
  if (readOnlyRoots.length === 0) return;

  // Deno --allow-write enforces read-only paths at the runtime boundary, but Deno's
  // NotCapable error lacks a POSIX errno so Emscripten treats it as a fatal WASM crash.
  // Reject mutating VFS syscalls on read-only mounts with EACCES so Python receives a
  // normal PermissionError while Deno still enforces the hard capability boundary.
  const eacces = () => new FS.ErrnoError(2);
  const resolveVfsPath = (pathOrNode: unknown, dontResolveLastLink: boolean): string | null => {
    if (typeof pathOrNode === "string") {
      try {
        const info = FS.analyzePath(pathOrNode, dontResolveLastLink);
        if (typeof info?.path === "string" && info.path) {
          return info.path;
        }
        if (typeof info?.parentPath === "string" && info.parentPath) {
          const base = info.parentPath.endsWith("/")
            ? info.parentPath.slice(0, -1)
            : info.parentPath;
          return info.name ? `${base}/${info.name}` : info.parentPath;
        }
      } catch {
        // Fall through to normalize raw path relative to cwd.
      }
      return pathOrNode;
    }
    if (pathOrNode && typeof pathOrNode === "object" && typeof FS.getPath === "function") {
      try {
        return FS.getPath(pathOrNode);
      } catch {
        return null;
      }
    }
    return null;
  };
  const checkWritable = (pathOrNode: unknown, dontResolveLastLink = false) => {
    const resolved = resolveVfsPath(pathOrNode, dontResolveLastLink);
    if (typeof resolved !== "string") return;
    const checkPaths = [resolved];
    try {
      const realHost = Deno.realPathSync(resolved);
      if (realHost && realHost !== resolved) checkPaths.push(realHost);
    } catch {
      // Target may not exist yet; check its resolved parent directory on host too.
      const slash = resolved.lastIndexOf("/");
      if (slash > 0) {
        try {
          const parentReal = Deno.realPathSync(resolved.slice(0, slash));
          checkPaths.push(`${parentReal}/${resolved.slice(slash + 1)}`);
        } catch {
          // Ignore when parent is in VFS-only tree.
        }
      }
    }
    for (const candidate of checkPaths) {
      if (
        readOnlyRoots.some((ro) => isWithinDirectory(candidate, ro)) &&
        !writeRoots.some((rw) => isWithinDirectory(candidate, rw))
      ) {
        throw eacces();
      }
    }
  };

  const origOpen = FS.open.bind(FS);
  FS.open = (path: string, flags: number | string, mode?: number) => {
    const numericFlags = typeof flags === "string" ? FS.flagStringToNumber?.(flags) ?? 0 : flags;
    const isWriteFlag = typeof flags === "string"
      ? /[wa+]/.test(flags)
      : (numericFlags & 3) !== 0 || (numericFlags & 64) !== 0 || (numericFlags & 512) !== 0;
    if (isWriteFlag) checkWritable(path, false);
    return origOpen(path, flags, mode);
  };
  for (const op of ["mkdir", "mknod", "truncate", "chmod", "chown", "utime"]) {
    if (typeof FS[op] === "function") {
      const original = FS[op].bind(FS);
      FS[op] = (path: unknown, ...rest: unknown[]) => {
        checkWritable(path, false);
        return original(path, ...rest);
      };
    }
  }
  for (const op of ["unlink", "rmdir", "lchmod", "lchown"]) {
    if (typeof FS[op] === "function") {
      const original = FS[op].bind(FS);
      FS[op] = (path: unknown, ...rest: unknown[]) => {
        checkWritable(path, true);
        return original(path, ...rest);
      };
    }
  }
  if (typeof FS.symlink === "function") {
    const origSymlink = FS.symlink.bind(FS);
    FS.symlink = (oldPath: string, newPath: string) => {
      checkWritable(newPath, true);
      return origSymlink(oldPath, newPath);
    };
  }
  if (typeof FS.rename === "function") {
    const origRename = FS.rename.bind(FS);
    FS.rename = (oldPath: string, newPath: string) => {
      checkWritable(oldPath, true);
      checkWritable(newPath, true);
      return origRename(oldPath, newPath);
    };
  }
}

async function initialize(): Promise<PyodideInterface> {
  if (pyodide) return pyodide;
  if (initialization) return await initialization;
  initialization = (async () => {
    const pyodidePackageDir = packageDir();
    const packageCacheDir = Deno.args[0];
    if (!packageCacheDir) throw new Error("Missing session package cache");
    const fsMode = Deno.args[1];
    if (fsMode !== "vfs" && fsMode !== "real") {
      throw new Error("Missing or unsupported filesystem mode");
    }
    const nativeHome = fsMode === "real" ? Deno.args[2] : undefined;
    if (fsMode === "real" && !nativeHome) {
      throw new Error("Missing execution-host home directory");
    }
    const scopedMounts: ScopedMounts | null = fsMode === "vfs" && Deno.args[2]
      ? JSON.parse(Deno.args[2])
      : null;
    const runtime = await loadPyodide({
      indexURL: pyodidePackageDir,
      env: fsMode === "real" ? { HOME: nativeHome! } : {},
      packageBaseUrl: "https://cdn.jsdelivr.net/pyodide/v0.29.3/full/",
      packageCacheDir,
      stdout: noop,
      stderr: noop,
    });
    if (fsMode === "real") {
      mountNativeDirectories(runtime);
    } else if (
      scopedMounts && (scopedMounts.read.length > 0 || scopedMounts.write.length > 0)
    ) {
      mountScopedDirectories(runtime, scopedMounts);
    }
    runtime.globals.set(
      "__MARIONETTE_ARTIFACT_PATH__",
      fsMode === "real"
        ? `${packageCacheDir}/artifacts`
        : "/marionette/artifacts",
    );
    await runtime.loadPackage("msgpack");
    runtime.globals.set("__marionette_host_call_js", hostCall);
    runtime.globals.set("__marionette_post_packet_js", postPythonPacket);
    runtime.globals.set("__marionette_configure_deps_js", configureDeps);
    runtime.globals.set("__marionette_install_packages_js", installPackages);
    runtime.globals.set(
      "__MARIONETTE_GUEST_SOURCE__",
      await Deno.readTextFile(new URL("../../guest.py", import.meta.url)),
    );
    runtime.globals.set(
      "__MARIONETTE_WIRE_SOURCE__",
      await Deno.readTextFile(new URL("../../wire.py", import.meta.url)),
    );
    await runtime.runPythonAsync(`
exec(__MARIONETTE_WIRE_SOURCE__, globals(), globals())
exec(__MARIONETTE_GUEST_SOURCE__, globals(), globals())
__marionette_next_rpc_id = 0
__marionette_execution_id = ""
__marionette_guest = None
`);
    await runtime.runPythonAsync(pythonAdapter);
    pyodide = runtime;
    return runtime;
  })();
  try {
    return await initialization;
  } catch (error) {
    initialization = null;
    throw error;
  }
}

async function ensureMicropipLoaded(runtime: PyodideInterface): Promise<void> {
  if (micropipLoaded) return;
  await runtime.loadPackage("micropip");
  if (!Object.hasOwn(runtime.loadedPackages, "micropip")) {
    throw new Error("Pyodide could not load micropip");
  }
  micropipLoaded = true;
}

async function installPackage(spec: string): Promise<Record<string, unknown>> {
  const runtime = await initialize();
  const packageSpec = String(spec ?? "").trim();
  if (!packageSpec) {
    return {
      installed: [],
      already_present: [],
      failed: [packageSpec],
      diagnostics: [{ package: packageSpec, error: "empty package spec" }],
    };
  }
  if (attemptedInstalls.has(packageSpec)) {
    return {
      installed: [],
      already_present: [packageSpec],
      failed: [],
      diagnostics: [],
    };
  }
  if (/^[A-Za-z0-9._-]+$/.test(packageSpec)) {
    try {
      await runtime.loadPackage(packageSpec.toLowerCase());
      if (!Object.hasOwn(runtime.loadedPackages, packageSpec.toLowerCase())) {
        throw new Error(`Pyodide could not load ${packageSpec}`);
      }
      attemptedInstalls.add(packageSpec);
      return {
        installed: [packageSpec],
        already_present: [],
        failed: [],
        diagnostics: [],
      };
    } catch {
      // Packages outside the Pyodide distribution use micropip below.
    }
  }
  try {
    await ensureMicropipLoaded(runtime);
    runtime.globals.set("__MARIONETTE_DEP_SPEC__", packageSpec);
    await runtime.runPythonAsync(
      "import micropip\nawait micropip.install(__MARIONETTE_DEP_SPEC__)",
    );
    attemptedInstalls.add(packageSpec);
    return {
      installed: [packageSpec],
      already_present: [],
      failed: [],
      diagnostics: [],
    };
  } catch (error) {
    return {
      installed: [],
      already_present: [],
      failed: [packageSpec],
      diagnostics: [{
        package: packageSpec,
        error: error instanceof Error ? error.message : String(error),
      }],
    };
  }
}

function disablePyodidePackageLoader(runtime: PyodideInterface): void {
  const blocked = (): Promise<never> =>
    Promise.reject(new Error("The deps namespace is disabled"));
  const lock = (target: object, key: string): void => {
    try {
      Object.defineProperty(target, key, {
        value: blocked,
        writable: false,
        configurable: false,
      });
    } catch {
      // Already non-configurable.
    }
  };
  lock(runtime, "loadPackage");
  lock(runtime, "loadPackagesFromImports");
  // deno-lint-ignore no-explicit-any
  const pm = (runtime as any)._api?.packageManager;
  if (pm && typeof pm === "object") {
    const methods = [
      "loadPackage",
      "loadPackageInner",
      "downloadPackage",
      "installPackage",
      "downloadAndInstall",
    ];
    for (const method of methods) {
      lock(pm, method);
    }
    const proto = Object.getPrototypeOf(pm);
    if (proto && proto !== Object.prototype) {
      for (const method of methods) {
        lock(proto, method);
      }
    }
  }
}

function configureDeps(enabled: boolean): void {
  if (depsConfigured) {
    throw new Error("Dependency configuration is already locked");
  }
  depsEnabled = Boolean(enabled);
  depsConfigured = true;
  if (!depsEnabled && pyodide) {
    pyodide.globals.delete("__marionette_install_packages_js");
    disablePyodidePackageLoader(pyodide);
  }
  pyodide?.globals.delete("__marionette_configure_deps_js");
}

async function installPackages(
  specs: string[],
): Promise<Record<string, unknown>> {
  if (!depsEnabled) {
    throw new Error("The deps namespace is disabled");
  }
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

function reportFatal(error: unknown): void {
  self.postMessage({
    fatal: String((error as Error)?.stack ?? error),
  });
}

self.onmessage = async (event: MessageEvent) => {
  const packet = event.data?.packet;
  const type = event.data?.type;
  const requestId = event.data?.id;
  if (
    !(packet instanceof Uint8Array) ||
    typeof type !== "string" ||
    typeof requestId !== "string"
  ) {
    reportFatal(new Error("transport sent an invalid worker request"));
    return;
  }

  let runtime: PyodideInterface;
  try {
    runtime = await initialize();
  } catch (error) {
    reportFatal(error);
    return;
  }

  if (type === "host.result") {
    const entry = pendingRpc.get(requestId);
    if (entry) {
      pendingRpc.delete(requestId);
      entry.resolve(packet);
    }
    return;
  }

  try {
    runtime.globals.set("__MARIONETTE_PACKET__", packet);
    await runtime.runPythonAsync(
      "await __marionette_handle_packet(globals().pop('__MARIONETTE_PACKET__'))",
    );
    if (type === "init" && !depsConfigured) {
      configureDeps(false);
    }
  } catch (error) {
    try {
      runtime.globals.set("__MARIONETTE_ERROR_ID__", requestId);
      runtime.globals.set("__MARIONETTE_ERROR_TYPE__", type);
      runtime.globals.set(
        "__MARIONETTE_ERROR_MESSAGE__",
        String((error as Error)?.stack ?? error),
      );
      await runtime.runPythonAsync(
        "__marionette_report_error(" +
          "globals().pop('__MARIONETTE_ERROR_ID__'), " +
          "globals().pop('__MARIONETTE_ERROR_TYPE__'), " +
          "globals().pop('__MARIONETTE_ERROR_MESSAGE__'))",
      );
    } catch (reportError) {
      reportFatal(reportError);
    }
  }
};
