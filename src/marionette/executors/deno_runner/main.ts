import { decode } from "npm:@msgpack/msgpack@3.1.3";

type RoutedEnvelope = { id: string; type: string };
type Ack = Int32Array;

const MAGIC = new Uint8Array([0x4d, 0x52, 0x4e, 0x01]);
const HEADER_BYTES = 12;

let worker: Worker | null = null;

function route(packet: Uint8Array): RoutedEnvelope {
  const value = decode(packet);
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("worker packet must be a mapping");
  }
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record);
  if (
    keys.length !== 3 ||
    !keys.includes("type") ||
    !keys.includes("id") ||
    !keys.includes("payload")
  ) {
    throw new Error("worker packet must contain exactly type, id, and payload");
  }
  if (typeof record.type !== "string" || typeof record.id !== "string") {
    throw new Error("worker packet type and id must be strings");
  }
  if (!(record.payload instanceof Uint8Array)) {
    throw new Error("worker packet payload must be binary");
  }
  return { id: record.id, type: record.type };
}

async function writeAll(data: Uint8Array): Promise<void> {
  let offset = 0;
  while (offset < data.length) {
    const written = await Deno.stdout.write(data.subarray(offset));
    if (written <= 0) throw new Error("stdout closed during worker record");
    offset += written;
  }
}

let writes = Promise.resolve();

function writePacket(packet: Uint8Array): Promise<void> {
  const header = new Uint8Array(HEADER_BYTES);
  header.set(MAGIC);
  new DataView(header.buffer).setBigUint64(4, BigInt(packet.byteLength), false);
  const operation = writes.then(async () => {
    await writeAll(header);
    await writeAll(packet);
  });
  writes = operation.catch(() => {});
  return operation;
}

class ByteQueue {
  private chunks: Uint8Array[] = [];
  private chunkIndex = 0;
  private firstOffset = 0;
  available = 0;

  push(chunk: Uint8Array): void {
    if (chunk.byteLength === 0) return;
    this.chunks.push(chunk);
    this.available += chunk.byteLength;
  }

  take(size: number): Uint8Array<ArrayBuffer> {
    if (size > this.available) throw new Error("insufficient buffered input");
    const result = new Uint8Array(size);
    let outputOffset = 0;
    while (outputOffset < size) {
      const chunk = this.chunks[this.chunkIndex];
      const count = Math.min(
        size - outputOffset,
        chunk.byteLength - this.firstOffset,
      );
      result.set(
        chunk.subarray(this.firstOffset, this.firstOffset + count),
        outputOffset,
      );
      outputOffset += count;
      this.firstOffset += count;
      this.available -= count;
      if (this.firstOffset === chunk.byteLength) {
        this.chunkIndex += 1;
        this.firstOffset = 0;
      }
    }
    if (this.chunkIndex > 0) {
      this.chunks = this.chunks.slice(this.chunkIndex);
      this.chunkIndex = 0;
    }
    return result;
  }
}

async function* packets(): AsyncGenerator<Uint8Array<ArrayBuffer>> {
  const input = new ByteQueue();
  let bodySize: number | null = null;
  for await (const chunk of Deno.stdin.readable) {
    input.push(chunk);
    while (true) {
      if (bodySize === null) {
        if (input.available < HEADER_BYTES) break;
        const header = input.take(HEADER_BYTES);
        if (!MAGIC.every((byte, index) => header[index] === byte)) {
          throw new Error("invalid worker frame magic");
        }
        const declaredSize = new DataView(header.buffer).getBigUint64(4, false);
        if (declaredSize > BigInt(Number.MAX_SAFE_INTEGER)) {
          throw new Error(
            "worker frame length cannot be represented by this runtime",
          );
        }
        bodySize = Number(declaredSize);
      }
      if (input.available < bodySize) break;
      const packet = input.take(bodySize);
      bodySize = null;
      yield packet;
    }
  }
  if (bodySize !== null || input.available !== 0) {
    throw new Error("truncated worker record");
  }
}

function acknowledge(ack: Ack, ok: boolean): void {
  Atomics.store(ack, 0, ok ? 1 : -1);
  Atomics.notify(ack, 0);
}

function stopWorker(): void {
  worker?.terminate();
  worker = null;
}

function terminateTransport(error: unknown): never {
  try {
    console.error("Marionette Deno transport failed:", error);
  } finally {
    stopWorker();
    Deno.exit(1);
  }
}

function sendToWorker(
  packet: Uint8Array<ArrayBuffer>,
  routed: RoutedEnvelope,
): void {
  if (!worker) throw new Error("worker is not initialized");
  worker.postMessage({ packet, type: routed.type, id: routed.id }, [
    packet.buffer,
  ]);
}

function startWorker(): void {
  stopWorker();
  worker = new Worker(new URL("./worker.ts", import.meta.url), {
    type: "module",
  });
  worker.onmessage = async (event: MessageEvent) => {
    if (typeof event.data?.fatal === "string") {
      terminateTransport(new Error(event.data.fatal));
    }
    const packet = event.data?.packet;
    const ackBuffer = event.data?.ack;
    if (
      !(packet instanceof Uint8Array) ||
      !(ackBuffer instanceof SharedArrayBuffer)
    ) {
      terminateTransport(new Error("worker returned an invalid packet"));
    }
    const ack = new Int32Array(ackBuffer);
    try {
      await writePacket(packet);
      acknowledge(ack, true);
    } catch (error) {
      acknowledge(ack, false);
      terminateTransport(error);
    }
  };
  worker.onerror = (event) => {
    event.preventDefault();
    terminateTransport(
      new Error(String(event.message || "Deno worker failed")),
    );
  };
  worker.onmessageerror = () => {
    terminateTransport(new Error("failed to deserialize worker output"));
  };
}

try {
  for await (const packet of packets()) {
    const request = route(packet);
    if (request.type === "init") {
      startWorker();
      sendToWorker(packet, request);
    } else if (
      request.type === "exec" || request.type === "host.result"
    ) {
      sendToWorker(packet, request);
    } else if (request.type === "close") {
      stopWorker();
      break;
    } else {
      throw new Error(`unsupported worker packet type: ${request.type}`);
    }
  }
} catch (error) {
  terminateTransport(error);
} finally {
  stopWorker();
}
