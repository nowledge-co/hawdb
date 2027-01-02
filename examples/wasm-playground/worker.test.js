/*
 * Copyright 2026 Nowledge
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import assert from "node:assert/strict";
import test from "node:test";
import { Worker as NodeWorker } from "node:worker_threads";
import { createWorkerClient } from "./client.js";
import {
  clearPersistentStorage,
  openPlaygroundSession,
  persistentStorageAvailable,
} from "./opfs-session.js";
import {
  clearOpfsDirectory,
  crc32,
  decodeManifestSlot,
  encodeInitialManifestSentinel,
  encodeManifestSlot,
  MANIFEST_FILENAME,
  MANIFEST_RECORD_BYTES,
  openOpfsStore,
  SLOT_FILENAMES,
} from "./opfs-storage.js";
import {
  compileWasmModule,
  createModuleCache,
  hasWasmContentType,
  loadWasmModule,
} from "./wasm-loader.js";
import { createQueryHandler } from "./worker-runtime.js";

test("initialization and queries share one queue; ordinary errors preserve the instance", async () => {
  const calls = [];
  const output = [];
  let finishInitialization;
  const initialized = new Promise((resolve) => { finishInitialization = resolve; });
  let instances = 0;
  const handle = createQueryHandler({
    initialize: () => initialized,
    createBridge: () => {
      instances += 1;
      return { execute(query) {
        calls.push(query);
        return JSON.stringify(query === "invalid"
          ? { status: "error", error: { kind: "parse", message: "Invalid query." } }
          : { status: "ok", rows: [], columns: [] });
      } };
    },
    postMessage: (message) => output.push(message),
  });
  const queued = [
    { id: 1, type: "initialize" },
    { id: 2, type: "execute", query: "write" },
    { id: 3, type: "execute", query: "invalid" },
    { id: 4, type: "unsupported" },
    { id: 5, type: "execute", query: "read" },
  ].map((data) => handle({ data }));
  await Promise.resolve();
  assert.deepEqual(calls, []);
  finishInitialization();
  await Promise.all(queued);
  assert.equal(instances, 1);
  assert.deepEqual(calls, ["write", "invalid", "read"]);
  assert.deepEqual(output.map((message) => message.id), [1, 2, 3, 4, 5]);
  assert.equal(output[2].error.kind, "parse");
  assert.equal(output[3].error.kind, "protocol");
  assert.equal(output[4].status, "ok");
  assert.ok(output.every((message) => !message.restart_required));
});

test("a bridge trap permanently stops queued and later queries without resetting data", async () => {
  const output = [];
  let calls = 0;
  let instances = 0;
  const handle = createQueryHandler({
    initialize: () => {},
    createBridge: () => {
      instances += 1;
      return { execute() { calls += 1; throw new WebAssembly.RuntimeError("unreachable"); } };
    },
    postMessage: (message) => output.push(message),
  });
  await Promise.all([1, 2].map((id) => handle({ data: { id, type: "execute", query: "write" } })));
  await handle({ data: { id: 3, type: "initialize" } });
  assert.equal(calls, 1);
  assert.equal(instances, 1);
  assert.deepEqual(output.map((message) => message.error.kind), ["worker", "worker_unavailable", "worker_unavailable"]);
  assert.ok(output.every((message) => message.restart_required));
  assert.match(output[0].error.message, /outcome may be unknown/);
});

test("initialization failure is reported and never constructs a database", async () => {
  const output = [];
  const handle = createQueryHandler({
    initialize: () => { throw new Error("Cannot load WASM."); },
    createBridge: () => { assert.fail("Must not construct after failed initialization."); },
    postMessage: (message) => output.push(message),
  });
  await handle({ data: { id: 1, type: "initialize" } });
  await handle({ data: { id: 2, type: "execute", query: "write" } });
  assert.ok(output.every((message) => message.restart_required && message.status === "error"));
});

test("worker runtime forwards compiledModule on initialize and returns compiledModule on ready", async () => {
  const received = [];
  const output = [];
  const compiled = { tag: "compiled-module" };
  const handle = createQueryHandler({
    initialize: (incoming) => {
      received.push(incoming);
      return { compiledModule: incoming ?? compiled };
    },
    createBridge: () => ({
      execute: () => JSON.stringify({ status: "ok", columns: [], rows: [] }),
    }),
    postMessage: (message) => output.push(message),
  });
  await handle({ data: { id: 1, type: "initialize" } });
  await handle({ data: { id: 2, type: "initialize", compiledModule: { tag: "ignored-second" } } });
  assert.deepEqual(received, [undefined]);
  assert.equal(output[0].status, "ready");
  assert.equal(output[0].compiledModule, compiled);
  assert.equal(output[1].compiledModule, compiled);

  const reusedReceived = [];
  const reusedOutput = [];
  const secondHandle = createQueryHandler({
    initialize: (incoming) => {
      reusedReceived.push(incoming);
      return { compiledModule: incoming };
    },
    createBridge: () => ({
      execute: () => JSON.stringify({ status: "ok", columns: [], rows: [] }),
    }),
    postMessage: (message) => reusedOutput.push(message),
  });
  await secondHandle({ data: { id: 1, type: "initialize", compiledModule: compiled } });
  assert.deepEqual(reusedReceived, [compiled]);
  assert.equal(reusedOutput[0].compiledModule, compiled);
});

test("compileWasmModule uses compileStreaming only for application/wasm and falls back otherwise", async () => {
  const streamingResult = { kind: "streamed" };
  const bufferResult = { kind: "buffered" };
  const calls = [];
  const fakeWebAssembly = {
    compileStreaming: async (response) => {
      calls.push(["streaming", response.url]);
      return streamingResult;
    },
    compile: async (bytes) => {
      calls.push(["compile", bytes.byteLength]);
      return bufferResult;
    },
  };

  const wasmResponse = {
    ok: true,
    status: 200,
    url: "https://example.test/hawdb.wasm",
    headers: new Headers({ "Content-Type": "application/wasm; charset=binary" }),
    arrayBuffer: async () => assert.fail("Must not buffer when streaming is supported."),
  };
  assert.equal(hasWasmContentType(wasmResponse), true);
  assert.equal(
    await compileWasmModule(wasmResponse.url, {
      fetchImpl: async () => wasmResponse,
      webAssembly: fakeWebAssembly,
    }),
    streamingResult,
  );

  const fallbackResponse = {
    ok: true,
    status: 200,
    url: "https://example.test/hawdb.wasm",
    headers: new Headers({ "Content-Type": "application/octet-stream" }),
    arrayBuffer: async () => new Uint8Array([0, 97, 115, 109]).buffer,
  };
  assert.equal(hasWasmContentType(fallbackResponse), false);
  assert.equal(
    await compileWasmModule(fallbackResponse.url, {
      fetchImpl: async () => fallbackResponse,
      webAssembly: fakeWebAssembly,
    }),
    bufferResult,
  );
  assert.deepEqual(calls, [
    ["streaming", "https://example.test/hawdb.wasm"],
    ["compile", 4],
  ]);

  await assert.rejects(
    compileWasmModule("https://example.test/missing.wasm", {
      fetchImpl: async () => ({ ok: false, status: 404, headers: new Headers() }),
      webAssembly: fakeWebAssembly,
    }),
    /HTTP 404/,
  );
});

test("loadWasmModule skips fetch when reusing a cached module and passes module_or_path", async () => {
  const initArgs = [];
  const cache = createModuleCache();
  const minimalWasmBytes = new Uint8Array([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00]);
  let fetches = 0;

  const first = await loadWasmModule({
    wasmUrl: "https://example.test/a.wasm",
    initialize: async (arg) => { initArgs.push(arg); },
    fetchImpl: async () => {
      fetches += 1;
      return {
        ok: true,
        status: 200,
        headers: new Headers({ "Content-Type": "application/octet-stream" }),
        arrayBuffer: async () => minimalWasmBytes.buffer,
      };
    },
  });
  assert.equal(fetches, 1);
  assert.equal(first.reused, false);
  assert.ok(first.compiledModule instanceof WebAssembly.Module);
  assert.equal(initArgs[0].module_or_path, first.compiledModule);

  cache.set("https://example.test/a.wasm", first.compiledModule);
  assert.equal(cache.get("https://example.test/a.wasm"), first.compiledModule);
  assert.equal(cache.get("https://example.test/b.wasm"), undefined);

  const second = await loadWasmModule({
    wasmUrl: "https://example.test/a.wasm",
    compiledModule: cache.get("https://example.test/a.wasm"),
    initialize: async (arg) => { initArgs.push(arg); },
    fetchImpl: async () => assert.fail("Must not fetch when compiledModule is cached."),
  });
  assert.equal(second.reused, true);
  assert.equal(second.compiledModule, first.compiledModule);
  assert.equal(initArgs[1].module_or_path, first.compiledModule);

  cache.clear();
  assert.equal(cache.get("https://example.test/a.wasm"), undefined);
});

function fakeWorker() {
  return {
    sent: [],
    terminated: false,
    postMessage(message) { this.sent.push(message); },
    terminate() { this.terminated = true; },
  };
}

function fakeEventTargetWorker() {
  const listeners = new Map();
  return {
    sent: [],
    terminated: false,
    addEventListener(type, fn) {
      const list = listeners.get(type) ?? [];
      list.push(fn);
      listeners.set(type, list);
    },
    emit(type, event) {
      for (const fn of listeners.get(type) ?? []) fn(event);
    },
    postMessage(message) { this.sent.push(message); },
    terminate() { this.terminated = true; },
  };
}

test("the shared client matches ids, ignores unknown responses and drains on fatal responses", async () => {
  const worker = fakeWorker();
  const received = [];
  const client = createWorkerClient(worker, { onResponse: (data) => received.push(data.id) });
  const first = client.request({ id: 999, type: "initialize" });
  const second = client.request({ type: "execute", query: "read" });
  const abandoned = client.request({ type: "execute", query: "later" });
  const abandonedCheck = assert.rejects(abandoned, /trap/);
  assert.deepEqual(worker.sent.map((data) => data.id), [1, 2, 3]);
  worker.onmessage({ data: { id: 999, status: "ok" } });
  worker.onmessage({ data: { id: 2, status: "ok" } });
  worker.onmessage({ data: { id: 1, status: "error", restart_required: true, error: { message: "trap" } } });
  assert.equal((await second).status, "ok");
  assert.equal((await first).restart_required, true);
  await abandonedCheck;
  assert.deepEqual(received, [2, 1]);
  assert.ok(client.failed && worker.terminated);
  await assert.rejects(client.request({ type: "execute", query: "never" }), /trap/);
  assert.equal(worker.sent.length, 3);
});

test("the shared client supports EventTarget browser Workers via addEventListener", async () => {
  const worker = fakeEventTargetWorker();
  const client = createWorkerClient(worker);
  const req = client.request({ type: "initialize" });
  worker.emit("message", { data: { id: 1, status: "ready" } });
  assert.equal((await req).status, "ready");

  const pending = client.request({ type: "execute", query: "read" });
  const rejected = assert.rejects(pending, /boom/);
  worker.emit("error", { message: "boom" });
  await rejected;
  assert.ok(client.failed && worker.terminated);
});

for (const event of ["onerror", "onmessageerror"]) {
  test(`the shared client stops and drains pending requests on ${event}`, async () => {
    const worker = fakeWorker();
    const client = createWorkerClient(worker);
    const pending = client.request({ type: "initialize" });
    const rejected = assert.rejects(pending, /failed/);
    worker[event]({ message: "Worker failed." });
    await rejected;
    assert.ok(client.failed && worker.terminated);
    await assert.rejects(client.request({ type: "initialize" }), /failed/);
  });
}

test("postMessage failure rejects the affected request and prevents future sends", async () => {
  const worker = fakeWorker();
  worker.postMessage = () => { throw new Error("Cannot clone request."); };
  const client = createWorkerClient(worker);
  await assert.rejects(client.request({ type: "initialize" }), /Cannot clone/);
  assert.ok(client.failed && worker.terminated);
  await assert.rejects(client.request({ type: "initialize" }), /Cannot clone/);
});

test("the shared client runs the real wire protocol over Node worker_threads", async () => {
  const runtimeUrl = new URL("./worker-runtime.js", import.meta.url).href;
  const workerScript = `
    import { parentPort } from "node:worker_threads";
    import { createQueryHandler } from ${JSON.stringify(runtimeUrl)};
    const minimalWasm = new Uint8Array([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00]);
    const handle = createQueryHandler({
      initialize: async (incoming) => ({
        compiledModule: incoming ?? await WebAssembly.compile(minimalWasm),
      }),
      createBridge: () => {
        const rows = [];
        return {
          execute(query) {
            if (query === "crash") process.exit(7);
            if (query === "write") {
              rows.push(1);
              return JSON.stringify({ status: "ok", columns: [], rows: [] });
            }
            return JSON.stringify({ status: "ok", columns: ["count"], rows: [[rows.length]] });
          },
        };
      },
      postMessage: (message) => parentPort.postMessage(message),
    });
    parentPort.on("message", (data) => handle({ data }));
  `;
  const worker = new NodeWorker(workerScript, { eval: true, type: "module" });
  const client = createWorkerClient(worker);
  try {
    const ready = await client.request({ type: "initialize" });
    assert.equal(ready.status, "ready");
    assert.ok(ready.compiledModule instanceof WebAssembly.Module);
    const write = await client.request({ type: "execute", query: "write" });
    const read = await client.request({ type: "execute", query: "read" });
    assert.equal(write.status, "ok");
    assert.deepEqual(read.rows, [[1]]);

    // Second Node worker reuses the compiled WebAssembly.Module and starts isolated.
    const secondWorker = new NodeWorker(workerScript, { eval: true, type: "module" });
    const secondClient = createWorkerClient(secondWorker);
    try {
      const secondReady = await secondClient.request({
        type: "initialize",
        compiledModule: ready.compiledModule,
      });
      assert.equal(secondReady.status, "ready");
      const emptyRead = await secondClient.request({ type: "execute", query: "read" });
      assert.deepEqual(emptyRead.rows, [[0]]);
    } finally {
      secondClient.close();
      await secondWorker.terminate();
    }

    // Unexpected Worker exit rejects pending requests and marks the client failed.
    await assert.rejects(client.request({ type: "execute", query: "crash" }), /Worker exited \(7\)/);
    assert.equal(client.failed, true);
  } finally {
    client.close();
    await worker.terminate();
  }
});

function domError(name, message = name) {
  const error = new Error(message);
  error.name = name;
  return error;
}

function createFakeOpfsRoot() {
  function makeFileNode() {
    return {
      kind: "file",
      bytes: new Uint8Array(0),
      locked: false,
      transientLockErrors: [],
    };
  }
  function makeDirNode() {
    return {
      kind: "directory",
      children: new Map(),
    };
  }

  function wrapFile(node) {
    return {
      kind: "file",
      async createSyncAccessHandle() {
        if (node.transientLockErrors.length > 0) {
          throw domError(node.transientLockErrors.shift(), "Simulated browser lock contention.");
        }
        if (node.locked) {
          throw domError("NoModificationAllowedError", "File handle is already open.");
        }
        node.locked = true;
        let closed = false;
        const ensureOpen = () => { if (closed) throw domError("InvalidStateError", "Handle closed."); };
        return {
          getSize() {
            ensureOpen();
            return node.bytes.byteLength;
          },
          read(target, { at = 0 } = {}) {
            ensureOpen();
            const available = Math.max(0, Math.min(target.byteLength, node.bytes.byteLength - at));
            target.set(node.bytes.subarray(at, at + available), 0);
            return available;
          },
          write(source, { at = 0 } = {}) {
            ensureOpen();
            const end = at + source.byteLength;
            if (end > node.bytes.byteLength) {
              const resized = new Uint8Array(end);
              resized.set(node.bytes, 0);
              node.bytes = resized;
            }
            node.bytes.set(source, at);
            return source.byteLength;
          },
          truncate(size) {
            ensureOpen();
            const resized = new Uint8Array(size);
            resized.set(node.bytes.subarray(0, Math.min(size, node.bytes.byteLength)), 0);
            node.bytes = resized;
          },
          flush() {
            ensureOpen();
          },
          close() {
            if (closed) return;
            closed = true;
            node.locked = false;
          },
        };
      },
    };
  }

  function wrapDir(node) {
    return {
      kind: "directory",
      _node: node,
      async getDirectoryHandle(name, { create = false } = {}) {
        let child = node.children.get(name);
        if (!child) {
          if (!create) throw domError("NotFoundError", `Missing directory ${name}`);
          child = makeDirNode();
          node.children.set(name, child);
        }
        if (child.kind !== "directory") throw domError("TypeMismatchError");
        return wrapDir(child);
      },
      async getFileHandle(name, { create = false } = {}) {
        let child = node.children.get(name);
        if (!child) {
          if (!create) throw domError("NotFoundError", `Missing file ${name}`);
          child = makeFileNode();
          node.children.set(name, child);
        }
        if (child.kind !== "file") throw domError("TypeMismatchError");
        return wrapFile(child);
      },
      async *entries() {
        for (const [name, child] of node.children.entries()) {
          yield [name, child.kind === "directory" ? wrapDir(child) : wrapFile(child)];
        }
      },
      async removeEntry(name, { recursive = false } = {}) {
        const child = node.children.get(name);
        if (!child) throw domError("NotFoundError", `Missing entry ${name}`);
        if (child.kind === "directory" && child.children.size > 0 && !recursive) {
          throw domError("InvalidModificationError");
        }
        node.children.delete(name);
      },
    };
  }

  const rootNode = makeDirNode();
  return { rootNode, root: wrapDir(rootNode) };
}

function createFakeLocks() {
  const held = new Set();
  return {
    held,
    async request(name, options, callback) {
      if (held.has(name)) {
        if (options?.ifAvailable) return callback(null);
        throw new Error("Blocking lock wait not expected in tests.");
      }
      held.add(name);
      try {
        return await callback({ name, mode: options?.mode ?? "exclusive" });
      } finally {
        held.delete(name);
      }
    },
  };
}

test("OPFS dual-slot store uses checksummed gen-0 sentinel, fails closed on zeroed/corrupt/missing manifest or corrupt slot, and requires explicit read-only salvage", async () => {
  const { rootNode, root } = createFakeOpfsRoot();

  // Manifest slot codec accepts gen-0 initial sentinel and published records,
  // and rejects all-zero bytes, header corruption, and invalid slots.
  const sentinel = encodeInitialManifestSentinel();
  assert.deepEqual(decodeManifestSlot(sentinel), {
    generation: 0n,
    activeSlot: 0,
    payloadLength: 0,
    payloadCrc32: 0,
  });
  assert.equal(decodeManifestSlot(new Uint8Array(MANIFEST_RECORD_BYTES)), null);

  const encoded = encodeManifestSlot({
    generation: 3n,
    activeSlot: 1,
    payloadLength: 10,
    payloadCrc32: 0x12345678,
  });
  assert.deepEqual(decodeManifestSlot(encoded), {
    generation: 3n,
    activeSlot: 1,
    payloadLength: 10,
    payloadCrc32: 0x12345678,
  });
  const corruptedHeader = encoded.slice();
  corruptedHeader[10] ^= 0x01;
  assert.equal(decodeManifestSlot(corruptedHeader), null);

  const store1 = await openOpfsStore({ rootDirectory: root });
  assert.deepEqual(store1.load(), { snapshot: null, generation: 0n, activeSlot: null, salvaged: false });
  const snap1 = new TextEncoder().encode("HWDUMP01-gen1");
  const snap2 = new TextEncoder().encode("HWDUMP01-gen2-longer");
  const commit1 = store1.commit(snap1);
  assert.equal(commit1.generation, 1n);
  assert.equal(commit1.activeSlot, 0);
  store1.close();

  // After generation 1, slot 0 [0..32] holds the checksummed HWOPFS01 gen-0 initial sentinel
  // (NOT all-zero bytes) and slot 1 [32..64] holds gen 1: normal reopen succeeds cleanly.
  const dirNode = rootNode.children.get("hawdb-playground");
  const manifestNode = dirNode.children.get(MANIFEST_FILENAME);
  assert.deepEqual(manifestNode.bytes.subarray(0, MANIFEST_RECORD_BYTES), sentinel);

  const storeGen1 = await openOpfsStore({ rootDirectory: root });
  const loaded1 = storeGen1.load();
  assert.equal(loaded1.generation, 1n);
  assert.equal(loaded1.activeSlot, 0);
  assert.equal(loaded1.salvaged, false);
  assert.deepEqual(loaded1.snapshot, snap1);

  const commit2 = storeGen1.commit(snap2);
  assert.equal(commit2.generation, 2n);
  assert.equal(commit2.activeSlot, 1);
  storeGen1.close();

  // Clean reopen loads generation 2.
  const store2 = await openOpfsStore({ rootDirectory: root });
  const loaded2 = store2.load();
  assert.equal(loaded2.generation, 2n);
  assert.equal(loaded2.activeSlot, 1);
  assert.equal(loaded2.salvaged, false);
  assert.deepEqual(loaded2.snapshot, snap2);
  store2.close();

  // Corrupt gen 2's payload while gen 2's manifest record remains checksum-valid:
  // default load() MUST fail closed (never silently fall back to gen 1) and retain all 3 files.
  const slotANode = dirNode.children.get(SLOT_FILENAMES[0]);
  const slotBNode = dirNode.children.get(SLOT_FILENAMES[1]);
  const savedManifest = manifestNode.bytes.slice();
  const savedSlotB = slotBNode.bytes.slice();
  slotBNode.bytes[0] ^= 0xff;
  const beforeManifest = manifestNode.bytes.slice();
  const beforeSlotA = slotANode.bytes.slice();
  const beforeSlotB = slotBNode.bytes.slice();

  const storeCorruptSlot = await openOpfsStore({ rootDirectory: root });
  assert.throws(
    () => storeCorruptSlot.load(),
    (error) =>
      error.code === "OPFS_NEWEST_SLOT_CORRUPT" &&
      error.failedGeneration === "2" &&
      error.failedSlot === 1 &&
      error.salvageableGeneration === "1",
  );
  assert.deepEqual(manifestNode.bytes, beforeManifest);
  assert.deepEqual(slotANode.bytes, beforeSlotA);
  assert.deepEqual(slotBNode.bytes, beforeSlotB);

  // Truncated newer payload also fails closed without overwriting evidence.
  slotBNode.bytes = savedSlotB.subarray(0, 4).slice();
  const truncatedSlotB = slotBNode.bytes.slice();
  assert.throws(
    () => storeCorruptSlot.load(),
    (error) =>
      error.code === "OPFS_NEWEST_SLOT_CORRUPT" &&
      error.failedGeneration === "2" &&
      error.salvageableGeneration === "1",
  );
  assert.deepEqual(manifestNode.bytes, beforeManifest);
  assert.deepEqual(slotANode.bytes, beforeSlotA);
  assert.deepEqual(slotBNode.bytes, truncatedSlotB);

  // Explicit read-only salvage opens gen 1, refuses commits, and leaves all 3 files untouched.
  const salvaged = storeCorruptSlot.load({ allowSalvagePrevious: true });
  assert.equal(salvaged.generation, 1n);
  assert.equal(salvaged.activeSlot, 0);
  assert.equal(salvaged.salvaged, true);
  assert.equal(salvaged.readOnly, true);
  assert.equal(salvaged.corruptGeneration, 2n);
  assert.deepEqual(salvaged.snapshot, snap1);
  assert.equal(storeCorruptSlot.readOnly, true);
  assert.throws(
    () => storeCorruptSlot.commit(new TextEncoder().encode("must-not-write")),
    (error) => error.code === "OPFS_SALVAGE_READ_ONLY",
  );
  assert.deepEqual(manifestNode.bytes, beforeManifest);
  assert.deepEqual(slotANode.bytes, beforeSlotA);
  assert.deepEqual(slotBNode.bytes, truncatedSlotB);
  storeCorruptSlot.close();

  // Corrupt 1 byte in gen 2's 32-byte manifest record (offset 0): default load() MUST fail
  // closed instead of silently returning gen 1 as writable Ready, and retain all 3 files.
  slotBNode.bytes = savedSlotB.slice();
  manifestNode.bytes = savedManifest.slice();
  manifestNode.bytes[0] ^= 0x01;
  const corruptManifestSnap = manifestNode.bytes.slice();
  const storeManifestCorrupt = await openOpfsStore({ rootDirectory: root });
  assert.throws(
    () => storeManifestCorrupt.load(),
    (error) =>
      error.code === "OPFS_MANIFEST_RECORD_CORRUPT" &&
      error.salvageableGeneration === "1",
  );
  assert.deepEqual(manifestNode.bytes, corruptManifestSnap);
  assert.deepEqual(slotANode.bytes, beforeSlotA);
  assert.deepEqual(slotBNode.bytes, savedSlotB);

  // Explicit read-only salvage recovers gen 1, refuses commits, and retains all 3 files.
  const salvagedManifest = storeManifestCorrupt.load({ allowSalvagePrevious: true });
  assert.equal(salvagedManifest.generation, 1n);
  assert.equal(salvagedManifest.activeSlot, 0);
  assert.equal(salvagedManifest.salvaged, true);
  assert.equal(salvagedManifest.readOnly, true);
  assert.equal(salvagedManifest.corruptGeneration, null);
  assert.deepEqual(salvagedManifest.snapshot, snap1);
  assert.throws(
    () => storeManifestCorrupt.commit(new TextEncoder().encode("must-not-write")),
    (error) => error.code === "OPFS_SALVAGE_READ_ONLY",
  );
  assert.deepEqual(manifestNode.bytes, corruptManifestSnap);
  storeManifestCorrupt.close();

  // Zeroing out gen 2's ENTIRE 32-byte record (offset 0) MUST fail closed too (all-zero is
  // never accepted as an unused gen-1 partner because gen 1 writes a checksummed gen-0 sentinel).
  manifestNode.bytes = savedManifest.slice();
  manifestNode.bytes.fill(0, 0, MANIFEST_RECORD_BYTES);
  const storeZeroedGen2Record = await openOpfsStore({ rootDirectory: root });
  assert.throws(
    () => storeZeroedGen2Record.load(),
    (error) =>
      error.code === "OPFS_MANIFEST_RECORD_CORRUPT" &&
      error.salvageableGeneration === "1",
  );
  storeZeroedGen2Record.close();

  // Zeroing out slot 1 next to generation 2 MUST fail closed.
  manifestNode.bytes = savedManifest.slice();
  manifestNode.bytes.fill(0, MANIFEST_RECORD_BYTES, MANIFEST_RECORD_BYTES * 2);
  const storeZeroedGen1Record = await openOpfsStore({ rootDirectory: root });
  assert.throws(
    () => storeZeroedGen1Record.load(),
    (error) =>
      error.code === "OPFS_MANIFEST_RECORD_CORRUPT" &&
      error.salvageableGeneration === "2",
  );
  storeZeroedGen1Record.close();

  // Unexpected manifest file size (e.g., truncated to 40 bytes) must fail closed.
  manifestNode.bytes = savedManifest.subarray(0, 40).slice();
  const storeTruncatedManifest = await openOpfsStore({ rootDirectory: root });
  assert.throws(
    () => storeTruncatedManifest.load(),
    (error) =>
      error.code === "OPFS_MANIFEST_RECORD_CORRUPT" &&
      error.salvageableGeneration === "2",
  );
  storeTruncatedManifest.close();

  // Truncating manifest to 0 bytes while snapshot slots hold data MUST fail closed (NOT empty!).
  manifestNode.bytes = new Uint8Array(0);
  const storeEmptyManifestWithSlots = await openOpfsStore({ rootDirectory: root });
  assert.throws(
    () => storeEmptyManifestWithSlots.load(),
    (error) => error.code === "OPFS_MANIFEST_CORRUPT",
  );
  assert.equal(manifestNode.bytes.byteLength, 0);
  assert.deepEqual(slotANode.bytes, beforeSlotA);
  assert.deepEqual(slotBNode.bytes, savedSlotB);
  storeEmptyManifestWithSlots.close();

  // Deleting manifest.hawdb while snapshot slots exist MUST fail closed WITHOUT recreating it.
  dirNode.children.delete(MANIFEST_FILENAME);
  await assert.rejects(
    openOpfsStore({ rootDirectory: root }),
    (error) => error.code === "OPFS_MANIFEST_CORRUPT",
  );
  assert.equal(dirNode.children.has(MANIFEST_FILENAME), false);
  assert.deepEqual(slotANode.bytes, beforeSlotA);
  assert.deepEqual(slotBNode.bytes, savedSlotB);

  // Restore manifest and corrupt BOTH manifest slots: must fail closed and NOT wipe or return empty.
  dirNode.children.set(MANIFEST_FILENAME, manifestNode);
  manifestNode.bytes = savedManifest.slice();
  manifestNode.bytes[0] ^= 0xff;
  manifestNode.bytes[MANIFEST_RECORD_BYTES] ^= 0xff;
  const storeCorrupt = await openOpfsStore({ rootDirectory: root });
  assert.throws(
    () => storeCorrupt.load(),
    (error) => error.code === "OPFS_MANIFEST_CORRUPT",
  );
  storeCorrupt.close();
});

test("OPFS open and cleanup retry Chrome NoModificationAllowedError and Safari InvalidStateError and preserve sibling files", async () => {
  const { rootNode, root } = createFakeOpfsRoot();
  const sibling = await root.getFileHandle("other-app.txt", { create: true });
  const siblingHandle = await sibling.createSyncAccessHandle();
  siblingHandle.write(new TextEncoder().encode("keep-me"), { at: 0 });
  siblingHandle.close();

  // Seed playground files.
  const seeded = await openOpfsStore({ rootDirectory: root });
  seeded.commit(new TextEncoder().encode("payload"));
  seeded.close();

  // Inject Chrome + Safari transient lock errors on manifest and slot-a.
  const dirNode = rootNode.children.get("hawdb-playground");
  dirNode.children.get(MANIFEST_FILENAME).transientLockErrors.push("NoModificationAllowedError");
  dirNode.children.get(SLOT_FILENAMES[0]).transientLockErrors.push("InvalidStateError");

  let clock = 0;
  const sleeps = [];
  const reopened = await openOpfsStore({
    rootDirectory: root,
    lockWaitMs: 500,
    intervalMs: 50,
    now: () => clock,
    sleep: async (ms) => { sleeps.push(ms); clock += ms; },
  });
  assert.equal(reopened.load().generation, 1n);
  assert.deepEqual(sleeps, [50, 50]);
  reopened.close();

  // Verify timeout preserves the original browser lock error name.
  dirNode.children.get(MANIFEST_FILENAME).transientLockErrors.push(
    "InvalidStateError",
    "InvalidStateError",
    "InvalidStateError",
  );
  let timeoutClock = 0;
  await assert.rejects(
    openOpfsStore({
      rootDirectory: root,
      lockWaitMs: 60,
      intervalMs: 40,
      now: () => timeoutClock,
      sleep: async (ms) => { timeoutClock += ms; },
    }),
    (error) => error.name === "InvalidStateError",
  );
  dirNode.children.get(MANIFEST_FILENAME).transientLockErrors.length = 0;

  // Cleanup probes all files with Chrome/Safari retry, deletes only hawdb-playground, preserves sibling.
  dirNode.children.get(SLOT_FILENAMES[1]).transientLockErrors.push(
    "NoModificationAllowedError",
    "InvalidStateError",
  );
  let cleanupClock = 0;
  const report = await clearOpfsDirectory({
    rootDirectory: root,
    lockWaitMs: 1000,
    intervalMs: 50,
    now: () => cleanupClock,
    sleep: async (ms) => { cleanupClock += ms; },
  });
  assert.deepEqual(report, { removed: true, probedFiles: 3 });
  assert.equal(rootNode.children.has("hawdb-playground"), false);
  assert.equal(rootNode.children.has("other-app.txt"), true);

  // Idempotent when directory is already absent.
  const secondClear = await clearOpfsDirectory({ rootDirectory: root });
  assert.deepEqual(secondClear, { removed: false, probedFiles: 0 });

  // Rejects invalid directory names.
  await assert.rejects(clearOpfsDirectory({ rootDirectory: root, directoryName: "../escape" }), /Invalid OPFS directory/);
});

test("opfs-session enforces single-writer Web Lock, clean close, and lock-held Cleanup Worker discard", async () => {
  const locks = createFakeLocks();
  assert.equal(persistentStorageAvailable({ nav: { storage: { getDirectory() {} }, locks } }), true);
  assert.equal(persistentStorageAvailable({ nav: { storage: {} } }), false);

  const events = [];
  function createInProcessWorker() {
    const worker = {
      terminated: false,
      onmessage: null,
      postMessage(message) {
        events.push(`main:${message.type}`);
        queueMicrotask(() => {
          if (message.type === "initialize") {
            worker.onmessage?.({
              data: { id: message.id, status: "ready", storage: message.storage, restored: false, generation: "0" },
            });
          } else if (message.type === "close") {
            worker.onmessage?.({ data: { id: message.id, status: "closed" } });
          } else {
            worker.onmessage?.({ data: { id: message.id, status: "ok", columns: [], rows: [] } });
          }
        });
      },
      terminate() {
        this.terminated = true;
        events.push("main:terminate");
      },
    };
    return worker;
  }

  function createInProcessCleanupWorker() {
    const worker = {
      terminated: false,
      onmessage: null,
      postMessage(message) {
        events.push(`cleanup:${message.op}:lockHeld=${locks.held.has("test-lock")}`);
        queueMicrotask(() => {
          worker.onmessage?.({ data: { ok: true, removed: true, probedFiles: 3 } });
        });
      },
      terminate() {
        this.terminated = true;
        events.push("cleanup:terminate");
      },
    };
    return worker;
  }

  const session = await openPlaygroundSession({
    storage: "opfs",
    lockName: "test-lock",
    locks,
    createWorker: createInProcessWorker,
    createCleanupWorker: createInProcessCleanupWorker,
  });
  assert.equal(locks.held.has("test-lock"), true);

  // Second concurrent open and concurrent clear must both be refused.
  await assert.rejects(
    openPlaygroundSession({
      storage: "opfs",
      lockName: "test-lock",
      locks,
      createWorker: createInProcessWorker,
    }),
    (error) => error.code === "OPFS_LOCK_HELD",
  );
  await assert.rejects(
    clearPersistentStorage({
      lockName: "test-lock",
      locks,
      createCleanupWorker: createInProcessCleanupWorker,
    }),
    (error) => error.code === "OPFS_LOCK_HELD",
  );

  // Clean close sends close to Worker, terminates, releases Web Lock without calling cleanup.
  await session.close();
  assert.equal(locks.held.has("test-lock"), false);
  assert.deepEqual(events, ["main:initialize", "main:close", "main:terminate"]);

  // Reopen and discard: must terminate main Worker and run Cleanup Worker WHILE Web Lock stays held!
  events.length = 0;
  const session2 = await openPlaygroundSession({
    storage: "opfs",
    lockName: "test-lock",
    locks,
    createWorker: createInProcessWorker,
    createCleanupWorker: createInProcessCleanupWorker,
  });
  const cleanupReport = await session2.discard();
  assert.deepEqual(cleanupReport, { removed: true, probedFiles: 3 });
  assert.equal(locks.held.has("test-lock"), false);
  assert.deepEqual(events, [
    "main:initialize",
    "main:terminate",
    "cleanup:clear:lockHeld=true",
    "cleanup:terminate",
  ]);
});

test("worker-runtime persists OPFS snapshots only when commitEpoch advances and closes handles on close/failure", async () => {
  const { root } = createFakeOpfsRoot();
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();

  function makeFakeBridge(initialItems = []) {
    const items = [...initialItems];
    let epoch = BigInt(items.length);
    return {
      commitEpoch: () => epoch,
      exportSnapshot: () => encoder.encode(JSON.stringify(items)),
      execute(query) {
        if (query.startsWith("WRITE:")) {
          items.push(query.slice(6));
          epoch += 1n;
          return JSON.stringify({ status: "ok", columns: [], rows: [] });
        }
        return JSON.stringify({ status: "ok", columns: ["items"], rows: [[items]] });
      },
    };
  }

  let openedStore;
  const out1 = [];
  const handle1 = createQueryHandler({
    initialize: () => {},
    createBridge: () => makeFakeBridge(),
    createBridgeFromSnapshot: (bytes) => makeFakeBridge(JSON.parse(decoder.decode(bytes))),
    openStore: async ({ directory }) => {
      openedStore = await openOpfsStore({ rootDirectory: root, directoryName: directory });
      return openedStore;
    },
    postMessage: (msg) => out1.push(msg),
  });

  await handle1({ data: { id: 1, type: "initialize", storage: "opfs", directory: "hawdb-playground" } });
  await handle1({ data: { id: 2, type: "execute", query: "READ" } });
  await handle1({ data: { id: 3, type: "execute", query: "WRITE:alpha" } });
  await handle1({ data: { id: 4, type: "execute", query: "READ" } });
  await handle1({ data: { id: 5, type: "close" } });

  assert.equal(out1[0].status, "ready");
  assert.equal(out1[0].restored, false);
  assert.equal(out1[1].persisted, undefined);
  assert.equal(out1[2].persisted.generation, "1");
  assert.equal(out1[3].persisted, undefined);
  assert.equal(out1[4].status, "closed");
  assert.equal(openedStore.closed, true);

  // Reopen in a second Worker handler and verify snapshot recovery.
  const out2 = [];
  const handle2 = createQueryHandler({
    initialize: () => {},
    createBridge: () => assert.fail("Expected restore from OPFS snapshot."),
    createBridgeFromSnapshot: (bytes) => makeFakeBridge(JSON.parse(decoder.decode(bytes))),
    openStore: ({ directory }) => openOpfsStore({ rootDirectory: root, directoryName: directory }),
    postMessage: (msg) => out2.push(msg),
  });
  await handle2({ data: { id: 1, type: "initialize", storage: "opfs", directory: "hawdb-playground" } });
  await handle2({ data: { id: 2, type: "execute", query: "READ" } });
  await handle2({ data: { id: 3, type: "close" } });

  assert.equal(out2[0].status, "ready");
  assert.equal(out2[0].restored, true);
  assert.equal(out2[0].generation, "1");
  assert.deepEqual(out2[1].rows, [[["alpha"]]]);
  assert.equal(out2[2].status, "closed");
  assert.equal(crc32(encoder.encode("123456789")), 0xcbf43926);
});

test("OPFS session commits two acknowledged generations, fails closed on newer slot corruption, retains artifacts, and exposes gen 1 only via explicit read-only salvage", async () => {
  const { rootNode, root } = createFakeOpfsRoot();
  const locks = createFakeLocks();
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();

  function makeFakeBridge(initialItems = []) {
    const items = [...initialItems];
    let epoch = BigInt(items.length);
    return {
      commitEpoch: () => epoch,
      exportSnapshot: () => encoder.encode(JSON.stringify(items)),
      execute(query) {
        if (query.startsWith("WRITE:")) {
          items.push(query.slice(6));
          epoch += 1n;
          return JSON.stringify({ status: "ok", columns: [], rows: [] });
        }
        return JSON.stringify({ status: "ok", columns: ["items"], rows: [[items]] });
      },
    };
  }

  function createSessionWorker() {
    let terminated = false;
    const worker = {
      onmessage: null,
      onerror: null,
      postMessage(data) {
        if (terminated) return;
        queueMicrotask(() => {
          void handler({ data });
        });
      },
      terminate() {
        terminated = true;
      },
    };
    const handler = createQueryHandler({
      initialize: () => {},
      createBridge: () => makeFakeBridge(),
      createBridgeFromSnapshot: (bytes) => makeFakeBridge(JSON.parse(decoder.decode(bytes))),
      openStore: ({ directory }) => openOpfsStore({ rootDirectory: root, directoryName: directory }),
      postMessage: (msg) => {
        if (!terminated) worker.onmessage?.({ data: msg });
      },
    });
    return worker;
  }

  // 1. Commit and acknowledge generation 1 and generation 2.
  const session1 = await openPlaygroundSession({
    storage: "opfs",
    locks,
    createWorker: createSessionWorker,
  });
  const w1 = await session1.request({ type: "execute", query: "WRITE:gen1" });
  assert.equal(w1.status, "ok");
  assert.equal(w1.persisted.generation, "1");
  const w2 = await session1.request({ type: "execute", query: "WRITE:gen2" });
  assert.equal(w2.status, "ok");
  assert.equal(w2.persisted.generation, "2");
  await session1.close();
  assert.equal(locks.held.size, 0);

  // 2. Corrupt generation 2's slot payload while manifest remains checksum-valid.
  const dirNode = rootNode.children.get("hawdb-playground");
  const manifestNode = dirNode.children.get(MANIFEST_FILENAME);
  const slotANode = dirNode.children.get(SLOT_FILENAMES[0]);
  const slotBNode = dirNode.children.get(SLOT_FILENAMES[1]);
  slotBNode.bytes[slotBNode.bytes.byteLength - 1] ^= 0xff;
  const manifestSnapshot = manifestNode.bytes.slice();
  const slotASnapshot = slotANode.bytes.slice();
  const slotBSnapshot = slotBNode.bytes.slice();

  // 3. Normal reopen must fail closed (never silently return gen 1) and leave every artifact intact.
  await assert.rejects(
    openPlaygroundSession({
      storage: "opfs",
      locks,
      createWorker: createSessionWorker,
    }),
    (error) =>
      error.code === "OPFS_NEWEST_SLOT_CORRUPT" &&
      error.failedGeneration === "2" &&
      error.salvageableGeneration === "1",
  );
  assert.equal(locks.held.size, 0);
  assert.deepEqual(manifestNode.bytes, manifestSnapshot);
  assert.deepEqual(slotANode.bytes, slotASnapshot);
  assert.deepEqual(slotBNode.bytes, slotBSnapshot);

  // 4. Explicit salvage opens generation 1 read-only, allows reads, refuses writes, and retains all artifacts.
  const salvagedSession = await openPlaygroundSession({
    storage: "opfs",
    recoverOlder: true,
    locks,
    createWorker: createSessionWorker,
  });
  assert.equal(salvagedSession.restored, true);
  assert.equal(salvagedSession.salvaged, true);
  assert.equal(salvagedSession.readOnly, true);
  assert.equal(salvagedSession.generation, "1");
  assert.equal(salvagedSession.corruptGeneration, "2");

  const salvagedRead = await salvagedSession.request({ type: "execute", query: "READ" });
  assert.equal(salvagedRead.status, "ok");
  assert.deepEqual(salvagedRead.rows, [[["gen1"]]]);

  const refusedWrite = await salvagedSession.request({ type: "execute", query: "WRITE:gen3" });
  assert.equal(refusedWrite.status, "error");
  assert.equal(refusedWrite.error.code, "OPFS_SALVAGE_READ_ONLY");
  await salvagedSession.close();
  assert.equal(locks.held.size, 0);
  assert.deepEqual(manifestNode.bytes, manifestSnapshot);
  assert.deepEqual(slotANode.bytes, slotASnapshot);
  assert.deepEqual(slotBNode.bytes, slotBSnapshot);
});

test("OPFS session fails closed when the latest acknowledged manifest record is corrupted, retains all artifacts, and exposes gen 1 only via explicit read-only salvage", async () => {
  const { rootNode, root } = createFakeOpfsRoot();
  const locks = createFakeLocks();
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();

  function makeFakeBridge(initialItems = []) {
    const items = [...initialItems];
    let epoch = BigInt(items.length);
    return {
      commitEpoch: () => epoch,
      exportSnapshot: () => encoder.encode(JSON.stringify(items)),
      execute(query) {
        if (query.startsWith("WRITE:")) {
          items.push(query.slice(6));
          epoch += 1n;
          return JSON.stringify({ status: "ok", columns: [], rows: [] });
        }
        return JSON.stringify({ status: "ok", columns: ["items"], rows: [[items]] });
      },
    };
  }

  function createSessionWorker() {
    let terminated = false;
    const worker = {
      onmessage: null,
      onerror: null,
      postMessage(data) {
        if (terminated) return;
        queueMicrotask(() => {
          void handler({ data });
        });
      },
      terminate() {
        terminated = true;
      },
    };
    const handler = createQueryHandler({
      initialize: () => {},
      createBridge: () => makeFakeBridge(),
      createBridgeFromSnapshot: (bytes) => makeFakeBridge(JSON.parse(decoder.decode(bytes))),
      openStore: ({ directory }) => openOpfsStore({ rootDirectory: root, directoryName: directory }),
      postMessage: (msg) => {
        if (!terminated) worker.onmessage?.({ data: msg });
      },
    });
    return worker;
  }

  // 1. Commit and acknowledge generation 1 and generation 2.
  const session1 = await openPlaygroundSession({
    storage: "opfs",
    locks,
    createWorker: createSessionWorker,
  });
  const w1 = await session1.request({ type: "execute", query: "WRITE:gen1" });
  assert.equal(w1.status, "ok");
  assert.equal(w1.persisted.generation, "1");
  const w2 = await session1.request({ type: "execute", query: "WRITE:gen2" });
  assert.equal(w2.status, "ok");
  assert.equal(w2.persisted.generation, "2");
  await session1.close();
  assert.equal(locks.held.size, 0);

  // 2. Flip 1 byte in generation 2's 32-byte manifest record (offset 0) AFTER acknowledgement.
  const dirNode = rootNode.children.get("hawdb-playground");
  const manifestNode = dirNode.children.get(MANIFEST_FILENAME);
  const slotANode = dirNode.children.get(SLOT_FILENAMES[0]);
  const slotBNode = dirNode.children.get(SLOT_FILENAMES[1]);
  manifestNode.bytes[0] ^= 0x01;
  const manifestSnapshot = manifestNode.bytes.slice();
  const slotASnapshot = slotANode.bytes.slice();
  const slotBSnapshot = slotBNode.bytes.slice();

  // 3. Normal reopen MUST fail closed (never silently become writable Ready on gen 1)
  // and must preserve all three OPFS artifacts byte-for-byte untouched.
  await assert.rejects(
    openPlaygroundSession({
      storage: "opfs",
      locks,
      createWorker: createSessionWorker,
    }),
    (error) =>
      error.code === "OPFS_MANIFEST_RECORD_CORRUPT" &&
      error.salvageableGeneration === "1",
  );
  assert.equal(locks.held.size, 0);
  assert.deepEqual(manifestNode.bytes, manifestSnapshot);
  assert.deepEqual(slotANode.bytes, slotASnapshot);
  assert.deepEqual(slotBNode.bytes, slotBSnapshot);

  // 4. Explicit read-only salvage reads generation 1, refuses mutations, and leaves all artifacts untouched.
  const salvagedSession = await openPlaygroundSession({
    storage: "opfs",
    recoverOlder: true,
    locks,
    createWorker: createSessionWorker,
  });
  assert.equal(salvagedSession.restored, true);
  assert.equal(salvagedSession.salvaged, true);
  assert.equal(salvagedSession.readOnly, true);
  assert.equal(salvagedSession.generation, "1");
  assert.equal(salvagedSession.corruptGeneration, null);

  const salvagedRead = await salvagedSession.request({ type: "execute", query: "READ" });
  assert.equal(salvagedRead.status, "ok");
  assert.deepEqual(salvagedRead.rows, [[["gen1"]]]);

  const refusedWrite = await salvagedSession.request({ type: "execute", query: "WRITE:gen3" });
  assert.equal(refusedWrite.status, "error");
  assert.equal(refusedWrite.error.code, "OPFS_SALVAGE_READ_ONLY");
  await salvagedSession.close();
  assert.equal(locks.held.size, 0);
  assert.deepEqual(manifestNode.bytes, manifestSnapshot);
  assert.deepEqual(slotANode.bytes, slotASnapshot);
  assert.deepEqual(slotBNode.bytes, slotBSnapshot);
});

test("OPFS session fails closed when manifest is truncated/deleted or latest record is zeroed after acknowledging two generations, while a genuinely new store initializes safely", async () => {
  const { rootNode, root } = createFakeOpfsRoot();
  const locks = createFakeLocks();
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();

  function makeFakeBridge(initialItems = []) {
    const items = [...initialItems];
    let epoch = BigInt(items.length);
    return {
      commitEpoch: () => epoch,
      exportSnapshot: () => encoder.encode(JSON.stringify(items)),
      execute(query) {
        if (query.startsWith("WRITE:")) {
          items.push(query.slice(6));
          epoch += 1n;
          return JSON.stringify({ status: "ok", columns: [], rows: [] });
        }
        return JSON.stringify({ status: "ok", columns: ["items"], rows: [[items]] });
      },
    };
  }

  function createSessionWorker() {
    let terminated = false;
    const worker = {
      onmessage: null,
      onerror: null,
      postMessage(data) {
        if (terminated) return;
        queueMicrotask(() => {
          void handler({ data });
        });
      },
      terminate() {
        terminated = true;
      },
    };
    const handler = createQueryHandler({
      initialize: () => {},
      createBridge: () => makeFakeBridge(),
      createBridgeFromSnapshot: (bytes) => makeFakeBridge(JSON.parse(decoder.decode(bytes))),
      openStore: ({ directory }) => openOpfsStore({ rootDirectory: root, directoryName: directory }),
      postMessage: (msg) => {
        if (!terminated) worker.onmessage?.({ data: msg });
      },
    });
    return worker;
  }

  // 1. A genuinely new store (no manifest and no slot data) initializes safely as empty.
  const freshSession = await openPlaygroundSession({
    storage: "opfs",
    locks,
    createWorker: createSessionWorker,
  });
  assert.equal(freshSession.restored, false);
  assert.equal(freshSession.generation, "0");
  const w1 = await freshSession.request({ type: "execute", query: "WRITE:gen1" });
  assert.equal(w1.status, "ok");
  assert.equal(w1.persisted.generation, "1");
  const w2 = await freshSession.request({ type: "execute", query: "WRITE:gen2" });
  assert.equal(w2.status, "ok");
  assert.equal(w2.persisted.generation, "2");
  await freshSession.close();
  assert.equal(locks.held.size, 0);

  const dirNode = rootNode.children.get("hawdb-playground");
  const manifestNode = dirNode.children.get(MANIFEST_FILENAME);
  const slotANode = dirNode.children.get(SLOT_FILENAMES[0]);
  const slotBNode = dirNode.children.get(SLOT_FILENAMES[1]);
  const slotASnapshot = slotANode.bytes.slice();
  const slotBSnapshot = slotBNode.bytes.slice();

  // 2. Zero out the ENTIRE latest 32-byte manifest record (offset 0 = gen 2):
  // normal reopen MUST fail closed (NOT treat offset 0 as unused gen-1 slot) and leave all 3 files untouched.
  manifestNode.bytes.fill(0, 0, MANIFEST_RECORD_BYTES);
  const zeroedManifestSnapshot = manifestNode.bytes.slice();
  await assert.rejects(
    openPlaygroundSession({
      storage: "opfs",
      locks,
      createWorker: createSessionWorker,
    }),
    (error) =>
      error.code === "OPFS_MANIFEST_RECORD_CORRUPT" &&
      error.salvageableGeneration === "1",
  );
  assert.equal(locks.held.size, 0);
  assert.deepEqual(manifestNode.bytes, zeroedManifestSnapshot);
  assert.deepEqual(slotANode.bytes, slotASnapshot);
  assert.deepEqual(slotBNode.bytes, slotBSnapshot);

  // Explicit read-only salvage recovers gen 1, refuses mutations, and preserves every artifact.
  const salvagedSession = await openPlaygroundSession({
    storage: "opfs",
    recoverOlder: true,
    locks,
    createWorker: createSessionWorker,
  });
  assert.equal(salvagedSession.salvaged, true);
  assert.equal(salvagedSession.readOnly, true);
  assert.equal(salvagedSession.generation, "1");
  const read1 = await salvagedSession.request({ type: "execute", query: "READ" });
  assert.deepEqual(read1.rows, [[["gen1"]]]);
  const refusedWrite = await salvagedSession.request({ type: "execute", query: "WRITE:gen3" });
  assert.equal(refusedWrite.status, "error");
  assert.equal(refusedWrite.error.code, "OPFS_SALVAGE_READ_ONLY");
  await salvagedSession.close();
  assert.equal(locks.held.size, 0);
  assert.deepEqual(manifestNode.bytes, zeroedManifestSnapshot);
  assert.deepEqual(slotANode.bytes, slotASnapshot);
  assert.deepEqual(slotBNode.bytes, slotBSnapshot);

  // 3. Truncate manifest.hawdb to 0 bytes: normal reopen MUST fail closed (NOT report a new empty store)
  // and must leave manifest.hawdb and both snapshot slots untouched.
  manifestNode.bytes = new Uint8Array(0);
  await assert.rejects(
    openPlaygroundSession({
      storage: "opfs",
      locks,
      createWorker: createSessionWorker,
    }),
    (error) => error.code === "OPFS_MANIFEST_CORRUPT",
  );
  assert.equal(locks.held.size, 0);
  assert.equal(manifestNode.bytes.byteLength, 0);
  assert.deepEqual(slotANode.bytes, slotASnapshot);
  assert.deepEqual(slotBNode.bytes, slotBSnapshot);

  // 4. Delete manifest.hawdb completely: normal reopen MUST fail closed WITHOUT recreating manifest.hawdb
  // or touching either snapshot slot.
  dirNode.children.delete(MANIFEST_FILENAME);
  await assert.rejects(
    openPlaygroundSession({
      storage: "opfs",
      locks,
      createWorker: createSessionWorker,
    }),
    (error) => error.code === "OPFS_MANIFEST_CORRUPT",
  );
  assert.equal(locks.held.size, 0);
  assert.equal(dirNode.children.has(MANIFEST_FILENAME), false);
  assert.deepEqual(slotANode.bytes, slotASnapshot);
  assert.deepEqual(slotBNode.bytes, slotBSnapshot);
});

test("OPFS session preserves exact directory and file state without recreating missing slot files when either slot is deleted after two acknowledged commits", async () => {
  const { rootNode, root } = createFakeOpfsRoot();
  const locks = createFakeLocks();
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();

  function makeFakeBridge(initialItems = []) {
    const items = [...initialItems];
    let epoch = BigInt(items.length);
    return {
      commitEpoch: () => epoch,
      exportSnapshot: () => encoder.encode(JSON.stringify(items)),
      execute(query) {
        if (query.startsWith("WRITE:")) {
          items.push(query.slice(6));
          epoch += 1n;
          return JSON.stringify({ status: "ok", columns: [], rows: [] });
        }
        return JSON.stringify({ status: "ok", columns: ["items"], rows: [[items]] });
      },
    };
  }

  function createSessionWorker() {
    let terminated = false;
    const worker = {
      onmessage: null,
      onerror: null,
      postMessage(data) {
        if (terminated) return;
        queueMicrotask(() => {
          void handler({ data });
        });
      },
      terminate() {
        terminated = true;
      },
    };
    const handler = createQueryHandler({
      initialize: () => {},
      createBridge: () => makeFakeBridge(),
      createBridgeFromSnapshot: (bytes) => makeFakeBridge(JSON.parse(decoder.decode(bytes))),
      openStore: ({ directory }) => openOpfsStore({ rootDirectory: root, directoryName: directory }),
      postMessage: (msg) => {
        if (!terminated) worker.onmessage?.({ data: msg });
      },
    });
    return worker;
  }

  // 1. Commit and acknowledge generations 1 (slot-a) and 2 (slot-b).
  const session1 = await openPlaygroundSession({
    storage: "opfs",
    locks,
    createWorker: createSessionWorker,
  });
  await session1.request({ type: "execute", query: "WRITE:gen1" });
  await session1.request({ type: "execute", query: "WRITE:gen2" });
  await session1.close();
  assert.equal(locks.held.size, 0);

  const dirNode = rootNode.children.get("hawdb-playground");
  const manifestNode = dirNode.children.get(MANIFEST_FILENAME);
  const slotANode = dirNode.children.get(SLOT_FILENAMES[0]);
  const slotBNode = dirNode.children.get(SLOT_FILENAMES[1]);
  const manifestSnapshot = manifestNode.bytes.slice();
  const slotASnapshot = slotANode.bytes.slice();
  const slotBSnapshot = slotBNode.bytes.slice();

  // 2. Delete newest slot (slot-b.hawdb): normal open must fail closed WITHOUT recreating slot-b.hawdb,
  // and explicit salvage must open gen 1 read-only while preserving the exact directory file set.
  dirNode.children.delete(SLOT_FILENAMES[1]);
  await assert.rejects(
    openPlaygroundSession({
      storage: "opfs",
      locks,
      createWorker: createSessionWorker,
    }),
    (error) =>
      error.code === "OPFS_NEWEST_SLOT_CORRUPT" &&
      error.failedGeneration === "2" &&
      error.failedSlot === 1 &&
      error.salvageableGeneration === "1",
  );
  assert.equal(locks.held.size, 0);
  assert.deepEqual([...dirNode.children.keys()].sort(), [MANIFEST_FILENAME, SLOT_FILENAMES[0]]);
  assert.deepEqual(manifestNode.bytes, manifestSnapshot);
  assert.deepEqual(slotANode.bytes, slotASnapshot);

  const salvagedGen1 = await openPlaygroundSession({
    storage: "opfs",
    recoverOlder: true,
    locks,
    createWorker: createSessionWorker,
  });
  assert.equal(salvagedGen1.salvaged, true);
  assert.equal(salvagedGen1.readOnly, true);
  assert.equal(salvagedGen1.generation, "1");
  const readGen1 = await salvagedGen1.request({ type: "execute", query: "READ" });
  assert.deepEqual(readGen1.rows, [[["gen1"]]]);
  const refusedWrite1 = await salvagedGen1.request({ type: "execute", query: "WRITE:gen3" });
  assert.equal(refusedWrite1.status, "error");
  assert.equal(refusedWrite1.error.code, "OPFS_SALVAGE_READ_ONLY");
  await salvagedGen1.close();
  assert.equal(locks.held.size, 0);
  assert.deepEqual([...dirNode.children.keys()].sort(), [MANIFEST_FILENAME, SLOT_FILENAMES[0]]);
  assert.deepEqual(manifestNode.bytes, manifestSnapshot);
  assert.deepEqual(slotANode.bytes, slotASnapshot);

  // 3. Restore slot-b.hawdb and delete older slot (slot-a.hawdb): normal open must fail closed
  // WITHOUT recreating slot-a.hawdb, and explicit salvage must open gen 2 read-only while
  // preserving the exact directory file set.
  dirNode.children.set(SLOT_FILENAMES[1], slotBNode);
  dirNode.children.delete(SLOT_FILENAMES[0]);
  await assert.rejects(
    openPlaygroundSession({
      storage: "opfs",
      locks,
      createWorker: createSessionWorker,
    }),
    (error) =>
      error.code === "OPFS_MISSING_SLOT_FILE" &&
      error.failedSlot === 0 &&
      error.salvageableGeneration === "2",
  );
  assert.equal(locks.held.size, 0);
  assert.deepEqual([...dirNode.children.keys()].sort(), [MANIFEST_FILENAME, SLOT_FILENAMES[1]]);
  assert.deepEqual(manifestNode.bytes, manifestSnapshot);
  assert.deepEqual(slotBNode.bytes, slotBSnapshot);

  const salvagedGen2 = await openPlaygroundSession({
    storage: "opfs",
    recoverOlder: true,
    locks,
    createWorker: createSessionWorker,
  });
  assert.equal(salvagedGen2.salvaged, true);
  assert.equal(salvagedGen2.readOnly, true);
  assert.equal(salvagedGen2.generation, "2");
  const readGen2 = await salvagedGen2.request({ type: "execute", query: "READ" });
  assert.deepEqual(readGen2.rows, [[["gen1", "gen2"]]]);
  const refusedWrite2 = await salvagedGen2.request({ type: "execute", query: "WRITE:gen3" });
  assert.equal(refusedWrite2.status, "error");
  assert.equal(refusedWrite2.error.code, "OPFS_SALVAGE_READ_ONLY");
  await salvagedGen2.close();
  assert.equal(locks.held.size, 0);
  assert.deepEqual([...dirNode.children.keys()].sort(), [MANIFEST_FILENAME, SLOT_FILENAMES[1]]);
  assert.deepEqual(manifestNode.bytes, manifestSnapshot);
  assert.deepEqual(slotBNode.bytes, slotBSnapshot);
});
