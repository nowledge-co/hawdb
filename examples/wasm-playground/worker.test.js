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
