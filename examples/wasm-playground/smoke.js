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

// Run in a real browser after building the WASM artifact:
// await (await import("./smoke.js")).runSmoke()
// await (await import("./smoke.js")).runOpfsSmoke()
import { createWorkerClient } from "./client.js";
import {
  clearPersistentStorage,
  openPlaygroundSession,
  persistentStorageAvailable,
} from "./opfs-session.js";

export async function runSmoke() {
  const worker = new Worker(new URL("./worker.js", import.meta.url), { type: "module" });
  const responseOrder = [];
  const client = createWorkerClient(worker, {
    onResponse: (output) => responseOrder.push(output.id),
  });
  const assert = (condition, message) => { if (!condition) throw new Error(message); };
  const timeout = setTimeout(() => {
    client.close(new Error("Browser smoke timed out."));
  }, 30000);
  const send = (message) => client.request(message);
  const query = (text) => send({ type: "execute", query: text });
  const value = (output, name) => output.rows[0][output.columns.indexOf(name)];
  try {
    // Submit before initialization completes to exercise the actual queue.
    const [ready, write, read, invalid, traversal] = await Promise.all([
      send({ type: "initialize" }),
      query("CREATE (:Memory {id: 9223372036854775807, title: 'Browser memory'})-[:MENTIONS]->(:Entity {name: 'HawDB'})"),
      query("MATCH (m:Memory) RETURN m.id AS id, m.title AS title"),
      query("this is not Cypher"),
      query("MATCH (m:Memory)-[:MENTIONS]->(e:Entity) RETURN e.name AS name"),
    ]);
    assert(ready.status === "ready" && write.status === "ok", "Initialization/write failed.");
    assert(ready.compiledModule instanceof WebAssembly.Module, "Ready response omitted compiled WebAssembly.Module.");
    assert(JSON.stringify(responseOrder) === "[1,2,3,4,5]", "Worker did not serialize requests.");
    assert(value(read, "id").value === "9223372036854775807", "int64 precision was lost.");
    assert(value(read, "id").type === "int64", "int64 type was lost.");
    assert(invalid.status === "error" && invalid.error.kind === "parse", "Missing parse error.");
    assert(value(traversal, "name").value === "HawDB", "Traversal/error recovery failed.");
    const graph = await query("MATCH (m:Memory) RETURN m AS node, NULL AS missing, true AS enabled, 1.5 AS ratio");
    assert(graph.status === "ok", "Graph/scalar query failed.");
    assert(value(graph, "node").type === "map", "Graph value did not serialize.");
    assert(value(graph, "missing").value === null, "Null value did not serialize.");
    assert(value(graph, "enabled").value === true, "Boolean value did not serialize.");
    assert(value(graph, "ratio").value === "1.5", "Float display value was lost.");
    const protocol = await send({ type: "unsupported" });
    assert(protocol.error.kind === "protocol", "Missing protocol error.");
    const oversized = await query("x".repeat(64 * 1024 + 1));
    assert(oversized.error.kind === "query_limit", "Missing input limit error.");
    for (let i = 0; i < 257; i++) {
      const output = await query(`CREATE (:Limit {id: ${i}})`);
      assert(output.status === "ok", "Limit fixture write failed.");
    }
    const limited = await query("MATCH (m:Limit) RETURN m.id AS id");
    assert(limited.status === "error" && !limited.rows, "Result cap returned partial rows.");
    assert(limited.error.message.includes("max_read_result_rows"), "Wrong result cap error.");
    const recovered = await query("MATCH (m:Limit) RETURN m.id AS id LIMIT 1");
    assert(recovered.status === "ok" && recovered.rows.length === 1, "Result cap poisoned state.");

    // Reuse the compiled WebAssembly.Module in a second Worker and confirm isolation.
    const reusedWorker = new Worker(new URL("./worker.js", import.meta.url), { type: "module" });
    const reusedClient = createWorkerClient(reusedWorker);
    try {
      const reusedReady = await reusedClient.request({
        type: "initialize",
        compiledModule: ready.compiledModule,
      });
      assert(reusedReady.status === "ready", "Cached-module initialization failed.");
      const emptyRead = await reusedClient.request({
        type: "execute",
        query: "MATCH (m:Memory) RETURN m.id AS id",
      });
      assert(emptyRead.status === "ok" && emptyRead.rows.length === 0, "Reused-module Worker was not isolated.");
    } finally {
      reusedClient.close();
    }

    return {
      status: "passed",
      browser: navigator.userAgent,
      requests: responseOrder.length,
      checks: [
        "queued initialization",
        "compiled WebAssembly.Module reuse and isolation",
        "serial writes/reads",
        "int64 precision",
        "traversal",
        "graph/scalar/null values",
        "parse/protocol recovery",
        "query input limit",
        "result limit without partial rows",
      ],
    };
  } finally {
    clearTimeout(timeout);
    client.close();
  }
}

export async function runOpfsSmoke({
  directoryName = "hawdb-playground-smoke",
  lockName = "hawdb-wasm-opfs-smoke",
} = {}) {
  const assert = (condition, message) => { if (!condition) throw new Error(message); };
  assert(persistentStorageAvailable(), "OPFS and Web Locks are unavailable in this browser.");

  const root = await navigator.storage.getDirectory();
  const siblingName = "hawdb-smoke-sibling.txt";
  const siblingHandle = await root.getFileHandle(siblingName, { create: true });
  const writable = await siblingHandle.createWritable();
  await writable.write("untouched-sibling");
  await writable.close();

  let session1;
  let session2;
  let session3;
  try {
    await clearPersistentStorage({ directoryName, lockName });

    session1 = await openPlaygroundSession({ storage: "opfs", directoryName, lockName });
    assert(session1.restored === false, "Expected fresh empty OPFS directory.");
    const write = await session1.request({
      type: "execute",
      query: "CREATE (:Memory {id: 9223372036854775807, title: 'OPFS persisted'})-[:MENTIONS]->(:Entity {name: 'HawDB'})",
    });
    assert(write.status === "ok" && write.persisted?.generation === "1", "OPFS write did not persist generation 1.");

    const readOnly = await session1.request({
      type: "execute",
      query: "MATCH (m:Memory) RETURN m.id AS id",
    });
    assert(readOnly.status === "ok" && !readOnly.persisted, "Read-only query should not write OPFS.");

    // Single-writer Web Lock must refuse a concurrent second open and concurrent clear.
    let secondOpenError;
    try {
      await openPlaygroundSession({ storage: "opfs", directoryName, lockName });
    } catch (error) {
      secondOpenError = error;
    }
    assert(secondOpenError?.code === "OPFS_LOCK_HELD", "Concurrent OPFS open was not refused by Web Locks.");

    let concurrentClearError;
    try {
      await clearPersistentStorage({ directoryName, lockName });
    } catch (error) {
      concurrentClearError = error;
    }
    assert(concurrentClearError?.code === "OPFS_LOCK_HELD", "Concurrent clear was not refused by Web Locks.");

    const cachedModule = session1.compiledModule;
    await session1.close();
    session1 = undefined;

    // Reopen must recover persisted graph state and int64 precision.
    session2 = await openPlaygroundSession({
      storage: "opfs",
      directoryName,
      lockName,
      compiledModule: cachedModule,
    });
    assert(session2.restored === true && session2.generation === "1", "OPFS reopen did not restore generation 1.");
    const restoredRead = await session2.request({
      type: "execute",
      query: "MATCH (m:Memory)-[:MENTIONS]->(e:Entity) RETURN m.id AS id, m.title AS title, e.name AS name",
    });
    assert(restoredRead.status === "ok" && restoredRead.rows.length === 1, "Restored graph missing.");
    assert(restoredRead.rows[0][0].value === "9223372036854775807", "Restored int64 lost precision.");
    assert(restoredRead.rows[0][1].value === "OPFS persisted", "Restored node title mismatch.");
    assert(restoredRead.rows[0][2].value === "HawDB", "Restored entity name mismatch.");

    // Discard terminates Worker while holding Web Lock and clears via independent Cleanup Worker.
    const cleanup = await session2.discard();
    session2 = undefined;
    assert(cleanup.removed === true && cleanup.probedFiles >= 3, "Cleanup worker did not probe and remove OPFS directory.");

    // Reopen after discard starts empty.
    session3 = await openPlaygroundSession({
      storage: "opfs",
      directoryName,
      lockName,
      compiledModule: cachedModule,
    });
    assert(session3.restored === false, "OPFS directory was not empty after discard.");
    const emptyRead = await session3.request({
      type: "execute",
      query: "MATCH (m:Memory) RETURN m.id AS id",
    });
    assert(emptyRead.status === "ok" && emptyRead.rows.length === 0, "Expected empty database after discard.");
    await session3.close();
    session3 = undefined;

    // Sibling file at OPFS root must be untouched.
    const surviving = await root.getFileHandle(siblingName, { create: false });
    const survivingText = await (await surviving.getFile()).text();
    assert(survivingText === "untouched-sibling", "Cleanup touched sibling OPFS file.");

    return {
      status: "passed",
      browser: navigator.userAgent,
      checks: [
        "opfs write persistence",
        "read-only queries skip opfs writes",
        "web locks single-writer exclusion",
        "close preserves opfs and reopen restores int64/graph",
        "discard cleanup worker unlocks and removes isolated directory",
        "sibling opfs root files remain untouched",
      ],
    };
  } finally {
    if (session1) await session1.close().catch(() => {});
    if (session2) await session2.close().catch(() => {});
    if (session3) await session3.close().catch(() => {});
    await clearPersistentStorage({ directoryName, lockName }).catch(() => {});
    await root.removeEntry(siblingName).catch(() => {});
  }
}
