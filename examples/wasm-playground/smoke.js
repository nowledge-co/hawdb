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
import { createWorkerClient } from "./client.js";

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
