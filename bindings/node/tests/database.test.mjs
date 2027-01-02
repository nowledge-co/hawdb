// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { once } from "node:events";
import { Worker } from "node:worker_threads";
import {
  open,
  openInMemory,
  version,
  formatVersion,
  QueryResult,
  restore,
  importDump,
  verifyDump,
  HawDBError,
  QueryCounters,
} from "../dist/index.js";

function workspace(t) {
  const root = mkdtempSync(join(tmpdir(), "hawdb-node-"));
  const handles = [];
  t.after(() => {
    for (const database of handles) database.close();
    rmSync(root, { recursive: true, force: true });
  });
  return {
    root,
    open(name, options) {
      const database = open(join(root, name), options);
      handles.push(database);
      return database;
    },
  };
}

test("worker environment cleanup releases native database ownership", async (t) => {
  const fixture = workspace(t);
  const worker = new Worker(
    new URL("./lifecycle-worker.mjs", import.meta.url),
    {
      workerData: { path: join(fixture.root, "database") },
    },
  );
  const [code] = await once(worker, "exit");
  assert.equal(code, 0);
  const database = fixture.open("database");
  assert.deepEqual(
    database.query("MATCH (n:Note) RETURN n.body AS body").rows,
    [["worker"]],
  );
});

test("parameterized SQL/Cypher preserve bigint, binary, tagged and NULL values", (t) => {
  const db = openInMemory();
  t.after(() => db.close());
  const values = {
    id: 9223372036854775807n,
    bytes: new Uint8Array([0, 128, 255]),
    decimal: { $decimal: "12.34" },
    nil: null,
  };
  assert.deepEqual(
    db
      .query(
        "UNWIND [1] AS seed RETURN $id AS id, $bytes AS bytes, $decimal AS decimal, $nil AS nil",
        values,
      )
      .dicts(),
    [values],
  );
  assert.deepEqual(db.querySQL("SELECT $1 AS id", [values.id]).rows, [
    [values.id],
  ]);
  db.exec("CREATE (:Note {id: $id, body: $body})", { id: 1, body: "hello" });
  assert.deepEqual(db.query("MATCH (n:Note) RETURN n.body AS body").dicts(), [
    { body: "hello" },
  ]);
  assert.match(version(), /^hawdb \d+\.\d+\.\d+/);
  assert.equal(typeof formatVersion(), "number");
  assert.throws(
    () =>
      db.query("UNWIND [1] AS seed RETURN $n AS n", {
        n: 9223372036854775808n,
      }),
    /64|range/,
  );
  assert.throws(() => db.querySQL("SELECT $1", [undefined]), /undefined/);
  assert.throws(
    () => db.querySQL("SELECT $1", new Array(1)),
    /dense|hole|sparse/,
  );
  assert.throws(
    () =>
      db.query("UNWIND [1] AS seed RETURN $n AS n", {
        n: Number.MAX_SAFE_INTEGER + 1,
      }),
    /safe|bigint/,
  );
});

test("query results report the write counters of each Cypher statement", (t) => {
  const db = openInMemory();
  t.after(() => db.close());
  const zero = { ...new QueryCounters() };
  const created = db.query("CREATE (:A {k: 1, v: 5})-[:R]->(:B)").counters;
  assert.ok(created instanceof QueryCounters);
  assert.ok(Object.isFrozen(created));
  assert.deepEqual(
    { ...created },
    {
      ...zero,
      nodesCreated: 2,
      relationshipsCreated: 1,
      labelsAdded: 2,
      propertiesSet: 2,
    },
  );
  assert.equal(created.containsUpdates(), true);
  // A same-value SET still executes, and counts, one property write.
  assert.deepEqual(
    { ...db.query("MATCH (n:A {k: 1}) SET n.v = 5").counters },
    { ...zero, propertiesSet: 1 },
  );
  // A pattern that matches nothing, a read and SQL report all zeros.
  for (const counters of [
    db.query("MATCH (n:A {k: 2}) SET n.v = 5").counters,
    db.query("MATCH (n:A) RETURN n.v AS v").counters,
    db.querySQL("SELECT 1 AS one").counters,
  ]) {
    assert.deepEqual({ ...counters }, zero);
    assert.equal(counters.containsUpdates(), false);
  }
  const inside = db.transaction(
    (tx) => tx.query("CREATE (:A {k: 3})").counters,
  );
  assert.deepEqual(
    { ...inside },
    { ...zero, nodesCreated: 1, labelsAdded: 1, propertiesSet: 1 },
  );
  const deleted = db.query("MATCH (n:A {k: 1}) DETACH DELETE n").counters;
  assert.equal(deleted.nodesDeleted, 1);
  assert.equal(deleted.relationshipsDeleted, 1);
});

test("callback transactions commit together, roll back and expire their scope", (t) => {
  const db = openInMemory();
  t.after(() => db.close());
  db.querySQL("CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)");
  let stale;
  assert.equal(
    db.transaction((tx) => {
      stale = tx;
      tx.querySQL("INSERT INTO notes (id, body) VALUES ($1, $2)", [1, "kept"]);
      tx.exec("CREATE (:Note {body: 'kept'})");
      assert.throws(() => db.querySQL("SELECT * FROM notes"), {
        kind: "transaction_open",
      });
      assert.throws(() => db.close(), { kind: "transaction_open" });
      assert.throws(() => db.transaction(() => {}), {
        kind: "transaction_open",
      });
      return 42;
    }),
    42,
  );
  assert.throws(() => stale.querySQL("SELECT * FROM notes"), {
    kind: "no_transaction",
  });
  const original = new Error("rollback control");
  assert.throws(
    () =>
      db.transaction((tx) => {
        tx.querySQL("INSERT INTO notes (id, body) VALUES ($1, $2)", [
          2,
          "discarded",
        ]);
        tx.exec("CREATE (:Note {body: 'discarded'})");
        throw original;
      }),
    (error) => error === original,
  );
  assert.deepEqual(db.querySQL("SELECT id FROM notes").rows, [[1]]);
  assert.deepEqual(db.query("MATCH (n:Note) RETURN n.body AS body").rows, [
    ["kept"],
  ]);
  assert.throws(
    () =>
      db.transaction((tx) => {
        tx.querySQL("INSERT INTO notes (id, body) VALUES (3, 'discarded')");
        return Promise.resolve(1);
      }),
    /promise|thenable/,
  );
  assert.deepEqual(db.querySQL("SELECT id FROM notes").rows, [[1]]);
  assert.throws(
    () => db.querySQL("INSERT INTO notes (id, body) VALUES (1, 'duplicate')"),
    (error) => error instanceof HawDBError && error.kind === "constraint",
  );
});

test("persistent reopen, backup/restore and logical dump use the same database", (t) => {
  const fixture = workspace(t);
  const { root } = fixture;
  let db = fixture.open("database");
  db.exec("CREATE (:Note {body: 'durable'})");
  assert.equal(db.checkpoint(), undefined);
  assert.throws(
    () => db.transaction(() => db.checkpoint()),
    { kind: "transaction_open" },
  );
  db.close();
  db.close();
  assert.throws(() => db.checkpoint(), { kind: "closed" });
  assert.throws(() => db.query("UNWIND [1] AS seed RETURN 1 AS n"), {
    kind: "closed",
  });
  const ro = fixture.open("database", { readOnly: true });
  assert.throws(() => ro.checkpoint(), { kind: "read_only" });
  ro.close();
  const mem = openInMemory();
  assert.equal(mem.checkpoint(), undefined);
  mem.close();
  db = fixture.open("database");
  assert.deepEqual(db.query("MATCH (n:Note) RETURN n.body AS body").rows, [
    ["durable"],
  ]);
  const backup = join(root, "backup");
  assert.ok(db.backup(backup).file_count > 0);
  assert.ok(db.scrub().checked_file_count > 0);
  restore(backup, join(root, "restored"));
  const restored = fixture.open("restored");
  assert.deepEqual(
    restored.query("MATCH (n:Note) RETURN n.body AS body").rows,
    [["durable"]],
  );
  const dump = join(root, "dump");
  db.export(dump);
  assert.equal(verifyDump(dump).node_count, 1);
  importDump(dump, join(root, "imported"));
  const imported = fixture.open("imported");
  assert.deepEqual(
    imported.query("MATCH (n:Note) RETURN n.body AS body").rows,
    [["durable"]],
  );
  assert.throws(() => importDump(dump, join(root, "imported")));
});

test("configured result budgets refuse atomically and preserve error kinds", (t) => {
  const fixture = workspace(t);
  const { root } = fixture;
  const db = fixture.open("bounded", {
    deploymentProfile: "mobile_embedded",
    namespaceDurabilityAnchor: root,
    maxReadResultRows: 1,
    maxReadResultPayloadBytes: 1024,
    releaseMappedPagesAfterSearch: true,
  });
  assert.throws(
    () => db.query("UNWIND [1, 2] AS n RETURN n"),
    (error) =>
      error instanceof HawDBError &&
      ["read_budget_exceeded", "resource_budget_exceeded"].includes(error.kind),
  );
  assert.deepEqual(db.query("UNWIND [1] AS seed RETURN 1 AS n").rows, [[1]]);
  assert.throws(() => open(join(root, "bad"), { misspelled: true }), {
    kind: "invalid_argument",
  });
  assert.throws(
    () => open(join(root, "bad"), { maxReadResultPayloadBytes: 0 }),
    { kind: "invalid_argument" },
  );
  assert.throws(
    () => open(join(root, "bad"), { deploymentProfile: "desktop" }),
    { kind: "invalid_argument" },
  );
  assert.throws(
    () => open(join(root, "bad"), { namespaceDurabilityAnchor: "" }),
    { kind: "invalid_argument" },
  );
});

test("argument getters cannot dispatch through a handle they closed", () => {
  const db = openInMemory();
  const values = {
    get value() {
      db.close();
      return 1;
    },
  };
  assert.throws(
    () => db.query("UNWIND [1] AS seed RETURN $value AS value", values),
    { kind: "closed" },
  );
  db.close();
});

test("direct N-API query preserves tagged, nested, min-i64 values and rejects cycles", (t) => {
  const db = openInMemory();
  t.after(() => db.close());
  const payload = {
    minId: -9223372036854775808n,
    uuid: { $uuid: "00000000-0000-0000-0000-000000000017" },
    date: { $date: "2026-10-30" },
    vec: { $vector: [1.5, -0.25, 0.5] },
    nested: { list: [1, "two", new Uint8Array([9, 8, 7]), null] },
  };
  const res = db.query(
    "UNWIND [1] AS s RETURN $minId AS minId, $uuid AS uuid, $date AS date, $vec AS vec, $nested AS nested",
    payload,
  );
  assert.deepEqual(res.dicts(), [payload]);
  const cyclic = {};
  cyclic.self = cyclic;
  assert.throws(
    () => db.query("UNWIND [1] AS s RETURN $c AS c", { c: cyclic }),
    /cycle/,
  );
});

test("__proto__ columns and nested map keys stay own data properties", (t) => {
  const scalar = 42;
  const objVal = { polluted: true };

  // 1. Direct QueryResult.dicts() with __proto__ column (scalar & object).
  for (const val of [scalar, objVal]) {
    const [dict] = new QueryResult(["__proto__"], [[val]]).dicts();
    assert.equal(Object.getPrototypeOf(dict), Object.prototype);
    assert.equal(Object.hasOwn(dict, "__proto__"), true);
    assert.deepEqual(
      Object.getOwnPropertyDescriptor(dict, "__proto__").value,
      val,
    );
    assert.equal("polluted" in dict, false);
  }

  // 2. Real query returning nested map with own __proto__ key and __proto__ column alias.
  const db = openInMemory();
  t.after(() => db.close());
  for (const val of [scalar, objVal]) {
    const nestedInput = Object.defineProperty({}, "__proto__", {
      value: val,
      writable: true,
      enumerable: true,
      configurable: true,
    });
    const res = db.query(
      "UNWIND [1] AS s RETURN $nested AS nested, $raw AS __proto__",
      { nested: nestedInput, raw: val },
    );

    // Check positional row value before dicts() is called.
    const nestedPositional = res.rows[0][0];
    assert.equal(Object.getPrototypeOf(nestedPositional), Object.prototype);
    assert.equal(Object.hasOwn(nestedPositional, "__proto__"), true);
    assert.deepEqual(
      Object.getOwnPropertyDescriptor(nestedPositional, "__proto__").value,
      val,
    );
    assert.equal("polluted" in nestedPositional, false);

    // Check dicts() row and nested map.
    const [dict] = res.dicts();
    assert.equal(Object.getPrototypeOf(dict), Object.prototype);
    assert.equal(Object.hasOwn(dict, "__proto__"), true);
    assert.deepEqual(
      Object.getOwnPropertyDescriptor(dict, "__proto__").value,
      val,
    );
    assert.equal("polluted" in dict, false);

    const nestedDict = dict.nested;
    assert.equal(Object.getPrototypeOf(nestedDict), Object.prototype);
    assert.equal(Object.hasOwn(nestedDict, "__proto__"), true);
    assert.deepEqual(
      Object.getOwnPropertyDescriptor(nestedDict, "__proto__").value,
      val,
    );
    assert.equal("polluted" in nestedDict, false);
  }
});
