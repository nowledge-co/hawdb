// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  HawDBError,
  SQLStatement,
  createDrizzlePgProxy,
  createDrizzlePgProxyBatch,
  openInMemory,
} from "../dist/index.js";

test("prepareSQL provides run, all, get, values, pluck and preserves transaction scope", (t) => {
  const db = openInMemory();
  t.after(() => db.close());

  db.querySQL(
    "CREATE TABLE threads (id BIGINT PRIMARY KEY, title TEXT NOT NULL, pinned BOOLEAN NOT NULL)",
  );
  const insert = db.prepareSQL(
    "INSERT INTO threads (id, title, pinned) VALUES ($1, $2, $3)",
  );
  assert.ok(insert instanceof SQLStatement);
  assert.equal(
    insert.sql,
    "INSERT INTO threads (id, title, pinned) VALUES ($1, $2, $3)",
  );

  insert.run([1, "first", true]);
  insert.run([2, "second", false]);

  const byId = db.prepareSQL(
    "SELECT id, title, pinned FROM threads WHERE id = $1",
  );
  assert.deepEqual(byId.get([1]), { id: 1, title: "first", pinned: true });
  assert.equal(byId.get([999]), undefined);
  assert.deepEqual(byId.all([2]), [{ id: 2, title: "second", pinned: false }]);
  assert.deepEqual(byId.values([1]), [[1, "first", true]]);

  const listTitles = db.prepareSQL(
    "SELECT title FROM threads ORDER BY id ASC",
  );
  assert.deepEqual(listTitles.pluck(), ["first", "second"]);

  let leakedTxStmt;
  db.transaction((tx) => {
    // Database-scoped statement must refuse execution inside an open transaction.
    assert.throws(() => byId.get([1]), (error) => {
      assert.ok(error instanceof HawDBError);
      assert.equal(error.kind, "transaction_open");
      return true;
    });
    const txInsert = tx.prepareSQL(
      "INSERT INTO threads (id, title, pinned) VALUES ($1, $2, $3)",
    );
    txInsert.run([3, "in-tx", true]);
    leakedTxStmt = tx.prepareSQL("SELECT title FROM threads WHERE id = $1");
    assert.deepEqual(leakedTxStmt.get([3]), { title: "in-tx" });
  });

  // Transaction-scoped statement must refuse execution after commit.
  assert.throws(() => leakedTxStmt.get([3]), (error) => {
    assert.ok(error instanceof HawDBError);
    assert.equal(error.kind, "no_transaction");
    return true;
  });
  assert.deepEqual(listTitles.pluck(), ["first", "second", "in-tx"]);
});

test("createDrizzlePgProxy and createDrizzlePgProxyBatch follow drizzle-orm/pg-proxy contract", async (t) => {
  const db = openInMemory();
  t.after(() => db.close());

  const proxy = createDrizzlePgProxy(db);
  const batch = createDrizzlePgProxyBatch(db);

  await proxy(
    "CREATE TABLE messages (id BIGINT PRIMARY KEY, body TEXT, created_at TIMESTAMPTZ)",
    [],
    "execute",
  );

  const createdAt = new Date("2026-04-01T12:30:00.000Z");
  await proxy(
    "INSERT INTO messages (id, body, created_at) VALUES ($1, $2, $3)",
    [1, "hello", createdAt],
    "execute",
  );
  await proxy(
    "INSERT INTO messages (id, body, created_at) VALUES ($1, $2, $3)",
    [2, undefined, undefined],
    "execute",
  );

  const allRes = await proxy(
    "SELECT id, body FROM messages ORDER BY id ASC",
    [],
    "all",
  );
  assert.deepEqual(allRes, {
    rows: [
      [1, "hello"],
      [2, null],
    ],
  });

  const getHit = await proxy(
    "SELECT id, body FROM messages WHERE id = $1",
    [1],
    "get",
  );
  assert.deepEqual(getHit, { rows: [1, "hello"] });

  const getMiss = await proxy(
    "SELECT id, body FROM messages WHERE id = $1",
    [999],
    "get",
  );
  assert.deepEqual(getMiss, { rows: undefined });

  const valuesRes = await proxy(
    "SELECT id FROM messages WHERE id = $1",
    [2],
    "values",
  );
  assert.deepEqual(valuesRes, { rows: [[2]] });

  // Atomic batch commits together.
  const batchRes = await batch([
    {
      sql: "INSERT INTO messages (id, body) VALUES ($1, $2)",
      params: [3, "b1"],
      method: "execute",
    },
    {
      sql: "SELECT id, body FROM messages WHERE id = $1",
      params: [3],
      method: "get",
    },
  ]);
  assert.deepEqual(batchRes, [{ rows: [] }, { rows: [3, "b1"] }]);

  // Failing batch rolls back every earlier statement in the batch.
  await assert.rejects(
    batch([
      {
        sql: "INSERT INTO messages (id, body) VALUES ($1, $2)",
        params: [4, "should-rollback"],
        method: "execute",
      },
      {
        sql: "INSERT INTO messages (id, body) VALUES ($1, $2)",
        params: [1, "duplicate-pk"],
        method: "execute",
      },
    ]),
  );
  const afterRollback = await proxy(
    "SELECT id FROM messages WHERE id = $1",
    [4],
    "get",
  );
  assert.deepEqual(afterRollback, { rows: undefined });

  // Invalid Date and unsupported method fail closed.
  await assert.rejects(
    proxy("SELECT $1", [new Date("not-a-date")], "all"),
    RangeError,
  );
  await assert.rejects(proxy("SELECT 1", [], "unknown"), TypeError);
});
