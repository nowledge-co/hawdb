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

import { describe, expect, test } from "bun:test";
import {
  SQLStatement,
  createDrizzlePgProxy,
  createDrizzlePgProxyBatch,
  type SqlQueryable,
  type SqlResultLike,
  type TransactionalSqlQueryable,
} from "../src/drizzle.ts";

class FakeDatabase implements TransactionalSqlQueryable<unknown, SqlResultLike<unknown>> {
  readonly log: { sql: string; params: unknown[] }[] = [];
  private store = new Map<number, { id: number; body: unknown }>();

  querySQL(sql: string, parameters: unknown[] = []): SqlResultLike<unknown> {
    this.log.push({ sql, params: parameters });
    if (sql.startsWith("INSERT")) {
      const id = parameters[0] as number;
      if (this.store.has(id)) {
        throw new Error(`duplicate pk ${id}`);
      }
      this.store.set(id, { id, body: parameters[1] });
      return { columns: [], rows: [], dicts: () => [] };
    }
    if (sql.startsWith("SELECT")) {
      const id = parameters[0] as number | undefined;
      const entries =
        id === undefined
          ? [...this.store.values()].sort((a, b) => a.id - b.id)
          : this.store.has(id)
            ? [this.store.get(id)!]
            : [];
      const rows = entries.map((e) => [e.id, e.body]);
      return {
        columns: ["id", "body"],
        rows,
        dicts: () => entries.map((e) => ({ id: e.id, body: e.body })),
      };
    }
    throw new Error(`unexpected sql: ${sql}`);
  }

  transaction<T>(body: (tx: SqlQueryable<unknown, SqlResultLike<unknown>>) => T): T {
    const snapshot = new Map(this.store);
    try {
      return body(this);
    } catch (error) {
      this.store = snapshot;
      throw error;
    }
  }
}

describe("SQLStatement and Drizzle pg-proxy adapter", () => {
  test("SQLStatement exposes run, all, get, values, and pluck", () => {
    const db = new FakeDatabase();
    const insert = new SQLStatement("INSERT INTO t VALUES ($1, $2)", (params) =>
      db.querySQL("INSERT INTO t VALUES ($1, $2)", params),
    );
    const select = new SQLStatement("SELECT id, body FROM t WHERE id = $1", (params) =>
      db.querySQL("SELECT id, body FROM t WHERE id = $1", params),
    );
    const selectAll = new SQLStatement("SELECT id, body FROM t", (params) =>
      db.querySQL("SELECT id, body FROM t", params),
    );

    insert.run([1, "alpha"]);
    insert.run([2, "beta"]);

    expect(select.get([1])).toEqual({ id: 1, body: "alpha" });
    expect(select.get([99])).toBeUndefined();
    expect(select.all([2])).toEqual([{ id: 2, body: "beta" }]);
    expect(select.values([1])).toEqual([[1, "alpha"]]);
    expect(selectAll.pluck()).toEqual([1, 2]);
  });

  test("createDrizzlePgProxy and createDrizzlePgProxyBatch normalize parameters and roll back on error", async () => {
    const db = new FakeDatabase();
    const proxy = createDrizzlePgProxy(db);
    // Assignable to drizzle-orm/pg-proxy's RemoteCallback signature.
    const remoteCallback: (
      sql: string,
      params: any[],
      method: "all" | "execute",
      typings?: any[],
    ) => Promise<{ rows: any[] }> = proxy;
    void remoteCallback;
    const batch = createDrizzlePgProxyBatch(db);

    const timestamp = new Date("2026-04-01T00:00:00.000Z");
    await proxy("INSERT INTO t VALUES ($1, $2)", [1, timestamp], "execute");
    await proxy("INSERT INTO t VALUES ($1, $2)", [2, undefined], "execute");

    expect(await proxy("SELECT id, body FROM t WHERE id = $1", [1], "get")).toEqual({
      rows: [1, { $datetime: "2026-04-01T00:00:00.000Z" }],
    });
    expect(await proxy("SELECT id, body FROM t WHERE id = $1", [2], "get")).toEqual({
      rows: [2, null],
    });
    expect(await proxy("SELECT id, body FROM t WHERE id = $1", [999], "get")).toEqual({
      rows: undefined,
    });
    expect(await proxy("SELECT id, body FROM t", [], "all")).toEqual({
      rows: [
        [1, { $datetime: "2026-04-01T00:00:00.000Z" }],
        [2, null],
      ],
    });

    await expect(
      batch([
        { sql: "INSERT INTO t VALUES ($1, $2)", params: [3, "rollback"], method: "execute" },
        { sql: "INSERT INTO t VALUES ($1, $2)", params: [1, "dup"], method: "execute" },
      ]),
    ).rejects.toThrow("duplicate pk 1");

    expect(await proxy("SELECT id, body FROM t WHERE id = $1", [3], "get")).toEqual({
      rows: undefined,
    });
  });
});
