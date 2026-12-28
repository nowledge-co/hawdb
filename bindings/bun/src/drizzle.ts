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

export interface SqlResultLike<V = unknown> {
  readonly columns: string[];
  readonly rows: V[][];
  dicts(): Record<string, V>[];
}

export interface SqlQueryable<
  V = unknown,
  R extends SqlResultLike<V> = SqlResultLike<V>,
> {
  querySQL(sql: string, parameters?: V[]): R;
}

export interface TransactionalSqlQueryable<
  V = unknown,
  R extends SqlResultLike<V> = SqlResultLike<V>,
> extends SqlQueryable<V, R> {
  transaction<T>(body: (transaction: SqlQueryable<V, R>) => T): T;
}

/**
 * Reusable handle for one parameterized PostgreSQL-dialect SQL statement bound
 * to a `Database` or `Transaction`. Execution always enforces the owner's
 * closed-handle and transaction-scope invariants while reusing HawDB's native
 * SQL template cache.
 */
export class SQLStatement<
  V = unknown,
  R extends SqlResultLike<V> = SqlResultLike<V>,
> {
  readonly sql: string;
  readonly #execute: (parameters: V[]) => R;

  constructor(sql: string, execute: (parameters: V[]) => R) {
    if (typeof sql !== "string" || sql.length === 0) {
      throw new TypeError("Statement must be a non-empty string");
    }
    if (typeof execute !== "function") {
      throw new TypeError("Statement executor must be a function");
    }
    this.sql = sql;
    this.#execute = execute;
  }

  /** Execute the statement and return the full `QueryResult`. */
  run(parameters: V[] = []): R {
    if (!Array.isArray(parameters)) {
      throw new TypeError("SQL parameters must be an array");
    }
    return this.#execute(parameters);
  }

  /** Execute the statement and return all rows as column-keyed objects. */
  all(parameters: V[] = []): Record<string, V>[] {
    return this.run(parameters).dicts();
  }

  /** Execute the statement and return the first row as an object, or `undefined`. */
  get(parameters: V[] = []): Record<string, V> | undefined {
    const result = this.run(parameters);
    if (result.rows.length === 0) {
      return undefined;
    }
    const columns = result.columns;
    const row = result.rows[0];
    const dict: Record<string, V> = {};
    for (let index = 0; index < columns.length; index += 1) {
      const name = columns[index];
      if (name in dict) {
        Object.defineProperty(dict, name, {
          value: row[index],
          writable: true,
          enumerable: true,
          configurable: true,
        });
      } else {
        dict[name] = row[index];
      }
    }
    return dict;
  }

  /** Execute the statement and return all rows as positional value arrays. */
  values(parameters: V[] = []): V[][] {
    return this.run(parameters).rows;
  }

  /** Execute the statement and return the first column of every row. */
  pluck(parameters: V[] = []): V[] {
    const result = this.run(parameters);
    if (result.rows.length === 0) {
      return [];
    }
    if (result.columns.length === 0) {
      throw new RangeError("Cannot pluck from a query result with zero columns");
    }
    return result.rows.map((row) => row[0]);
  }
}

export type DrizzlePgProxyMethod = "all" | "execute" | "values" | "get";

export interface DrizzlePgProxyRowsResult<V = unknown> {
  rows: V[][];
}

export interface DrizzlePgProxySingleRowResult<V = unknown> {
  rows: V[] | undefined;
}

export type DrizzlePgProxyResult<V = unknown> =
  | DrizzlePgProxyRowsResult<V>
  | DrizzlePgProxySingleRowResult<V>;

export interface DrizzlePgProxyCallback<V = unknown> {
  (
    sql: string,
    params: unknown[],
    method: "all" | "execute" | "values",
    typings?: unknown[],
  ): Promise<DrizzlePgProxyRowsResult<V>>;
  (
    sql: string,
    params: unknown[],
    method: "get",
    typings?: unknown[],
  ): Promise<DrizzlePgProxySingleRowResult<V>>;
  (
    sql: string,
    params: unknown[],
    method: DrizzlePgProxyMethod,
    typings?: unknown[],
  ): Promise<DrizzlePgProxyResult<V>>;
}

export interface DrizzlePgProxyBatchQuery {
  sql: string;
  params: unknown[];
  method: DrizzlePgProxyMethod;
}

export type DrizzlePgProxyBatchCallback<V = unknown> = (
  queries: DrizzlePgProxyBatchQuery[],
) => Promise<DrizzlePgProxyResult<V>[]>;

function normalizeDrizzleParameter(value: unknown): unknown {
  if (value === undefined || value === null) {
    return null;
  }
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) {
      throw new RangeError("Invalid Date parameter cannot be encoded for HawDB");
    }
    return { $datetime: value.toISOString() };
  }
  if (value instanceof Uint8Array) {
    return value;
  }
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  return value;
}

function executeDrizzleStep<V>(
  target: SqlQueryable<V>,
  sql: string,
  params: unknown[],
  method: DrizzlePgProxyMethod,
): DrizzlePgProxyResult<V> {
  if (typeof sql !== "string" || sql.length === 0) {
    throw new TypeError("Drizzle SQL query must be a non-empty string");
  }
  if (!Array.isArray(params)) {
    throw new TypeError("Drizzle SQL parameters must be an array");
  }
  if (
    method !== "all" &&
    method !== "execute" &&
    method !== "values" &&
    method !== "get"
  ) {
    throw new TypeError(`Unsupported Drizzle pg-proxy method "${String(method)}"`);
  }
  const normalized = params.map(normalizeDrizzleParameter) as V[];
  const result = target.querySQL(sql, normalized);
  if (method === "get") {
    return { rows: result.rows[0] };
  }
  return { rows: result.rows };
}

/**
 * Create a callback compatible with `drizzle(callback, { schema })` from
 * `drizzle-orm/pg-proxy`. Works with either a `Database` or an active
 * `Transaction`.
 */
export function createDrizzlePgProxy<V = unknown>(
  target: SqlQueryable<V>,
): DrizzlePgProxyCallback<V> {
  if (
    target === null ||
    typeof target !== "object" ||
    typeof target.querySQL !== "function"
  ) {
    throw new TypeError(
      "createDrizzlePgProxy requires a HawDB Database or Transaction",
    );
  }
  function proxy(
    sql: string,
    params: unknown[],
    method: "all" | "execute" | "values",
    typings?: unknown[],
  ): Promise<DrizzlePgProxyRowsResult<V>>;
  function proxy(
    sql: string,
    params: unknown[],
    method: "get",
    typings?: unknown[],
  ): Promise<DrizzlePgProxySingleRowResult<V>>;
  function proxy(
    sql: string,
    params: unknown[],
    method: DrizzlePgProxyMethod,
    typings?: unknown[],
  ): Promise<DrizzlePgProxyResult<V>>;
  async function proxy(
    sql: string,
    params: unknown[],
    method: DrizzlePgProxyMethod,
  ): Promise<DrizzlePgProxyResult<V>> {
    return executeDrizzleStep(target, sql, params, method);
  }
  return proxy;
}

/**
 * Create an atomic batch helper that runs a sequence of pg-proxy query steps
 * inside one synchronous `database.transaction`. Use it directly alongside
 * `drizzle(createDrizzlePgProxy(database), { schema })` (note that
 * `drizzle-orm/pg-proxy`'s `drizzle(callback, config?)` accepts only the single
 * query callback and optional config).
 */
export function createDrizzlePgProxyBatch<V = unknown>(
  database: TransactionalSqlQueryable<V>,
): DrizzlePgProxyBatchCallback<V> {
  if (
    database === null ||
    typeof database !== "object" ||
    typeof database.transaction !== "function"
  ) {
    throw new TypeError(
      "createDrizzlePgProxyBatch requires a HawDB Database with transaction()",
    );
  }
  return async (
    queries: DrizzlePgProxyBatchQuery[],
  ): Promise<DrizzlePgProxyResult<V>[]> => {
    if (!Array.isArray(queries)) {
      throw new TypeError("Drizzle batch queries must be an array");
    }
    return database.transaction((tx) =>
      queries.map((item) =>
        executeDrizzleStep(tx, item.sql, item.params, item.method),
      ),
    );
  };
}
