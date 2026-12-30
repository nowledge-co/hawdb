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

import { getNative } from "./native.js";
import { parseLosslessJson, stringifyParameters } from "./json.js";
import {
  SQLStatement,
  createDrizzlePgProxy,
  createDrizzlePgProxyBatch,
} from "./drizzle.js";

export { SQLStatement, createDrizzlePgProxy, createDrizzlePgProxyBatch };

const constructorToken = Symbol("HawDB database");
const optionKeys = {
  deploymentProfile: "deployment_profile",
  namespaceDurabilityAnchor: "namespace_durability_anchor",
  readOnly: "read_only",
  durability: "durability",
  maxReadResultRows: "max_read_result_rows",
  maxReadIntermediateRows: "max_read_intermediate_rows",
  maxReadResultPayloadBytes: "max_read_result_payload_bytes",
  relationalMonotonicAppendFastPath: "relational_monotonic_append_fast_path",
  releaseMappedPagesAfterSearch: "release_mapped_pages_after_search",
};

export class HawDBError extends Error {
  constructor(kind, message, details = {}) {
    super(message);
    this.name = "HawDBError";
    this.kind = kind;
    this.details = details;
  }
}

function call(operation) {
  try {
    return operation();
  } catch (error) {
    let envelope;
    try {
      envelope = parseLosslessJson(error.message);
    } catch {
      throw error;
    }
    if (
      !envelope ||
      typeof envelope.kind !== "string" ||
      typeof envelope.message !== "string"
    )
      throw error;
    const { kind, message, ...details } = envelope;
    throw new HawDBError(kind, message, details);
  }
}

function text(value, name) {
  if (typeof value !== "string" || value.length === 0)
    throw new TypeError(`${name} must be a non-empty string`);
  return value;
}

// The C ABI's "counters" keys, by QueryCounters field.
const counterKeys = {
  nodesCreated: "nodes_created",
  nodesDeleted: "nodes_deleted",
  relationshipsCreated: "relationships_created",
  relationshipsDeleted: "relationships_deleted",
  propertiesSet: "properties_set",
  labelsAdded: "labels_added",
  labelsRemoved: "labels_removed",
  indexesAdded: "indexes_added",
  indexesRemoved: "indexes_removed",
  constraintsAdded: "constraints_added",
  constraintsRemoved: "constraints_removed",
};

export class QueryCounters {
  constructor(values = {}) {
    for (const name of Object.keys(counterKeys)) this[name] = values[name] ?? 0;
    Object.freeze(this);
  }
  containsUpdates() {
    return Object.keys(counterKeys).some((name) => this[name] !== 0);
  }
}

export class QueryResult {
  constructor(columns, rows, counters = new QueryCounters()) {
    this.columns = columns;
    this.rows = rows;
    this.counters = counters;
  }
  dicts() {
    const columns = this.columns;
    const width = columns.length;
    const rows = this.rows;
    const result = new Array(rows.length);
    for (let r = 0; r < rows.length; r += 1) {
      const row = rows[r];
      const dict = {};
      for (let c = 0; c < width; c += 1) {
        const name = columns[c];
        if (name in dict) {
          Object.defineProperty(dict, name, {
            value: row[c],
            writable: true,
            enumerable: true,
            configurable: true,
          });
        } else {
          dict[name] = row[c];
        }
      }
      result[r] = dict;
    }
    return result;
  }
}

export class Database {
  #native;
  #closed = false;
  #transaction = null;

  constructor(native, token) {
    if (token !== constructorToken)
      throw new TypeError("Use open() or openInMemory() to create a database");
    this.#native = native;
  }

  #assertOpen() {
    if (this.#closed)
      throw new HawDBError("closed", "HawDB database is closed");
  }

  #assertOutsideTransaction() {
    this.#assertOpen();
    if (this.#transaction !== null)
      throw new HawDBError(
        "transaction_open",
        "Use the transaction argument while its callback is running",
      );
  }

  #query(statement, values, sql, token = null) {
    this.#assertOpen();
    if (
      token !== null ? token !== this.#transaction : this.#transaction !== null
    ) {
      throw new HawDBError(
        token === null ? "transaction_open" : "no_transaction",
        "Statement is outside its transaction scope",
      );
    }
    const query = text(statement, "Statement");
    if (
      sql
        ? !Array.isArray(values)
        : values === null || typeof values !== "object" || Array.isArray(values)
    ) {
      throw new TypeError(
        sql
          ? "SQL parameters must be an array"
          : "Cypher parameters must be an object",
      );
    }
    const raw = call(() =>
      this.#native.queryDirect(query, values, sql, token !== null),
    );
    return new QueryResult(
      raw.columns,
      raw.rows,
      new QueryCounters(raw.counters),
    );
  }

  query(statement, values = {}) {
    return this.#query(statement, values, false);
  }
  querySQL(statement, values = []) {
    return this.#query(statement, values, true);
  }
  prepareSQL(statement) {
    return new SQLStatement(statement, (values = []) =>
      this.#query(statement, values, true),
    );
  }
  exec(statement, values = {}) {
    this.query(statement, values);
  }

  transaction(body) {
    this.#assertOutsideTransaction();
    if (typeof body !== "function")
      throw new TypeError("Transaction body must be a synchronous function");
    call(() => this.#native.begin());
    const token = Symbol("HawDB transaction");
    this.#transaction = token;
    const transaction = Object.freeze({
      query: (statement, values = {}) =>
        this.#query(statement, values, false, token),
      querySQL: (statement, values = []) =>
        this.#query(statement, values, true, token),
      prepareSQL: (statement) =>
        new SQLStatement(statement, (values = []) =>
          this.#query(statement, values, true, token),
        ),
      exec: (statement, values = {}) => {
        this.#query(statement, values, false, token);
      },
    });
    let committing = false;
    try {
      const value = body(transaction);
      if (
        value !== null &&
        (typeof value === "object" || typeof value === "function") &&
        typeof value.then === "function"
      ) {
        throw new TypeError(
          "Transaction body must not return a promise or thenable",
        );
      }
      committing = true;
      call(() => this.#native.commit());
      return value;
    } catch (error) {
      // Commit closes the native transaction even on an uncertain publication.
      if (!committing) {
        try {
          call(() => this.#native.rollback());
        } catch (rollbackError) {
          throw new AggregateError(
            [error, rollbackError],
            "Transaction and rollback both failed",
          );
        }
      }
      throw error;
    } finally {
      this.#transaction = null;
    }
  }

  checkpoint() {
    this.#assertOutsideTransaction();
    call(() => this.#native.checkpoint());
  }

  backup(destination) {
    this.#assertOutsideTransaction();
    return parseLosslessJson(
      call(() => this.#native.backup(text(destination, "Destination"))),
    );
  }

  export(destination) {
    this.#assertOutsideTransaction();
    return parseLosslessJson(
      call(() => this.#native.export(text(destination, "Destination"))),
    );
  }

  scrub() {
    this.#assertOutsideTransaction();
    return parseLosslessJson(call(() => this.#native.scrub()));
  }

  close() {
    if (this.#closed) return;
    this.#assertOutsideTransaction();
    call(() => this.#native.close());
    this.#closed = true;
  }

  [Symbol.dispose]() {
    this.close();
  }
}

export function open(path, options = {}) {
  text(path, "Database path");
  if (options === null || typeof options !== "object" || Array.isArray(options))
    throw new TypeError("Open options must be an object");
  const nativeOptions = {};
  for (const key of Object.keys(options)) {
    if (!Object.hasOwn(optionKeys, key))
      throw new HawDBError("invalid_argument", `Unknown open option ${key}`);
    const value = options[key];
    if (value !== undefined) nativeOptions[optionKeys[key]] = value;
  }
  const encoded = stringifyParameters(nativeOptions);
  return new Database(
    call(() => getNative().NativeDatabase.open(path, encoded)),
    constructorToken,
  );
}

export function openInMemory() {
  return new Database(
    call(() => getNative().NativeDatabase.openInMemory()),
    constructorToken,
  );
}

export function version() {
  return call(() => getNative().version());
}
export function formatVersion() {
  return call(() => getNative().formatVersion());
}
export function dumpFormatVersion() {
  return call(() => getNative().dumpFormatVersion());
}
export function restore(source, destination) {
  return parseLosslessJson(
    call(() =>
      getNative().restore(
        text(source, "Backup source"),
        text(destination, "Destination"),
        false,
      ),
    ),
  );
}
export function importDump(source, destination) {
  return parseLosslessJson(
    call(() =>
      getNative().restore(
        text(source, "Dump source"),
        text(destination, "Destination"),
        true,
      ),
    ),
  );
}
export function verifyDump(path) {
  return parseLosslessJson(
    call(() => getNative().verifyDump(text(path, "Dump path"))),
  );
}
export function confirmDumpPublication(path) {
  call(() => getNative().confirmDumpPublication(text(path, "Destination")));
}
