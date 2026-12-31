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

import { CString, openNativeLibrary, type NativeLibrary, type NativePointer } from "./native.ts";
import { parseLosslessJson, stringifyParameters } from "./json.ts";
import { resolvePrebuiltLibrary } from "./platform.ts";
import {
  SQLStatement,
  createDrizzlePgProxy,
  createDrizzlePgProxyBatch,
  type DrizzlePgProxyBatchCallback,
  type DrizzlePgProxyBatchQuery,
  type DrizzlePgProxyCallback,
  type DrizzlePgProxyMethod,
  type DrizzlePgProxyResult,
  type DrizzlePgProxyRowsResult,
  type DrizzlePgProxySingleRowResult,
  type SqlQueryable,
  type SqlResultLike,
  type TransactionalSqlQueryable,
} from "./drizzle.ts";

export {
  SQLStatement,
  createDrizzlePgProxy,
  createDrizzlePgProxyBatch,
  type DrizzlePgProxyBatchCallback,
  type DrizzlePgProxyBatchQuery,
  type DrizzlePgProxyCallback,
  type DrizzlePgProxyMethod,
  type DrizzlePgProxyResult,
  type DrizzlePgProxyRowsResult,
  type DrizzlePgProxySingleRowResult,
  type SqlQueryable,
  type SqlResultLike,
  type TransactionalSqlQueryable,
};

export {
  PLATFORM_PACKAGES,
  UnsupportedPlatformError,
  platformPackageName,
  resolvePrebuiltLibrary,
  selectPlatformPackage,
  type PlatformPackage,
} from "./platform.ts";

const encoder = new TextEncoder();
const databaseConstructorToken = Symbol("HawDB Database constructor");

export type TaggedHawDBValue =
  | { $decimal: string }
  | { $uuid: string }
  | { $date: string }
  | { $localtime: string }
  | { $localdatetime: string }
  | { $datetime: string }
  | { $duration: string }
  | { $vector: number[] };

export type HawDBValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | TaggedHawDBValue
  | HawDBValue[]
  | { [key: string]: HawDBValue };

export type HawDBParameter = HawDBValue;

/** Resource profile for `HawDBLibrary.open`; see the C ABI `hawdb_open` docs. */
export type DeploymentProfile = "shared_host" | "mobile_embedded";

/** Per-handle relational index publication and read policy. */
export type RelationalIndexMode = "materialized" | "shadow" | "demand_paged" | "authoritative";

export interface ImportOptions {
  /** Persistent modes build and verify index roots before publishing the import. */
  relationalIndexMode?: RelationalIndexMode;
}

/** WAL synchronization policy documented by the C ABI `hawdb_open`. */
export type Durability = "sync_on_every_write" | "sync_on_checkpoint";

/**
 * Options for `HawDBLibrary.open`. Each key mirrors one `hawdb_open` option;
 * an absent or `undefined` key keeps the native default (power-loss-safe
 * `sync_on_every_write`, no row ceiling, a 64 MiB read payload budget and the
 * monotonic-append fast path off). The native library validates every value.
 */
export interface OpenOptions {
  deploymentProfile?: DeploymentProfile;
  namespaceDurabilityAnchor?: string | null;
  readOnly?: boolean;
  durability?: Durability;
  /** Host-wide read row ceiling; `0` and `null` mean no row ceiling. */
  maxReadResultRows?: number | bigint | null;
  /** Host-wide read result payload budget in bytes; must be positive. */
  maxReadResultPayloadBytes?: number | bigint;
  relationalIndexMode?: RelationalIndexMode;
  storageResidencyMode?: "auto" | "materialized" | "out_of_core";
  relationalMonotonicAppendFastPath?: boolean;
  releaseMappedPagesAfterSearch?: boolean;
}

const openOptionKeys: Record<keyof OpenOptions, string> = {
  deploymentProfile: "deployment_profile",
  namespaceDurabilityAnchor: "namespace_durability_anchor",
  readOnly: "read_only",
  durability: "durability",
  maxReadResultRows: "max_read_result_rows",
  maxReadResultPayloadBytes: "max_read_result_payload_bytes",
  relationalIndexMode: "relational_index_mode",
  storageResidencyMode: "storage_residency_mode",
  relationalMonotonicAppendFastPath: "relational_monotonic_append_fast_path",
  releaseMappedPagesAfterSearch: "release_mapped_pages_after_search",
};

function nativeOpenOptions(options: OpenOptions): Record<string, HawDBParameter> {
  if (options === null || typeof options !== "object" || Array.isArray(options)) {
    throw new TypeError("HawDB open options must be an object");
  }
  const native: Record<string, HawDBParameter> = {};
  for (const key of Object.keys(options)) {
    if (!Object.hasOwn(openOptionKeys, key)) {
      throw new HawDBError(
        "invalid_argument",
        `unknown HawDB open option "${key}"; supported options are ${Object.keys(openOptionKeys).join(", ")}`,
      );
    }
    const value = (options as Record<string, unknown>)[key];
    if (value !== undefined) {
      native[openOptionKeys[key as keyof OpenOptions]] = value as HawDBParameter;
    }
  }
  return native;
}

/** An unsigned 64-bit count: `number` when safe, otherwise `bigint`. */
export type Count = number | bigint;

/** `database.backup` result; `library.restore` returns the same fields. */
export interface BackupReport {
  generation: Count;
  checkpoint_commit_epoch: Count;
  file_count: Count;
  total_bytes: Count;
  manifest_checksum: Count;
}

export type RestoreReport = BackupReport;

/** `database.scrub` result. */
export interface ScrubReport {
  generation: Count;
  checked_file_count: Count;
  checked_bytes: Count;
  sha256_verified_file_count: Count;
  wal_record_count: Count;
  wal_bytes: Count;
}

/** `database.export` result; see docs/LOGICAL_DUMP.md. */
export interface ExportReport {
  dump_format_version: number;
  persistent_format_version: number;
  hawdb_version: string;
  branch: string | null;
  commit_epoch: Count;
  table_count: Count;
  table_row_count: Count;
  node_count: Count;
  relationship_count: Count;
  file_count: Count;
  total_bytes: Count;
  manifest_sha256: string;
}

/** `library.import` result; see docs/LOGICAL_DUMP.md. */
export interface ImportReport {
  dump_format_version: number;
  source_hawdb_version: string;
  source_persistent_format_version: number;
  persistent_format_version: number;
  table_count: Count;
  table_row_count: Count;
  node_count: Count;
  relationship_count: Count;
  file_count: Count;
  total_bytes: Count;
  manifest_sha256: string;
}

/** `library.verifyDump` result; see docs/LOGICAL_DUMP.md. */
export interface VerifyReport {
  dump_format_version: number;
  source_hawdb_version: string;
  source_persistent_format_version: number;
  branch: string | null;
  commit_epoch: Count;
  table_count: Count;
  table_row_count: Count;
  node_count: Count;
  relationship_count: Count;
  file_count: Count;
  total_bytes: Count;
  manifest_sha256: string;
}

/** The fields a report must carry: unsigned counts, and optionally strings. */
type ReportFields = readonly string[] | { counts: readonly string[]; strings: readonly string[] };

function parseReport<T>(text: string | null, fields: ReportFields): T {
  if (text === null) {
    throw new HawDBError("ffi", "HawDB call returned no report");
  }
  const counts = Array.isArray(fields) ? fields : (fields as { counts: readonly string[] }).counts;
  const strings = Array.isArray(fields) ? [] : (fields as { strings: readonly string[] }).strings;
  const report = parseLosslessJson(text);
  if (
    report === null ||
    Array.isArray(report) ||
    typeof report !== "object" ||
    !counts.every((field) => typeof report[field] === "number" || typeof report[field] === "bigint") ||
    !strings.every((field) => typeof report[field] === "string")
  ) {
    throw new TypeError("HawDB returned a malformed report");
  }
  return report as T;
}

const backupReportFields = [
  "generation",
  "checkpoint_commit_epoch",
  "file_count",
  "total_bytes",
  "manifest_checksum",
] as const;
const scrubReportFields = [
  "generation",
  "checked_file_count",
  "checked_bytes",
  "sha256_verified_file_count",
  "wal_record_count",
  "wal_bytes",
] as const;
const exportReportFields = {
  counts: [
    "dump_format_version",
    "persistent_format_version",
    "commit_epoch",
    "table_count",
    "table_row_count",
    "node_count",
    "relationship_count",
    "file_count",
    "total_bytes",
  ],
  strings: ["hawdb_version", "manifest_sha256"],
} as const;
const verifyReportFields = {
  counts: [
    "dump_format_version",
    "source_persistent_format_version",
    "commit_epoch",
    "table_count",
    "table_row_count",
    "node_count",
    "relationship_count",
    "file_count",
    "total_bytes",
  ],
  strings: ["source_hawdb_version", "manifest_sha256"],
} as const;
const importReportFields = {
  counts: [
    "dump_format_version",
    "source_persistent_format_version",
    "persistent_format_version",
    "table_count",
    "table_row_count",
    "node_count",
    "relationship_count",
    "file_count",
    "total_bytes",
  ],
  strings: ["source_hawdb_version", "manifest_sha256"],
} as const;

/** The C ABI's `"counters"` keys, by `QueryCounters` field. */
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
} as const;

export type QueryCounterName = keyof typeof counterKeys;

/**
 * How many write operations one Cypher statement executed
 * (`QueryResult.counters`), in the spirit of Neo4j's `SummaryCounters`.
 *
 * The counters count write operations executed, not data changed:
 * `SET n.p = v` counts 1 in `propertiesSet` even when `n.p` already equals
 * `v`. A read, a pattern that matches nothing, every SQL statement and a
 * transaction commit report all zeros, but `propertiesSet === 0` does not
 * imply that nothing matched. `labelsRemoved`, `indexesRemoved` and
 * `constraintsRemoved` stay 0 until the Cypher dialect parses `REMOVE` and
 * `DROP`.
 */
export class QueryCounters {
  readonly nodesCreated: Count = 0;
  readonly nodesDeleted: Count = 0;
  readonly relationshipsCreated: Count = 0;
  readonly relationshipsDeleted: Count = 0;
  readonly propertiesSet: Count = 0;
  readonly labelsAdded: Count = 0;
  readonly labelsRemoved: Count = 0;
  readonly indexesAdded: Count = 0;
  readonly indexesRemoved: Count = 0;
  readonly constraintsAdded: Count = 0;
  readonly constraintsRemoved: Count = 0;

  /** Absent fields are 0. */
  constructor(values: Partial<Record<QueryCounterName, Count>> = {}) {
    Object.assign(this, values);
    Object.freeze(this);
  }

  /** Whether the statement executed any write counted here. */
  containsUpdates(): boolean {
    return (Object.keys(counterKeys) as QueryCounterName[]).some((name) => this[name] !== 0);
  }
}

/** `undefined` when the loaded library predates write counters. */
function parseCounters(value: unknown): QueryCounters | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (value === null || Array.isArray(value) || typeof value !== "object") {
    throw new TypeError("HawDB returned a malformed result envelope");
  }
  const fields = value as Record<string, unknown>;
  const counts: Partial<Record<QueryCounterName, Count>> = {};
  for (const [name, key] of Object.entries(counterKeys) as [QueryCounterName, string][]) {
    const count = fields[key];
    if (!(typeof count === "number" || typeof count === "bigint") || count < 0) {
      throw new TypeError("HawDB returned a malformed result envelope");
    }
    counts[name] = count;
  }
  return new QueryCounters(counts);
}

export class QueryResult {
  constructor(
    public readonly columns: string[],
    public readonly rows: HawDBValue[][],
    /**
     * The write operations the statement executed; all zero for a read, and
     * `undefined` when the loaded library predates write counters.
     */
    public readonly counters?: QueryCounters,
  ) {}

  dicts(): Array<Record<string, HawDBValue>> {
    return this.rows.map((row) =>
      Object.fromEntries(this.columns.map((column, index) => [column, row[index] ?? null])),
    );
  }
}

export class HawDBError extends Error {
  public readonly details: Record<string, unknown>;

  constructor(
    public readonly kind: string,
    message: string,
    details: Record<string, unknown> = {},
  ) {
    super(message);
    this.name = "HawDBError";
    this.details = details;
  }
}

function outputBuffer(): BigUint64Array {
  // HawdbBuffer is { char *ptr; uintptr_t len }. Bun is 64-bit on every
  // supported host, and BigUint64Array supplies the required alignment.
  return new BigUint64Array(2);
}

function decodeBase64(encoded: string): Uint8Array {
  const binary = atob(encoded);
  return Uint8Array.from(binary, (character) => character.charCodeAt(0));
}

function normalizeValue(value: unknown): HawDBValue {
  if (
    value === null ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "string"
  ) {
    return value;
  }
  if (Array.isArray(value)) {
    return value.map(normalizeValue);
  }
  if (typeof value !== "object") {
    throw new TypeError("HawDB returned an unsupported JSON value");
  }
  const entries = Object.entries(value);
  if (entries.length === 1 && entries[0][0] === "$binary" && typeof entries[0][1] === "string") {
    return decodeBase64(entries[0][1]);
  }
  return Object.fromEntries(entries.map(([key, child]) => [key, normalizeValue(child)]));
}

function parseResult(text: string): QueryResult {
  const envelope = parseLosslessJson(text);
  if (envelope === null || Array.isArray(envelope) || typeof envelope !== "object") {
    throw new TypeError("HawDB returned a malformed result envelope");
  }
  const columns = envelope.columns;
  const rows = envelope.rows;
  if (!Array.isArray(columns) || !Array.isArray(rows)) {
    throw new TypeError("HawDB returned a malformed result envelope");
  }
  const normalizedColumns = columns.map((column) => {
    if (typeof column !== "string") {
      throw new TypeError("HawDB returned a malformed result envelope");
    }
    return column;
  });
  const normalizedRows = rows.map((row) => {
    if (!Array.isArray(row) || row.length !== normalizedColumns.length) {
      throw new TypeError("HawDB returned a malformed result envelope");
    }
    return row.map(normalizeValue);
  });
  return new QueryResult(normalizedColumns, normalizedRows, parseCounters(envelope.counters));
}

export class HawDBLibrary {
  private readonly native: NativeLibrary;
  private readonly finalizer: FinalizationRegistry<NativePointer>;
  private readonly handles = new Map<NativePointer, symbol>();
  private closed = false;

  private constructor(path: string) {
    this.native = openNativeLibrary(path);
    this.finalizer = new FinalizationRegistry((handle) => {
      if (!this.closed) {
        this.native.symbols.hawdb_close(handle);
        this.handles.delete(handle);
      }
    });
  }

  static load(path: string): HawDBLibrary {
    if (path.length === 0) {
      throw new TypeError("HawDB shared-library path must not be empty");
    }
    return new HawDBLibrary(path);
  }

  private assertOpen(): void {
    if (this.closed) {
      throw new HawDBError("closed", "HawDB shared library is closed");
    }
  }

  private takeBuffer(buffer: BigUint64Array): string | null {
    const address = buffer[0];
    const length = buffer[1];
    if (address === 0n) {
      if (length !== 0n) {
        throw new TypeError("HawDB returned a NULL buffer with a non-zero length");
      }
      return null;
    }
    try {
      if (length > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new RangeError("HawDB returned a buffer too large for JavaScript");
      }
      return String(new CString(address, 0, Number(length)));
    } finally {
      this.native.symbols.hawdb_buffer_free(buffer);
    }
  }

  private errorFrom(buffer: BigUint64Array, fallback: string): HawDBError {
    const text = this.takeBuffer(buffer);
    if (text === null) {
      return new HawDBError("ffi", fallback);
    }
    try {
      const value = parseLosslessJson(text);
      if (value !== null && !Array.isArray(value) && typeof value === "object") {
        const kind = typeof value.kind === "string" ? value.kind : "ffi";
        const message = typeof value.message === "string" ? value.message : fallback;
        return new HawDBError(kind, message, value as Record<string, unknown>);
      }
    } catch {
      // Preserve the native payload below when an older library did not return JSON.
    }
    return new HawDBError("ffi", text);
  }

  private opened(handle: NativePointer | null): Database {
    if (!handle) {
      throw new HawDBError("ffi", "HawDB returned a NULL database without an error");
    }
    const database = new Database(this, handle, databaseConstructorToken);
    this.handles.set(handle, Symbol("HawDB database lifetime"));
    this.finalizer.register(database, handle, database);
    return database;
  }

  open(path: string, options: OpenOptions = {}): Database {
    this.assertOpen();
    if (path.length === 0) {
      throw new TypeError("HawDB database path must not be empty");
    }
    const pathBytes = encoder.encode(path);
    const optionsBytes = encoder.encode(stringifyParameters(nativeOpenOptions(options)));
    const error = outputBuffer();
    this.assertOpen();
    const handle = this.native.symbols.hawdb_open(
      pathBytes,
      pathBytes,
      optionsBytes,
      optionsBytes,
      error,
    );
    if (!handle) {
      throw this.errorFrom(error, "HawDB open failed");
    }
    const unexpected = this.takeBuffer(error);
    if (unexpected !== null) {
      this.native.symbols.hawdb_close(handle);
      throw new HawDBError("ffi", `HawDB open succeeded with an error payload: ${unexpected}`);
    }
    return this.opened(handle);
  }

  openInMemory(): Database {
    this.assertOpen();
    const error = outputBuffer();
    const handle = this.native.symbols.hawdb_open_in_memory(error);
    if (!handle) {
      throw this.errorFrom(error, "HawDB in-memory open failed");
    }
    const unexpected = this.takeBuffer(error);
    if (unexpected !== null) {
      this.native.symbols.hawdb_close(handle);
      throw new HawDBError("ffi", `HawDB in-memory open succeeded with an error payload: ${unexpected}`);
    }
    return this.opened(handle);
  }

  version(): string {
    this.assertOpen();
    const output = outputBuffer();
    this.native.symbols.hawdb_version(output);
    const version = this.takeBuffer(output);
    if (version === null) {
      throw new HawDBError("ffi", "HawDB returned no version string");
    }
    return version;
  }

  query(
    handle: NativePointer,
    sql: boolean,
    statement: string,
    parameters: Record<string, HawDBParameter> | HawDBParameter[],
    transaction = false,
  ): QueryResult {
    this.assertOpen();
    const lifetime = this.handles.get(handle);
    if (lifetime === undefined) {
      throw new HawDBError("invalid_handle", "HawDB database handle is not live");
    }
    if (statement.length === 0) {
      throw new TypeError("HawDB statement must not be empty");
    }
    const statementBytes = encoder.encode(statement);
    const parameterBytes = encoder.encode(stringifyParameters(parameters));
    const result = outputBuffer();
    const error = outputBuffer();
    const symbols = this.native.symbols;
    const call = transaction
      ? sql
        ? symbols.hawdb_transaction_query_sql
        : symbols.hawdb_transaction_query
      : sql
        ? symbols.hawdb_query_sql
        : symbols.hawdb_query;
    // Getters may close this database and open another at the same address.
    this.assertOpen();
    if (this.handles.get(handle) !== lifetime) {
      throw new HawDBError("invalid_handle", "HawDB database handle is not live");
    }
    const ok = call(
      handle,
      statementBytes,
      statementBytes,
      parameterBytes,
      parameterBytes,
      result,
      error,
    );
    if (!ok) {
      this.takeBuffer(result);
      throw this.errorFrom(error, "HawDB query failed");
    }
    const unexpected = this.takeBuffer(error);
    const text = this.takeBuffer(result);
    if (unexpected !== null) {
      throw new HawDBError("ffi", `HawDB query succeeded with an error payload: ${unexpected}`);
    }
    if (text === null) {
      throw new HawDBError("ffi", "HawDB query returned no result payload");
    }
    return parseResult(text);
  }

  /** The engine-wide persistent format version of the loaded library. */
  formatVersion(): number {
    this.assertOpen();
    return this.native.symbols.hawdb_format_version();
  }

  /** The newest logical dump format version the loaded library reads. */
  dumpFormatVersion(): number {
    this.assertOpen();
    return this.native.symbols.hawdb_dump_format_version();
  }

  /** Begin, commit or roll back the handle's transaction. */
  transactionControl(handle: NativePointer, action: "begin" | "commit" | "rollback"): void {
    this.assertOpen();
    if (!this.handles.has(handle)) {
      throw new HawDBError("invalid_handle", "HawDB database handle is not live");
    }
    const result = outputBuffer();
    const error = outputBuffer();
    const symbols = this.native.symbols;
    const ok =
      action === "begin"
        ? symbols.hawdb_begin_transaction(handle, error)
        : action === "commit"
          ? symbols.hawdb_commit_transaction(handle, result, error)
          : symbols.hawdb_rollback_transaction(handle, error);
    // The commit envelope carries no rows a caller needs; release it.
    this.takeBuffer(result);
    if (!ok) {
      throw this.errorFrom(error, `HawDB transaction ${action} failed`);
    }
    const unexpected = this.takeBuffer(error);
    if (unexpected !== null) {
      throw new HawDBError("ffi", `HawDB transaction ${action} succeeded with an error payload: ${unexpected}`);
    }
  }

  private report<T>(
    fields: ReportFields,
    action: string,
    call: (report: BigUint64Array, error: BigUint64Array) => boolean,
  ): T {
    const report = outputBuffer();
    const error = outputBuffer();
    const ok = call(report, error);
    if (!ok) {
      this.takeBuffer(report);
      throw this.errorFrom(error, `HawDB ${action} failed`);
    }
    const unexpected = this.takeBuffer(error);
    const text = this.takeBuffer(report);
    if (unexpected !== null) {
      throw new HawDBError("ffi", `HawDB ${action} succeeded with an error payload: ${unexpected}`);
    }
    return parseReport<T>(text, fields);
  }

  private liveLifetime(handle: NativePointer): symbol {
    this.assertOpen();
    const lifetime = this.handles.get(handle);
    if (lifetime === undefined) {
      throw new HawDBError("invalid_handle", "HawDB database handle is not live");
    }
    return lifetime;
  }

  // Converting a path can run its toString/Symbol.toPrimitive, which may close
  // this database, open another at the same address, or unload the library.
  // Recheck the library and the lifetime token, not only the address, after
  // every argument has been converted and immediately before native dispatch.
  private assertStillLive(handle: NativePointer, lifetime: symbol): void {
    this.assertOpen();
    if (this.handles.get(handle) !== lifetime) {
      throw new HawDBError("invalid_handle", "HawDB database handle is not live");
    }
  }

  checkpoint(handle: NativePointer): void {
    this.liveLifetime(handle);
    const { checkpoint } = this.native;
    if (!checkpoint) {
      throw new HawDBError("ffi", "HawDB library does not support checkpoint");
    }
    const error = outputBuffer();
    const ok = checkpoint(handle, error);
    if (!ok) {
      throw this.errorFrom(error, "HawDB checkpoint failed");
    }
    const unexpected = this.takeBuffer(error);
    if (unexpected !== null) {
      throw new HawDBError("ffi", `HawDB checkpoint succeeded with an error payload: ${unexpected}`);
    }
  }

  backup(handle: NativePointer, destination: string): BackupReport {
    const lifetime = this.liveLifetime(handle);
    const destinationBytes = encoder.encode(destination);
    if (destinationBytes.length === 0) {
      throw new TypeError("HawDB backup destination must not be empty");
    }
    this.assertStillLive(handle, lifetime);
    return this.report(backupReportFields, "backup", (report, error) =>
      this.native.symbols.hawdb_backup(handle, destinationBytes, destinationBytes, report, error),
    );
  }

  scrub(handle: NativePointer): ScrubReport {
    this.liveLifetime(handle);
    return this.report(scrubReportFields, "scrub", (report, error) =>
      this.native.symbols.hawdb_scrub(handle, report, error),
    );
  }

  /**
   * Restore the backup directory `backup` into `destination`, a directory
   * that must not exist yet. The backup is verified before anything is
   * written; open the result with `open`. Needs no open database.
   */
  restore(backup: string, destination: string): RestoreReport {
    this.assertOpen();
    const backupBytes = encoder.encode(backup);
    const destinationBytes = encoder.encode(destination);
    if (backupBytes.length === 0 || destinationBytes.length === 0) {
      throw new TypeError("HawDB restore paths must not be empty");
    }
    // Path conversion may have unloaded the library.
    this.assertOpen();
    return this.report(backupReportFields, "restore", (report, error) =>
      this.native.symbols.hawdb_restore(
        backupBytes,
        backupBytes,
        destinationBytes,
        destinationBytes,
        report,
        error,
      ),
    );
  }

  exportDatabase(handle: NativePointer, destination: string): ExportReport {
    const lifetime = this.liveLifetime(handle);
    const destinationBytes = encoder.encode(destination);
    if (destinationBytes.length === 0) {
      throw new TypeError("HawDB export destination must not be empty");
    }
    this.assertStillLive(handle, lifetime);
    return this.report<ExportReport>(exportReportFields, "export", (report, error) =>
      this.native.symbols.hawdb_export(handle, destinationBytes, destinationBytes, report, error),
    );
  }

  /**
   * Build a new database at `destination`, which must not exist yet, from the
   * logical dump at `source`. Nothing is published unless every file
   * verifies; open the result with `open`. Needs no open database.
   */
  import(source: string, destination: string, options: ImportOptions = {}): ImportReport {
    this.assertOpen();
    const sourceBytes = encoder.encode(source);
    const destinationBytes = encoder.encode(destination);
    if (sourceBytes.length === 0 || destinationBytes.length === 0) {
      throw new TypeError("HawDB import paths must not be empty");
    }
    if (options === null || typeof options !== "object" || Array.isArray(options)) {
      throw new TypeError("HawDB import options must be an object");
    }
    for (const key of Object.keys(options)) {
      if (key !== "relationalIndexMode") {
        throw new HawDBError("invalid_argument", `unknown HawDB import option "${key}"`);
      }
    }
    const mode = Object.hasOwn(options, "relationalIndexMode") ? options.relationalIndexMode : undefined;
    if (mode !== undefined) {
      const bytes = encoder.encode(stringifyParameters({ relational_index_mode: mode }));
      this.assertOpen();
      const { importWithOptions } = this.native;
      if (!importWithOptions) {
        throw new HawDBError("ffi", "HawDB library does not support import options");
      }
      return this.report<ImportReport>(importReportFields, "import", (report, error) =>
        importWithOptions(
          sourceBytes, sourceBytes, destinationBytes, destinationBytes, bytes, bytes, report, error,
        ),
      );
    }
    // Path conversion may have unloaded the library.
    this.assertOpen();
    return this.report<ImportReport>(importReportFields, "import", (report, error) =>
      this.native.symbols.hawdb_import(
        sourceBytes,
        sourceBytes,
        destinationBytes,
        destinationBytes,
        report,
        error,
      ),
    );
  }

  /**
   * Verify the logical dump at `path` against its manifest without writing
   * anything. Damage throws a `storage_integrity` `HawDBError`.
   */
  verifyDump(path: string): VerifyReport {
    this.assertOpen();
    const pathBytes = encoder.encode(path);
    if (pathBytes.length === 0) {
      throw new TypeError("HawDB dump path must not be empty");
    }
    // Path conversion may have unloaded the library.
    this.assertOpen();
    return this.report<VerifyReport>(verifyReportFields, "verify", (report, error) =>
      this.native.symbols.hawdb_verify_dump(pathBytes, pathBytes, report, error),
    );
  }

  /**
   * Reconcile an `export` or `import` that threw `publish_outcome_unknown`:
   * the complete result may already be at `destination`, so keep it. This
   * makes its name durable and is safe to repeat; then check an export with
   * `verifyDump` or open an import. A missing destination means the
   * publication did not survive and the call can be run again.
   */
  confirmDumpPublication(destination: string): void {
    this.assertOpen();
    const destinationBytes = encoder.encode(destination);
    if (destinationBytes.length === 0) {
      throw new TypeError("HawDB dump destination must not be empty");
    }
    this.assertOpen();
    const error = outputBuffer();
    if (
      !this.native.symbols.hawdb_confirm_dump_publication(
        destinationBytes,
        destinationBytes,
        error,
      )
    ) {
      throw this.errorFrom(error, "HawDB confirm dump publication failed");
    }
    const unexpected = this.takeBuffer(error);
    if (unexpected !== null) {
      throw new HawDBError(
        "ffi",
        `HawDB confirm dump publication succeeded with an error payload: ${unexpected}`,
      );
    }
  }

  closeDatabase(database: Database, handle: NativePointer): void {
    this.finalizer.unregister(database);
    if (!this.closed && this.handles.delete(handle)) {
      this.native.symbols.hawdb_close(handle);
    }
  }

  close(): void {
    if (this.closed) return;
    if (this.handles.size !== 0) {
      throw new HawDBError(
        "database_in_use",
        `cannot close HawDB shared library with ${this.handles.size} live database handle(s)`,
      );
    }
    this.native.close();
    this.closed = true;
  }

  [Symbol.dispose](): void {
    this.close();
  }
}

/**
 * Statements of one `Database.transaction` callback. Valid only while the
 * callback runs; afterwards every call throws `no_transaction`.
 */
export class Transaction {
  private active = true;

  constructor(
    private readonly library: HawDBLibrary,
    private readonly handle: () => NativePointer,
    token: typeof databaseConstructorToken,
  ) {
    if (token !== databaseConstructorToken) {
      throw new TypeError("Transactions must be created by Database.transaction");
    }
  }

  private liveHandle(): NativePointer {
    if (!this.active) {
      throw new HawDBError("no_transaction", "HawDB transaction has already finished");
    }
    return this.handle();
  }

  finish(): void {
    this.active = false;
  }

  query(cypher: string, parameters: Record<string, HawDBParameter> = {}): QueryResult {
    if (Array.isArray(parameters) || parameters === null || typeof parameters !== "object") {
      throw new TypeError("Cypher parameters must be an object");
    }
    return this.library.query(this.liveHandle(), false, cypher, parameters, true);
  }

  querySQL(sql: string, parameters: HawDBParameter[] = []): QueryResult {
    if (!Array.isArray(parameters)) {
      throw new TypeError("SQL parameters must be an array");
    }
    return this.library.query(this.liveHandle(), true, sql, parameters, true);
  }

  prepareSQL(sql: string): SQLStatement<HawDBParameter, QueryResult> {
    return new SQLStatement<HawDBParameter, QueryResult>(sql, (parameters) =>
      this.querySQL(sql, parameters),
    );
  }

  exec(cypher: string, parameters: Record<string, HawDBParameter> = {}): void {
    this.query(cypher, parameters);
  }
}

function isThenable(value: unknown): boolean {
  return (
    value !== null &&
    (typeof value === "object" || typeof value === "function") &&
    typeof (value as { then?: unknown }).then === "function"
  );
}

export class Database {
  private handle: NativePointer | null;
  private transactionOpen = false;

  constructor(
    private readonly library: HawDBLibrary,
    handle: NativePointer,
    token: typeof databaseConstructorToken,
  ) {
    if (token !== databaseConstructorToken) {
      throw new TypeError("Database handles must be created by HawDBLibrary");
    }
    this.handle = handle;
  }

  private liveHandle(): NativePointer {
    if (this.handle === null) {
      throw new HawDBError("closed", "HawDB database is closed");
    }
    return this.handle;
  }

  query(
    cypher: string,
    parameters: Record<string, HawDBParameter> = {},
  ): QueryResult {
    if (Array.isArray(parameters) || parameters === null || typeof parameters !== "object") {
      throw new TypeError("Cypher parameters must be an object");
    }
    return this.library.query(this.liveHandle(), false, cypher, parameters);
  }

  querySQL(sql: string, parameters: HawDBParameter[] = []): QueryResult {
    if (!Array.isArray(parameters)) {
      throw new TypeError("SQL parameters must be an array");
    }
    return this.library.query(this.liveHandle(), true, sql, parameters);
  }

  prepareSQL(sql: string): SQLStatement<HawDBParameter, QueryResult> {
    return new SQLStatement<HawDBParameter, QueryResult>(sql, (parameters) =>
      this.querySQL(sql, parameters),
    );
  }

  exec(cypher: string, parameters: Record<string, HawDBParameter> = {}): void {
    this.query(cypher, parameters);
  }

  /**
   * Run `body` as one atomic transaction. Its statements run through the
   * `Transaction` argument and commit together when `body` returns; if
   * `body` throws, every statement is rolled back and the error is
   * rethrown. `body` must be synchronous: a returned promise rolls the
   * transaction back and throws. Returns `body`'s result.
   *
   * The commit is all or nothing, never partial. A commit refused before
   * publication (for example a write conflict) publishes nothing, but an
   * error raised while publishing, or a crash before `transaction` returns,
   * leaves the outcome unknown: after a reopen the whole transaction may be
   * committed. Reconcile or retry idempotently rather than rerunning blindly.
   */
  transaction<T>(body: (transaction: Transaction) => T): T {
    if (typeof body !== "function") {
      throw new TypeError("HawDB transaction body must be a function");
    }
    const handle = this.liveHandle();
    if (this.transactionOpen) {
      throw new HawDBError("transaction_open", "a HawDB transaction is already open on this database");
    }
    this.library.transactionControl(handle, "begin");
    this.transactionOpen = true;
    const transaction = new Transaction(this.library, () => this.liveHandle(), databaseConstructorToken);
    let result: T;
    try {
      result = body(transaction);
      if (isThenable(result)) {
        throw new TypeError("HawDB transaction bodies must be synchronous; the transaction was rolled back");
      }
    } catch (error) {
      transaction.finish();
      this.transactionOpen = false;
      try {
        this.library.transactionControl(handle, "rollback");
      } catch {
        // The original error explains the failure; the transaction is closed either way.
      }
      throw error;
    }
    transaction.finish();
    this.transactionOpen = false;
    this.library.transactionControl(handle, "commit");
    return result;
  }

  /**
   * Write a consistent, self-verifying backup of this open database to
   * `destination`, a directory that must not exist yet. The database stays
   * open; the backup holds everything committed before the call.
   */
  /**
   * Publish the committed state of a persistent database and fold the WAL into
   * a new checkpoint generation. No-op for an in-memory database.
   */
  checkpoint(): void {
    this.library.checkpoint(this.liveHandle());
  }

  backup(destination: string): BackupReport {
    return this.library.backup(this.liveHandle(), destination);
  }

  /**
   * Verify every durable file and the WAL against their checksums. Damage
   * throws a `HawDBError`, after which this handle refuses statements until
   * it is closed and the database reopened or restored.
   */
  scrub(): ScrubReport {
    return this.library.scrub(this.liveHandle());
  }

  /**
   * Write this database's current snapshot as a logical dump directory at
   * `destination`, which must not exist yet. The dump outlives the storage
   * format: a later library imports it with `library.import`.
   */
  export(destination: string): ExportReport {
    return this.library.exportDatabase(this.liveHandle(), destination);
  }

  close(): void {
    const handle = this.handle;
    if (handle === null) return;
    if (this.transactionOpen) {
      throw new HawDBError(
        "transaction_open",
        "cannot close a HawDB database inside its transaction; return or throw from the transaction body first",
      );
    }
    this.handle = null;
    this.library.closeDatabase(this, handle);
  }

  [Symbol.dispose](): void {
    this.close();
  }
}

/**
 * Load the HawDB C ABI. With a path, map exactly that library. Without one,
 * map the library from the installed `@nowledge/hawdb-ffi-<platform>` package
 * selected for this host.
 */
export function loadHawDB(path?: string): HawDBLibrary {
  return HawDBLibrary.load(path === undefined ? resolvePrebuiltLibrary() : path);
}
