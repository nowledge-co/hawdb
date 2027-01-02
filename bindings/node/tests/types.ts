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

import {
  createDrizzlePgProxy,
  createDrizzlePgProxyBatch,
  open,
  openInMemory,
  QueryCounters,
  SQLStatement,
  type Count,
  type DrizzlePgProxyBatchCallback,
  type DrizzlePgProxyCallback,
  type HawDBValue,
  type Transaction,
} from "../src/index.js";

using memory = openInMemory();
const value: HawDBValue = memory.querySQL("SELECT $1 AS id", [
  9223372036854775807n,
]).rows[0][0];
const persisted = open("/unused/typecheck-only", {
  deploymentProfile: "mobile_embedded",
  namespaceDurabilityAnchor: "/sandbox/files",
  maxReadResultRows: 1n,
  releaseMappedPagesAfterSearch: true,
});
persisted.transaction((transaction: Transaction) =>
  transaction.exec("CREATE (:Note {id: $id})", { id: value }),
);
persisted.checkpoint();
persisted.close();
memory.checkpoint();
const counters: QueryCounters = memory.query("CREATE (:Note)").counters;
const created: Count = counters.nodesCreated;
const updated: boolean = counters.containsUpdates() && created !== 0;
void updated;
const stmt: SQLStatement = memory.prepareSQL("SELECT $1 AS id");
const firstRow: Record<string, HawDBValue> | undefined = stmt.get([1]);
const allRows: Record<string, HawDBValue>[] = stmt.all([1]);
const tupleRows: HawDBValue[][] = stmt.values([1]);
const ids: HawDBValue[] = stmt.pluck([1]);
const proxy: DrizzlePgProxyCallback = createDrizzlePgProxy(memory);
// Verify assignability to drizzle-orm/pg-proxy's exact RemoteCallback contract
// (method: "all" | "execute" returns Promise<{ rows: any[] }>, not undefined).
type DrizzleOrmRemoteCallback = (
  sql: string,
  params: any[],
  method: "all" | "execute",
  typings?: any[],
) => Promise<{ rows: any[] }>;
const remoteCallback: DrizzleOrmRemoteCallback = proxy;
const allProxyRows: Promise<{ rows: HawDBValue[][] }> = proxy(
  "SELECT $1",
  [1],
  "all",
);
const singleProxyRow: Promise<{ rows: HawDBValue[] | undefined }> = proxy(
  "SELECT $1",
  [1],
  "get",
);
const batch: DrizzlePgProxyBatchCallback = createDrizzlePgProxyBatch(memory);
void [
  firstRow,
  allRows,
  tupleRows,
  ids,
  proxy,
  remoteCallback,
  allProxyRows,
  singleProxyRow,
  batch,
];
// @ts-expect-error Counters are read-only.
counters.propertiesSet = 1;
// @ts-expect-error Cypher uses named parameters, not SQL positional arrays.
memory.query("MATCH (n) RETURN n", [1]);
// @ts-expect-error A misspelt budget option must not become part of the API.
open("/unused/typecheck-only", { maxReadRows: 1 });
