# Embedded MVCC concurrency

`HawDBConcurrentEmbedded` is a cloneable synchronous facade over one canonical
`HawDBEmbedded` owner. The C ABI uses this facade. `HawDBTokioEmbedded` shares
the same owner implementation and published-read protocol.

## Ownership

- Cypher planning, SQL template preparation and read snapshot acquisition use
  published immutable state. Ordinary reads do not wait for the mutable database
  owner after the first publication has been initialized.
- The publication mutex only protects a shared pointer. Query planning,
  execution, resource admission and host callbacks run after releasing it.
- Ordinary writers use the existing concurrent transaction kernel: private
  staging can overlap, semantic locks protect conflicting writes, and commit,
  WAL durability and publication remain ordered by the existing coordinator.
- SQL catalog/context commands and explicit host administration use exclusive
  administration. A context replacement invalidates the cached publication and
  coordinator. Prepared work cannot silently execute against a replacement.
- C ABI autocommit calls share a transaction-state read gate. Explicit transaction
  calls, backup, scrub and dump export take its exclusive side, preserving
  `transaction_open`/`no_transaction` errors and preventing an explicit transaction
  from starting in the middle of an autocommit call. Ordinary readers and writers
  share the gate and can execute concurrently.
- Ready checkpoint handoffs are adopted with a nonblocking owner acquisition;
  an occupied commit owner never prevents a cached snapshot read.
- Readiness/poison and open-user-transaction checks remain fail closed. Retained
  cursors keep their own snapshot/resource ownership after releasing the facade.
- All clones share one runtime governor. Planning reservations are retained
  through admission and released before a refused preparation is rebuilt.
  Execution permits remain alive through commit and construction of returned
  results. Retained cursors account for their independent result lifetime.
- Administrative replacement of an embedded handle or its database rebinds new
  ordinary, storage and retained work to the facade's original governor. Existing
  cursors keep their original snapshot and accounting, including cursors created
  before a replacement was adopted. Replacement does not create a second budget
  for facade work or change the Tokio scheduler's governor. The owner's retained
  governor candidate is fixed before the first retained read, so configuring an
  escaped database in another host cannot redirect future facade charges.
  When `EmbeddedGraph` adopts a database, future retained reads use a separate
  binding to the graph governor. Snapshots and cursors captured before that
  transfer continue to charge and refund their original governor, even if the
  snapshot opens its first retained cursor after the transfer. Ordinary governor
  reconfiguration does not reset an already bound retained allowance.
- A published snapshot pins schema and data, not SQL time. Each autocommit SQL
  execution and newly opened read transaction captures its own clock; repeated
  statements and internal forks within one read transaction keep its start time.
- Cold persistent admission refreshes SQL planning metadata with the admitted
  branch's template cache; read-only traffic does not retain the disabled
  pre-admission cache.

The synchronous facade exposes `QueryRequest` and `SqlQueryRequest` admission
methods. Administrative callbacks must not reenter the facade or wait for work
that needs its owner. Cold initialization and context replacement can still
require owner acquisition. This is an in-process concurrency contract; it does
not introduce multi-process writing or change the persistence format, commit
durability, or C ABI signatures. The SQL FFI path now uses facade admission too.

## Manual performance comparison

From the repository root:

```console
cargo run --locked --example embedded_mvcc_bench -j 2 -- 3 100 4096
```

Arguments are rounds, operations per worker and fixture row count. Both modes
use the same in-memory fixture, governor resources, admitted Cypher requests and
repository-wide profile. The control retains the previous whole-call
`Mutex<HawDBEmbedded>` path. The candidate uses the shared MVCC facade. Each
round alternates control/candidate order and covers one/four workers with
read-only and 90% filtered-count reads/10% disjoint point updates. Every sample checks
the exact final count of acknowledged updates. JSON lines report throughput
and read/write p50/p95/p99 latency, including contention and admission costs.

Report compilation/setup separately. Checked-profile local results do not prove
release-profile, disk-sync, FFI JSON conversion, remote CI or production speedup.
For release measurements use the same command with `--release`; do not introduce
per-target optimization settings. Deterministic held-owner regressions establish
independent progress rather than depending on benchmark timing thresholds.

The [2026-11-22 local comparison](benchmarks/embedded_mvcc_macos_2026_11_22/README.md)
records all samples, source/binary identity and both gains and regressions.

## Initial current read for pessimistic SQL

Use `ConcurrentDatabase::begin_transaction_with_current_read` when a
transaction can choose its base at the first locking statement. For example,
a writer waiting to increment a counter can apply its update to the row
committed by the previous lock holder.

```rust
let options = ConcurrentTransactionOptions::default()
    .with_isolation(TransactionIsolation::Serializable);
let mut tx = db.begin_transaction_with_current_read(options)?;
tx.query_sql_with_params(
    "UPDATE counters SET value = value + $1 WHERE id = $2",
    &[Value::Int(1), Value::Int(42)],
)?;
tx.commit()?;
```

Only the first statement qualifies, and only when it acquires SQL locks.
An initial `SELECT ... FOR UPDATE` or `FOR SHARE` can also establish the
view. An ordinary SELECT or a Cypher statement pins the original view.
The epoch and dependency usage reported before the first statement are
provisional. The engine repeats lock discovery against a refreshed view,
retains any graph publication guard and applies the original capture limits.
An invalid or incomplete serializable capture still prevents commit.

The regular serializable begin API keeps its begin-time snapshot.
Snapshot isolation already allows this first-lock refresh. The new entry
point rejects optimistic options. Later statements retain earlier reads
and private writes. They can still encounter retryable conflicts. Pinned
serializable SQL statements acquire locks without entering the commit
sequencer for an epoch check. They validate at commit as before. Locks
remain held through the original commit and durability boundary.

## Validated current read after ordinary SELECTs

For pessimistic Serializable transactions that read before taking a lock,
`ConcurrentDatabase::begin_transaction_with_validated_current_read(options)`
allows the first locking SQL statement to use a newer committed view if
every earlier ordinary SQL SELECT remains valid. For example, a writer
can look up a rate in one row before incrementing a different counter.
Once it gets the lock, it can use the previous writer's committed counter
value if the rate and all other observed inputs stayed valid.

```rust
let options = ConcurrentTransactionOptions::default()
    .with_isolation(TransactionIsolation::Serializable);
let mut tx = db.begin_transaction_with_validated_current_read(options)?;
tx.query_sql("SELECT rate FROM rates WHERE id = 1")?;
tx.query_sql("UPDATE counters SET value = value + 1 WHERE id = 2")?;
tx.commit()?;
```

A change to an earlier dependency can now cause a retryable conflict at
the locking statement. Roll back and replay the entire request only when
safe. Never retry just the last statement. A successful refresh moves the
base epoch and preserves the full dependency set and budget for commit.
It does not rerun any queries. A locking read, mutation, compound query
or Cypher statement closes the opportunity for later refreshes.

This mode can add a validation pass and workspace construction under the
commit owner. Use the ordinary begin API for a fixed serializable snapshot,
or the initial current read API to pin the view on the first ordinary read.

## Serializable SQL point projections

For a table with at most 16 columns and a single BIGINT primary key,
a bare query such as `SELECT tax FROM warehouse WHERE id = $1` can track
one non-key BIGINT column. A concurrent change to another BIGINT field
can then leave the read valid. Extra predicates, ordering, joins, locks
and multiple projections retain broader checks. Row write intents are
unchanged.

While dependency readers are active, each qualifying row change adds at
most one read stamp. A single changed BIGINT field gets its own stamp.
Insertion, deletion, missing source rows and ambiguous changes invalidate
all projections at that key. Validation checks both stamps so later
unrelated changes cannot hide an earlier conflict. Summary budget overflow
uses the shared read barrier and can cause conservative retries. Each
distinct point projection counts toward the exact relational row metric
and the read dependency limits.

## Serializable SQL reads over composite primary keys

A single-table SELECT with necessary equalities on a leading part of the
primary key can track just that prefix. For example, with primary key
`(warehouse, district)`, the following read observes which districts exist.

```sql
SELECT district FROM districts WHERE warehouse = $1 ORDER BY district
```

Inserting or deleting a district in that warehouse, or moving a key into
or out of it, invalidates the read. When the committed rows are resident,
changing a balance alone leaves this membership read valid. A SELECT that
reads, filters or sorts by the balance still depends on changes to matching
rows. These checks apply even when the original result was empty.

Membership tracking requires direct unaliased, unqualified key projections,
simple key equality filters and optional direct key ordering. It excludes
joins, aggregates, DISTINCT, OFFSET and key types whose equality can
hide representation changes. Full keys retain the exact-row path. General
reads may use a declared secondary index or a conservative table dependency.
The `relational_index_prefixes` counter includes primary prefixes, ordered
first-key bounds and secondary index prefixes.

Most LIMIT queries retain broad protection. A key-only query with a literal
`LIMIT 1` can use a narrower dependency when equality filters fix every
primary-key component except the final BIGINT and the only ordering is
ascending on that component. For example, given PRIMARY KEY (w, d, o),

```sql
SELECT o FROM pending_orders WHERE w = $1 AND d = $2 ORDER BY o LIMIT 1
```

If the statement sees order 10 first, adding order 11 cannot change the
answer. Adding order 9 or deleting order 10 invalidates the read. An empty
result protects the whole prefix against insertions. The endpoint comes
from the statement's resident snapshot, including earlier private writes.
Other shapes and nonresident views keep conservative dependencies.

When membership changes, validation checks retained row versions through
the observed first key, including tombstones. All such checks in one
validation share a budget of 4,096 version entries. Incomplete history or
an exhausted budget leaves the membership conflict in force. The same
summary and schema barriers still apply.

The same bounded key admission applies to read and commit. Only proper
prefixes of composite keys up to 32 columns qualify. While readers are
active, a changed key can add up to two read stamps per proper prefix.
Uncertain prior membership invalidates both scopes. Exhausted summary
budgets or incomplete captures retain conservative invalidation. These
stamps are transient and do not change the WAL or checkpoint format.

## Cooperative admission for repeated write conflicts

Hosts replaying optimistic writes can share a `TransactionRetryGate::default()`
among competing workers. Before each attempt call
`gate.enter(consecutive_conflicts > 0, wait_budget)`. The threshold is a
host choice. Keep the returned permit until commit or rollback, then drop it
before sleeping or retrying. A timeout returns `None` before snapshot creation.
Never wait while holding another permit, database lock or transaction.

Ordinary writers overlap until a protected retry queues. The gate lets
in-flight writers finish, then grants queued retries exclusive turns in FIFO
order. A turn covers one fresh attempt. Read-only work can bypass the gate.
All normal conflict checks still apply. Only replay known retryable conflicts
when the entire request is safe to repeat. Never replay uncertain commits.

Admission is local to the gate. Other writers can still cause conflicts.
Use a separate gate for independent workloads only when they do not need
mutual exclusion. A protected attempt can delay unrelated writers sharing
the gate. Bound both admission and retries, and bound execution separately.
Existing database entry points do not implicitly queue.

## Serializable single-row inserts

A plain single-row INSERT can track the absence of its full primary key.
For example, two transactions inserting different IDs into a ledger can
commit independently. A competing insert of the same ID still conflicts,
even if another transaction subsequently deletes that row.

Single and composite keys can contain BIGINT, BOOLEAN, TEXT, BYTEA and
UUID columns in any combination, within the existing 32-column and
4 KiB key metadata limits. This includes reordered column lists and ordinary
non-unique secondary indexes. The row must supply all columns with scalar
literals or parameters. Conflict handlers, defaults, additional uniqueness
or foreign-key constraints and multi-row statements retain table scope.
Distinct inserted keys consume distinct entries in the transaction's
read-dependency budget.

## Composite primary-key mutations

A payload UPDATE with necessary leading equalities under AND can depend
on the matching primary-key prefix. This includes rows currently rejected
by residual filters and empty ranges. For example, with a primary key of
`(warehouse, district, order_id, line)`, updating all lines of one order
can commit alongside an insert into another order.

Optimistic write validation independently checks that the primary key and
constraint keys are preserved. The bounded path covers resident tables
with two to four BIGINT primary-key columns, equality on all but the last
column and table names up to 256 bytes. Under the commit owner it checks
retained versions across the interval, including tombstones, and records
intents for all current candidate keys. Previous explicit intents remain
in force. This applies under snapshot isolation too. A shared limit of
1,024 visits per transaction counts seeks, version stamps and candidate
rows. Insufficient history, missing resident rows, broader ranges or
exceeding that limit preserve conservative database validation. Partial-key
DELETE and primary-key changes keep their previous behavior. WAL encoding
and recovery are unchanged.
