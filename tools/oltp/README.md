# OLTP benchmark laboratory

`oltp` runs standardized transaction workload families through database adapters.
The first workload is **TPC-C-derived** (`tpcc`), with embedded HawDB and bundled
SQLite adapters. It is an independent, unpublished, binary-only Cargo workspace;
production HawDB never depends on it. All runs are manual, outside CI/schedules.

## Run and replay

Run from the repository root so `.cargo/config.toml` supplies the ordinary global
profiles. Do not compare checked builds with release builds.

```console
cargo test --locked --manifest-path tools/oltp/Cargo.toml
cargo fmt --manifest-path tools/oltp/Cargo.toml -- --check
cargo clippy --locked --manifest-path tools/oltp/Cargo.toml --all-targets -- -D warnings
cargo run --locked --release --manifest-path tools/oltp/Cargo.toml -- freeze /tmp/oltp-input.json --seed 7 --transactions 1000 --warmup 100
cargo run --locked --release --manifest-path tools/oltp/Cargo.toml -- run /tmp/oltp-input.json /tmp/oltp-run --backend compare --rounds 3
```

To measure strict group commit on a distributed fixture, reuse one frozen trace.
Run the same sequence with one warehouse to exercise hot keys. Keep each
profile separate when comparing revisions. The report records the policy and
`diff` refuses cross-policy comparisons.

```console
oltp freeze spread.json --seed 7 --warehouses 8 --districts 4 --customers 15 --items 100 --clients 8 --transactions 125 --warmup 12
oltp run spread.json strict --backend compare --rounds 3
oltp run spread.json pinned --backend compare --read-mode snapshot --rounds 3
oltp run spread.json pessimistic --backend hawdb --read-mode snapshot --hawdb-mode pessimistic --rounds 3
oltp run spread.json validated --backend hawdb --read-mode snapshot --hawdb-mode validated --rounds 3
oltp run spread.json grouped --backend compare --read-mode snapshot --group-commit adaptive --rounds 3
```

Both the manifest and run directory must be new. Existing directories/files are
refused. The tool never deletes databases or takes custody of existing paths.
Keep the resulting directory for diagnosis; it contains the exact manifest,
per-backend/round receipts, databases and final `report.json` or `failure.json`.
`run` replays the frozen per-client request vectors, without generating new input.
Repeat into another new directory to reproduce a failure. For independent runs,
choose `--backend hawdb` or `--backend sqlite`. Failed backend runs retain a separate failure receipt and the comparison continues
with other backends. The final report has `verified: false`, `failed_runs`, and
the CLI exits nonzero if any backend or sequential comparison failed. Partial
completed-request counts remain unknown (`null`), never invented as zero. Reports
never contain a speedup verdict on a failed or incomplete workload. Error messages identify the client,
request index and transaction type when execution fails; the manifest retains
all its parameters. Build/setup/validation failures are separate from measured
transaction failures. Partial stores and existing receipts remain available.

### Compare two saved runs

Freeze once. Replay the same manifest in both checkouts with identical release
profiles, backends and round counts. Use fresh directories named before and after.
Set `OLTP_SOURCE_REVISION` at build time to label each binary, or record revisions
separately. The read-only comparison can use a checked binary.

```console
cargo run --locked --manifest-path tools/oltp/Cargo.toml -- diff before after
cargo run --locked --manifest-path tools/oltp/Cargo.toml -- diff before after --json
```

Keep each original manifest.json (64 MiB maximum) and report.json (256 MiB
maximum for diff). Failure markers, unverified results, mismatched workloads,
platforms, profiles, durability, SQL, SQLite versions, HawDB features or
backend/round order stop comparison. Diff checks request identities, recomputes
statistics and verifies matching pre/post-reopen digests. Single-client results
must also agree across versions on outputs and final digest. Concurrent
schedules may differ. Keep hardware and background load comparable.

Each row pairs one backend and round. Positive change means a larger value.
A zero baseline yields n/a (JSON null). Committed TPS excludes expected
rollbacks from the numerator and uses measured wall time. Latency includes
all measured samples. Check sample counts before interpreting rare-event p99.
Diff omits timing fields missing in either report, including older reports.
The following phases are outside measured TPS.

| Metric | Report field | Timed work |
|---|---|---|
| validate_ms | validation_ns | Final validation on an open session |
| reopen_ms | reopen_connect_ns | Open existing store and connect first session |
| recheck_ms | reopen_validation_ns | Repeat final validation on that session |

Validation includes workload logic and reads. A slow recheck warrants profiling
individual queries after reopen.

Defaults: one warehouse, ten districts, thirty customers/orders per district,
100 items, one client, 20 warmup and 100 measured requests per client. Change
`--warehouses`, `--districts`, `--customers`, `--items`, `--clients`, `--transactions`
and `--warmup` at freeze time. A full-size warehouse uses ten districts, 3,000
customers/orders per district and 100,000 items. This has substantial load and
validation cost; start with the reduced smoke scale above. The tool refuses more
than 100,000 fixture customers, 1,000,000 stock rows or 200,000 total requests.
Serialized manifests are capped at 64 MiB. Scale limits are encoded
in the versioned manifest and validated before opening any database. Manifests
are trusted local developer artifacts, not an untrusted SQL execution interface.

## Workload and deviations

This is an engineering comparison, **not a certified TPC-C result**. The logical
model has warehouse, district, customer, history, item, stock, orders, new_orders
and order_line tables. Five transaction implementations are shared across every
adapter: New-Order, Payment, Order-Status, Delivery and Stock-Level. Statements
are parameterized; quantities, money and counters are typed integers. Money is
integer cents, tax/discount are basis points, and the computed New-Order total
uses a documented final integer truncation. Stored line amounts exclude tax.

By default the driver selects uncompressed storage before opening HawDB.
The report records `no-default-features,uncompressed`. Mandatory frame containers
use raw blocks. Optional overflow payloads are stored directly. Use
`cargo run --release --locked --manifest-path tools/oltp/Cargo.toml --features zstd -- run MANIFEST NEW_RUN_DIR`
to measure the test Zstd provider. Use fresh paths and compare like configurations.
The diff command rejects comparisons across these settings. The durability
setting is independent. Host and binding defaults are unchanged.

The input mix is 45/43/4/4/4 percent in expectation. New-Order generates 5–15
lines, a 1% invalid-final-item rollback and 1% remote supply choices when multiple
warehouses exist. Payment uses surname lookup 60% of the time and remote
customer selection 15% when multiple warehouses exist; bad-credit customer data
is updated. Surname selection takes the lower median ordered by first name/id.
Delivery visits every configured district, selecting its oldest outstanding
order; Stock-Level counts distinct low-stock items in the preceding 20 orders.

Explicit deviations: uniform seeded IDs rather than standard NURand; synthetic
names (ten surname buckets), compact schemas without addresses, stock district
strings or terminal display fields; initial orders are not randomly permuted;
no terminal keying/think times; Delivery runs synchronously; fixed request counts
rather than a compliance measurement interval. No official scale, response-time
or mix compliance claim is made. Reduced-scale receipts must not be labeled
standard-scale throughput. Other workload families can be added independently
of backend adapters; `Workload` and `Session` define the private tool boundary.

The SQL profile is explicitly `portable bounded-row aggregates inside serializable transactions`: current HawDB Serializable read-dependency capture refuses aggregate function expressions. Delivery therefore selects at most 15 line amounts and sums them in the driver; Stock-Level selects at most 300 filtered recent line IDs and deduplicates them in the driver. Both adapters execute the same SQL. Queries fetch one extra row and fail on overflow rather than truncate. This preserves transaction effects but does not measure native SQL SUM/COUNT DISTINCT support or performance.

## Measurement and correctness contract

- The default `--durability strict` uses HawDB `SyncOnEveryWrite` and SQLite
  WAL with `synchronous=FULL`. On macOS every SQLite connection explicitly
  requests [fullfsync](https://sqlite.org/pragma.html#pragma_fullfsync).
  This requests a comparable device flush on supported filesystems. Different
  checkpoint schedules, fallback behavior, devices and OS caches still matter.
  A successful reopen cannot prove power-loss safety.
- `--group-commit adaptive` opts into HawDB's strict benchmark candidate.
  Up to 16 submissions share a barrier with a 1 MiB coalescing target and a
  500 µs maximum initial wait. Each caller still waits for successful sync.
  A final record can cross the byte target. The report records WAL entries,
  syncs (including singleton groups) and total sync microseconds over the
  measured phase only. This does not authorize production activation.
- `--durability buffered` pairs HawDB `SyncOnCheckpoint` with SQLite WAL
  `synchronous=NORMAL`. Both can lose recent acknowledged writes on power
  failure. HawDB flushes complete transactions to the OS before acknowledgement.
  The tool rejects combining this control with adaptive group commit.
- Workers use a five-second SQLite busy timeout per busy-handler invocation
  sequence. The previous 100 ms value can exhaust retries under macOS full
  sync. The bundled SQLite version is in the report. The tool checks WAL
  mode on open and reads back synchronous and macOS fullfsync on connections.
- Workers retain the same session through warmup and measurement. All warmup
  workers rendezvous before timing begins. Per-request monotonic latency includes
  begin, statements, commit/expected rollback, backoff and any full-transaction
  retries. Connection creation, fixture loading, warmup, validation and reopening
  are outside the measurement window. Worker sessions remain owned by the coordinator through
  validation/file inventory, so connection teardown and last-connection checkpoint
  happen outside measurement, as does the final HawDB owner close. Automatic checkpoints occurring inside commit
  remain included. Statement preparation costs inside a
  transaction remain included. Adapter preparation/cache strategies are not
  asserted equivalent.
- The default `--read-mode transaction` uses the same transaction API for
  every request. With `--read-mode snapshot`, HawDB Order-Status and
  Stock-Level use one published MVCC snapshot per
  request through `ConcurrentDatabase::begin_read_transaction`. They can read
  the last completed publication during writer sync. The session releases its
  pin at commit or rollback. It cannot upgrade that snapshot to a writer.
  A session retains space for both transaction types and uses one at a time.
  Writers default to serializable optimistic transactions through `ConcurrentDatabase`.
  Use `--hawdb-mode pessimistic` for the library's default locking mode with
  the snapshot pinned at transaction start. The tool explicitly requests
  Serializable isolation in all three modes, including this one.
  `--hawdb-mode validated` also uses pessimistic locking, but may advance
  to a current view at the first locking SQL statement after validating
  preceding reads. Both pessimistic modes use the default five-second lock
  timeout. All three retain FIFO retry admission. The report records the mode,
  and `diff` rejects cross-mode comparisons.
  SQLite uses `BEGIN IMMEDIATE` for writes and `BEGIN` for read-only requests. These are deliberately distinct concurrency
  mechanisms. Only typed HawDB transaction conflicts and SQLite BUSY/LOCKED
  outcomes allow whole-transaction retry (maximum 20 retries). Unknown commit
  outcomes and other engine errors stop the run. Rollback failure also stops it.
  HawDB writers share a `TransactionRetryGate`. After a conflict,
  each retry queues before taking its snapshot. Active
  writers drain and queued retries run in FIFO order, one attempt per turn.
  Ordinary attempts overlap when there is no protected retry. First attempts of
  read-only requests bypass the gate. Their retries queue like writes. Each admission has a 30-second wait budget.
  Timeout fails the run. Admission and backoff count toward request latency.
  This is an adapter policy using an opt-in Rust API. The report records
  the policy in its concurrency/durability description so `diff` rejects
  comparisons across admission policies.
  Expected rollback is derived independently from the frozen request and scale:
  only the deliberate final `items + 1` sentinel qualifies. A missing valid item,
  an unexpected rollback, or an attempted commit of a sentinel request fails the
  run before any successful sample is published.
  No rejected or unexecuted request is counted as a committed transaction.
  A four-client reduced hot fixture has exhausted HawDB's 20-retry budget with
  `ReadRelationalTableDomain("tpcc_district")` conflicts. This is a retained failed
  benchmark outcome, not a successful throughput measurement or a proved root
  cause. The tool reports it and continues other backends.
- Statistics include committed count, expected rollback count, retry count and
  p50/p95/p99 terminal-request latency per transaction type. Raw samples preserve
  every measured request's output and status; percentile populations include
  expected rollbacks, which are separately counted. New-Order/min uses only
  committed New-Orders divided by the full worker measurement wall interval.
  Warmup transactions are excluded. An absent type has count zero and null percentiles.
- Validation checks fixture cardinalities, next-order IDs, order-line counts,
  pending/delivered consistency, warehouse/district/customer payment ledgers,
  customer balances, stock quantity bounds and stock quantity/order/remote
  counters against committed order lines. It reconstructs ledgers from complete ordered pages and computes a
  typed logical-content hash and repeats that check after closing/reopening.
  In every backend mode, Payment `h_id` and generated New-Order `o_entry_d` IDs
  must exactly match the inventory derived from all frozen client traces,
  including warmup and excluding deliberate aborts. Unique positive request IDs
  distinguish generated orders from fixture orders (entry marker zero). This
  catches a whole lost acknowledged transaction even when all remaining table
  ledgers agree; the ID inventory is independent of concurrent commit order.
  Ledger reconstruction retains compact keyed counters outside the
  reported throughput; it does not buffer complete tables of text rows. This is workload consistency evidence, not a proof of
  general serializability or crash safety.
- In one-client compare mode, every measured result and complete final logical
  digest must match. In multi-client mode schedules and conflict victims may
  differ: per-backend invariants and reopen equality are required, but cross-engine
  final-state equality is not asserted. The shared fixture and frozen requests
  identify the intended work, not an identical concurrent schedule.
- File inventories and summed logical file lengths are captured after validation
  and before owner close, including retained WAL/SHM/checkpoints when present.
  They are not allocated physical disk-block measurements.
- Each round creates a new store. Compare order alternates HawDB/SQLite then
  SQLite/HawDB; raw receipts stay separate. No OS-cache eviction occurs. Record
  first-build time separately from actual execution and retain the release
  binary, source revision, toolchain, hardware/filesystem, engine feature set and
  command next to artifacts. `OLTP_SOURCE_REVISION` at build time is an optional
  human-provided label, not binary provenance attestation. The report explicitly
  says unattested when it is absent. No performance advantage is established by
  the existence of this harness.

## Adding a backend or workload

`Session` owns typed SQL execution and transaction boundaries; `Factory` opens
one session per worker over the same database. Register a new adapter in the CLI
and factory without branching transaction logic. PostgreSQL/MySQL can be added
with optional driver features and explicit dialect/isolation mappings. They are
**not implemented by this first change**. Never silently strip locking syntax,
round integer cents or retry an uncertain commit to make an adapter pass. Remote
end-to-end measurements must report server/network topology separately from
embedded comparisons. New workloads implement their own fixture, request model,
execution and invariants; this first manifest version intentionally accepts only
`tpcc` rather than guessing how to execute unknown workloads.

## Reference

The investigation started from Turso's
[`perf/tpc-c` at 9dac09cc](https://github.com/tursodatabase/turso/tree/9dac09cc8c8ae86654ae7f688867ba2b069639df/perf/tpc-c).
This is an original Rust implementation, not a port of its C sources. In
particular it includes commit in latency, defaults to synchronous durability, binds
order-line quantity/amount in the correct positions, and validates transaction
effects before qualifying results. The separate `benches/relational_oltp_mix.rs`
continues to own the Mem-specific mixed workload.
