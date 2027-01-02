# OLTP workload laboratory

Owner: `tools/oltp/src/tests.rs`
Lane: Manual independent Cargo workspace; no CI, scheduled job or default suite.
Replay: `cargo test --locked --manifest-path tools/oltp/Cargo.toml --all-targets`

The same manual lane checks snapshot stability across an intervening writer,
read-only mutation refusal and pin release on session reuse. It compares strict singleton group counters after warmup,
validated current reads, SQLite macOS fullfsync policy, and the explicit
checkpoint-buffered profile. It rejects grouped buffered runs and incompatible
report policies. The shared-write retry cases check exclusive fallback,
per-request reset, read-only retries, and policy mismatch refusal. See [replay settings](../../tools/oltp/README.md#run-and-replay).

Owns frozen request identity/budget refusal, two-engine sequential output/content
agreement across all five TPC-C-derived transaction types, persistent reopen,
multi-client atomicity/ledger invariants, and both-adapter checks for expected
New-Order rollback, remote stock effects, quantity/amount parameter positions,
remote bad-credit Payment and Delivery, SQLite numbered/literal binding,
commit-inclusive latency and safe-conflict versus unknown-commit retry boundaries.
Missing early/final valid items and an early miss before a deliberate sentinel
are fatal; only a missing final sentinel is an expected abort. An injected
outcome mismatch is refused before commit/sample publication. Both adapters
simulate whole lost acknowledged Payment/New-Order transactions in warmup and
measurement across two client traces: internal ledgers/reopen hashes still agree,
but exact frozen request-ID inventories must fail before and after reopen.
An owned pathname collision verifies that a failed HawDB run retains its failure
receipt and original bytes while SQLite still completes; overall qualification
remains false. Both database adapters use synchronous
commits. The smoke fixture uses one district/10 customers/15 items; the remote
stock regression uses two warehouses. Tests retain their uniquely named temporary
directories for diagnosis. No process-kill or power-loss safety claim is made.

First builds compile the embedded HawDB dependency graph and bundled SQLite;
keep compilation and fixture/validation cost distinct from measured transaction
time. The full workload, deviations, concurrency/latency semantics, manual release
commands and future adapter contract live in [tools/oltp/README.md](../../tools/oltp/README.md).

The two-engine and concurrent fixtures also exercise saved-report comparison.
Check commit throughput, latency, zero baselines, optional reopen timings,
older reports and refusal of incomplete or mismatched samples, statistics,
rounds, outputs, profiles and inconsistent or overflowing store file totals. Reuse existing small stores to avoid a second
load. See the [manual diff workflow](../../tools/oltp/README.md#compare-two-saved-runs).

Retry admission coverage lives in the native library unit suite
(`cargo test --locked -p hawdb --lib retry_gate`). It covers concurrent
ordinary attempts, draining, FIFO ordering, exclusion, timeout cleanup and FIFO handoff after a queued tail cancels.
The independent OLTP tests above inject repeated conflicts to check protection
from begin through commit and reset on the next request. Manual hot replay
uses seed 7, four clients, 125 transactions and 12 warmups per client.

## Concurrent observation snapshots

Owner: `src/api/concurrent/publication.rs`, ordinary HawDB unit tests.
Replay: `cargo test --locked -p hawdb --lib -- readers_share_observations`.
Checks read transaction sharing, same-epoch summary updates, bounded eviction
and old reader stability. No additional fixture or feature is required.
