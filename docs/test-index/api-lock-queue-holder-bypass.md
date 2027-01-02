# A lock holder passes a queued waiter that waits for it (#2376)

Owner: `transaction_locks::scheduler::tests`; `api::concurrent::coordinator::lock_wait_tests::lock_wait_queue_new_edge_wakes_indirectly_blocked_holder`; `api::concurrent::coordinator::lock_wait_tests::lock_wait_queue_lets_a_lock_holder_pass_a_queued_database_exclusive`; `api::concurrent::coordinator::lock_wait_tests::lock_wait_queue_still_detects_a_real_two_transaction_cycle`; `transaction_locks::tests::wait_queue_lets_a_holder_pass_a_waiter_that_waits_for_it`; `transaction_locks::tests::wait_queue_detects_real_lock_cycles_and_forgets_stale_dependencies`; `api::concurrent::coordinator::lock_wait_tests::lock_wait_queue_holder_passes_repeatedly_and_new_arrivals_stay_behind`; `api::concurrent::coordinator::lock_wait_tests::lock_wait_queue_holder_passes_a_waiter_that_only_indirectly_waits_for_it`; `transaction_locks::tests::wait_queue_lets_a_holder_pass_indirect_waiters_but_not_past_the_cap`; `transaction_locks::tests::wait_queue_matches_independent_dependency_graph`; `embedded_store::tests::search_compaction_2098_tests::measure_compaction_with_lock_holding_writers` (manual, ignored)
Lane: `//:hawdb_unit_general_tests` (existing root lane of `api::concurrent::*`); `//crates/storage:hawdb_storage_tests` (existing storage unit lane of `transaction_locks::tests`)
Replay: `cargo test --locked -p hawdb-storage --lib measure_wait_queue_dense_fallback -- --ignored --nocapture`; `cargo test --locked -p hawdb-storage --lib measure_wait_queue_index -- --ignored --nocapture`; `cargo test --locked -p hawdb --lib measure_wait_queue_handoff -- --ignored --nocapture`; `cargo test --locked -p hawdb --lib lock_wait_queue`; `cargo test --locked -p hawdb-storage --lib wait_queue`; `cargo test --locked -p hawdb --lib measure_compaction_with_lock_holding_writers -- --ignored --nocapture`

A queued request no longer blocks a requester that it (or a waiter behind it) waits for,
directly (a lock the requester holds) or indirectly through other waiters (bounded to 64 queued entries; longer queues retain only direct exceptions) (`LockWaitQueue::blockers_for_holder`); queueing
that requester behind it made a certain cycle (a maintenance `Database`
exclusive queued behind a user row lock, then the user transaction asking for
another lock, mem#85). `lock_wait_queue_lets_a_lock_holder_pass_a_queued_database_exclusive`
holds a row lock, queues a `Database` X, lets the holder acquire another lock,
checks that a transaction holding nothing still queues behind the X, and that the
X is granted once the holder releases (no starvation); it fails (lock wait
timeout) when the grant gate uses the old queue blockers. The real-cycle tests
keep deadlock victims for genuine ownership cycles, and the independent
oracle (4,096 random cases) encodes the pass-through rule.

Scope: the original TLA+ model `HawDBLockWaitFairness` has one lock request per
transaction and no holders that request again, so the rule does not change it
(`Older(t)` is unchanged when `t` holds nothing); see
`docs/tla/LOCK_WAIT_FAIRNESS_PROOF.md`.

The incremental index tests compare hard edges, queue priority, reverse
dependencies and cycle paths to full scans after 4,096 state transitions.
They cover savepoint restoration, dense fallback, queue limit crossings and
an arrival that enables a sleeping holder before anyone releases a lock.
All three manual measurements are ignored in CI. The chain probe compares indexed
and scanned checks with 513 held locks. The independent handoff probe wakes
8/32/64/128/512 parked workers one at a time and measures release to acquisition
receipt, including scheduling and channel overhead. Run it serially on a host
with sufficient thread capacity. These are lock microbenchmarks, not database
transaction throughput or a wall-clock service guarantee.

The dense fallback probe pairs 65/128/256/512 distinct owners with as many
database-exclusive waiters and reports median grant-filter and deadlock-check
times separately. The native regression uses the thread-local test allocator
to bound total allocation traffic at the index limit and during a 512-waiter
recheck. The cycle tests pin ownership and FIFO paths above the indirect
limit. Wall-clock measurements are manual diagnostics only.

The four-transaction non-holder regression runs with the index and forced
scan fallback. A FIFO-only final hop cannot promote a shared reader above
an older database-exclusive waiter. After the competing reader releases,
the holder proceeds first, maintenance second and the new reader last.
The independent matrix oracle restricts incoming edges to the requester
to granted conflicts before computing each forward closure.

## Holder wait graph model

Owner: `HawDBLockWaitGraph` and its eight controls in `docs/tla/mutants/mutants.txt`
Lane: `//docs/tla:storage_models` after merge. Verify the positive target and manual controls locally before review.
Replay: `bazel build --jobs=1 //docs/tla:HawDBLockWaitGraph_check.run //docs/tla:HawDBLockWaitGraph{QueueOnly,DirectOnly,OverLimit,IgnoreHard,SkipCycle,MissWake,StaleCancel,StaleRestore}_check.run`; `scripts/check-storage-tla.sh --check-mutants`; `bash scripts/check-storage-tla.test.sh`

The [bounded model](../tla/LOCK_WAIT_FAIRNESS_PROOF.md#bounded-holder-and-wait-graph-model)
compares reverse traversal against forward reachability from granted locks
and queue order. It checks notification and grant or withdrawal under weak
fairness. Evidence collection requires a complete temporal check. A full
mutant replay also checks unrelated model families and is the slower path.
