# Feedback scheduling and checkpoint preparation (#2023)

Owner: `api::automatic_checkpoint::tests::reclamation_scheduler`; `crates/scheduler/src/tests.rs`; `crates/qos/src/runtime/blocking_admission_tests.rs` interactive admission cases; `hawdb_runtime_tokio::tests::scheduled_queries_prioritize_high_and_release_cancelled_queued_work`; `api::query_runtime::tests::fast_scheduling_requires_a_proven_identity_point_read`; `embedded_tokio::concurrency_tests::point_read_and_general_queries_enter_distinct_scheduling_levels`; `api::automatic_checkpoint::tests::planning_retry::cancelled_queued_preparation_releases_its_source_before_worker_available`
Lane: `//crates/scheduler:hawdb_scheduler_tests`, `//crates/qos:hawdb_qos_tests` and `//crates/runtime-tokio:hawdb_runtime_tokio_tests` in `//:hawdb_presubmit_crate_tests`; root unit tests; `//:hawdb_unit_checkpoint_lifecycle_tests` in checkpoint controls
Replay: `cargo test --locked -p hawdb --lib reclamation_scheduler`; `cargo test --locked -p hawdb-scheduler`; `cargo test --locked -p hawdb-qos interactive_`; `cargo test --locked -p hawdb-runtime-tokio scheduled_queries_prioritize_high_and_release_cancelled_queued_work`; `cargo test --locked -p hawdb --lib point_read_and_general_queries_enter_distinct_scheduling_levels`; `cargo test --locked -p hawdb --lib cancelled_queued_preparation_releases_its_source_before_worker_available`

The scheduler cases cover pool isolation, feedback, interval-based aging,
bounded admission, cancellation, panic isolation and shutdown across worker
and queue teardown boundaries. Automatic checkpoint preparation uses the
shared background pool. Its cancellation case retains the source when a
queued preparation is stopped before a worker becomes available; the existing
checkpoint lanes cover publication, recovery and headroom. The scheduler does
not own checkpoint publication or the persistent format.

The Tokio non-streaming query adapter dispatches owned Cypher and SQL work
through business feedback queues after resource admission. Only a simple
internal node identity point read enters at high priority; scalar property
indexes can fall back to scans and therefore remain normal. The runtime test
covers high-before-normal dispatch and cancellation while queued, and the
facade test compares query results and accepted-dispatch counters. Streaming
and synchronous borrowed entry points are not covered by this integration.
Admission cases cover the preference among foreground waiters, aging of both
ordinary and background work, and a caller's explicit lower queue rank.
The runtime panic case checks error propagation and resource release.
`feedback_orders_real_one_cpu_admission_backlog` holds an actual governor CPU
permit, queues two normal-priority workload keys, and checks that freshly
published scheduler feedback orders their admission. QoS cases cover live
feedback changes, aging, and the boundary to unclassified waiters.

Automatic object GC enters this existing background pool at Low priority.
Its typed storage cursor retains native job custody and decoder state over
`TaskProgress::Yield`; `TaskContext::should_yield` requests another dispatch
without imposing a total work quota. Real GC cases check initial priority,
stable task keys, aging promotion and completion under competing dispatches.
They also hold the sole worker and show queued cancellation plus direct
synchronous maintenance can finish before it is released. The direct path
retains caller admission and storage/durability checks. No new execution lane
or optimization profile is introduced, and native calls remain cooperative.

Urgent refused-preparation discard cleanup bypasses the queue on the owner
thread and drives the same typed cursor with cancellation and publication-lock
release between quanta. It must not run as an unbounded suffix inside the
normal-priority preparation closure. Existing `memory_denial_release` root
cases cover reclamation even when no later checkpoint can publish.

The generation-file prelude uses the same logical GC dispatch. Two real GC
cases scan 4,096 unknown files in the actual data root and show that a queued
High checkpoint runs while generation discovery/pruning is still pending;
the cancellation case stops before object marking, records retry debt and
releases native custody for direct cleanup. Files, reads and reopen are checked.
Replay: `cargo test --locked -p hawdb --lib large_generation_cleanup`.

The `large_row_manifest_` cases use 4,096 real relational tables (including
the runtime table) at default manifest/table limits. The real Low GC pauses
after a partial payload read and after a partial table decode; each phase
has completion and cancellation cases. High checkpoint work must run before
the manifest completes. Cancellation must release native custody; direct
cleanup, exact table counts and reopen are checked. No artificial delay or
raised codec limit is used. Replay:
`cargo test --locked -p hawdb --lib large_row_manifest`.
