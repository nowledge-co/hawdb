# Runtime Pool, Ordered Morsel, and Scheduler Hot-Path Family

Owner: crates/executor/src/concurrent.rs, crates/storage/src/scan/reader.rs, crates/scheduler/src/tests.rs, crates/runtime-tokio/src/lib.rs
Lane: default workspace unit test lane (`hawdb-executor`, `hawdb-storage`, `hawdb-scheduler`, `hawdb-runtime-tokio`)
Replay: cargo test --locked -p hawdb-scheduler -p hawdb-runtime-tokio --lib && cargo test --locked -p hawdb-executor --lib concurrent && cargo test --locked -p hawdb-storage --lib scan::reader

Purpose: Verify that `SharedExecutorPool::shared_bounded` and `SegmentReadPool::shared_bounded` reuse a single process-wide Rayon thread pool per pool type while enforcing per-caller `worker_count` bounds; that event-driven `try_for_each_index_ordered` with a fixed ring buffer avoids Rayon pool starvation under concurrent callers and preserves ordinal ordering, early stop, and bounded reorder capacity; that `hawdb-scheduler` parks idle workers without periodic aging wakeups, promotes aged prefixes monotonically in `O(k)`, and supports channel-free `spawn_detached` with feedback publication before output teardown; and that `TokioRuntimeAdapter` reuses its `OnceLock` query scheduler, lock-free resource refresh clock, immediate admission fast path, and stack-pinned cancellation/deadline futures.

Scope:
- `hawdb-executor`: `concurrent::tests::shared_bounded_reuses_single_process_wide_rayon_pool`, `pool_occupancy_scales_helpers_fairly_and_releases_on_drop`, `ordered_stream_single_wave_partial_helpers_preserves_order_and_early_stop`, `ordered_stream_nested_inside_pool_worker_does_not_deadlock`, `ordered_stream_eight_concurrent_callers_bounded_and_exact`, `ordered_stream_event_driven_avoids_pool_starvation_under_concurrent_callers`, `ordered_stream_ring_buffer_handles_wraparound_and_early_stop`, plus existing `concurrent::tests` and `morsel::tests`.
- `hawdb-storage`: `scan::reader::tests::shared_bounded_reuses_single_process_wide_segment_read_pool` plus existing `scan::reader::tests`.
- `hawdb-scheduler`: `tests::idle_workers_do_not_wake_periodically_when_queues_are_empty`, `spawn_detached_publishes_feedback_before_dropping_output_and_survives_panic`, `promote_aged_promotes_only_monotonic_aged_prefix_in_fifo_order`, plus existing scheduler tests.
- `hawdb-runtime-tokio`: `tests::uncontended_scheduled_queries_reuse_once_lock_scheduler_and_fast_admission` plus existing runtime adapter tests.

Benchmarks (manual release ABBA):
- `cargo bench --locked -p hawdb-executor --bench morsel_concurrent_hotpaths`
- `cargo bench --locked -p hawdb-runtime-tokio --bench runtime_scheduler_hotpaths`
