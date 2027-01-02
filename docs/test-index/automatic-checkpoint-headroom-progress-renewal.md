# Progress-renewable headroom wait and index build progress heartbeats (#3084)

Owner: `api::automatic_checkpoint::tests::headroom::fence_wait::default_headroom_wait_renews_on_work_progress_past_5s_limit`, `relational::index_shadow::lock_tests::index_shadow_writer_advances_checkpoint_work_progress` (hawdb, hawdb-storage)
Lane: `//:hawdb_unit_tests`, `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked --features test-support --lib -- default_headroom_wait_renews_on_work_progress_past_5s_limit && cargo test --locked -p hawdb-storage --lib -- index_shadow_writer_advances_checkpoint_work_progress`

## Covered invariants

- `Control::wait_for_headroom` passes only an explicit caller wait deadline as a hard wall-clock bound to `wait_frontend`, so default callers inherit the progress-renewable liveness window (`HEADROOM_DRAIN_WAIT_LIMIT` per progress tick up to `CAPACITY_WAIT_TOTAL_LIMIT`) while an active checkpoint advances instead of failing spuriously at 5,000 ms.
- `RelationalIndexShadowWriter::with_work_context` advances `CheckpointWorkContext` progress counters across primary index scans, secondary index scans, spill run merges, and sorted entry writes so `Authoritative` index publication keeps foreground capacity/headroom liveness fences alive and honors cancellation.
