# Incremental overflow generation inputs for materialized checkpoints (#3081)

Owner: `relational::overflow::checkpoint::tests::materialized_delta_inputs_handles_inline_file_range_and_missing_digest` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::overflow::checkpoint::tests::materialized_delta_inputs_handles_inline_file_range_and_missing_digest`

Protects the Phase 1A optimization for #3081 across
`crates/storage/src/relational/overflow/checkpoint.rs` and
`crates/storage/src/store/graph_checkpoint.rs`.

Verifies:
- `overflow::checkpoint::delta_inputs` accepts materialized relational state
  when `row_plan.base` and `previous_overflow` are pinned and every base
  overflow extent remains file-backed in `relational_state`.
- Inline segments in dirty row pages emit `Write` extents and missing digests
  fail closed with `RelationalError::Corruption` in materialized mode (while
  metadata-only sparse mode continues to treat absent entries as `Reuse`).
- Checkpoints fall back to `generation_inputs` whenever `row_plan.base` is
  absent or any base overflow extent has been pruned (`file_backed < extent_count`).
No lane, profile, or persistent format changes.
