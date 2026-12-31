# Strict-append checkpoint admission, soft pressure, and streaming encoding (#3082)

Owner: `append_table::segment::checkpoint::tests::encode_to_file_matches_encode_and_bounds_working_memory` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- append_table::segment::checkpoint::tests::encode_to_file_matches_encode_and_bounds_working_memory`

Protects the #3082 (B2) fix across `append_table.rs`,
`append_table/checkpoint.rs`, `append_table/segment.rs`,
`append_table/segment/checkpoint.rs`, `append_table/publication.rs`,
`store/graph_checkpoint_candidate.rs`, and
`src/api/automatic_checkpoint/policy.rs`.

Also covered end-to-end by
`api::automatic_checkpoint::tests::relational_live_overlay::strict_append_large_batch_scales_admission_triggers_soft_pressure_and_backs_up`
(hawdb).

Verifies:
- `encode_to_file` streams V2 append segments directly to disk with byte-for-byte
  parity against `AppendSegmentWriter::encode`, identical artifact metadata,
  no leftover `.payload.tmp`/`.tmp` files, and peak admitted memory under
  `0.5x` the encoded segment size.
- `checkpoint_candidate_admission_bytes()` scales with uncommitted
  `append_state` (staying exact at `0` when `live_rows == 0`).
- `CheckpointDebtSnapshot` exposes `append_live_bytes` / `max_append_live_bytes`
  and triggers `soft_pressure` at the shared 70% threshold.
- Appending 72 MiB of incompressible strict-append data checkpoints cleanly,
  resets `append_live_bytes` and `live_rows` to `0`, passes `backup_to()`,
  and reopens all 72 rows intact.
No lane, profile, or persistent format changes.
