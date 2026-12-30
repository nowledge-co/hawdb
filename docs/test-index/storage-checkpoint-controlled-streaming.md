# Streaming controlled checkpoint body encoding (#2161)

Owner: `checkpoint::controlled::tests` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- checkpoint::controlled::tests`

Protects `checkpoint::controlled::encode_checkpoint_body_with_work_context`,
which streams hex strings, string lists, u64 lists, and captured relational
primary-key changes directly into the outer checkpoint body buffer without
allocating per-field or per-change intermediate `String`/`Body` buffers.

Verifies:
- Output bytes match the independent `encode_checkpoint_body_with_changes`
  oracle byte-for-byte across metadata, statistics, predicates, and changes.
- Work-unit admission (`peak_units == 1`), per-unit cancellation, retry, and
  validation error order are preserved identically.
- `streaming_search_projection_changes_avoids_per_change_allocations` asserts
  `O(log N)` allocations (`< 32`) for 1,024 `SearchProjectionGraphChange` rows
  under `AllocationObservation::start_all()`.
No lane, profile, or persistent format changes.
