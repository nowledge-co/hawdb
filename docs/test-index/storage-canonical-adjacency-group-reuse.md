# Bounded `PendingGroup` buffer reuse in `canonical_adjacency::ArtifactBuilder` (#2161)

Owner: `canonical_adjacency::tests::artifact_builder_reuses_bounded_group_buffers_across_sparse_and_dense_groups` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- canonical_adjacency::tests::artifact_builder_reuses_bounded_group_buffers_across_sparse_and_dense_groups`

Protects bounded cross-group reuse of `PendingGroup.buffer` and
`PendingGroup.dense_entries` inside `ArtifactBuilder`, capped by
`MAX_RETAINED_GROUP_BYTES.min(memory_budget_bytes)` and accounted through
`group_memory.charge_to(...)`.

Verifies sparse/dense alternating groups retain reusable capacity within the
cap, release buffers cleanly on `finish()`, and return `BudgetController::live`
to `0`. No lane, profile, or persistent format changes.
