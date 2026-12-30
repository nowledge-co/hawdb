# Stream canonical source counting in store/derived_repair.rs (#2161)

Owner: `store::derived_repair::stream_count_tests::validate_canonical_source_streams_without_cloning_delta_and_preserves_invariants` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- store::derived_repair::stream_count_tests::validate_canonical_source_streams_without_cloning_delta_and_preserves_invariants`

Protects `validate_canonical_source` in `crates/storage/src/store/derived_repair.rs`,
which now merges canonical base scans (`scan_nodes_control` /
`scan_relationships_control`) with borrowed delta keys and tombstone sets
instead of calling `node_records_owned()` / `relationship_records_owned()`.

Verifies:
- Resident `validate_canonical_source` performs zero heap allocations on a
  store carrying `128 x 64 KiB` node and relationship payloads.
- Tombstoned nodes and relationships are excluded from counts.
- `max_source_records` stops early with the exact `derived repair source record
  admission exceeded ...` error on both the node and relationship phases.
- Checkpointed canonical base combined with delta overrides, tombstones, and
  trailing delta records matches `node_records_owned()` /
  `relationship_records_owned()` counts exactly.
- Poisoned stores fail closed via `ensure_graph_read_flags_usable`.
No lane, profile, or persistent format changes.
