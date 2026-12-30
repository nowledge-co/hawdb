# Zero-clone existence checks in graph_commit (#2161)

Owner: `store::graph_commit::tests::graph_commit_existence_checks_skip_large_property_clones` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- store::graph_commit::tests::graph_commit_existence_checks_skip_large_property_clones`

Protects `relationship_exists_for_update` (used by `SetEntityProperties`) and
`stage_delete_relationship_target_nodes` (reusing `GraphStore::contains_node`),
which verify relationship and node existence without cloning resident property
maps or decoding canonical property payloads.

Verifies:
- Resident `relationship_exists_for_update` performs zero heap allocations on a
  relationship carrying a 64 KiB string property.
- Out-of-core canonical `relationship_exists_for_update` (warm segment cache)
  uses strictly fewer allocations and saves at least 64 KiB versus
  `relationship_owned` via `CanonicalSegmentReader::relationship_identity`.
- Missing relationships still return an error and tombstoned relationships
  report absent.
No lane, profile, or persistent format changes.
