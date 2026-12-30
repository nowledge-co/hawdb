# Zero-alloc canonical node-id scan for endpoint validation (#2161)

Owner: `canonical::tests::scan_node_ids_control_matches_projected_scan_and_rejects_corruption` (hawdb-storage); `store::graph_indexes::endpoint_validation_tests` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- canonical::tests::scan_node_ids_control_matches_projected_scan_and_rejects_corruption store::graph_indexes::endpoint_validation_tests`

Protects `CanonicalSegmentReader::scan_node_ids_control` and its caller
`GraphStore::validate_relationship_endpoints`, which validate node existence
across the canonical base and resident delta without allocating per-node
`BTreeSet<LabelId>` sets or `ProjectionAdmission::reserve` permits.

Verifies:
- `scan_node_ids_control` emits the exact same `NodeId` sequence and honors
  early `Stop` identically to `scan_projected_nodes_control`.
- Record framing, labels, property keys/values, spill references, and trailing
  bytes remain strictly validated and fail closed on corruption.
- Tombstones and delta overrides in `validate_relationship_endpoints` match
  visible node existence exactly.
No lane, profile, or persistent format changes.