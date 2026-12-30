# Skip zero-index lookup String allocs and dead Collector BTreeMaps (#2161)

Owner: `statistics::tests::recompute_node_property_index_matches_scalar_indexes_only` (hawdb-storage); `store::search_projection_capture::tests::collector_skips_dead_created_maps_and_preserves_budget_gaps` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- recompute_node_property_index_matches_scalar_indexes_only collector_skips_dead_created_maps_and_preserves_budget_gaps`

Protects the two zero-allocation graph import fast paths in `hawdb-storage`:
1. `GraphStore::add_node_to_resident_indexes` and `recompute_node_property_index`
   iterate declared scalar indexes directly instead of allocating lookup
   `String`s via `Catalog::has_scalar_property_index`.
2. `prepare_search_projection_changes_for_ops_with_work_context` populates
   `Collector::created_nodes` and `Collector::created_relationships` only when
   the batch contains an op that reads them, while preserving full
   `budget.work()` / `budget.bytes()` accounting and `MAX_DEPTH` limits.

Verifies:
- Empty catalogs produce no index entries; mixed `Equality`, `Range`, and
  `FullText` catalogs index only `Equality`/`Range` for matching labels.
- Pure create batches skip `created_nodes`/`created_relationships` insertion,
  byte-budget exhaustion still triggers `CaptureError::Limit`, `HAS_LABEL`
  enables `created_nodes`, and `DeleteRelationship` enables both maps.
No lane, profile, or persistent format changes.
