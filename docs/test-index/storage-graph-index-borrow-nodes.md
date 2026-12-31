# Borrow self.nodes during property index backfill and rebuild (#2161)

Owner: `store::graph_indexes::node_borrow_index_tests::property_index_backfill_and_rebuilds_borrow_nodes_without_full_table_clone` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- store::graph_indexes::node_borrow_index_tests::property_index_backfill_and_rebuilds_borrow_nodes_without_full_table_clone`

Protects `GraphStore::backfill_property_index`,
`GraphStore::rebuild_composite_property_index_projection`,
`GraphStore::rebuild_full_text_property_index_projection`, and
`GraphStore::estimate_property_index_build_bytes`, which now borrow
`self.nodes` directly instead of collecting a full cloned `Vec<NodeRecord>`.

Verifies:
- `estimate_property_index_build_bytes` returns `0` when no nodes carry the
  requested property on the target label and stays `< 32 KiB` (no phantom
  resident-table clone charge) when one node matches.
- Scalar backfill, composite rebuild, and full-text rebuild each allocate
  `< 32 KiB` on a store carrying `129 x 64 KiB` resident node payloads.
- Index membership excludes non-matching labels and matches the exact expected
  `NodeId` and token entries.
- Resident mode records exact `checkpoint_statistics.property_distinct_counts`
  and `checkpoint_statistics.index_samples`, and out-of-core mode clears them
  without cloning `self.nodes`.
No lane, profile, or persistent format changes.
