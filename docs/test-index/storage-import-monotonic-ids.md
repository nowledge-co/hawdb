# Monotonic ID fast path in `import_graph_rows` (#2161)

Owner: `store::graph_recovery::batch_id_tracker_tests::batch_id_tracker_handles_monotonic_adjacent_and_out_of_order_duplicates` (hawdb-storage); `store::graph_recovery::batch_id_tracker_tests::import_graph_rows_rejects_adjacent_and_out_of_order_duplicates_and_accepts_ooo_unique` (hawdb-storage); `store::graph_recovery::batch_id_tracker_tests::import_graph_rows_after_out_of_core_checkpoint_accepts_new_rel_and_rejects_duplicate` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- batch_id_tracker_tests`

Protects `BatchIdTracker` and `GraphStore::relationship_exists` in
`GraphStore::import_graph_rows`:
- Avoids allocating `BTreeSet<NodeId>` / `BTreeSet<RelId>` when batch IDs arrive
  in strictly ascending order, using binary search for endpoint membership.
- Rejects adjacent duplicates directly and backfills all prior slice items into
  a `BTreeSet` before checking the first out-of-order ID (`id < prev`).
- Checks existing relationships via `relationship_tombstones` / `relationships`
  / `canonical_base.relationship_identity` without cloning `RelRecord` payloads.

Verifies:
- Strictly ascending unique batches stay `Monotonic` with exact membership.
- Adjacent duplicates, out-of-order duplicates against earlier items, and
  out-of-order unique batches all behave identically to the previous `BTreeSet`.
- Duplicate existing and in-batch relationship IDs fail with the exact error.
No lane, profile, or persistent format changes.
