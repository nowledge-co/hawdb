# Adjacency-based incident relationship discovery in delete_node_ops_bounded (#2161)

Owner: `store::graph_mutation::endpoint_existence_tests::delete_node_ops_bounded_uses_adjacency_and_preserves_invariants` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- store::graph_mutation::endpoint_existence_tests::delete_node_ops_bounded_uses_adjacency_and_preserves_invariants`

Protects `GraphStore::delete_node_ops_bounded` (shared by `delete_nodes`,
`delete_node_ops`, `stage_delete_nodes`, and
`stage_delete_relationship_target_nodes`), which replaces the
`O(|ids| * |rels|)` full-table `relationship_records_owned()` scan with
`visit_adjacent_relationship_refs` across `Outgoing` and `Incoming` directions.

Verifies:
- `!detach` fails on the first conflicting node in input `ids` order with the
  exact error message (skipping isolated nodes).
- Self-loops, dual-endpoint deletes, and duplicate `ids` deduplicate `RelId`s in
  sorted order, preserve `DeleteNode` input order, and count unique `RelId`s
  plus `ids.len()` against `max_operations`.
- Resident deletes skip cloning 64 KiB relationship payloads (`< 32 KiB`
  allocated).
- Behavior matches across resident delta, out-of-core with canonical adjacency
  index, and out-of-core without canonical adjacency index (endpoint-scan
  fallback).
- Poisoned stores fail closed.
No lane, profile, or persistent format changes.
