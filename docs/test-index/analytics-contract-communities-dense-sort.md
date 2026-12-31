# Bounded dense fast path in contract_by_communities (#2341, #1615, #2163)

Owner: `tests::contract_by_communities_dense_and_sparse_match_legacy_exactly` (hawdb-analytics)
Lane: `//crates/analytics:hawdb_analytics_tests`
Replay: `cargo test --locked -p hawdb-analytics --lib -- contract_by_communities_dense_and_sparse_match_legacy_exactly`

Protects the community compaction optimization in `crates/analytics/src/lib.rs`
(`compact_community_assignments` called by `ProjectedGraph::contract_by_communities`):
- Handles empty `assignments` explicitly (`None` when `self.nodes` is empty,
  empty mapping otherwise for parity with the previous implementation).
- Uses a bounded dense fast path (`span <= (assignments.len() * 2).clamp(64, 1 << 20)`,
  overflow-safe `checked_sub`/`checked_add`, `usize::try_from` span check,
  64-slot stack buffer `[u32::MAX; 64]` for `span <= 64`, `Vec<u32>` sentinel
  `u32::MAX` for larger dense spans) with no sorting or binary search, returning
  `None` before allocating `nodes` or `assignment_positions` when
  `node_count == current_node_count`, and otherwise emitting strictly ascending
  `nodes` with exact capacity.
- Retains the legacy 8-byte `Vec<NodeId>` `sort_unstable + dedup + binary_search`
  fallback for sparse or extreme spans (including `0..=u64::MAX` and
  `span == dense_limit + 1`) so non-contracting and small sparse inputs incur
  zero regression.

Verifies:
- Exact field-for-field parity (`nodes`, `nodes_sorted`, `offsets`, `targets`,
  `incoming_offsets`, `incoming_sources`, `layout`, `edge_count`,
  `memory_estimate`, and `assignment_positions`) against the legacy
  `sort_unstable + dedup + binary_search` reference implementation across all
  4 `ProjectionLayout` variants.
- Dense contiguous, dense gapped, all-in-one community, `span == dense_limit`,
  `span == dense_limit + 1`, `0..=u64::MAX`, all-unique early exit, single-node,
  and empty-graph cases.
No lane, profile, or persistent format changes.
