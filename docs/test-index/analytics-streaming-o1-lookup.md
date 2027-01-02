# `O(1)` contraction mapping and neighbor lookup in `analytics/src/streaming.rs` (#2341, #1615)

Owner: `streaming::tests::original_index_handles_empty_contiguous_dense_and_extreme_sparse_ids` (hawdb-analytics); `streaming::tests::streaming_louvain_handles_self_loops_parallel_edges_isolated_sparse_and_cancel` (hawdb-analytics)
Lane: `//crates/analytics:hawdb_analytics_tests`
Replay: `cargo test --locked -p hawdb-analytics --lib -- streaming::tests::`

Protects `O(1)` contraction mapping, in-place buffer reuse, and bounded-span
`O(1)` neighbor lookup in `crates/analytics/src/streaming.rs`:
- `single_level_louvain_with_neighbors` emits sorted, deduplicated `next_nodes`
  and `node_to_next` in a single `O(N)` pass (no `sort_unstable`/`dedup`/`binary_search`).
- `StreamingGraph::contract` takes `self` by value and reuses `group_offsets`,
  `group_members`, `original_to_current`, `original_marks`, `accumulated_weights`,
  and `marks` in place.
- `contract_weighted_csr` consumes `node_to_next` directly without `binary_search`.
- `OriginalIndex` uses `Contiguous` (zero-alloc arithmetic), bounded `Dense`
  (`span <= clamp(2 * count, 64, 1 << 20)`), or `BinarySearch` fallback for sparse
  and extreme `NodeId` spans (`0`..`u64::MAX`).

Verifies:
- Empty, contiguous (non-zero base), dense-with-gaps, extreme-sparse (`0`, `u64::MAX - 1`,
  `u64::MAX`), and full-span (`0`, `u64::MAX`) `OriginalIndex` correctness.
- Streaming Louvain parity/safety with self-loops, parallel edges, isolated nodes,
  sparse extreme `NodeId`s, empty graphs, and `RuntimeTaskStopped` cancellation.
No lane, profile, or persistent format changes.
