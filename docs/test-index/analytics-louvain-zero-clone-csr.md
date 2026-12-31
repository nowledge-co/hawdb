# Zero-clone level-0 Louvain, O(1) contraction map, and cursor-free CSR build (#2341, #1615)

Owner: `tests::hierarchical_louvain_no_clone_and_cursor_free_csr_preserve_exact_semantics` (hawdb-analytics)
Lane: `//crates/analytics:hawdb_analytics_tests`
Replay: `cargo test --locked -p hawdb-analytics --lib -- hierarchical_louvain_no_clone_and_cursor_free_csr_preserve_exact_semantics`

Protects three allocation eliminations in `crates/analytics/src/lib.rs`:
- `hierarchical_louvain_communities_with_context_internal` borrows `self` on
  level 0 via `Option<ProjectedGraph>` instead of unconditionally cloning all
  5 CSR/CSC vectors.
- `contract_by_communities` exits early with `Ok(None)` when
  `nodes.len() == self.nodes.len()` (skipping both full edge-contraction passes
  when converged) and otherwise returns `(ProjectedGraph, Vec<usize>)` so
  `original_to_current` updates in place in `O(1)` without a per-level
  `BTreeMap<NodeId, usize>`.
- `prepare_csr_buffers` reuses `offsets` as the write cursor and calls
  `finalize_csr` instead of allocating a temporary `cursors: Vec<usize>`.

Verifies:
- Exact CSR/CSC adjacency across all 4 `ProjectionLayout` variants with empty
  graphs, isolated nodes, self-loops, and parallel edges.
- `max_levels == 1`, non-contracting singleton `Ok(None)` early exit,
  multi-level contraction with `assignment_positions` parity, and runtime
  cancellation (`RuntimeTaskStopped`).
No lane, profile, or persistent format changes.
