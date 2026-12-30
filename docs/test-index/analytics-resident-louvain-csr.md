# Resident weighted-CSR Louvain procedure and flat StreamingGraph groups (#2341/#1615/#2163)

Owner: `tests::resident_louvain_procedure_matches_streaming_graph_bit_exact` (hawdb-analytics)
Lane: `//crates/analytics:hawdb_analytics_tests`
Replay: `cargo test --locked -p hawdb-analytics --lib -- resident_louvain_procedure_matches_streaming_graph_bit_exact`

## Covered invariants

- `StreamingGraph` stores contracted node groups as a flat CSR `(group_offsets, group_members)` instead of per-node/per-community `Vec<Vec<usize>>`, preserving exact ascending original-node order inside each group across contractions (matching both `weighted_contraction_preserves_internal_edges_and_total_degree` and `weighted_louvain_keeps_three_triangles_at_mem_resolution`).
- `ProjectedGraph::louvain_procedure_with_context` runs directly over flat undirected CSR (level 0 zero-copy with self-loop weight `2.0`, contracted levels via compact `WeightedCsr`) without `StreamingGraph` indirection, `2× O(E log V)` binary searches, or redundant level-0 sorting.
- Parity holds bit-for-bit across all 4 `ProjectionLayout` variants (`Undirected` with self-loops, `Outgoing`, `Bidirectional`, `Incoming`), disconnected components and isolated nodes, `hierarchy: false/true`, non-default `resolution` values (`0.5`, `0.8`, `1.0`, `1.5`), stationary-phase suppression, strictly-ordered node ID validation error text, and `RuntimeTaskStopped` cancellation checkpoints.
