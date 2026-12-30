# Zero-copy CSR `page_rank_with_neighbors` in `hawdb-analytics` (#2341/#1615/#2163)

Owner: `tests::resident_page_rank_matches_streaming_graph_bit_exact` (hawdb-analytics)
Lane: `//crates/analytics:hawdb_analytics_tests`
Replay: `cargo test --locked -p hawdb-analytics --lib -- resident_page_rank_matches_streaming_graph_bit_exact`

## Covered invariants

- `streaming::page_rank_with_neighbors` lets `ProjectedGraph::page_rank` and `page_rank_procedure_with_context` read `&self.targets[self.offsets[i]..self.offsets[i + 1]]` directly, eliminating `neighbors: Vec::with_capacity(count)`, `degrees: Vec<usize>`, the `O(E)` degree pre-scan, `(1 + iterations) * E` slice copies, and (when `!redistribute_dangling`) the no-op dangling sum and `+= 0.0` loops.
- `streaming::page_rank` (used by `StreamingGraph`) grows `neighbors` lazily to the maximum row degree instead of pre-allocating `O(N)`.
- Verifies exact bit-for-bit IEEE-754 parity (`f64::to_bits()`) against `StreamingGraph` across all 4 `ProjectionLayout`s, dangling/isolated/self-loop nodes, `iterations` (`0`/`1`/`20`), `tolerance` (`0.0`/`1e-4`), `normalize_initial` (`true`/`false`), legacy and procedure modes, and `RuntimeTaskStopped` cancellation checkpoints.
