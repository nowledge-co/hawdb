# Analytics Flat CSR Undirected Adjacency and Contraction (#2341)

Owner: `crates/analytics/src/lib.rs`
Lane: `//crates/analytics:hawdb_analytics_tests`
Replay: `cargo test --locked -p hawdb-analytics --all-targets`

## Purpose & Failure Modes

Verifies the flat 2-Vec CSR replacements in `crates/analytics/src/lib.rs` for `#2341`:

- **Flat `UndirectedCsr`**: `ProjectedGraph::undirected_adjacency` builds one `(offsets, neighbors)` pair via two passes plus in-place sort/dedup/compaction (`finalize_csr`), and `undirected_neighbor_indexes` returns `&'a [usize]` directly without enum dispatch.
- **Zero-dead-alloc `contract_by_communities`**: gates debug-only `original_positions` under `#[cfg(debug_assertions)]`, replaces `BTreeSet`/`BTreeMap` community mapping with sorted/deduplicated `Vec` + `assignment_positions`, and builds `offsets`/`targets` (and optional incoming CSR) via `finalize_csr`.
- **Parity across layouts and edge cases**: `flat_undirected_csr_and_contraction_match_reference_across_layouts` verifies exact adjacency and contraction across `Bidirectional`, `Outgoing`, `Incoming`, and `Undirected` layouts with parallel edges, reverse edges, self-loops, empty graphs, and cross-layout hierarchical Louvain equality.

## Scope

- Default-feature unit tests in `hawdb-analytics` (`tests::flat_undirected_csr_and_contraction_match_reference_across_layouts`).
- No `pub` API, memory-estimate, `streaming.rs`, `Cargo.*`, or `BUILD.bazel` changes.
