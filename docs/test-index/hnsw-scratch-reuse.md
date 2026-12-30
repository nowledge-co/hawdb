# HNSW Build and Search Scratch Reuse (#2341, #1918)

Owner: `crates/vector-projection/src/hnsw.rs`
Lane: `//crates/vector-projection:hawdb_vector_projection_tests`
Replay: `cargo test --locked -p hawdb-vector-projection --all-targets`

## Purpose & Failure Modes

Verifies the scratch-buffer reuse and zero-clone pruning optimizations in `crates/vector-projection/src/hnsw.rs` for `#2341` / `#1918`:

- **Dual-mode `VisitedSet`**: `Dense` (stamped `Vec<u32>` reused across every insert during `build()`) and `Sparse` (open-addressed `Vec<u32>` storing `ordinal + 1` with `0` empty sentinel, `has_max` for `u32::MAX`, and `7/8` load factor, reused across every layer of `search()` with `O(visited)` memory regardless of `N`); `visited_set_handles_stamp_wraparound_growth_and_extreme_ordinals` covers `Dense` `stamp == u32::MAX` wraparound, `Sparse` growth/rehash, and extreme `u32` ordinals (`0`, `u32::MAX`).
- **Zero-clone pruning and exact parity**: `prune_if_needed` scores neighbors in place via `cosine_similarity` without cloning `node.vector` or replacing `neighbors[level]`, `insert` connects neighbors without cloning `selected`, and `build_and_search_preserve_exact_results_and_neighbor_bounds` verifies `m`/`m_max0` bounds and deterministic bit-exact search results.

## Scope

- Default-feature unit tests in `hawdb-vector-projection` (`hnsw::tests`).
- No `pub` API, wire-format, `Cargo.*`, or `BUILD.bazel` changes.
