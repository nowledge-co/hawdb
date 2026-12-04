# DiskANN scratch workspace allocation bounds, growth peak, dense repeated reset, and unbounded max_visited (#2198)

Owner: `diskann::tests::diskann_scratch_starts_small_for_large_graphs_and_respects_cancellation_on_clean_reset` (hawdb-vector-projection); `diskann::tests::diskann_seen_sparse_updates_growth_and_dense_promotion_preserve_all_states` (hawdb-vector-projection); `diskann::tests::diskann_dense_repeated_reset_clears_all_states_across_cycles` (hawdb-vector-projection); `diskann::tests::diskann_bridges_allocation_stays_lazy_and_bounded` (hawdb-vector-projection); `diskann::tests::diskann_scratch_growth_peak_stays_within_exact_admitted_budget` (hawdb-vector-projection); `diskann::tests::diskann_search_accepts_unbounded_max_visited_on_dense_graphs` (hawdb-vector-projection); `diskann::tests::diskann_sparse_growth_checks_cancellation_in_bounded_chunks` (hawdb-vector-projection); `diskann::tests::diskann_sparse_growth_bounds_collision_probe_work_for_cancellation` (hawdb-vector-projection); `diskann::tests::diskann_working_memory_bound_matches_exact_legacy_formula` (hawdb-vector-projection); manual peak-memory drivers: `diskann::benchmark::diskann_scratch_benchmark`, `diskann::benchmark::diskann_large_vamana_150k_benchmark` (hawdb-vector-projection); manual non-`cfg(test)` production latency bench: `benches/diskann_scratch_latency.rs` (hawdb-vector-projection)
Lane: `//crates/vector-projection:hawdb_vector_projection_tests` (existing required crate unit lane; `diskann_scratch_benchmark`, `diskann_large_vamana_150k_benchmark`, and `diskann_scratch_latency` are manual release-only)
Replay: `cargo test --locked -p hawdb-vector-projection --lib diskann`; `bazel test //crates/vector-projection:hawdb_vector_projection_tests`; manual non-`cfg(test)` production latency bench: `HAWDB_DISKANN_150K_ARTIFACT=/tmp/hawdb_150k_32d.diskann HAWDB_DISKANN_BENCH_ROUNDS=5 cargo bench --locked -p hawdb-vector-projection --bench diskann_scratch_latency`; manual `cfg(test)` peak-memory drivers: `cargo test --locked --release -p hawdb-vector-projection --lib diskann::benchmark::diskann_scratch_benchmark -- --ignored --nocapture`; `HAWDB_DISKANN_150K_ARTIFACT=/tmp/hawdb_150k_32d.diskann cargo test --locked --release -p hawdb-vector-projection --lib diskann::benchmark::diskann_large_vamana_150k_benchmark -- --ignored --nocapture`

Protects DiskANN query and build scratch workspace sizing (`Seen::Dense`,
`Seen::Sparse32`, `Seen::Sparse64`, and non-reallocating chunked `Bridges`)
under `hawdb-vector-projection` default and `storage-io` features:

- Initial allocation for large graphs (`1M` and `2M` nodes at default
  `beam_width = 128`) stays under 16 KiB instead of allocating 5-20 MiB up
  front, while clean-state `Scratch::reset` still enforces task cancellation.
- `Seen::Sparse32` updates existing ordinals without inflating load, grows by
  4x without losing states, and promotes seamlessly to `Seen::Dense` once
  `next_slots * 16 > count` (above the beam-scaled 128-256 KiB direct-dense
  threshold), with chunked cancellation/deadline checks across allocation,
  initialization, and collision-bounded migration.
- `Seen::Dense` skips `reset` on clean fresh scratches (`!dirty`) and cleanly
  clears all states across 130+ repeated reset cycles.
- `Bridges` uses 27 inline stack chunk slots (`[Vec<u32>; 27]`) with 0 heap
  bytes when unused, zero data reallocations, LIFO ordering, and capacity
  strictly bounded by `count.min(max_visited)`.
- `working_memory_bound` / `scratch_bytes` matches the exact legacy formula
  byte-for-byte, and peak live scratch bytes — including transient old+new
  tables during `Sparse32` rehashes (`1,048,576 -> 2,097,152` slots at 525,000
  visits), `Sparse32 -> Dense` promotion with bridges, and `Sparse64` above
  `2^30` — stay strictly within that exact admitted budget.
- Dense graphs with `max_visited = usize::MAX` (e.g. `node_count = 2`,
  `beam_width = 1`, `top_k = 1`) succeed through public `search_diskann`
  without attempting to compute `sparse_slots(usize::MAX)`.
- `benches/diskann_scratch_latency.rs` is a manual non-`cfg(test)` Cargo bench
  (`harness = false`) using only public APIs to measure production-library
  p50/p95 latencies across repeated rounds (both `task: None` and a deadline-
  and cancellation-bound `RuntimeTaskContext`) with Top-10 hit digests,
  per-query tail breakdown for `unfiltered_beam32`, and brute-force recall@10
  on a persisted 150,000-node x 32d `FileDiskAnn` promotion graph.
- `diskann::benchmark::diskann_scratch_benchmark` and
  `diskann::benchmark::diskann_large_vamana_150k_benchmark` are `#[ignore]`
  manual `#[cfg(test)]` `--release` drivers reporting exact `peak_scratch`
  bytes, dense promotion counts, Top-10 hit digests, and recall@10 across
  synthetic isolation, 4k/24k direct-dense controls, and the 150,000-node x 32d
  `FileDiskAnn` graph.
