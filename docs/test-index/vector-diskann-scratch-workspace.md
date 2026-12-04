# DiskANN scratch workspace allocation bounds, growth peak, dense wraparound, and unbounded max_visited (#2198)

Owner: `diskann::tests::diskann_scratch_starts_small_for_large_graphs_and_respects_cancellation_on_clean_reset` (hawdb-vector-projection); `diskann::tests::diskann_seen_sparse_updates_growth_and_dense_promotion_preserve_all_states` (hawdb-vector-projection); `diskann::tests::diskann_dense_generation_reset_survives_wraparound_past_64_cycles` (hawdb-vector-projection); `diskann::tests::diskann_bridges_allocation_stays_lazy_and_bounded` (hawdb-vector-projection); `diskann::tests::diskann_scratch_growth_peak_stays_within_exact_admitted_budget` (hawdb-vector-projection); `diskann::tests::diskann_search_accepts_unbounded_max_visited_on_dense_graphs` (hawdb-vector-projection); `diskann::tests::diskann_sparse_growth_checks_cancellation_in_bounded_chunks` (hawdb-vector-projection); `diskann::tests::diskann_working_memory_bound_matches_exact_legacy_formula` (hawdb-vector-projection); manual benchmark: `diskann::benchmark::diskann_scratch_benchmark` (hawdb-vector-projection)
Lane: `//crates/vector-projection:hawdb_vector_projection_tests` (existing required crate unit lane; `diskann_scratch_benchmark` is `#[ignore]` manual release-only)
Replay: `cargo test --locked -p hawdb-vector-projection --lib diskann`; `bazel test //crates/vector-projection:hawdb_vector_projection_tests`; manual release benchmark: `cargo test --locked --release -p hawdb-vector-projection --lib diskann::benchmark::diskann_scratch_benchmark -- --ignored --nocapture`

Protects DiskANN query and build scratch workspace sizing (`Seen::Dense`,
`Seen::Sparse32`, `Seen::Sparse64`, and non-reallocating chunked `Bridges`)
under `hawdb-vector-projection` default and `storage-io` features:

- Initial allocation for large graphs (`1M` and `2M` nodes at default
  `beam_width = 128`) stays under 16 KiB instead of allocating 5-20 MiB up
  front, while clean-state `Scratch::reset` still enforces task cancellation.
- `Seen::Sparse32` updates existing ordinals without inflating load, grows by
  4x without losing states, and promotes seamlessly to `Seen::Dense` once
  `next_slots * 8 > count` (above the 128 KiB direct-dense threshold).
- `Seen::Dense` 6-bit generation reset survives wraparound past 64 cycles (130
  cycles tested) without leaking prior states.
- `Bridges` stays at 0 allocated bytes when unused, preserves LIFO ordering,
  and never exceeds `count.min(max_visited)` capacity.
- Peak live scratch bytes — including transient old+new tables during
  `Sparse32` rehashes (`1,048,576 -> 2,097,152` slots at 525,000 visits),
  `Sparse32 -> Dense` promotion with bridges, and `Sparse64` above `2^30` —
  stay strictly within `working_memory_bound` / `scratch_bytes`.
- Dense graphs with `max_visited = usize::MAX` (e.g. `node_count = 2`,
  `beam_width = 1`, `top_k = 1`) succeed through public `search_diskann`
  without attempting to compute `sparse_slots(usize::MAX)`.
- `diskann::benchmark::diskann_scratch_benchmark` is an `#[ignore]` manual
  `--release` benchmark covering synthetic scratch isolation (1M/2M/100k/200k),
  real 128-dim Cosine vector graphs above the 128 KiB threshold (200k
  shallow/promote/rehash), and real `DiskAnnIndex` graphs (4k and 24k) with
  Top-10 hit digests and brute-force recall@10 checks.
