# Reusable `PruneScratch` Buffers in DiskANN Build (`diskann/build.rs`)

Owner: `crates/vector-projection/src/diskann/build.rs`
Lane: `//crates/vector-projection:hawdb_vector_projection_tests`
Replay: `cargo test --locked -p hawdb-vector-projection --lib --tests`

## Purpose & Failure Modes

Verifies that `PruneScratch` and `DiskAnnIndex::prune_into` reuse per-call /
per-worker buffers across Vamana robust pruning and reciprocal-link assembly
without changing graph topology, determinism, or OOM safety (`ref #2341`,
`ref #1615`, `ref #2163`):

- `diskann::build::prune_scratch_tests::prune_scratch_reuses_buffers_and_clamps_oversized_config`:
  - `PruneScratch::with_capacity` and `clamped_degree_capacity` bound initial allocations by `count` / candidate upper bound even under `max_degree = usize::MAX, build_beam = usize::MAX`.
  - Repeated `prune_into` calls across `alpha = 1.0` and `alpha = 1.5` keep exact `scored` and `out` buffer pointers (zero reallocation) and match `DiskAnnIndex::prune` output element-for-element.
- Existing determinism regressions (`one_worker_reproduces_the_previous_sequential_graph`, `in_degree_floor_is_deterministic_across_input_order_and_workers`) verify sequential and multi-worker bit-exact parity.

## Scope

- Default-feature unit and integration tests in `hawdb-vector-projection`.
