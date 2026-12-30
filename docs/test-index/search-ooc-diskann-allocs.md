# Avoid dead score sort and pool DiskANN scratch in OOC vector serving (#1918)

Owner: `out_of_core::vector_serving::tests::into_unsorted_vec_preserves_hits_lease_and_duplicate_detection` (hawdb-search); `out_of_core::vector_serving::tests::diskann_scratch_pool_reuses_within_cap_and_releases_on_oversize_or_tight_budget` (hawdb-search)
Lane: `//crates/search:hawdb_search_tests`
Replay: `cargo test --locked -p hawdb-search --lib -- out_of_core::vector_serving::tests`

Protects out-of-core DiskANN vector search allocations:
- `BoundedLayeredProjectionHits::into_unsorted_vec` skips the dead score-order
  `driftsort_main` allocation before re-sorting by `(layer, ordinal)` with
  `sort_unstable_by` (preserving `QueryMemoryLease` accounting and adjacent
  duplicate `(layer, ordinal)` rejection).
- `DiskAnnScratchPool` reuses one bounded `DiskAnnSearchScratch` across queries
  on `SearchOutOfCoreReader`, capped by `MAX_POOLED_SCRATCH_BYTES` (4 MiB) and
  each query's `projection_working_bytes`, dropping the scratch on error,
  cancellation, oversize cap, or tight-budget refusal while preserving full
  per-query `QueryMemoryLease` admission.
No lane, profile, or persistent format changes.
