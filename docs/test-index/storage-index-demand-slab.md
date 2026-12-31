# Reusable slab buffering in secondary-index demand reads (#2163)

Owner: `hawdb_storage::relational::index_shadow::demand_read::tests::slab_buffering_preserves_results_and_cuts_allocations`
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib relational::index_shadow::demand_read::tests::slab_buffering_preserves_results_and_cuts_allocations`

## Coverage

Verifies that `RelationalIndexShadowReader` prefix, backward range, overflow
posting-chain, and batch-prefix reads preserve exact row ordering/results and
zero retained `SegmentCache` pins while cutting per-key and per-row heap
allocations via reusable contiguous byte slabs and borrowed batch prefix maps.
