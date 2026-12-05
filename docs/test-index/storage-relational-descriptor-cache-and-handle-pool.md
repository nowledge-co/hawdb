# Relational row-page and overflow descriptor caching and handle pooling (#2200)

Owner: hawdb_storage::relational::row_page::demand::tests::descriptor_cache
Lane: `//crates/storage:hawdb_storage_tests` (existing required storage lane)
Replay: `cargo test --locked -p hawdb-storage --lib relational::row_page::demand::tests::descriptor_cache`

Verifies that `RelationalRowPageRootReader`, `RelationalRowPageDemandReader`,
and `RelationalOverflowRootReader` cache verified descriptors in bounded
per-reader caches, reuse scoped/pooled handles with positional `read_exact_at`,
and skip redundant searches via sorted same-page retention and galloping in
`points_projected_fields`, while preserving exact single-point parity, range
completeness, overflow hydration accuracy, and zero leaked native file
descriptors (`project.metrics().open == 0`) on unbound standalone readers.
