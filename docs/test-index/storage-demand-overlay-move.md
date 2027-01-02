# Demand overlay point read moves resolved row (#2163)

Owner: `hawdb_storage::relational::row_page::demand::tests::ordinary_overlay_point_moves_resolved_row_without_deep_clone`
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib relational::row_page::demand::tests::ordinary_overlay_point_moves_resolved_row_without_deep_clone`

## Coverage

Verifies that `RelationalRowPageDemandReader::point_projected_overlay` (when no
checkpoint allocation context is supplied) moves the freshly assembled
`RelationalProjectedRow` directly instead of deep-cloning it through
`to_owned_row()`, keeping `>64 KiB` heap allocations at zero for `128 KiB`
`TEXT` and `BYTEA` columns while preserving `None` semantics on deleted
tombstones and report counters.
