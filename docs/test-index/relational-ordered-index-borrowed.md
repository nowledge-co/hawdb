# Relational Ordered-Index Borrowed Point Lookup Regression Tests (`ref #2341`)

Owner: `crates/relational/src/row_runtime.rs` (`row_runtime::memory_field_set_tests`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- row_runtime::memory_field_set_tests::read_output_point_source_for_projection_borrows_and_falls_back_on_overflow`

- `row_runtime::memory_field_set_tests::read_output_point_source_for_projection_borrows_and_falls_back_on_overflow`
  Verifies `read_output_point_source_for_projection` returns `BorrowedMemory` with inline `MemoryFieldSet::Bitmask` matching `field_plan.output_fields` (excluding unreferenced column `b`), falls back to `Owned` with hydrated payload on overflow rows, and returns `None` for missing keys.
