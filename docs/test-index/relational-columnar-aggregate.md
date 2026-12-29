# Relational Columnar Aggregate Regression Tests

Owner: `crates/relational/src/columnar_aggregate.rs` (`columnar_aggregate::tests`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- columnar_aggregate::tests::`

- `columnar_aggregate::tests::reuses_column_buffers_across_batches_with_exact_accounting_and_overflow`
  Covers in-place `ColumnBuffer` reuse across 75 full/partial batches (`values.as_ptr()` and `capacity()` unchanged), mixed `NULL`/non-`NULL` `ValidityBuilder::view()` accumulation parity against the scalar reference, invariant `QueryMemoryLedger` reservation and `blocking_state_bytes()`, and `"BIGINT SUM overflow"` error + lease release after buffer reuse.
