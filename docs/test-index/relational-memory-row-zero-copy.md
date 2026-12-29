# Relational Memory Row Zero-Copy Regression Tests

Owner: `row_runtime::tests::memory_row_zero_copy_preserves_projection_isolation_overflow_methods_and_evidence` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- row_runtime::tests::`

- `row_runtime::tests::memory_row_zero_copy_preserves_projection_isolation_overflow_methods_and_evidence`
  Covers unprojected-column isolation across `Prefix`, `Sorted`, and `Unsorted` field sets on both `RelationalReadRow` and `RelationalReadRowRef`, byte-accounting parity with `Projected`, out-of-bounds shape errors ahead of `Overflow` fallback, `Overflow` hydration fallback across point reads and `visit_all_ref`, `visit_all_ref` evidence invariants (`rows_visited`/`owned_rows_visited`/`borrowed_rows_visited`), and `with_vector_distance`/`into_relational_row` parity on `Memory`.
