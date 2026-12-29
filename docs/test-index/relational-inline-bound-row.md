# Relational Inline BoundRow Regression Tests

Owner: `crates/relational/src/query.rs` (`query::tests`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- query::tests::inline_bound_row`

- `query::tests::inline_bound_row_bindings_preserve_overflow_order_accounting_and_three_way_joins`
  Covers 0/1/2/3/4 binding inline-to-heap overflow boundaries, `ExactSizeIterator` and `into_iter` ordering, `reverse`/`pop`, `bound_row_resident_bytes` symmetry (no double-counting inline slots, charging `extra_capacity()` on heap spill), and 3-table `INNER JOIN` / `LEFT JOIN` binding order and null extension.
