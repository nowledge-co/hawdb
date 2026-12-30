# Relational Compact `RelationalSortRecord` Regression Tests (`ref #2341`)

Owner: `crates/relational/src/locator.rs` (`locator::tests`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- locator::tests::compact_sort_record_size_accounting_roundtrip_and_spill_parity`

- `locator::tests::compact_sort_record_size_accounting_roundtrip_and_spill_parity`
  Locks 64-bit `RelationalSortRecord` size (`24 B`), verifies exact `estimated_memory_bytes_for_build == memory_bytes()`, `compare_borrowed == compare`, `encode`/`decode` round-trip, and `into_locator()` parity across `InlineScalar` (1-key, 2-key aliased PK, `-0.0`/`+0.0`), `SingleTableFlat` (`pk_alias_tail = 0, 1, 2` including `TEXT` and composite keys), and `MultiTable` fallback.
- `query::projection::tests::order_by_limit_lazy_spills_multi_run_with_exact_results`
  Tightened `blocking_operator_bytes` from `2048` to `384` so compact `24 B` `InlineScalar` sort records still exercise multi-run spilling end-to-end while clearing the `272 B` input-row admission check.
