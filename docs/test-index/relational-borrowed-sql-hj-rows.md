# Borrowed resident rows across SQL hash join build and probe (#2163)

Owner: `row_runtime::tests::visit_source_borrows_resident_rows_with_exact_parity_and_hydrates_overflow` (hawdb-relational); `query::join_hash::in_memory_tests::in_memory_hash_join_matches_spilled_hash_join_for_inner_and_left_joins` (hawdb-relational); `query::join_hash::in_memory_tests::borrowed_probe_key_matches_owned_hash_composite_null_cross_domain_collision_and_errors` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- row_runtime::tests::visit_source_borrows_resident_rows_with_exact_parity_and_hydrates_overflow` and `cargo test --locked -p hawdb-relational --lib -- query::join_hash::in_memory_tests`

Protects zero-allocation borrowed resident row propagation (`RelationalRowSource<'a>`,
`RelationalRowRuntime::visit_all_source`, and
`RelationalRowRuntime::visit_primary_key_range_source`) through `Binding<'a>`
across SQL hash join build and probe sides.

Verifies:
- Resident non-overflow rows scanned through `visit_all_source` and
  `visit_primary_key_range_source` use `RelationalRowSource::BorrowedMemory`
  without per-row `Arc::new`, `key.clone()`, or `row.clone()`, while overflow
  rows fall back to hydrated `Owned(Projected)` rows.
- Exact parity of `primary_key()`, `value()`, `as_ref().value()`, unprojected
  field errors, `estimated_memory_bytes()`, `resident_bytes()`, and
  `into_owned()` against materialized `RelationalProjectedRow`.
- Early-stop (`Ok(false)`) handling on `visit_primary_key_range_source`.
- End-to-end INNER/LEFT join, composite keys, cross-domain decimal/int, NULL
  keys, LIMIT early-stop, and forced spill parity under `hawdb-relational`
  `in_memory_tests`.
No lane, profile, or persistent format changes.
