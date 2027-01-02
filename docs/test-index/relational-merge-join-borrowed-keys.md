# Relational Merge Join Borrowed Keys Regression Tests

Owner: `crates/relational/src/query/join_merge.rs` (`query::join_merge::tests`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- query::join_merge::tests::`

- `query::join_merge::tests::merge_join_borrowed_keys_cover_dups_nulls_text_and_composite_keys`
  Covers single-column `INT` and `TEXT` merge joins (including duplicate-key cartesian order, `NULL` key skipping on both inputs, and variable-length `TEXT` buffer reuse), 2-column composite-key merge join with residual predicates, and `Decimal` <-> `BigInt` cross-domain coercion (integral match vs fractional skip).
- `query::join_merge::tests::merge_join_rejects_out_of_order_keys_on_both_sides`
  Covers exact key-order violation errors for unsorted right and left merge-join inputs without allocating per-row `RelationalKey` buffers.
