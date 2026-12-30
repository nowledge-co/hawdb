# Relational Batched Index Join Borrowed Probe Key Regression Tests

Owner: `crates/relational/src/query/join_index.rs` (`query::join_index::tests`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- query::join_index::tests::`

- `query::join_index::tests::batched_index_join_deduplicates_pk_and_secondary_keys_with_nulls_and_tight_flushes`
  Covers primary-key and secondary-index batched index nested-loop joins with duplicate probe keys, `NULL` keys (`INNER` skip and `LEFT` null extension), sorted `BTreeSet` secondary-index deduplication, tight `batch_rows` / `batch_payload_bytes` multi-flush retry paths, and oversized-row fail-closed budget enforcement.
- `query::join_index::tests::batched_index_join_borrowed_key_handles_composite_decimal_bigint_and_neg_zero`
  Covers 2-column and 3-column composite probe keys, `Decimal` <-> `BigInt` cross-domain coercion (including fractional `Decimal` returning `Ok(None)`), bit-exact `-0.0` vs `+0.0` `f64::total_cmp` key ordering, and exact error string parity with `access::bound_join_key`.
