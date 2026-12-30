# Probe grouped aggregate with borrowed `GroupKey` (#2341, #1615)

Owner: `expression::key::tests::borrowed_group_key_matches_owned_hash_and_eq_across_all_value_kinds` (hawdb-executor); `expression::key::tests::borrowed_group_key_matches_missing_column_variable_and_optional_null_id_semantics` (hawdb-executor); `blocking::aggregate::tests::borrowed_group_key_probe_handles_cross_type_numeric_null_signed_zero_composite_and_spill` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- borrowed_group_key`

Protects zero-clone borrowed group-key probing in `stream_grouped_aggregate_batches`
(both the fused resident node-scan path and the non-fused `BindingBatchSource`
path for simple `Variable`/`Column`/`Property`/`Id`/`Literal` keys).

Verifies:
- Bit-exact `Hash` and `Eq` parity between `BorrowedGroupKey` (`Inline` 0..=4
  and `Heap` 5+ columns) and owned `GroupKey` across `Null`, `Bool`, `Int`,
  `Float` (`-0.0`, `+0.0`, `NaN`), `Decimal`, `String`, `Binary`, `List`, and
  `Map`, preserving exact cross-type non-equivalence.
- Existing-group hits skip owned `GroupKey` materialization and
  `QueryMemoryLease` reserve/release while preserving exact `COUNT(DISTINCT)`
  results, mid-stream spill re-materialization on existing-group hits, and
  `used_bytes == 0` ledger cleanup.
No lane, profile, or persistent format changes.
