# Structure-of-arrays flat group buffer for multi-aggregate execution (#2341)

Owner: `blocking::aggregate::tests::flat_group_entry_multi_agg_accounts_growth_spill_and_zero_ledger_leak` (hawdb-executor); `blocking::aggregate::tests::buffered_groups_inline_single_key_and_single_input_account_accurately` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests` (existing required crate unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- blocking::aggregate::tests`

Protects `FlatGroupEntry` / `FlatBufferedGroups` and query-scoped
`scratch_inputs` reuse for non-distinct multi-aggregate queries
(`items.len() >= 2 && !can_dedup_distinct`) in
`crates/executor/src/blocking/aggregate.rs` without inflating `GroupInputs`,
`BufferedGroupRow`, or `BufferedGroupEntry`, and leaving single-aggregate and
`DISTINCT` paths unchanged:

- `flat_group_entry_multi_agg_accounts_growth_spill_and_zero_ledger_leak`
  checks 64-bit size bounds (`GroupInputs <= 40 B`, `BufferedGroupRow <= 48 B`,
  `FlatGroupEntry <= 48 B`), verifies `scratch` capacity reuse across `append`,
  checks atomic refusal without mutating buffers when `OperatorMemoryTracker`
  rejects growth, and runs an end-to-end 3-aggregate (`COLLECT`/`COUNT`/`SUM`)
  query both in memory and under forced `2048 B` multi-run spill asserting exact
  per-group ordering, sums, and zero leaked `QueryMemoryLedger` bytes.
- `buffered_groups_inline_single_key_and_single_input_account_accurately`
  continues to verify the untouched single-aggregate inline buffer contract.
