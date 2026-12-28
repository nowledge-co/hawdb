# Blocking Distinct and Aggregate Inline Storage (#2341)

Owner: `crates/executor/src/blocking/aggregate.rs`, `crates/executor/src/blocking/distinct/output_tests.rs`
Lane: `//:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib blocking::aggregate::tests::buffered_groups_inline_single_key_and_single_input_account_accurately && cargo test --locked -p hawdb-executor --lib blocking::distinct::output_tests::ordered_distinct_distinguishes_graph_slots_by_entity_identity`

## Purpose & Failure Modes

Covers the `#2341` blocking-operator allocation reductions that stay independent from `graph-query-streaming-memory.md`:

- **Single-column `GroupKey` and single-item `GroupInputs` inlining (`AggregateExec`)**: `buffered_groups_inline_single_key_and_single_input_account_accurately` verifies that `BufferedGroups` hashes and looks up `GroupKey::Single` without materializing a `Vec<GroupKeyValue>`, that `GroupInputs::One` accounts only extra heap bytes beyond `size_of::<BufferedGroupRow>()` while preserving exact `spill_payload_bytes()`, and that `GroupInputs::Many` matches the multi-input path.
- **Ordered distinct graph-slot identity with `Arc<str>` keys (`DistinctExec`)**: `ordered_distinct_distinguishes_graph_slots_by_entity_identity` verifies entity-identity deduplication across node and relationship slots while retaining `Arc<str>` slot keys without heap `String` copies and releasing all ledger bytes (`used_bytes == 0`) while preserving the drop-before-charge tight-budget invariant for `last_values`.

## Scope

- Default-feature and `--no-default-features` unit tests in `hawdb-executor`.
- No new CI lane, profile, timeout, or Cargo feature required.
