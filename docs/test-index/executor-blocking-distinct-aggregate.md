# Blocking Distinct and Aggregate Inline Storage (#2341)

Owner: `crates/executor/src/blocking/aggregate.rs`, `crates/executor/src/blocking/distinct/output_tests.rs`
Lane: `//:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib blocking::aggregate::tests::buffered_groups_inline_single_key_and_single_input_account_accurately && cargo test --locked -p hawdb-executor --lib blocking::distinct::output_tests::ordered_distinct_`

## Purpose & Failure Modes

Covers the `#2341` blocking-operator allocation reductions that stay independent from `graph-query-streaming-memory.md`:

- **Single-column `GroupKey` and single-item `GroupInputs` inlining (`AggregateExec`)**: `buffered_groups_inline_single_key_and_single_input_account_accurately` verifies that `BufferedGroups` hashes and looks up `GroupKey::Single` without materializing a `Vec<GroupKeyValue>`, separates inline `GroupKey::Single` heap extras (`buffered_key_bytes`) from materialized spill footprint (`spill_key_bytes`) without double-charging `HashGroups::array_bytes`, verifies that `GroupInputs::One` accounts only extra heap bytes beyond `size_of::<BufferedGroupRow>()` while preserving exact `spill_payload_bytes()`, and verifies that `GroupKey::Many` / `GroupInputs::Many` match the multi-element path.
- **Ordered distinct graph-slot identity with `Arc<str>` keys (`DistinctExec`)**: `ordered_distinct_distinguishes_graph_slots_by_entity_identity` and `ordered_distinct_accounts_for_retained_long_slot_names_across_output_flush` verify entity-identity deduplication across node and relationship slots while retaining `Arc<str>` slot keys without heap `String` copies, charging retained slot alias bytes (`name.len()`) across 1-row output flushes under tight blocking caps, and releasing all ledger bytes (`used_bytes == 0`) while preserving the drop-before-charge tight-budget invariant for `last_values`.

## Scope

- Default-feature and `--no-default-features` unit tests in `hawdb-executor`.
- No new CI lane, profile, timeout, or Cargo feature required.
