# Partial Aggregate Borrowed GroupKey Probe (#2341)

Owner: `crates/executor/src/blocking/aggregate/partial.rs::tests::borrowed_key_payload_bytes_matches_owned_key`; `crates/executor/src/blocking/aggregate/partial.rs::tests::borrowed_partial_aggregate_handles_fixed_minmax_and_spill_with_zero_ledger_leak`
Lane: `//crates/executor:all`
Replay: `cargo test -p hawdb-executor --lib blocking::aggregate`

Covers borrowed grouping key byte accounting parity (`Empty`, `Value::Int`, `Value::String`, `BorrowedGroupKeyValue::Int`, and multi-column keys), fixed-size (`COUNT`/`SUM`) and variable-size (`MIN`/`MAX` string growth/shrink) borrowed-key hits, post-spill `materialize_borrowed_group_key` parity against an unlimited-budget reference, and zero `QueryMemoryLedger` residual bytes on completion.
