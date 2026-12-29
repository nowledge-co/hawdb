# Fused Terminal `DistinctExec` + `ProjectExec` Owned-Compact Delivery (`ref #2341`, `ref #1615`)

Owner: `crates/executor/src/blocking/distinct.rs` (`blocking::distinct::output_tests::fused_distinct_project_owned_compact_preserves_order_accounting_and_spill`)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- blocking::distinct::output_tests::fused_distinct_project_owned_compact_preserves_order_accounting_and_spill`

Protects `QueryRowsBuilder::push_budgeted_compact_row`,
`QueryOutputAccumulator::emit_owned_projected`, `DistinctOutputRow`, and
`try_stream_distinct_project_compact_rows` (wired via
`crates/executor/src/batch/blocking.rs`, `crates/executor/src/batch.rs`, and
`src/executor/entrypoint.rs`), which move owned compact `Vec<Value>` rows
(including `Value::Map` nodes/relationships and `String`s) straight into
`QueryRows` without deep-cloning them across `emit_borrowed`.

Verifies:
- Non-alphabetical projection order (`"z_tag"` before `"a_node"`) evaluates
  left-to-right and maps into ascending sorted compact columns (`a_node`,
  `z_tag`) with `used_bytes == retained_memory_bytes()`.
- `QueryOutputAccumulator::emit_owned_projected` supports retained owned
  results and incremental borrowed consumers (`ProjectedRowRef::get` binary
  search on sorted columns) with zero leaked bytes.
- `LIMIT 0` and duplicate output column names fall back cleanly (`None`).
- Forced spill falls back to `DistinctOutputRow::Map` and preserves exact row
  count.
- `batch/blocking.rs` records `observer.record_pipeline_batch_shape(1, payload_bytes)`
  for every emitted row.
