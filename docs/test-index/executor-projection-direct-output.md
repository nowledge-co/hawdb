# Direct Terminal `ProjectExec` Output Streaming (`ref #2341`, `ref #1615`)

Owner: `crates/executor/src/transform.rs` (`transform::inline_projected_values_tests::terminal_projection_output_streams_projected_rows_and_preserves_limits_and_errors`)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- transform::inline_projected_values_tests::terminal_projection_output_streams_projected_rows_and_preserves_limits_and_errors`

Protects `try_stream_projection_output_rows` (wired via
`crates/executor/src/batch/transforms.rs`, `crates/executor/src/batch.rs`, and
`src/executor/entrypoint.rs`), which streams unique non-variable terminal
`ProjectExec` rows directly to `QueryOutputAccumulator::emit_borrowed` via
stack-backed `InlineProjectedValues` and `RowRef::Projected`, skipping per-row
`BTreeMap<String, Value>` and column-name `String::clone()` allocations.

Verifies:
- Emits `RowRef::Projected` (never `RowRef::Map`) with exact column order,
  values, `ExecutionObserver` `start`/`output` counts, and zero leaked memory.
- Honors `ExecutionLimit` early-stop (`1 + 1` detection row) and exact observer
  output counts.
- Falls back (`None`) without firing `record_operator_start` for `LIMIT 0`
  (`output_rows == Some(0)`), empty projections, duplicate output column names,
  and `ProjectionExpression::Variable` items.
- Fails closed on rows exceeding `batch_payload_bytes`, propagates consumer
  errors cleanly, and releases all `QueryMemoryLedger` leases back to `0`.
No lane, profile, or persistent format changes.
