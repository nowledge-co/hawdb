# Fused resident node-scan to distinct (#2341/#1615)

Owner: `blocking::distinct::output_tests::fused_resident_node_scan_distinct_matches_source_and_guards_contract` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- blocking::distinct::output_tests`

Protects the fused resident `NodeProjectionScanExec` ->
`stream_distinct_batches_plan` fast path and `DistinctOperator::push_borrowed`.

Verifies:
- Output parity against the unfused `BindingBatchSource` path across unsorted
  output aliases, `NULL`/missing properties, `id(p)`, and literal projections,
  skipping `BTreeMap` and `String` key/value allocations on duplicate hits.
- Exact `QueryMemoryLedger` settlement (`used_bytes == 0`) on normal
  completion, tight-budget spill, `LIMIT` early stop, and cancelled
  `RuntimeTaskContext` (returning `HawDBError::RuntimeTaskStopped`), plus exact
  `ScanPruningReport`, `borrowed_node_projection_rows`, and
  `QueryExecutionObserver` `operator_cardinality` (`actual_rows`) emission on
  both non-empty and 0-row label scans.
- Contract guards: falls back to `source.execute` when `NodeProjectionScanExec`
  omits a referenced property from `required_properties`, when duplicate output
  aliases require suffixing, or when a custom `BindingBatchSource` leaves
  `allows_fused_resident_node_scan()` at `false`.
No lane, profile, or persistent format changes.
