# Fused resident node-scan to grouped aggregate (#2341/#1615)

Owner: `blocking::aggregate::identity_tests::fused_resident_node_scan_aggregate_matches_source_and_accounts_memory` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- blocking::aggregate::identity_tests`

Protects the fused resident `SeqNodeScan` / `NodeProjectionScanExec` ->
`stream_grouped_aggregate_batches` fast path and
`KeyMemory::group_by_borrowed_node`.

Verifies:
- Output parity against the unfused `BindingBatchSource` path across
  `COUNT(DISTINCT p.tag)`, `NULL`/missing properties, `id(p)`, and literal
  inputs, including duplicate-hit avoidance without cloning `Value::String`.
- Exact `QueryMemoryLedger` settlement (`used_bytes == 0`) on normal
  completion, tight-budget spill, and cancelled `RuntimeTaskContext` (returning
  `HawDBError::RuntimeTaskStopped`), plus exact `ScanPruningReport` and
  `QueryExecutionObserver` `operator_cardinality` (`actual_rows`) emission.
- Contract guards: falls back to `source.execute` when `NodeProjectionScanExec`
  omits a referenced property from `required_properties` or when a custom
  `BindingBatchSource` leaves `allows_fused_resident_node_scan()` at `false`.
No lane, profile, or persistent format changes.
