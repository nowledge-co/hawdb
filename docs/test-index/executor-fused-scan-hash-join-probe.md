# Fused Resident Node Scan → `GraphMatchExec` Hash Join Probe

Owner: `crates/executor/src/graph_match/hash_join.rs`
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib batch::tests::streaming_memory::fused_scan_hash_join_probe`

## Purpose & Failure Modes

Verifies that fusing a resident `SeqNodeScan` / `NodeProjectionScanExec`
(`items: []`, `predicate: None`, `access: LabelScan`) directly into an
in-memory, non-optional, `probe_conjuncts == 0` `GraphMatchExec` hash join probe
eliminates probe `Binding` and `NodeRecord` clones while preserving exact
semantics (`ref #2341`, `ref #1615`):

- `batch::tests::streaming_memory::fused_scan_hash_join_probe_matches_unfused_with_residual_and_budget`:
  - Matches the unfused path row-for-row across hit and miss probe rows, both without and with a residual predicate evaluated on joined rows.
  - Emits `ScanPruningReport` and `borrowed_node_projection_rows` on the fused path while keeping `QueryMemoryLedger` `used_bytes == 0` after completion.
  - Fails closed under a tight `QueryMemoryLedger` budget and releases `used_bytes` cleanly back to `0`.

## Scope

- Default-feature unit tests in `hawdb-executor`.
