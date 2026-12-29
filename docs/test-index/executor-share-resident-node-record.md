# Resident Shared `CowSegment<NodeRecord>` Scans

Owner: `crates/executor/src/scan.rs`
Lane: `//crates/executor:hawdb_executor_unit_tests`, `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib cow::node_map::tests:: && cargo test --locked -p hawdb-executor --lib binding::graph_slots::tests:: && cargo test --locked -p hawdb-executor --lib scan::tests::`

## Purpose & Failure Modes

Verifies that resident `NodeScanExec` and fully-projected `NodeProjectionScanExec`
paths share per-row `Arc`-backed `CowSegment<NodeRecord>` handles via
`SharedNodeRecord` and `SlotStorage::OneResident` without cloning record payloads
(`ref #2341`, `ref #1615`):

- `cow::node_map::tests::shared_node_record_detaches_on_cow_mutation_and_preserves_old_value` (`//crates/storage:hawdb_storage_tests`):
  - `CowNodeMap::get_shared_node` returns handles pointing at the live snapshot `NodeRecord` without cloning.
  - Mutating that row via `get_mut` triggers `Arc::make_mut` copy-on-write detach while preserving the old handle's properties and sibling rows untouched.
- `binding::graph_slots::tests::one_resident_preserves_zero_clone_and_cow_semantics` (`//crates/executor:hawdb_executor_unit_tests`):
  - `GraphSlots::singleton_resident` preserves pointer identity across `extend_shared` (`PairInline`) and `retain_keys`, refuses external unwrap in `try_unwrap`, and leaves external handles untouched on `insert`, `remove`, `discard`, and `into_iter`.
- `scan::tests::resident_shared_projection_scan_isolates_unprojected_properties_and_enforces_budget` (`//crates/executor:hawdb_executor_unit_tests`):
  - Nodes whose properties are all covered by `required_properties` share the snapshot `NodeRecord` pointer directly.
  - Nodes with any unprojected property fall back to `project_node_record_ref` and never expose unprojected properties.
  - Tight `QueryMemoryLedger` budgets fail closed and release `used_bytes` cleanly back to `0`.

## Scope

- Default-feature unit tests in `hawdb-storage` and `hawdb-executor`.
