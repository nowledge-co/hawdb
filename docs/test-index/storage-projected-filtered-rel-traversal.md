# Projected relationship properties in filtered ordered traversal (#2341)

Owner: `store::graph_read::visit_projected_properties_tests::visit_filtered_ordered_relationships_projected_projects_only_required_and_checks_permits` (hawdb-storage); `store::graph_read::visit_projected_properties_tests::visit_ordered_projected_relationships_filtered_holds_permit_and_skips_rejected` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests` (existing required crate unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- visit_projected_properties_tests`

Protects `GraphStore::visit_filtered_ordered_relationships_projected_with_allocation`,
its `GraphExecutionRead` forwarding through `src/executor/store_adapter.rs`, and
its wiring in `crates/executor/src/traversal.rs` without changing existing
unprojected `visit_filtered_ordered_relationships_with_allocation` signatures
or semantics:

- `visit_filtered_ordered_relationships_projected_projects_only_required_and_checks_permits`
  verifies that filtering on a non-projected property (`w`) still evaluates
  against the borrowed resident `&RelRecord`, empty and partial projections keep
  only requested properties while charging strictly smaller projected permits
  than the unprojected path, permits stay live across the consumer and release
  on return, admission denial stops cleanly with `GraphScanControl::Stop`, and
  a pre-cancelled `RuntimeTaskContext` fails with `HawDBError::RuntimeTaskStopped`.
- `visit_ordered_projected_relationships_filtered_holds_permit_and_skips_rejected`
  continues to guard the unindexed permit-held projected traversal path.
