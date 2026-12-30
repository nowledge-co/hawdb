# One-hop relationship scan stack-owned lease (#2341/#1615/#2163)

Owner: `executor::store_adapter::node_lease_tests::storage_adapter_one_hop_relationships_with_lease_preserves_charges_reports_and_limits` (hawdb)
Lane: `//:hawdb_unit_tests`
Replay: `cargo test --locked -p hawdb --lib -- executor::store_adapter::node_lease_tests::storage_adapter_one_hop_relationships_with_lease_preserves_charges_reports_and_limits`

Protects `GraphStore::visit_ordered_adjacent_relationships_with_permit`,
`GraphStore::visit_filtered_ordered_relationships_with_permit`,
`GraphStore::prune_resident_relationships_with_permit`,
`AdjacencyReadMemory::admit_retained_scoped_node_lease`,
`GraphExecutionRead::visit_ordered_adjacent_relationships_with_lease`,
`GraphExecutionRead::visit_filtered_ordered_relationships_with_lease`, and all
four branches in `visit_one_hop_relationships_selected`.

Related unit tests:
- `hawdb-storage`: `store::graph_read::visit_projected_properties_tests::visit_one_hop_relationships_with_permit_covers_all_resident_paths_and_limits`
- `hawdb-executor`: `store::lease_tests::admit_retained_scoped_node_lease_charges_retained_account_and_enforces_budget`
- `hawdb-executor`: `store::lease_tests::default_with_lease_fallback_preserves_retained_state_and_rejects_query_retain`

Verifies that unfiltered, filtered+projected (index-pruned and fallback), and
filtered+unprojected resident typed adjacency reads keep probe, key, retained
candidate-set, and per-relationship permits on the stack without boxing
`QueryGraphReadAllocation`; preserves `ScanPruningReport`, early `Stop`,
cancellation checkpoints, retained `BlockingState` accounting, and budget
refusal boundaries with zero leaked ledger bytes; and routes canonical/untyped
fallbacks through `memory.admit_node` while failing closed on
`ScopedNodeLease::retain_state()` for `Query(_)` permits. No lane, profile, or
persistent format changes.
