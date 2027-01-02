# Projected relationship scan stack-owned lease (#2341/#1615)

Owner: `executor::store_adapter::node_lease_tests::storage_adapter_projected_relationships_with_lease_holds_charge_and_enforces_limits` (hawdb)
Lane: `//:hawdb_unit_tests`
Replay: `cargo test --locked -p hawdb --lib -- executor::store_adapter::node_lease_tests::storage_adapter_projected_relationships_with_lease_holds_charge_and_enforces_limits`

Protects `GraphStore::visit_ordered_projected_relationships_with_permit`,
`GraphExecutionRead::visit_ordered_projected_relationships_with_lease`, and the
`visit_one_hop_relationship_records` projected fast path (keeping each per-edge
permit in a stack `ScopedNodeLease` on resident typed adjacency scans without
boxing `QueryGraphReadAllocation`).

Verifies exact projected-relationship charge stays live through consumer
callbacks on `Continue`, `Stop`, `Err`, and panic and releases to 0; admission
returning `None` stops before invoking the consumer; insufficient permits fail
closed; per-entry work limits are enforced on the resident fast path; and
untyped fallback preserves admission. No lane, profile, or persistent format
changes.
