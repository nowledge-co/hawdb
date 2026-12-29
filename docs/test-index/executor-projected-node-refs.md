# Borrowed projected node scan refs with live stack permits (#1615)

Owner: `store::graph_read::admission::work_tests::visit_projected_node_refs_with_permit_borrows_and_preserves_permit_lifecycle` (hawdb-storage); `store::lease_tests::visit_projected_node_refs_with_lease_fallback_holds_permit_through_consumer` (hawdb-executor)
Lane: `//crates/storage:hawdb_storage_unit_tests`; `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- store::graph_read::admission::work_tests::visit_projected_node_refs_with_permit_borrows_and_preserves_permit_lifecycle`; `cargo test --locked -p hawdb-executor --lib -- store::lease_tests::visit_projected_node_refs_with_lease_fallback_holds_permit_through_consumer`

Protects `GraphStore::visit_projected_node_refs_with_permit`,
`GraphExecutionRead::visit_projected_node_refs_with_lease`, and the
`ProjectedNodeRef` borrowed/owned contract introduced for #1615 so `graph_match`
label scans filter resident nodes before cloning labels, property maps, or
property key strings.

Verifies exact parity with `visit_projected_nodes_with_permit`, that resident
hits yield `ProjectedNodeRef::Borrowed`, that admission permits stay live
across the entire consumer callback and drop immediately on `Continue`, `Stop`,
and `Err`, that `Ok(None)` stops without invoking the consumer, that
insufficient permits and caller errors propagate cleanly, that work limits are
enforced without extra payload admission, and that fallback readers preserve
per-record boxed ownership with `ProjectedNodeRef::Owned`. No lane, profile, or
persistent format changes.
