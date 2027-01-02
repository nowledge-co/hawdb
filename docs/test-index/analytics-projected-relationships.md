# Projected relationship scans with stack permits for graph analytics (#2341/#1615/#2163)

Owner: `store::graph_read::relationship_scan_tests::visit_projected_relationships_with_permit_projects_resident_and_ooc` (hawdb-storage), `analytics::tests::collect_projected_relationship_properties_tracks_nested_predicates` (hawdb-executor)
Lane: `//crates/storage:hawdb_storage_tests`, `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- visit_projected_relationships_with_permit && cargo test --locked -p hawdb-executor --lib -- analytics::tests`

## Covered invariants

- `GraphStore::visit_projected_relationships_with_permit` projects only `required_properties` across both resident/delta records and OOC `canonical_base` segments (using `scan_projected_relationship_inputs_control` + `decode_projected`), yields empty `BTreeMap`s with zero property-map allocation when `required_properties` is empty, respects tombstones and `rel_type` filters, holds concrete stack permit `P` live across the consumer callback, and refuses insufficient permits.
- `GraphExecutionProjectionSource` uses `visit_projected_nodes_with_lease` and `visit_projected_relationships_with_lease` with `admit_graph_read_lease`, eliminating boxed `GraphReadAllocation` permits on both node and relationship projection passes while collecting all nested `And`/`Or`/comparison/`IS [NOT] NULL` relationship predicate properties.
