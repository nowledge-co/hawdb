# Out-of-core resident property and composite index probes (#2202)

Owner: hawdb_storage::store::graph_read::resident_index_probe_tests
Lane: `//crates/storage:hawdb_storage_tests` (existing required storage lane)
Replay: `cargo test --locked -p hawdb-storage --lib resident_index_probe_tests`

Verifies that out-of-core property equality, composite equality, and full-key
composite range scans probe the maintained resident `property_index` and
`composite_property_index` instead of scanning `self.nodes.values()`, while
preserving exact parity against a full `visit_nodes_owned` reference across
checkpointed canonical records, materialized overlay mutations, canonical and
delta tombstones, duplicate `IN` values, mixed `Int`/`Float`/`Decimal` numeric
bounds (including `-0.0`, `+/-inf`, and `+/-NaN` under `total_cmp`), string
range bounds, early `GraphScanControl::Stop`, and single-lookup full-record
`ProjectionAdmission::canonical_selection(..., None)` admission.
