# Avoid `BTreeMap::from_iter` staging `Vec`s in resident scan and projection paths

Owner: `scan::tests::resident_projection_scan_projects_selected_properties_and_refunds`, `expression::projection::tests::own_projection_values_preserves_all_entries_and_releases_lease`, `expression::projection::tests::small_projection_matches_general_values_and_refunds` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests` (existing executor unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- scan::tests::resident_projection_scan_projects_selected_properties_and_refunds`; `cargo test --locked -p hawdb-executor --lib -- expression::projection::tests::`

`stream_node_projection_scan_batches_filtered` (`crates/executor/src/scan.rs`)
previously collected selected resident node properties via
`required_properties.iter().filter_map(...).collect()` into a `BTreeMap`, and
`own_projection_values` / `SmallBorrowedProjection::{push, push_filtered}`
(`crates/executor/src/expression/projection.rs`) likewise called `.collect()`
into `BTreeMap<String, Value>`. In Rust's standard library, `BTreeMap::from_iter`
stages entries through a temporary `Vec<(K, V)>` on every row — an anti-pattern
explicitly called out in `crates/core/src/ids.rs` (`hawdb#2341`).

`stream_node_projection_scan_batches_filtered` now reuses
`hawdb_core::ids::project_node_record_ref`, and `own_projection_values` plus
`SmallBorrowedProjection::{push, push_filtered}` insert directly into
`BTreeMap::new()`. All read-permit and query-ledger lease lifetimes are
unchanged. The regressions verify:
1. Resident projection scans with single and multiple required properties,
   missing optional properties, excluded unrequested properties, labels, and
   scan predicates emit identical projected `NodeRecord` bindings and refund
   all ledger bytes after consumption.
2. `own_projection_values` and `SmallBorrowedProjection::{push, push_filtered}`
   preserve exact key/value maps for empty, single, multi-column, and nested
   values while releasing preparation leases on return.

No lane, profile, or persistent format changes.
