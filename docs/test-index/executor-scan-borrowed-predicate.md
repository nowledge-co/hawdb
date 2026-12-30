# Resident Shared Node Scans with Projected-Only Predicates and Expressions

Owner: `crates/executor/src/scan.rs`
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib scan::tests::`

## Purpose & Failure Modes

Verifies that `stream_node_projection_scan_batches_filtered` reuses immutable
`SharedNodeRecord` handles via `node_binding_resident` for predicated whole-node
scans and non-simple projected-item scans only when both the predicate and all
projection expressions are allow-listed to read exclusively projected fields of
the scan variable (`ref #2341`, `ref #1615`, `ref #2163`):

- `scan::tests::resident_shared_predicate_whole_node_filters_before_projecting_and_isolates_properties` (`//crates/executor:hawdb_executor_unit_tests`):
  - Matching all-projected rows keep exact snapshot `NodeRecord` pointer identity while strict-subset rows fall back to `project_node_record_ref` only after passing the predicate, never exposing unprojected properties.
  - Non-pushable predicates referencing an unprojected property (`ExpressionEq` on `p.secret`) decline `resident_shared_scan` and fall back to `resident_scan`, so `prepared_spec_predicate` observes only projected properties (`0` rows match instead of leaking `n2`).
- `scan::tests::resident_shared_projected_items_with_predicate_and_post_filter` (`//crates/executor:hawdb_executor_unit_tests`):
  - Non-simple `CASE` projections with a scan predicate execute directly against `shared_nodes` (with empty `nodes`), preserve `post_filter` semantics on projected rows, leak no unprojected properties, and return `used_bytes` to `0`.
- `scan::tests::projected_field_allow_list_rejects_unprojected_and_whole_node_expressions` (`//crates/executor:hawdb_executor_unit_tests`):
  - `expr_reads_only_projected_node_fields` and `predicate_reads_only_projected_node_fields` accept projected fields and safe nested compositions while rejecting unprojected properties, other variables, `Variable` (including nested inside `List`/`PropertyAccess`), and relationship-existence predicates.
  - Nested `List([Variable("p")])` falls back to `resident_scan` without leaking unprojected properties and releases `used_bytes` back to `0`.

## Scope

- Default-feature unit tests in `hawdb-executor`.
