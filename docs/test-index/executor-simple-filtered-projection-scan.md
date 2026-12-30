# Zero-`Arc` simple predicate fast path in `stream_simple_node_projection_scan` (#2341/#1615/#2163)

Owner: `scan::tests::simple_filtered_projection_scan_preserves_filter_col_parity_and_controls` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- simple_filtered_projection_scan_`

## Covered invariants

- `stream_node_projection_scan_batches_filtered` routes simple single-variable property projections with an exact `PropertyFilter`-equivalent predicate into `stream_simple_node_projection_scan`, evaluating `node_matches_property_filter` directly on `&NodeRecord` instead of allocating `Arc<SlotStorage::OneResident>` per row via `node_binding_resident` / `GraphSlots::singleton_resident`.
- `predicate_matches_exact_property_filter` enforces exact three-valued Kleene parity with `evaluate_predicate_truth`: requires `variable == scan_variable` and `required_properties.contains(property)` (covering unreturned filter columns such as `WHERE a.x >= 0 RETURN a.y`), excludes `PropertyNotEq` (where `storage-contracts`'s `PropertyFilter::NotEq` treats stored `Value::Null != non-null` as `Some(true)`), excludes `Value::Null` literals in equality/inequality/range comparisons, excludes `Expression*`, `PropertyListContainsLower`, `ConstantBool`, relationship existence, and `PropertyIn` lists larger than 16 entries.
- Verifies exact row-by-row parity with the `PreparedPredicate` path across `NULL`, missing property, `NaN`, type mismatch, `NOT`, `IS NULL`, and `IN` with `NULL`; unprojected properties never leak; empty matches, `ExecutionLimit` (including `output_rows: Some(0)`), `BatchControl::Stop`, cancellation checkpoints, `observer` borrowed row counts, and zero leaked `QueryMemoryLedger` bytes.
