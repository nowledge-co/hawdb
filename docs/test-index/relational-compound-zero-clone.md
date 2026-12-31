# Zero-clone set operations and flat QueryRowsBuilder in compound.rs (#2341, #1615, #2163)

Owner: `query::compound::compound_zero_clone_tests::set_values_deduplicates_and_preserves_first_seen_order`, `query::compound::compound_zero_clone_tests::rows_from_values_preserves_schema_and_width_error`, `query::compound::compound_zero_clone_tests::values_exec_enforces_output_row_payload_and_memory_limits` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- compound`

Protects the row-allocation reductions in `crates/relational/src/query/compound.rs`:
- `rows_from_values`: writes positional `Vec<Vec<Value>>` directly into
  `QueryRowsBuilder::with_schema` + `push_values`, eliminating per-row `Row`
  (`BTreeMap`) construction and column-name `String::clone()`.
- `execute_values` (`VALUES`): starts `QueryRowsBuilder` with `0` initial
  capacity and charges fixed row/cell storage (`size_of::<Row>() + width *
  size_of::<Value>() + column_names_bytes`) before allocating `row_values`, then
  charges each cell's logical payload before pushing while keeping
  `max_output_rows` / `max_output_payload_bytes` checks independent. Eliminates
  per-cell `format!("column{}")` and per-row `Row` maps without pre-allocating
  un-admitted matrices for wide all-`NULL` `VALUES`.
- `set_values`: reuses `left` in `UNION ALL`; uses `BTreeMap<Vec<Value>, usize>`
  + `ordered_keys` for `UNION` and `EXCEPT` (`0` `row.clone()`, first-seen
  order preserved); uses `right.remove(row)` for `INTERSECT` (drops the entire
  `emitted` `BTreeSet` and all `row.clone()` calls).

Verifies:
- First-seen ordering and deduplication for `UNION ALL`, `UNION`, `INTERSECT`,
  and `EXCEPT`.
- Schema preservation and byte-identical width-mismatch error text in
  `rows_from_values`.
- `max_output_rows`, `max_output_payload_bytes`, and `blocking_operator_bytes`
  enforcement in `VALUES`.
No lane, profile, or persistent format changes.
