# Fixed-slot coverage projection in row_runtime.rs::read_index_covered (#2341, #1615, #2163)

Owner: `row_runtime::index_covered_slot_tests::covered_slots_preserve_precedence_partial_projection_and_error_order` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- row_runtime::`

Protects the fixed-slot projection path in `RelationalRowRuntime::read_index_covered`
(`crates/relational/src/row_runtime.rs`):
- Replaces the per-row `BTreeMap<usize, RelationalValue>` with `CoveredSlotSink`,
  writing directly into a single `Vec<RelationalProjectedField>` with a `u64`
  occupancy bitmask for `<= 64` projected columns (and `Vec<Option<RelationalValue>>`
  for `> 64` columns).
- Skips cloning unprojected `index_columns` values, avoids cloning
  `primary_key` values when already populated, moves decoded `INCLUDE` values
  directly into output slots, and eliminates the secondary `.cloned()` pass.
- Preserves validation order for all `index_columns`, `included_columns`
  (payload tag, decode, `NOT NULL`, type check), and `primary_key` columns even
  when unprojected.

Verifies:
- Partial projection with `INCLUDE` columns and SQL `NULL` vs unset slots.
- Primary-key backfill does not overwrite existing index-column values.
- Error order for non-payload, `NOT NULL`, and invalid-type unprojected
  `INCLUDE` columns.
- Both `Inline` (`<= 64`) and `Heap` (`> 64`) sinks return the lowest missing
  field ordinal and preserve overwrite semantics.
No lane, profile, or persistent format changes.
