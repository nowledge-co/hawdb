# Inline/cached MemoryFieldSet and borrowed point lookups in access paths (#2341)

Owner: `row_runtime::memory_field_set_tests::compact_memory_field_set_preserves_size_bounds_and_variant_equivalence` (hawdb-relational); `row_runtime::memory_field_set_tests::read_point_source_borrows_caches_mapped_fields_and_falls_back_on_overflow` (hawdb-relational); `query::access::partial_index_tests::visit_base_entries_uses_borrowed_lookups_and_reuses_batch_key_slots` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests` (existing required crate unit lane)
Replay: `cargo test --locked -p hawdb-relational --lib -- memory_field_set_tests visit_base_entries_uses_borrowed_lookups_and_reuses_batch_key_slots`

Protects the `<= 16 B` inline `MemoryFieldSet::Bitmask` representation,
per-`(table, kind)` `Arc<MappedMemoryFields>` caching, `RelationalRowRuntime::read_point_source`,
and borrowed `PrimaryKey`/`PrimaryKeyIn`/`Index`/`IndexIn` lookups with pooled
`batch_pks` buffer reuse in `crates/relational/src/query/access.rs`:

- `compact_memory_field_set_preserves_size_bounds_and_variant_equivalence`
  checks size bounds (`<= 16 B` / `<= 32 B`), `Bitmask` selection for strictly
  ascending ordinals `< 64` (including boundary `63` vs `64`), `MemoryFieldRef`
  parity, ordinal ordering, and `is_exact_prefix`.
- `read_point_source_borrows_caches_mapped_fields_and_falls_back_on_overflow`
  verifies `read_point_source` returns `BorrowedMemory` with inline `Bitmask`
  and `resident_bytes()` parity, falls back to `Owned` for overflow rows, leaves
  `rows_visited` unchanged for missing keys, shares one cached
  `Arc<MappedMemoryFields>` per `(table, kind)` for unsorted projections, and
  enforces `max_rows` admission rejection.
- `visit_base_entries_uses_borrowed_lookups_and_reuses_batch_key_slots` verifies
  borrowed delivery and exact row ordering across `PrimaryKey` (including
  overflow fallback), `PrimaryKeyIn` (`> 64` keys with duplicates and a missing
  key), `IndexIn` (3 batches of `64` exercising `batch_pks` slot reuse), and
  `Index` range scans.
