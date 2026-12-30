# Relational Compact `MemoryFieldSet` Regression Tests (`ref #2163`)

Owner: `crates/relational/src/row_runtime.rs` (`row_runtime::memory_field_set_tests`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- row_runtime::memory_field_set_tests::compact_memory_field_set_preserves_size_bounds_and_variant_equivalence`

- `row_runtime::memory_field_set_tests::compact_memory_field_set_preserves_size_bounds_and_variant_equivalence`
  Locks 64-bit size bounds (`MemoryFieldSet <= 16 B`, `RelationalRowSource<'_> <= 32 B`, `Option<RelationalRowSource<'_>> <= 32 B`) and verifies exact `len()`, `is_exact_prefix()`, `iter_ordinals()` order, and `contains()` equivalence (including `ordinal > u16::MAX`) across `Prefix` and thin-`Arc` `Mapped` sorted/unsorted variants.
