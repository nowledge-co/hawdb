# Reusable EntryKey and Value buffers in property projection merge and build (ref #2161, #2163)

Owner: hawdb_storage::property_projection::tests
Lane: `//crates/storage:hawdb_storage_tests` (existing required storage lane)
Replay: `cargo test --locked -p hawdb-storage --lib property_projection::tests::entry_key_and_value_reuse_preserves_dedup_and_artifact_bytes`

Verifies that:
- `merged_iter` reuses `previous.property` and `previous.value` buffers via
  `clone_entry_key_into` / `clone_value_into` across consecutive distinct
  `EntryKey`s (covering `Value::String`, `Value::Binary`, `Value::List`, and
  scalar variants, plus duplicate suppression and variant switches).
- `ProjectionArtifactBuilder::push_borrowed` reuses `block.max_key` buffers via
  `clone_value_into` instead of `Value::clone_from` (which falls back to
  `*self = source.clone()` under `#[derive(Clone)]`), producing byte-identical
  artifacts with bounded buffer allocations.
