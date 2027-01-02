# Zero-clone visit_base and reusable PreviousDeltaKey in index recovery (ref #2161, #2163)

Owner: hawdb_storage::relational::index_shadow::recovery::tests
Lane: `//crates/storage:hawdb_storage_tests` (existing required storage lane)
Replay: `cargo test --locked -p hawdb-storage --lib relational::index_shadow::recovery::tests`

Verifies that:
- `RecoveryOrderedMerge::visit_base` eliminates `RelationalKey` deep clones by
  comparing borrowed references and popping matching `first_key_value()` /
  `last_key_value()` entries directly across `Forward`/`Backward` scans, empty
  `pending`, `Insert`/`Delete` overrides, early stop, and `max_rows` limits.
- `decode_delta_page` reuses `PreviousDeltaKey` (4 buffers + `initialized: bool`)
  for strict `(table, index, index_key, primary_key)` order checks, preserving
  empty-string/empty-key handling, duplicate/out-of-order rejection messages,
  and `decode_utf8`-before-order error precedence.
