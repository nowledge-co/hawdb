# Relational Owned Primary-Key Change Capture Regression Tests

Owner: `crates/storage/src/relational/bound_write.rs` (`relational::bound_write::tests`)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::bound_write::tests::capture_primary_key_changes_from_keys_matches_replay_and_enforces_limits`

- `relational::bound_write::tests::capture_primary_key_changes_from_keys_matches_replay_and_enforces_limits`
  Covers parity between `capture_primary_key_changes_from_owned_keys` and `capture_primary_key_changes_from_keys` on empty input, reversed unsorted multi-table input with duplicate keys, exact `max_entries`/`max_bytes` boundaries, and `RequiresRebuild` overflows.
