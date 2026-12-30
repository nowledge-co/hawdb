# Enforce `target_filter` in non-transactional `set_relationship_properties` (#2974)

Owner: `store::tests::set_relationship_properties_enforces_target_filter_and_skips_wal_on_empty_match` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- set_relationship_properties_enforces_target_filter_and_skips_wal_on_empty_match`

Protects `GraphStore::set_relationship_properties` (and its single-property
wrapper `GraphStore::set_relationship_property`) against silently ignoring
`RelationshipPropertiesUpdate::target_filter`.

Verifies:
- Parity with transactional `apply_set_relationship_properties_mutation` when
  selecting only relationships whose target node satisfies `target_filter`.
- Non-transactional hit updates only the matching relationship and leaves
  non-matching sibling edges unchanged.
- Non-transactional miss via `set_relationship_property` returns an empty
  `Vec`, appends zero WAL bytes, and mutates no relationships.
No lane, profile, or persistent format changes.
