# Out-of-core relationship endpoint validation avoids decoding properties (#2161)

Owner: `store::graph_indexes::endpoint_validation_tests` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- store::graph_indexes::endpoint_validation_tests`

Protects `GraphStore::validate_relationship_endpoints` using
`CanonicalSegmentReader::scan_relationship_inputs_control` merged with the
resident delta (`self.relationships`) and `self.relationship_tombstones`, so
cold reopen validates `(id, source, target)` without allocating `RelRecord`,
`BTreeMap`, or `Value` property maps for every canonical relationship.

Verifies:
- Canonical scan performs no per-endpoint point reads.
- Missing source/target endpoints fail closed with exact error messages.
- Tombstoned base relationships are skipped, delta overrides supersede base
  endpoints, and trailing delta relationships beyond the canonical base are
  validated.
No lane, profile, or persistent format changes.