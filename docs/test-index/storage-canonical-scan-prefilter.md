# Zero-alloc raw payload pre-filter in `scan_nodes_by_property_control` (#2161)

Owner: `canonical::tests::scan_nodes_by_property_prefilter_preserves_value_equality_spills_and_errors` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- canonical::tests::scan_nodes_by_property_prefilter_preserves_value_equality_spills_and_errors`

Protects `node_payload_matches_property` inside
`CanonicalSegmentReader::scan_nodes_by_property_control`, which validates
labels, property keys (monotonic fast path with `BTreeSet` fallback), value
encodings, and trailing bytes before decoding a full `NodeRecord` only on
matching records.

Verifies exact `Value::eq` parity across `-0.0`, `+0.0`, `NaN`, `Int(1)` vs
`Float(1.0)`, `Decimal`, same-instant/different-offset `DateTime` (distinct
under `temporal::datetime_cmp`), nested `List`, property spills (tag `7`),
absent keys, and trailing-byte corruption errors.
No lane, profile, or persistent format changes.
