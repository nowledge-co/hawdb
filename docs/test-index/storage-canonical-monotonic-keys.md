# Zero-alloc monotonic property key duplicate checks in canonical segments (#2161)

Owner: `canonical::tests::monotonic_property_key_checks_handle_sorted_out_of_order_and_duplicate_keys` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- canonical::tests::monotonic_property_key_checks_handle_sorted_out_of_order_and_duplicate_keys`

Protects the zero-allocation monotonic duplicate-key fast path (with re-scan
`BTreeSet` backfill on out-of-order inputs) across
`validate_record_property_payload` (dictionary and raw keys),
`validate_encoded_value` nested maps (tag `6`), and
`decode_projected_record_properties_inner` (dictionary and raw keys when
`!values_validated`), using zero-copy `read_encoded_str` and removing the
now-unused `SliceCursor::read_string`.

Verifies:
- Strictly sorted keys pass without allocating a `BTreeSet` or cloning unselected
  keys.
- Out-of-order unique keys (`[2, 0, 1]` / `["c", "a", "b"]`) pass via backfill.
- Adjacent (`[1, 1]` / `["b", "b"]`) and non-adjacent (`[2, 0, 2]` /
  `["c", "a", "c"]`) duplicates fail closed in every path.
No lane, profile, or persistent format changes.