# Exact Vec capacity for Cypher labels() (#2341/#1615/#2163)

Owner: `expression::value::borrowed::tests::entity_label_labels_uses_exact_vec_capacity_and_validates_missing_ids` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- expression::value::borrowed::tests::entity_label_labels_uses_exact_vec_capacity_and_validates_missing_ids`

Protects `LabelFunction::Labels` in `expression/value/borrowed.rs`:
- zero-label nodes return `Value::List(Vec::new())` with zero heap allocation;
- single-label nodes perform one `catalog.label_name` lookup and allocate an
  exact 1-element `Vec` (`32 B` on 64-bit instead of `0 -> 4` `128 B`);
- multi-label nodes pre-size `Vec::with_capacity(node.labels.len())` after
  validating all label ids and charging exact output bytes, avoiding `0 -> 4 -> 8`
  reallocation;
- missing catalog label ids still return `HawDBError::StorageIntegrity` and
  release query-ledger reservations to 0.

No lane, profile, or persistent format changes.
