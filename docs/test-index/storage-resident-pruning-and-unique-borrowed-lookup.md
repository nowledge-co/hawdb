# Borrowed lookups for relationship property pruning and unique constraints (#2341, #1615)

Owner: `store::graph_read::resident_pruning::tests::borrowed_relationship_property_lookups_match_total_order_and_segment_boundaries` (hawdb-storage); `store::graph_indexes::node_borrow_index_tests::unique_constraint_validation_borrows_keys_and_preserves_conflicts` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- borrowed_relationship_property_lookups unique_constraint_validation_borrows_keys`

Protects zero-allocation borrowed lookups on `relationship_property_index` and
`property_index` in `crates/storage/src/store/graph_read.rs`,
`crates/storage/src/store/graph_read/resident_pruning.rs`, and
`crates/storage/src/store/graph_indexes.rs`:
- `GraphStore::get_relationship_property_posting` performs `O(log segments + log seg_len)`
  exact lookup via `CowSegmentedMap::get` with borrowed `RelationshipPropertyIndexLookup`.
- `GraphStore::relationship_property_postings` performs `O(log segments + log seg_len + k)`
  bounded interval iteration via `CowSegmentedMap::range_bounds` using `RelPropertyBound::{Min, Max}`
  without allocating `"{property}\0"` or touching successor properties.
- `validate_unique_constraints_for_touched_nodes` reuses `property_index.get_node_property`
  and `validate_relationship_unique_constraints_for_touched` uses
  `get_relationship_property_posting` without cloning `Arc<str>` or `Value`.

Verifies:
- Bit-exact point and ordered interval parity against a full-map oracle across
  multiple `CowSegmentedMap` segments, multiple `RelTypeId`s, prefix-adjacent and
  NUL-successor property names (`"score"`, `"score\0"`, `"scorex"`), and cross-type
  `Value` variants (including `Null`, `-0.0`/`0.0`, infinities, `NaN`s, `Decimal`, and
  4 KiB `String`s).
- Zero heap allocation for borrowed point and interval scans.
- Exact `unique constraint violation` / `relationship unique constraint violation` errors
  for pre-existing and same-transaction conflicts, unchanged-value self-updates, and
  sub-1 KiB allocation for 4 KiB unique key probes.
No lane, profile, or persistent format changes.
