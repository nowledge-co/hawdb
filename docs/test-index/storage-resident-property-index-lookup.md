# `CowSegmentedMap::get_by` and zero-clone / `range_by` resident property index lookups (`#2341/#1615/#2163`)

Owner: `cow::segmented_range_tests::get_by_and_borrowed_property_index_lookups_match_owned_keys`, `store::graph_read::resident_index_probe_tests::resident_property_index_range_and_zero_clone_probes_match_full_scan` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- get_by_and_borrowed_property_index_lookups_match_owned_keys resident_property_index_range_and_zero_clone_probes_match_full_scan`

## Covered invariants

- `CowSegmentedMap::get_by` binary-searches the page directory (`O(log segments)`) and stops early at `Ordering::Greater`, matching `BTreeMap::get` across empty maps, single-element maps, inter-segment gaps, and every segment's first/last key boundaries.
- `NodePropertyIndexLookup` and `CompositePropertyIndexLookup` implement zero-`unsafe`, zero-allocation `Borrow<dyn ...>` keys matching `(LabelId, Arc<str>, Value)` and `(LabelId, CompositePropertyKey)` `Ord` bit-for-bit (including `NaN`/`-0.0`/`+0.0`, unequal lengths, and column order), enabling `O(log segments + log seg_len)` lookups via `CowSegmentedMap::get`.
- `node_ids_for_indexed_property` (when `label_id` is `Some`) and `seek_nodes_by_property_range` use `CowSegmentedMap::range_by` bounded strictly on `(LabelId, property)` so unrelated labels/properties are skipped while cross-type numeric comparisons (`Int`/`Float`/`Decimal`), `Included`/`Excluded`/`Unbounded`/empty ranges, `IsNull`/`IsNotNull`/`In`/`NotEq`/`DefaultIfNullOrEq` stay exact against full-scan reference results.
- `seek_nodes_by_property`, `visit_resident_nodes_by_property_index`, `seek_nodes_by_composite_property`, and `visit_resident_nodes_by_composite_index` perform zero-clone borrowed probes without allocating `Vec`/`Arc<[String]>` or cloning `Arc<str>`/`String`/`Value`.
