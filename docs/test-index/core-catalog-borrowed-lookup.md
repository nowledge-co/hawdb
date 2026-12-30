# Zero-allocation `Catalog` borrowed lookups and hoisted `statistics_refresh` schema checks

Owner: `schema::tests::catalog_lookup_bucket_equality_pruning_and_cow_snapshots` (`hawdb-core`), `catalog_lookup_allocations::catalog_borrowed_lookups_and_idempotent_creates_are_zero_allocation` (`hawdb-core`), `statistics_refresh::retain_policy_tests::retain_supported_property_statistics_matches_per_value_policy` (`hawdb-storage`)
Lane: `//crates/core:hawdb_core_tests`, `//crates/core:hawdb_core_catalog_lookup_allocations_test` (via `//crates/core:presubmit_tests`), and `//crates/storage:hawdb_storage_tests`
Replay: `bazel test //crates/core:hawdb_core_catalog_lookup_allocations_test //crates/core:hawdb_core_tests && cargo test --locked -p hawdb-storage --lib -- statistics_refresh::retain_policy_tests`

Previously, `Catalog::table_id`, `Catalog::property_descriptor_id`,
`Catalog::property_index_id_with_kind`, and `Catalog::constraint_id` (plus
their `get_or_create_*` callers on hits) called `name.to_string()` on every
lookup into flat tuple-keyed `BTreeMap`s. Additionally,
`retain_supported_property_statistics` re-queried declared property types
inside per-value loops over every histogram bucket boundary and sample value.
On `cypher_match_set_20` (`ce36ee9e6`), `Catalog::table_id` accounted for
`17.9%` of sampled allocations.

This change:
- Replaces the four private `Catalog` lookup maps with borrowed-`&str`-friendly
  buckets (`[BTreeMap<String, TableId>; 2]` via explicit `match` on
  `TableKind`, and nested `BTreeMap<_, BTreeMap<String, _>>` for properties,
  property indexes, and constraints).
- Prunes empty inner maps inside `remove_property_descriptor` so `PartialEq`,
  `eq_excluding_indexes_and_constraints`, `indexes_eq`, `is_empty`, and
  `CatalogSnapshot` CoW semantics remain identical.
- Simplifies `table_property_descriptors` to iterate the table's bucket
  directly instead of range-scanning `(table_id, String::new())..`.
- Hoists schema-type checks in `retain_supported_property_statistics` and
  `retain_supported_property_statistics_group` outside the per-value loops
  (reusing `policy.rs` with `catalog = None` for value-only checks).

The regression tests verify exact lookup results, empty-map pruning,
snapshot CoW isolation, `PartialEq` / `is_empty` invariants, zero heap
allocations across repeated lookups and idempotent `get_or_create_*` hits, and
`retain_supported_property_statistics` parity with both `Some(&catalog)` and
`None`.

Added isolated `//crates/core:hawdb_core_catalog_lookup_allocations_test` (in `//crates/core:presubmit_tests`) so the `#[global_allocator]` counter stays isolated from `hawdb_core_tests`; no profile or persistent format changes.
