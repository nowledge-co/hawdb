# Borrowed property keys and cached policy checks in graph statistics (#2341/#1615/#2163)

Owner: `statistics::tests::property_stat_collector_matches_legacy_policy_mixed_types_and_budget`, `statistics::tests::property_stat_collector_caps_groups_when_both_budgets_close` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- statistics::tests::property_stat_collector_matches_legacy_policy_mixed_types_and_budget`

Protects `PropertyStatCollector` in `crates/storage/src/statistics.rs`:
- groups node and relationship property statistics in nested
  `BTreeMap<Id, BTreeMap<String, PropertyGroupState>>` so repeated properties
  borrow `&str` instead of cloning `property: String` twice per row;
- caches schema-level `declared_supported` once per distinct `(Id, property)`
  while keeping per-value runtime eligibility checks identical to
  `node_property_supports_optimizer_statistics` /
  `relationship_property_supports_optimizer_statistics`;
- preserves exact `PropertyValueBudget`, `PropertyRowSample` admission/exclusion
  (including omitting `distributions` entries when `dist_admission_closed` while
  `PropertyValueBudget` remains open), multi-label/relationship counts,
  mixed-type exclusion, and `GraphStatistics` output parity.

No lane, profile, or persistent format changes.
