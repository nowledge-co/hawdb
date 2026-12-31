# Cached identity hydration in graph algorithm output (#2341/#1615/#2163)

Owner: `analytics::tests::identity::node_identity_hydrator_reuses_cache_honors_accounting_and_preserves_errors` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- node_identity_hydrator_reuses_cache`

## Covered invariants

- `NodeIdentityHydrator` hoists `id_properties: BTreeSet<String>`, `map_bytes`, pre-resolved `preferred_labels: Vec<(LabelId, &str)>`, and the reusable `label_names: Vec<&str>` scratch buffer outside the per-row loop, eliminating per-row `BTreeSet::from(["id".to_string()])` allocations, repeated `Catalog::label_id` lookups, and duplicate `Catalog::label_name` lookups per label.
- Cache memory (`id_properties`, `preferred_labels`, and `label_names` growth via `reserve_exact`) is honestly reserved and released via `QueryMemoryLease` on `source_account`, returning used bytes to `0` on drop.
- Preserves exact `node_id` / `node_label` / `node_labels` output (matching `append_node_identity` across preferred-label fallback and sorted label names), `hydration.grow` accounting, `missing node` and `StorageIntegrity` unknown-label error contracts, and leaves `append_node_identity` unchanged for `analytics/streaming.rs`.
