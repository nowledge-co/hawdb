# Secondary index lookup for relational UPDATE/DELETE mutations (#3083)

Owner: `relational::tests::secondary_index_mutations_avoid_full_scan_and_replay_access_limit` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- secondary_index_mutations_`

## Covered invariants

- `UPDATE` / `DELETE` predicates matching a non-partial secondary index (equality, prefix, range, `INCLUDE`, or complete unique index equality) probe only matching index entries and record only those candidate primary keys in `RelationalReplayAccessTracker`, succeeding on tables exceeding `DEFAULT_MAX_RELATIONAL_ROW_CHANGES` (100,000 rows) for both hit and zero-hit mutations.
- Partial indexes (`predicate.is_some()`) and incomplete unique-index prefixes (where rows with `NULL` in trailing columns are omitted from the unique index) are never used for mutation candidate selection or sparse hydration.
- `plan_sparse_transaction_hydration` emits `RelationalSparseIndexProbe` for compatible secondary-index equality/prefix mutations instead of scheduling a full `scan_tables` hydration.
- Deferred plain secondary indexes initialize lazily on first mutation lookup via `segment.read_index` and preserve exact results.
