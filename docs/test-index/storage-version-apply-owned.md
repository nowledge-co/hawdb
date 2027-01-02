# Move `VersionKey`s on commit stage and inline small PK positions

Owner: `version::tests::stage_owned_moves_keys_matches_borrowed_and_returns_writes_on_refusal`, `store::graph_commit::tests::relational_predicate_pk_and_version_tables_handle_inline_and_spill` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- version::tests::stage_owned_moves_keys_matches_borrowed_and_returns_writes_on_refusal`; `cargo test --locked -p hawdb-storage --lib -- store::graph_commit::tests::`

`VersionIndex::stage` / `stage_with_read_barrier` previously borrowed
`&VersionWriteSet` and cloned every `VersionKey` (`24x / 1,940 B` per 12-statement
TPC-C NewOrder commit) even though `commit_prepared_mutation_ops` dropped the
write set immediately on success. Likewise, `collect_relational_version_writes`
allocated a heap `Vec<usize>` per table for `RelationalVersionTable.primary_positions`
(`hawdb#2163`).

`VersionIndex::stage_owned` and `stage_with_read_barrier_owned` now consume
`VersionWriteSet` by value on success (moving `VersionKey`s straight into
`staged.stamps` with zero key clones) and return `Err(writes)` intact on
admission/budget refusal so retry and read-barrier fallback stay allocation-free.
`SmallPkPositions` keeps up to 4 primary-key column positions inline without
heap allocation and spills to `Vec` for wider keys. The regressions verify:
1. `stage_owned` and `stage_with_read_barrier_owned` match the borrowed paths
   byte-for-byte on stamps, byte estimates, and barriers, and return `writes`
   unchanged when refused by tight limits.
2. `SmallPkPositions` stays inline for 4-column PKs and spills cleanly to
   `Heap` for 6-column PKs alongside `VersionTables`.

No lane, profile, or persistent format changes.
