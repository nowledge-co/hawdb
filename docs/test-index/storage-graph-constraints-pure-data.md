# Allocation-free `wal_ops_are_pure_data` fast path (#2161)

Owner: `store::tests::graph_store_cases_2::wal_ops_touched_records_scopes_pure_data_and_rejects_ddl` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- wal_ops_touched_records_scopes_pure_data_and_rejects_ddl`

Protects the zero-allocation `wal_ops_are_pure_data` predicate shared with
`wal_ops_touched_records` via `collect_touched_records_inner`, used by
`store/graph_commit.rs` (OutOfCore DDL check) and `store/graph_indexes.rs`
(zero-constraint fast exit) to avoid building `BTreeSet`s when touched ids are
unused.

Verifies parity between `wal_ops_are_pure_data` and `wal_ops_touched_records`
across pure data ops, DDL ops, and nested `WalOp::Batch` containing DDL.
No lane, profile, or persistent format changes.
