# SQL ALTER TABLE RENAME and DROP COLUMN DDL (#2900)

Owner: `//:hawdb_unit_tests` (`src/api/tests/alter_ddl.rs`), `//crates/sql:hawdb_sql_tests`, `//crates/storage:hawdb_storage_tests` (`codec::compatibility_tests`, `relational::tests::checkpoint_admission`)
Lane: `Linux / root`, `Linux / crates`, `Windows Bazel (storage)`
Replay: `cargo test --locked --lib alter_ddl`; `cargo test --locked -p hawdb-sql --lib`; `cargo test --locked -p hawdb-storage --lib alter_table_rename_and_drop_column_wal_tags_roundtrip_without_format_bump`

Protects PostgreSQL 18.0 `ALTER TABLE [IF EXISTS] t RENAME TO new_name`,
`ALTER TABLE [IF EXISTS] t RENAME [COLUMN] old_col TO new_col`, and
`ALTER TABLE [IF EXISTS] t DROP [COLUMN] [IF EXISTS] col [RESTRICT]` across
parsing, WAL tags 14/15/16 (without format-version bump), foreign-key rewrite
and dependency guards, wrong-object/system-table/strict-append refusals,
transaction rollback, WAL replay, checkpoint/reopen persistence (default,
explicit `Materialized`, and `OutOfCore + DemandPaged` modes), and
`ConcurrentDatabase` exclusive routing.

No new CI lane, profile, or timeout ceiling is added.
