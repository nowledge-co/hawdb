# SQL DROP TABLE and DROP INDEX DDL lifecycle and dependency guards (#2872)

Owner: `api::tests::drop_ddl`; `parser::owned::peg_baseline::drop_table_and_drop_index_syntax_and_rejections`; `relational::codec::compatibility_tests::drop_table_and_drop_index_wal_tags_roundtrip_without_format_bump`; `relational::tests::checkpoint_admission::controlled_materialized_view_recovery_matches_wal_and_releases_admission`; `relational::tests::checkpoint_admission::owned_relational_wal_decode_preserves_all_write_variants_and_access_captures`
Lane: `//crates/sql:hawdb_sql_tests`; `//crates/storage:hawdb_storage_tests`; `//crates/relational:hawdb_relational_tests`; `//:hawdb_unit_general_tests` (member of `//:hawdb_unit_tests`)
Replay: `cargo test --locked -p hawdb-sql drop_table_and_drop_index`; `cargo test --locked -p hawdb-storage --lib drop_table_and_drop_index`; `cargo test --locked -p hawdb-storage --lib checkpoint_admission::controlled_materialized_view_recovery_matches_wal_and_releases_admission`; `cargo test --locked --lib drop_ddl`

Protects single-target `DROP TABLE [IF EXISTS] <name> [RESTRICT]` and
`DROP INDEX [IF EXISTS] <name> [RESTRICT]` across SQL parsing, storage WAL
op tags `12` and `13` (without bumping `CODEC_VERSION` or
`PERSISTENT_FORMAT_VERSION`), checkpoint memory admission, transaction
rollback, WAL/checkpoint reopen, and concurrent exclusive locking.

Also guards fail-closed refusal boundaries:
- Foreign-key child table references block `DROP TABLE`, while self-referencing
  tables drop cleanly; unique non-partial indexes backing foreign keys cannot be
  dropped unless another covering primary or unique key remains.
- Dependent materialized views and search indexes block `DROP TABLE`.
- Wrong object kinds (table, materialized view, search index, strict append
  table) are refused even under `IF EXISTS`, leaving the original objects intact
  and readable.
- Reserved internal indexes (`__primary__`, `__unique_*`, `__foreign_key_*`),
  ambiguous index names across multiple tables, non-public schemas, and the
  internal `hawdb_schema_migrations` registry are refused.

No new CI lane, profile, or timeout override is added.
