# SQL `GENERATED AS IDENTITY` and `BIGSERIAL`/`SERIAL` columns

Owner: `api::tests::identity_columns`, `hawdb-storage` (`identity_default_and_advance_identity_wal_tags_roundtrip_without_format_bump`), `tools/shiro` (`identity_fuzz`), and `tests/pg-regress` (`identity_and_bigserial_match_pg18`).
Lane: `//crates/storage:hawdb_storage_tests`, `//:hawdb_unit_general_tests`, local-only `//tools/shiro:shiro_tests`, and manual `tests/pg-regress`.
Replay: `cargo test --locked -p hawdb-storage --lib identity_default_and_advance_identity_wal_tags_roundtrip_without_format_bump`, `cargo test --locked -p hawdb --lib identity_columns`, `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib identity_columns_differential_fuzz_matches_pg18_model`, and `cargo test --locked --manifest-path tests/pg-regress/Cargo.toml --no-default-features --test upstream_sql identity_and_bigserial_match_pg18`.

Verifies PostgreSQL 18.0 `GENERATED { BY DEFAULT | ALWAYS } AS IDENTITY` (with `START WITH` / `INCREMENT BY`), `BIGSERIAL`/`SERIAL`/`SMALLSERIAL`, `DEFAULT` cells, `DEFAULT VALUES`, `OVERRIDING { SYSTEM | USER } VALUE`, `UPDATE` / `ON CONFLICT DO UPDATE` guards on `ALWAYS` columns, WAL/checkpoint/reopen persistence across `Materialized` and `OutOfCore + DemandPaged`, and `ConcurrentDatabase` safety.
