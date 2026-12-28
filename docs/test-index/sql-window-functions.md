# SQL window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`)

Owner: `api::tests::window_functions`, `tools/shiro` (`window_fuzz`), and `tests/pg-regress` (`window_functions_match_pg18`).
Lane: `//:hawdb_unit_general_tests`, local-only `//tools/shiro:shiro_tests`, and manual `tests/pg-regress`.
Replay: `cargo test --locked -p hawdb --lib window_functions`, `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib window_functions_differential_fuzz_matches_pg18_model`, and `cargo test --locked --manifest-path tests/pg-regress/Cargo.toml --no-default-features --test upstream_sql window_functions_match_pg18`.

Verifies PostgreSQL 18.0 `OVER ([PARTITION BY ...] [ORDER BY ...])` partitioning (`IS NOT DISTINCT FROM` NULL grouping), `ASC`/`DESC` and `NULLS FIRST`/`NULLS LAST` ordering, peer ties, `LAG`/`LEAD` positive/zero/negative/NULL offsets and per-row defaults, CTE/JOIN/DISTINCT/LIMIT/OFFSET composition, `EXPLAIN [ANALYZE]`, and invalid-placement refusals.
