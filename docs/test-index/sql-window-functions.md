# SQL window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`)

Owner: `api::tests::window_functions`, `tools/shiro` (`window_fuzz`), and `tests/pg-regress` (`window_functions_match_pg18`).
Lane: `//:hawdb_unit_general_tests`, local-only `//tools/shiro:shiro_tests`, and manual `tests/pg-regress`.
Replay: `cargo test --locked -p hawdb --lib window_functions`, `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib window_functions_differential_fuzz_matches_pg18_model`, and `cargo test --locked --manifest-path tests/pg-regress/Cargo.toml --no-default-features --test upstream_sql window_functions_match_pg18`.

Verifies PostgreSQL 18.0 `OVER ([PARTITION BY ...] [ORDER BY ...])` partitioning (`IS NOT DISTINCT FROM` NULL grouping), `ASC`/`DESC` and `NULLS FIRST`/`NULLS LAST` ordering, peer ties, `LAG`/`LEAD` positive/zero/negative/NULL offsets and per-row defaults, CTE/JOIN/DISTINCT/LIMIT/OFFSET composition, `EXPLAIN [ANALYZE]`, and invalid-placement refusals.

The embedded suite runs with default features and with `cargo test --locked -p hawdb --no-default-features --lib window_functions`. Wildcard cases check column order, width and values before and after insertion, including DISTINCT with a real column named `__hawdb_win_0`. The join case exercises aliased inputs plus the generated window binding, while the FROM-less query uses only the generated binding. Both LAG and LEAD skip unused targets and defaults.

The relational unit lane (`//crates/relational:hawdb_relational_tests`) checks that wide repeated values exceed a tight blocking budget before LIMIT and that failed evaluation releases the ledger. Replay with `cargo test --locked -p hawdb-relational --lib window::tests`. The embedded suite also checks this through the public SQL API. The manual upstream SQL case checks fixed expected results without launching a PostgreSQL server.
