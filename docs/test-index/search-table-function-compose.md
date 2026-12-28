# Composed SQL search table functions (`JOIN`, `GROUP BY`, `HAVING`, `DISTINCT`, aggregates)

Owner: `api::tests::search_indexes::text_search_supports_join_group_by_having_distinct_aggregates_and_cte`, `api::vector_index::build::tests::vector_index_sql_supports_join_group_by_having_distinct_and_aggregates`, and `tools/shiro` (`search_compose_fuzz`).
Lane: `//:hawdb_search_indexes_tests`, `//:hawdb_unit_general_tests`, and local-only `//tools/shiro:shiro_tests`.
Replay: `cargo test --locked -p hawdb --lib text_search_supports_join_group_by_having_distinct_aggregates_and_cte`, `cargo test --locked -p hawdb --lib vector_index_sql_supports_join_group_by_having_distinct_and_aggregates`, and `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib composed_text_search_differential_fuzz_matches_reference_model`.

Covers `INNER`/`LEFT` joins, self-joins, `INCLUDE` filter pushdown mixed with joined-table and cross-table `OR` predicates, `GROUP BY`, `HAVING`, `DISTINCT`, aggregates, CTE composition, transaction read dependencies, `EXPLAIN [ANALYZE]`, and vector eligible-mode joins under the shared query memory ledger.
