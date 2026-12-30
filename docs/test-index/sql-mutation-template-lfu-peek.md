# Mutation template cache LFU peek non-inflation (#2163)

Owner: `crates/plan-cache/src/lib.rs::tests::lfu_cache_peek_preserves_frequency_recency_eviction_order_and_stats`; `crates/sql/src/template_cache.rs::tests::one_shot_literal_dml_with_query_identity_does_not_starve_new_parameterized_templates`
Lane: `//crates/plan-cache:hawdb_plan_cache_test`; `//crates/sql:hawdb_sql_test`
Replay: `cargo test --locked -p hawdb-plan-cache --lib`; `cargo test --locked -p hawdb-sql --lib`

Protects `LfuCache::peek` and `RelationalPlanTemplateCache::get_or_init_mutation_query_identity`
(ref #2163, #2341, #1615): observability query-identity lookups must not bump
LFU frequency, access recency, or hit/miss stats, so filling the mutation cache
with `>= 128` one-shot literal DML statements never falsely elevates them to
`frequency = 2` or causes newly prepared parameterized `UPDATE`/`INSERT`/`DELETE`
templates to self-evict on insertion.
