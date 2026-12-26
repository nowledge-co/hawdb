# Hybrid graph top-k

Owner: `embedded_store::exact_candidate_tests` and the Shiro Cypher oracle.
Lane: `//:hawdb_unit_general_tests` and local-only `//tools/shiro:shiro_tests`, with full-text search.
Replay: `cargo test --locked -p hawdb --lib graph_top_k` and `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib graph_top_k`.

Compare resident and out-of-core hybrid pages to a fixed-window reference
with empty, sparse and dense visibility masks. Exercise malformed positions,
invalid limits and rank windows, reserved parameter conflicts, ordering
and quota exhaustion. Shiro builds three generated graph membership
sets and checks four K values against independent full-window filtering.
