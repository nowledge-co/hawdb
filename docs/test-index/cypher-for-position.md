# Ranked candidate expansion (#2723)

Owner: `hawdb-cypher` pipeline parser, `api::tests::unwind_node_match` and Shiro's Cypher capability oracle.
Lane: `//crates/cypher:hawdb_cypher_tests`, `//:hawdb_unit_general_tests` and local-only `//tools/shiro:shiro_tests`.
Replay: `cargo test --locked -p hawdb-cypher --lib for_position`, `cargo test --locked -p hawdb --lib unwind_node_match` and `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib for_position`.

Check input positions before indexed and unindexed matches, gaps, duplicate
candidates, nulls, pagination, EXPLAIN, invalid inputs, mutation refusal
and parameter rebinding. FOR is uncached. The executor dispatch suite checks positioned list admission at every descendant position (`cargo test --locked -p hawdb-executor --lib admission_covers_every`). Shiro uses an independent enumeration model for both
bases with empty, single-row, 65-row and random lists. No external fixtures.

The baseline Shiro range control uses finite numeric comparisons for signed
zeros and retains bit-sensitive equality checks. Replay with
`cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib cypher_simd_columnar`.
