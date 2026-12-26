# Cypher UNION ALL (#2722)

Owner: `hawdb-cypher` parser tests, `hawdb-executor` batch dispatch, `api::tests::default_pipeline` and Shiro graph TLP.
Lane: `//crates/cypher:hawdb_cypher_tests`, `//crates/executor:hawdb_executor_unit_tests`, `//:hawdb_unit_general_tests` and local-only `//tools/shiro:shiro_tests`.
Replay: `cargo test --locked -p hawdb --features acl --lib cypher_union_all`, `cargo test --locked -p hawdb-cypher --lib cypher_union_all`, `cargo test --locked -p hawdb-executor --lib admission_covers_every_physical_operator`.

Exercise quoted delimiters, original offsets, branch bounds, ordered names
even for empty input, read-only enforcement, duplicates, nulls, parameter
rebinding, branch limits, both child positions, access control (acl feature),
shared output limits and consumer errors. No external fixtures.

Run `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib graph_`
for row and count partitions with a repeated contribution, including a
negative control for missing rows. Replay generated cases with
`cargo run --locked --manifest-path tools/shiro/Cargo.toml --bin shiro -- --seed 7 --cases 32`.
The graph TLP oracles compare typed bags on one snapshot and retain the
compound invocation and outcome for failure reduction. No new CI fuzz lane.

The companion Shiro control
`cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib cypher_simd_columnar`
checks that range comparisons tie signed zeros while equality distinguishes them.
Run it alongside graph partitions to avoid diagnosing a range-oracle mismatch
as a compound query failure.

Check child profile counts, cache bypass, folded guards, branch-local
chain starts and uniqueness barriers with
`cargo test --locked -p hawdb-optimizer-graph -p hawdb-plan-cache -p hawdb --lib union_all`.
