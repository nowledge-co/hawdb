# Bounded single-edge path groups (#2726)

Owner: `hawdb-cypher`, `api::tests::default_pipeline` and Shiro.
Lane: `//crates/cypher:hawdb_cypher_tests`, `//:hawdb_unit_general_tests` and local-only `//tools/shiro:shiro_tests`.
Replay: `cargo test --locked -p hawdb-cypher --lib quantified_edge`, `cargo test --locked -p hawdb --lib quantified_edge`, `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib quantified_edge`.

Cover malformed and oversized bounds, unsupported variable bindings,
writes (including DETACH DELETE), shortest paths, optional matches,
zero hops, cycles and parallel edges. Compare typed result bags
with variable-length trails in all three directions on seeded graphs.
