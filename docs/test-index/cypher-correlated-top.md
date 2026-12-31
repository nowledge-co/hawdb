# Per-input correlated top-k (#2724)

Owner: `api::tests::pattern_expressions`, Shiro Cypher capability oracle.
Lane: `//:hawdb_unit_general_tests` and local-only `//tools/shiro:shiro_tests`.
Replay: `cargo test --locked -p hawdb --lib correlated_call` and `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib correlated_call`.

Replay ACL filtering before ranking with `cargo test --locked -p hawdb --features acl --lib correlated_call`.
Exercise WITH imports, owned string results, per-input limits, missing neighbors, duplicate edges and outer
rows, null sort keys, explicit imports and read-only rejection. Compare
seeded graph reads against exhaustive per-node grouping and sorting over
three seeds with both directions and zero, small and larger limits.
The Shiro baseline range comparison treats signed zeros as a numeric
tie, retaining bit-sensitive equality. Replay with
`cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib cypher_simd_columnar`.

IC14 checks symmetric endpoint property lookups with and without a scalar index. Invalid relationship values must only fail when a path reaches the predicate.
