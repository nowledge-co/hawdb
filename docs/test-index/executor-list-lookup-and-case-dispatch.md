# Constant-list first-match and simple CASE hash dispatch (#2410)

Owner: `expression::list_lookup::tests`; `expression::simple_case::tests`; `api::tests::simple_case_dispatch::executor_list_lookup_dispatch_covers_projected_int_head_property_access_and_large_lists`
Lane: `//crates/executor:hawdb_executor_unit_tests`; `//:hawdb_unit_general_tests` (existing checked owners)
Replay: `cargo test --locked -p hawdb-executor --lib expression`; `cargo test --locked -p hawdb --lib simple_case_dispatch`

Protects query-owned `O(1)` hash dispatch in `PreparedProjectionExpressions` and
zero-`ListBuilder` first-match comprehension evaluation
([#2410](https://github.com/nowledge-co/hawdb/issues/2410)). Executor unit tests
cover `ListLookupDispatch` across string and integer keys, safe projections
(`| c`, `| c.field`, `| literal`), outer `.field` property access, `head(...)`,
`COALESCE` wrappers, >1024-item lists, duplicate first-match preservation,
NULL/mismatched operands, trailing non-map element refusal, tiny-workspace
fallback, integer `SimpleCaseDispatch`, safe first-match comprehension
short-circuiting, and shared `ListWork` enforcement plus lazy evaluation across
`COALESCE` children with and without table admission. The root general owner
verifies end-to-end Cypher execution for projected, `.field`, `head(...)`,
`COALESCE`, integer-key, >1024-item, and trailing-error queries. Manual release
microbenchmarks (`list_lookup_dispatch_benchmark` and
`simple_case_hash_vs_binary_search_benchmark`) remain `#[ignore]`d and outside
CI. No lane, feature matrix, profile, or timeout changes.
