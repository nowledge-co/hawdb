# Vector index build hydration fits the build budget (#3216)

Owner: `api::vector_index::build::tests::vector_index_hydration_does_not_require_the_query_batch_ceiling`; `api::vector_index::build::tests::vector_index_exhausted_build_budget_names_memory_bytes` (hawdb, `src/api/vector_index/build/tests.rs`)
Lane: `//:hawdb_unit_general_tests`
Replay: `cargo test --locked -p hawdb --features test-support --lib -- vector_index_`

Build, rebuild and catch-up hydrate one row per query from the build budget.
Each query's batch ceiling must follow `max_row_payload_bytes`, not the 16 MiB
general default, or admission refuses rows while the budget still has room.

The first test builds, catches up and rebuilds relational and graph node targets
with a budget that cannot also spare 16 MiB. The second asserts that exhaustion
of the build budget names `VectorIndexBuildOptions.memory_bytes`. No lane,
profile, or persistent format changes.
