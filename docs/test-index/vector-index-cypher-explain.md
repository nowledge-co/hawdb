# Vector index Cypher EXPLAIN metric reporting

Owner: `api::vector_index::build::tests::vector_index_cypher_explain_uses_the_pinned_metric`, `api::vector_index::build::tests::vector_index_cypher_external_explain_uses_the_pinned_metric`
Lane: Existing root `hawdb` general unit test lane (`//:hawdb_unit_fast_tests`, `ci/skein-bazel-test-root`); default and all-feature native library tests.
Replay: `cargo test --locked -p hawdb --lib vector_index_cypher_explain -- --test-threads=1`

Covers bound and unbound Cypher `EXPLAIN` metric reporting for `VectorIndexScan`
across both cosine and Euclidean schema-bound vector indexes. Verifies that
`VectorIndexReadTransaction::explain_query_with_params` and the non-streaming
external `EXPLAIN` routes (`src/api/read.rs` and `src/api/query_runtime.rs`,
including repeated requests) report `metric=cosine` / `metric=euclidean`
in `physical_plan`, `trace.selected_plan`, and formatted `Display` output
without mutating cached templates or execution fingerprints. Also verifies
`metric=unbound` on ordinary unbound `EXPLAIN` after bound explanations,
mismatched index-name refusal, nested `filtered_ann` scans, and rejection of
SQL relational-column vector indexes on Cypher `EXPLAIN`.

These are display, binding, and plan-cache isolation regressions, not ANN
recall or performance benchmarks. No new binary, execution profile, fixture,
timeout, or CI lane is added.
