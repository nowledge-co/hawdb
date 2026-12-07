# SIMD columnar filters, bitmap iteration, and ASCII case-insensitive substring matching (#2268)

Owner: `hawdb_executor::columnar::tests::simd_columnar_filters_match_scalar_across_lengths_extremes_and_nulls`; `hawdb_executor::expression::string_search::tests::simd_contains_ascii_lowercase_matches_reference_without_allocating`; `hawdb_executor::batch::tests::operator_fast_paths::columnar_simd_filters_and_ascii_contains_preserve_float_null_and_case_semantics`; `projection_allocation::empty_and_sparse_columnar_filters_preserve_lazy_allocation_contract`
Lane: `//crates/executor:hawdb_executor_unit_tests`; `//crates/executor:hawdb_projection_allocation_tests` (existing Prow crates lane; no new lane, profile, or timeout)
Replay: `cargo test --locked -p hawdb-executor --lib -- columnar::tests expression::string_search::tests batch::tests::operator_fast_paths`; `cargo test --locked -p hawdb-executor --test projection_allocation empty_and_sparse_columnar_filters_preserve_lazy_allocation_contract`; `cargo clippy --locked -p hawdb-executor --no-default-features --target wasm32-unknown-unknown --lib -- -D warnings`

Protects NEON (AArch64), AVX2 (x86_64), and portable scalar (WASM32 / tail) parity for 64-row SIMD columnar comparison kernels (`i64`, IEEE-754 `total_cmp` `f64` including `-0.0`, `+0.0`, `±inf`, and `±NaN`, and `bool` byte columns), lazy empty/sparse `SelectionBuilder` allocation guarantees, word-level `trailing_zeros()` bitmap iteration (`SelectionIter`), first+last-byte SIMD zero-allocation ASCII case-insensitive substring matching (`contains_lowercase_needle`), and full query-runtime execution over typed columns and `PropertyListContainsLower`.

Manual global-release microbenchmarks and complete-query benchmarks (excluded from CI/fuzz scheduling):
- `cargo test --locked --release -p hawdb-executor --lib columnar::tests::simd_columnar_filter_benchmark -- --ignored --nocapture --test-threads=1`
- `cargo test --locked --release -p hawdb-executor --lib expression::string_search::tests::simd_contains_benchmark -- --ignored --nocapture --test-threads=1`
- `cargo test --locked --release -p hawdb-executor --lib batch::tests::operator_fast_paths::complete_query_simd_filter_and_contains_benchmark -- --ignored --nocapture --test-threads=1`
