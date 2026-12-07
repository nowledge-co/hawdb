# SIMD columnar filters, bitmap iteration, and ASCII case-insensitive substring matching (#2268)

Owner: `hawdb_executor::columnar::tests::simd_columnar_filters_match_scalar_across_lengths_extremes_and_nulls`; `hawdb_executor::expression::string_search::tests::simd_contains_ascii_lowercase_matches_reference_without_allocating`; `hawdb_executor::batch::tests::operator_fast_paths`
Lane: `//crates/executor:hawdb_executor_unit_tests` (existing Prow crates lane; no new lane, profile, or timeout)
Replay: `cargo test --locked -p hawdb-executor --lib -- columnar::tests expression::string_search::tests batch::tests::operator_fast_paths`; `cargo clippy --locked -p hawdb-executor --no-default-features --target wasm32-unknown-unknown --lib -- -D warnings`

Protects NEON (AArch64), AVX2 (x86_64), and portable scalar (WASM32 / tail) parity for 64-row SIMD columnar comparison kernels (`i64`, IEEE-754 `total_cmp` `f64` including `-0.0`, `+0.0`, `±inf`, and `±NaN`, and `bool` byte columns), word-level `trailing_zeros()` bitmap iteration (`SelectionIter`), sparse `Selection::Indices` extraction, and first+last-byte SIMD zero-allocation ASCII case-insensitive substring matching (`contains_lowercase_needle`).

Manual global-release microbenchmarks (excluded from CI/fuzz scheduling):
- `cargo test --locked --release -p hawdb-executor --lib columnar::tests::simd_columnar_filter_benchmark -- --ignored --nocapture --test-threads=1`
- `cargo test --locked --release -p hawdb-executor --lib expression::string_search::tests::simd_contains_benchmark -- --ignored --nocapture --test-threads=1`
