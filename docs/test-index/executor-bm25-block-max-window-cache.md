# BM25 Block-Max WAND unprunable window cache and floating-point upper bounds (#2278)

Owner: `bm25::tests::block_max_wand_reuses_unprunable_window_and_per_term_block_bounds`; `bm25::tests::block_max_wand_rechecks_window_when_floor_rises_or_group_shrinks`; `bm25::tests::term_upper_bound_and_accumulated_bounds_stay_strict_under_extreme_floats`; `bm25::tests::wide_query_frequent_heap_updates_match_oracle_bit_for_bit`
Lane: `//crates/executor:hawdb_executor_tests` (in `ci/skein-bazel-test-crates`)
Replay: `cargo test --locked -p hawdb-executor --lib bm25::tests::`; `cargo test --locked -p hawdb-executor --lib bm25::tests::block_max_wand_generated_campaign -- --ignored`; `bazel test //crates/executor:hawdb_executor_tests`

Protects the zero-allocation per-term block bound cache, the unprunable pivot
window cache, and `.next_up()` / `.next_down()` floating-point upper-bound
accumulation in `crates/executor/src/bm25.rs`.

The unprunable window test verifies that walking dense overlapping blocks calls
`Bm25PostingCursor::block_at` at most once per block per term instead of once
per document per term while preserving bit-exact top-k rankings. The recheck
test verifies that rising heap floors and shrinking pivot groups invalidate the
cached window and still take block skips. The extreme-float test covers tiny
positive subnormal scores, zero-IDF/zero-frequency bounds, magnitude-skewed
upper-bound accumulation, cancellation-free O(n) prefix/suffix `competitive_threshold` bounds, and wide-query (64-term) frequent heap-update bit-exactness.
No new lane, profile, or timeout override is added.
