# OOC candidate block encoded buffer presizing (#1918)

Owner: `out_of_core::candidate_set::tests::encoded_capacity_target_respects_estimate_limit_budget_and_overflow` (hawdb-search); `out_of_core::candidate_set::tests::encoded_candidate_block_presize_preserves_bytes_and_tight_budget_admission` (hawdb-search)
Lane: `//crates/search:hawdb_search_unit_tests`
Replay: `cargo test --locked -p hawdb-search --lib -- out_of_core::candidate_set::tests::encoded_`

Protects `encoded_capacity_target` in
`crates/search/src/out_of_core/candidate_set.rs` and exact postings match
count propagation in `crates/search/src/out_of_core/postings.rs` (presizing the
per-segment `encoded: Vec<u8>` buffer once on the first entry when an entry
count estimate is available).

Verifies clamping to `max_candidate_block_bytes` and `available_bytes`,
oversized-entry refusal preservation, overflow-safe doubling fallback,
byte-identical candidate block output across admitted and unadmitted paths, and
clean ledger settlement to 0. No lane, profile, or persistent format changes.
