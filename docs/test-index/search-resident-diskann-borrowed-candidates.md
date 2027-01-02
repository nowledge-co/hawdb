# Resident DiskANN borrowed candidate ranking and deferred ID cloning (#1918)

Owner: `resident_diskann::retain_candidate_tests::retain_borrowed_candidate_preserves_order_and_tie_breaks` (hawdb-search); `resident_diskann::tests::materialize_limit_preserves_counts_tie_breaks_filtered_dirty_and_full_window_modes` (hawdb-search)
Lane: `//crates/search:hawdb_search_unit_tests`
Replay: `cargo test --locked -p hawdb-search --lib -- resident_diskann::retain_candidate_tests::retain_borrowed_candidate_preserves_order_and_tie_breaks`; `cargo test --locked -p hawdb-search --lib -- resident_diskann::tests::materialize_limit_preserves_counts_tie_breaks_filtered_dirty_and_full_window_modes`

Protects `ResidentDiskAnn::search`'s borrowed `(&str, f64)` candidate buffer and
optional `materialize_limit` truncation used for pure `SearchMode::Vector`
queries without `rank_window` or `capture_candidate_ids`.

Verifies descending score ordering, ascending `id` tie-breaks, rejection of
non-positive and non-finite scores, zero-limit handling, exact parity of
`hits`, `total_hits`, `truncated`, `generated_candidate_count`, and
`reranked_candidate_count` across `offset + limit`, `rank_window`,
`capture_candidate_ids`, filtered, and dirty overlay paths. No lane, profile,
or persistent format changes.
