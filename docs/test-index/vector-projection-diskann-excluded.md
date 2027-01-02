# Resident DiskANN Dirty Exclusion Bitmap

Owner: `crates/vector-projection/src/diskann/tests.rs`, `crates/search/src/resident_diskann/tests.rs`
Lane: `//crates/vector-projection:hawdb_vector_projection_tests`, `//crates/search:hawdb_search_tests`
Replay: `cargo test --locked -p hawdb-vector-projection --lib diskann::tests::search_diskann_with_scratch_and_excluded_matches_domain_and_handles_bounds && cargo test --locked -p hawdb-search --lib resident_diskann::tests::dirty_excluded_bitmap_handles_updates_deletes_embedding_removal_inserts_and_all_dirty`

## Purpose & Failure Modes

Verifies `hawdb_vector_projection::diskann::search_diskann_with_scratch_and_excluded`
and `hawdb_search::resident_diskann` dirty-projection exclusion without allocating
a full sorted `CandidateSet` allowlist (`ref #1918`):

- `diskann::tests::search_diskann_with_scratch_and_excluded_matches_domain_and_handles_bounds`:
  - Excluded ordinals (including the entry point) are omitted while preserving bridge connectivity and sorted `(distance, id)` output.
  - Exact completion skips excluded ordinals.
  - 100%-excluded returns empty hits; length mismatch and combining `candidates` + `excluded` fail closed; cancelled `RuntimeTaskContext` stops cleanly.
- `resident_diskann::tests::dirty_excluded_bitmap_handles_updates_deletes_embedding_removal_inserts_and_all_dirty`:
  - Insert-only dirty state (`excluded_count == 0`) keeps clean ordinals and scores inserts.
  - Mixed updates, deletes, and embedding removals omit retracted/deleted IDs and merge live overlay results in score/ID order.
  - Filtered subset queries and high dirty ratios (>50%) fall back cleanly to the allowlist path; 100%-dirty scores the live overlay only.

## Scope

- Default-feature unit tests in `hawdb-vector-projection` and `hawdb-search`.
