# Search projection open-time recovery and stage sweep (#2368)

Owner: `out_of_core::recovery_tests`; `out_of_core::tests::stale_stage_sweep_removes_only_dead_owner_directories`
Lane: `//crates/search:hawdb_search_tests` (existing required lane)
Replay: `cargo test --locked -p hawdb-search --lib recovery_tests`; `cargo test --locked -p hawdb-search --lib stale_stage_sweep`

`projection_recovery::recover_out_of_core_projection` verifies the active
generation of an out-of-core projection against the `{byte_length, sha256}`
objects its selector already stores, and falls back to the previous complete
generation (`search_projection.out_of_core.manifest.prev.hawdb`, kept by hard
link when a publication changes the closure, and retained by generation
cleanup). See `docs/SEARCH_PROJECTION_RECOVERY.md`. No on-disk format change.

`newest_generation_corruption_matrix_falls_back_to_previous` applies the seven
corruption kinds (truncate to 0, half and len-1, zero the last 4 KiB, zero the
whole file, flip a middle byte, delete) to every file only the newest
generation owns and to the selector, then requires: fallback to the previous
generation, the reader opens with the previous documents, a write after the
open succeeds, and a second recovery is a no-op. Further cases cover both
generations bad, a reclaimed previous closure, a damaged selector with no
previous one, the lazy (over-budget) mode, a newer-writer selector and the
clean-shutdown marker. No new lane, profile or timeout.

`a_previous_selector_from_a_newer_writer_is_rejected_not_read_as_data` writes a
`.prev` selector with `min_reader_version` 99: an intact active generation never
consults it; with a damaged active selector the recovery returns
`UnsupportedStorageFormat`, rewrites nothing and does not fall back.
`search_projection_integrity_reports_its_kind_and_is_not_retryable` (FFI) checks
the typed runtime read failure (`code()`, not retryable, artifact in the
message). Replay: `cargo test --locked -p hawdb-search --lib recovery_tests` and
`cargo test --locked -p hawdb-ffi --lib search_projection_integrity`.
