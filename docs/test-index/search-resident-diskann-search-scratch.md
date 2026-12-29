# Resident DiskANN search scratch reuse (#1918)

Owner: `resident_diskann::tests::search_scratch_is_reused_bounded_and_isolated_on_error_cancel_capture_and_poison` (hawdb-search)
Lane: `//crates/search:hawdb_search_unit_tests`
Replay: `cargo test --locked -p hawdb-search --lib -- resident_diskann::tests::search_scratch_is_reused_bounded_and_isolated_on_error_cancel_capture_and_poison`

Protects `ResidentDiskAnn`'s single-slot bounded `DiskAnnSearchScratch` pool
passed to `search_diskann_with_scratch`.

Verifies repeated unfiltered reuse with bit-identical results, filtered and
dirty overlay parity against a fresh snapshot, `capture()` isolation from the
live scratch slot, strict byte-cap rejection (`<= 4 MiB` and
`<= max_working_bytes`), empty-scratch rejection, non-retention on
cancellation or work-limit errors, immediate clear on `reset()`, and graceful
non-panicking fallback when the scratch mutex is poisoned. No lane, profile, or
persistent format changes.
