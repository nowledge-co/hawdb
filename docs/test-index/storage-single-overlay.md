# Single-source snapshot frontier (#2163)

Owner: `relational::row_page::snapshot::tests::single_overlay_keeps_one_lookahead_and_honors_limits` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::row_page::snapshot::tests`

A bounded live tail over a checkpoint and disjoint recovery runs exercises
inline lookahead, peak admission and retry, deletion and insertion. The
same suite covers multiple competing sources. No new lane or timeout.

The same target owns `live_range_borrows_wide_lookahead_until_requested`
for borrowed live keys and rows. A 128 KiB lookahead
counts against the overlay budget before emission without allocating the
payload until requested. The retained output must match the full field.
