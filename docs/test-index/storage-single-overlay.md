# Single-source snapshot frontier (#2163)

Owner: `relational::row_page::snapshot::tests::single_overlay_keeps_one_lookahead_and_honors_limits` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::row_page::snapshot::tests`

A bounded live tail over a checkpoint and disjoint recovery runs exercises
inline lookahead, peak admission and retry, deletion and insertion. The
same suite covers multiple competing sources. No new lane or timeout.
