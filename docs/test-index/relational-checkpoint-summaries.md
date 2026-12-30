# Resident relational checkpoint summaries (#3081)

Owner: `hawdb_storage::relational::tests::resident_row_bytes` and `hawdb_storage::relational::overflow::checkpoint::tests`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit suite)
Replay: `cargo test --locked -p hawdb-storage --lib -- resident_row_bytes overflow::checkpoint::tests`

Admission must match the full row-size fold without visiting resident
entries, including after schema changes and recovery. The positive control
walks 5,000 rows. Compare checkpoint work units for 1 and 256 rows with
identical inline or repeated external values. Counts should depend on the
number of distinct references per table, not on duplicate occurrences.

The ordinary unmetered collector is the independent full-scan oracle.
Cover snapshot isolation, replacement, deletion, column rewrites, conflicting
metadata, missing segments, cancellation and admission denial. Metered replay
without a summary scans the affected table in bounded value batches. The
1,025-reference case exercises multiple summary pages. These are structural
checks, not end-to-end latency or CPU benchmarks.
