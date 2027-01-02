# Resident relational checkpoint summaries (#3081)

Owner: `hawdb_storage::relational::tests::resident_row_bytes` and `hawdb_storage::relational::overflow::checkpoint::tests`, plus `relational::codec::row_root::tests`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit suite)
Replay: `cargo test --locked -p hawdb-storage --lib -- resident_row_bytes overflow::checkpoint::tests codec::row_root::tests relational_checkpoint_writes`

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

Metered insert, sorted append, delete and page-copy refusals must retain
the existing summary. A successful page copy alone must also preserve it.
After metered mutations, compare the first ordinary insert, replacement,
delete and column rewrite against a fresh fold, including repeated references
and a retained snapshot. This one-time rebuild runs on the first ordinary
edit of each affected row container. Read-only checkpoints retain the bounded
fallback until then.

Row-root recovery checks shared overflow references during row admission.
Repeated identical metadata must collapse to one digest and conflicting
metadata must still fail as corruption. Reopen tests cover index reconstruction,
limits, replay, and subsequent writes.
