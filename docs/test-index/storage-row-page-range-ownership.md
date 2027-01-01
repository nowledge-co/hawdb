# Row ownership during projected range scans

Owner: `relational::row_page::demand::tests` and `relational::row_page::snapshot::tests` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::row_page::demand:: relational::row_page::snapshot::`

The overlay-only fixture stops at the first of two 128 KiB values and checks
that delivery performs no additional large allocation. A merged snapshot
retains the resolver's original key and field buffers through the owned
callback. Lending scans keep inline base rows borrowed. The same suites
exercise hydration, tombstones, early termination and pin release.
