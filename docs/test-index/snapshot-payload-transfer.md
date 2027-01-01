# Snapshot payload transfer

Owner: hawdb_storage::relational::row_page::snapshot::tests
Lane: Native storage unit tests.
Replay: `cargo test --locked -p hawdb-storage --lib relational::row_page::snapshot`

Check allocation identity for a uniquely owned text payload and preserve the contents of an independently pinned shared row. Keep projection, cancellation, overflow and overlay admission coverage.
