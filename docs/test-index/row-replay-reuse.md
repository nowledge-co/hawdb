# Exact WAL replay reuse

Owner: hawdb_storage::store::relational_row_pages::tests
Lane: Existing native storage unit tests.
Replay: `cargo test --locked -p hawdb-storage --lib store::relational_row_pages`

Verify generation identity, data and absence of a second publication after reopening a checkpoint with an unchanged WAL tail.
Reject damage without replacing evidence and require a new generation after WAL advancement.
