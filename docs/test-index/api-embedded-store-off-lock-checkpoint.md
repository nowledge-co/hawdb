# EmbeddedStoreHandle off-lock checkpoint preparation (#2203)

Owner: hawdb::embedded_store::tests::off_lock_checkpoint_tests
Lane: `//:hawdb_unit_tests` (existing required root library unit lane)
Replay: `cargo test --locked -p hawdb --lib embedded_store::tests::off_lock_checkpoint_tests`

Verifies that `EmbeddedStoreHandle::checkpoint_context` and
`settle_pending_schema_checkpoints_context` release the store write lock while
checkpoint serialization and fsync run off-lock and avoid acquiring
`exclusive_database_lease()`: concurrent Cypher reads and `read_store()` succeed
during explicit checkpoint preparation, concurrent MVCC writes progress without
deadlocking and conflict fencing retries cleanly while preserving all commits
across reopen, and concurrent calls to `settle_pending_schema_checkpoints`
serialize so exactly one settles the pending schema checkpoint.
