# Serializable single-row insert keys (#3206)

Owner: `api::tests::concurrent_transactions::serializable`
Lane: Existing `//:hawdb_unit_concurrent_tests` native checked suite.
Replay: `cargo test --locked -p hawdb --lib concurrent_transactions::serializable`

In-memory transactions insert equal or distinct keys with reordered columns
and typed BIGINT, BOOLEAN, TEXT, BYTEA and UUID parameters. Mixed composite
keys exercise insert/delete ABA and rollback of a second staged row.
Oversized keys, extra unique constraints and multi-row inserts retain
table-wide protection. No new timeout, fixture or scheduling requirements.
See [serializable inserts](../EMBEDDED_MVCC_CONCURRENCY.md#serializable-single-row-inserts).
