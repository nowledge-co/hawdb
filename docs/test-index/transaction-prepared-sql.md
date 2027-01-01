# Prepared SQL and batch DML

Owner: `api::concurrent::prepared::tests`
Lane: `//:hawdb_unit_general_tests`
Replay: `cargo test --locked -p hawdb --lib api::concurrent::prepared::tests::`

Checks that reused templates avoid another lookup, fresh parameters bind
on each execution and both transaction modes reject incomplete batches.
Covers the empty batch, INSERT, UPDATE, DELETE, failure after an earlier
write and rejection of DDL and result-producing batches.
Cancellation between bindings and a caught iterator panic must also discard
the entire transaction. These tests use only small, in-memory databases.

Serializable transactions must refuse oversized SQL before template cache
access on ordinary, prepared and empty-batch paths. Each binding still checks
the combined text and parameter budget. Snapshot isolation keeps its own limits.
