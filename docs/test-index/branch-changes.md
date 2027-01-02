# Branch Delta Inspection (`system.branch_changes`)

Owner: `crates/storage/src/branch_changes.rs`, `crates/system-sql/src/lib.rs`, `src/api/branch_changes_tests.rs`
Lane: `hawdb_storage_tests`, `hawdb_system_sql_tests`, `hawdb_unit_tests`
Replay: `cargo test --locked -p hawdb --lib branch_changes_tests && cargo test --locked -p hawdb-system-sql --lib branch_changes`

Read-only SQL virtual view exposing net branch deltas (created, updated, deleted)
relative to a branch's fork baseline sealed root across nodes, relationships,
and user relational tables. Covers bootstrap `main` refusal, net-delta folding,
moved-endpoint relationship splitting, out-of-core relational rows, row/payload
and cancellation budgets, missing/corrupt baseline fail-closed handling, and
the pinned `DatabaseReadTransaction` replay oracle under concurrent head advance.
