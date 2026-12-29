# GraphMatchExec prepare single QueryMemoryLease (#2341/#1615)

Owner: `graph_match::label_cache_tests::prepare_holds_row_and_import_permits_in_single_lease_and_releases_on_error_or_drop` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- graph_match::label_cache_tests::prepare_holds_row_and_import_permits_in_single_lease_and_releases_on_error_or_drop`

Protects `PreparedRowLeases` in `MatchRuntime::prepare` (single stack-owned
`QueryMemoryLease` absorbing projected node imports, with lazy boxed storage
permits only for non-projected node and relationship imports) and
`hash_join::node_exists` using `projected_node_with_lease`.

Verifies that projected node imports stay inside `leases.row` with zero boxed
storage vector, non-projected imports retain boxed storage permits until drop,
tight budgets refuse cleanly with zero leak, and cancelled tasks leave ledger
usage at 0. No lane, profile, or persistent format changes.
