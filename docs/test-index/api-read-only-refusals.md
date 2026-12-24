# Typed read-only handle refusals (#1823)

Owner: `api::tests::mutation_guards`; `api::branch_lifecycle::tests`; `sql_session::tests`; `embedded_store::tests`; `branch_project_open::abandonment`; `store::immutable_root::tests`; `store::tests`; `out_of_core::migration::tests`; `transaction_tests`; `errors::tests`
Lane: `//:hawdb_unit_general_tests`, `//:hawdb_unit_recovery_tests`, `//:hawdb_branch_project_open_tests`, `//:hawdb_branch_project_open_minimal_tests`, `//crates/storage:hawdb_storage_tests`, `//crates/search:hawdb_search_tests`, `//bindings/ffi:hawdb_ffi_tests` and Python binding tests
Replay: `cargo test --locked -p hawdb --features test-support --lib read_only_database_rejects -- readonly_branch_mutations sql_session_read_only_queries read_transaction_rejects reopen_refuses_a_different_set corrupt_ownership_records startup_migration_refuses_unauthorized search_marker_tests`; `cargo test --locked -p hawdb --test branch_project_open quarantine_evidence_uses_an_independent_retryable_budget`; `cargo test --locked -p hawdb-storage --lib captured_admission_keeps_metadata_exclusion_and_read_only_recovery -- checkpoint_wal_tail_preserves_every_post_snapshot_transaction checkpoint_candidate_advances_across_captured_suffixes_without_rebuilding`; `cargo test --locked -p hawdb-search --all-features --lib startup_migration_enforces_exclusive_publish_lease`; `(cd bindings/ffi && cargo test --locked --lib read_only)`; `(cd bindings/python && cargo test --locked --lib read_only)`

Exercise database and transaction mutations, maintenance, SQL sessions,
branch catalog operations, search ownership and migration, storage and
checkpoint guards. A refused write leaves the handle usable and the
catalog unchanged. Check the legacy database write message and the
non-retryable `read_only` kind. Explicit read transactions on writable
handles retain their existing restrictions. These cases extend existing
fixtures without changing timeouts, isolation or features.
