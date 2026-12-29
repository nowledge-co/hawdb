# Relational transaction outcome sizing, in-place insert prep, and inline PK positions (#2163)

Owner: `relational::tests::relational_small_column_positions_and_inplace_insert_preserve_isolation_and_accounting` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::tests::relational_small_column_positions_and_inplace_insert_preserve_isolation_and_accounting`

Protects the `apply_transaction_inner_source` and `apply_update_small`
allocation reductions introduced for #2163: exact `mutation_outcomes` capacity
sizing (`transaction.writes.len()`), in-place `INSERT` row validation and
overflow externalization when no checkpoint allocation tracker is active, and
stack-inline `SmallColumnPositions` (`<= 4` columns with `Vec` fallback for
wider primary keys or checkpoint allocation tracking).

Verifies inline vs heap selection, missing-column schema errors, exact
`mutation_outcomes.capacity() == 1` for single-write transactions, CoW snapshot
isolation and rollback when a later row in a multi-row insert fails validation,
and wide-PK update equivalence. No lane, profile, or persistent format changes.
