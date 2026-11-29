# Pending schema checkpoint settled off the first row-writing commit (#2063)

Owner: `api::automatic_checkpoint::tests::schema_checkpoint_settle`; `embedded_store::tests::schema_checkpoint_settle_tests`
Lane: `//:hawdb_unit_checkpoint_lifecycle_tests` (existing lane of `api::automatic_checkpoint::tests::*`); `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb --lib schema_checkpoint_settle`

Empty-table DDL leaves its relational schema checkpoint pending (#1942); the
row live view cannot hold rows of such a table, so, if it is still pending,
the first commit that writes a row there runs it synchronously. The family
pins that the automatic checkpoint owner settles a pending (not deferred)
schema checkpoint soon after the DDL with neither the age nor a pressure
trigger due (max age 3600 s), so the first row write publishes no checkpoint,
and that a second DDL is settled again; that without an owner
(`RuntimeCapability::BackgroundMaintenance` off) the first row write still
runs it synchronously; and that `settle_pending_schema_checkpoints` on
`Database`, `ConcurrentDatabase` and `EmbeddedStoreHandle` (and its
`_context` variant) runs exactly one checkpoint when one is pending, returns
`false` and publishes nothing otherwise (fresh, in-memory, settled read-only
handles), refuses a read-only handle that replayed one with the explicit
checkpoint's error, and refuses a stopped task before admission. The handle
call quiesces a running owner before its admission, so it never competes
with an owner attempt settling the same checkpoint. The Python binding's
`Database.settle_pending_schema_checkpoints` is covered by
`bindings/python/tests/test_file.py::test_settle_pending_schema_checkpoints`
(`//bindings/python:hawdb_python_tests`).

The owner makes it due once per checkpoint base, so a refused attempt does not
spin; `relational_schema_pending::background_checkpoints_do_not_spin_on_a_deferred_schema_checkpoint`
keeps guarding that. Tests of the synchronous deferral itself
(`relational_row_dirty_budget::empty_table_ddl_waits_and_indexing_existing_rows_checkpoints`,
`system_schema_registry::batched_system_schema_registries_publish_one_commit_and_no_checkpoint`,
`system_schema_registry::deferred_system_schema_crash_child`, the power-loss
`batched_system_schema_registries_are_whole_or_absent_across_power_loss`)
now disable the owner; `relational_live_overlay::live_overlay_drains_publish_a_deferred_schema_checkpoint`
and the spin test suspend it while they set the pending state up; the
`large_commit` cases that install owner probes or count completed checkpoints
after a `CREATE TABLE`, and the `search_epoch_advance_tests` fixture (whose
admitted advance would otherwise meet the owner's I/O admission), settle it
explicitly first. No new lane, profile or timeout.
