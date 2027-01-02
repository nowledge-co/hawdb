# Runtime schema migration registry apply through the embedded handle (Mem index rollout)

Owner: embedded_store::tests::system_schema_tests
Lane: `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb --lib -- embedded_store::tests::system_schema_tests::`

`EmbeddedStoreHandle::apply_schema_migration_registry_context` (and the plural
`apply_schema_migration_registries_context`) apply a `SchemaMigrationRegistry` to an
already-open store from a host maintenance thread. The family pins: a Cypher
`CREATE INDEX` migration on a checkpointed out-of-core durable store applies
versions 1 and 2, runs the post-schema checkpoint (`checkpointed`) and leaves
`StorageResidencyReport::unserved_graph_property_indexes` empty, also across
reopen; re-applying is a no-op (nothing applied, no checkpoint, same commit
epoch). Resident durable and in-memory stores apply without a checkpoint. A
read-only handle returns the report when nothing is pending and
`HawDBError::ReadOnly { operation: "apply_schema_migration_registry" }` when a
migration is pending, writing nothing (reopened writable, it is still pending).
On a one-CPU governor a held CPU slot makes the default context refuse at once
and a bounded admission wait end with `RuntimeAdmissionRefused` carrying the
time queued; cancelled, expired and queued-past-deadline contexts return
`RuntimeTaskStopped`; nothing is applied in either case. A call queued for
admission holds neither the store guard nor the exclusive database lease (a
writer on another thread takes the write access and commits meanwhile). Two
threads applying the same registry apply it exactly once; the other skips it
or gets the immediate, typed `BranchBusy { resource: "schema migration apply in
progress" }` (never a lock-timeout `Execution` error), and a call made while
another holds the per-handle apply guard is refused with it without queueing. Readers on other threads keep succeeding
with the same result while the registry applies. A migration that fails at execution
(a duplicate `CREATE TABLE` in a later migration) rolls back the whole batch:
no table, no index, no record, same commit epoch, handle usable, and a corrected
registry later applies every migration. Background maintenance is disabled in
the fixtures so only the apply's own checkpoint can build the projection. No
sleeps beyond 30 ms admission deadlines; no new lane, profile or timeout.

`checkpoint_failure_after_commit_is_reported_and_retried` pins that a
post-schema checkpoint failing after the migrations committed (injected via
`FailSystemSchemaCheckpoint`) returns `Ok` with the migrations applied,
`checkpointed == false` and a typed `checkpoint_error`, and that the next
apply publishes the projection. `Database::apply_schema_migration_registries`
keeps returning that failure as its error.

Single admission (#2070, #2101): the apply admits once, before the write access
and before any owner suspension, reserving the 64 KiB explicit checkpoint owner
charge, the checkpoint working-memory floor and the I/O slot; migration
statements run bound to the admission's incremental memory controller, and the
post-schema checkpoint runs under that admission.
`apply_capacity_requirement_is_the_refusal_line` pins
`schema_migration_apply_capacity_required_bytes()` equal to
`explicit_checkpoint_capacity_required_bytes()`: one byte below, refused at
once and non-retryably with nothing applied; at it, applied and checkpointed
with non-zero `explicit_last_peak_bytes`.
`apply_under_memory_pressure_is_refused_retryably_and_applies_nothing`,
`writable_apply_admits_exactly_once` (one governor admission, one admitted
explicit checkpoint run),
`apply_waiting_for_a_held_io_slot_suspends_nothing_and_lets_writers_commit`
(bounded; background-maintenance feature),
`oversized_record_checkpoint_refusal_is_typed_and_retried` (a refused charge
beyond the floor is a retryable `ResourceBudgetExceeded` in
`checkpoint_error`, handle not poisoned, the next apply checkpoints) and
`read_only_apply_reserves_no_checkpoint_floor`.
