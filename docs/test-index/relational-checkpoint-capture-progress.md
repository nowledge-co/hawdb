# A checkpoint after an overlapping drain fits one capture and its refusals are typed (#2065)

Owner: api::automatic_checkpoint::tests::relational_live_overlay::overlapping_drain; api::automatic_checkpoint::tests::relational_live_overlay::large_commit::a_commit_larger_than_the_whole_envelope_is_rejected_with_its_size_and_writes_nothing; api::automatic_checkpoint::tests::relational_live_overlay::live_overlay_pressure_uses_the_shared_soft_and_capacity_boundaries; hawdb_storage::relational::row_page::snapshot::tests::live_admission_charges_the_recovery_delta_with_the_overlay; hawdb_storage::relational::row_page::live::tests; hawdb_core::error::checkpoint_capture_limit_tests; hawdb_core::error::code_tests; hawdb_storage::store::relational_row_pages::tests::checkpoint_capture_and_planner_charge_the_memory_reservation; hawdb_storage::relational::row_page::live::tests::checkpoint_capture_charges_its_memory_before_growing; hawdb_storage::background::checkpoint::charge::tests
Lane: `//:hawdb_unit_checkpoint_headroom_controls_tests` (existing owner of `relational_live_overlay::*` outside `large_commit`); `//:hawdb_unit_checkpoint_large_commit_tests` (existing); `//crates/storage:hawdb_storage_tests` and `//crates/core:hawdb_core_tests` (existing crate unit lanes)
Replay: `cargo test --locked -p hawdb --lib overlapping_drain`; `cargo test --locked -p hawdb --lib relational_live_overlay`; `cargo test --locked -p hawdb-storage --lib live_admission_charges_the_recovery_delta`; `cargo test --locked -p hawdb-core checkpoint_capture_limit`; `cargo test --locked -p hawdb-storage --lib charge`

A drain folds the overlay it captured into a new base and replays the
commits made while it ran into a recovery delta under that base; the next
checkpoint captures the delta and the live overlay in one bounded capture.
Live admission used to charge only the overlay, so after a drain was
abandoned (an explicit checkpoint, backup or compaction suspends the owner)
the debt reached a delta plus a full overlay, and the explicit checkpoint and
every automatic retry were refused with an untyped `Storage` error
(`relational row checkpoint admission failed: ...`) until the owner's
circuit stopped. `overlapping_drain` reproduces that without timing: the
owner's seal probe holds drain 1 (age-triggered after one commit, over a
checkpointed table that sizes its memory admission) while the overlay fills,
lets it publish, holds drain 2 over the delta while writers fill to the
capacity boundary, then abandons it; the explicit checkpoint and the owner's
retry must both publish, keep every row and reopen. On main both were
refused (`checkpoint change set contains 100001 distinct keys, exceeding
limit 100000`; delta 52,500 entries plus 55,000 live).

Admission now charges the recovery delta's recorded entries and resident
bytes with the overlay (storage unit test, including that commits without
row changes still pass beside an over-envelope delta), capacity waits use the
same base-relative pairs, and the checkpoint capture (and the row-page
planner's per-table change set) is bounded at twice the live limits, which
holds every admitted debt and a pre-fix debt of two envelopes. A store left
over-envelope by v0.41.0 (delta 52,500 plus 55,000 live entries, recovered
as one 107,500-entry delta) was checked by hand to fold in one explicit
checkpoint; no committed test can write that pre-fix state. Any `RelationalRowPageCheckpointError::Admission` that remains is
`HawDBError::CheckpointCaptureLimitExceeded` (code
`checkpoint_capture_limit_exceeded`, not retryable, not poisoning) whose
Display is byte-for-byte the old `storage error: ...` text. The large-commit
test runs without the `settle_pending_schema_checkpoints()` workaround added
for this issue. `overlapping_drain` takes about 55 s in the optimized test
profile.

The capture's key set and change vector, the per-table regrouping and the
row-page planner's change set are charged to the checkpoint work context's
runtime memory reservation before they grow (`CheckpointMemoryCharge`, chunked
reservations held until planning ends). A reservation smaller than the capture
refuses it before any row is resolved, as `ResourceBudgetExceeded`
(`MemoryBytes`, owner `relational row checkpoint capture` or `... planner`),
never `Storage`; on a classified context it is recorded as the retryable
memory denial the automatic owner defers on and retries after its backoff.
Contexts without a memory controller (the explicit `Database::checkpoint`)
charge nothing, as for every other checkpoint stage.
