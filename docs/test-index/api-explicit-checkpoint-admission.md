# Explicit checkpoint, backup and compaction take governor memory admission (#2070)

Owner: `api::automatic_checkpoint::tests::explicit_admission`; `api::automatic_checkpoint::tests::report_staged_candidate_tracks_exact_owned_directory_not_preparing_phase`; `canonical::checkpoint_scan::tests::spilled_segment_decode_bounds_batch_memory_and_validates_framing_upfront` (hawdb-storage); `embedded_store::admission_wait_tests::typed_checkpoint_admits_once_on_a_one_cpu_governor`; `embedded_store::admission_wait_tests::cypher_checkpoint_in_an_admitted_query_runs_under_the_query_permit`; `embedded_store::admission_wait_tests::cypher_checkpoint_in_a_handle_query_below_the_floor_is_refused_before_any_work`; `embedded_store::admission_wait_tests::handle_explicit_checkpoint_requirement_is_the_refusal_line`; `embedded_store::admission_wait_tests::explicit_checkpoint_waiting_for_a_held_io_slot_suspends_nothing_and_lets_writers_commit`; `checkpoint_contracts::manual_checkpoint::embedded_checkpoint_retains_foreground_io_refusal_and_refunds` (hawdb-test-contracts); `runtime::progress_floor_tests` (hawdb-qos); `tests::verify_staged_candidates_accounts_for_exact_owner_dir_and_rejects_leaks` (hawdb-qualification); `tests/row_page_compaction.rs::row_page_compaction_admits_before_building_and_shares_shadow_capacity`; `docs/tla/HawDBRuntimeAdmission.tla`
Lane: `//:hawdb_unit_checkpoint_lifecycle_tests` (existing lane of `api::automatic_checkpoint::tests::*`); `//crates/storage:hawdb_storage_tests` (existing storage lane); `//:hawdb_unit_general_tests` (existing required native general lane); `//crates/qos:hawdb_qos_tests` (existing qos lane); `//crates/qualification:hawdb_qualification_misc_tests` (existing qualification lane); `//:hawdb_unit_row_page_compaction_admission_tests` (existing); `//docs/tla:HawDBRuntimeAdmission_check` (existing model check)
Replay: `cargo test --locked -p hawdb --lib explicit_admission`; `cargo test --locked -p hawdb --lib report_staged_candidate_tracks_exact_owned_directory_not_preparing_phase`; `cargo test --locked -p hawdb-storage --lib spilled_segment_decode_bounds_batch_memory_and_validates_framing_upfront`; `cargo test --locked -p hawdb --lib typed_checkpoint_admits_once`; `cargo test --locked -p hawdb --lib cypher_checkpoint`; `cargo test --locked -p hawdb --lib explicit_checkpoint_requirement_is_the_refusal_line`; `cargo test --locked -p hawdb --lib explicit_checkpoint_waiting_for_a_held_io_slot`; `cargo test --locked -p hawdb-test-contracts --test checkpoint_contracts embedded_checkpoint_retains_foreground_io_refusal`; `cargo test --locked -p hawdb-qos --lib progress_floor`; `cargo test --locked -p hawdb-qualification verify_staged_candidates_accounts_for_exact_owner_dir_and_rejects_leaks`; `cargo test --locked -p hawdb --test row_page_compaction admits_before_building`; `bazel test //docs/tla:HawDBRuntimeAdmission_check`

An explicit `Database::checkpoint` used to prepare with a default work
context: no checkpoint stage was charged to the runtime governor. Explicit
checkpoint, settle, backup and both relational compactions (and
`ConcurrentDatabase::checkpoint`, `EmbeddedStoreHandle::checkpoint`) are now
admitted as Foreground maintenance with a memory controller: a 64 KiB owner
(the compaction allowance for compaction; the embedded handle's former
blocking-operator memory plus columnar shadow allowance is gone, see below),
the planner's estimate as
the incremental ceiling, every allocation charged at Foreground priority.
Its one I/O slot is reserved by the admission for the whole operation
(task-scoped, as the typed maintenance permit it replaced did): a held
Foreground I/O slot is waited for inside the admission, under the caller's
wait policy, before the automatic owner is suspended or any store guard is
taken, and the wait ends in the typed retryable `io_saturated` refusal with
`waited` set. The handle regression pins that such a wait suspends nothing,
lets a concurrent writer commit and completes once the slot is released;
with wave-scoped slots it was admitted at once and waited at its first
physical wave, owner suspended and write guard held, forever on a default
context.

The family pins, on pinned governors and a durable store without an
automatic owner: a budget nearly held by another permit refuses
`checkpoint_context(Refuse)` with the typed retryable
`RuntimeAdmissionRefused` (`memory_saturated`, `waited` unset), publishes
nothing, does not poison, leaves admitted memory at the other permit's, and a
retry after release succeeds; an idle governor whose dynamic budget is below
the checkpoint's measured peak working memory (capacity and availability
above it) completes the checkpoint through the incremental progress floor,
while the same store with another active task returns
`ResourceBudgetExceeded` (`checkpoint_working_memory`) from a mid-checkpoint
charge, unpoisoned; on a one-CPU governor with its slot held, `Refuse`
returns at once, a 50 ms wait returns the refusal with `waited` set after at
least 50 ms, and an unset policy waits for a slot released after 200 ms and
succeeds; `backup_to_context` and both `compact_*_context` refuse typed (the
row-page compaction's former `Storage("... admission denied")` is now
`RuntimeAdmissionRefused`); a queued `ConcurrentDatabase::checkpoint_context`
holds no writer coordinator and checkpoints a fresh source after admission;
synchronous schema checkpoints (`CheckpointAdmission::Exempt`) are never
admitted or refused and record their peak working memory in
`Database::synchronous_schema_checkpoint_memory_report`. The embedded handle
admits exactly once on a one-CPU governor (no nested permit). The qos cases
pin the incremental floor: a sole running Foreground owner may exceed the
dynamic budget up to sensed availability and never capacity; another active
Foreground or Background task, or a Background owner, sees the ordinary
budget. The TLA model adds `Grow` and `SharedGovernorNeverGrowsAboveBudget`;
dropping `SoleOwner` from `GrowFloorAdmits` reports
`BudgetOvercommitOnlyFromIdle`. Each case takes well under a second. No new
lane, profile or timeout.

Admission comes first (follow-up): every explicit path plans on a snapshot
and waits for admission (plain `admit_waiting`) holding no runtime guard or
store lock and without suspending the automatic owner, then suspends the
owner and captures the real source. `a_queued_explicit_checkpoint_does_not_suspend_the_automatic_owner`
pins that an Unbounded `checkpoint_context` queued behind a held one-CPU slot
leaves `suspensions == 0` and completes once the slot frees.
`concurrent_checkpoint_raises_its_ceiling_for_a_source_that_grew_while_queued`
writes 256 KiB of nodes while a `ConcurrentDatabase::checkpoint_context` is
queued: the checkpoint completes on the otherwise idle governor with exactly
the planning and owner admissions, and the report shows one ceiling raise and
a final working ceiling above the planned one
(`RuntimeMaintenanceWork::raise_working_ceiling`, pinned in qos by
`raising_the_working_ceiling_rebinds_without_a_new_admission`).
`the_post_publication_adopt_step_is_metered` checkpoints a store with an
append table and records a non-zero `adopt_last_peak_bytes`; the adopt step
follows manifest publication, so it is metered and never refused. Cypher
`CHECKPOINT` inside an admitted handle query charges its memory to the
query's permit with its I/O unmetered, admits nothing beyond the query's own
planning and execution admissions, and cannot wait for itself on one CPU.

`unbounded_checkpoint_queued_behind_handoff_memory_completes` is the
end-to-end case: the owner is paused at publication holding its 64 KiB owner
charge, the governor is shrunk so capacity and budget are that charge plus
32 KiB (no room for the 64 KiB planning admission even under the progress
floor), an Unbounded `checkpoint_context` queues behind it holding no
suspension, and once the owner resumes, reaches Handoff, adopts it and
retires, the queued checkpoint completes within 20 s. Holding the frontend's
runtime read guard while queued makes it time out after 20 s (verified): the
owner adopts an unattended handoff itself only while no runtime guard is
held. `queued_concurrent_checkpoint_lets_writers_commit` pins the same
invariant for the writer coordinator: while an Unbounded
`ConcurrentDatabase::checkpoint_context` is queued behind a held one-CPU
slot, a writer thread commits 32 times through the same handle (each within
20 s), the checkpoint stays queued, and it completes once the slot frees.
Holding the commits lock across the admission wait starves the writer
(verified: timeout after 20 s).


Working-memory floor (#2081 / #2091): explicit work reserves
`CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES` with its owner charge, queued as one
request (`RuntimeGovernor::admit_incremental_maintenance_with_floor_waiting`).
`explicit_work_below_the_floor_is_refused_at_once_not_retryable_holding_nothing`
pins that on a governor whose capacity is 1 MiB below the floor, `checkpoint`,
`checkpoint_context(Unbounded)`, settle (with a pending schema checkpoint),
`backup_to_context` and both compactions on `Database`, and `checkpoint` /
settle on `ConcurrentDatabase`, return `RuntimeAdmissionRefused`
(`memory_saturated`, not retryable, `waited` unset, `available` = capacity)
well within the 5 s default wait, with no admission made (not even planning),
nothing held, nothing published and the handle unpoisoned;
`typed_checkpoint_below_the_floor_is_refused_at_once_not_retryable` pins the
same for `EmbeddedStoreHandle`.
`crowded_explicit_work_above_the_floor_is_refused_retryably_then_completes`:
capacity = the largest owner charge (a compaction allowance) + floor + 8 MiB,
with all but 16 KiB held by another task, checkpoint, backup
and both compactions refuse retryably under `Refuse`, a 50 ms wait refuses
with `waited` set, and the default wait is admitted once the memory frees
and completes, returning owner, floor and leases.
`the_unused_floor_is_released_once_the_checkpoint_is_published`: the governor
holds exactly the floor after admission and, after publication with the
admission still alive, only the owner charge plus live allocations. The
mid-checkpoint `ResourceBudgetExceeded` cases capture and plan a bounded live
delta of long relational keys. Their independently charged key allocations
exceed the production floor after an oversized canonical node is written;
the refusal carries the governor's `retryable` (true when crowded out). The qos case
`waiting_floor_admission_queues_for_owner_and_floor_together` pins the
waiting form, including the process-policy reservation split.
Replay: `cargo test --locked -p hawdb --lib floor`; `cargo test --locked -p hawdb-qos --lib waiting_floor`.

One requirement, and the Cypher `CHECKPOINT` permit rule (#2070 review):
explicit checkpoint and settle need exactly
`CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES` of governor capacity on `Database`,
`ConcurrentDatabase` and `EmbeddedStoreHandle`, the automatic owner's
requirement, reported by `explicit_checkpoint_capacity_required_bytes()`.
`explicit_checkpoint_requirement_is_the_refusal_line` (Database,
ConcurrentDatabase) and `handle_explicit_checkpoint_requirement_is_the_refusal_line`
pin that capacity = requirement checkpoints and requirement - 1 is refused at
once (`memory_saturated`, not retryable, `requested` = requirement).
`cypher_checkpoint_under_a_permit_below_the_floor_is_refused_before_any_work`
runs `CHECKPOINT` under a query permit of floor - 1 bytes on `Database` and
`ConcurrentDatabase`, and under a governed context with no memory reservation:
each returns the non-retryable query-scoped `ResourceBudgetExceeded` stating
"a query that runs CHECKPOINT needs a permit with at least 67108864 bytes of
memory (has N)", with no admission beyond the caller's, no file written (every
file and length under the store unchanged), the commit and checkpoint epochs
unchanged and the handle unpoisoned; a floor-sized permit then checkpoints.
`cypher_checkpoint_in_a_handle_query_below_the_floor_is_refused_before_any_work`
does the same through an `EmbeddedStoreHandle` query whose context caps the
reservation, then checkpoints with the handle's own permit (a `CHECKPOINT`
query is now admitted with the floor as its memory). Without the gate both
refusal cases fail: the query returns `Ok` and checkpoints (verified).

Post-refusal staged-candidate accounting (#2274):
`AutomaticCheckpointReport::staged_candidate_dir` (and `staged_candidate`)
exposes the exact `.checkpoint.<gen>.prepare` directory path leased by the
automatic checkpoint owner — acquired immediately before `create_dir` and
cleared only after publication or discard removes that directory (remaining
`None` during `Phase::Preparing` before any directory exists).
`verify_clean_after_refusal` matches scanned directories by exact path identity
across before/after owner snapshots (with one re-check for transient owner
candidates), rejecting any leaked explicit-checkpoint directory even while the
owner is in `Phase::Preparing` with no directory or owns a different generation.
Verified by `report_staged_candidate_tracks_exact_owned_directory_not_preparing_phase`,
`verify_staged_candidates_accounts_for_exact_owner_dir_and_rejects_leaks`,
and `spilled_segment_decode_bounds_batch_memory_and_validates_framing_upfront`
(bounding decoded property-spill batch memory to 4 MiB per canonical segment
batch while preserving upfront full-segment framing validation).
