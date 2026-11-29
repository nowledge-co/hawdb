# Explicit checkpoint, backup and compaction take governor memory admission (#2070)

Owner: `api::automatic_checkpoint::tests::explicit_admission`; `embedded_store::admission_wait_tests::typed_checkpoint_admits_once_on_a_one_cpu_governor`; `runtime::progress_floor_tests` (hawdb-qos); `tests/row_page_compaction.rs::row_page_compaction_admits_before_building_and_shares_shadow_capacity`; `docs/tla/HawDBRuntimeAdmission.tla`
Lane: `//:hawdb_unit_checkpoint_lifecycle_tests` (existing lane of `api::automatic_checkpoint::tests::*`); `//:hawdb_unit_general_tests` (existing required native general lane); `//crates/qos:hawdb_qos_tests` (existing qos lane); `//:hawdb_unit_row_page_compaction_admission_tests` (existing); `//docs/tla:HawDBRuntimeAdmission_check` (existing model check)
Replay: `cargo test --locked -p hawdb --lib explicit_admission`; `cargo test --locked -p hawdb --lib typed_checkpoint_admits_once`; `cargo test --locked -p hawdb-qos --lib progress_floor`; `cargo test --locked -p hawdb --test row_page_compaction admits_before_building`; `bazel test //docs/tla:HawDBRuntimeAdmission_check`

An explicit `Database::checkpoint` used to prepare with a default work
context: no checkpoint stage was charged to the runtime governor. Explicit
checkpoint, settle, backup and both relational compactions (and
`ConcurrentDatabase::checkpoint`, `EmbeddedStoreHandle::checkpoint`) are now
admitted as Foreground maintenance with a memory controller: a 64 KiB owner
(the compaction allowance for compaction, blocking-operator memory plus the
columnar shadow allowance for the embedded handle), the planner's estimate as
the incremental ceiling, every allocation charged at Foreground priority.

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
