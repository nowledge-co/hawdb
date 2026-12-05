# Derived checkpoint working-memory floor, per-source charges and up-front admission (#2081)

Owner: `api::automatic_checkpoint::tests::working_memory_floor`; `embedded_store::checkpoint_stall_tests::handle_reports_capacity_below_floor_at_open_before_any_attempt`; `canonical::checkpoint_floor::tests`; `background::checkpoint::attribution::tests`; `runtime::maintenance::incremental_tests::incremental_floor_is_admitted_up_front_and_drawn_on_before_the_governor` (hawdb-qos); `store::relational_row_pages::tests::checkpoint_memory_refusal_carries_the_governor_retryability`; `error::resource::tests::resource_refusal_is_retryable_only_when_marked_by_its_raiser` (hawdb-core); `error_tests::retryable_resource_refusal_carries_the_retryable_key` (bindings/ffi); `tests::small_mixed_soak_emits_non_production_typed_evidence`, `tests::mixed_soak_refuses_a_runtime_budget_below_two_checkpoint_floors` (hawdb-qualification)
Lane: `//:hawdb_unit_checkpoint_lifecycle_tests` (existing lane of `api::automatic_checkpoint::tests::*`); `//crates/storage:hawdb_storage_tests` (existing storage unit lane); `//crates/qos:hawdb_qos_tests` (existing qos unit lane); `//crates/core:hawdb_core_tests` (existing core unit lane); existing FFI and qualification crate lanes
Replay: `cargo test --locked -p hawdb --lib working_memory_floor`; `cargo test --locked -p hawdb --lib measure_uncharged_checkpoint_heap -- --ignored --nocapture --test-threads 1`; `cargo test --locked -p hawdb-storage --lib checkpoint_floor attribution checkpoint_memory_refusal_carries`; `cargo test --locked -p hawdb-qos --lib incremental_floor`; `cargo test --locked -p hawdb-core --lib resource_refusal_is_retryable`; `cargo test --locked -p hawdb-qualification small_mixed_soak mixed_soak_refuses`

`CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES` is derived from the canonical segment
and spill configuration plus the owner and planning charges
(`CanonicalCheckpointWriterFloor`); `floor_terms_follow_the_segment_and_spill_configuration`
and `floor_constant_is_the_sum_of_its_derived_terms` pin the formula and that
it follows `target_segment_bytes`. Test-only `CheckpointChargeLedger` wraps the
owner's memory controller and attributes every permit to the stage marked by
`CheckpointChargeScope` (row capture, row planner, writer records, writer keys,
writer metadata, other writer state, projection, artifacts, row publication,
bootstrap, catch-up). The sweep scales canonical nodes (1x = the sweep
governor's bytes in 4 KiB nodes) and changed relational rows (2048 at 1x)
together at 1x, 2x, 4x and 8x on a governor of the floor plus an 8 MiB margin:
the fixed sources' peaks stay within the floor (a writer buffer that grew
across segments fails at 2x), the row capture and planner each stay within the
#2065 capture limit, and every checkpoint completes. The owner refuses every
round before planning, typed and not retryable, when governor capacity is below
the floor; a crowded-out floor admission is retryable and completes once memory
frees, and the unused floor returns at publication. The qos test covers the
up-front floor: crowd-proof up to its size, refused at once above capacity,
retryable when crowded, returned on release and as leases drop.
`measure_uncharged_checkpoint_heap` compares the process heap (a unit-test-only
counter on the lib test binary's allocator) with the governor charges per
stage; see `docs/CHECKPOINT_WORKING_MEMORY_FLOOR.md`.

Oversized records (#2081 round 2): one node of about 12 MB (200 inline
60,000-byte properties), larger than the 4 MiB target and within the 16 MiB
maximum record, needs about 24 MB. With a reduced test floor: (a) a governor of floor + 16 MiB admits the extra memory
before buffering and completes; (b) the same governor crowded by a competing
retained reservation refuses it retryably, the owner holds 0 bytes (no owner
charge, floor or lease), a foreground admission succeeds, and the checkpoint
completes once the reservation drops; (c) floor + 2 MiB refuses it not
retryably. `AutomaticCheckpointReport::last_oversized_record` names the node,
its size and the bytes needed in each case. `writer_record_term_is_reachable`
reaches the 3 x target record-buffer term (first node record of about
32.7 KB, then 118,000 minimal nodes). A separate case verifies that the same
record fits within the production floor. The flags: `capacity_below_checkpoint_floor`
is reported right after open/governor replacement before any attempt
(Database, ConcurrentDatabase, handle); `budget_below_checkpoint_floor`
follows a simulated drop of sensed availability, the owner is refused
retryably until it stalls, and completes once availability recovers.
The mixed soak refuses a runtime memory budget below two checkpoint floors
at configuration time (#2121), naming the minimum, instead of failing when a
checkpoint is refused mid-run.
