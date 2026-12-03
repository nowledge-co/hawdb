# Checkpoint catch-up charges its builder units to local QoS in groups (#2163)

Owner: `background::checkpoint::batch_tests` (the `grouped_*`, `failed_classification_ends_its_group_abandoned_without_progress`, `competing_background_work_takes_the_operation_at_a_group_boundary` and `dropping_a_grouped_context_ends_its_open_group`, `a_group_past_its_time_cap_ends_at_the_next_builder_unit`, `group_stats_record_how_long_each_group_held_the_slot`, `a_blocked_io_wave_does_not_hold_the_groups_qos_slot`, `a_live_outer_unit_keeps_the_group_accounted_across_group_boundaries`, `an_abandoned_builder_unit_fails_its_group_and_is_not_progress`, `an_io_wave_does_not_end_a_group_with_a_live_unit`, `grouped_deadline_is_checked_at_every_group` tests); `store::graph_checkpoint_candidate::unit_qos_tests::catch_up_parked_in_an_io_wave_releases_the_local_qos_slot`; `thread_admission_tests` (hawdb-qos); `store::graph_checkpoint_candidate::unit_qos_tests::grouped_catch_up_stops_at_the_first_builder_unit_after_cancellation_and_resumes`; `api::automatic_checkpoint::tests::qos_units` (including `commit_wait_counters_count_the_barrier_and_no_local_qos_admission`)
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane); `//crates/qos:hawdb_qos_tests` (existing qos unit lane); `//:hawdb_unit_checkpoint_lifecycle_tests` (existing lane of `api::automatic_checkpoint::tests::*`)
Replay: `cargo test --locked -p hawdb-storage --lib background::checkpoint::batch_tests`; `cargo test --locked -p hawdb-qos --lib thread_admission`; `cargo test --locked -p hawdb-storage --lib unit_qos_tests`; `cargo test --locked -p hawdb --lib api::automatic_checkpoint::tests::qos_units`; `cargo run --locked --release --example checkpoint_catchup_bench -- <new-root> seconds=120 out=<dir>`

Catch-up replays single-row commits through about 3,400 builder units per
commit (one cloned key value or one pushed entry of a copied page each).
Charging every unit to the batched local admission was about a quarter of
catch-up CPU. A grouped work context (`with_grouped_units`, used by the
automatic owner's catch-up and by `catch_up_with_task_context`) charges up to
`CHECKPOINT_UNITS_PER_GROUP` (16) consecutive builder units as one accounted
unit, and a group also ends at its first builder unit after it has held the
local QoS slot for `CHECKPOINT_UNIT_GROUP_TIME_CAP` (2 ms, read from the
coarse monotonic clock); each builder unit is then a cancellation check, a
coarse clock read and one compare-exchange.

What the tests pin:

- Counts: 1,000 builder units are 63 accounted units (`units`), one
  admission, 63 unit telemetry pairs; `builder_units` counts all 1,000 once
  their groups end and progress reaches exactly 1,000, published per ended
  group (never more than one group late). The classification unit of
  `classify` is not progress.
- Cancellation: for every cut position inside and across groups no builder
  unit starts after the cancellation, and the stopped start ends the group
  and the batch (nothing stays charged). In a real catch-up of 200 commits,
  cancelling when the fifth group starts stops the catch-up at that builder
  unit (at most 4 groups of 16 ran), the candidate keeps its prefix and the
  resumed catch-up replays all 200 commits and publishes.
- Deadline and admission: admission at batch boundaries, now every 64
  groups; a task deadline at the start of every group, so a deadline is
  overrun by at most the rest of one group.
- Blocking: a grouped context ends its group before every I/O wave (a
  wrapper around the task's wave controller). With a wave controller that
  parks, the one-operation local QoS slot is free for competing background
  work while the builder (or a real catch-up, parked in its third wave)
  waits; the units before the wave are already published as progress.
  Removing the group end before waves fails both tests.
- The group's accounted unit stays charged between its builder units, so
  competing background work takes the operation only at a group boundary or
  after `release_unit_batch` (owners call it before they wait).
- Time cap: with a manual group clock, units within the cap join; the first
  unit at the cap ends the group after 3 builder units and opens the next;
  one long gap ends the next group at once; fast groups still end at 16.
  Removing the cap check fails it. The other grouped tests use a still
  clock so their counts do not depend on test speed.
- Diagnostics (unstable, doc-hidden, no compatibility guarantee): the
  process-wide group hold histogram
  (`hawdb_storage::background::unstable::checkpoint_unit_group_stats`), the
  writer thread's local QoS admissions
  (`hawdb_qos::unstable::take_thread_local_qos_admissions`; a commit
  requests none) and its time at the automatic checkpoint barrier and
  adoption (`hawdb::unstable::take_automatic_checkpoint_thread_waits`),
  which the benchmark reports per commit (`slow_commits.csv`) and as
  distributions (`waits`).
- A failed classified operation ends its group abandoned with no progress
  (failing the batch); dropping the last context ends an open group.

Not grouped: preparation and every other builder, whose units keep one
accounted unit each (`builder_units == units` there).

Custody (review of #2182): a grouped builder unit is live until it finishes
or is dropped, and its group's accounted unit (with the batch's slot) is held
while any unit is live. `a_live_outer_unit_keeps_the_group_accounted_across_group_boundaries`
keeps one outer unit alive across three full groups and an owner release:
the slot stays charged, only finished inner units are published, and the
group ends when the outer unit finishes. `an_abandoned_builder_unit_fails_its_group_and_is_not_progress`
drops one unit: its group ends abandoned with no progress, and a failed
operation's group with a live unit ends only when that unit ends.
`an_io_wave_does_not_end_a_group_with_a_live_unit` acquires a blocking wave
while a unit is live: the slot stays held through the wave, as for an
ungrouped live unit. Making a group end regardless of live units fails all
three.
