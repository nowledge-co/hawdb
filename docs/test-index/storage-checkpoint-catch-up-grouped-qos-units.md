# Checkpoint catch-up charges its builder units to local QoS in groups (#2163)

Owner: `background::checkpoint::batch_tests` (the `grouped_*`, `failed_classification_ends_its_group_abandoned_without_progress`, `competing_background_work_takes_the_operation_at_a_group_boundary` and `dropping_a_grouped_context_ends_its_open_group` tests); `store::graph_checkpoint_candidate::unit_qos_tests::grouped_catch_up_stops_at_the_first_builder_unit_after_cancellation_and_resumes`; `api::automatic_checkpoint::tests::qos_units`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane); `//:hawdb_unit_checkpoint_lifecycle_tests` (existing lane of `api::automatic_checkpoint::tests::*`)
Replay: `cargo test --locked -p hawdb-storage --lib background::checkpoint::batch_tests`; `cargo test --locked -p hawdb-storage --lib unit_qos_tests`; `cargo test --locked -p hawdb --lib api::automatic_checkpoint::tests::qos_units`; `cargo run --locked --release --example checkpoint_catchup_bench -- <new-root> seconds=120 out=<dir>`

Catch-up replays single-row commits through about 3,400 builder units per
commit (one cloned key value or one pushed entry of a copied page each).
Charging every unit to the batched local admission was about a quarter of
catch-up CPU. A grouped work context (`with_grouped_units`, used by the
automatic owner's catch-up and by `catch_up_with_task_context`) charges up to
`CHECKPOINT_UNITS_PER_GROUP` (16) consecutive builder units as one accounted
unit; each builder unit is then a cancellation check and one
compare-exchange.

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
- Deadline and admission: checked at batch boundaries, now every 64 groups
  (at most 1,024 builder units) instead of every 64 builder units.
- The group's accounted unit stays charged between its builder units, so
  competing background work takes the operation only at a group boundary or
  after `release_unit_batch` (owners call it before they wait).
- A failed classified operation ends its group abandoned with no progress
  (failing the batch); dropping the last context ends an open group.

Not grouped: preparation and every other builder, whose units keep one
accounted unit each (`builder_units == units` there).
