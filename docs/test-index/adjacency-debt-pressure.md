# Constant-time adjacency debt in storage pressure (#2112)

Owner: api::tests::pressure_snapshot_cost; cow::tests::adjacency_consolidation_debt_tracks_every_mutation_path_and_snapshot; store::tests::planning_walk_corrects_adjacency_debt_drifted_high_per_direction; store::tests::adjacency_debt_drifted_low_saturates_instead_of_wrapping_then_walk_corrects_it; store::tests::adjacency_debt_saturation_count_survives_emptying_refilling_and_replacing_the_map
Lane: `//:hawdb_unit_general_tests` (existing required native general lane); `//crates/storage:hawdb_storage_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb --lib pressure_snapshot_cost`; `cargo test --locked -p hawdb-storage --lib adjacency_consolidation_debt_tracks_every_mutation_path_and_snapshot`; `cargo test --locked -p hawdb-storage --lib adjacency_debt_` (also with `--release`); `cargo test --locked --release -p hawdb --lib storage_pressure_snapshot_cost_does_not_grow_with_relationships -- --ignored --nocapture`

`storage_pressure_snapshot()` reports `adjacency_debt_entries` from sums the
adjacency maps maintain on every posting change
([#2112](https://github.com/nowledge-co/hawdb/issues/2112)), instead of
building a consolidation plan that walks every adjacency group. The walk stays
as the consolidation planner and as the test oracle; every walk adds the
groups it visits to a counter.

`storage_pressure_snapshot_visits_no_adjacency_groups` takes 64 snapshots of a
materialized store with 2,000 relationships and a hub carrying consolidation
debt: the counter does not move, and every snapshot reports the walked,
non-zero debt. With the pressure read switched back to the walk it visits
270,784 groups. `maintained_adjacency_debt_matches_walk_through_commits_checkpoint_reopen_and_branch`
checks maintained debt == pressure snapshot == walk after hub inserts under a
held reader, relationship updates, deletes, detach deletes of leaves and of a
hub, a rolled-back transaction (unchanged), partial and full bounded
consolidation, checkpoint adoption, reopen with WAL replay, and branch
creation, selection and writes, in materialized and out-of-core modes. The
storage case drives a `CowSegmentedMap` of real postings through 8,000 seeded
insert/remove/get_mut/entry/retain/consolidate steps with live snapshots and
checks the maintained sum against the per-posting walk after every step, and
that snapshots keep their own sums.

Drift guard: every consolidation planning walk compares each direction's
maintained total with what it walked. Debug builds assert; release builds
correct the total to the walked value (a pending offset folded into the total
by the next write) and count it. Subtractions use `checked_sub`: debug builds
assert, release builds saturate at zero instead of wrapping to a huge total
(which would max out storage pressure) and count it. Both counts surface as
`GraphStore::adjacency_debt_corrections()` and
`Database::adjacency_debt_corrections()`; nonzero means a maintenance bug.
`planning_walk_corrects_adjacency_debt_drifted_high_per_direction` drifts the
outgoing total 1,000 high and the incoming 100 low: one planning walk
restores both exactly (2 corrections), the pressure snapshot reports the
walked value, later writes stay exact, and consolidation leaves zero debt
with no further corrections. `adjacency_debt_drifted_low_saturates_instead_of_wrapping_then_walk_corrects_it`
drifts the incoming total to 1, below one sink's own debt: the next write to
that sink saturates (1 correction, sane snapshot value), the planning walk
restores the other sink's lost debt exactly (2), and later writes stay exact.
`adjacency_debt_saturation_count_survives_emptying_refilling_and_replacing_the_map`
saturates once, then empties the map, inserts into the empty map, and replaces
the whole map the way out-of-core checkpoint adoption does: the saturation
count, shared by every clone of the map, never drops (RED with a fresh counter
on replacement: 0 instead of 2).
Both suppress the debug assertions with a thread-local test hook
(`expect_maintained_weight_drift_for_test`) and also pass in release.

The initial load checks creation of both endpoint indexes. The delta reuses them.
`storage_pressure_snapshot_cost_does_not_grow_with_relationships` is
`#[ignore]`d (it loads 200,000 relationships, release only): it prints the
p50 of 400 snapshots at 10k, 50k and 200k relationships, checkpointed and with
a 2,000-relationship delta, and requires 200k within 4x of 10k. No new lane,
profile or timeout.

The rollback comparison suspends automatic checkpointing through the first
close. An out-of-core checkpoint adopted between samples can legitimately
clear the debt. The test still exercises bounded consolidation, an explicit
checkpoint, WAL recovery, full consolidation and branch selection.
