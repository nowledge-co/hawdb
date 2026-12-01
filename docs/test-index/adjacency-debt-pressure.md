# Constant-time adjacency debt in storage pressure (#2112)

Owner: api::tests::pressure_snapshot_cost; cow::tests::adjacency_consolidation_debt_tracks_every_mutation_path_and_snapshot
Lane: `//:hawdb_unit_general_tests` (existing required native general lane); `//crates/storage:hawdb_storage_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb --lib pressure_snapshot_cost`; `cargo test --locked -p hawdb-storage --lib adjacency_consolidation_debt_tracks_every_mutation_path_and_snapshot`; `cargo test --locked --release -p hawdb --lib storage_pressure_snapshot_cost_does_not_grow_with_relationships -- --ignored --nocapture`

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
that snapshots keep their own sums. A debug assertion also compares the two
after every bounded consolidation.

`storage_pressure_snapshot_cost_does_not_grow_with_relationships` is
`#[ignore]`d (it loads 200,000 relationships, release only): it prints the
p50 of 400 snapshots at 10k, 50k and 200k relationships, checkpointed and with
a 2,000-relationship delta, and requires 200k within 4x of 10k. No new lane,
profile or timeout.
