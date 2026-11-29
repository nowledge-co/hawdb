# Memory-refused checkpoint owner releases its memory and reports a stall (#2081)

Owner: `api::automatic_checkpoint::tests::memory_denial_release`; `embedded_store::checkpoint_stall_tests`; `embedded_store::checkpoint_stall_measure`; `api::automatic_checkpoint::tests::planning_retry::permanently_denied_retries_traverse_an_unchanged_source_only_once`; `api::automatic_checkpoint::tests::planning_recovery::permanent_allocation_denial_preserves_source_and_allows_manual_checkpoint`
Lane: `//:hawdb_unit_checkpoint_lifecycle_tests` (existing lane of `api::automatic_checkpoint::tests::*`); `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb --lib memory_denial_release`; `cargo test --locked -p hawdb --lib checkpoint_stall_tests`; `HAWDB_2081_MEASURE_SECS=30 cargo test --locked -p hawdb --lib checkpoint_stall_measure -- --ignored --nocapture`

A preparation round refused working memory must release all of that round's
memory before the owner defers: the paused frame, its retained-memory leases
and the 64 KiB owner charge. The WAL/delta and the scalar planning estimate
stay, and the next round re-prepares from scratch. Before the fix, a 3 MiB
governor with 2048 nodes deferred about 300 times in 30 s, never completed,
kept about 1.2-1.3 MB admitted between rounds and refused foreground handle
writes with `memory_saturated`.

`memory_denial_release` freezes the owner's backoff clock (frontend test
clock), so every round is started by the test: with a 3 MiB governor and
2048 1 KiB nodes the governor admits 0 bytes between rounds, a 2 MiB
foreground mutation admission and a write succeed, each backoff is exactly
`memory_retry_delay(n)`, and `Database::automatic_checkpoint_stall` reports
the consecutive count and `stalled` from the eighth denial on; a manual
checkpoint clears it. The transient case holds a competing retained
reservation on a 64 MiB governor, stalls by the 60 s window after three
denials, then completes once the reservation drops and resets the counter,
`stalled` and the backoff. A pure test pins the doubling-to-5 s delay and
ties `CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES` to four default canonical target
segments. `checkpoint_stall_tests` drives the same stall through
`EmbeddedStoreHandle::automatic_checkpoint_stall` with real handle writes
(about 2.1 MiB of admission each), and checks
`capacity_below_checkpoint_floor` for 3 MiB (true) and 64 MiB (false)
governors.

`unrelated_wal_generation_change_keeps_stall_and_backoff`
makes the next submit see another WAL generation with no published
checkpoint (as after an immutable-root WAL handoff) and checks the stall and
backoff are unchanged, then that an explicit checkpoint clears them. The
backoff now caps at 5 s and resets only on a published checkpoint or a
replaced governor.

`checkpoint_stall_measure` is `#[ignore]`d: it reports preparation rounds,
completions, owner-held bytes per 200 ms sample, handle write outcomes and
process CPU for a 3 MiB governor and 2048 x 1 KiB nodes over
`HAWDB_2081_MEASURE_SECS` (default 30). It uses only pre-#2081 APIs so the
same file measures a base without the fix.

The two `planning_*` cases now assert the released frame and zero
admitted memory after a denial. No new lane, profile or timeout; all cases
finish in well under a second of owner wall time.
