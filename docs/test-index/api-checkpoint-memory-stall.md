# Memory-refused checkpoint owner releases its memory and reports a stall (#2081)

Owner: `api::automatic_checkpoint::tests::memory_denial_release`; `api::automatic_checkpoint::tests::resume`; `api::automatic_checkpoint::tests::execution_progress`; `api::automatic_checkpoint::tests::manual::ordinary_manual_completes_while_automatic_memory_admission_is_denied`; `api::automatic_checkpoint::tests::manual::concurrent_manual_completes_while_automatic_memory_admission_is_denied`; `store::graph_checkpoint_candidate::discard_crash_tests`; `store::immutable_root::tests::branch_root_discard_refuses_the_published_generation`; `store::immutable_root::tests::discard_sweep_keeps_another_branch_candidate_in_progress`; `store::immutable_root::tests::discard_sweep_defers_for_an_unregistered_active_owner`; `embedded_store::checkpoint_stall_tests`; `embedded_store::checkpoint_stall_measure`; `api::automatic_checkpoint::tests::planning_retry::permanently_denied_retries_traverse_an_unchanged_source_only_once`; `api::automatic_checkpoint::tests::planning_recovery::permanent_allocation_denial_preserves_source_and_allows_manual_checkpoint`
Lane: `//:hawdb_unit_checkpoint_lifecycle_tests` (existing lane of `api::automatic_checkpoint::tests::*`); `//:hawdb_unit_general_tests` (existing required native general lane); `//crates/storage:hawdb_storage_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb --lib memory_denial_release`; `cargo test --locked -p hawdb --lib automatic_checkpoint::tests::resume`; `cargo test --locked -p hawdb-storage --lib discard_crash_tests`; `HAWDB_2081_REPREPARE_NODES=2048 cargo test --locked -p hawdb --lib measure_catch_up_refusal_repreparation_cost -- --ignored --nocapture`; `HAWDB_2081_SWEEP_BRANCHES=50 HAWDB_2081_SWEEP_READERS=10 cargo test --locked -p hawdb --lib measure_discard_sweep_cost -- --ignored --nocapture`; `cargo test --locked -p hawdb --lib checkpoint_stall_tests`; `HAWDB_2081_MEASURE_SECS=30 cargo test --locked -p hawdb --lib checkpoint_stall_measure -- --ignored --nocapture`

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
`stalled` and the backoff. A pure test pins the doubling-to-5 s delay. Since the
floor follow-up the 3 MiB rounds are refused before planning by the derived
`CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES` (typed, not retryable); the catch-up
and pressure cases run their owner with the test-only `floor_for_test = Some(0)`
so they still exercise charges refused beyond the floor (see
`api-checkpoint-working-memory-floor.md`). `checkpoint_stall_tests` drives the same stall through
`EmbeddedStoreHandle::automatic_checkpoint_stall` with real handle writes
(about 2.1 MiB of admission each), and checks
`capacity_below_checkpoint_floor` for 3 MiB (true) and 64 MiB (false)
governors.

`prepared_candidate_refused_during_catch_up_releases_memory_and_backs_off`
pauses a fully prepared candidate before catch-up (test-only
`catch_up_probe`), commits a suffix and reserves all remaining governor
memory, so a catch-up allocation is refused three times: each time the
candidate's leases, owner charge and private base are released (0 bytes
admitted), the backoff and stall counter advance, and a 32 MiB foreground
admission and a write succeed; once memory is free the checkpoint publishes
and the stall, counter and backoff reset. Six older cases intentionally
reverse the former "keep the parked candidate's memory" design ("hold
nothing while queued"): `resume::{synchronous,relaxed}_denial_releases_the_base_and_recovery_reprepares_without_a_write`,
`resume::shutdown_after_released_candidate_while_observers_keep_control_alive`,
`execution_progress::denied_candidate_releases_execution_and_memory_then_reprepares_after_recovery`
and the two `manual::*_manual_completes_while_automatic_memory_admission_is_denied`
cases now assert release (no pending candidate, base removed, 0 admitted)
and re-preparation or manual completion; they freeze the owner's backoff
clock while asserting. `discard_crash_tests` cover the discard's crash
safety: a crash before the removal (artifacts retained) and after it both
reopen with intact data and the next checkpoint leaves no unpublished
checkpoint generation, and `discard_prepared_checkpoint` refuses a
generation the published manifest references.
`refused_catch_up_rounds_do_not_accumulate_checkpoint_objects` refuses five
catch-ups with no publication in between and checks after each that
`branches/objects/objects/checkpoint-artifact/` holds exactly the published
objects (names, count and bytes) and every object the candidate shared with
the published head survives; before the synchronous reclamation it grew
from 18 objects / 3,685 B to 82 / 2,080,953 B. The two
`catch_up_refusal_keeps_writes_committed_during_catch_up_on_a_{branch_root,plain_durable}_store`
cases commit writes while a prepared candidate waits for catch-up, refuse
it, and check every write after a clean reopen and in crash images taken
before and after the discard, then after a checkpoint and another reopen;
the branch-root case also checks that the publishing checkpoint's sweep
reclaims the earlier image's leftover candidate objects.
`immutable_root::tests::branch_root_discard_refuses_the_published_generation`
covers the branch-root guard. The discard's object pass only try-acquires
locks: `discard_sweep_never_waits_for_a_held_catalog_metadata_lock` holds
the catalog metadata lock, checks the pass returns in under 100 ms without
running, the refused candidate's objects stay with retryable object debt,
and the next refused round's pass reclaims them.
`discard_sweep_keeps_another_branch_candidate_in_progress` keeps the whole
closure of a candidate prepared on another admitted branch while a discard
sweeps, then publishes and reopens it;
`discard_sweep_defers_for_an_unregistered_active_owner` holds a bare lease
on another branch and checks the pass defers until it is released.
`measure_discard_sweep_cost` (`#[ignore]`, `HAWDB_2081_SWEEP_BRANCHES`,
`HAWDB_2081_SWEEP_READERS`) prints wall time and metadata lock hold of
steady and removing passes. `measure_catch_up_refusal_repreparation_cost` is `#[ignore]`d and prints the
wall time, CPU and write volume of the re-preparation one refusal causes.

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
