# A commit waiting for a live-overlay drain honours its caller's deadline and keeps waiting through deferred attempts (#1933)

Owner: `api::automatic_checkpoint::tests::relational_live_overlay::large_commit` (including `large_commit::interrupted`); `error::code_tests::branch_busy_displays_its_wait_only_when_it_waited` and `cancellation::tests::wait_deadline_is_the_earlier_caller_bound` (hawdb-core); `hawdb_ffi::error_tests::retryable_errors_say_so_and_keep_their_kind`
Lane: `//:hawdb_unit_checkpoint_large_commit_tests` and `//:hawdb_unit_checkpoint_large_commit_interrupted_tests` (existing exclusive, `--test-threads=1` lanes); `//crates/core:hawdb_core_tests` (existing core lane)
Replay: `cargo test --locked -p hawdb --lib large_commit`; `cargo test --locked -p hawdb-core --lib branch_busy_displays`; `cargo test --locked -p hawdb-core --lib wait_deadline_is_the_earlier`

A commit larger than the free relational live-overlay headroom asks the
automatic checkpoint owner for a drain and waits for it (#1479). Before #1933
it returned the retryable `BranchBusy { resource: "automatic checkpoint
capacity" }` when the 5 s capacity wait expired during a slow drain, or when
its one drain request completed no checkpoint, even if its own task had been
cancelled or had passed its deadline; under host load the large-commit tests
failed that way (2 of 6 runs on main pinned to 8 busy CPUs).

Deterministic cases (frozen policy clock and owner pause probes, no timing
assumptions except the deadline under test):
`a_commit_cancelled_during_its_drains_capacity_wait_stops_with_its_cancellation`
(concurrent handle with a host permit: `RuntimeTaskStopped(cancelled)`,
nothing applied, admission and keys released) and
`a_commit_whose_deadline_passes_during_its_drains_capacity_wait_gets_its_deadline`
hold the owner inside the requested drain's preparation and expire the
capacity wait after the stop; on main both return `BranchBusy`.
`a_commit_whose_first_drain_is_deferred_keeps_waiting_and_commits_within_its_deadline`
crowds the owner's memory floor so attempts are deferred, asserts three
attempts span at least the 100 ms + 200 ms memory backoff (the commit never
re-requests sooner, #2091), then frees memory and the commit succeeds; on main
it fails with `BranchBusy` at the first deferral.
`another_writer_commits_while_a_large_commit_waits_for_its_deferred_drain`
shows the waiting concurrent commit holds no sequencer: 20 other commits
finish within a 120 s bound while the owner keeps attempting, then the large
commit succeeds. `a_deferred_drain_returns_retryable_busy_and_applies_nothing`
pins the expired explicit wait (20 s) as `BranchBusy` with `waited` set.
The never-fit whole-envelope commit is refused at once, non-retryably, even
with a 600 s deadline. The older interrupted tests now see the stop as soon as
it happens, before the held owner starts the drain. Drain-first commits in
the family (`insert_line_range`, the concurrent district) carry a 600 s task
deadline (`waiting_task`), so a drain that outlasts the 5 s default on a
loaded host is waited for instead of failing the test; the fault-retry test
keeps the default bound because it exercises the busy result. No new profile or timeout; the
family takes about 100-150 s.

Wait policies (`large_commit::wait_policy`, owner memory crowded so its
attempts are deferred): an explicit `Refuse` returns `BranchBusy` after the
one drain request that completed no checkpoint (exactly one deferred
attempt, `waited` under 5 s); an explicit `Unbounded` without a deadline
keeps waiting past 5 s and commits once memory is freed; with the owner's
`stalled_since` set (#2085) it returns the owner's last admission denial as
`RuntimeAdmissionRefused` (context `automatic checkpoint drain stalled`,
`waited` set); a cancellation stops it at once. On the previous head the two
`Unbounded` cases fail (`BranchBusy` after 5 s).
`interrupted::a_commit_fenced_for_its_drain_moves_on_when_the_drain_starts`
pins that the owner notifies fenced writers when it enters preparation: the
commit reaches the drain's capacity wait within 12 s of the drain's start
with no test wake; without that notification it fails (5 of 5 runs), as does
the capacity-wait cancellation test (3 of 3).

