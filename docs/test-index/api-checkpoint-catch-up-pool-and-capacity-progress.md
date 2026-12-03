# Checkpoint catch-up draws on one pooled lease; fenced writers wait while the drain progresses (#2163)

Owner: `background::checkpoint::served::tests`; `hawdb_qos::runtime::working_memory::tests::shrunk_leases_refund_and_pooled_admission_tracks_refusal_pressure_and_closure`; `api::automatic_checkpoint::tests::headroom::capacity_wait::capacity_wait_limit_restarts_at_drain_progress_until_progress_stops`; `api::automatic_checkpoint::tests::headroom::capacity_wait::slowly_progressing_drain_refuses_the_writer_at_the_total_wait_bound`; `api::automatic_checkpoint::tests::headroom::stalled_drain`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane); `//crates/qos:hawdb_qos_tests` (existing qos unit lane); `//:hawdb_unit_checkpoint_headroom_controls_tests` (existing exclusive headroom controls lane, default features)
Replay: `cargo test --locked -p hawdb-storage --lib served::`; `cargo test --locked -p hawdb-qos --lib shrunk_leases`; `cargo test --locked -p hawdb --lib automatic_checkpoint::tests::headroom::capacity_wait`; `cargo test --locked -p hawdb --lib automatic_checkpoint::tests::headroom::stalled_drain`; `cargo run --locked --release --example checkpoint_catchup_bench -- <new-root> seconds=120 out=<dir>`

Catch-up replays every commit made while a checkpoint was prepared. It used
to charge each of its many small allocations to the runtime governor through
its own recorded lease, which was most of the replay's CPU, so catch-up ran
slower than one writer produced commits and converged only once writers were
fenced; a fence longer than its fixed 5 s total then refused them.

`served::tests` pins the pooled accounting: allocations up to a quarter of a
256 KiB chunk draw on chunks the pool reserves from the governor (1,000 draws
of 100 bytes take one chunk; without the pool they take 1,000 exact leases),
the governor always covers every live draw with less than two chunks of
slack, a release ends the pool's charge once (released draws hold none and do
not merge with new ones), larger allocations keep their own recorded lease,
a refused chunk falls back to the exact lease without refusing what that
admits, and a draw under a lower memory ceiling than the chunks were reserved
under (a resumed context with a smaller reservation) does not use their slack
but takes the exact path, so the pool never exceeds the caller's ceiling.

The slack never decides an admission (#2172 review); these use a real
governor and an incremental Background owner, as catch-up runs:
`slack_is_returned_before_a_later_allocation_is_refused`: with about 300 KiB
to spare, a 100-byte draw takes a 256 KiB chunk and a later 70 KiB allocation
(exact path) is still admitted, as are four 64 KiB draws whose last chunk and
exact fallback both fail against earlier slack; the refused reservation
shrinks the chunks to the live draws and is retried once (without the retry
it is refused). `pool_slack_is_returned_to_another_governor_user_after_a_refusal`:
another user refused while slack is held (retryably; the governor cannot take
the slack back synchronously) makes catch-up's next draw return it and draw
exactly for the 50 ms back-off, so the user's retry is admitted; a parked
candidate's `reclaim_slack` keeps only the live draws. Without the governor's
refusal epoch or the back-off it fails.
`pooled_draws_are_refused_under_critical_pressure_and_after_closure`: after
priming the pool, `Critical` host pressure refuses a draw with the same
error as the exact lease (and returns the slack), normal pressure pools
again, and a closed owner refuses draws with `Closed`; without the
lock-free `pooled_admission` check the draws succeed from slack. The qos test
pins lease shrinking and that signal (refusal epoch, `Critical`, closure).

`capacity_wait_limit_restarts_at_drain_progress_until_progress_stops` drives a
frozen policy clock: owner work progress every 4 s keeps a fenced writer
waiting through four limits; a checkpoint counter update does not renew; once
progress stops the writer gets the retryable `automatic checkpoint capacity`
busy result one limit after the last progress. It also checks the report's
fence counters and the limit that began the fence. Without the renewal it
fails at the second step (busy at 8 s).
`slowly_progressing_drain_refuses_the_writer_at_the_total_wait_bound` keeps
renewing every 4 s with a 12 s test override of `CAPACITY_WAIT_TOTAL_LIMIT`
(30 s): the writer is refused busy at 12 s with three renewals and one
counted refusal; without the total bound it keeps waiting and fails.

`stalled_drain` is the non-converging drain: the prepared candidate's catch-up
is parked by the catch-up probe while one writer commits until it is refused.
The writer stops at the capacity fence (the out-of-core delta never reaches
the 90% defer threshold, so never the hard limit), keeps waiting while
progress is reported, and is refused busy, retryably and with nothing applied,
after a limit without progress. The report names `OutOfCoreDeltaBytes` and
shows the backlog; released, the drain publishes and the retry commits, also
after reopen. Without the renewal it fails at the second progress step.

`examples/checkpoint_catchup_bench.rs` is the manual acceptance benchmark
(release only, Linux): a 30,000-row TPC-C `CUSTOMER`-like table, single-row
`UPDATE` autocommits at the maximum rate for 120 s with default durability
and `automatic_checkpoint_max_age` 30 s; it reports refusals, commit latency
percentiles, per-checkpoint owner CPU per commit and the report's catch-up
throughput and fence counters. Not run in CI.
