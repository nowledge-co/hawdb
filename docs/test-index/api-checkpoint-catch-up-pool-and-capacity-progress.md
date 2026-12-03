# Checkpoint catch-up draws on one pooled lease; fenced writers wait while the drain progresses (#2163)

Owner: `background::checkpoint::served::tests`; `api::automatic_checkpoint::tests::headroom::capacity_wait::capacity_wait_limit_restarts_at_drain_progress_until_progress_stops`; `api::automatic_checkpoint::tests::headroom::capacity_wait::slowly_progressing_drain_refuses_the_writer_at_the_total_wait_bound`; `api::automatic_checkpoint::tests::headroom::stalled_drain`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane); `//:hawdb_unit_checkpoint_headroom_controls_tests` (existing exclusive headroom controls lane, default features)
Replay: `cargo test --locked -p hawdb-storage --lib served::`; `cargo test --locked -p hawdb --lib automatic_checkpoint::tests::headroom::capacity_wait`; `cargo test --locked -p hawdb --lib automatic_checkpoint::tests::headroom::stalled_drain`; `cargo run --locked --release --example checkpoint_catchup_bench -- <new-root> seconds=120 out=<dir>`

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
