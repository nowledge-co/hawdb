# Scheduled search segment compaction admits merges larger than the QoS per-work limit in slices (#2155)

Owner: `out_of_core::generation_writer::tests::compaction::scheduled_compaction_admits_a_merge_larger_than_the_per_work_limit_in_slices` (hawdb-search); `out_of_core::generation_writer::tests::compaction::scheduled_compaction_slices_never_hold_more_than_the_per_work_limit` (hawdb-search); `out_of_core::generation_writer::tests::compaction::scheduled_compaction_waiting_for_a_slice_stops_with_its_task` (hawdb-search); `out_of_core::generation_writer::tests::compaction::scheduled_compaction_refuses_retryably_when_a_slice_waits_too_long` (hawdb-search); `out_of_core::generation_writer::tests::compaction::scheduled_compaction_counts_consecutive_deferrals_of_the_same_selection` (hawdb-search)
Lane: `//crates/search:hawdb_search_tests` and the per-profile `//crates/search:hawdb_search_<profile>_tests` with `background-maintenance` (existing search unit lanes)
Replay: `cargo test --locked -p hawdb-search --lib generation_writer::tests::compaction::scheduled`

Scheduled compaction estimated one QoS operation per source document and
asked the scheduler for the whole merge at once. The default policy's
per-work limit (1024) defers any single request above it, and selection does
not know that limit, so once adjacent segments held more than about 512
documents each, every attempt returned `Deferred(PerWorkLimitExceeded)` for
the same unchanged selection and the segment count never fell.

The scheduled path now admits a merge in slices of at most the smallest
per-work, projection class and total background limit. After that many
copied documents (on both the ordered and the overlapping copy path) it
releases its permit and re-acquires the next slice, backing off while it is
deferred and stopping with the task. One slice waits at most 5 seconds
(`MAX_SLICE_WAIT`); then the merge fails with the scheduler's retryable
`RuntimeAdmissionRefused`, so contention never holds the merge's runtime
admission indefinitely and is not reported as a task stop (which would
halve the root's window throttle cap). Selection is not capped by the limit.
The tenant budget hint is checked per admitted slice. The public work plans
still report the whole merge.

- `..._admits_a_merge_larger_than_the_per_work_limit_in_slices`: two
  four-document segments under per-work and total limits of three complete
  on the first scheduled call, with identical hydrated documents and no
  budget left running. Before the fix it reported
  `Deferred(PerWorkLimitExceeded)`.
- `..._slices_never_hold_more_than_the_per_work_limit`: on ordered and
  interleaved sources, every copied document runs under exactly one
  three-operation permit, and both slice exchanges release it first.
- `..._waiting_for_a_slice_stops_with_its_task`: other work takes the whole
  budget between slices; cancelling the task returns `RuntimeTaskStopped`,
  drops the stage, leaves the manifest unchanged and only the other work's
  budget running.
- `..._refuses_retryably_when_a_slice_waits_too_long`: other work holds the
  whole budget between slices with no cancellation; with the bound set to
  20 ms (test override) the call returns a retryable
  `RuntimeAdmissionRefused`, drops the stage, leaves the manifest and the
  root's window throttle cap unchanged and only the other work's budget
  running, and the next attempt completes.
- `..._counts_consecutive_deferrals_of_the_same_selection`:
  `consecutive_deferrals_same_selection` reports 1 then 2 while the budget is
  full, 0 on `Completed` and `NoEligibleSegments`, and keeps growing under a
  zero total limit, which can never admit the merge.
