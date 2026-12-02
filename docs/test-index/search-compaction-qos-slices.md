# Scheduled search segment compaction admits merges larger than the QoS per-work limit in slices (#2155)

Owner: `out_of_core::generation_writer::tests::compaction::scheduled_compaction_admits_a_merge_larger_than_the_per_work_limit_in_slices` (hawdb-search); `out_of_core::generation_writer::tests::compaction::scheduled_compaction_slices_never_hold_more_than_the_per_work_limit` (hawdb-search); `out_of_core::generation_writer::tests::compaction::scheduled_compaction_waiting_for_a_slice_stops_with_its_task` (hawdb-search); `out_of_core::generation_writer::tests::compaction::sliced_merge_refused_mid_way_finishes_in_a_later_round` (hawdb-search); `out_of_core::generation_writer::tests::compaction::sliced_merge_stopped_by_its_deadline_finishes_in_a_later_round` (hawdb-search); `out_of_core::generation_writer::tests::compaction::scheduled_compaction_counts_consecutive_unfinished_rounds` (hawdb-search); `out_of_core::generation_writer::tests::compaction::scheduled_compaction_checks_the_tenant_budget_against_the_whole_merge` (hawdb-search); `embedded_store::tests::search_compaction_2098_tests::issue_2155_handle_reports_unfinished_compaction_rounds` (hawdb)
Lane: `//crates/search:hawdb_search_tests` and the per-profile `//crates/search:hawdb_search_<profile>_tests` with `background-maintenance` (existing search unit lanes); `//:hawdb_unit_general_tests` (existing required native general lane, the handle case)
Replay: `cargo test --locked -p hawdb-search --lib generation_writer::tests::compaction`; `cargo test --locked -p hawdb --features test-support --lib issue_2155`

Scheduled compaction estimated one QoS operation per source document and
asked the scheduler for the whole merge at once. The default policy's
per-work limit (1024) defers any single request above it, and selection does
not know that limit, so once adjacent segments held more than about 512
documents each, every attempt returned `Deferred(PerWorkLimitExceeded)` for
the same unchanged selection and the segment count never fell.

The scheduled path now admits a merge in slices of at most the smallest
per-work, projection class and total background limit; the last slice asks
only for the documents that remain. After a slice's documents (on both the
ordered and the overlapping copy path) it releases its permit and polls for
the next slice (the local QoS scheduler has no queued admission), backing
off while it is deferred and stopping with the task. One slice waits at most
5 seconds (`MAX_SLICE_WAIT`, overridable on the test thread); then the merge
fails with the scheduler's retryable `RuntimeAdmissionRefused`, so
contention never holds the merge's runtime admission indefinitely.

A merge that fails part way, refused or stopped by its deadline, keeps none
of its progress and, as a deadline stop always did, halves the root's window
throttle input cap so the next round selects a smaller merge. An up-front
deferral before staging changes nothing. Each failure halves the next
input, so redone work totals at most twice the first attempt's input, down
to the smallest adjacent pair, which selection always admits. Selection is
not capped by the QoS limits. The tenant budget hint is checked against the
whole merge, not a slice. The public work plans still report the whole
merge.

`consecutive_unfinished_rounds` (on the report, and through
`SearchOutOfCoreGenerationWriter::consecutive_unfinished_compaction_rounds`
and `EmbeddedStoreHandle::search_compaction_unfinished_rounds` after a failed
round) counts consecutive scheduled rounds per root that did not complete a
merge: deferred, rejected or failed, or `NoEligibleSegments` with merges
blocked by the vector build budget (`skipped_for_vector_budget > 0`). Only
`Completed` and `NoEligibleSegments` with nothing skipped for the vector
budget reset it; it is not keyed by the selection, which shrinks after a
failure.

- `..._admits_a_merge_larger_than_the_per_work_limit_in_slices`: two
  four-document segments under per-work and total limits of three complete
  on the first scheduled call, with identical hydrated documents and no
  budget left running. Before the fix it reported
  `Deferred(PerWorkLimitExceeded)`.
- `..._slices_never_hold_more_than_the_per_work_limit`: on ordered and
  interleaved sources, the eight documents run under permits of 3, 3, 3, 3,
  3, 3, 2, 2 operations (the last slice holds the remainder), and both slice
  exchanges release the previous permit first.
- `..._waiting_for_a_slice_stops_with_its_task`: other work takes the whole
  budget between slices; cancelling the task returns `RuntimeTaskStopped`,
  drops the stage, leaves the manifest unchanged and only the other work's
  budget running.
- `sliced_merge_refused_mid_way_finishes_in_a_later_round`: other work holds
  the whole budget after the first slice with no cancellation; with the
  bound set to 20 ms the call returns a retryable `RuntimeAdmissionRefused`,
  drops the stage, leaves the manifest unchanged and only the other work's
  budget running, shrinks the window cap and counts one unfinished round;
  the next round completes with identical documents and resets the count.
- `sliced_merge_stopped_by_its_deadline_finishes_in_a_later_round`: a
  cancellation in the second slice (standing in for the round deadline)
  returns `RuntimeTaskStopped`, counts one round and shrinks the cap; the
  next round completes and resets the count.
- `..._counts_consecutive_unfinished_rounds`: over eight one-document
  segments in one-operation slices, an up-front deferral, two mid-merge
  refusals (each shrinking the window cap and the planned merge: 8, then
  fewer, then fewer documents) and a task stop count 1, 2, 3, 4; a completed
  merge resets to 0. Under a zero total limit the count keeps growing.
- `..._checks_the_tenant_budget_against_the_whole_merge`: five operations of
  tenant budget (more than one three-operation slice, fewer than the eight
  documents) defer with `TenantBudgetExceeded` before staging; eight
  complete.
- `issue_2155_handle_reports_unfinished_compaction_rounds`: the embedded
  handle accessor reads 0, then 1 and 2 after tenant-budget deferrals, and 0
  after a completed merge.
