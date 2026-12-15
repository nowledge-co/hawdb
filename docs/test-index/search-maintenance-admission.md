# Search delta and catch-up queue under SearchMaintenanceAdmission

Owner: `embedded_store::tests::search_maintenance_admission_tests`
Lane: `//:hawdb_unit_general_tests` (existing required native general lane; default `background-maintenance` feature)
Replay: `cargo test --locked -p hawdb --lib search_maintenance_admission_tests`

`EmbeddedStoreHandle::apply_search_projection_delta_and_checkpoint` and the
catch-up entry points admit Background maintenance with a default context:
they refuse at once while the pool is held and yield with `queued_ahead` to
any queued waiter, so a host retrying them rarely gets in while other
maintenance queues. The `_with_admission` variants
(`apply_search_projection_delta_and_checkpoint_with_admission`,
`catch_up_search_projection_with_batch_hydrator_and_admission`,
`catch_up_search_projection_with_guard_batch_hydrator_and_admission`) take a
`SearchMaintenanceAdmission` (wait window, deadline, cancellation, queue
priority; `priority` selects the pool: Background by default, Foreground with
`.foreground()` for work a user waits on).

For both the delta and the catch-up, the tests fill the store governor's
Background pool and assert: the plain entry point is refused at once
(retryable) and the admitted variant queues, publishes nothing while queued
and completes once the pool frees; with an earlier waiter queued and capacity
free, the plain entry point is refused with `queued_ahead` while the admitted
variant queues behind the earlier waiter, which is admitted first (FIFO), and
then completes; cancellation and the deadline while queued return
`RuntimeTaskStopped`, leave no queued waiter, the manifest and file set
unchanged and the handle unpoisoned. A default admission behaves like the
plain entry point.

`foreground_admission_uses_the_foreground_pool` (delta publication): with the
Background pool full, the default admission is refused retryably and publishes
nothing while `.foreground()` is admitted and publishes; with the Foreground
pool full, `.foreground()` is refused retryably while the default admission is
admitted; a `.foreground().with_wait(..)` call queues FIFO in the Foreground
pool, publishes nothing while queued and completes once the pool frees.

`post_admission_allocations_use_upfront_floor_when_budget_is_full`: when a
concurrent Foreground reservation consumes all remaining governor memory aside
from the fitted search maintenance floor, `apply_search_projection_delta_and_checkpoint_with_admission`,
`compact_search_projection_segments_with_context`, and
`catch_up_search_projection_with_batch_hydrator_and_admission` fund their
post-admission stage/reader allocations from the up-front floor instead of
failing with `memory_saturated`, and release unused floor bytes upon drop.

`background_delta_with_wait_ages_under_continuous_foreground_reads`: pins the
100 ms Background aging rule under continuous Foreground
`with_bounded_read_snapshot_context` load on a contended single-CPU governor:
the Background delta completes within its wait window without starving readers.
Replay: `cargo test --locked -p hawdb --lib search_maintenance_admission_tests`.
