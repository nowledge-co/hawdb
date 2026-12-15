# Automatic checkpoint owner queues for the Background pool

Owner: `api::tests::checkpoint_owner_queue`; `api::tests::checkpoint_beside_queued_waiters` (unchanged, guards #1947 bypass); `api::automatic_checkpoint::tests` (unchanged suites)
Lane: `//:hawdb_unit_general_tests` (existing required native general lane; default `background-maintenance` feature)
Replay: `cargo test --locked -p hawdb --lib checkpoint_owner_queue`; `cargo test --locked -p hawdb --lib automatic_checkpoint`; `cargo test --locked -p hawdb --features test-support --lib automatic_checkpoint`

The owner's Background admissions used to refuse at once, so host
maintenance re-admitting the only Background slot back to back with
immediate requests (like Mem's compaction loop) won every retry and
checkpoints starved. They now queue for `CHECKPOINT_ADMISSION_WAIT` (5 s) at
Background rank through `RuntimeGovernor::admit_waiting_beside`.

On a governor with one Background slot: a thread that holds the slot for
20 ms and re-admits it at once no longer starves the owner (three
checkpoints complete; the hammer sees `queued_ahead`; on main zero complete
in 20 s); with two Background waiters queued first, the owner queues as the
third waiter and the earlier waiters are admitted in order before the
checkpoints complete. The close case reserves the only slot before setup DDL
can start a checkpoint. Closing the database while the owner is queued returns
promptly and leaves no queued waiter and only the test's own permit. The
#1947 cases still show the owner proceeding beside a waiter short of
Foreground I/O it never uses.
