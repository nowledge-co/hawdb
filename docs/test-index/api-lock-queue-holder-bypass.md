# A lock holder passes a queued waiter that waits for it (#2376)

Owner: `api::concurrent::coordinator::lock_wait_tests::lock_wait_queue_lets_a_lock_holder_pass_a_queued_database_exclusive`; `api::concurrent::coordinator::lock_wait_tests::lock_wait_queue_still_detects_a_real_two_transaction_cycle`; `transaction_locks::tests::wait_queue_lets_a_holder_pass_a_waiter_that_waits_for_it`; `transaction_locks::tests::wait_queue_detects_real_lock_cycles_and_forgets_stale_dependencies`; `transaction_locks::tests::wait_queue_matches_independent_dependency_graph`
Lane: `//:hawdb_unit_general_tests` (existing root lane of `api::concurrent::*`); `//crates/storage:hawdb_storage_tests` (existing storage unit lane of `transaction_locks::tests`)
Replay: `cargo test --locked -p hawdb --lib lock_wait_queue`; `cargo test --locked -p hawdb-storage --lib wait_queue`

A queued request no longer blocks a requester that already holds a lock the
queued request is waiting for (`LockWaitQueue::blockers_for_holder`); queueing
that requester behind it made a certain cycle (a maintenance `Database`
exclusive queued behind a user row lock, then the user transaction asking for
another lock, mem#85). `lock_wait_queue_lets_a_lock_holder_pass_a_queued_database_exclusive`
holds a row lock, queues a `Database` X, lets the holder acquire another lock,
checks that a transaction holding nothing still queues behind the X, and that the
X is granted once the holder releases (no starvation); it fails (lock wait
timeout) when the grant gate uses the old queue blockers. The real-cycle tests
keep deadlock victims for genuine ownership cycles, and the independent
oracle (4,096 random cases) encodes the pass-through rule.

Scope: the TLA+ model `HawDBLockWaitFairness` has one lock request per
transaction and no holders that request again, so the rule does not change it
(`Older(t)` is unchanged when `t` holds nothing); see
`docs/tla/LOCK_WAIT_FAIRNESS_PROOF.md`.
