# Consumer registry operations wait for a briefly held branch catalog lock (#2072)

Owner: `api::search_projection_consumer::tests::catalog_lock_wait`; `tests/mvcc_staging_session.rs` (`coverage::registered_consumer`, without the former schema-settle workaround)
Lane: `//:hawdb_unit_general_tests` (existing required native general lane); `//:hawdb_mvcc_staging_session_tests` and `//:hawdb_mvcc_staging_session_single_background_slot_tests` (existing)
Replay: `cargo test --locked -p hawdb --lib catalog_lock_wait`; `taskset -c 0-3 cargo test --locked -p hawdb --test mvcc_staging_session registered_consumer`

Registry operations that take the branch catalog metadata file lock (consumer
create, open, reserve, renew, forget) refused with `BranchBusy { resource:
"branch catalog metadata" }` the instant the automatic checkpoint owner held
it to publish. They now poll the OS file lock (1 ms backoff doubling to
20 ms) until the caller's wait deadline (`RuntimeTaskContext::wait_deadline`,
scoped by `with_catalog_lock_wait` for the task-taking consumer entry points),
or 5 s otherwise, then return the retryable `BranchBusy` with `waited` set; a
cancelled or expired task gets `RuntimeTaskStopped`. The family holds the
lease from the test: released after 200 ms the creation succeeds (on main it
refused at once), held past a 300 ms explicit wait it is `BranchBusy` with
its wait and nothing registered, and a cancellation stops the wait.
`setup_consumer` in `tests/support/registered_consumer_coverage.rs` no longer
settles the pending schema checkpoint first. Each case takes under a second.

The short-deadline case covers both ordinary catch-up and the relationship
domain entry point under the same held catalog lock.
