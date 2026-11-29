# Consumer publication waits for the background slot; admission refusals stay typed (#2069)

Owner: `api::search_projection_consumer::tests::publication_admission`; `error::runtime_admission_tests` (hawdb-core); `tests/mvcc_staging_session.rs` under one background slot
Lane: `//:hawdb_unit_general_tests` (existing required native general lane); `//crates/core:hawdb_core_tests` (existing core lane); new `//:hawdb_mvcc_staging_session_single_background_slot_tests` in `//:hawdb_unit_tests` (`HAWDB_TEST_BACKGROUND_SLOTS=1`)
Replay: `cargo test --locked -p hawdb --lib publication_admission`; `cargo test --locked -p hawdb-core --lib runtime_admission_tests`; `HAWDB_TEST_BACKGROUND_SLOTS=1 cargo test --locked -p hawdb --test mvcc_staging_session`

A Consumer publication (create, catch-up, resolve, publish, cleanup) is
admitted as background maintenance. The automatic checkpoint owner holds the
same governor background slot for a few milliseconds per attempt, and a host
with fewer than eight CPUs has a single background slot, so a non-waiting
admission met a `background_task_saturated` refusal whenever the two
coincided (for example right after a `CREATE TABLE` left a pending schema
checkpoint that the owner settles, #2064). The publication now queues in the
governor's blocking admission (`RuntimeGovernor::admit_waiting`) up to the
task's admission wait, or 5 s when the task leaves it unset, and still stops
on task cancellation or deadline. An explicitly set `RuntimeAdmissionWait::Refuse`
(`RuntimeTaskContext::explicit_admission_wait`) refuses at once.

The family holds every background slot with real permits: a slot released
after 200 ms lets `resolve_search_projection_consumer_publication` succeed
after waiting; a slot held past a 100 ms admission wait returns the typed,
retryable `RuntimeAdmissionRefused` (`background_task_saturated`, `waited`
set), not `Execution`; an explicit `Refuse` returns that refusal at once
(under 500 ms, `waited` unset); a cancelled wait returns `RuntimeTaskStopped`. The core
case pins that `HawDBError::from_execution_error` returns the typed
`RuntimeAdmissionRefused` for a governor `RuntimeAdmissionError` found directly,
through a wrapper's `source()`, through `io::Error`, or as a nested
`HawDBError`, keeping `code` and `retryable` (`RuntimeAdmissionError` and
`RuntimeAdmissionCode` now live in hawdb-core and are re-exported by
hawdb-qos). Each root case takes well under a second.

Detected background parallelism is a quarter of the CPUs, so hosts with eight
or more CPUs have several background slots and never showed the race that a
small CI runner (one slot) hits. `HAWDB_TEST_BACKGROUND_SLOTS=<n>` caps the
detected background parallelism (explicit `from_limits` snapshots and
`RuntimeGovernorConfig::background_task_limit` are unaffected), and the
single-slot Bazel variant of the staging-session cases runs with `1`: before
the wait, `registered_consumer_scoped_prepared_sql_schema_and_source_fences`
failed 15/50 under it on a 32-CPU host; with it, 0/50. No new profile or
timeout.
