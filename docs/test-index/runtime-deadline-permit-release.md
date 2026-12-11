# Runtime deadline permit release

Owner: `//crates/runtime-tokio:hawdb_runtime_tokio_tests`
Lane: crate presubmit and postsubmit
Replay: `cargo test --locked -p hawdb-runtime-tokio admitted_deadline_failure_releases_runtime_permits`

The admitted-task regression observes live task and memory reservations, then
passes an expired context through the real completion boundary and checks the
exact deadline error and zero final reservations. It uses no short wall-clock
race and no checkpoint fixture. It also verifies the real join path records exactly one deadline-exceeded
event. The expired context is bound after admission, so no task can expire
before the test observes its live reservation.

This replaces the qualification test that set the entire mixed soak deadline
to 1 ms, including fixture checkpoint preparation. The existing
`small_mixed_soak_emits_non_production_typed_evidence` retains the full dataset,
budget, automatic/explicit checkpoint, workload and leak-report assertions.
The runtime admission deadline test separately retains timer-driven refusal.
The observed checkpoint memory refusal remains a separate unresolved failure;
this change does not fix or suppress checkpoint budget errors in the soak.
