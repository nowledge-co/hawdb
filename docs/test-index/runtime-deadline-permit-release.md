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

## Admitted database stream regression

Owner: `//crates/qualification:hawdb_qualification_misc_tests`
Lane: required crate presubmit and postsubmit
Replay: `cargo test --locked -p hawdb-qualification admitted_query_deadline_releases_qualification_reservations --lib`

A sixteen-row fixture is checkpointed before installing the query deadline.
One-row batches and a capacity-one channel hold the actual blocking producer
under backpressure. The first batch and live reservations prove admission;
the consumer resumes only after the absolute deadline. The terminal typed
DeadlineExceeded error must release every reservation and increment deadline
telemetry. The test uses the qualification runtime report and the same leak
blocker function as the full report, including a positive leak control.
The ten-second deadline bounds the real workload, not fixture preparation;
the thirty-second drain watchdog detects hangs. This is behavioral coverage
in addition to the deterministic completion-helper regression.
