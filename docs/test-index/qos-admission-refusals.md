# Typed background admission refusals

Owner: `api::tests::qos_admission_refusals`
Lane: `//:hawdb_unit_general_tests` (native default features)
Replay: `cargo test --locked -p hawdb --lib qos_admission_refusals`

Exercise both caller-supplied saturation and the database scheduler at its
full limit. Require a typed retryable refusal, a usable handle, and successful
retry after capacity returns. Persistent export, statistics and checkpoint
fixtures suspend the automatic owner before writes so it cannot compete for
the scheduler or drain WAL pressure. The manual operations still run.
