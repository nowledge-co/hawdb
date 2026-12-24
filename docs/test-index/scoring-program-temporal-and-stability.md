# ScoringProgram native temporal inputs, term transforms, and stability decay

Owner: `hawdb_core::graph_rag::scoring_program::tests`; `hawdb_executor::scoring::tests`; `hawdb_executor::transform::tests::scoring`; `hawdb::api::query_request::tests`; `hawdb::api::plan_cache::retention_allocation`
Lane: `//crates/core:hawdb_core_tests`; `//crates/executor:hawdb_executor_tests`; `//:hawdb_unit_general_tests` (in `//:hawdb_unit_tests`)
Replay: `cargo test --locked -p hawdb-core --lib graph_rag::scoring_program::tests`; `cargo test --locked -p hawdb-executor --lib scoring`; `cargo test --locked -p hawdb --lib query_request::tests`; `cargo test --locked -p hawdb --lib plan_cache::retention_allocation`

Protects strictly-additive `ScoringProgram` temporal and stability extensions:

- Native `Value::DateTime` (UTC instant regardless of fixed offset),
  `Value::LocalDateTime` (assumed UTC), and `Value::Date` (`00:00:00Z`) aging,
  plus signed pre-1970 `i128` age arithmetic and opt-in
  `TimestampIntUnit::{Millis, Seconds, Nanos}` overrides (with `None` preserving
  legacy nonnegative millisecond behavior for `Value::Int`).
- `TermTransform` (`Identity`, `Log1p`, `Saturating`, `Clamp`) builder
  validation, negative/overflow fail-closed `NonFiniteScore` checks, and
  `Reject` `MissingFeature`-before-`NonFiniteScore` error precedence.
- `StabilityModulator` read-time half-life scaling, missing-property behavior
  under `Reject` vs `Neutral`, bit-identical `evaluate_score` / `evaluate` /
  resident TopN / spilled TopN execution with zero leaked `QueryMemoryLedger`
  bytes.
- Plan-cache shape separation for transform kinds, stability properties, and
  timestamp integer units vs cache hits on coefficient-only changes, plus
  `RetainedHeapBytes` accounting verified by the `GlobalAlloc` retention
  oracle.
