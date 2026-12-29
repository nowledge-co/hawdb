# Cypher Logical `bind_projection` Regression Tests

Owner: `crates/plan-cypher/src/logical/pipeline.rs` (`logical::pipeline::tests`)
Lane: `//crates/plan-cypher:hawdb_plan_cypher_tests`
Replay: `cargo test --locked -p hawdb-plan-cypher --lib -- bind_projection_preserves_imports_slots_duplicate_names_and_errors`

- `logical::pipeline::tests::bind_projection_preserves_imports_slots_duplicate_names_and_errors`
  Covers multi-clause `WITH` + `OPTIONAL MATCH` + aggregating `ComposedReturnBinder` + `ORDER BY`, duplicate projected names disabling slot folding via `PlannedReturns::names_eq`, `imports::for_returns` rewriting metadata properties on imported graph columns, and `PlannedReturns::try_for_each_expression` preserving relationship-list error rejection.
