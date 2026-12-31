# Enable `Predicate::PropertyNotEq` and `Value::Null` literals in fused scan and distinct (#2341, #1615)

Owner: `scan::tests::property_not_eq_and_null_literal_kleene_matrix_matches_prepared_predicate` (hawdb-executor); `blocking::distinct::tests::fused_distinct_property_not_eq_and_null_literal_kleene_matrix_matches_fallback` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- property_not_eq_and_null_literal_kleene_matrix`

Protects three-valued Kleene parity when enabling `Predicate::PropertyNotEq` and
`Value::Null` literals for `PropertyEq`/`PropertyNotEq`/`PropertyCompare` in:
- `crates/executor/src/scan.rs` (`predicate_matches_exact_property_filter`)
- `crates/executor/src/blocking/distinct.rs` (`fused_distinct_predicate_exact`)

Verifies:
- 100% parity against `PreparedPredicate` / `evaluate_predicate` for
  `PropertyNotEq`, `NOT (PropertyNotEq)`, `PropertyNotEq OR ...`,
  `PropertyNotEq AND ...`, `PropertyNotEq(..., NaN)`, `PropertyNotEq(..., Null)`,
  `PropertyEq(..., Null)`, `PropertyCompare(..., Null)`, and `NOT (PropertyCompare(..., Null))`.
- Coverage across equal values, unequal values, stored `Value::Null`, missing
  properties, and cross-type values (`String("10")`, `Float(10.0)`, `Float(NaN)`).
- Existing allow-list exclusions remain enforced (`PropertyListContainsLower`,
  `PropertyListContains` with `Value::Null`, cross-variable, missing required
  property, multi-label, and `PropertyIn` > 16).
No lane, profile, or persistent format changes.
