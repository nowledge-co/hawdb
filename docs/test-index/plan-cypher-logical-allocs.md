# Plan-Cypher Logical Projection and Variable Collection Allocation Tests

Owner: `crates/plan-cypher/src/logical/projection.rs` (`logical::projection::name_lookup_tests`), `crates/plan-cypher/src/logical/binding.rs` (`logical::binding::tests`)
Lane: `//crates/plan-cypher:hawdb_plan_cypher_tests`
Replay: `cargo test --locked -p hawdb-plan-cypher --lib -- logical::`

- `logical::projection::name_lookup_tests::plan_projection_preserves_aliased_and_default_names_and_errors`
  Verifies `plan_projection_with_columns` skips allocating throwaway `default_name`s when `item.alias.is_some()` while preserving byte-identical default names (`variable`, `variable.property`, `id(variable)`, `label(variable)`, `literal`, `coalesce`, `case`), alias precedence, and unknown-variable semantic errors.
- `logical::binding::tests::collect_variables_deduplicates_without_changing_set_or_shadowing`
  Verifies `insert_unique_variable` and `collect_scalar_expression_variables` / `collect_predicate_variables` preserve exact variable sets across repeated references, multi-clause expressions, and inner comprehension variable shadowing.
