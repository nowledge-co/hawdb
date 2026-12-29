# Hoisted `bind_predicate` scope views and validation (#2341/#1615)

Owner: `logical::pipeline::unique_projection_names_tests::bind_predicate_hoist_preserves_nested_semantics_and_error_ordering` (hawdb-plan-cypher)
Lane: `//crates/plan-cypher:hawdb_plan_cypher_unit_tests`
Replay: `cargo test --locked -p hawdb-plan-cypher --lib -- bind_predicate_hoist`

Protects hoisting `Scope::graph_view`, `Scope::column_view`, one-shot
`validate_predicate_in_scope`, allocation-free `predicate_has_column_variable`,
and avoiding unused `Scope::graph_names` cloning inside
`logical::pipeline::bind_predicate_unchecked`.

Verifies:
- `Scope::contains_predicate_name` matches `Scope::all_names().contains(...)`
  across graph nodes, projected columns, `UnmaterializedPath`, and missing names.
- Valid nested `And` / `Or` / `Not` predicates over mixed graph and column
  bindings succeed identically.
- Unknown-variable errors preserve exact message text and lexicographically
  smallest variable selection across nested compound and `Expression*`
  predicates, and reject `UnmaterializedPath`.
- Graph-only leaf predicates (`IdEq`, `BoundRelationshipExists`) referencing
  column variables still return the exact graph-binding semantic error.
No lane, profile, or persistent format changes.
