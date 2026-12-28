# Move `GraphMatchProgram` in `normalize.rs` and avoid redundant rewrite tree clone

Owner: `logical::pipeline::normalize::stacksafe_tests::move_lowering_preserves_programs_on_miss_and_reuses_box_on_hit` (hawdb-plan-cypher), `graph::logical_rewrite::tests::rewrite_logical_plan_owned_matches_borrowed_rewrite` (hawdb-optimizer-graph)
Lane: `//crates/plan-cypher:hawdb_plan_cypher_unit_tests`, `//crates/optimizer-graph:hawdb_optimizer_graph_unit_tests` (existing unit lanes)
Replay: `cargo test --locked -p hawdb-plan-cypher --lib -- logical::pipeline::normalize::stacksafe_tests::move_lowering_preserves_programs_on_miss_and_reuses_box_on_hit`; `RUST_MIN_STACK=8388608 cargo test --locked -p hawdb-optimizer-graph --lib -- graph::logical_rewrite::tests::rewrite_logical_plan_owned_matches_borrowed_rewrite`

`crates/plan-cypher/src/logical/pipeline/normalize.rs` previously borrowed
`&GraphMatchProgram` across all five lowering helpers (`initial_match`,
`chained_match`, `chained_optional_match`, `column_node_lookup`, and
`lower_optional_count_match`), deep-cloning strings, property maps, predicates,
and even the entire `Box<LogicalPlan>` subtree in `lower_optional_count_match`.
In addition, `crates/optimizer-graph/src/graph/logical_rewrite.rs` passed an
owned local `pushed` plan by reference to `rewrite_logical_plan(&pushed)`,
causing an unconditional second whole-tree `pushed.clone()` before dropping
`pushed` (`hawdb#1615`).

Each `normalize.rs` helper now validates strictly read-only first and moves
fields out of `program` / `input` only when lowering succeeds (leaving the
program untouched on miss, flipping `optional` in place on `Expand`, and reusing
the existing `Box<LogicalPlan>`). `rewrite_logical_plan_owned` consumes
`pushed` directly without cloning the plan tree. The regressions verify:
1. `initial_match` leaves `program` intact on miss and moves inline properties
   and repeated comma-pattern nodes cleanly on hit; `column_node_lookup` moves
   residual conjuncts in order; `lower_optional_count_match` flips optional
   `Expand` in place while preserving the `Box` pointer.
2. `rewrite_logical_plan_owned` matches `rewrite_logical_plan` identically on
   plan, events, warning, and trace.

No lane, profile, or persistent format changes.
