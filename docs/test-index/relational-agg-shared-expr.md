# Shared Immutable AST Nodes in Relational Hash Aggregates

Owner: `crates/relational/src/aggregate/state.rs`
Lane: `//crates/relational:hawdb_relational_unit_tests`
Replay: `cargo test --locked -p hawdb-relational --lib aggregate::state::shared_expr_tests::`

## Purpose & Failure Modes

Verifies that `AggregateExpressionState` shares immutable `SqlColumnRef`,
`SqlExpression`, and `SqlPredicate` payloads via `Arc`, and that
`AggregateProjectionState::clone_state` omits per-group output name clones
while preserving conservative base memory accounting (`ref #2341`, `ref #1615`,
`ref #2163`):

- `aggregate::state::shared_expr_tests::clone_state_shares_immutable_ast_arcs_and_leaves_name_empty`:
  - `Count` and `Numeric` states created via `clone_state()` share identical `Arc` pointers (`Arc::ptr_eq`) for `column`, `expression`, and `filter` AST nodes, leave `name` empty (`0`-byte capacity), and re-attach output names via `with_name_from` when needed (e.g., `HAVING`).
  - `aggregate_group_base_memory_bytes` remains unchanged so existing OOM and budget refusal boundaries do not drift.

## Scope

- Default-feature unit tests in `hawdb-relational`.
