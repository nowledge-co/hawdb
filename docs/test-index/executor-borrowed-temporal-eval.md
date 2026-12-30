# Zero-allocation borrowed temporal function evaluation (#2341/#1615/#2163)

Owner: `expression::value::borrowed::temporal::tests::temporal_function_borrows_arguments_without_cloning_and_preserves_null_and_errors` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- temporal_function_borrows_arguments`

## Covered invariants

- `hawdb_core::temporal::evaluate_refs` evaluates temporal functions over `&[&Value]` without cloning string or map arguments; `evaluate(&[Value], ...)` delegates to `evaluate_refs` via a 4-slot stack array (zero allocation for all valid temporal arities, full public API compatibility).
- `borrowed::temporal::function` evaluates up to 4 arguments into a stack-inline `[Option<ProjectedValue<'_>>; 4]` + `[&Value; 4]` buffer (falling back to `Vec` past 4 arguments), preserving left-to-right evaluation, `NULL` short-circuit precedence, exact arity error text, `date.bounds` map memory charging/release, and `evaluate_refs == evaluate` parity.
