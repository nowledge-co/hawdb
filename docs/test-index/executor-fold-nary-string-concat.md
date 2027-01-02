# Fold left-associated N-ary string concatenation chains (#2341/#1615/#2163)

Owner: `expression::value::borrowed::tests::add_chain_folds_strings_and_preserves_null_numeric_and_error_precedence` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- add_chain_folds_strings`

## Covered invariants

- Left-associated `ScalarBinaryOp::Add` chains of 3+ terms flatten into a 16-slot stack-inline term buffer (heap `Vec` fallback for term pointers past 16) and a fixed 16-slot stack-inline `ProjectedValue` buffer that flushes into a single string when full, avoiding any heap-allocated `Vec<ProjectedValue>` while allocating a single `String::with_capacity(total_bytes)` for chains up to 16 terms.
- Preserves exact left-to-right evaluation, `NULL` vs empty-string distinctions (`NULL + NULL + NULL == NULL`, `"" + "" + "" == ""`, `NULL + 1 + "paris" == "paris"`), single-string zero-copy passthrough (`"alice" + NULL + NULL`), pure numeric chains (`1 + 2 + 1 == 4`), and error precedence (`("alice" + 1) + u.missing` fails on `Add` before evaluating term 3).
