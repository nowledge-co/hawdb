# Lazy zero-allocation IntRange fusion (#2341/#1615/#2163)

Owner: `expression::value::borrowed::list::tests::lazy_int_range_fusion_avoids_materialization_and_preserves_semantics` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- lazy_int_range_fusion`

## Covered invariants

- `IntRange` (`start/step/len: i128`) fuses `range(start, end[, step])` across `ListComprehension`, `evaluate_list_comprehension_first` (`head` / `[0]`), `evaluate_list_quantifier` (`ALL`/`ANY`/`NONE`/`SINGLE`), `evaluate_reduce`, `IN`, and `size`/`head`/`last` for both constant and row-dependent dynamic bounds without materializing an intermediate `Vec<Value>`.
- Verifies zero intermediate memory reservation (`size`/`head`/`last`/`IN`/`head([x IN range(1, 100_000) ...])` succeed inside a 64 B account with no peak growth, and `reduce` over `range(1, 100_000)` stays inside a 64 B account).
- Preserves exact three-valued `NULL` semantics (`NULL` range bounds, `NULL IN [] == false`, `NULL IN non_empty == NULL`), cross-type `Value::PartialEq` (`7.0 IN range(10, 2, -3) == false`), negative step and `i64::MIN`/`i64::MAX` boundaries, trailing projection error evaluation in `head([x IN range(...) | ...])`, `reduce()` initial-before-range error precedence, `step == 0`, and `MAX_RANGE_LENGTH` enforcement.
