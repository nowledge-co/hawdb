# Stack-allocated `path_elems` in `Scalar::JsonFunction` (#2341, #1615, #2163)

Owner: `predicate::scalar::tests::json_function_inline_stack_paths_match_reference_and_preserve_order` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- predicate::scalar::tests::`

Protects the zero-allocation `path_elems` evaluation paths in
`crates/relational/src/predicate/scalar.rs` (`Scalar::JsonFunction`):
- `path_elems.is_empty()` passes `&[]` directly to `evaluate_json_function`.
- `1..=8` path elements use fixed stack arrays (`[Option<EvalValue>; 8]` and
  `[RelationalValueRef::Null; 8]`, zero `unsafe`, zero heap allocation).
- `> 8` path elements fall back to `Vec::with_capacity(path_elems.len())`.

Verifies:
- `0` path elements (`json_typeof`, `json_array_length`, `NULL` document).
- `1`, `4`, `8` (stack boundary), and `9` (`Vec` fallback) path elements for
  both `json_extract_path` and `json_extract_path_text`, including `NULL`
  document and `NULL` path element handling.
- Strict left-to-right evaluation order and error early exit (`document` before
  `path_elems`, element `1` error prevents evaluating element `2`).
No lane, profile, or persistent format changes.
