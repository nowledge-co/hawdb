# Zero-clone name/column and keyword lowering in sql/src/parser/owned/expression.rs (#2341, #1615, #2163)

Owner: `parser::owned::expression::owned_expr_zero_clone_tests::name_column_and_keyword_lowering_preserve_semantics_and_errors` (hawdb-sql)
Lane: `//crates/sql:hawdb_sql_tests`
Replay: `cargo test --locked -p hawdb-sql --lib -- owned_expr_zero_clone`

Protects the zero-clone identifier and keyword-matching paths in
`crates/sql/src/parser/owned/expression.rs`:
- `Lowerer::name` and `Lowerer::column` match `name.parts.as_slice()` directly
  and move `self.ident(...)` without allocating intermediate `Vec<String>` or
  calling `.clone()`.
- `Lowerer::column` checks raw unescaped slices for `'\0'` **before** arity
  matching, preserving null-byte error precedence for multi-part inputs like
  `a."b\0".c` (`""` unescaping never adds or removes `'\0'`).
- `current_timestamp`, `typed_string`, `timestamp_cast_type`,
  `text_search_call`, and `vector_call` compare raw slices via
  `eq_ignore_ascii_case` (and exact case for quoted option/function names)
  instead of allocating throwaway `self.ident(...)` / `to_ascii_uppercase()`
  strings.

Verifies:
- 1-part, 2-part, and 3-part (rejected) table names and column references.
- Quoted identifiers with `""` unescaping (`"my""col"`).
- 3-part column containing `'\0'` fails with `"column references cannot contain a null byte"`.
- Case-insensitive `CURRENT_TIMESTAMP`, `LOCALTIMESTAMP`, `now()`, `TIMESTAMP`
  typed literals, and `CAST(... AS TEXT / TIMESTAMP / TIMESTAMPTZ)`.
- Quoted `"TOP_K"` rejected as unknown option while unquoted `TOP_K` / quoted
  `"top_k"` are accepted.
No lane, profile, or persistent format changes.
