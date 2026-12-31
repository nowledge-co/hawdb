# Stack-inline PathStep slice in JSON path extraction (#2341/#1615/#2163)

Owner: `json_extract::tests::extract_path_inline_and_heap_fallback_preserve_semantics_and_errors` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- json_extract`

## Covered invariants

- `evaluate_json_function` for `ExtractPath` and `ExtractPathText` stores up to 8 `PathStep` elements inline on the stack (`[PathStep; 8]`), eliminating the per-row heap `Vec<PathStep>` allocation while falling back seamlessly to `Vec::with_capacity` for depth `> 8`.
- Left-to-right `NULL` short-circuiting, non-`TEXT` `Semantic` errors, and unhydrated `Overflow` `Execution` errors remain identical across both inline (0..=8) and heap (`>= 9`) path depths.
