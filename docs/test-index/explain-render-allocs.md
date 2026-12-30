# Explain Table Formatter and Structured Row (#2341)

Owner: `crates/explain/src/lib.rs::tests::table_formatter_aligns_wide_unicode_long_padding_and_preserves_borders`; `crates/explain/src/json.rs::tests::explain_and_explain_analyze_rows_keep_exact_mode_and_cardinalities`
Lane: `//crates/explain:all`
Replay: `cargo test -p hawdb-explain --all-targets`

Covers zero-allocation chunked table border/padding formatting (ASCII, wide Unicode, empty rows, and padding boundary widths `31`, `32`, `33`, `70`) and exact column/mode/cardinality parity for `explain_output_row` and `explain_analyze_output_row` without double-building `operator_cardinalities`.
