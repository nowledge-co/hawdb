# ORDER BY binding in CTEs and derived tables (#2348)

Owner: `query::tests::compound_queries::select_tails_preserve_output_names_and_grouped_input_keys`
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational select_tails_preserve_output_names_and_grouped_input_keys --lib`

The fixture exercises output-label precedence when an input column shares the
implicit name of a computed projection. It checks qualified columns and
positions in grouped results, sorting by an unprojected group key before
limiting output, and rejection of invalid group keys and output positions
during both planning and execution.
