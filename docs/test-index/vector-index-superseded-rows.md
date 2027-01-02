# Unfiltered vector queries over superseded rows (#3257)

Owner: `api::vector_index::build::tests::retractions` (hawdb, `src/api/vector_index/build/tests/retractions.rs`)
Lane: `//:hawdb_unit_general_tests` (existing unit lane)
Replay: `cargo test --locked -p hawdb --lib -- retractions`

After catch-up, an older layer still holds vectors that a later run updated or
deleted. An unfiltered vector index query leaves them out of each DiskANN
layer's results with one bitmap per layer, built once per index generation and
funded when the generation opens, instead of listing every visible ID on each
query. The
test checks that the ten nearest results are those of the live rows with few
rows superseded, with almost all of a layer superseded, and after reopen.
`retracted_rows_are_dropped_from_the_window_only_while_it_can_answer`
(hawdb-search, `cargo test --locked -p hawdb-search --lib -- retracted_rows`)
covers a graph larger than its navigation window: a window that answers, one
that is searched, left with less than half of itself and replaced by the
exclusion walk, and one that is skipped because it cannot answer. It also checks
that the reported work includes both passes.

Filtered queries, Float16 graphs and non-DiskANN layers still use the ID list.
No persistent format changes.
