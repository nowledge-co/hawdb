# Inline `SearchFieldPruningAccumulator` and bounded `filtered_documents` reservation

Owner: `pruning_accumulator_preserves_order_and_kinds_without_inner_sets`, `filtered_document_reserve_guards_empty_low_and_skewed_filters` (hawdb-search)
Lane: `//crates/search:hawdb_search_unit_tests` (existing search unit lane)
Replay: `cargo test --locked -p hawdb-search --lib -- "pruning_accumulator_preserves_order|filtered_document_reserve_guards"`

`SearchFieldPruningAccumulator` (`crates/search/src/lib.rs`) previously stored a
`BTreeMap<String, SearchFieldPruningStats>` with heap-allocated `BTreeSet<String>` sets for
static operation kinds and value kinds (cloning the single value-kind string again in
`into_reports`). On `res_diskann_filtered_4k_d64`, `SearchFieldPruningAccumulator::new`
accounted for `4 allocs / 1,185 B/q`. It now keeps field names in a sorted `Vec` (preserving the owned `SearchFieldPruningAccumulator`
type used by `out_of_core::query_output::report`), tracks operation kinds in a 9-bit
`PruningOpKinds(u16)` mask emitted in exact ASCII lexicographical order, and tracks value kinds
in `PruningValueKind` (`Empty | Single | Mixed`), leaving the public
`SearchPredicateFieldPruningReport` unchanged.

`filter_search_documents_with_segment_pruning_typed` previously let `filtered_documents`
double from empty across all segments (`7 allocs / 8,128 B/q` on
`res_diskann_filtered_4k_d64`). `reserve_filtered_documents_once` now performs a single
bounded speculative reservation only after at least `512` scanned documents and `64`
matches on a segment that produced new matches, capped at `min(remaining, matched * 8)`
with `1/16` headroom so empty, low-selectivity, and front-loaded skewed filters do not
regress.

No lane, profile, public API, or persistent format changes.
