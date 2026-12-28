# Zero-allocation unfiltered `CandidateDocuments` view in `hawdb-search`

Owner: `resident_documents::tests::candidate_documents_all_and_filtered_share_lookup_and_order` (hawdb-search)
Lane: `//crates/search:hawdb_search_unit_tests` (existing search unit lane)
Replay: `cargo test --locked -p hawdb-search --lib -- resident_documents::tests::`

Unfiltered resident search queries previously materialized and sorted a full
`Vec<&SearchDocument>` (`4,096 × 8 B = 32,768 B` on 4K-document indexes)
inside `filter_search_documents_with_segment_pruning_typed` even though
`ResidentDocuments` is already a sorted map (`hawdb#1918`).

`FilteredDocuments::All` now avoids allocating that pointer `Vec`, and
`CandidateDocuments<'a>` provides a `Copy`, zero-allocation sorted view across
`crates/search/src/{lib,vector_execution,resident_diskann}.rs`. In addition,
`query_matches_bounded_with_control` returns empty terms/spans immediately when
`query_terms` is empty. The regression verifies `All` and `Filtered` variants
share identical `len`, `get` lookup, and sorted iteration behavior.

No lane, profile, or persistent format changes.
