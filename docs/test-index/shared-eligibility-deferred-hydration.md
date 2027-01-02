# Shared eligibility across vector/BM25 scans and deferred metadata hydration (#2964)

Owner: `hawdb-search` (`lexical_projection`, `out_of_core::candidate_set`, `out_of_core::shared_eligibility`) and `api::tests::shared_eligibility`.
Lane: `//crates/search:hawdb_search_tests` and `//:hawdb_unit_general_tests`.
Replay: `cargo test --locked -p hawdb-search --lib out_of_core::tests` and `cargo test --locked -p hawdb --lib shared_eligibility`.

Verifies ordinal-driven selective lexical block skipping (`resolve_sorted_document_ordinals` + `TermPostingStream::skip_to`), pinned-snapshot `SharedSearchEligibility` reuse across vector/BM25/hybrid legs, batched `ExternalEligibleIds` deduplication and consistency fencing across interleaved writes and reopen, soft-lexical eligibility preservation, and deferred metadata-only hydration (`lookup_search_projection_metadata`) without decoding text content blocks or raw vectors.
