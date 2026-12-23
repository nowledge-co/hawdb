# Typed search predicates, V5 synopses, and Filtered DiskANN pre-filtering (#2564)

Owner: `hawdb_search::document_encoding::descriptor::decode::tests`; `hawdb_optimizer_predicate::typed::tests`; `hawdb_search::typed_predicates::tests`; `hawdb_search::typed_predicates::integration_tests`; `hawdb::embedded_store::typed_candidate_tests`
Lane: `//crates/optimizer-predicate:hawdb_optimizer_predicate_tests`; `//crates/search:hawdb_search_tests`; `//:hawdb_unit_general_tests` (existing crates and root unit lanes; no new lane, profile, or timeout)
Replay: `cargo test --locked -p hawdb-search --lib --all-features streaming_v5_charges`; `cargo test --locked -p hawdb-optimizer-predicate --lib`; `cargo test --locked -p hawdb-search --lib --all-features typed_predicates`; `cargo test --locked -p hawdb --lib embedded_store::typed_candidate_tests`

Covers additive `TypedSearchPredicateSet` IR normalization (`HalfOpen` and
`Closed` empty intervals, empty `In`), fail-closed scalar/interval/bitemporal
evaluation (including exact `i64` values above `2^53` and
`malformed_typed_metadata_count`), optional V5 segment descriptors
(`HAWDB_SEARCH_SEGMENTS_V5`, `descriptor_version: 5`, manifest version 10)
with strict corruption refusal and pre-v10 reader rejection, V1-V4 fallback
without migration, postings prefilter non-bypass, delta-overlay filtering across
text/vector/hybrid modes, ACL non-weakening under `feature = "acl"`, and
Filtered DiskANN parity with exact vector search across resident, out-of-core,
`EmbeddedStoreHandle`, and `EmbeddedReadSnapshot` reads.

Streaming cleanup must charge duplicate tracking before each new V5 field, share the charge across both kinds, and release it on segment changes, errors and completion. The 1 MiB regression covers a large non-final segment and three individually affordable segments.
