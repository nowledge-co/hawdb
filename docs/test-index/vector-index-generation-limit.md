# Vector index size bound and scan limits (#3216)

Owner: `api::vector_index::build::tests::generation_limit` (hawdb, `src/api/vector_index/build/tests/generation_limit.rs`) and `api::vector_index::build::tests::vector_index_feed_limits_follow_max_documents_unless_set` (`src/api/vector_index/build/tests.rs`)
Lane: `//:hawdb_unit_general_tests` (existing unit lane)
Replay: `cargo test --locked -p hawdb --lib -- vector_index_`

`VectorIndexBuildOptions.max_generation_bytes` bounds create, rebuild and
catch-up. A build over it fails naming that option, and the previously published
index stays usable, and the error says whether the caller set the limit or it was
derived from the rows, dimension and current generation size. Consumer status
reports the reopen memory lower bound this process has seen. Reopen takes no bound from the caller: it verifies every
artifact against the length and digest in the receipt-authenticated metadata,
and refuses a truncated, extended or altered file. A reopen or refresh that runs
short of working memory says how much it needs at least and which setting to
raise, and the same index then opens without a rebuild. Unset scan limits follow
`max_documents`. No persistent format changes.
