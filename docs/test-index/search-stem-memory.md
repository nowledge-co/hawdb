# Snowball scratch memory

Owner: `hawdb-search` (`analyzer_stream::tests`)
Lane: `//:hawdb_search_tests` (existing unit suite, no new CI job)
Replay: `cargo test --locked -p hawdb-search --lib german_stem_scratch`

Both raw and lowercased German words must be refused when only the output
fits. With sufficient memory the ledger must cover the simultaneous character
buffers, release scratch before returning the stem and reach zero after drop.
No external fixtures or known slow paths.
