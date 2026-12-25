# Snowball scratch memory

Owner: `hawdb-search` (`analyzer_stream::tests`, `query_matches::tests`)
Lane: `//:hawdb_search_tests` (existing unit suite, no new CI job)
Replay: `cargo test --locked -p hawdb-search --lib german_stem_scratch`

Both raw and lowercased German words must be refused when only the output
fits. With sufficient memory the ledger must cover the single in-place character
buffer and output, release scratch before returning the stem and reach zero after drop.
Replay `cargo test --locked -p hawdb-core --lib text_analysis::stemmer` for
the in-place expansion and compaction check on the core stemmer.
No external fixtures or known slow paths.

Replay `cargo test --locked -p hawdb-search --lib shared_language_terms` for
all eight language profiles, SQL parity, raw spans, repeated words, and streamed
input. Legacy v5 expansion oracles remain active for migration reads.

Replay `cargo test --locked -p hawdb-search --lib shared_language_` for
overlapping CJK unigram and bigram byte ranges under span limits, German
stemming and decomposed accents in the original field, and alias frequency
parity across collected, admitted and streamed tokens.
