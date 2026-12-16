# Search record admission across spool formats

Owner: `out_of_core::generation_writer::tests::default_record_admission_counts_binary_spool_bytes`; `tools/shiro/src/storage_main.rs::tests::search_record_admission_seeded_campaign_preserves_published_generation`
Lane: `//crates/search:hawdb_search_tests` (presubmit). Local-only `//tools/shiro:shiro_storage_tests` in `//tools/shiro:shiro_tests`.
Replay: `cargo test --locked -p hawdb-search --lib default_record_admission_counts_binary_spool_bytes`; `cargo test --locked --manifest-path tools/shiro/Cargo.toml --bin shiro-storage search_record_admission_seeded_campaign_preserves_published_generation`

The presubmit checks a fixed 66-byte binary record with a UTF-8 body, two
floats and a metadata pair. Reject 65 bytes and accept 66 at the default settings.

In Shiro, replay seed 392, cases 0 through 47, for the default CompactDeduplicated
writer and explicit MetadataBlocks and Compatible writers. Count binary
fields or hex text independently of the production encoder. Check exact
record and logical byte limits, then lower one of the record, logical or
spool limits by one byte. Rejection must poison the writer, leave the
published generation readable and remove staging directories.

Replay this family when changing the default format, spool framing or
record accounting. Each case publishes and reopens a temporary generation.
