# Search content block framing (#1957)

Owner: `out_of_core::content_blocks::tests::blocks1_two_block_golden_vector`
Lane: `//crates/search:hawdb_search_tests`
Replay: `cargo test --locked -p hawdb-search --all-features --lib content_blocks`

The [two-block fixture](../SEARCH_CONTENT_BLOCKS.md#two-block-reference-vector-layout-2)
catches layout or checksum drift even when the reader and writer change
together. It uses two fixed zstd frames in memory, with no additional
features, external data, isolation or timeout changes.
