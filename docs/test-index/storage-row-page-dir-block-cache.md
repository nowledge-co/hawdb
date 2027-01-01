# Foreground reads cache row-page directory blocks (#3227)

Owner: `relational::row_page::demand::tests::dir_block_cache` (hawdb-storage, `crates/storage/src/relational/row_page/demand/tests/dir_block_cache.rs`); `row_page_dir::tests::selection_matches_a_search_over_the_decoded_block` (hawdb-storage-codec, `crates/storage-codec/src/row_page_dir.rs`)
Lane: `//crates/storage:hawdb_storage_tests`, `//crates/storage-codec:hawdb_storage_codec_tests` (existing unit lanes)
Replay: `cargo test --locked -p hawdb-storage --lib -- dir_block_cache` and `cargo test --locked -p hawdb-storage-codec --lib -- row_page_dir`

A chunked (`SKRPGM06`) row root must not reread a directory block from disk for
every foreground lookup. The tests damage the block file after a first read, so
only a cached block can still answer. A damaged block is never cached, a cache
that refuses admission still answers, a block that point reads keep using survives
a scan larger than the cache, and a private (checkpoint or recovery) read does not
publish. No persistent format changes.
