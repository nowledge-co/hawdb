# Reusable key and row-id buffers in TreeWriter (ref #2161, #2163)

Owner: hawdb_storage::relational::index_shadow::lock_tests
Lane: `//crates/storage:hawdb_storage_tests` (existing required storage lane)
Replay: `cargo test --locked -p hawdb-storage --lib relational::index_shadow::lock_tests::tree_writer_reuses_buffers_and_preserves_order_and_empty_key_errors`

Verifies that `TreeWriter::push` reuses a single `last_key: Vec<u8>` buffer
(with explicit `has_last_key: bool` so an empty key is distinguished from the
uninitialized state), `TreeWriter::write_encoded_postings` borrows
`self.identity` without cloning `namespace`/`name` and reuses a single
`previous_row_id: Vec<u8>` buffer across both inline/paged posting lists and
consecutive keys, exact ordering/duplicate/empty-key error precedence and
messages are preserved, and allocation counts stay bounded to buffer reuse.
