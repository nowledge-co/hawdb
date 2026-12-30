# Zero-alloc canonical descriptor key validation and shallow bloom placeholders (#2161)

Owner: `canonical::tests::descriptor_tree_key_bytes_and_placeholder_bloom_decode_without_heap_allocations` (hawdb-storage); `canonical::point_read_scope_tests::unscoped_point_reads_skip_scope_rc_and_descriptor_key_copies` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- canonical::tests::descriptor_tree_key_bytes_and_placeholder_bloom_decode_without_heap_allocations canonical::point_read_scope_tests::unscoped_point_reads_skip_scope_rc_and_descriptor_key_copies`

Protects `CanonicalSegmentDescriptor::descriptor_tree_key_bytes` and
`CanonicalEndpointBloom::placeholder`, which keep shallow descriptor decodes
(`with_blooms = false`) on point reads and checkpointed adjacency resolutions
free of per-seek heap allocations for the 17-byte tree key and four unused
bloom buffers.

Verifies:
- `descriptor_tree_key_bytes` matches `descriptor_tree_key` byte-for-byte for
  both node and relationship descriptors.
- `decode_descriptor_tree_entry_selected(..., false)` allocates zero bytes on
  the heap while returning identical identity, extent, and record-id ranges.
- Placeholder blooms report zero bit length, zero false-positive estimate, and
  conservative `might_contain(_) == true` without panicking.
- Mismatched keys and invalid bloom headers still fail closed.
No lane, profile, or persistent format changes.
