# Stack-allocate relationship header in `checkpoint_writer::record` (#2161)

Owner: `canonical::checkpoint_writer::record::tests::relationship_header_stack_buffer_matches_reference_across_varint_bounds` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- canonical::checkpoint_writer::record::tests::relationship_header_stack_buffer_matches_reference_across_varint_bounds`

Protects the zero-allocation `[u8; 25]` stack header used by
`relationship_with_preparation` (reusing `encode_varint_u64_array` and
`encode_varint_u32_array`).

Verifies byte-exact parity against `encode_relationship_with_property_spills`
for minimum (`0`), varint boundary (`0x7f`/`0x80`), and maximum
(`u64::MAX`/`u32::MAX`, full 25-byte header) relationship records, plus clean
`RuntimeGovernor` memory accounting back to `0`.
No lane, profile, or persistent format changes.
