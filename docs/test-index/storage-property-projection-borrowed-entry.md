# Borrowed `ProjectionArtifactBuilder::push_borrowed` and buffered block encoding (#2161)

Owner: `property_projection::tests::borrowed_resident_writer_matches_owned_artifact_bytes_and_signed_zero_bounds` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- property_projection::tests::borrowed_resident_writer_matches_owned_artifact_bytes_and_signed_zero_bounds`

Protects the zero-per-entry-clone path in `write_from_resident_indexes` and
`ProjectionArtifactBuilder::push_borrowed`, which encodes values directly into a
reusable block byte buffer (`pending_encoded`), compares canonical encoded bytes
for `max_key` updates, and drops oversized retained buffers after `flush_block`.

Verifies byte-exact artifact, descriptor-page, SHA-256, entry-count, and
block-count parity against the owned `write_fallible` path across `-0.0`,
`+0.0`, duplicate `Int(1)`, `Float(1.0)`, `String`, and multi-block flushes.
No lane, profile, or persistent format changes.
