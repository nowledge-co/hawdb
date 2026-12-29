# Checkpoint Block Table Streaming Object Reference (#2341)

Owner: `crates/storage-codec/src/checkpoint_block_table.rs`
Lane: `//crates/storage-codec:hawdb_storage_codec_tests`
Replay: `cargo test --locked -p hawdb-storage-codec --all-targets`

## Purpose & Failure Modes

Verifies that `CheckpointBlockTable::object_reference()` streams header, entries, and inner SHA-256 trailer through `hawdb_storage_contracts::identity_hasher` + `IntegrityHasher` with stack buffers and zero heap allocations while remaining bit-identical to `encode()`:

- **Byte-for-byte digest parity**: `streaming_object_reference_matches_encoded_bytes_across_shapes` covers empty tables, single entries with and without `spill_namespace`, and multi-part tables, verifying round-trip `decode(&encode(&table)?)` and exact `ObjectReference` equality.
- **Validation and size-limit parity**: `streaming_object_reference_matches_encode_validation_and_size_errors` verifies that invalid tables constructed via `from_validated_entries` return the exact same error from `object_reference()` and `encode()`, and checks `checked_encoded_len` overflow and `MAX_CHECKPOINT_BLOCK_TABLE_BYTES` errors.

## Scope

- Default-feature unit tests in `hawdb-storage-codec` (`checkpoint_block_table::object_reference_tests`).
- No `pub` API, wire-format, `Cargo.*`, or `BUILD.bazel` changes.
