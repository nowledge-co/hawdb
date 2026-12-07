# Borrowed WAL encoding, property scratch reuse, and zero-clone graph apply

Owner: `wal::binary::tests` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- wal::binary::tests`

Persistent WAL appends previously cloned `Vec<WalOp>` / `WalOp` into an owned
`WalEntry` solely to encode it and discard the clone, allocated fresh
`MessageEncodeBuffers` per `CreateNode` / `CreateRelationship` property map,
and `graph_apply` performed an extra B-tree lookup plus deep clone of every
newly inserted `NodeRecord` / `RelRecord` to update basic statistics and
resident indexes.

`encode_binary_wal_single` and `encode_binary_wal_batch` now encode borrowed
`&WalOp` / `&[WalOp]` slices directly, `MessageEncodeBuffers` reuses its
property entry and value scratch buffers across all ops in a batch (still
releasing buffers above `MAX_RETAINED_MESSAGE_BUFFER_BYTES`), and
`apply_create_node_with_labels` / `apply_create_relationship` update statistics
and resident indexes before moving the record into `self.nodes` /
`self.relationships`. The `wal::binary::tests` regressions verify byte-for-byte
parity with `encode_binary_wal_record`, O(1) allocation counts for 1,024-op
create batches, and oversized buffer release. Production latency is measured
separately by `cargo bench --locked -p hawdb-storage --bench wal_write_and_apply`.
No lane, profile, or persistent format changes.
