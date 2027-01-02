# Reusable `last_key` and leaf buffer in `GraphDescriptorTreeBuilder` (#2161/#2163)

Owner: `graph_descriptor_tree::tests::builder_reuses_last_key_and_leaf_buffer_preserving_order_and_errors` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- graph_descriptor_tree::tests::builder_reuses_last_key_and_leaf_buffer_preserving_order_and_errors`

Protects `GraphDescriptorTreeBuilder` in `crates/storage/src/graph_descriptor_tree/builder.rs`:
- replaces `last_key: Option<Vec<u8>>` with `last_key: Vec<u8>` + `has_last_key: bool`
  (starting empty and updated strictly after `validate_leaf_input` and
  `entry_payload_bytes <= max_payload_bytes` checks via `clear()` +
  `extend_from_slice(&key)`) to eliminate per-entry `last_key` clones;
- reclaims `leaf_entries` back into the builder after a successful leaf flush
  while preserving `pending_leaf_page` error-retry semantics;
- accounts `self.last_key.capacity()` in `observe_resident_leaf()` so
  `peak_resident_bytes` reflects the retained buffer capacity.

No lane, profile, or persistent format changes.
