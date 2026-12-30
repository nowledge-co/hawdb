# Zero-clone endpoint existence checks in graph mutations (#2161)

Owner: `store::graph_mutation::endpoint_existence_tests` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- store::graph_mutation::endpoint_existence_tests`

Protects `GraphStore::create_relationship` and `merge_connected_node_ops`,
which validate node existence via `GraphStore::contains_node` instead of
cloning or decoding full `NodeRecord` payloads via `node_owned`.

Verifies:
- Missing source and target nodes return the exact existing error messages.
- Resident and out-of-core canonical endpoint checks allocate `< 32 KiB` even
  when both endpoint nodes carry 64 KiB string properties.
- Tombstoned nodes fail closed as missing endpoints.
No lane, profile, or persistent format changes.
