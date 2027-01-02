# Persistent relational index slot padding

Owner: `hawdb_storage::relational::index_shadow::tests`
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib sparse_slots_match_dense_bytes -- --nocapture`

Compare three short leaf pages with the dense encoder, including the final
slot, logical length, SHA-256 and CRC32C. Before each subsequent page, the
file must end at the encoded payload. The reported write payload excludes
zero padding. Physical allocation depends on the filesystem. Replay the full
`index_shadow` suite for publication, lookup and corruption checks.
