# One table-name allocation per checkpoint change set (#2161/#2163)

Owner: `relational::row_page::live::tests::checkpoint_key_capture_allocates_the_table_name_once` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::row_page::live::tests::checkpoint_key_capture_allocates_the_table_name_once`

Protects `CheckpointChangeKeys::insert` in
`crates/storage/src/relational/row_page/live.rs`: only the first key of a table
allocates the owned table name. Later keys allocate what cloning them into a
`BTreeSet` allocates, and nothing more. Admission accounting is unchanged.

No lane, profile, or persistent format changes.
