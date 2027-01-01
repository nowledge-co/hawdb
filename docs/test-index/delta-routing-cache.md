# Row delta routing directory

Owner: hawdb_storage::relational::row_page::delta::tests
Lane: Existing native storage unit tests.
Replay: `cargo test --locked -p hawdb-storage --lib relational::row_page::delta`

Check distant and adjacent probes, cache hits, lease release, bypass under insufficient capacity and corruption after warming.
