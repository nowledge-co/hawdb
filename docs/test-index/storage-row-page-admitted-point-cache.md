# Admitted foreground point reads use the row-page cache (#3217)

Owner: `relational::row_page::demand::tests::admitted_page_cache` (hawdb-storage, `crates/storage/src/relational/row_page/demand/tests/admitted_page_cache.rs`)
Lane: `//crates/storage:hawdb_storage_tests` (existing unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- admitted_page_cache`

A foreground point read that runs under query memory admission (the path vector
search uses to fetch its candidate rows) may use the serving segment cache. A hit
takes no I/O wave and no query memory for the page, and still honours
cancellation and the read limits. A miss is read and verified under the query's
admission, and is published only after verification, charged to the cache before
the query releases it; a page the cache refuses stays charged to the query. A
read cancelled at any I/O wave, or of a damaged page, publishes nothing. A private
(checkpoint or recovery) read neither uses nor changes the cache. No persistent
format changes.
