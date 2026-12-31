# Serializable composite primary-key reads (#3178)

Owner: `api::tests::concurrent_transactions::serializable`, `store::read_dependencies::relational_indexes` and `version::tests`
Lane: Existing `//:hawdb_unit_concurrent_tests` and `//crates/storage:hawdb_storage_tests` native checked suites.
Replay: `cargo test --locked -p hawdb --lib concurrent_transactions::serializable` and `cargo test --locked -p hawdb-storage --lib -- read_dependencies read_summary_collapse --test-threads=2`

The in-memory tests interleave a serializable read and a pending output
write with an independent commit. They cover disjoint prefixes, two prefix
lengths, membership and payload dependencies held together, residual
filters and ordering, missing leading equalities, insert/delete, movement
across and within prefixes, and empty-range ABA. Storage tests check that
repeated prefixes share the metadata budget, overflow is reported, and
history collapse retains the shared barrier. The isolated descriptor tests
in the broader storage filter may need a higher local file limit on macOS.
No new lane, fixture dependency or timeout.
