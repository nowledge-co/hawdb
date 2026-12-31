# Serializable composite primary-key reads (#3178)

Owner: `api::tests::concurrent_transactions::serializable`, `store::read_dependencies::relational_indexes` and `version::tests`
Lane: Existing `//:hawdb_unit_concurrent_tests` and `//crates/storage:hawdb_storage_tests` native checked suites.
Replay: `cargo test --locked -p hawdb --lib concurrent_transactions::serializable` and `cargo test --locked -p hawdb-storage --lib -- read_dependencies read_summary_collapse version::tests --test-threads=2`

The in-memory tests interleave a serializable read and a pending output
write with an independent commit. They cover disjoint prefixes, two prefix
lengths, membership and payload dependencies held together, residual
filters and ordering, missing leading equalities, insert/delete, movement
across and within prefixes, and empty-range ABA. Storage tests check that
repeated prefixes share the metadata budget, overflow is reported, and
history collapse retains the shared barrier. The isolated descriptor tests
in the broader storage filter may need a higher local file limit on macOS.
No new lane, fixture dependency or timeout.

Ordered first-key coverage (#3197) uses the same owners and lanes. Test
earlier and later inserts, endpoint deletion, payload-only changes, a
missing district with a nonempty successor, private deletes and repeated
reads, gap ABA at BIGINT minimum and conservative fallbacks for residuals,
ordering, projections and pagination. The storage test verifies that a
shared validation budget counts retained tombstones and refuses partial
coverage after exhaustion.

The companion prepared-read check in `api::dependency_read::soundness_tests`
compares pinned and live first keys after an intervening insert, including
both BIGINT extrema. Replay with
`cargo test --locked -p hawdb --lib ordered_first_key_uses_the_pinned_source`.
