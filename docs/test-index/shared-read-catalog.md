# Shared catalog for pinned readers (#2163)

Owner: `api::concurrent::publication::tests::sql_readers_share_the_pinned_catalog_until_mutable_graph_access` (hawdb)
Lane: `//:hawdb_unit_general_tests`
Replay: `cargo test --locked -p hawdb --lib -- api::concurrent::publication::tests`

Covers pointer sharing through SQL execution, detachment for mutable graph
execution, and retention of the original schema across a new publication.
Uses an in-memory database under the existing profile and timeout.

Also checks storage identity across SQL forks, graph detachment and replacement on DDL.
