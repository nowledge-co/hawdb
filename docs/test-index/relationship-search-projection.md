# Optional relationship search projection changefeed and dual-endpoint ACL recheck (#2564)

Owner: `crates/storage/src/projection.rs` (`projection_document_id_for_relationship_never_falls_back_to_physical_rel_id`); `crates/storage/src/checkpoint.rs` (`relationship_search_projection_changes_round_trip_and_preserve_v1_bytes`); `crates/system-sql/src/graph_store_adapter.rs` (`relationship_changefeed_view_exposes_ten_columns_without_changing_legacy_view`); `src/api/tests/system_introspection.rs` (`system_relationship_changefeed_persists_across_reopen_and_enforces_limits`); `src/api/tests/relationship_search_projection.rs`
Lane: `//:hawdb_unit_general_tests` (default and `--features acl` modes); `//crates/storage:storage_tests`; `//crates/system-sql:system_sql_tests`
Replay: `cargo test --locked -p hawdb --no-default-features --lib relationship_search_projection`; `cargo test --locked -p hawdb-storage --lib projection`; `cargo test --locked -p hawdb-storage --lib checkpoint`; `cargo test --locked -p hawdb-system-sql --lib`; `cargo test --locked -p hawdb --lib system_introspection`; `cargo test --locked -p hawdb --lib relationship_search_projection`; `cargo test --locked -p hawdb --features acl --lib relationship_search_projection`; `cargo test --locked -p hawdb --lib search_projection_consumer`

Covers the opt-in v2 relationship search projection changefeed
(`DatabaseConfig::capture_relationship_search_changes`, default `false`),
optional checkpoint lines omitted when disabled for v1 byte-identity, the
10-column `system.search_projection_relationship_changefeed` view (leaving the
6-column legacy view untouched), additive `ProjectionDomainSpec` and
`SearchProjectionDefinition::from_domains` (preserving v1 definition hashes when
`relationship_types` is empty and recording
`VersionKey::ReadRelationshipDomain`), `build_relationship_search_document` with
typed `IntervalOverlaps` pushdown, differential oracle parity against full
rebuild across create/update/rename/delete/elision/overflow/reopen, and
dual-endpoint canonical ACL recheck across `DatabaseReadTransaction` and
`EmbeddedReadSnapshot` (enforcing visibility on the edge and both endpoints,
plus fail-closed row and payload byte budgets).

The minimal build checks resident documents through UUID deletion and endpoint
renames without requiring text search. Full-text builds additionally check
ranked hits and temporal filters. Rebind must use the same stable UUID fallback
as indexing when the explicit relationship ID contains control characters.
