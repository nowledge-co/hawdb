# Registry migrations with Cypher graph schema DDL (#2014)

Owner: `api::tests::system_schema_cypher`; `hawdb-relational system_schema::tests::sql_only_migration_checksum_is_unchanged_and_cypher_is_bound`; `hawdb_moonbit::schema::tests::decode_and_apply_registries_v1_to_v2_with_cypher_index`; `bindings/moonbit/tests/conformance/main.mbt::schema_migrations_case`
Lane: `//:hawdb_unit_general_tests` (existing required native general lane); `//crates/relational:hawdb_relational_tests` (existing required crates lane); `//bindings/moonbit/native:hawdb_moonbit_rust_tests` (existing `Native Bindings` and `MoonBit Native SDK` lanes); `//bindings/moonbit:hawdb_moonbit_conformance_test` / `//bindings/moonbit:hawdb_moonbit_tests` and `Full native conformance (windows-2025)` (existing `MoonBit Native SDK` lanes)
Replay: `cargo test --locked -p hawdb --lib -- api::tests::system_schema_cypher::`; `cargo test --locked -p hawdb-relational --lib system_schema`; `bazel test //bindings/moonbit/native:hawdb_moonbit_rust_tests`; `bazel test --test_env=PATH --test_env=HOME //bindings/moonbit:hawdb_moonbit_tests`; `(cd bindings/moonbit && moon run --target native tests/conformance)`

Registry migrations with Cypher graph schema DDL (#2014) are owned by
`api::tests::system_schema_cypher` in `//:hawdb_unit_general_tests` (the
existing required native general lane) and by
`system_schema::tests::sql_only_migration_checksum_is_unchanged_and_cypher_is_bound`
in the `hawdb-relational` unit tests. They cover a `CREATE INDEX ON :Memory(id)`
migration that backfills existing nodes (resident and out of core), is recorded once, is not re-applied on
reopen and is used by lookups and SET; two owners whose Cypher unique
constraint fails publish neither owner, table nor index; data-writing, read and
`CHECKPOINT` Cypher is refused before any write; a changed applied Cypher
statement is checksum drift; an existing identical index is reused and an
existing range index is kept next to the new equality index; on an out-of-core
database the first SET after the migration seeks the index without reopening
and MERGE does not scan the label; and an SQL-only checksum equals the value
computed on main before the change. The MoonBit native binding surface (#968,
#2074) is additionally covered by
`hawdb_moonbit::schema::tests::decode_and_apply_registries_v1_to_v2_with_cypher_index`
in `//bindings/moonbit/native:hawdb_moonbit_rust_tests` and the executable
`schema_migrations_case` (`CASE_PASS schema.migrations`) in
`bindings/moonbit/tests/conformance/main.mbt` under
`//bindings/moonbit:hawdb_moonbit_tests` and `Full native conformance
(windows-2025)`, exercising `engine_system_schema_expected_version()`,
multi-owner atomic v1 apply with Cypher index DDL, v1-to-v2 `ALTER TABLE ADD
COLUMN DEFAULT` row rewrite, idempotent re-apply, checksum drift fail-closed
refusal, and read-only pending upgrade returning
`HawdbError::is_schema_migration_required()` (`system_schema_upgrade_required`).
No lane, profile or persistent format changes.
