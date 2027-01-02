# HawDB MoonBit native binding

Starting with v0.56.0, HawDB guarantees backward compatibility for supported
public APIs, bindings, query behavior and stored data. New releases must read
existing databases directly or provide a lossless migration. See the
[compatibility policy](https://github.com/nowledge-co/hawdb/blob/main/docs/COMPATIBILITY.md).

MoonBit programs access HawDB's embedded Rust engine directly through the native
FFI. The adapter exports Rust functions with the C calling convention for
MoonBit; it does not depend on `bindings/ffi` or start a database server.

## Build and test

The adapter depends on the current HawDB checkout through the repository's
Bazel `//:hawdb` target. The Native Bindings workflow runs the adapter's
Rust tests on every engine change; they need no MoonBit toolchain:

```sh
bazel test --test_output=errors //bindings/moonbit/native:hawdb_moonbit_rust_tests
```

The executable conformance suite needs the MoonBit native toolchain on `PATH`.
Its Bazel target is tagged `manual`, so wildcard patterns such as `//...` skip
it. The MoonBit Native SDK workflow runs it on Linux/macOS for SDK changes and
mainline engine changes:

```sh
bazel test --test_output=errors --test_env=PATH --test_env=HOME \
  //bindings/moonbit:hawdb_moonbit_tests
```

The suite tests Rust handle lifecycles and MoonBit's real embedded-engine
behavior: SQL/Cypher, typed values, write counters and SQL `affected_rows`,
batch execution, transactions, open options, durable reopen, storage probing,
checkpoints, backup/restore, scrub, logical dump export/import/verify, EXPLAIN,
errors, and read-only access. Native link flags are supplied at build time by
the `--moonbit-unstable-prebuild` hook in `tools/native_link.mbtx`, which
resolves the cargo-built static archive for the host platform; no link paths
are stored in the MoonBit manifests.

Windows native executable conformance also runs in that workflow until the
same executable test can run through Bazel on Windows. That job builds the
adapter against the current local HawDB source with Cargo.

## API

- Opening & lifecycle: `open(path)`, `open_read_only(path)`,
  `open_with_options(path, options)`, `open_in_memory()`,
  `open_in_memory_with_options(options)`, `Database::is_open()`, and
  `Database::close()`. `OpenOptions` exposes `deployment_profile`
  (`SharedHost` / `MobileEmbedded`, plus `OpenOptions::mobile()`),
  `namespace_durability_anchor`, `read_only`, `durability`
  (`SyncOnEveryWrite` / `SyncOnCheckpoint`), `max_read_result_rows`,
  `max_read_intermediate_rows`, `max_read_result_payload_bytes`,
  `relational_monotonic_append_fast_path`,
  `relational_only_v9_recovery` (strictly read-only relational migration helper
  for pre-v10 databases), `release_mapped_pages_after_search`, and
  `disk_capacity_policy` (`DiskCapacityPolicy`).
- Typed queries & batch execution: `Database::query(statement, named_params)`
  for Cypher, `Database::query_sql(statement, positional_params)` for SQL,
  `query_or_raise` / `query_sql_or_raise`, metadata-returning
  `Database::execute` / `Database::execute_sql` / `execute_or_raise` /
  `execute_sql_or_raise`, and `execute_many` / `execute_many_sql`
  (single-transaction batch execution). Typed queries use a compact binary wire
  codec directly between MoonBit `Bytes` and Rust `&[u8]` (zero JSON DOM
  allocation, zero Base64 for binary payloads, exact IEEE-754 float bit
  preservation).
- Materialized results: `QueryResult` preserves its `{ columns, rows }` shape
  and adds `row_count()`, `is_empty()`, `column_index(column)`, and
  `get(row, column)`. `QueryExecution` (returned by `execute*` and
  `Transaction::commit_execution`) exposes `result` (`QueryResult`), `counters`
  (`QueryCounters` with `contains_updates()`), `affected_rows` (SQL RowPage DML
  count), plus forwarding helpers `row_count()`, `is_empty()`,
  `column_index(column)`, and `get(row, column)`.
- `Value` types for null, bool, signed Int64, floating-point numbers (preserving
  NaN and infinities), text, bytes, exact Decimal, UUID, temporal (`date`,
  `localtime`, `localdatetime`, `datetime`, `duration`), vector, list, and map
  values.
- Write/read transactions: `begin`, `begin_read`, `commit`, `commit_execution`,
  `rollback`, `with_transaction`, `with_read_transaction`,
  `Transaction::query`, `Transaction::query_sql`,
  `Transaction::query_or_raise`, `Transaction::query_sql_or_raise`,
  `Transaction::execute`, `Transaction::execute_sql`,
  `Transaction::execute_or_raise`, `Transaction::execute_sql_or_raise`,
  `Transaction::execute_many`, and `Transaction::execute_many_sql`.
- Format versions & storage probing: `version()`, `format_version()`,
  `dump_format_version()`, and file-only `probe_storage(path)`.
- Maintenance, durability, archives & diagnostics: `Database::checkpoint()`,
  `Database::settle_pending_schema_checkpoints()`, `Database::backup_to(dest)`,
  `restore_backup(src, dest)`, `Database::scrub_storage()`,
  `Database::export_logical_dump(dest)`, `import_logical_dump(src, dest)`,
  `import_logical_dump_with_schema_migrations(src, dest, registries)`,
  `verify_logical_dump(path)`, `confirm_logical_dump_publication(dest)`,
  `Database::export_logical_dump_archive()`,
  `verify_logical_dump_archive(archive)`, `Database::explain(cypher, params)`,
  `Database::explain_analyze(cypher, params)`, and
  `Database::write_slow_query_log_jsonl(path)`.
- Runtime governance & branch lifecycle (mainline Rust APIs):
  `Database::disk_capacity_policy()`,
  `Database::set_disk_capacity_policy(policy)`,
  `Database::disk_capacity_snapshot()` (`DiskCapacitySnapshot` /
  `DiskCapacityState` / `DiskCapacityThresholds`), `Database::is_in_memory()`,
  `Database::deployment_profile()`, `Database::commit_epoch()`,
  `Database::graph_change_commit_epoch()`,
  `Database::refresh_runtime_resources()`, `Database::list_branches()`,
  `Database::describe_branch(selector)`,
  `Database::create_branch(parent, expected_epoch, idempotency_key, name?, owner?)`,
  and `Database::delete_branch(selector)`.
- Versioned system schema migrations: `SchemaMigration`,
  `SchemaMigrationRegistry`, `engine_system_schema_expected_version()`,
  `Database::schema_migration_status(registries)`,
  `Database::apply_schema_migration_registry(registry)`, and
  `Database::apply_schema_migration_registries(registries)`.
- Structured errors: `HawdbError` (`Engine(code, message)`, `Codec`, `Closed`),
  `HawdbError::describe()`, `HawdbError::code()`,
  `HawdbError::is_unsupported_storage_format()`,
  `HawdbError::is_schema_migration_required()`, `HawdbError::is_read_only()`,
  `HawdbError::is_disk_capacity()`, `Database::last_error_retryable()` /
  `Transaction::last_error_retryable()`, and `Database::last_error_json()` /
  `Transaction::last_error_json()` (preserving `disk_capacity`,
  `resource_budget`, `reason`, `path`, `live_overlay_limit`,
  `out_of_core_delta_limit`, and `wal_limit` metadata).
- Autocommit `query` / `query_sql` calls fail while a write transaction is
  open on the same database; run those statements through the transaction.
- `Database::close()` rolls back an open write transaction, releases every
  read snapshot and the database itself, so the same path can be reopened
  immediately. Outstanding transaction handles then report `Closed`.

SQL/Cypher semantics and durability come from HawDB; they are not reimplemented
by the binding. The internal wire encodings are not a stable public ABI. Native
MoonBit handles are not advertised for cross-thread sharing.

See `tests/conformance/main.mbt` for the executable behavior contract.
