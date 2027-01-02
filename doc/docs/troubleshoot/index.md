---
title: Troubleshooting & Diagnostics
description: Common HawDB errors, root causes, and resolution steps — writer lease locks, format mismatches, missing compression, read budgets, and diagnostics.
slug: /troubleshoot
---

# Troubleshooting & Diagnostics

## Common errors and fixes

| Symptom / Error | Cause | Resolution |
| --- | --- | --- |
| **Opening the same database fails immediately** | Another process (or a second writable handle) holds the directory's exclusive writer lease. | Share one `Database` / `HawDBEmbedded` handle across threads within a single process, or open with `read_only = true` when supported. |
| **`UnsupportedStorageFormat` (`unsupported_storage_format`)** | The database directory was written with a different `persistent_format_version`. No files were modified. | Re-open with the older library, export with `export_logical_dump` (`hawdb_export`), and import into a fresh directory with the new library. See [Backup, Logical Dump & Upgrades](/operations/backup-and-upgrade/). |
| **Missing compression backend (Rust)** | Since `0.47.0`, the `hawdb` Rust crate bundles no Zstd implementation; a checkpoint or compressed read/write ran before registration. | Call `hawdb::compression::install_compression_backend` once at process startup. (Language bindings install `bindings/compression-zstd` automatically.) |
| **`HawDBError::CapabilityUnavailable`** | A feature (e.g. `full-text-search`, `vector-search`, `graph-analytics`, `acl`) was omitted at compile time or disabled at runtime. | Rebuild with the required Cargo feature (see [Cargo Feature Flags](/reference/feature-flags/)) and enable it in `DatabaseConfig::runtime_capabilities`. |
| **`HawDBError::ReadBudgetExceeded`** | A read exceeded `max_read_result_rows`, `max_result_rows`, or `max_read_result_payload_bytes` (or the `HawDBEmbedded` governor budget). | Add `LIMIT` / pagination, reduce projected columns, or raise the explicit host/session budget. See [Read Budgets & Result Limits](/develop/budgets-and-limits/). |
| **`HawDBError::WalRecordLimitExceeded`** | A single commit exceeded `max_wal_record_bytes` or `max_wal_batch_operations`. Refused before writing (non-poisoning). | Split the write into smaller transactions or raise the configured WAL record ceiling. |
| **`LOAD CSV` refused** | `DatabaseConfig::csv_import_root` is `None` (default), or the resolved file path escapes the configured root after `..` / symlink resolution. | Set `csv_import_root` to a dedicated directory containing regular local files and pass paths inside that root. |
| **Shortest-path query fails on unbounded pattern** | Unbounded `shortestPath` / `allShortestPaths` is capped at **256 hops** and fails rather than reporting no path. | Add an explicit upper hop bound (e.g. `[*..8]`) or narrow the endpoint/relationship filter. |
| **SQL `transaction(...)` stays aborted after catching an error** | Inside `session.transaction(\|tx\| ...)`, the first statement error immediately aborts the callback scope even if caught in Rust. | Return the error to let the callback roll back cleanly, then retry or handle the conflict in a new transaction. |
| **`DROP SEARCH INDEX` / `DROP MATERIALIZED VIEW` mismatch** | Using the wrong DDL statement for the object kind, or querying a search index directly with `SELECT ... FROM idx`. | Check `pg_indexes` for the object definition; query search indexes exclusively via `text_search('idx', $1, top_k => k)`. |
| **NEON vector scorer rejected** | Explicitly requested the RaBitQ NEON scorer on a non-Arm CPU. | Omit the explicit NEON override to use automatic AVX2 / portable scalar dispatch. |

## Diagnostic tools

- **`EXPLAIN`:** Prefix Cypher or SQL statements with `EXPLAIN` to inspect the chosen physical plan from the Cascades-style optimizer.
- **Slow-query log & statement summary:** Configured via `slow_query_log_capacity`, `slow_query_log_threshold_micros`, and `statement_summary_capacity` in `DatabaseConfig` (see [Configuration Reference](/reference/configuration/)).
- **Query truncation & limit inventory:** See [Query Limit & Truncation Inventory](/reference/query-limits/) to distinguish `resource_failure`, `semantic`, and `diagnostic` truncation fields.
- **OpenTelemetry metrics:** Enable the `opentelemetry` feature (nightly/monitoring builds only) and inject a host meter for low-cardinality counters (never exports query text, parameters, IDs, or paths).
- **Support:** File reproducible bugs with HawDB version, OS/architecture, format version, and minimal Cypher/SQL on [GitHub Issues](https://github.com/nowledge-co/hawdb/issues).
