---
title: PostgreSQL & openCypher Compatibility
description: Supported PostgreSQL SQL and openCypher subsets in HawDB, key semantic differences, and explicitly unsupported features.
---

# PostgreSQL & openCypher Compatibility

HawDB adopts familiar syntax from **PostgreSQL** and **openCypher** while keeping a compact, embedded, fail-closed execution surface. Neither dialect is a 100% drop-in server replacement; this page documents the main boundaries and differences.

## PostgreSQL SQL compatibility

| Area | HawDB behavior |
| --- | --- |
| **Wire protocol & server** | Not supported. HawDB is embedded in-process; there is no PostgreSQL TCP listener or `psql` server. |
| **Parameters** | Positional `$1`, `$2`, ... via `query_sql_with_params` and `Database::sql_session()`. |
| **Tables** | Keyed tables, keyless tables, and `WITH (storage_mode = 'strict_append', partition_key = ..., order_key = ...)` event logs (HawDB extension). |
| **Queries** | `SELECT`, joins, CTEs, bounded recursive CTEs, subqueries, `EXPLAIN`. |
| **DML** | `INSERT ... ON CONFLICT (...)`, `UPDATE`, `DELETE`, column-only `RETURNING`, and top-level data-modifying CTEs. |
| **Materialized views** | Synchronous (updated inside the base table's commit) rather than `REFRESH MATERIALIZED VIEW`. |
| **Full-text search** | HawDB extension: `CREATE SEARCH INDEX ... ON table (col) WITH (analyzer = 'cjk_ngram')` and `text_search(index, query, top_k => k)`. Not PostgreSQL `tsvector`/`tsquery`. |
| **Transactions & abort semantics** | Inside `session.transaction(\|tx\| ...)`, the first statement error aborts the entire callback even if caught (matching PostgreSQL's aborted-transaction block). No `SAVEPOINT` recovery inside the callback. |
| **Session limits** | Configured through typed Rust `SessionConfig::max_result_rows`, not `SET max_result_rows`. |
| **Catalogs** | `information_schema.tables`, `pg_tables`, and `pg_indexes` (search indexes appear in `pg_indexes`, omitted from `information_schema.tables` / `pg_tables`). |
| **SQL/PGQ** | `hawdb-sql` includes a SQL/PGQ binder (`CREATE PROPERTY GRAPH`, `GRAPH_TABLE`). |

For full SQL compatibility tracking, see [`docs/SQL_SELECT_SUPPORT.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/SQL_SELECT_SUPPORT.md) and [`tests/pg-regress/`](https://github.com/nowledge-co/hawdb/tree/main/tests/pg-regress) (pinned to PostgreSQL `REL_18_0`).

## openCypher compatibility

| Area | HawDB behavior |
| --- | --- |
| **Executed surface** | Covers `MATCH`, `OPTIONAL MATCH`, `WHERE`, `WITH`, `UNWIND`, `RETURN`, `ORDER BY`, `SKIP`, `LIMIT`, `CREATE`, `MERGE`, `SET`, `DELETE`, `DETACH DELETE`, `LOAD CSV`, `BEGIN`/`COMMIT`/`ROLLBACK`. |
| **Variable-length paths** | Evaluated as **trails** (no repeated relationships) in every direction. |
| **Shortest paths** | `shortestPath`, `allShortestPaths`, `ANY SHORTEST`, `ALL SHORTEST` between bound endpoints; unbounded searches fail at **256 hops** rather than silently returning no path. |
| **`toString` vs `string` / `to_string`** | `toString(x)` follows Neo4j 5 semantics (ISO 8601 for temporals). `string(x)` (alias `to_string(x)`) follows Kùzu 0.11 rendering (e.g. `True` for boolean, `1.000000` for float). |
| **Temporal types** | Supports `DATE`, `LOCAL TIME`, `LOCAL DATETIME`, `ZONED DATETIME` (fixed UTC offset only), and `DURATION`. `ZONED TIME` and named time-zone regions are not supported. |
| **`LOAD CSV`** | Disabled by default until `DatabaseConfig::csv_import_root` is set. Local regular files only (no remote URLs). `CALL { ... } IN TRANSACTIONS` batching is not supported. |
| **Numeric `round(n)`** | One-argument `round(n)` rounds ties toward positive infinity (matching Neo4j Cypher). |

For remaining openCypher list differences, see [`docs/CYPHER_LIST_FUNCTIONS.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/CYPHER_LIST_FUNCTIONS.md).
