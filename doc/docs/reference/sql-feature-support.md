---
title: SQL Feature Support Matrix
description: Quick-reference matrix of Supported, Partial, and Unsupported SQL features in HawDB, modeled on CockroachDB's SQL Feature Support reference.
sidebar_position: 9
---

# SQL Feature Support Matrix

HawDB implements a focused, embedded subset of PostgreSQL-dialect SQL plus explicit extensions for event logs, synchronous materialized views, BM25 search indexes, and copy-on-write branches. Unsupported statements return explicit parse or semantic errors and are **never** silently stripped or rewritten.

| Category | Feature | Status | Notes |
| --- | --- | :---: | --- |
| **Tables & DDL** | `CREATE TABLE` (keyed & keyless) | Supported | Primary, unique, foreign-key constraints. |
| **Tables & DDL** | `strict_append` tables | Supported | HawDB extension (`WITH (storage_mode = 'strict_append', ...)`). |
| **Tables & DDL** | `ALTER TABLE ADD COLUMN` (incl. `VECTOR(n)`) | Partial | Not supported on materialized views or search indexes. |
| **Tables & DDL** | `CREATE EXTENSION`, PL/pgSQL, triggers | Unsupported | Returns parse/semantic error. |
| **Indexes** | Secondary & `UNIQUE` indexes | Supported | Including on visible materialized view columns. |
| **Indexes** | Partial & covering indexes | Supported | Demand-paged on open. |
| **Indexes** | `CREATE SEARCH INDEX` (BM25) | Supported | HawDB extension on `TEXT` columns (`analyzer = 'cjk_ngram'`). |
| **Indexes** | `tsvector` / `to_tsvector` / `pg_trgm` | Unsupported | Use `CREATE SEARCH INDEX` + `text_search(...)`. |
| **Queries** | `SELECT`, `WHERE`, `ORDER BY`, `LIMIT`, `OFFSET` | Supported | Deterministic PostgreSQL `NULL` ordering. |
| **Queries** | `INNER JOIN`, `LEFT JOIN`, `CROSS JOIN`, comma `FROM` | Supported | PostgreSQL `ON` binding scope per comma item. |
| **Queries** | `GROUP BY`, `HAVING`, `DISTINCT` | Supported | Enforces functional dependency on grouped/PK columns. |
| **Queries** | `COUNT`, `SUM`, `MIN`, `MAX`, `COALESCE`, `OCTET_LENGTH` | Supported | `DISTINCT` and `FILTER (WHERE ...)` for `COUNT` / `SUM`. |
| **Queries** | Row constructors `(a, b)` / `ROW(a, b)` | Supported | In comparison predicates. |
| **Queries** | `UNION`, `INTERSECT`, `EXCEPT` (`DISTINCT` / `ALL`) | Supported | Plus `VALUES` and derived tables. |
| **Queries** | Query CTEs (`WITH`) | Supported | Statement-scoped. |
| **Queries** | Recursive CTEs (`WITH RECURSIVE`) | Supported | Bounded; non-recursive seed + top-level `UNION` / `UNION ALL`. |
| **Queries** | Data-modifying CTEs (`WITH ... INSERT/UPDATE/DELETE`) | Partial | Top-level only; `RETURNING` required; one CTE per target table. |
| **Queries** | Window functions | Unsupported | Rejected in SQL queries and materialized views. |
| **Queries** | `EXPLAIN` | Supported | Returns physical plan from shared Cascades optimizer. |
| **DML** | `INSERT` (single & multi-row `VALUES`) | Supported | Parameterized `$1`, `$2`, ... |
| **DML** | `INSERT ... ON CONFLICT DO NOTHING / DO UPDATE` | Supported | Supports `EXCLUDED.*` references. |
| **DML** | `UPDATE`, `DELETE` | Supported | Atomic within transaction / callback. |
| **DML** | `RETURNING` | Partial | Column-only `RETURNING` on `INSERT`, `UPDATE`, `DELETE`, upsert. |
| **Views** | Synchronous `MATERIALIZED VIEW` | Supported | Updated in base commit; no `REFRESH MATERIALIZED VIEW`. |
| **Views** | View-on-view / joins in materialized views | Unsupported | Single resident RowPage base table only. |
| **Types** | `DECIMAL` / `NUMERIC`, `BIGINT`, `DOUBLE PRECISION`, `TEXT`, `BYTEA`, `UUID` | Supported | Exact `DECIMAL`/`NUMERIC` arithmetic. |
| **Types** | `VECTOR(n)` columns with `cosine_distance` / `l2_distance` | Partial | Exact distance scans only; ANN indexes are on search projections. |
| **Types** | `jsonb` operators/casts, `now()`, `::timestamptz` | Unsupported | Returns parse/semantic error. |
| **Transactions** | MVCC snapshot isolation | Supported | Single-writer lease per directory. |
| **Transactions** | `SELECT ... FOR SHARE` / `FOR UPDATE` | Supported | In pessimistic concurrent transactions. |
| **Transactions** | `SAVEPOINT` inside `sql_session().transaction(...)` | Unsupported | First statement error aborts the whole callback. |
| **Branches** | `CREATE` / `USE` / `SHOW` / `DROP BRANCH` | Supported | HawDB extension; no automatic branch merge or TTL. |
| **Catalogs** | `system.*`, `information_schema.*`, `pg_catalog.pg_tables` / `pg_indexes` | Supported | 19 read-only virtual views; see [System Catalogs](/reference/system-catalogs/). |
| **Protocol** | PostgreSQL TCP wire protocol / `psql` | Unsupported | Embedded library only. |
