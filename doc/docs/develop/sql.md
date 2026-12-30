---
title: PostgreSQL-Dialect SQL
description: Relational tables, strict-append event logs, CTEs, DML RETURNING, SQL sessions, and Arrow export in HawDB.
---

# PostgreSQL-Dialect SQL

HawDB executes PostgreSQL-dialect SQL on the **same handle, snapshot, and commit boundary** as Cypher through `query_sql`, `query_sql_with_params`, and `Database::sql_session()`. Both SQL and Cypher share the same Cascades-style optimizer.

## Table and query capabilities

- **Tables:** Standard keyed tables, keyless tables, and `strict_append` event logs.
- **Queries:** `SELECT`, joins, CTEs, bounded recursive CTEs, subqueries, and `EXPLAIN`.
- **Types:** Exact `DECIMAL`/`NUMERIC`, `INT64`, `FLOAT64`, `TEXT`/`STRING`, `BYTEA`, `UUID`, temporal types, and fixed-width `Float32` vectors. See [Data Types](/reference/data-types/).
- **Indexes:** Secondary, unique, partial, covering indexes, plus BM25 full-text search indexes over SQL rows.
- **Idempotent writes & DML:** `INSERT ... ON CONFLICT (...) DO NOTHING RETURNING ...`, column-only mutation `RETURNING`, and top-level data-modifying CTEs. Provisional row counts are available before commit; `commit_with_result` recomputes them at the durable boundary.
- **Synchronous materialized views:** See [Materialized Views](/develop/materialized-views/).
- **SQL/PGQ:** `hawdb-sql` includes a SQL/PGQ binder (`CREATE PROPERTY GRAPH`, `GRAPH_TABLE`).

## Strict-append event logs

Strict-append tables omit `PRIMARY KEY`, `UNIQUE`, and `FOREIGN KEY` constraints and accept parameterized `INSERT` only. Reads name the partition key, walk the order key, and set `LIMIT`. Generated `commit_sequence` keys are assigned at the durable commit boundary.

```sql
CREATE TABLE events (
    stream_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    payload BYTEA NOT NULL
) WITH (
    storage_mode = 'strict_append',
    partition_key = 'stream_id',
    order_key = 'sequence'
);
```

## SQL sessions and transactions

`Database::sql_session()` executes parameterized SQL with native rows and mutation counts. Use `session.transaction(|tx| ...)` to execute multiple statements atomically. A statement failure aborts the entire callback, even if your code catches its error.

## Zero-copy Arrow export

For columnar integration with Arrow, pandas, or Polars, see [`docs/RETAINED_ARROW.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/RETAINED_ARROW.md).

## Engineering references

- [`docs/SQL_SESSION.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/SQL_SESSION.md)
- [`docs/SQL_SEARCH_INDEXES.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/SQL_SEARCH_INDEXES.md)
- [`docs/specs/POSTGRES_SQL_PGQ_SPEC.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/specs/POSTGRES_SQL_PGQ_SPEC.md)
