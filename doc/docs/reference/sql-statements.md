---
title: SQL Statements Reference
description: Alphabetical syntax synopsis of core SQL statements supported by HawDB.
sidebar_position: 10
---

# SQL Statements Reference

Alphabetical quick-reference synopsis of HawDB's primary SQL statements. For full semantics and boundaries, follow the linked topic guides and the [SQL Feature Support Matrix](/reference/sql-feature-support/).

## `ALTER TABLE`

```sql
ALTER TABLE <table_name> ADD COLUMN <column_def>;
```

Not supported on materialized views or search indexes.

## `CREATE BRANCH`

```sql
CREATE BRANCH [<name>] FROM <source_branch> AT REVISION <epoch> REQUEST KEY <key>;
```

Omitting `<name>` generates `agent/<branch-uuid>`. Retrying with the same `REQUEST KEY` is idempotent. See [Transactions & Agent Branches](/develop/transactions-and-branches/).

## `CREATE INDEX`

```sql
CREATE [UNIQUE] INDEX <index_name>
ON <table_or_view_name> (<column> [, ...])
[INCLUDE (<column> [, ...])]
[WHERE <predicate>];
```

Supported on RowPage tables and visible columns of materialized views. See [Indexes](/develop/indexes/).

## `CREATE MATERIALIZED VIEW`

```sql
CREATE MATERIALIZED VIEW [IF NOT EXISTS] <view_name> AS
SELECT <column_or_agg> [, ...]
FROM <base_table> [AS <alias>]
[WHERE <predicate>]
[GROUP BY <column> [, ...]];
```

Maintained synchronously inside the base table's commit. See [Synchronous Materialized Views](/develop/materialized-views/).

## `CREATE SEARCH INDEX`

```sql
CREATE SEARCH INDEX [IF NOT EXISTS] <index_name>
ON <table_name> (<text_column>)
[WITH (analyzer = 'cjk_ngram')];
```

Creates a transactional BM25 full-text index on a `TEXT` column and backfills existing rows. See [SQL Full-Text Search Indexes](/develop/sql-search-indexes/).

## `CREATE TABLE`

```sql
CREATE TABLE [IF NOT EXISTS] <table_name> (
    <column_name> <type> [NOT NULL] [PRIMARY KEY] [, ...]
    [, PRIMARY KEY (<column> [, ...])]
    [, UNIQUE (<column> [, ...])]
    [, FOREIGN KEY (<column> [, ...]) REFERENCES <other> (<column> [, ...])]
) [WITH (
    storage_mode = 'strict_append',
    partition_key = '<column>',
    order_key = '<column>'
)];
```

Strict-append tables (`storage_mode = 'strict_append'`) do not support `PRIMARY KEY`, `UNIQUE`, or `FOREIGN KEY` constraints. See [PostgreSQL-Dialect SQL](/develop/sql/) and [Data Types](/reference/data-types/).

## `DELETE`

```sql
DELETE FROM <table_name>
[WHERE <predicate>]
[RETURNING <column> [, ...]];
```

## `DROP BRANCH`

```sql
DROP BRANCH ID <branch_uuid> AT REVISION <metadata_revision>;
```

Requires both UUID and `metadata_revision` so delayed drops cannot remove a newer branch that reused a name.

## `DROP MATERIALIZED VIEW`

```sql
DROP MATERIALIZED VIEW [IF EXISTS] <view_name>;
```

Refuses base tables and search indexes.

## `DROP SEARCH INDEX`

```sql
DROP SEARCH INDEX [IF EXISTS] <index_name>;
```

Refuses base tables and materialized views.

## `EXPLAIN`

```sql
EXPLAIN <statement>;
```

Returns the physical plan chosen by HawDB's shared Cascades-style optimizer.

## `INSERT`

```sql
INSERT INTO <table_name> (<column> [, ...])
VALUES (<expr> [, ...]) [, ...]
[ON CONFLICT (<column> [, ...]) DO NOTHING | DO UPDATE SET <col> = <expr> [, ...]]
[RETURNING <column> [, ...]];
```

Also supports `INSERT INTO <table_name> (<column> [, ...]) SELECT ...`.

## `SELECT`

```sql
[WITH [RECURSIVE] <cte_name> AS (<query_or_dml_with_returning>) [, ...]]
SELECT [DISTINCT] <select_item> [, ...]
FROM <table_or_subquery_or_text_search> [JOIN ...]
[WHERE <predicate>]
[GROUP BY <column> [, ...]]
[HAVING <predicate>]
[{UNION | INTERSECT | EXCEPT} [ALL | DISTINCT] SELECT ...]
[ORDER BY <expr> [ASC | DESC] [, ...]]
[LIMIT <count>] [OFFSET <count>]
[FOR SHARE | FOR UPDATE];
```

See [SQL Queries, Joins & Aggregates](/develop/sql-queries/) and [Common Table Expressions (CTEs)](/develop/sql-cte/).

## `SHOW BRANCHES` / `SHOW CURRENT BRANCH`

```sql
SHOW CURRENT BRANCH;
SHOW BRANCHES [LIMIT <count>];
```

## `UPDATE`

```sql
UPDATE <table_name>
SET <column> = <expr> [, ...]
[WHERE <predicate>]
[RETURNING <column> [, ...]];
```

## `USE BRANCH`

```sql
USE BRANCH ID <branch_uuid>;
```
