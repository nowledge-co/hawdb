---
title: SQL Queries, Joins & Aggregates
description: Supported SQL SELECT clauses in HawDB — joins, FROM binding scope, GROUP BY, HAVING, FILTER, row constructors, set operations, RETURNING, VECTOR(n), and row locks.
---

# SQL Queries, Joins & Aggregates

This page summarizes the core `SELECT` and DML query clauses implemented by HawDB's PostgreSQL-dialect SQL engine.

## Joins and `FROM` binding scope

HawDB supports table and column aliases, `INNER JOIN`, `LEFT JOIN`, `CROSS JOIN`, and comma-separated `FROM` items (each comma item starts a new `ON` binding scope, matching PostgreSQL):

- `a CROSS JOIN b JOIN c ON a.id = c.id` — valid (`a` is in scope for `ON`).
- `a, b JOIN c ON a.id = c.id` — rejected during schema binding (`a` is outside the second comma item's scope).
- `WHERE` and output projections see the complete `FROM` scope.

```sql
SELECT o.id, c.name
FROM orders AS o
LEFT JOIN customers AS c ON o.customer_id = c.id
WHERE o.status = $1
ORDER BY o.id
LIMIT 50 OFFSET 0;
```

## Grouping, `HAVING`, and aggregates

- **Supported aggregates:** `COUNT(*)`, `COUNT(expr)`, `SUM(expr)`, `MIN(expr)`, and `MAX(expr)` with optional `DISTINCT` and `FILTER (WHERE ...)` for `COUNT` and `SUM`, plus same-type `COALESCE` and `OCTET_LENGTH`.
- **`HAVING` semantics:** Filters completed groups before `OFFSET`, `LIMIT`, and output admission. Without `GROUP BY`, `HAVING` creates one implicit group (even on empty input). Only `TRUE` passes (`FALSE` and SQL `UNKNOWN` are excluded).
- **Functional dependency:** Every non-aggregate column in projections or `HAVING` must appear in `GROUP BY` or be functionally determined by all columns of its relation's primary key. Output aliases are not valid input-column bindings.

```sql
SELECT
    category,
    COUNT(*) AS total,
    COUNT(*) FILTER (WHERE active = true) AS active_count,
    COALESCE(SUM(amount), 0) AS total_amount
FROM events
GROUP BY category
HAVING COUNT(*) >= $1
ORDER BY total_amount DESC;
```

## Predicates, row constructors, and set operations

- **Predicates:** Three-valued Boolean logic (`AND`, `OR`, `NOT`), comparisons, `IS NULL`, `IN`, `LIKE`, and subqueries.
- **Row constructors:** `(a, b) = ($1, $2)` or `ROW(a, b) > ROW($1, $2)` in comparison predicates.
- **Set operations:** `UNION`, `INTERSECT`, and `EXCEPT` with `DISTINCT` (default) or `ALL`, plus `VALUES` and derived tables.
- **Deterministic ordering:** PostgreSQL-compatible `NULL` ordering with `ORDER BY`, `LIMIT`, and `OFFSET`.

## DML `RETURNING`

Column-only `RETURNING` is supported for `INSERT`, `UPDATE`, `DELETE`, and `INSERT ... ON CONFLICT DO UPDATE` (and can feed a containing query via a [top-level data-modifying CTE](/develop/sql-cte/#top-level-data-modifying-ctes)):

```sql
INSERT INTO pages (id, body)
VALUES ($1, $2)
ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body
RETURNING id, body;
```

## SQL `VECTOR(n)` columns and exact distance

`VECTOR(n)` columns are accepted in `CREATE TABLE` and `ALTER TABLE ADD COLUMN`. Query nearest rows using exact `cosine_distance` or `l2_distance` projections:

```sql
SELECT id, cosine_distance(embedding, $1) AS dist
FROM documents
WHERE tenant = $2
ORDER BY dist ASC
LIMIT 10;
```

*(Note: Relational `VECTOR(n)` columns run exact distance scans; approximate DiskANN / RaBitQ indexes live on the graph/search projection layer — see [Search & Vector Retrieval](/develop/search-and-vectors/).)*

## Row-level locking

Pessimistic concurrent transactions support `SELECT ... FOR SHARE` and `SELECT ... FOR UPDATE`. See [Concurrency Control & Retries](/develop/concurrency-control/).

## Engineering references

- [`docs/SQL_SELECT_SUPPORT.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/SQL_SELECT_SUPPORT.md)
- [`docs/SQL_CROSS_JOIN.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/SQL_CROSS_JOIN.md)
