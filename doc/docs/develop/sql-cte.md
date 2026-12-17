---
title: Common Table Expressions (CTEs)
description: Statement-scoped WITH queries, bounded WITH RECURSIVE CTEs, and top-level data-modifying CTEs with RETURNING in HawDB SQL.
---

# Common Table Expressions (CTEs)

HawDB supports statement-scoped **Common Table Expressions (`WITH`)** in PostgreSQL-dialect SQL, including ordinary query CTEs, bounded recursive CTEs, and top-level data-modifying CTEs.

## Query CTEs (`WITH`)

Use `WITH` to break complex reads into named, statement-scoped subqueries alongside derived tables and `VALUES`:

```sql
WITH recent_notes AS (
    SELECT id, hawk, note
    FROM field_notes
    WHERE hawk = $1
),
counts AS (
    SELECT hawk, COUNT(*) AS total
    FROM recent_notes
    GROUP BY hawk
)
SELECT c.hawk, c.total
FROM counts AS c
ORDER BY c.total DESC;
```

## Bounded recursive CTEs (`WITH RECURSIVE`)

`WITH RECURSIVE` accepts a **non-recursive seed term** combined with a **top-level `UNION` or `UNION ALL` recursive term**:

```sql
WITH RECURSIVE chain AS (
    SELECT id, parent_id, 0 AS depth
    FROM nodes
    WHERE id = $1
    UNION ALL
    SELECT n.id, n.parent_id, c.depth + 1
    FROM nodes AS n
    INNER JOIN chain AS c ON n.parent_id = c.id
    WHERE c.depth < 8
)
SELECT id, depth
FROM chain
ORDER BY depth, id
LIMIT 100;
```

Always bound recursive depth and row counts with `WHERE` and `LIMIT`. Recursive execution remains subject to HawDB's active row, payload, and execution-memory budgets and fails closed if exceeded.

## Top-level data-modifying CTEs

You can compose `INSERT`, `UPDATE`, or `DELETE` (including `INSERT ... ON CONFLICT DO UPDATE`) with a containing query using a top-level `WITH` clause:

```sql
WITH moved AS (
    DELETE FROM inbox
    WHERE id = $1
    RETURNING id, title, body
)
INSERT INTO archive (id, title, body)
SELECT id, title, body
FROM moved
RETURNING id;
```

### Atomicity and restrictions

- **Mandatory `RETURNING`:** Every data-modifying CTE must include a column-only `RETURNING` clause.
- **Single transaction and WAL boundary:** The CTE writes and the containing query share one atomic transaction/WAL boundary. If any projection, constraint, or output-budget check fails, nothing is published.
- **Snapshot visibility:** The containing query observes the **pre-statement table snapshot** plus the rows returned by the CTE's `RETURNING` clause.
- **Distinct target tables:** One statement cannot target the same table from more than one data-modifying CTE.
- **Top-level only:** Nested data-modifying CTEs are not supported.

## Related guides

- [PostgreSQL-Dialect SQL](/develop/sql/)
- [SQL Queries, Joins & Aggregates](/develop/sql-queries/)
- [In-Process SQL Sessions](/develop/sql-sessions/)
