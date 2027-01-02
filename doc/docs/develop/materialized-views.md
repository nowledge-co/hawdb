---
title: Synchronous Materialized Views
description: Transaction-consistent SQL materialized views in HawDB — supported definitions, MIN/MAX index requirements, unique view indexes, and rejected clauses.
---

# Synchronous Materialized Views

HawDB maintains SQL materialized views **synchronously inside the base RowPage table's commit transaction**. There is no refresh job, asynchronous lag, or `REFRESH MATERIALIZED VIEW` command. Explicit transactions can read their own staged view changes; rollback discards them atomically. Existing read transactions retain their ordinary database snapshot (views do not introduce a separate history store or time-travel API).

## Example

```sql
CREATE TABLE events (
    id BIGINT PRIMARY KEY,
    category TEXT,
    amount BIGINT,
    active BOOLEAN NOT NULL
);

CREATE MATERIALIZED VIEW category_totals AS
SELECT category, COUNT(*) AS event_count, SUM(amount) AS total_amount
FROM events
WHERE active = true
GROUP BY category;

CREATE INDEX idx_category_totals_category
ON category_totals (category);

INSERT INTO events (id, category, amount, active)
VALUES (1, 'work', 12, true);

-- Immediately visible after commit (and inside the same transaction):
SELECT * FROM category_totals ORDER BY category;

DROP MATERIALIZED VIEW category_totals;
```

- `CREATE MATERIALIZED VIEW IF NOT EXISTS` accepts an existing materialized view without replacing its definition and rejects a base table with the same name.
- `DROP MATERIALIZED VIEW IF EXISTS` accepts an absent relation and refuses to drop a base table.
- Both DDL statements work inside explicit SQL transactions via `Database::query_sql` or `ConcurrentDatabase::query_sql`.

## Supported definitions

- **Base table:** Exactly one resident RowPage base table (with optional alias).
- **Projections:** Column projections, aliases, and `*`. Projections preserve duplicate rows even when the base primary key is omitted; wildcards bind at creation time.
- **Filters (`WHERE`):** Column-to-literal comparisons, `IS NULL`, `IN`, `NOT IN`, and Boolean combinations supported by the relational mutation predicate binder.
- **Grouping (`GROUP BY`):** Base columns, including nullable keys and keys omitted from the output.
- **`COUNT` and `SUM`:** `COUNT(*)`, `COUNT(column)`, and `SUM(BIGINT column)` with or without grouping. `SUM` ignores `NULL`, returns `NULL` when no non-`NULL` input remains, and rejects `BIGINT` overflow before commit. Empty ungrouped aggregates retain one result row; empty groups disappear.
- **`MIN` and `MAX`:** Supported over `BIGINT` or `TEXT` columns (ignoring `NULL`, returning `NULL` when empty). Requires a **non-unique source index** whose leading columns match `GROUP BY` in declared order (an ungrouped aggregate can use any non-unique source index). Unique indexes omit `NULL` keys and are not eligible.
- **Maintained mutations:** `INSERT`, upsert (`ON CONFLICT`), `UPDATE` (including primary-key or group changes), `DELETE`, and foreign-key cascade changes on the base table.

## Explicitly rejected definitions

The following are rejected at `CREATE MATERIALIZED VIEW` time:

- Parameters (`$1`), arbitrary expressions or functions
- Joins, `DISTINCT`, `HAVING`, `ORDER BY`, `LIMIT`/`OFFSET`, window functions, locking clauses
- Non-`BIGINT` `SUM`, or aggregates other than `COUNT`/`SUM`/`MIN`/`MAX`
- View-on-view definitions
- `strict_append` base tables
- Cypher view definitions

Queries **reading** a materialized view can use normal supported `SELECT` operations and must specify their own `ORDER BY` when order matters.

## Indexes, immutability, and catalogs

- **No direct DML or `ALTER TABLE`:** Materialized views reject direct `INSERT`/`UPDATE`/`DELETE`/`ALTER TABLE`, and foreign keys cannot target a materialized view.
- **View indexes:** `CREATE INDEX` and `CREATE UNIQUE INDEX` are supported on visible output columns. Creating an index preserves existing view state without re-backfilling the source table.
- **Unique constraint enforcement:** A unique view index rejects source transactions that would produce duplicate indexed output rows, leaving both source and view intact.
- **Catalog metadata:** `information_schema.tables` reports `MATERIALIZED VIEW` with `is_insertable_into = 'NO'`. Internal identity and aggregate-state columns are hidden from `*`, excluded from `information_schema.columns`, and cannot be explicitly selected.
- **Backfill:** Creation synchronously backfills the base table under the active transaction budget.

## Engineering references

- [`docs/MATERIALIZED_VIEWS.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/MATERIALIZED_VIEWS.md)
- [`docs/specs/MATERIALIZED_VIEWS_SPEC.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/specs/MATERIALIZED_VIEWS_SPEC.md)
