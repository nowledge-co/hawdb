---
title: Synchronous Materialized Views
description: Transaction-consistent SQL materialized views in HawDB maintained inside the base table's commit with zero refresh lag.
---

# Synchronous Materialized Views

HawDB maintains SQL materialized views **synchronously inside the base table's commit transaction**. There is no background refresh job and no async staleness window: when `COMMIT` returns, queries against the view already reflect the write.

## Key properties

- **Supported shapes:** Filtered projections and `COUNT` / `SUM` / `MIN` / `MAX` aggregates over base tables.
- **Zero refresh lag:** `INSERT`, `UPDATE`, upsert, and `DELETE` on the base table update the view before commit returns.
- **Full rollback safety:** Rolling back a transaction rolls back its view deltas atomically with the base rows.
- **View indexes:** Secondary and unique indexes can be created directly on materialized view columns.

## Example

```sql
CREATE TABLE sightings (
    id BIGINT PRIMARY KEY,
    hawk TEXT NOT NULL,
    spotted_at DATE NOT NULL
);

CREATE MATERIALIZED VIEW sightings_by_hawk AS
SELECT hawk, COUNT(*) AS sightings
FROM sightings
GROUP BY hawk;

INSERT INTO sightings (id, hawk, spotted_at)
VALUES (1, 'Aurelia', '2026-10-29');

-- Immediately visible after commit:
SELECT hawk, sightings FROM sightings_by_hawk ORDER BY hawk;
```

## Engineering reference

- [`docs/MATERIALIZED_VIEWS.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/MATERIALIZED_VIEWS.md)
- [`docs/specs/MATERIALIZED_VIEWS_SPEC.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/specs/MATERIALIZED_VIEWS_SPEC.md)
