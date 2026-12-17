---
title: Indexes & Projections
description: Overview of secondary, unique, partial, covering, materialized view, BM25 search indexes, and rebuildable vector and graph-analytics projections in HawDB.
---

# Indexes & Projections

HawDB separates **canonical, transactionally maintained indexes** from **rebuildable derived projections**.

## Canonical SQL indexes (RowPage)

- **Primary key & `UNIQUE` indexes:** Enforce uniqueness at commit time. Note that unique indexes omit `NULL` keys.
- **Secondary indexes:** Speed up equality, range, and ordered lookups. Required (non-unique, with leading columns matching `GROUP BY` in declared order) as a source index for synchronous materialized views using `MIN` or `MAX`.
- **Partial indexes (`WHERE ...`):** Index only rows matching a predicate to save space and write amplification.
- **Covering indexes (`INCLUDE (...)`):** Store extra payload columns in the index entry so queries can avoid base-row hydration.
- **Demand-paged on open:** Published relational index roots share the row generation and are demand-paged when opening a database rather than rebuilt on startup.

## Materialized view indexes

- `CREATE INDEX` and `CREATE UNIQUE INDEX` are supported on visible output columns of a [synchronous materialized view](/develop/materialized-views/).
- Creating an index preserves existing view state without re-backfilling the base table.
- A unique view index rejects any base-table transaction that would produce duplicate indexed rows in the view, leaving both base table and view intact.

## Transactional SQL BM25 search indexes

- Declared via `CREATE SEARCH INDEX name ON table (text_col) WITH (analyzer = 'cjk_ngram')`.
- Maintained inside the **same transaction** as the base table and queried exclusively via `text_search('name', $1, top_k => k)`.
- Listed in `pg_indexes` (omitted from `information_schema.tables` and `pg_tables`). See [SQL Full-Text Search Indexes](/develop/sql-search-indexes/).

## Rebuildable derived projections

Derived projections live separately from canonical state and can always be rebuilt from it. During retrieval, identity and authorization are rechecked against the pinned canonical snapshot:

| Projection | Feature flag | Purpose |
| --- | --- | --- |
| **Lexical projection** | `full-text-search` | Graph-wide BM25 full-text search, published per generation and caught up from canonical state. |
| **Filtered DiskANN (Vamana)** | `vector-search` | Persistent, filter-aware approximate nearest-neighbor graph for embeddings. |
| **RaBitQ (`search_rabitq.<gen>.hawdb`)** | `vector-search` | Checksummed 1-bit or 4-bit quantized candidate projection; final ranking reads raw canonical vectors. |
| **CSR/CSC graph analytics** | `graph-analytics` | Immutable projected graphs built via `CALL project_graph` for `page_rank` and `louvain`. |

## Inspecting indexes

```sql
SELECT * FROM system.indexes;
SELECT * FROM pg_indexes;
```
