---
title: SQL Full-Text Search Indexes
description: Transactional BM25 full-text search indexes over SQL TEXT columns using CREATE SEARCH INDEX and text_search(..., top_k => k) in HawDB.
---

# SQL Full-Text Search Indexes

A **SQL search index** is a BM25 full-text index over one `TEXT` column of a RowPage table. HawDB maintains it **in the same transaction** as the table, persists it under the database directory, and restores it on open. Any SQL-only host (such as the C ABI `hawdb_query_sql` or the Bun binding) can declare, populate, and query it without a host-side `SearchIndex`, catch-up call, or refresh job.

## Example

```sql
CREATE TABLE events (
    id BIGINT PRIMARY KEY,
    stream TEXT NOT NULL,
    seq BIGINT NOT NULL,
    text TEXT
);

CREATE SEARCH INDEX events_text ON events (text) WITH (analyzer = 'cjk_ngram');

INSERT INTO events (id, stream, seq, text)
VALUES (1, 'chat', 1, '上次我们讨论了数据库的全文搜索'),
       (2, 'chat', 2, 'Lexical recall over the event log');

SELECT e.seq, e.stream, score
FROM text_search('events_text', $1, top_k => 20) AS e
WHERE e.stream = $2
ORDER BY score DESC, e.seq;

DROP SEARCH INDEX events_text;
```

## DDL statements

- **`CREATE SEARCH INDEX [IF NOT EXISTS] name ON table (column) [WITH (analyzer = '...')]`**
  - The target column must have type `TEXT`.
  - `analyzer` is optional and defaults to `cjk_ngram` (the only analyzer in this release).
  - Creation backfills existing rows inside the same transaction.
  - The index name shares the PostgreSQL relation namespace. `IF NOT EXISTS` accepts an existing search index of the same name without comparing its definition.
- **`DROP SEARCH INDEX [IF EXISTS] name`**
  - `DROP MATERIALIZED VIEW` refuses a search index, and `DROP SEARCH INDEX` refuses any non-search-index object.
- Both statements work inside explicit SQL transactions and roll back atomically with them.

## Catalog and querying rules

- A search index is **not** a table/relation: `SELECT ... FROM events_text`, DML, `ALTER TABLE`, and `CREATE INDEX` on it are refused.
- `information_schema.tables` and `pg_tables` omit search indexes; `pg_indexes` lists them against their source table with their `CREATE SEARCH INDEX` definition.
- Query syntax:

```text
text_search(index TEXT, query TEXT, top_k => k BIGINT) [AS alias]
```

## Engineering reference

- [`docs/SQL_SEARCH_INDEXES.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/SQL_SEARCH_INDEXES.md)
