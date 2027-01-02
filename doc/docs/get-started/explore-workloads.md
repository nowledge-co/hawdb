---
title: Explore Hybrid Workloads
description: Hands-on walkthrough combining property graph Cypher, PostgreSQL SQL, BM25 text_search, and synchronous materialized views on one HawDB handle.
---

# Explore Hybrid Workloads

Instead of synchronizing separate graph, relational, full-text, and aggregation stores, HawDB executes all of them against **one handle and one transaction boundary**. This walkthrough runs Cypher, SQL, a synchronous materialized view, and a BM25 SQL search index in the same database.

## 1. Create a property graph with Cypher

```cypher
CREATE (a:Hawk {name: 'Aurelia', wingspan_cm: 124})
CREATE (t:Hawk {name: 'Talon', wingspan_cm: 112})
CREATE (p:Prey {name: 'Vole'})
CREATE (a)-[:HUNTS]->(p), (t)-[:HUNTS]->(p);

MATCH (h:Hawk)-[:HUNTS]->(p:Prey)
WHERE h.wingspan_cm > 100
RETURN h.name AS hawk, p.name AS prey
ORDER BY h.wingspan_cm DESC;
```

## 2. Add a SQL table and synchronous materialized view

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

CREATE INDEX idx_sightings_by_hawk ON sightings_by_hawk (hawk);

INSERT INTO sightings (id, hawk, spotted_at)
VALUES
    (1, 'Aurelia', '2026-10-20'),
    (2, 'Talon',   '2026-10-22'),
    (3, 'Aurelia', '2026-10-29');

-- Updated in the same commit as the INSERT — no refresh job required:
SELECT hawk, sightings FROM sightings_by_hawk ORDER BY hawk;
-- Aurelia | 2
-- Talon   | 1
```

## 3. Add a transactional BM25 search index on SQL rows

```sql
CREATE TABLE field_notes (
    id BIGINT PRIMARY KEY,
    hawk TEXT NOT NULL,
    note TEXT NOT NULL
);

CREATE SEARCH INDEX field_notes_text
ON field_notes (note)
WITH (analyzer = 'cjk_ngram');

INSERT INTO field_notes (id, hawk, note)
VALUES
    (1, 'Aurelia', 'Observed soaring above the ridge in high wind'),
    (2, 'Talon',   'Perched near the creek bed hunting voles');

SELECT f.id, f.hawk, score
FROM text_search('field_notes_text', $1, top_k => 10) AS f
ORDER BY score DESC, f.id;
```

## 4. Isolate experiments with a copy-on-write branch

```sql
CREATE BRANCH FROM main AT REVISION $1 REQUEST KEY $2;
USE BRANCH ID $1;
-- Run exploratory Cypher or SQL writes here without touching main.
```

You can try Cypher, SQL, CTEs, and synchronous materialized views directly in the [in-browser playground](https://hawdb.ai/playground/) (WebAssembly, in-memory).
