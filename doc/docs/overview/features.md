---
title: Features
description: Summary of HawDB core features across property graph, PostgreSQL-dialect SQL, vector and BM25 search, synchronous materialized views, agent branches, durability, and verification.
---

# Features

HawDB combines five workloads inside one single-process embedded Rust engine on one canonical snapshot and transaction boundary.

## Property graph & Cypher

- Parameterized Cypher (`MATCH`, `OPTIONAL MATCH`, `WHERE`, `WITH`, `UNWIND`, `RETURN`, `ORDER BY`, `SKIP`, `LIMIT`, `CREATE`, `MERGE`, `SET`, `DELETE`, `DETACH DELETE`).
- Variable-length relationship patterns evaluated as **trails** (never reusing a relationship).
- Bounded bidirectional shortest paths (`shortestPath`, `allShortestPaths`, `ANY SHORTEST`, `ALL SHORTEST`) with a 256-hop cap for unbounded searches.
- Aggregates (`count`, `sum`, `min`, `max`, `avg`, `collect`) with optional `DISTINCT`, list comprehensions, and native openCypher temporal types.
- Rebuildable CSR/CSC graph analytics (`project_graph`, `page_rank`, `louvain`).
- Local `LOAD CSV` import gated behind `DatabaseConfig::csv_import_root`.

## PostgreSQL-dialect SQL

- Keyed tables, keyless tables, and `strict_append` event logs with generated `commit_sequence` keys.
- CTEs, bounded recursive CTEs, subqueries, joins, and `EXPLAIN` plans through the shared Cascades-style optimizer.
- Idempotent `INSERT ... ON CONFLICT (...) DO NOTHING / DO UPDATE`, column-only `RETURNING`, and top-level data-modifying CTEs.
- Exact `DECIMAL`/`NUMERIC` arithmetic, `BYTEA`, `UUID`, timestamps, and fixed-width `Float32` vectors.
- Secondary, unique, partial, and covering indexes, plus transactional BM25 `CREATE SEARCH INDEX` indexes on `TEXT` columns.
- In-process `Database::sql_session()` with atomic callback transactions and zero-copy Arrow C Data / C Stream export.

## Vector & full-text search

- **Filtered DiskANN (Vamana):** Persistent, filter-aware graph for approximate vector search.
- **RaBitQ quantization:** Checksummed 1-bit and 4-bit candidate projections; final ranking always reads canonical raw vectors.
- **Exact vector search:** Portable scalar kernel as the correctness reference, with AVX2/NEON runtime dispatch preserving scalar summation order.
- **BM25 lexical search:** Available both as graph search projections and as transactional SQL search indexes (`text_search(..., top_k => k)` with `cjk_ngram` analyzer).

## Synchronous materialized views

- Filtered projections and grouped/ungrouped `COUNT`, `SUM`, `MIN`, and `MAX` aggregates.
- Updated synchronously inside the base table's commit transaction with zero refresh lag and full rollback safety.
- Secondary and unique indexes directly on materialized view columns.

## Agent runtime & durability

- **Pinned-snapshot hybrid retrieval:** Compose `search_candidates` / `CALL text_search` / `CALL vector_search` with parameterized Cypher graph expansion, `ScoringSpec` reranking, and canonical hydration on one pinned snapshot.
- **Durable copy-on-write branches:** Writable, nestable, idempotent (`REQUEST KEY`) branches with O(1) creation cost and no TTL.
- **Crash-safe storage:** WAL durability (`SyncOnEveryWrite` default, opt-in `SyncOnCheckpoint`), immutable copy-on-write checkpoints, native backups, and verifiable logical dumps.
- **Fail-closed budgets & QoS:** Explicit row, payload, and execution-memory ceilings under `SharedHost` and `MobileEmbedded` deployment profiles.
- **Formal verification:** Executable TLA+ models and continuous SQL/Cypher differential fuzzing (Shiro) plus standalone MVCC fuzzing.
