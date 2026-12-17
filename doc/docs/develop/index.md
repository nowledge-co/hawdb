---
title: Developer Guide Overview
description: Core design principles for building applications on HawDB — library-first embedding, parameterized Cypher and SQL, multi-phase queries, and explicit budgets.
slug: /develop
---

# Developer Guide Overview

HawDB is designed around a **query-first, library-first** model:

1. **Link the library directly.** Embed `hawdb` (or one of the native language bindings) inside your host process. Do not shell out to the `hawdb` developer CLI binary in production paths.
2. **Use parameterized Cypher and SQL.** Pass `$param` (Cypher) or `$1`, `$2` (SQL) instead of interpolating values into query text. Parameterization keeps statements safe and allows the shared Cascades-style optimizer to cache and reuse plans.
3. **Prefer small, focused statements over one giant query.** When a route has distinct exact-lookup, count/aggregate, candidate-page, or bounded-hydration phases, issue small named statements rather than forcing every phase into one complex statement or pulling full graphs into host memory to scan, join, filter, or sort.
4. **Always bound reads explicitly.** Set `LIMIT` and rely on `SessionConfig` / `DatabaseConfig` row, payload, and memory budgets so runaway queries fail closed instead of exhausting host RAM or returning silently truncated context.
5. **Reserve typed Rust APIs for kernel boundaries.** Use typed APIs for transactions, recovery, compression registration, projections, logical dumps, `retrieve_knowledge`, and readiness/admission — not as one-off CRUD wrappers per application route.

## Guides in this section

- [Property Graph & Cypher](/develop/graph-cypher/) · [Cypher Temporal Types](/develop/cypher-temporal/)
- [PostgreSQL-Dialect SQL](/develop/sql/) · [In-Process SQL Sessions](/develop/sql-sessions/) · [SQL Full-Text Search Indexes](/develop/sql-search-indexes/)
- [Search & Vector Retrieval](/develop/search-and-vectors/)
- [Synchronous Materialized Views](/develop/materialized-views/)
- [Knowledge Retrieval Pipeline](/develop/retrieval-pipeline/)
- [Transactions & Agent Branches](/develop/transactions-and-branches/)
- [Read Budgets & Result Limits](/develop/budgets-and-limits/)
