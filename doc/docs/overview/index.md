---
title: What is HawDB?
description: Overview of HawDB, an open-source Apache-2.0 single-process embedded Rust database unifying property graph (Cypher), PostgreSQL-dialect SQL, vector and BM25 search, materialized views, and durable agent branches.
slug: /overview
---

# What is HawDB?

**HawDB** is an open-source (Apache-2.0), single-process embedded Rust database built for AI agents and local data-plane workloads. It keeps the facts an agent reasons over — entities, relationships, documents, and events — inside one crash-safe process, returns them as bounded context, and gives each agent its own durable copy-on-write branch to work in.

## Core pillars

- **One canonical context layer.** Property graph structure, relational rows, BM25 lexical search, and vector search share one engine and transaction boundary. Search and analytics indexes are rebuildable derived projections; identity and authorization live on the canonical snapshot.
- **Built for agent workloads.** Applications query HawDB through parameterized Cypher and PostgreSQL-dialect SQL. Every read enforces explicit row, payload, and memory budgets and fails closed instead of returning silently truncated answers. A read transaction pins one published snapshot so a multi-step plan observes one consistent state.
- **Durable branches for agents.** A copy-on-write branch shares its parent's sealed durable root and writes only catalog metadata and an empty branch-local WAL. An agent can test a plan or stage intermediate facts without disturbing `main` or copying the database.
- **Library-first integration.** Like SQLite, the embedded library is the product. One process owns one database directory with one writer lease. HawDB is built in Rust (for Nowledge Mem) and exposes native bindings for Python, Bun, Node.js/Electron, Go, Swift/iOS, C/C++, MoonBit, plus an experimental in-memory WebAssembly runtime.

## Engine surfaces at a glance

```text
host process (embedded library · single writer lease · local QoS & memory budgets)
  │
  ├── Cypher & PostgreSQL SQL ──► Cascades optimizer ──┐
  │                                                    ▼
  │                                       canonical store (graph + rows)
  │                                       shared WAL · MVCC · checkpoints · CoW branches
  │                                                    │
  │                                  derived/rebuildable projections
  │                                  (lexical · DiskANN/RaBitQ · CSR/CSC analytics)
  │                                                    │
  └── pinned-snapshot retrieval (search_candidates + Cypher) ◄─┘
```

| Surface | Role |
| --- | --- |
| Canonical graph | Nodes, relationships, properties, schema, and adjacency. Crash recovery replays the WAL onto this state. |
| Canonical rows | PostgreSQL-dialect tables on the same snapshot and commit boundary, including strict-append event logs. |
| Lexical projection | Rebuildable BM25 full-text index published as its own generation and caught up from canonical state. |
| Vector projection | Raw embeddings stay canonical. Approximate queries traverse a persistent, filter-aware DiskANN graph or RaBitQ (1-bit/4-bit) candidates; final ranking reads raw vectors. |
| Analytics projection | Immutable CSR/CSC graphs for `project_graph`, `page_rank`, and `louvain`. Rebuildable derived state. |

## Next steps

- Follow the [Quick Start](/get-started/) to open a database in Rust or Python, then [Explore Hybrid Workloads](/get-started/explore-workloads/).
- Check [Features](/overview/features/), [PostgreSQL & openCypher Compatibility](/overview/compatibility/), and [Scope & Limitations](/overview/scope-and-limits/).
- Explore the [Configuration Reference](/reference/configuration/) and [Cargo Feature Flags](/reference/feature-flags/), generated directly from repository sources.
