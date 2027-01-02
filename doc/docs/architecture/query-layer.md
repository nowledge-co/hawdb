---
title: Query & Optimizer Layer
description: How HawDB parses Cypher and SQL, binds schemas, optimizes plans in a shared Cascades-style memo, caches templates, and executes bounded queries.
---

# Query & Optimizer Layer

Both Cypher and PostgreSQL-dialect SQL compile through one shared optimization and execution pipeline inside the embedded `hawdb` process:

```text
Cypher text / SQL text + bound parameters
  │
  ├── Lexer & PEG parser (hawdb-cypher / hawdb-sql-syntax)
  ├── Schema & scope binder (hawdb-plan-cypher / hawdb-sql)
  ├── Plan cache lookup (hawdb-plan-cache: hit / miss / bypass)
  ├── Shared Cascades-style optimizer (hawdb-cascades / hawdb-optimizer*)
  │     ├── Costing & statistics (row goals, histograms, width costs)
  │     ├── Join enumeration (hawdb-optimizer-relational)
  │     └── Predicate pushdown & graph rules (hawdb-optimizer-predicate / graph)
  └── Bounded executor (hawdb-executor) ──► row/payload/memory budgets
```

## Key design properties

- **Shared memo across languages:** Costing, join enumeration, and predicate pushdown live in separate rule families operating over one Cascades-style memo (`hawdb-cascades`).
- **Normalized plan caching:** Parameterized statements are fingerprinted and cached by template shape and `OptimizerSchemaKey` with weighted LFU retention. See [Plan Cache](/develop/plan-cache/).
- **Explainable plans:** `hawdb-explain` renders the chosen physical plan for both Cypher and SQL via `EXPLAIN`. Fast paths are derived from AST or logical-plan shape and remain observable in query reports.
- **Admission-checked execution:** Planning, execution, scratch buffers, and output hydration acquire permits from the local QoS scheduler (`hawdb-qos`) and fail closed when row, payload, or memory budgets are exceeded.
- **Virtual system catalog engine:** `hawdb-system-sql` evaluates read-only queries against `system.*`, `information_schema.*`, and `pg_catalog.*` directly over the pinned snapshot.
