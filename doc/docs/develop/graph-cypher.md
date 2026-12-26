---
title: Property Graph & Cypher
description: Parameterized Cypher clauses, variable-length trails, bounded shortest paths, list functions, and graph analytics in HawDB.
---

# Property Graph & Cypher

HawDB executes parameterized Cypher for graph reads and mutations across `Database`, `DatabaseTransaction`, and `DatabaseReadTransaction`. Prefer parameterized statements (`$param`) over string interpolation so query plans can be fingerprinted and cached safely.

## Supported clauses

- Read: `MATCH`, `OPTIONAL MATCH`, `WHERE`, `WITH`, `UNWIND`, `RETURN`, `ORDER BY`, `SKIP`, `LIMIT`
- Write: `CREATE`, `MERGE`, `SET`, `DELETE`, `DETACH DELETE`
- Transactions: explicit `BEGIN`, `COMMIT`, `ROLLBACK`
- Import: `LOAD CSV` (disabled by default; requires setting `DatabaseConfig::csv_import_root`)

## Traversal and shortest-path semantics

- **Trail semantics:** Variable-length relationship patterns match as trails in every direction — a path never reuses a relationship.
- **Bounded shortest paths:** `shortestPath(...)`, `allShortestPaths(...)`, and the `ANY SHORTEST` / `ALL SHORTEST` selectors execute a bounded bidirectional search between bound endpoints. Unbounded searches are capped at **256 hops** and fail rather than silently reporting no path.
- **Aggregates:** `count`, `sum`, `min`, `max`, `avg`, and `collect` accept a scalar-expression argument with optional `DISTINCT`.
- **Lists & scalars:** List comprehensions, `size`, `head`, `last`, `tail`, `reverse`, `range`, `list_append`, indexing, slicing, and three-valued `IN` are supported. See the auto-generated [Built-in Scalar Functions](/reference/functions/) reference for arity and guardrails.

## Graph analytics

When compiled with the `graph-analytics` feature (enabled by default), HawDB builds immutable, rebuildable CSR/CSC projections and exposes:

- `CALL project_graph(...)`
- `CALL page_rank(...)`
- `CALL louvain(...)`

## Execution plans

Prefix a statement with `EXPLAIN` to inspect the physical plan selected by HawDB's shared Cascades-style optimizer.

## Engineering references

- [`docs/CYPHER_LIST_FUNCTIONS.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/CYPHER_LIST_FUNCTIONS.md)
- [`docs/CYPHER_TEMPORAL.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/CYPHER_TEMPORAL.md)
- [`docs/CYPHER_LOAD_CSV.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/CYPHER_LOAD_CSV.md)
- [`docs/SHORTEST_PATH_EXECUTION.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/SHORTEST_PATH_EXECUTION.md)

## Preserve input rank during graph lookup

A read pipeline can start with a list parameter or literal and bind its
original position. Use `WITH ORDINALITY` for one-based ranks or
`WITH OFFSET` for zero-based offsets. The two names must be distinct.

```cypher
FOR candidate IN $ids WITH ORDINALITY rank
MATCH (m:Memory {id: candidate})
RETURN m.id AS id, rank ORDER BY rank
```

For `[4, 9, 4]`, if only 4 exists once, the ranks are 1 and 3. Filtering,
duplicate IDs and pagination never renumber the input. Null elements have
positions. Both a literal `null` and a null list parameter produce no rows. Use an explicit `ORDER BY` to request
output order. This subset excludes writes and correlated list expressions.
