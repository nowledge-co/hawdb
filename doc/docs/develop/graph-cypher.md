---
title: Property Graph & Cypher
description: Parameterized Cypher clauses, variable-length trails, bounded shortest paths, list functions, and graph analytics in HawDB.
---

# Property Graph & Cypher

HawDB executes parameterized Cypher for graph reads and mutations across `Database`, `DatabaseTransaction`, and `DatabaseReadTransaction`. Prefer parameterized statements (`$param`) over string interpolation so query plans can be fingerprinted and cached safely.

## Bounded quantified edge groups

```cypher
MATCH (a:Person {id: $id}) (()-[:KNOWS]->()){1,3} (b:Person)
RETURN b.id AS id
```

This read-only MATCH subset repeats one typed anonymous edge between
empty inner nodes. Use `{n}` or `{m,n}` with a positive upper bound up
to 256. A zero lower bound includes the starting node when it satisfies
the target pattern. As with `-[:KNOWS*1..3]->`, a trail may revisit a
node but cannot reuse a relationship. Parallel edges preserve multiplicity.
Incoming and undirected groups are also supported. Nested groups,
group variables, unbounded quantifiers and inline group filters are excluded.

## Supported clauses

- Read: `MATCH`, `OPTIONAL MATCH`, `WHERE`, `WITH`, `UNWIND`, `RETURN`, `ORDER BY`, `SKIP`, `LIMIT`
- Write: `CREATE`, `MERGE`, `SET`, `DELETE`, `DETACH DELETE`
- Transactions: explicit `BEGIN`, `COMMIT`, `ROLLBACK`
- Import: `LOAD CSV` (disabled by default; requires setting `DatabaseConfig::csv_import_root`)

## Combine read branches

Use `UNION ALL` when the same memory can appear in multiple candidate sources.
Each branch has its own variables, filters, ordering and limit. Both branches
read the same snapshot and use the same parameter bindings.

```cypher
MATCH (m:Memory)-[:MENTIONS]->(e:Entity)
WHERE e.community_id = $community
RETURN m.id AS id, 1 AS priority
LIMIT $limit
UNION ALL
MATCH (m:Memory)
WHERE m.community_id = $community
RETURN m.id AS id, 2 AS priority
LIMIT $limit
```

Use 2 to 64 read branches starting with `MATCH`, `OPTIONAL MATCH` or
`UNWIND` and ending in `RETURN`. Project the same column names in the same
order. Rows retain duplicates and nulls. A trailing `LIMIT` applies to the
last branch. Host row and payload budgets apply to the combined output.
Plain `UNION`, writes, procedure calls and a global sort over the compound
result are outside this subset. Compound queries bypass the plan cache,
including when all branches are simple reads. Use plain read pipelines
without a leading `CYPHER system.*` hint.

## Traversal and shortest-path semantics

- **Trail semantics:** Variable-length relationship patterns match as trails in every direction — a path never reuses a relationship.
- **Bounded shortest paths:** `shortestPath(...)`, `allShortestPaths(...)`, and the `ANY SHORTEST` / `ALL SHORTEST` selectors execute a bounded bidirectional search between bound endpoints. Unbounded searches are capped at **256 hops** and fail rather than silently reporting no path.
- **Aggregates:** `count`, `sum`, `min`, `max`, `avg`, and `collect` accept a scalar-expression argument with optional `DISTINCT`.
- **Lists & scalars:** List comprehensions, `size`, `head`, `last`, `tail`, `reverse`, `range`, `list_append`, indexing, slicing, and three-valued `IN` are supported. See the auto-generated [Built-in Scalar Functions](/reference/functions/) reference for arity and guardrails.

## Bounded neighbor lookups

Use a scoped read-only call to rank each candidate's matches independently.

```cypher
MATCH (p:Person)
CALL (p) {
  MATCH (p)-[:KNOWS]->(f:Person)
  RETURN f.id AS friend ORDER BY f.score DESC LIMIT $k
}
RETURN p.id AS person, friend
```

The supported form imports one bound graph node and starts one pattern
at that node. Return one aliased property and order by one property or
the returned alias. A non-negative integer limit is required. Each occurrence
of the input node has a separate limit. Duplicate matches survive and a
node with no matches contributes no rows. The local order chooses survivors.
Use an outer ORDER BY to order the final rows. General nested queries,
writes, WHERE clauses inside the call, DISTINCT and SKIP are outside this subset.

## Hybrid search with a graph membership filter

Use `EmbeddedReadSnapshot::search_graph_top_k` with a hybrid
`SearchCandidateRequest` at offset zero. Set `limit` to K and
`rank_window` to the maximum candidate horizon, at least K.
Pass a trusted, deterministic, row-local Cypher predicate as a
`QueryRequest`. For example, given qualified projection keys in
`Memory.document_id`:

```cypher
FOR candidate IN $candidate_ids WITH OFFSET pos
MATCH (m:Memory {document_id:candidate})
WHERE m.space_id = $space
RETURN DISTINCT pos
```

Return only the matching page positions. Do not apply pagination,
aggregation across candidates or re-ranking inside the predicate.
Apply tenant filters to search as well as graph visibility. Each page
starts at offset zero in the Cypher list. HawDB restores fused order and
scores even if the predicate returns positions out of order.

Retrieval starts with K and doubles the next page size up to the remaining
horizon. The child rank window stays fixed. Additional pages may repeat
retrieval work. Stop at K matches, end of ranked results or the horizon.
Budget failures return errors. A short bounded result does not prove
exhaustion outside that window or exact retrieval from ANN.
`GraphTopK` reports the page count, candidates read and last search report.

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

## Batch a thread search into a graph read

On a bounded read snapshot, call `query_search_graph_join` with a
`SqlQueryRequest` and a `QueryRequest`. The SQL stage can use an index:

```sql
SELECT id, score FROM text_search('messages_text', $1, top_k => $2)
ORDER BY score DESC, id
```

The graph stage receives the projected rows in the reserved parameter
`$search_hits`. Bind ordinary graph parameters such as `$space` separately.

```cypher
UNWIND $search_hits AS hit
WITH hit.id AS key, hit.score AS score
MATCH (m:Message {id:key})
WHERE m.space = $space
RETURN m.id AS id, score ORDER BY score DESC, id
```

One bounded SQL result is materialized as maps for one profiled graph read.
Project only needed fields. Both stages count against the snapshot budget,
including SQL rows consumed before a graph refusal. SQL authorization and
filters belong in the source. Graph visibility applies only to the graph read.
Missing matches can reduce the result below the SQL candidate count.
