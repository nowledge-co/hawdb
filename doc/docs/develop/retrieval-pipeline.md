---
title: Knowledge Retrieval Pipeline
description: Query-driven pinned-snapshot hybrid search, scoring, and authorized graph hydration in HawDB.
---

# Knowledge Retrieval Pipeline

HawDB runs hybrid retrieval as composable parameterized Cypher/SQL statements and typed projection candidate reads (`search_candidates` / `lookup_search_projection_documents`) against one pinned canonical snapshot (`EmbeddedReadSnapshot` or `DatabaseReadTransaction`):

```text
derived search projection (lexical · DiskANN/RaBitQ)
  │
  ▼
1. search_candidate ──► 2. metadata_filter ──► 3. authorized_graph_expand
                                                        │           ▲
                                                        ▼           │ rebind IDs, recheck scope,
6. canonical_hydration ◄── 5. top_k ◄────────── 4. rerank           │ read ScoringSpec props,
           ▲                                        ▲               │ hydrate entities/context
           └────────────────────────────────────────┴───────────────┘
                                  pinned canonical snapshot
```

## Stages

1. **`search_candidate`** — Collect lexical or vector hits from the published search projection via `search_candidates` or `CALL text_search` / `CALL vector_search`.
2. **`metadata_filter`** — Apply relevance predicates on projection metadata.
3. **`authorized_graph_expand`** — Rebind hits to canonical IDs in parameterized Cypher, recheck authorization scope on canonical nodes, and expand bounded neighborhoods.
4. **`rerank`** — Score candidates with `ScoringSpec` / `ScoringProgram` or a host-supplied `HostScorer` via `QueryRequest`.
5. **`top_k`** — Bound rows with explicit `LIMIT` before full entity hydration.
6. **`canonical_hydration`** — Load identity, properties, and graph context from the pinned canonical snapshot.

## Consistency and fail-closed budgets

- **Epoch reporting:** A projection epoch is reported beside the graph commit epoch. Stale search hits that no longer match canonical identity are dropped and counted.
- **Explicit missing features:** Missing score features are reported on the candidate; they are never silently treated as zero.
- **No partial context:** If a request exceeds its query memory budget or result payload budget, the entire request fails closed instead of returning truncated context.
- **Dynamic scoring without replanning:** `ScoringSpec` combines search score, graph-seed score, hop distance, a numeric node property, and an aged timestamp (each optionally decayed). Changing weights does not invalidate a cached plan.

## Engineering references

- [`docs/specs/KNOWLEDGE_RETRIEVAL_PIPELINE_SPEC.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/specs/KNOWLEDGE_RETRIEVAL_PIPELINE_SPEC.md) (historical six-stage specification and reference invariants for composed retrieval)
- [`docs/tla/HawDBKnowledgeRetrievalPipeline.tla`](https://github.com/nowledge-co/hawdb/blob/main/docs/tla/HawDBKnowledgeRetrievalPipeline.tla) (formal reference model)
