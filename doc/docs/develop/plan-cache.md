---
title: Plan Cache
description: How HawDB caches parameterized SQL and Cypher plans with weighted LFU retention, bypass reasons, clause eligibility, and system.plan_cache monitoring.
---

# Plan Cache

HawDB caches normalized, parameterized execution plans and templates (`hawdb-plan-cache`) to avoid repeating parsing, binding, and Cascades optimization across repeated queries. Cache entries are keyed by normalized template shape and `OptimizerSchemaKey`, using weighted **LFU (Least Frequently Used)** eviction with byte-level retention bounds.

## Lookup outcomes and bypass reasons

Every planning lookup resolves to one of three `PlanCacheLookup` outcomes:

- **`hit`** — Cached plan/template reused with the caller's bound parameter values.
- **`miss`** — Cacheable statement not yet present; optimized plan is admitted subject to entry and byte limits.
- **`bypass`** — Statement skipped cache lookup and admission. `PlanCacheBypassReason` classifies why:

| Reason (`as_str`) | Meaning |
| --- | --- |
| `mutation_planning` | Statement performs a mutation that bypasses read-plan caching. |
| `optimizer_directive` | Non-`Auto` optimizer directive requested by the caller. |
| `statement_not_cacheable` | Statement shape or clause sequence is ineligible for caching. |
| `parameterized_case_template` | Legacy diagnostic spelling retained for source compatibility (`CASE` templates now use ordinary weighted admission; no planner emits this). |

## Cypher pipeline eligibility

When optimizer search is `Auto`, a nonempty Cypher clause pipeline is cache-eligible **only if every clause in the pipeline is eligible**:

| Clause / procedure | Cacheable | Notes |
| --- | :---: | --- |
| `MATCH`, `OPTIONAL MATCH`, `WITH`, `RETURN` | Yes | Multi-`WITH` read pipelines reuse cached templates when parameterized. |
| `CALL page_rank` / `CALL louvain` (`GraphAlgorithm`) | Yes | Preserves graph-algorithm cache policy. |
| `LOAD CSV` (read-only) | Yes | Only the literal path or `$parameter` name enters the plan; file contents never enter the cache key. |
| `UNWIND` | No | Conservatively excluded from caching. |
| `CREATE`, `MERGE`, `SET`, `DELETE`, `DETACH DELETE` | No | Any write clause anywhere in the pipeline forces `statement_not_cacheable` (including `LOAD CSV ... CREATE`). |
| `CALL vector_search`, `CALL project_graph` | No | Bypassed with `statement_not_cacheable`. |

## Configuration limits

Configure plan-cache retention in `DatabaseConfig` (see [Configuration Reference](/reference/configuration/)):

| Field | Default | Scope |
| --- | --- | --- |
| `max_plan_cache_entries` | `Some(DEFAULT_PLAN_CACHE_MAX_ENTRIES)` | Maximum entries per graph physical-plan, parameter-binding-template, or relational SQL-template cache. |
| `max_parameter_binding_cache_bytes` | `16 MiB` (`16 * 1024 * 1024`) | Requested-heap budget for the shared logical parameter-binding cache. `0` disables admission. |
| `max_physical_plan_cache_bytes` | `16 MiB` (`16 * 1024 * 1024`) | Requested-heap retention limit **per live graph physical-plan cache instance** (including private read and transaction caches). `0` disables admission. |
| `max_physical_plan_cache_entry_bytes` | `8 MiB` (`8 * 1024 * 1024`) | Maximum requested bytes for a single retained physical-plan entry. `0` disables admission. |

:::note Per-instance retention
`max_physical_plan_cache_bytes` applies independently to each live cache instance (including private read and transaction caches). Total process retention scales with the number of live caches and is not charged to `query_memory_bytes`.
:::

## Observing cache behavior

Query the `system.plan_cache` virtual catalog view to inspect `PlanCacheStats` counters (`max_entries`, `max_bytes`, `max_entry_bytes`, `charged_bytes`, `entries`, `hits`, `misses`, `admissions`, `disabled_misses`, `bypasses`, `evictions`, `memory_pressure_events`, `rejected_admissions`):

```sql
SELECT * FROM system.plan_cache;
```

## Engineering references

- [`docs/CYPHER_PLAN_CACHE_ELIGIBILITY.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/CYPHER_PLAN_CACHE_ELIGIBILITY.md)
- [System Catalogs & Virtual Views](/reference/system-catalogs/)
