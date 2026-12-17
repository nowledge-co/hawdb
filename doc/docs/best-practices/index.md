---
title: Best Practices & Performance Tuning
description: Practical guidelines for query design, plan caching, memory budgets, caches, durability trade-offs, and deployment profiles in HawDB.
slug: /best-practices
---

# Best Practices & Performance Tuning

## Query design and plan caching

- **Parameterize every query.** Use `$param` in Cypher and `$1`, `$2` in SQL so HawDB's shared Cascades-style optimizer can fingerprint and reuse plans instead of reparsing and replanning per value.
- **Inspect plans with `EXPLAIN`.** Verify predicate pushdown, index selection, and join order before shipping hot queries.
- **Split multi-phase routes into small statements.** Prefer separate named Cypher statements for exact lookup, count/aggregate, candidate paging, and bounded hydration instead of one sprawling statement or pulling full graphs into host memory to filter/sort/join.
- **Bound variable-length traversals and shortest paths.** Always specify upper hop bounds and `LIMIT` when walking graphs; unbounded shortest-path queries fail at 256 hops.
- **Tune plan-cache retention only when needed.** Defaults in `DatabaseConfig` are `max_parameter_binding_cache_bytes = 16 MiB`, `max_physical_plan_cache_bytes = 16 MiB` (per live cache instance, including private read/transaction caches), and `max_physical_plan_cache_entry_bytes = 8 MiB`.

## Write throughput and durability

- **Keep `SyncOnEveryWrite` by default** when acknowledged writes must survive sudden power loss.
- **Batch writes in a single transaction** (e.g. multi-row `INSERT` or `session.transaction(...)`) to amortize WAL fsync barriers; concurrent writers can also share a barrier via group commit.
- **Opt into `SyncOnCheckpoint` only when an unsynced loss window is acceptable** (for example, rebuildable caches or replayable ingestion pipelines). Branch creation, deletion, and head publication remain synchronous in both modes.
- **Use `strict_append` tables for append-only event logs.** They enforce partitioned, ordered reads with `LIMIT` and avoid mutable RowPage overhead.
- **Amortize optimizer statistics on write-heavy workloads.** `DatabaseConfig::optimizer_statistics_inline_commit_lag` defaults to `None` (refresh on every committed change). Setting a positive lag reduces write overhead; stale statistics only affect plan choice, never correctness.

## Memory, cache, and deployment profiles

- **Select the matching `HawDBEmbedded` profile:** `SharedHost` for desktop/server processes (16 MiB default per-statement result budget) and `MobileEmbedded` for phone/constrained processes (2 MiB default).
- **Size `segment_cache_capacity_bytes` for your working set.** Default is **256 MiB**; query scratch and materialized rows have separate memory ownership.
- **Leave `release_mapped_pages_after_search` off unless memory-constrained.** Enabling it triggers advisory `MADV_DONTNEED` on clean resident pages mapped from immutable read-only vector artifacts after each vector search.
- **Choose a fast `#[global_allocator]` in Rust hosts.** HawDB inherits the binary's global allocator (for example `mimalloc`).
- **Trim unused Cargo features in production.** Build with `--no-default-features` plus an explicit feature allowlist, and never ship `--all-features` (which includes `opentelemetry` and test-only hooks). See [Cargo Feature Flags](/reference/feature-flags/).

## File descriptors and checkpoints

- **`max_open_files` defaults to 1024** without pre-opening files. On Unix, HawDB caps effective admission at the OS soft limit minus 64 host-owned handles. Independent contexts opening one canonical project must request the same value.
- **`checkpoint_generation_retention` defaults to `CurrentAndPrevious`**, keeping the prior generation for rollback/recovery fallback. Switch to `CurrentOnly` only if disk space is tight and you accept reclaiming unpinned older generations immediately on checkpoint.
