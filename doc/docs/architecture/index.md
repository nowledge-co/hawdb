---
title: Architecture & Verification
description: Shared Cascades-style optimizer, crate facade discipline, TLA+ formal models, and Shiro differential fuzzing in HawDB.
slug: /architecture
---

# Architecture & Verification

## Library facade and crate boundaries

`hawdb` is the SQLite-like embedded library facade at the repository root; internal workspace crates under `crates/` support that facade rather than acting as separate production integration points. Typed Rust APIs are reserved for kernel boundaries (transactions, recovery, projections, import, bounded retrieval, admission, and readiness), while application queries flow through parameterized Cypher and SQL.

## Shared Cascades-style optimizer

Both Cypher and PostgreSQL-dialect SQL compile into a **shared Cascades-style optimizer**:

- Plans are fingerprinted, cached when the statement shape is eligible, and inspectable via `EXPLAIN`.
- Costing, join enumeration, and predicate pushdown are implemented as separate rule families over a shared memo.

## Formal verification and fuzzing

- **Executable TLA+ models:** Storage publication, MVCC validation, lock fairness, append assignment, and the knowledge-retrieval stage machine have executable TLA+ models under [`docs/tla/`](https://github.com/nowledge-co/hawdb/tree/main/docs/tla), checked in CI over bounded state spaces.
- **Shiro (SQL/Cypher multi-oracle fuzzing):** Independent local differential fuzzing workspace under `tools/shiro/` (`make shiro-fuzz`).
- **MVCC fuzzing:** Standalone transactional fuzzing harness under `tools/mvcc-fuzz/` (`make mvcc-fuzz`).
- **Power-loss & crash recovery qualification:** Models lost unsynchronized writes, torn writes, and write reordering across WAL, catalog, head, checkpoint, and GC boundaries.

## Layered architecture

Explore each layer of the engine in detail:

- [Query & Optimizer Layer](/architecture/query-layer/) — Cypher/SQL parsing, binding, shared Cascades memo, plan cache, `EXPLAIN`, and virtual catalogs.
- [Transaction & Branch Layer](/architecture/transaction-layer/) — Single-writer lease, MVCC snapshots, `commit_epoch`, WAL durability barriers, and copy-on-write branches.
- [Storage & Projection Layer](/architecture/storage-layer/) — Canonical graph segments, RowPage, strict-append logs, checkpoints, `manifest.hawdb`, and derived projections.

## Deep-dive engineering specs

Internal normative specs and qualification reports remain in the repository's `docs/` directory:

- [`docs/ARCHITECTURE.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/ARCHITECTURE.md)
- [`docs/STORAGE.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/STORAGE.md)
- [`docs/specs/README.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/specs/README.md)
- [`docs/TEST_INDEX.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/TEST_INDEX.md)
