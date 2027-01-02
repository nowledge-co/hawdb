---
title: Transaction & Branch Layer
description: MVCC snapshot isolation, WAL durability barriers, group commit, and durable copy-on-write branching in HawDB.
---

# Transaction & Branch Layer

The transaction layer coordinates atomic multi-statement writes across graph and relational data, enforces MVCC isolation, and manages durable copy-on-write branches inside one database directory.

## Single-writer lease and snapshots

- One OS process holds the exclusive writer lease for a persistent database directory.
- Committed writes advance a monotonic `commit_epoch` per branch.
- Read transactions pin a single published `commit_epoch`, seeing a consistent snapshot while concurrent writes append to the WAL or stage in memory.

## Commit durability barriers

- **`SyncOnEveryWrite` (default):** All transaction recovery dependencies are persisted and synchronized to storage before commit acknowledges. Concurrent callers share the flush via group commit.
- **`SyncOnCheckpoint` (opt-in):** Complete transaction WAL records are flushed to the OS page cache before returning; storage synchronization is deferred to checkpoint/seal boundaries. Power loss may discard recent acknowledged transactions, but never exposes partial schema/data transactions.
- **Branch barriers:** Branch creation, logical deletion, and head publication retain power-loss-safe durability barriers in **every** mode.

## Copy-on-write branches

- Creating a branch writes only catalog metadata (`branch_catalog`) and an empty branch-local WAL referencing the parent's sealed durable root at `AT REVISION <epoch>`.
- Branches are independent GC roots and remain durable across handle closure, crashes, and restarts until explicitly dropped (no TTL/expiry).
- Lineage is preserved, but branches do not merge automatically; the host explicitly writes selected outcomes back to the target branch.
