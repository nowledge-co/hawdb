---
title: Glossary
description: Key terms and definitions used throughout HawDB documentation, including canonical snapshot, derived projection, commit epoch, and strict-append table.
slug: /glossary
---

# Glossary

- **Canonical store:** The authoritative, crash-safe graph (nodes, relationships, properties, adjacency) and relational tables stored in a HawDB directory. WAL recovery replays directly onto canonical state.
- **Commit epoch (`Database::commit_epoch`):** Monotonically increasing identifier of a committed state on a branch. Used to pin read snapshots and specify `AT REVISION` when branching.
- **Copy-on-write (CoW) branch:** A durable, writable branch inside one HawDB directory that shares its parent's sealed durable root and adds only catalog metadata and an empty branch-local WAL.
- **Derived projection:** A rebuildable index computed from canonical state — lexical (BM25), vector (DiskANN/RaBitQ), or graph analytics (CSR/CSC). Stale hits are filtered during canonical hydration.
- **Fail-closed budget:** Resource-enforcement behavior where exceeding a configured row, payload, or memory ceiling returns a typed error instead of silently truncating results.
- **Logical dump:** Version-independent logical export/import format used to move data when HawDB's on-disk `persistent_format_version` changes.
- **Pinned snapshot:** An immutable published view of the database held open by a read transaction or `EmbeddedReadSnapshot` scope so multi-step reads remain mutually consistent.
- **Strict-append table:** A SQL table created with `storage_mode = 'strict_append'` that accepts parameterized `INSERT` only and assigns generated `commit_sequence` keys at the durable commit boundary.
- **Synchronous materialized view:** A SQL materialized view updated inside the base table's commit transaction with zero refresh lag and full rollback safety.
- **Writer lease:** The exclusive lock held by the single OS process permitted to open a persistent HawDB directory for writing.
