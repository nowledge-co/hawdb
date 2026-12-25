---
title: Scope & Limitations
description: Explicit operational boundaries, unsupported features, and on-disk format compatibility status for HawDB.
---

# Scope & Limitations

HawDB is intentionally scoped as a **single-process embedded engine**. Knowing what is outside the current release prevents architectural surprises:

- **Single-process writer lease.** One database directory is owned by one process at a time. Opening the same path twice or from another process fails immediately. Threads inside the owning process share the handle safely.
- **No standalone server or distributed replication.** Multi-process writers, distributed replication, and a standalone database server are outside this release. Design specs under `docs/specs/` for future multi-node sync are not serving features.
- **Backward compatibility.** HawDB guarantees backward compatibility from v0.56.0 for supported public APIs, language bindings, query behavior and stored data. A newer release must read existing data directly or provide a tested, lossless migration. See [Backup and upgrades](/operations/backup-and-upgrade/).
- **Bounded Cypher and SQL subsets.** Cypher covers the documented clauses in [Property Graph & Cypher](/develop/graph-cypher/), which is a subset of openCypher. SQL covers a PostgreSQL-dialect subset documented in [PostgreSQL-Dialect SQL](/develop/sql/).
- **Branches do not merge.** Copy-on-write branches live inside one project directory and track lineage, but HawDB does not perform automatic branch merges, point-in-time source selection, remote replication, or TTL-based expiry.
- **Derived projections are rebuildable.** Lexical, vector, and graph-analytics projections are derived from canonical state; stale hits are dropped and counted during canonical hydration.
- **Host-provided compression in Rust.** The published `hawdb` Rust crate bundles no Zstd implementation (even with default features). Rust hosts must register a compression backend once before compressed reads, writes, or checkpoints.
- **Experimental WebAssembly runtime.** The in-tree `wasm32-unknown-unknown` build is in-memory only, single-threaded, and omits persistence, full-text search, and vector indexes.
