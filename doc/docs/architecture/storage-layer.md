---
title: Storage & Projection Layer
description: HawDB's on-disk canonical storage (graph segments, RowPage, strict-append), WAL, copy-on-write checkpoints, manifest.hawdb, and rebuildable projections.
---

# Storage & Projection Layer

`hawdb-storage` owns the on-disk layout for a single-process database directory. Every persisted codec constant is locked and tracked in `docs/persistent-format.lock` (see [Persistent Storage Format](/reference/storage-format/)).

## Canonical store

- **Graph segments & adjacency:** Ordered immutable canonical segments, a demand-paged descriptor tree, and canonical adjacency blocks.
- **Relational RowPage store:** Row-oriented tables sharing the canonical WAL, large-value overflow extents, and demand-paged primary/unique/secondary index roots published with the same row generation.
- **Strict-append store:** Append-only event tables (`storage_mode = 'strict_append'`) partitioned by `partition_key` and ordered by `order_key` with dedicated append WAL and immutable segments.
- **Write-ahead log (WAL):** Framed, versioned binary WAL records replayed onto the latest checkpoint during recovery.

## Checkpoints and `manifest.hawdb`

- Checkpoints publish an immutable generation; `manifest.hawdb` is the sole pointer to the active generation.
- `checkpoint_generation_retention` defaults to `CurrentAndPrevious`, retaining the immediately previous generation as a rollback and damage-recovery fallback (while reader pins protect any older live snapshot).
- Corruption or uncertain publication fails closed and retains evidence rather than discarding commits covered by a completed durability barrier or recreating an empty store.

## Host-provided compression and allocator

- The production Rust crate bundles no Zstd implementation; compressed reads, writes, and checkpoints use the single backend registered via `hawdb::compression::install_compression_backend`.
- Rust memory allocations use the host binary's `#[global_allocator]` without any HawDB-installed global allocator.

## Derived projections

Lexical (BM25), vector (Filtered DiskANN and RaBitQ), and CSR/CSC analytics artifacts are **derived** from canonical state, published with their own generation epochs, and always rebuildable.

## Logical dumps

Versioned JSON directory exports (`export_logical_dump` / `verify_logical_dump` / `import_logical_dump`) decouple data from the physical format and serve as the supported upgrade path when `PERSISTENT_FORMAT_VERSION` changes.
