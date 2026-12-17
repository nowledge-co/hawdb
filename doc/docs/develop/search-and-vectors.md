---
title: Search & Vector Retrieval
description: BM25 full-text search, Filtered DiskANN (Vamana), and RaBitQ 1-bit/4-bit vector retrieval in HawDB.
---

# Search & Vector Retrieval

HawDB integrates BM25 lexical search and approximate/exact vector search as **rebuildable projections** over canonical graph and SQL data. Raw embeddings always stay canonical, and identity and authorization are rechecked against the canonical snapshot before returning rows.

## Vector search

- **Filtered DiskANN (Vamana):** Default approximate queries traverse a persistent, filter-aware DiskANN graph.
- **RaBitQ quantization:** Checksummed RaBitQ artifacts (`search_rabitq.<generation>.hawdb`) supply 1-bit or 4-bit candidates. Final ranking reads the canonical raw vectors.
- **Exact search & determinism:** Exact vector queries stay exact. The portable scalar kernel is the correctness reference; exact raw-vector arithmetic selects AVX2 or NEON at runtime when available and preserves scalar summation order for bit-identical scores.
- **SIMD & concurrency:** The RaBitQ candidate scorer selects AVX2 automatically; NEON is used only when requested explicitly (and fails closed off Arm). Segment scans are opt-in under a caller-supplied concurrency limit and memory budget — HawDB never starts a global vector-search thread pool.
- **Cargo feature:** Requires `vector-search` (enabled by default).

## BM25 full-text search

- Full-text search operates over both graph projections and SQL row search indexes (`text_search`).
- Lexical projections are published as independent generations and caught up from canonical state.
- **Cargo feature:** Requires `full-text-search` (enabled by default).

## Engineering references

- [`docs/specs/FILTERED_DISKANN_SPEC.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/specs/FILTERED_DISKANN_SPEC.md)
- [`docs/specs/RABITQ_VECTOR_PROJECTION_SPEC.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/specs/RABITQ_VECTOR_PROJECTION_SPEC.md)
- [`docs/SQL_SEARCH_INDEXES.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/SQL_SEARCH_INDEXES.md)
