# DiskANN Sidecar and Resident Search Hot Paths

Owner: `crates/search/src/out_of_core/tests/vector_segments.rs`, `crates/search/src/resident_diskann/tests.rs`
Lane: `//:hawdb_search_unit_tests`, `//:hawdb_vector_projection_unit_tests`
Replay: `cargo test --locked -p hawdb-vector-projection --lib && cargo test --locked -p hawdb-search --lib resident_diskann && cargo test --locked -p hawdb-search --lib out_of_core::tests::vector_segments && cargo test --locked -p hawdb-search --lib out_of_core::hydration`

## Purpose & Failure Modes

Verifies the DiskANN out-of-core and resident search hot-path optimizations for `#2209`:

- `FileDiskAnn::read_embedding_by_id` reads verified raw `f32` vectors directly from DiskANN's mmap without sidecar payload I/O or row CRC32C verification while preserving bit-exact `VectorRelevanceQuery` scores across Cosine, Euclidean, and `LinearSquaredL2`.
- Out-of-core DiskANN retains `logical_id` resolved by `retain_logical_projection_hits` when visibility is non-empty (eliminating duplicate segment-head CRC/UTF-8 reads and releasing `selected_id_memory` incrementally into the collector) and reads only segment-head IDs when visibility is empty.
- `hydrate_hits` and `hydration::sidecar::load` forward already-computed `candidate.vector_score` directly for vector-mode and vector-scored hybrid hits instead of re-reading vector sidecars and rescoring a third time.
- `ResidentDiskAnn::search` eliminates double `O(N log N)` binary searches via a clean unfiltered fast path (`candidates = None`) and single-pass sorted merge/overlay collection, releases the cache mutex across `Projection::build`, and `SearchVectorSource::rerank_raw` avoids `O(N)` `BTreeMap` rebuilds and DiskANN double-scoring.

## Scope

- Default-feature unit tests in `hawdb-vector-projection` and `hawdb-search`.
- Production benchmark replay: `cargo bench --locked -p hawdb-search --bench diskann_search_hotpaths`.
