# Per-query `DiskAnnSearchScratch` reuse and exact filtered `beam` sizing

Owner: `diskann::tests::search_diskann_with_scratch_reuses_buffers_lazy_beam_and_matches_fresh` (hawdb-vector-projection)
Lane: `//crates/vector-projection:hawdb_vector_projection_unit_tests` (existing vector-projection unit lane)
Replay: `cargo test --locked -p hawdb-vector-projection --lib -- diskann::tests::search_diskann_with_scratch_reuses_buffers_lazy_beam_and_matches_fresh`

`search_diskann` previously allocated a fresh `Scratch` (`Seen`, `Bridges`,
`beam`, `DiskAnnDistanceScratch`) on every call, including on each layer of a
multi-layer out-of-core query (`ooc_f32_multilayer_2k_d128`: `4x / 11,392 B`).
In addition, `Scratch::new` always allocated `Vec::with_capacity(beam_width)`
(`1024 * 24 B = 24,576 B`) even for sorted filtered allowlists smaller than
`beam_width` where `traverse_filtered` returns early without calling `walk` and
can insert at most `candidates.ids.len()` entries (`res_diskann_filtered_4k_d64`:
`512` vs `1024`, wasting `12,288 B`).

`DiskAnnSearchScratch` and `search_diskann_with_scratch` reuse per-query
traversal buffers across immutable graph layers inside
`out_of_core/vector_serving.rs` (accounting for retained scratch bytes under
`query.memory` between layers and releasing immediately on loop exit; zero
cross-query retention). `Scratch::new_with_initial_beam` sizes `beam` to
`candidates.ids.len().max(top_k)` for sorted allowlists `<= beam_width` while
keeping `beam_width` upfront for unfiltered/large-filter traversals (where
`AB x3` confirmed `walk` fills `beam` up to `beam_width` before `exact::complete`
truncates), preserving `working_memory_bound` and budget-denial contracts. The
regression verifies:
1. Budget refusal leaves `DiskAnnSearchScratch::allocated_bytes() == 0`.
2. Reusing scratch across small, large, filtered, and shrunk graphs produces
   bit-for-bit identical hits and traversal stats compared to `search_diskann`.
3. Sorted filtered allowlists `<= beam_width` allocate `beam_capacity() == allow.len()`,
   and `release()` frees all bytes.

No lane, profile, or persistent format changes.
