# Fixed-Lane SIMD LinearSquaredL2 Vector Scoring (#1918)

Owner: `crates/search/src/vector_scoring.rs` (`vector_scoring::tests::squared_l2_simd_matches_scalar_bits_across_lengths_and_edge_cases`, `vector_scoring::tests::squared_distance_keeps_float32_rounding_tail_and_overflow`)
Lane: `//crates/search:hawdb_search_tests` (existing required search unit lane; no new lane, profile, or timeout)
Replay: `cargo test --locked -p hawdb-search --lib --all-features -- vector_scoring::tests`

## Purpose & Failure Modes

Protects bit-exact IEEE-754 Float32 parity (`.to_bits()`) and inline non-finite rejection for `SearchVectorScoring::LinearSquaredL2` single-pass 16-lane AVX2 (`x86_64`) and NEON (`aarch64`) squared-L2 accumulation against `squared_l2_f32_16_lane_scalar`:

- Verifies explicit multiply+add (no FMA) 16-lane accumulation matches the portable scalar reduction bit-for-bit across dimensions `1..=69, 127, 128, 129, 768, 1536, 1537`, including tails and Float32 overflow.
- Verifies inline exponent-mask (`0x7f80_0000`) finiteness checks reject `NaN`, `+Inf`, and `-Inf` in either input slice at chunk boundaries, interior lanes, and trailing elements (`0, 7, 8, 15, 16, 31, 32, 34`).
- Preserves portable scalar fallback on non-SIMD hosts and `wasm32-unknown-unknown`.
