# RaBitQ NEON Auto dispatch, per-segment scorer specialization, scratch encoding, and buffered DiskANN/RaBitQ artifact I/O (#2211)

Owner: `crates/vector-projection/src/kernel.rs::tests::*`; `crates/vector-projection/src/kernel/parity_tests.rs::*`; `crates/vector-projection/src/kernel/scan_tests.rs::memory_and_file_scans_preserve_scores_filters_and_parallel_merges`; `crates/vector-projection/src/scan/worker_pool.rs::tests::scoped_pool_executes_parallel_work_and_propagates_panics`; `crates/vector-projection/src/rabitq.rs::tests::scratch_reuse_and_squared_alignment_match_fresh_sqrt_reference`; `crates/vector-projection/src/diskann/artifact/tests.rs::streaming_validator_handles_unaligned_chunk_sizes_and_preserves_checksum_priority`
Lane: `//crates/vector-projection:hawdb_vector_projection_tests`; `//crates/search:hawdb_search_tests`
Replay: `cargo test --locked -p hawdb-vector-projection --all-features`; `cargo test --locked -p hawdb-search --lib -- rabitq diskann vector_metric`

Protects RaBitQ SIMD scoring parity, AArch64 NEON Auto selection, shared scoped
worker pool execution, zero-sqrt RaBitQ encoding with scratch reuse, buffered
artifact writes, and single-pass DiskANN open validation:

- Verifies Scalar, AVX2, and NEON RaBitQ kernels preserve exact legacy
  left-to-right dimension-order `f32` accumulation, producing bit-identical
  scores across 1-bit and 4-bit widths, tail dimensions, unaligned offsets, and
  negative-zero/cancellation inputs.
- Enforces legacy score and top-k candidate ordering/membership compatibility
  (`legacy_left_to_right_score_and_topk_compatibility`) across all supported
  kernels on the catastrophic-cancellation witness, high-dimensional
  cancellation stress, realistic normalized embeddings (`k=10, 50`), adversarial
  near-tie top-k boundaries, and the cancellation top-1 boundary regression.
- Verifies `KernelPreference::Auto` selects `ScanKernel::Neon` on AArch64 when
  NEON is detected, while preserving identical filtered/unfiltered and parallel
  memory/file scan parity against `KernelPreference::Scalar`.
- Verifies the shared scoped worker pool (`scan/worker_pool.rs`) completes
  parallel work deterministically and propagates both caller and worker panics
  without leaking stack borrows.
- Verifies `RaBitQScratch` reuse and squared-alignment rescaling with in-place
  heap updates (`PeekMut`) match the fresh `sqrt()` reference on 1-bit and
  4-bit encodings.
- Verifies `StreamingRecordValidator` validates every DiskANN record during the
  single checksum verification read pass across arbitrary unaligned chunk
  boundaries while preserving checksum-mismatch error priority and cancellation
  accounting.
