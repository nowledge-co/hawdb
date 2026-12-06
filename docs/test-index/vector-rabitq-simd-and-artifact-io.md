# RaBitQ 8-lane SIMD scoring, NEON Auto dispatch, scratch encoding, and buffered DiskANN/RaBitQ artifact I/O (#2211)

Owner: `crates/vector-projection/src/kernel.rs::tests::*`; `crates/vector-projection/src/kernel/parity_tests.rs::*`; `crates/vector-projection/src/kernel/scan_tests.rs::memory_and_file_scans_preserve_scores_filters_and_parallel_merges`; `crates/vector-projection/src/scan/worker_pool.rs::tests::scoped_pool_executes_parallel_work_and_propagates_panics`; `crates/vector-projection/src/rabitq.rs::tests::scratch_reuse_and_squared_alignment_match_fresh_sqrt_reference`; `crates/vector-projection/src/diskann/artifact/tests.rs::streaming_validator_handles_unaligned_chunk_sizes_and_preserves_checksum_priority`
Lane: `//crates/vector-projection:hawdb_vector_projection_tests`; `//crates/search:hawdb_search_tests`
Replay: `cargo test --locked -p hawdb-vector-projection --all-features`; `cargo test --locked -p hawdb-search --lib -- rabitq diskann vector_metric`

Protects RaBitQ SIMD scoring parity, AArch64 NEON Auto selection, shared scoped
worker pool execution, zero-sqrt RaBitQ encoding with scratch reuse, buffered
artifact writes, and single-pass DiskANN open validation:

- Verifies Scalar, AVX2, and NEON RaBitQ kernels share the exact fixed 8-lane
  accumulation and horizontal reduction order, producing bit-identical `f32`
  scores across 1-bit and 4-bit widths, tail dimensions, unaligned offsets, and
  negative-zero/cancellation inputs.
- Explicitly qualifies the numerical disposition between legacy left-to-right
  dimension-order `f32` summation and the new 8-lane tree reduction
  (`qualify_old_left_to_right_vs_new_eight_lane_scores_and_topk`), testing the
  catastrophic-cancellation witness, high-dimensional cancellation stress,
  realistic normalized embedding top-k differentials, and adversarial near-tie
  top-k boundary cases separately from within-new-version cross-kernel parity.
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
