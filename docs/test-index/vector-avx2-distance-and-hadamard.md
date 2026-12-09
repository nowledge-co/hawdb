# x86 AVX2 exact distance kernels and signed block Hadamard transform (#2276)

Owner: `vector::kernel::avx2::avx2_tests::avx2_run_four_matches_scalar_across_dimensions_alignments_and_extremes` (hawdb-core); `vector::kernel::avx2::avx2_tests::avx2_run_four_and_run_mode_reject_nonfinite_including_zero_pairs` (hawdb-core); `transform::tests::normalize_and_transform_matches_scalar_bits_across_dimensions_and_extremes` (hawdb-vector-projection); `transform::tests::nonfinite_inputs_are_rejected_at_any_position` (hawdb-vector-projection); `transform::tests::zero_vector_remains_zero` (hawdb-vector-projection); manual release measurements: `vector::kernel::avx2::avx2_measurement::avx2_exact_distance_measurement` (hawdb-core); `transform::tests::transform_measurement` (hawdb-vector-projection)
Lane: `//crates/core:hawdb_core_tests` and `//crates/vector-projection:hawdb_vector_projection_tests` (existing required crate unit lanes; both `#[ignore]` measurements are manual release-only)
Replay: `cargo test --locked -p hawdb-core --lib vector::kernel::avx2::avx2_tests`; `cargo test --locked -p hawdb-vector-projection --all-features --lib transform::tests`; `bazel test //crates/core:hawdb_core_tests //crates/vector-projection:hawdb_vector_projection_tests`; manual release measurements: `cargo test --locked --release -p hawdb-core --lib vector::kernel::avx2::avx2_measurement::avx2_exact_distance_measurement -- --ignored --nocapture`; `cargo test --locked --release -p hawdb-vector-projection --lib transform::tests::transform_measurement -- --ignored --nocapture`

Protects bit-exact IEEE-754 parity (`.to_bits()`) and non-finite rejection for
the x86/x86_64 AVX2 exact distance kernels (`avx2::run_four` and
`avx2::run_mode`) and the runtime-dispatched AVX2 signed block Hadamard
transform (`transform::normalize_and_transform`):

- **Architecture and feature scope**: Runtime `std::is_x86_feature_detected!("avx2")`
  dispatch on little-endian `x86`/`x86_64`, preserving the portable scalar
  fallback on non-AVX2 x86 CPUs, AArch64, and `wasm32-unknown-unknown`.
  Covers `hawdb-core` default and `--no-default-features` WASM builds, and
  `hawdb-vector-projection` default and `--all-features` (`storage-io`) builds.
- **Exact distance AVX2 parity (`hawdb-core`)**: Covers 8-wide 256-bit loads,
  simultaneous dual 4x4 transpose, single-convert `left` broadcast, register
  accumulation without stack spills, and deferred end-of-block finiteness
  validation across dimensions `0..=65, 127, 128, 384, 768, 1536, 3275..=3277,
  8193`, unaligned byte offsets `0..4`, extreme finite floats (`±0.0`,
  `±f32::MAX`, `f32::MIN_POSITIVE`, subnormal `f32::from_bits(1)`), and
  `NaN`/`±inf` paired with `±0.0` in `left`, each of the 4 `right` lanes, and
  distinct `right` slices under `Mode::Norm`.
- **Hadamard transform AVX2 parity (`hawdb-vector-projection`)**: Covers 8-wide
  ordered `f64` squared-norm accumulation, 4-wide exact `f64` division, 5-stage
  fused in-register butterfly (`width = 1, 2, 4, 8, 16`), 8-wide `width >= 32`
  butterflies, and fused `* scale` across dimensions `1..=69, 127, 128, 255,
  256, 384, 768, 1536, 3072`, multiple seeds, zero vectors, extreme finite
  floats, and non-finite rejection at any index.
- **Manual release measurements**: Both `#[ignore]` tests refuse debug
  assertions and measure median release latency with exact checksum
  verification; they are manual local probes and not CI performance gates.
  No new CI lane, profile, timeout, or fuzz target is added.
