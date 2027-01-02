// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::{scalar_coordinate, Input, Mode, Sums};
#[cfg(target_arch = "x86")]
use std::arch::x86::*;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::*;

#[target_feature(enable = "avx2")]
pub(super) unsafe fn run(left: Input<'_>, right: Input<'_>, mode: Mode, sums: &mut Sums) -> bool {
    // SAFETY: caller established ISA support and equally sized initialized inputs.
    unsafe {
        match mode {
            Mode::Cosine => run_mode::<0>(left, right, sums),
            Mode::PreparedCosine => run_mode::<1>(left, right, sums),
            Mode::Euclidean => run_mode::<2>(left, right, sums),
            Mode::Norm => run_mode::<3>(left, right, sums),
        }
    }
}

/// Scores four right operands at once. Each SIMD lane owns one operand and adds
/// its coordinates in order, so every sum has the bits of the one-operand kernel.
/// Returns false on any non-finite coordinate. The four blocks and `left` have
/// equal lengths.
#[target_feature(enable = "avx2")]
pub(super) unsafe fn run_four<const EUCLIDEAN: bool>(
    left: Input<'_>,
    right: [Input<'_>; 4],
    sums: &mut [Sums; 4],
) -> bool {
    let mut first = [0.0; 4];
    let mut second = [0.0; 4];
    for lane in 0..4 {
        first[lane] = if EUCLIDEAN {
            sums[lane].squared
        } else {
            sums[lane].dot
        };
        second[lane] = sums[lane].right;
    }
    // SAFETY: each array holds exactly one full SIMD register.
    let (mut first_sum, mut second_sum) = unsafe {
        (
            _mm256_loadu_pd(first.as_ptr()),
            _mm256_loadu_pd(second.as_ptr()),
        )
    };
    let len = left.len();
    let lptr = left.as_ptr();
    let rptrs = right.map(Input::as_ptr);

    macro_rules! step_four {
        ($l_pd:expr, $imm:literal, $col:expr) => {{
            // No FMA or reduction: one addition per lane and coordinate, in order.
            let l_coord = _mm256_permute4x64_pd::<$imm>($l_pd);
            let r_coord = _mm256_cvtps_pd($col);
            if EUCLIDEAN {
                let delta = _mm256_sub_pd(l_coord, r_coord);
                first_sum = _mm256_add_pd(first_sum, _mm256_mul_pd(delta, delta));
            } else {
                first_sum = _mm256_add_pd(first_sum, _mm256_mul_pd(l_coord, r_coord));
                second_sum = _mm256_add_pd(second_sum, _mm256_mul_pd(r_coord, r_coord));
            }
        }};
    }

    let mut index = 0;
    // Process 8 coordinates per iteration with 256-bit loads and a simultaneous
    // dual 4x4 transpose across the low (0..4) and high (4..8) 128-bit lanes.
    // Finiteness is checked once after the loop: every finite f32 squared is at
    // most 1.16e77 (so f64 sums cannot overflow for any u32 dimension), while
    // any NaN or ±inf in left or right[0..4] poisons first_sum or second_sum
    // permanently under IEEE-754 addition.
    while index + 8 <= len {
        // SAFETY: full 8-float unaligned loads stay inside the equally sized blocks.
        let (l, r0, r1, r2, r3) = unsafe {
            (
                _mm256_loadu_ps(lptr.add(index)),
                _mm256_loadu_ps(rptrs[0].add(index)),
                _mm256_loadu_ps(rptrs[1].add(index)),
                _mm256_loadu_ps(rptrs[2].add(index)),
                _mm256_loadu_ps(rptrs[3].add(index)),
            )
        };
        // Transpose two 4x4 blocks simultaneously: low 128b holds coords 0..4,
        // high 128b holds coords 4..8.
        let low01 = _mm256_unpacklo_ps(r0, r1);
        let low23 = _mm256_unpacklo_ps(r2, r3);
        let high01 = _mm256_unpackhi_ps(r0, r1);
        let high23 = _mm256_unpackhi_ps(r2, r3);
        let col04 = _mm256_shuffle_ps::<0x44>(low01, low23);
        let col15 = _mm256_shuffle_ps::<0xee>(low01, low23);
        let col26 = _mm256_shuffle_ps::<0x44>(high01, high23);
        let col37 = _mm256_shuffle_ps::<0xee>(high01, high23);

        // Convert each 4-coordinate half of `left` once, then broadcast lanes.
        let l_lo = _mm256_cvtps_pd(_mm256_castps256_ps128(l));
        step_four!(l_lo, 0x00, _mm256_castps256_ps128(col04));
        step_four!(l_lo, 0x55, _mm256_castps256_ps128(col15));
        step_four!(l_lo, 0xaa, _mm256_castps256_ps128(col26));
        step_four!(l_lo, 0xff, _mm256_castps256_ps128(col37));

        let l_hi = _mm256_cvtps_pd(_mm256_extractf128_ps::<1>(l));
        step_four!(l_hi, 0x00, _mm256_extractf128_ps::<1>(col04));
        step_four!(l_hi, 0x55, _mm256_extractf128_ps::<1>(col15));
        step_four!(l_hi, 0xaa, _mm256_extractf128_ps::<1>(col26));
        step_four!(l_hi, 0xff, _mm256_extractf128_ps::<1>(col37));

        index += 8;
    }

    if index + 4 <= len {
        // SAFETY: full 4-float unaligned loads stay inside the equally sized blocks.
        let (l, r0, r1, r2, r3) = unsafe {
            (
                _mm_loadu_ps(lptr.add(index)),
                _mm_loadu_ps(rptrs[0].add(index)),
                _mm_loadu_ps(rptrs[1].add(index)),
                _mm_loadu_ps(rptrs[2].add(index)),
                _mm_loadu_ps(rptrs[3].add(index)),
            )
        };
        let low01 = _mm_unpacklo_ps(r0, r1);
        let low23 = _mm_unpacklo_ps(r2, r3);
        let high01 = _mm_unpackhi_ps(r0, r1);
        let high23 = _mm_unpackhi_ps(r2, r3);
        let l_pd = _mm256_cvtps_pd(l);
        step_four!(l_pd, 0x00, _mm_movelh_ps(low01, low23));
        step_four!(l_pd, 0x55, _mm_movehl_ps(low23, low01));
        step_four!(l_pd, 0xaa, _mm_movelh_ps(high01, high23));
        step_four!(l_pd, 0xff, _mm_movehl_ps(high23, high01));
        index += 4;
    }

    // SAFETY: each output array holds exactly one full SIMD register.
    unsafe {
        _mm256_storeu_pd(first.as_mut_ptr(), first_sum);
        _mm256_storeu_pd(second.as_mut_ptr(), second_sum);
    }
    if !first.iter().all(|v| v.is_finite()) || (!EUCLIDEAN && !second.iter().all(|v| v.is_finite()))
    {
        return false;
    }
    let mode = if EUCLIDEAN {
        Mode::Euclidean
    } else {
        Mode::PreparedCosine
    };
    for lane in 0..4 {
        if EUCLIDEAN {
            sums[lane].squared = first[lane];
        } else {
            sums[lane].dot = first[lane];
            sums[lane].right = second[lane];
        }
        for index in index..len {
            if !scalar_coordinate(
                left.get(index),
                right[lane].get(index),
                mode,
                &mut sums[lane],
            ) {
                return false;
            }
        }
    }
    true
}

#[target_feature(enable = "avx2")]
#[inline]
unsafe fn accum_pair_4(pair: &mut __m128d, dot: __m256d, right_norm: __m256d) {
    let lo = _mm256_unpacklo_pd(dot, right_norm);
    let hi = _mm256_unpackhi_pd(dot, right_norm);
    *pair = _mm_add_pd(*pair, _mm256_castpd256_pd128(lo));
    *pair = _mm_add_pd(*pair, _mm256_castpd256_pd128(hi));
    *pair = _mm_add_pd(*pair, _mm256_extractf128_pd::<1>(lo));
    *pair = _mm_add_pd(*pair, _mm256_extractf128_pd::<1>(hi));
}

#[target_feature(enable = "avx2")]
#[inline]
unsafe fn accum_scalar_4(acc: &mut f64, vals: __m256d) {
    let lo = _mm256_castpd256_pd128(vals);
    let hi = _mm256_extractf128_pd::<1>(vals);
    *acc += _mm_cvtsd_f64(lo);
    *acc += _mm_cvtsd_f64(_mm_unpackhi_pd(lo, lo));
    *acc += _mm_cvtsd_f64(hi);
    *acc += _mm_cvtsd_f64(_mm_unpackhi_pd(hi, hi));
}

#[target_feature(enable = "avx2")]
unsafe fn run_mode<const MODE: u8>(left: Input<'_>, right: Input<'_>, sums: &mut Sums) -> bool {
    let len = left.len();
    let lptr = left.as_ptr();
    let rptr = right.as_ptr();
    let check_right_for_norm = MODE == 3 && lptr != rptr;

    // Keep [dot, right] in one XMM register to accumulate both lanes in parallel
    // in exact coordinate order without spilling product arrays to the stack.
    let initial = [sums.dot, sums.right];
    // SAFETY: initial holds exactly two initialized f64 values.
    let mut pair = unsafe { _mm_loadu_pd(initial.as_ptr()) };
    let mut left_norm = sums.left;
    let mut squared = sums.squared;
    let mut right_nan_acc = _mm256_setzero_ps();

    macro_rules! accum_4 {
        ($l_ps:expr, $r_ps:expr) => {{
            let l = _mm256_cvtps_pd($l_ps);
            if MODE == 0 || MODE == 1 {
                let r = _mm256_cvtps_pd($r_ps);
                // SAFETY: AVX2 enabled on caller.
                unsafe {
                    accum_pair_4(&mut pair, _mm256_mul_pd(l, r), _mm256_mul_pd(r, r));
                }
            }
            if MODE == 0 || MODE == 3 {
                // SAFETY: AVX2 enabled on caller.
                unsafe {
                    accum_scalar_4(&mut left_norm, _mm256_mul_pd(l, l));
                }
            }
            if MODE == 2 {
                let r = _mm256_cvtps_pd($r_ps);
                let delta = _mm256_sub_pd(l, r);
                // SAFETY: AVX2 enabled on caller.
                unsafe {
                    accum_scalar_4(&mut squared, _mm256_mul_pd(delta, delta));
                }
            }
        }};
    }

    let mut index = 0;
    while index + 8 <= len {
        // SAFETY: full 8-float unaligned loads stay inside the equally sized blocks.
        let l = unsafe { _mm256_loadu_ps(lptr.add(index)) };
        let r = if MODE != 3 || check_right_for_norm {
            // SAFETY: full 8-float unaligned load stays inside `right`.
            unsafe { _mm256_loadu_ps(rptr.add(index)) }
        } else {
            l
        };
        if check_right_for_norm {
            // For finite f32, r - r == 0.0; for ±inf or NaN, r - r == NaN.
            right_nan_acc = _mm256_add_ps(right_nan_acc, _mm256_sub_ps(r, r));
        }
        accum_4!(_mm256_castps256_ps128(l), _mm256_castps256_ps128(r));
        accum_4!(_mm256_extractf128_ps::<1>(l), _mm256_extractf128_ps::<1>(r));
        index += 8;
    }

    if index + 4 <= len {
        // SAFETY: full 4-float unaligned loads stay inside the equally sized blocks.
        let l = unsafe { _mm_loadu_ps(lptr.add(index)) };
        let r = if MODE != 3 || check_right_for_norm {
            // SAFETY: full 4-float unaligned load stays inside `right`.
            unsafe { _mm_loadu_ps(rptr.add(index)) }
        } else {
            l
        };
        if check_right_for_norm {
            let r_sub = _mm_sub_ps(r, r);
            if _mm_movemask_ps(_mm_cmpeq_ps(r_sub, _mm_setzero_ps())) != 0xf {
                return false;
            }
        }
        accum_4!(l, r);
        index += 4;
    }

    let mut pair_out = [0.0; 2];
    // SAFETY: pair_out holds exactly two f64 lanes.
    unsafe {
        _mm_storeu_pd(pair_out.as_mut_ptr(), pair);
    }
    if (MODE == 0 || MODE == 1) && (!pair_out[0].is_finite() || !pair_out[1].is_finite()) {
        return false;
    }
    if (MODE == 0 || MODE == 3) && !left_norm.is_finite() {
        return false;
    }
    if MODE == 2 && !squared.is_finite() {
        return false;
    }
    if check_right_for_norm
        && _mm256_movemask_ps(_mm256_cmp_ps::<_CMP_EQ_OQ>(
            right_nan_acc,
            _mm256_setzero_ps(),
        )) != 0xff
    {
        return false;
    }

    if MODE == 0 || MODE == 1 {
        sums.dot = pair_out[0];
        sums.right = pair_out[1];
    }
    if MODE == 0 || MODE == 3 {
        sums.left = left_norm;
    }
    if MODE == 2 {
        sums.squared = squared;
    }
    let mode = match MODE {
        0 => Mode::Cosine,
        1 => Mode::PreparedCosine,
        2 => Mode::Euclidean,
        _ => Mode::Norm,
    };
    for index in index..len {
        if !scalar_coordinate(left.get(index), right.get(index), mode, sums) {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod avx2_tests {
    use super::super::super::{PreparedVectorQuery, VectorDistance};
    use super::super::{scalar, Input, Mode, Sums};
    use super::{run, run_four};

    fn bits(sums: &Sums) -> [u64; 4] {
        [
            sums.dot.to_bits(),
            sums.left.to_bits(),
            sums.right.to_bits(),
            sums.squared.to_bits(),
        ]
    }

    #[test]
    fn avx2_run_four_matches_scalar_across_dimensions_alignments_and_extremes() {
        if !std::is_x86_feature_detected!("avx2") {
            return;
        }
        let mut dims: Vec<usize> = (0..=65).collect();
        dims.extend([127, 128, 384, 768, 1536, 3275, 3276, 3277, 8193]);
        for dimension in dims {
            let mut left: Vec<f32> = (0..dimension)
                .map(|i| ((i * 173 + 19) as f32).sin())
                .collect();
            let rights: [Vec<f32>; 4] = std::array::from_fn(|lane| {
                (0..dimension)
                    .map(|i| ((i * (37 + lane * 17) + lane * 11 + 3) as f32).cos())
                    .collect()
            });
            if dimension > 0 {
                let extremes = [
                    0.0,
                    -0.0,
                    f32::MAX,
                    -f32::MAX,
                    f32::MIN_POSITIVE,
                    f32::from_bits(1),
                ];
                left[dimension / 2] = extremes[dimension % extremes.len()];
            }
            let offset = dimension % 4;
            let encoded: [Vec<u8>; 4] = std::array::from_fn(|lane| {
                let mut bytes = vec![0x5au8; offset];
                bytes.extend(rights[lane].iter().flat_map(|v| v.to_le_bytes()));
                bytes
            });
            let right_inputs = [
                Input::Encoded(&encoded[0][offset..]),
                Input::Encoded(&encoded[1][offset..]),
                Input::Encoded(&encoded[2][offset..]),
                Input::Encoded(&encoded[3][offset..]),
            ];
            for euclidean in [false, true] {
                let mode = if euclidean {
                    Mode::Euclidean
                } else {
                    Mode::PreparedCosine
                };
                let mut expected: [Sums; 4] = Default::default();
                for lane in 0..4 {
                    // SAFETY: scalar has no ISA requirement and lengths match.
                    let ok = unsafe {
                        scalar(
                            Input::Slice(&left),
                            Input::Slice(&rights[lane]),
                            mode,
                            &mut expected[lane],
                        )
                    };
                    assert!(ok);
                }
                let mut actual: [Sums; 4] = Default::default();
                // SAFETY: AVX2 detected above and all blocks have length `dimension`.
                let ok = unsafe {
                    if euclidean {
                        run_four::<true>(Input::Slice(&left), right_inputs, &mut actual)
                    } else {
                        run_four::<false>(Input::Slice(&left), right_inputs, &mut actual)
                    }
                };
                assert!(ok);
                for lane in 0..4 {
                    assert_eq!(
                        bits(&actual[lane]),
                        bits(&expected[lane]),
                        "dimension={dimension} euclidean={euclidean} lane={lane}"
                    );
                }
            }
            if dimension >= 16 {
                let prepared = PreparedVectorQuery::new(&left).unwrap();
                let wire: [Vec<u8>; 4] = std::array::from_fn(|lane| {
                    let mut bytes = (dimension as u32).to_le_bytes().to_vec();
                    bytes.extend(rights[lane].iter().flat_map(|v| v.to_le_bytes()));
                    bytes
                });
                let batch = [
                    wire[0].as_slice(),
                    wire[1].as_slice(),
                    wire[2].as_slice(),
                    wire[3].as_slice(),
                ];
                for metric in [VectorDistance::Cosine, VectorDistance::Euclidean] {
                    let batched = prepared
                        .distances_to_encoded_with_work(metric, batch, || Ok(()))
                        .unwrap();
                    for lane in 0..4 {
                        let single = prepared
                            .distance_to_encoded_with_work(metric, wire[lane].as_slice(), || Ok(()))
                            .unwrap();
                        assert_eq!(
                            batched[lane].to_bits(),
                            single.to_bits(),
                            "dimension={dimension} metric={metric:?} lane={lane}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn avx2_run_four_and_run_mode_reject_nonfinite_including_zero_pairs() {
        if !std::is_x86_feature_detected!("avx2") {
            return;
        }
        for dimension in [1usize, 4, 7, 8, 12, 15, 16, 20, 25] {
            for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
                for zero in [0.0f32, -0.0, 1.0] {
                    for pos in [0, dimension / 2, dimension - 1] {
                        // Bad value in left, finite (including ±0.0) in right.
                        let mut left = vec![zero; dimension];
                        left[pos] = bad;
                        let rights: [Vec<f32>; 4] = std::array::from_fn(|_| vec![zero; dimension]);
                        let right_inputs = [
                            Input::Slice(&rights[0]),
                            Input::Slice(&rights[1]),
                            Input::Slice(&rights[2]),
                            Input::Slice(&rights[3]),
                        ];
                        for euclidean in [false, true] {
                            let mut sums: [Sums; 4] = Default::default();
                            // SAFETY: AVX2 detected above and lengths match.
                            let ok = unsafe {
                                if euclidean {
                                    run_four::<true>(Input::Slice(&left), right_inputs, &mut sums)
                                } else {
                                    run_four::<false>(Input::Slice(&left), right_inputs, &mut sums)
                                }
                            };
                            assert!(!ok, "left bad={bad} dim={dimension} pos={pos}");
                        }
                        for mode in [
                            Mode::Cosine,
                            Mode::PreparedCosine,
                            Mode::Euclidean,
                            Mode::Norm,
                        ] {
                            let mut sums = Sums::default();
                            // SAFETY: AVX2 detected above and lengths match.
                            let ok = unsafe {
                                run(
                                    Input::Slice(&left),
                                    Input::Slice(&rights[0]),
                                    mode,
                                    &mut sums,
                                )
                            };
                            assert!(
                                !ok,
                                "left bad={bad} mode={} dim={dimension} pos={pos}",
                                mode as u8
                            );
                        }

                        // Bad value in each individual right lane, finite in left.
                        let clean_left = vec![zero; dimension];
                        for bad_lane in 0..4 {
                            let mut lane_rights: [Vec<f32>; 4] =
                                std::array::from_fn(|_| vec![zero; dimension]);
                            lane_rights[bad_lane][pos] = bad;
                            let lane_inputs = [
                                Input::Slice(&lane_rights[0]),
                                Input::Slice(&lane_rights[1]),
                                Input::Slice(&lane_rights[2]),
                                Input::Slice(&lane_rights[3]),
                            ];
                            for euclidean in [false, true] {
                                let mut sums: [Sums; 4] = Default::default();
                                // SAFETY: AVX2 detected above and lengths match.
                                let ok = unsafe {
                                    if euclidean {
                                        run_four::<true>(
                                            Input::Slice(&clean_left),
                                            lane_inputs,
                                            &mut sums,
                                        )
                                    } else {
                                        run_four::<false>(
                                            Input::Slice(&clean_left),
                                            lane_inputs,
                                            &mut sums,
                                        )
                                    }
                                };
                                assert!(
                                    !ok,
                                    "right lane={bad_lane} bad={bad} dim={dimension} pos={pos}"
                                );
                            }
                        }

                        // Bad value in distinct right slice for all single-operand modes (including Norm).
                        let mut bad_right = vec![zero; dimension];
                        bad_right[pos] = bad;
                        for mode in [
                            Mode::Cosine,
                            Mode::PreparedCosine,
                            Mode::Euclidean,
                            Mode::Norm,
                        ] {
                            let mut sums = Sums::default();
                            // SAFETY: AVX2 detected above and lengths match.
                            let ok = unsafe {
                                run(
                                    Input::Slice(&clean_left),
                                    Input::Slice(&bad_right),
                                    mode,
                                    &mut sums,
                                )
                            };
                            assert!(
                                !ok,
                                "right bad={bad} mode={} dim={dimension} pos={pos}",
                                mode as u8
                            );
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod avx2_measurement {
    use super::super::super::{PreparedVectorQuery, VectorDistance};
    use crate::time::Instant;
    use std::hint::black_box;

    fn fixture(row: usize, dimension: usize) -> Vec<f32> {
        (0..dimension)
            .map(|column| {
                let mut state = (row as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                    ^ (column as u64 + 7).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                state ^= state >> 30;
                state = state.wrapping_mul(0x94d0_49bb_1331_11eb);
                ((state >> 40) as f32 / 8_388_608.0) - 1.0
            })
            .collect()
    }

    #[test]
    #[ignore = "manual release AVX2 batched and single distance measurement"]
    fn avx2_exact_distance_measurement() {
        if cfg!(debug_assertions) {
            panic!("use the repository-wide release profile");
        }
        assert!(std::is_x86_feature_detected!("avx2"));
        for dimension in [16usize, 32, 384, 768, 1536] {
            let query = fixture(999, dimension);
            let prepared = PreparedVectorQuery::new(&query).unwrap();
            let encoded_rows = (0..128)
                .map(|row| {
                    let values = fixture(row, dimension);
                    let mut bytes = (dimension as u32).to_le_bytes().to_vec();
                    bytes.extend(values.iter().flat_map(|v| v.to_le_bytes()));
                    bytes
                })
                .collect::<Vec<_>>();
            let iterations = if dimension < 64 { 1024 } else { 64 };
            for metric in [VectorDistance::Cosine, VectorDistance::Euclidean] {
                let run_single = || {
                    let mut checksum = 0u64;
                    for _ in 0..iterations {
                        for row in &encoded_rows {
                            let d = prepared
                                .distance_to_encoded_with_work(metric, black_box(row), || Ok(()))
                                .unwrap();
                            checksum = checksum.wrapping_add(black_box(d.to_bits()));
                        }
                    }
                    checksum
                };
                let run_four = || {
                    let mut checksum = 0u64;
                    for _ in 0..iterations {
                        for chunk in encoded_rows.as_chunks::<4>().0 {
                            let batch = [
                                chunk[0].as_slice(),
                                chunk[1].as_slice(),
                                chunk[2].as_slice(),
                                chunk[3].as_slice(),
                            ];
                            let ds = prepared
                                .distances_to_encoded_with_work(metric, black_box(batch), || Ok(()))
                                .unwrap();
                            for d in ds {
                                checksum = checksum.wrapping_add(black_box(d.to_bits()));
                            }
                        }
                    }
                    checksum
                };
                let expected = run_single();
                assert_eq!(run_four(), expected);
                let mut single_ns = Vec::new();
                let mut four_ns = Vec::new();
                for _ in 0..9 {
                    let s0 = Instant::now();
                    assert_eq!(run_single(), expected);
                    single_ns.push(s0.elapsed().as_nanos());
                    let s1 = Instant::now();
                    assert_eq!(run_four(), expected);
                    four_ns.push(s1.elapsed().as_nanos());
                }
                single_ns.sort_unstable();
                four_ns.sort_unstable();
                let single_med = single_ns[single_ns.len() / 2];
                let four_med = four_ns[four_ns.len() / 2];
                let speedup = single_med as f64 / four_med as f64;
                println!(
                    "AVX2_FOUR dim={dimension:4} metric={:<15} single_ns={single_med:9} four_ns={four_med:9} four_vs_single={speedup:.2}x checksum={expected}",
                    metric.function_name()
                );
            }
        }
    }
}
