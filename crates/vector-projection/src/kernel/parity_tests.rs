// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use crate::model::encoded_vector_bytes;

#[test]
fn packed_codes_match_scalar_bits_for_tails_and_unaligned_inputs() {
    verify_packed_code_parity();
}

pub(super) fn verify_packed_code_parity() {
    let selected = score_function(
        select_kernel(native_simd_preference().unwrap_or(KernelPreference::Scalar)).unwrap(),
    );
    let mut state = 0x83a9_175c_efd2_648bu64;
    for width in [RaBitQBitWidth::One, RaBitQBitWidth::Four] {
        for dimension in (0..=80).chain([384, 385, 768, 769, 1536, 1537]) {
            for offset in 0..8 {
                let mut codes = vec![0u8; offset + encoded_vector_bytes(dimension, width)];
                for byte in &mut codes {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    *byte = state as u8;
                }
                let codes = &codes[offset..];
                let mut query = vec![0.0; dimension + offset];
                for (index, value) in query.iter_mut().enumerate() {
                    let bits = match index % 8 {
                        0 => 0,
                        1 => 0x8000_0000,
                        2 => 1,
                        3 => 0x8000_0001,
                        _ => {
                            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                            // Finite values spanning cancellation and rounding boundaries.
                            (state as u32 & 0x807f_ffff) | (((state >> 32) as u32 % 180 + 20) << 23)
                        }
                    };
                    *value = f32::from_bits(bits);
                }
                let query = &mut query[offset..];
                for pattern in 0..3 {
                    if pattern > 0 {
                        query.fill(if pattern == 1 { -0.0 } else { 1.0 });
                    }
                    assert_eq!(
                        selected(codes, query, width).to_bits(),
                        score_codes(codes, query, width).to_bits(),
                        "width={width:?}, dimension={dimension}, offset={offset}, pattern={pattern}"
                    );
                }
            }
        }
    }
}

#[test]
fn every_code_and_lane_matches_scalar() {
    let score = score_function(
        select_kernel(native_simd_preference().unwrap_or(KernelPreference::Scalar)).unwrap(),
    );
    for width in [RaBitQBitWidth::One, RaBitQBitWidth::Four] {
        let mut codes = vec![0; encoded_vector_bytes(17, width)];
        for lane in 0..17 {
            let mut query = [0.0; 17];
            query[lane] = 1.0;
            for value in 0..(1u8 << width.bits()) {
                codes.fill(0);
                codes[lane / 8] |= (value >> width.refinement_bits()) << (lane % 8);
                for bit in 0..width.refinement_bits() {
                    let position = lane * width.refinement_bits() + bit;
                    codes[3 + position / 8] |= ((value >> bit) & 1) << (position % 8);
                }
                assert_eq!(score(&codes, &query, width), f32::from(value));
            }
        }
    }
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[test]
#[should_panic]
fn avx2_rejects_short_code_slice_before_loading() {
    // The safe function pointer must not permit out-of-bounds SIMD loads.
    super::avx2::score_codes(&[0], &[1.0; 8], RaBitQBitWidth::Four);
}

#[cfg(target_arch = "aarch64")]
#[test]
#[should_panic]
fn neon_rejects_short_code_slice_before_loading() {
    super::neon::score_codes(&[0], &[1.0; 8], RaBitQBitWidth::Four);
}

fn supported_kernels() -> Vec<ScanKernel> {
    let mut kernels = vec![ScanKernel::Scalar];
    if avx2_available() {
        kernels.push(ScanKernel::Avx2);
    }
    if neon_available() {
        kernels.push(ScanKernel::Neon);
    }
    kernels
}

/// Previous `origin/main` left-to-right dimension-order `f32` accumulator.
fn legacy_left_to_right_score_f32(codes: &[u8], query: &[f32], bit_width: RaBitQBitWidth) -> f32 {
    let mut sum = -0.0f32;
    for (dimension, &value) in query.iter().enumerate() {
        sum += value
            * f32::from(crate::codec::code_at(
                codes,
                query.len(),
                dimension,
                bit_width,
            ));
    }
    sum
}

/// High-precision `f64` reference inner product over the same quantized codes.
fn exact_reference_score_f64(codes: &[u8], query: &[f32], bit_width: RaBitQBitWidth) -> f64 {
    let mut sum = 0.0f64;
    for (dimension, &value) in query.iter().enumerate() {
        sum += f64::from(value)
            * f64::from(crate::codec::code_at(
                codes,
                query.len(),
                dimension,
                bit_width,
            ));
    }
    sum
}

fn rank_top_k_f32(scores: &[(usize, f32)], k: usize) -> Vec<usize> {
    let mut ranked = scores.to_vec();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked.into_iter().take(k).map(|(id, _)| id).collect()
}

fn rank_top_k_f64(scores: &[(usize, f64)], k: usize) -> Vec<usize> {
    let mut ranked = scores.to_vec();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked.into_iter().take(k).map(|(id, _)| id).collect()
}

fn next_prng(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    *state
}

fn unit_vector(state: &mut u64, dimension: usize) -> Vec<f32> {
    let mut raw = Vec::with_capacity(dimension);
    let mut sq_norm = 0.0f64;
    for _ in 0..dimension {
        let bits = next_prng(state) >> 40;
        let v = (bits as f64 / ((1u64 << 24) as f64)) * 2.0 - 1.0;
        sq_norm += v * v;
        raw.push(v);
    }
    let inv = sq_norm.sqrt().recip();
    raw.into_iter().map(|v| (v * inv) as f32).collect()
}

/// Explicitly qualifies the numerical disposition between the previous
/// left-to-right `f32` scorer and the new 8-lane tree scorer across all
/// supported kernels on this CPU, reporting within-new-version cross-kernel
/// parity separately from old-vs-new score and top-k ranking differences.
#[test]
fn qualify_old_left_to_right_vs_new_eight_lane_scores_and_topk() {
    use std::collections::BTreeSet;

    let kernels = supported_kernels();
    assert!(!kernels.is_empty());

    // 1. Explicit catastrophic-cancellation witness from PR #2242 review:
    //    one-bit codes all set and query [1.0, 1e-8, -1.0, 1e-8, 0, 0, 0, 0].
    {
        let codes = [0xffu8];
        let query = [1.0f32, 1e-8, -1.0, 1e-8, 0.0, 0.0, 0.0, 0.0];
        let exact = exact_reference_score_f64(&codes, &query, RaBitQBitWidth::One);
        let legacy = legacy_left_to_right_score_f32(&codes, &query, RaBitQBitWidth::One);
        let scalar_new = score_function(ScanKernel::Scalar)(&codes, &query, RaBitQBitWidth::One);
        for &kernel in &kernels {
            let k_score = score_function(kernel)(&codes, &query, RaBitQBitWidth::One);
            assert_eq!(
                k_score.to_bits(),
                scalar_new.to_bits(),
                "within-new-version cross-kernel parity failed on cancellation witness ({kernel:?})"
            );
        }
        assert_eq!(legacy, 1e-8_f32);
        assert_eq!(scalar_new, 0.0_f32);
        assert!((exact - 2e-8_f64).abs() < 1e-14);
        eprintln!(
            "[cancel-witness] kernels={kernels:?} exact_f64={exact:.3e} legacy_l2r={legacy:.3e} new_8lane={scalar_new:.3e} |old-new|={:.3e} |old-f64|={:.3e} |new-f64|={:.3e}",
            (f64::from(legacy) - f64::from(scalar_new)).abs(),
            (f64::from(legacy) - exact).abs(),
            (f64::from(scalar_new) - exact).abs(),
        );
    }

    // 2. High-dimensional cancellation stress across dimensions and bit widths.
    let mut state = 0x243f_6a88_85a3_08d3u64;
    for width in [RaBitQBitWidth::One, RaBitQBitWidth::Four] {
        for dimension in [64usize, 384, 768, 1536] {
            let mut max_old_new = 0.0f64;
            let mut max_old_f64 = 0.0f64;
            let mut max_new_f64 = 0.0f64;
            let mut cross_kernel_bit_diffs = 0usize;
            for _ in 0..32 {
                let mut codes = vec![0u8; encoded_vector_bytes(dimension, width)];
                for b in &mut codes {
                    *b = (next_prng(&mut state) >> 56) as u8;
                }
                // Alternating +/- large values with small residual perturbations trigger cancellation.
                let mut query = vec![0.0f32; dimension];
                for i in (0..dimension).step_by(2) {
                    let mag = 1.0 + ((next_prng(&mut state) % 100) as f32) * 0.01;
                    let eps = ((next_prng(&mut state) % 2001) as f32 - 1000.0) * 1e-8;
                    query[i] = mag;
                    if i + 1 < dimension {
                        query[i + 1] = -mag + eps;
                    }
                }
                let exact = exact_reference_score_f64(&codes, &query, width);
                let legacy = legacy_left_to_right_score_f32(&codes, &query, width);
                let scalar_new = score_function(ScanKernel::Scalar)(&codes, &query, width);
                for &kernel in &kernels {
                    let k_score = score_function(kernel)(&codes, &query, width);
                    if k_score.to_bits() != scalar_new.to_bits() {
                        cross_kernel_bit_diffs += 1;
                    }
                }
                let l1_bound: f64 = (0..dimension)
                    .map(|d| {
                        f64::from(query[d]).abs()
                            * f64::from(crate::codec::code_at(&codes, dimension, d, width))
                    })
                    .sum();
                let old_new = (f64::from(legacy) - f64::from(scalar_new)).abs();
                let old_f64 = (f64::from(legacy) - exact).abs();
                let new_f64 = (f64::from(scalar_new) - exact).abs();
                max_old_new = max_old_new.max(old_new);
                max_old_f64 = max_old_f64.max(old_f64);
                max_new_f64 = max_new_f64.max(new_f64);
                // Theoretical worst-case f32 summation error bound: n * u * ||x||_1.
                let theoretical_bound = (dimension as f64) * f64::from(f32::EPSILON) * l1_bound;
                assert!(
                    new_f64 <= theoretical_bound,
                    "new_f64={new_f64} exceeded bound={theoretical_bound}"
                );
            }
            assert_eq!(cross_kernel_bit_diffs, 0);
            eprintln!(
                "[cancel-stress] width={width:?} dim={dimension:4} cross_kernel_bit_diffs={cross_kernel_bit_diffs} max|old-new|={max_old_new:.3e} max|old-f64|={max_old_f64:.3e} max|new-f64|={max_new_f64:.3e}"
            );
        }
    }

    // 3. Representative normalized embedding top-k differential (512 candidates, k=10 & k=50).
    for width in [RaBitQBitWidth::One, RaBitQBitWidth::Four] {
        for dimension in [128usize, 384, 768, 1536] {
            let num_candidates = 512usize;
            let mut encoded = Vec::with_capacity(num_candidates);
            let mut scratch = crate::rabitq::RaBitQScratch::with_capacity(dimension, width);
            for _ in 0..num_candidates {
                let v = unit_vector(&mut state, dimension);
                let mut packed = Vec::new();
                let enc = crate::rabitq::encode_with_scratch(&v, width, &mut packed, &mut scratch)
                    .unwrap();
                encoded.push((packed, enc));
            }
            let query = unit_vector(&mut state, dimension);
            let query_sum: f32 = query.iter().copied().sum();

            let mut exact_scores = Vec::with_capacity(num_candidates);
            let mut legacy_scores = Vec::with_capacity(num_candidates);
            let mut new_scores = Vec::with_capacity(num_candidates);
            let mut cross_kernel_bit_diffs = 0usize;
            let mut abs_diffs = Vec::with_capacity(num_candidates);
            let mut old_sq_err = 0.0f64;
            let mut new_sq_err = 0.0f64;
            let mut max_old_err = 0.0f64;
            let mut max_new_err = 0.0f64;

            for (id, (packed, enc)) in encoded.iter().enumerate() {
                let raw_exact = exact_reference_score_f64(packed, &query, width);
                let raw_legacy = legacy_left_to_right_score_f32(packed, &query, width);
                let raw_scalar = score_function(ScanKernel::Scalar)(packed, &query, width);
                for &kernel in &kernels {
                    let k_raw = score_function(kernel)(packed, &query, width);
                    if k_raw.to_bits() != raw_scalar.to_bits() {
                        cross_kernel_bit_diffs += 1;
                    }
                }
                let exact = raw_exact * f64::from(enc.reconstruction_scale)
                    + f64::from(query_sum) * f64::from(enc.reconstruction_offset);
                let legacy =
                    raw_legacy * enc.reconstruction_scale + query_sum * enc.reconstruction_offset;
                let new_val =
                    raw_scalar * enc.reconstruction_scale + query_sum * enc.reconstruction_offset;

                exact_scores.push((id, exact));
                legacy_scores.push((id, legacy));
                new_scores.push((id, new_val));

                let old_err = (f64::from(legacy) - exact).abs();
                let new_err = (f64::from(new_val) - exact).abs();
                abs_diffs.push((f64::from(legacy) - f64::from(new_val)).abs());
                old_sq_err += old_err * old_err;
                new_sq_err += new_err * new_err;
                max_old_err = max_old_err.max(old_err);
                max_new_err = max_new_err.max(new_err);
            }
            assert_eq!(cross_kernel_bit_diffs, 0);
            abs_diffs.sort_by(f64::total_cmp);
            let max_diff = *abs_diffs.last().unwrap();
            let p99_diff = abs_diffs[(abs_diffs.len() * 99) / 100];
            let rms_old = (old_sq_err / num_candidates as f64).sqrt();
            let rms_new = (new_sq_err / num_candidates as f64).sqrt();
            assert!(
                max_diff < 1e-4,
                "unexpectedly large old-vs-new score delta {max_diff} (width={width:?}, dim={dimension})"
            );

            for k in [10usize, 50] {
                let top_exact = rank_top_k_f64(&exact_scores, k);
                let top_legacy = rank_top_k_f32(&legacy_scores, k);
                let top_new = rank_top_k_f32(&new_scores, k);
                let exact_set: BTreeSet<usize> = top_exact.iter().copied().collect();
                let legacy_set: BTreeSet<usize> = top_legacy.iter().copied().collect();
                let new_set: BTreeSet<usize> = top_new.iter().copied().collect();
                let old_new_overlap = legacy_set.intersection(&new_set).count();
                let old_vs_exact = legacy_set.intersection(&exact_set).count();
                let new_vs_exact = new_set.intersection(&exact_set).count();
                let exact_order_match = top_legacy == top_new;
                assert!(
                    new_vs_exact >= k - 1,
                    "new top-{k} diverged from exact f64: {new_vs_exact}/{k}"
                );
                eprintln!(
                    "[realistic-topk] width={width:?} dim={dimension:4} k={k:2} cross_kernel_diffs=0 max|old-new|={max_diff:.3e} p99|old-new|={p99_diff:.3e} rms_old_f64={rms_old:.3e} rms_new_f64={rms_new:.3e} max_old_f64={max_old_err:.3e} max_new_f64={max_new_err:.3e} old_new_overlap={old_new_overlap}/{k} exact_order={exact_order_match} old_recall_f64={old_vs_exact}/{k} new_recall_f64={new_vs_exact}/{k}"
                );
            }
        }
    }

    // 4. Adversarial near-tie top-k boundary differential:
    //    64 candidates with identical leading large cancelling terms and tiny
    //    O(1e-8..1e-7) perturbations across lanes so f32 reassociation can
    //    genuinely reorder boundary ties between legacy and new.
    for width in [RaBitQBitWidth::One, RaBitQBitWidth::Four] {
        let dimension = 384usize;
        let k = 10usize;
        let mut query = vec![0.0f32; dimension];
        for i in (0..dimension).step_by(8) {
            query[i] = 1.0;
            query[i + 1] = 1e-7;
            query[i + 2] = -1.0;
            query[i + 3] = 1e-7;
            query[i + 4] = 0.5;
            query[i + 5] = 2e-7;
            query[i + 6] = -0.5;
            query[i + 7] = -1e-7;
        }
        let mut candidates = Vec::new();
        for c in 0..64usize {
            let mut codes = vec![0xffu8; encoded_vector_bytes(dimension, width)];
            // Flip distinct low-contribution bits per candidate to create tightly spaced near-ties.
            let target_dim = (c % 48) * 8 + 1;
            codes[target_dim / 8] ^= 1u8 << (target_dim % 8);
            if c >= 32 {
                let target_dim2 = ((c - 32) % 48) * 8 + 3;
                codes[target_dim2 / 8] ^= 1u8 << (target_dim2 % 8);
            }
            candidates.push(codes);
        }
        let mut exact_scores = Vec::with_capacity(candidates.len());
        let mut legacy_scores = Vec::with_capacity(candidates.len());
        let mut new_scores = Vec::with_capacity(candidates.len());
        let mut cross_kernel_bit_diffs = 0usize;
        let mut max_old_new = 0.0f64;
        for (id, codes) in candidates.iter().enumerate() {
            let exact = exact_reference_score_f64(codes, &query, width);
            let legacy = legacy_left_to_right_score_f32(codes, &query, width);
            let scalar_new = score_function(ScanKernel::Scalar)(codes, &query, width);
            for &kernel in &kernels {
                let k_val = score_function(kernel)(codes, &query, width);
                if k_val.to_bits() != scalar_new.to_bits() {
                    cross_kernel_bit_diffs += 1;
                }
            }
            max_old_new = max_old_new.max((f64::from(legacy) - f64::from(scalar_new)).abs());
            exact_scores.push((id, exact));
            legacy_scores.push((id, legacy));
            new_scores.push((id, scalar_new));
        }
        assert_eq!(cross_kernel_bit_diffs, 0);

        let top_exact = rank_top_k_f64(&exact_scores, k);
        let top_legacy = rank_top_k_f32(&legacy_scores, k);
        let top_new = rank_top_k_f32(&new_scores, k);
        let kth_exact = exact_scores[top_exact[k - 1]].1;
        // Every candidate admitted to new top-k must be within the bounded f32
        // reassociation band of the exact f64 k-th threshold.
        for &id in &top_new {
            let gap = (kth_exact - exact_scores[id].1).max(0.0);
            assert!(
                gap <= max_old_new.max(1e-4),
                "near-tie boundary candidate gap {gap} exceeded reassociation band"
            );
        }
        let legacy_set: BTreeSet<usize> = top_legacy.iter().copied().collect();
        let new_set: BTreeSet<usize> = top_new.iter().copied().collect();
        let overlap = legacy_set.intersection(&new_set).count();
        eprintln!(
            "[near-tie-topk] width={width:?} dim={dimension} k={k} cross_kernel_diffs=0 max|old-new|={max_old_new:.3e} old_new_overlap={overlap}/{k} exact_order={}",
            top_legacy == top_new
        );
    }

    // 5. Explicit order/membership-flip near-tie case built directly from the
    //    reviewer's cancellation witness: candidate 0 has code [0xff] (exact 2e-8,
    //    legacy 1e-8, new 0.0), while candidates 1..=3 have tiny positive scores
    //    5e-9 (exact=legacy=new=5e-9). For k=1, legacy picks candidate 0 while new
    //    picks candidate 1; all supported kernels agree bit-for-bit within the new
    //    contract, and the exact f64 gap is bounded by 2e-8.
    {
        let query = [1.0f32, 1e-8, -1.0, 1e-8, 0.0, 0.0, 0.0, 0.0];
        let query_alt = [0.0f32, 0.5e-8, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        // Build a 16-dim query combining the cancellation block (dims 0..8) with a
        // clean positive tie-breaker block (dims 8..16).
        let mut combined_query = Vec::with_capacity(16);
        combined_query.extend_from_slice(&query);
        combined_query.extend_from_slice(&query_alt);
        // Candidate 0: active only in dims 0..8 -> exact=2e-8, legacy=1e-8, new=0.0.
        // Candidate 1: active only in dim 9 -> exact=5e-9, legacy=5e-9, new=5e-9.
        let candidates = [[0xffu8, 0x00u8], [0x00u8, 0x02u8]];
        let mut exact_scores = Vec::new();
        let mut legacy_scores = Vec::new();
        let mut new_scores = Vec::new();
        for (id, codes) in candidates.iter().enumerate() {
            let exact = exact_reference_score_f64(codes, &combined_query, RaBitQBitWidth::One);
            let legacy =
                legacy_left_to_right_score_f32(codes, &combined_query, RaBitQBitWidth::One);
            let scalar_new =
                score_function(ScanKernel::Scalar)(codes, &combined_query, RaBitQBitWidth::One);
            for &kernel in &kernels {
                let k_val = score_function(kernel)(codes, &combined_query, RaBitQBitWidth::One);
                assert_eq!(k_val.to_bits(), scalar_new.to_bits());
            }
            exact_scores.push((id, exact));
            legacy_scores.push((id, legacy));
            new_scores.push((id, scalar_new));
        }
        let top1_legacy = rank_top_k_f32(&legacy_scores, 1);
        let top1_new = rank_top_k_f32(&new_scores, 1);
        assert_eq!(top1_legacy, vec![0]);
        assert_eq!(top1_new, vec![1]);
        let exact_gap = (exact_scores[0].1 - exact_scores[1].1).abs();
        assert!(exact_gap <= 2e-8);
        eprintln!(
            "[near-tie-flip] kernels={kernels:?} cross_kernel_diffs=0 top1_legacy={top1_legacy:?} top1_new={top1_new:?} exact_gap={exact_gap:.3e}"
        );
    }
}
