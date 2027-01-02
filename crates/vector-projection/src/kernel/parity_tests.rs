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

/// Canonical fixed 8-lane `f32` accumulator matching Scalar, AVX2, and NEON.
fn fixed_8_lane_score_f32(codes: &[u8], query: &[f32], bit_width: RaBitQBitWidth) -> f32 {
    let mut lanes = [-0.0f32; 8];
    let (chunks, tail) = query.as_chunks::<8>();
    for (block, chunk) in chunks.iter().enumerate() {
        for (lane, &value) in chunk.iter().enumerate() {
            let dimension = block * 8 + lane;
            lanes[lane] += value
                * f32::from(crate::codec::code_at(
                    codes,
                    query.len(),
                    dimension,
                    bit_width,
                ));
        }
    }
    let s0 = lanes[0] + lanes[4];
    let s1 = lanes[1] + lanes[5];
    let s2 = lanes[2] + lanes[6];
    let s3 = lanes[3] + lanes[7];
    let mut sum = (s0 + s2) + (s1 + s3);
    for (offset, &value) in tail.iter().enumerate() {
        let dimension = query.len() - tail.len() + offset;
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

/// Regression verifying that every supported RaBitQ kernel (`Scalar`, `Avx2`,
/// `Neon`) produces bit-identical scores and identical top-k candidate
/// ordering/membership under fixed 8-lane accumulation across cancellation
/// witnesses, high-dimensional cancellation stress, normalized embeddings, and
/// adversarial near-tie boundaries.
#[test]
fn fixed_8_lane_score_and_topk_determinism() {
    let kernels = supported_kernels();
    assert!(!kernels.is_empty());

    // 1. Explicit catastrophic-cancellation witness from PR #2242 review:
    //    one-bit codes all set and query [1.0, 1e-8, -1.0, 1e-8, 0, 0, 0, 0].
    //    Fixed 8-lane accumulation isolates each lane before reduction and
    //    recovers the exact f64 result (2e-8).
    {
        let codes = [0xffu8];
        let query = [1.0f32, 1e-8, -1.0, 1e-8, 0.0, 0.0, 0.0, 0.0];
        let exact = exact_reference_score_f64(&codes, &query, RaBitQBitWidth::One);
        let reference = fixed_8_lane_score_f32(&codes, &query, RaBitQBitWidth::One);
        assert_eq!(reference, 2e-8_f32);
        assert!((exact - 2e-8_f64).abs() < 1e-14);
        for &kernel in &kernels {
            let k_score = score_function(kernel)(&codes, &query, RaBitQBitWidth::One);
            assert_eq!(
                k_score.to_bits(),
                reference.to_bits(),
                "kernel {kernel:?} diverged from fixed 8-lane score on cancellation witness"
            );
        }
    }

    // 2. High-dimensional cancellation stress across dimensions and bit widths.
    let mut state = 0x243f_6a88_85a3_08d3u64;
    for width in [RaBitQBitWidth::One, RaBitQBitWidth::Four] {
        for dimension in [64usize, 384, 768, 1536] {
            for _ in 0..32 {
                let mut codes = vec![0u8; encoded_vector_bytes(dimension, width)];
                for b in &mut codes {
                    *b = (next_prng(&mut state) >> 56) as u8;
                }
                let mut query = vec![0.0f32; dimension];
                for i in (0..dimension).step_by(2) {
                    let mag = 1.0 + ((next_prng(&mut state) % 100) as f32) * 0.01;
                    let eps = ((next_prng(&mut state) % 2001) as f32 - 1000.0) * 1e-8;
                    query[i] = mag;
                    if i + 1 < dimension {
                        query[i + 1] = -mag + eps;
                    }
                }
                let reference = fixed_8_lane_score_f32(&codes, &query, width);
                for &kernel in &kernels {
                    let k_score = score_function(kernel)(&codes, &query, width);
                    assert_eq!(
                        k_score.to_bits(),
                        reference.to_bits(),
                        "kernel {kernel:?} diverged on cancellation stress (width={width:?}, dim={dimension})"
                    );
                }
            }
        }
    }

    // 3. Representative normalized embedding top-k determinism (512 candidates, k=10 & k=50).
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

            let mut ref_scores = Vec::with_capacity(num_candidates);
            let mut per_kernel_scores: Vec<Vec<(usize, f32)>> = kernels
                .iter()
                .map(|_| Vec::with_capacity(num_candidates))
                .collect();

            for (id, (packed, enc)) in encoded.iter().enumerate() {
                let raw_ref = fixed_8_lane_score_f32(packed, &query, width);
                let reference =
                    raw_ref * enc.reconstruction_scale + query_sum * enc.reconstruction_offset;
                ref_scores.push((id, reference));
                for (k_idx, &kernel) in kernels.iter().enumerate() {
                    let k_raw = score_function(kernel)(packed, &query, width);
                    assert_eq!(
                        k_raw.to_bits(),
                        raw_ref.to_bits(),
                        "kernel {kernel:?} diverged on normalized embeddings (width={width:?}, dim={dimension})"
                    );
                    let k_val =
                        k_raw * enc.reconstruction_scale + query_sum * enc.reconstruction_offset;
                    per_kernel_scores[k_idx].push((id, k_val));
                }
            }

            for k in [10usize, 50] {
                let top_ref = rank_top_k_f32(&ref_scores, k);
                for (k_idx, &kernel) in kernels.iter().enumerate() {
                    assert_eq!(
                        rank_top_k_f32(&per_kernel_scores[k_idx], k),
                        top_ref,
                        "kernel {kernel:?} changed top-{k} order/membership (width={width:?}, dim={dimension})"
                    );
                }
            }
        }
    }

    // 4. Adversarial near-tie top-k boundary determinism.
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
            let target_dim = (c % 48) * 8 + 1;
            codes[target_dim / 8] ^= 1u8 << (target_dim % 8);
            if c >= 32 {
                let target_dim2 = ((c - 32) % 48) * 8 + 3;
                codes[target_dim2 / 8] ^= 1u8 << (target_dim2 % 8);
            }
            candidates.push(codes);
        }
        let mut ref_scores = Vec::with_capacity(candidates.len());
        let mut per_kernel_scores: Vec<Vec<(usize, f32)>> = kernels
            .iter()
            .map(|_| Vec::with_capacity(candidates.len()))
            .collect();
        for (id, codes) in candidates.iter().enumerate() {
            let reference = fixed_8_lane_score_f32(codes, &query, width);
            ref_scores.push((id, reference));
            for (k_idx, &kernel) in kernels.iter().enumerate() {
                let k_val = score_function(kernel)(codes, &query, width);
                assert_eq!(k_val.to_bits(), reference.to_bits());
                per_kernel_scores[k_idx].push((id, k_val));
            }
        }
        let top_ref = rank_top_k_f32(&ref_scores, k);
        for (k_idx, &kernel) in kernels.iter().enumerate() {
            assert_eq!(
                rank_top_k_f32(&per_kernel_scores[k_idx], k),
                top_ref,
                "kernel {kernel:?} changed adversarial near-tie top-{k} (width={width:?})"
            );
        }
    }

    // 5. Cancellation top-1 boundary regression from PR #2242 review:
    //    candidate 0 ([0xff, 0x00]) scores 2e-8 under fixed 8-lane f32
    //    and remains top-1 ahead of candidate 1 ([0x00, 0x02], score 5e-9)
    //    on every supported kernel.
    {
        let query = [1.0f32, 1e-8, -1.0, 1e-8, 0.0, 0.0, 0.0, 0.0];
        let query_alt = [0.0f32, 0.5e-8, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let mut combined_query = Vec::with_capacity(16);
        combined_query.extend_from_slice(&query);
        combined_query.extend_from_slice(&query_alt);
        let candidates = [[0xffu8, 0x00u8], [0x00u8, 0x02u8]];
        let mut ref_scores = Vec::new();
        let mut per_kernel_scores: Vec<Vec<(usize, f32)>> =
            kernels.iter().map(|_| Vec::new()).collect();
        for (id, codes) in candidates.iter().enumerate() {
            let reference = fixed_8_lane_score_f32(codes, &combined_query, RaBitQBitWidth::One);
            ref_scores.push((id, reference));
            for (k_idx, &kernel) in kernels.iter().enumerate() {
                let k_val = score_function(kernel)(codes, &combined_query, RaBitQBitWidth::One);
                assert_eq!(k_val.to_bits(), reference.to_bits());
                per_kernel_scores[k_idx].push((id, k_val));
            }
        }
        let top1_ref = rank_top_k_f32(&ref_scores, 1);
        assert_eq!(top1_ref, vec![0]);
        for (k_idx, &kernel) in kernels.iter().enumerate() {
            assert_eq!(
                rank_top_k_f32(&per_kernel_scores[k_idx], 1),
                top1_ref,
                "kernel {kernel:?} changed cancellation top-1 membership"
            );
        }
    }
}
