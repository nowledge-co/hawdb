// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Projection-owned score scales. Ranking stays positive until pagination.

use crate::{HawDBError, Result, SearchIndex};
use hawdb_core::{VectorDistance, VectorIndexDescriptor};
use serde::{Deserialize, Serialize};

/// Immutable vector scoring policy for an ordinary search projection.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchVectorScoring {
    /// Positive cosine for ordinary projections; a schema binding owns its metric.
    #[default]
    ProjectionMetric,
    /// Squared L2 over Float32 vectors, exposed as `max(0, 1 - distance / 2)`.
    /// Candidate selection precedes clipping, including zero-score neighbors.
    /// No normalization is applied. Supported by exact search, DiskANN and RaBitQ.
    LinearSquaredL2,
}

impl SearchVectorScoring {
    pub(crate) fn is_default(&self) -> bool {
        *self == Self::ProjectionMetric
    }

    pub(crate) fn metric(self, binding: Option<&VectorIndexDescriptor>) -> VectorDistance {
        match self {
            Self::ProjectionMetric => binding.map_or(VectorDistance::Cosine, |d| d.distance()),
            Self::LinearSquaredL2 => VectorDistance::Euclidean,
        }
    }

    pub(crate) fn validate(self, bound: bool) -> Result<()> {
        if self == Self::LinearSquaredL2 && bound {
            return Err(HawDBError::Semantic(
                "linear squared-L2 scoring requires an ordinary unbound projection".into(),
            ));
        }
        Ok(())
    }

    /// Recover the Float32 squared distance from its positive ranking key for
    /// [`Self::LinearSquaredL2`]. Returns `None` for default scoring or
    /// non-positive ranking keys.
    pub(crate) fn decoded_squared_distance(self, ranking_score: f64) -> Option<f64> {
        if self.is_default() || !ranking_score.is_finite() || ranking_score <= 0.0 {
            return None;
        }
        let distance_bits = (1_u32 << 31) - (ranking_score * f64::from(1_u32 << 31)) as u32;
        Some(f64::from(f32::from_bits(distance_bits)))
    }

    /// Recover the Float32 squared distance from its positive ranking key.
    /// The key is never the public score: clipping it earlier loses Top-K order.
    pub(crate) fn exposed(self, ranking_score: f64) -> f64 {
        let Some(squared_distance) = self.decoded_squared_distance(ranking_score) else {
            return ranking_score;
        };
        (1.0 - squared_distance / 2.0).max(0.0)
    }

    pub(crate) fn ranking_score(self, left: &[f32], right: &[f32]) -> Option<f64> {
        if left.len() != right.len() || left.is_empty() {
            return None;
        }
        let distance = squared_l2_f32_16_lane(left, right)?;
        // Positive Float32 bit patterns have the same order as their values.
        // Encode a lossless, positive, higher-is-better key in [0, 1]. This
        // retains overflowed distances and every distance beyond the score floor
        // without introducing zero ties or rounding during score conversion.
        Some(f64::from((1_u32 << 31) - distance.to_bits()) / f64::from(1_u32 << 31))
    }
}

/// Computes Float32 squared L2 across 16 fixed lanes with inline finite checks.
/// Uses explicit multiply+add (never FMA) so SIMD paths produce bit-identical
/// Float32 bit patterns to the portable 16-lane scalar reduction.
#[inline]
fn squared_l2_f32_16_lane(left: &[f32], right: &[f32]) -> Option<f32> {
    #[cfg(all(target_arch = "x86_64", target_endian = "little"))]
    if left.len() >= 16 && (cfg!(target_feature = "avx2") || std::is_x86_feature_detected!("avx2"))
    {
        // SAFETY: AVX2 support was verified above, and `left.len() == right.len() >= 16`.
        return unsafe { squared_l2_f32_16_lane_avx2(left, right) };
    }
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    if left.len() >= 16
        && (cfg!(target_feature = "neon") || std::arch::is_aarch64_feature_detected!("neon"))
    {
        // SAFETY: NEON support was verified above, and `left.len() == right.len() >= 16`.
        return unsafe { squared_l2_f32_16_lane_neon(left, right) };
    }
    squared_l2_f32_16_lane_scalar(left, right)
}

fn squared_l2_f32_16_lane_scalar(left: &[f32], right: &[f32]) -> Option<f32> {
    // Fixed Float32 lanes keep the portable accumulation stable. Different
    // legacy SIMD reductions may differ by a few ulps; do not normalize.
    if left.iter().chain(right).any(|value| !value.is_finite()) {
        return None;
    }
    let mut lanes = [0.0_f32; 16];
    let (left_chunks, left_tail) = left.as_chunks::<16>();
    let (right_chunks, right_tail) = right.as_chunks::<16>();
    let tail = left_tail
        .iter()
        .zip(right_tail)
        .map(|(left, right)| {
            let difference = left - right;
            difference * difference
        })
        .sum::<f32>();
    for (left, right) in left_chunks.iter().zip(right_chunks) {
        for lane in 0..16 {
            let difference = left[lane] - right[lane];
            lanes[lane] += difference * difference;
        }
    }
    Some(tail + lanes.iter().sum::<f32>())
}

#[cfg(all(target_arch = "x86_64", target_endian = "little"))]
#[target_feature(enable = "avx2")]
unsafe fn squared_l2_f32_16_lane_avx2(left: &[f32], right: &[f32]) -> Option<f32> {
    use std::arch::x86_64::*;

    let (left_chunks, left_tail) = left.as_chunks::<16>();
    let (right_chunks, right_tail) = right.as_chunks::<16>();
    let mut tail = 0.0_f32;
    for (&l, &r) in left_tail.iter().zip(right_tail) {
        if !l.is_finite() || !r.is_finite() {
            return None;
        }
        let diff = l - r;
        tail += diff * diff;
    }

    let exp_mask = _mm256_set1_epi32(0x7f80_0000_u32 as i32);
    let mut acc0 = _mm256_setzero_ps();
    let mut acc1 = _mm256_setzero_ps();
    let mut non_finite = _mm256_setzero_si256();
    for (l_chunk, r_chunk) in left_chunks.iter().zip(right_chunks) {
        // SAFETY: Each chunk has length 16.
        unsafe {
            let l0 = _mm256_loadu_ps(l_chunk.as_ptr());
            let r0 = _mm256_loadu_ps(r_chunk.as_ptr());
            let l1 = _mm256_loadu_ps(l_chunk.as_ptr().add(8));
            let r1 = _mm256_loadu_ps(r_chunk.as_ptr().add(8));

            let nf_l0 = _mm256_cmpeq_epi32(
                _mm256_and_si256(_mm256_castps_si256(l0), exp_mask),
                exp_mask,
            );
            let nf_r0 = _mm256_cmpeq_epi32(
                _mm256_and_si256(_mm256_castps_si256(r0), exp_mask),
                exp_mask,
            );
            let nf_l1 = _mm256_cmpeq_epi32(
                _mm256_and_si256(_mm256_castps_si256(l1), exp_mask),
                exp_mask,
            );
            let nf_r1 = _mm256_cmpeq_epi32(
                _mm256_and_si256(_mm256_castps_si256(r1), exp_mask),
                exp_mask,
            );
            non_finite = _mm256_or_si256(
                non_finite,
                _mm256_or_si256(_mm256_or_si256(nf_l0, nf_r0), _mm256_or_si256(nf_l1, nf_r1)),
            );

            let d0 = _mm256_sub_ps(l0, r0);
            let d1 = _mm256_sub_ps(l1, r1);
            acc0 = _mm256_add_ps(acc0, _mm256_mul_ps(d0, d0));
            acc1 = _mm256_add_ps(acc1, _mm256_mul_ps(d1, d1));
        }
    }
    if _mm256_movemask_ps(_mm256_castsi256_ps(non_finite)) != 0 {
        return None;
    }
    let mut lanes = [0.0_f32; 16];
    // SAFETY: `lanes` holds 16 f32 elements.
    unsafe {
        _mm256_storeu_ps(lanes.as_mut_ptr(), acc0);
        _mm256_storeu_ps(lanes.as_mut_ptr().add(8), acc1);
    }
    Some(tail + lanes.iter().sum::<f32>())
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
unsafe fn squared_l2_f32_16_lane_neon(left: &[f32], right: &[f32]) -> Option<f32> {
    use std::arch::aarch64::*;

    let (left_chunks, left_tail) = left.as_chunks::<16>();
    let (right_chunks, right_tail) = right.as_chunks::<16>();
    let mut tail = 0.0_f32;
    for (&l, &r) in left_tail.iter().zip(right_tail) {
        if !l.is_finite() || !r.is_finite() {
            return None;
        }
        let diff = l - r;
        tail += diff * diff;
    }

    let exp_mask = vdupq_n_u32(0x7f80_0000);
    let mut acc0 = vdupq_n_f32(0.0);
    let mut acc1 = vdupq_n_f32(0.0);
    let mut acc2 = vdupq_n_f32(0.0);
    let mut acc3 = vdupq_n_f32(0.0);
    let mut non_finite = vdupq_n_u32(0);

    for (l_chunk, r_chunk) in left_chunks.iter().zip(right_chunks) {
        // SAFETY: Each chunk has length 16.
        unsafe {
            let l0 = vld1q_f32(l_chunk.as_ptr());
            let r0 = vld1q_f32(r_chunk.as_ptr());
            let l1 = vld1q_f32(l_chunk.as_ptr().add(4));
            let r1 = vld1q_f32(r_chunk.as_ptr().add(4));
            let l2 = vld1q_f32(l_chunk.as_ptr().add(8));
            let r2 = vld1q_f32(r_chunk.as_ptr().add(8));
            let l3 = vld1q_f32(l_chunk.as_ptr().add(12));
            let r3 = vld1q_f32(r_chunk.as_ptr().add(12));

            let nf0 = vorrq_u32(
                vceqq_u32(vandq_u32(vreinterpretq_u32_f32(l0), exp_mask), exp_mask),
                vceqq_u32(vandq_u32(vreinterpretq_u32_f32(r0), exp_mask), exp_mask),
            );
            let nf1 = vorrq_u32(
                vceqq_u32(vandq_u32(vreinterpretq_u32_f32(l1), exp_mask), exp_mask),
                vceqq_u32(vandq_u32(vreinterpretq_u32_f32(r1), exp_mask), exp_mask),
            );
            let nf2 = vorrq_u32(
                vceqq_u32(vandq_u32(vreinterpretq_u32_f32(l2), exp_mask), exp_mask),
                vceqq_u32(vandq_u32(vreinterpretq_u32_f32(r2), exp_mask), exp_mask),
            );
            let nf3 = vorrq_u32(
                vceqq_u32(vandq_u32(vreinterpretq_u32_f32(l3), exp_mask), exp_mask),
                vceqq_u32(vandq_u32(vreinterpretq_u32_f32(r3), exp_mask), exp_mask),
            );
            non_finite = vorrq_u32(
                non_finite,
                vorrq_u32(vorrq_u32(nf0, nf1), vorrq_u32(nf2, nf3)),
            );

            let d0 = vsubq_f32(l0, r0);
            let d1 = vsubq_f32(l1, r1);
            let d2 = vsubq_f32(l2, r2);
            let d3 = vsubq_f32(l3, r3);
            acc0 = vaddq_f32(acc0, vmulq_f32(d0, d0));
            acc1 = vaddq_f32(acc1, vmulq_f32(d1, d1));
            acc2 = vaddq_f32(acc2, vmulq_f32(d2, d2));
            acc3 = vaddq_f32(acc3, vmulq_f32(d3, d3));
        }
    }
    if vmaxvq_u32(non_finite) != 0 {
        return None;
    }
    let mut lanes = [0.0_f32; 16];
    // SAFETY: `lanes` holds 16 f32 elements.
    unsafe {
        vst1q_f32(lanes.as_mut_ptr(), acc0);
        vst1q_f32(lanes.as_mut_ptr().add(4), acc1);
        vst1q_f32(lanes.as_mut_ptr().add(8), acc2);
        vst1q_f32(lanes.as_mut_ptr().add(12), acc3);
    }
    Some(tail + lanes.iter().sum::<f32>())
}

impl SearchIndex {
    /// Select scoring on an empty, unregistered ordinary projection builder.
    /// Existing projections require a full replacement to change this policy.
    pub fn set_vector_scoring(&mut self, scoring: SearchVectorScoring) -> Result<()> {
        self.require_unregistered_publication()?;
        if !self.documents.is_empty() || self.vector_document_summary.is_some() {
            return Err(HawDBError::Semantic(
                "vector scoring must be selected before inserting documents".into(),
            ));
        }
        scoring.validate(self.vector_index_descriptor.is_some())?;
        #[cfg(feature = "vector-search")]
        self.resident_diskann.reset();
        self.vector_scoring = scoring;
        self.documents.bump_state_id();
        Ok(())
    }

    pub fn vector_scoring(&self) -> SearchVectorScoring {
        self.vector_scoring
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn squared_distance_keeps_float32_rounding_tail_and_overflow() {
        let scoring = SearchVectorScoring::LinearSquaredL2;
        // Exact powers of two have no reduction-order ambiguity. Include every
        // lane and a tail; no normalization or cosine score can satisfy this.
        for dimension in [1, 16, 17, 1536, 1537] {
            let query = vec![1.0; dimension];
            let embedding = vec![1.0 + 1.0 / 64.0; dimension];
            let key = scoring.ranking_score(&query, &embedding).unwrap();
            assert_eq!(scoring.exposed(key), 1.0 - dimension as f64 / 8192.0);
        }
        let overflow = scoring.ranking_score(&[f32::MAX], &[-f32::MAX]).unwrap();
        let far = scoring.ranking_score(&[0.0], &[10.0]).unwrap();
        assert!(overflow > 0.0 && overflow < far);
        assert_eq!(scoring.exposed(overflow), 0.0);
        assert_eq!(scoring.ranking_score(&[f32::NAN], &[1.0]), None);
        assert_eq!(scoring.ranking_score(&[1.0], &[f32::INFINITY]), None);
        assert_eq!(scoring.ranking_score(&[], &[]), None);
        assert_eq!(scoring.ranking_score(&[1.0], &[1.0, 2.0]), None);
    }

    #[test]
    fn squared_l2_simd_matches_scalar_bits_across_lengths_and_edge_cases() {
        for dim in (1..=69).chain([127, 128, 129, 768, 1536, 1537]) {
            let left: Vec<f32> = (0..dim)
                .map(|i| ((i as f32) * 0.137 - 4.25) * if i % 2 == 0 { 1.0 } else { -1.0 })
                .collect();
            let right: Vec<f32> = (0..dim)
                .map(|i| ((i as f32) * 0.083 + 1.5) * if i % 3 == 0 { -1.0 } else { 1.0 })
                .collect();
            let actual = squared_l2_f32_16_lane(&left, &right).unwrap();
            let expected = squared_l2_f32_16_lane_scalar(&left, &right).unwrap();
            assert_eq!(
                actual.to_bits(),
                expected.to_bits(),
                "bit mismatch at dim={dim}: {actual} vs {expected}"
            );
        }

        // Non-finite values at every position (start, middle, end, tail) must return None.
        for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            for pos in [0usize, 7, 8, 15, 16, 31, 32, 34] {
                let mut left = vec![1.0_f32; 35];
                let mut right = vec![2.0_f32; 35];
                left[pos] = bad;
                assert_eq!(squared_l2_f32_16_lane(&left, &right), None);
                left[pos] = 1.0;
                right[pos] = bad;
                assert_eq!(squared_l2_f32_16_lane(&left, &right), None);
            }
        }
    }
}
