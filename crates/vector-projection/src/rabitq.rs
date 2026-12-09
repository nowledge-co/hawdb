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

use crate::error::{ProjectionError, Result};
use crate::model::{encoded_vector_bytes, RaBitQBitWidth};
use std::cmp::Ordering;
use std::collections::binary_heap::PeekMut;
use std::collections::BinaryHeap;

const RESCALE_EPSILON: f64 = 1e-5;
const RESCALE_ENUMERATION_SLACK: usize = 10;
const TIGHT_START: [f64; 9] = [0.0, 0.15, 0.20, 0.52, 0.59, 0.71, 0.75, 0.77, 0.81];

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct RaBitQEncoding {
    pub reconstruction_scale: f32,
    pub reconstruction_offset: f32,
}

#[derive(Debug, Default)]
pub(crate) struct RaBitQScratch {
    absolute: Vec<f64>,
    codes: Vec<usize>,
    pending: BinaryHeap<RescaleEvent>,
}

impl RaBitQScratch {
    pub(crate) fn with_capacity(dimension: usize, bit_width: RaBitQBitWidth) -> Self {
        let has_refinement = bit_width.refinement_bits() > 0;
        Self {
            absolute: Vec::with_capacity(dimension),
            codes: if has_refinement {
                Vec::with_capacity(dimension)
            } else {
                Vec::new()
            },
            pending: if has_refinement {
                BinaryHeap::with_capacity(dimension)
            } else {
                BinaryHeap::new()
            },
        }
    }
}

/// Encodes one transformed unit vector in Faiss's scalar RaBitQ code layout:
/// one LSB-first sign plane followed by an optional LSB-first refinement
/// plane. The HawDB artifact stores calibration factors separately from
/// these code planes.
///
/// The reference algorithm chooses the per-vector rescaling factor that
/// maximizes the alignment between the vector and its offset-binary code. The
/// returned inverse-alignment calibration is used only for approximate candidate
/// scoring; raw embeddings remain the final ranking source.
#[cfg(test)]
pub(crate) fn encode(
    transformed: &[f32],
    bit_width: RaBitQBitWidth,
    packed: &mut Vec<u8>,
) -> Result<RaBitQEncoding> {
    let mut scratch = RaBitQScratch::with_capacity(transformed.len(), bit_width);
    encode_with_scratch(transformed, bit_width, packed, &mut scratch)
}

pub(crate) fn encode_with_scratch(
    transformed: &[f32],
    bit_width: RaBitQBitWidth,
    packed: &mut Vec<u8>,
    scratch: &mut RaBitQScratch,
) -> Result<RaBitQEncoding> {
    if transformed.is_empty() || !transformed.iter().all(|value| value.is_finite()) {
        return Err(ProjectionError::InvalidVector(
            "RaBitQ requires a non-empty finite transformed vector".to_string(),
        ));
    }

    let refinement_bits = bit_width.refinement_bits();
    let sign_code_bytes = bit_width.sign_code_bytes(transformed.len());
    packed.clear();
    packed.resize(encoded_vector_bytes(transformed.len(), bit_width), 0);
    let squared_norm = transformed
        .iter()
        .map(|value| f64::from(*value) * f64::from(*value))
        .sum::<f64>();
    if squared_norm <= f64::EPSILON {
        return Ok(RaBitQEncoding {
            reconstruction_scale: 0.0,
            reconstruction_offset: 0.0,
        });
    }
    let inv_norm = squared_norm.sqrt().recip();
    scratch.absolute.clear();
    scratch.absolute.extend(
        transformed
            .iter()
            .map(|value| f64::from(value.abs()) * inv_norm),
    );
    let rescale = if refinement_bits == 0 {
        0.0
    } else {
        best_rescale_factor(
            &scratch.absolute,
            refinement_bits,
            &mut scratch.codes,
            &mut scratch.pending,
        )?
    };
    let refinement_limit = (1usize << refinement_bits) - 1;
    let center = -((1usize << refinement_bits) as f32 - 0.5);
    let mut code_squared_norm = 0.0f64;
    let mut alignment = 0.0f64;
    for (dimension, (&value, &absolute)) in transformed.iter().zip(&scratch.absolute).enumerate() {
        let refinement = if refinement_bits == 0 {
            0
        } else {
            ((rescale * absolute) + RESCALE_EPSILON)
                .floor()
                .clamp(0.0, refinement_limit as f64) as u8
        };
        let refinement = if value < 0.0 {
            (!refinement) & refinement_limit as u8
        } else {
            refinement
        };
        let code = refinement | if value > 0.0 { 1 << refinement_bits } else { 0 };
        if value > 0.0 {
            set_bit(&mut packed[..sign_code_bytes], dimension);
        }
        if refinement_bits > 0 {
            set_refinement_code(
                &mut packed[sign_code_bytes..],
                dimension,
                refinement_bits,
                refinement,
            );
        }
        let centered = f64::from(code) + f64::from(center);
        code_squared_norm += centered * centered;
        alignment += f64::from(value) * centered;
    }
    if code_squared_norm <= f64::EPSILON || !alignment.is_finite() {
        return Err(ProjectionError::InvalidVector(
            "RaBitQ produced an invalid reconstruction basis".to_string(),
        ));
    }
    // RaBitQ estimates the original inner product through inverse alignment.
    // Least-squares reconstruction would shrink self-similarity, biasing L2.
    let reconstruction_scale = alignment.recip() as f32;
    if !reconstruction_scale.is_finite() || reconstruction_scale < 0.0 {
        return Err(ProjectionError::InvalidVector(
            "RaBitQ produced an invalid reconstruction scale".to_string(),
        ));
    }
    Ok(RaBitQEncoding {
        reconstruction_scale,
        reconstruction_offset: reconstruction_scale * center,
    })
}

pub(crate) fn code_at(
    packed: &[u8],
    vector_dimension: usize,
    dimension: usize,
    bit_width: RaBitQBitWidth,
) -> u8 {
    let sign_code_bytes = bit_width.sign_code_bytes(vector_dimension);
    let sign = u8::from(extract_bit(&packed[..sign_code_bytes], dimension));
    let refinement_bits = bit_width.refinement_bits();
    if refinement_bits == 0 {
        return sign;
    }
    let refinement =
        extract_refinement_code(&packed[sign_code_bytes..], dimension, refinement_bits);
    refinement | (sign << refinement_bits)
}

fn set_bit(packed: &mut [u8], dimension: usize) {
    packed[dimension / u8::BITS as usize] |= 1 << (dimension % u8::BITS as usize);
}

fn extract_bit(packed: &[u8], dimension: usize) -> bool {
    (packed[dimension / u8::BITS as usize] & (1 << (dimension % u8::BITS as usize))) != 0
}

fn set_refinement_code(packed: &mut [u8], dimension: usize, refinement_bits: usize, code: u8) {
    debug_assert!(matches!(refinement_bits, 1 | 3));
    debug_assert!(code < (1 << refinement_bits));
    let start = dimension * refinement_bits;
    for bit in 0..refinement_bits {
        if (code & (1 << bit)) != 0 {
            set_bit(packed, start + bit);
        }
    }
}

fn extract_refinement_code(packed: &[u8], dimension: usize, refinement_bits: usize) -> u8 {
    let start = dimension * refinement_bits;
    let mut code = 0;
    for bit in 0..refinement_bits {
        if extract_bit(packed, start + bit) {
            code |= 1 << bit;
        }
    }
    code
}

pub(crate) fn scratch_bytes(dimension: usize, bit_width: RaBitQBitWidth) -> usize {
    let absolute = dimension.saturating_mul(std::mem::size_of::<f64>());
    if bit_width.refinement_bits() == 0 {
        absolute
    } else {
        absolute.saturating_add(
            dimension
                .saturating_mul(std::mem::size_of::<usize>() + std::mem::size_of::<RescaleEvent>()),
        )
    }
}

fn best_rescale_factor(
    absolute: &[f64],
    refinement_bits: usize,
    codes: &mut Vec<usize>,
    pending: &mut BinaryHeap<RescaleEvent>,
) -> Result<f64> {
    let maximum = absolute.iter().copied().fold(0.0f64, f64::max);
    if maximum <= f64::EPSILON {
        return Ok(0.0);
    }
    let refinement_limit = (1usize << refinement_bits) - 1;
    let end = (refinement_limit + RESCALE_ENUMERATION_SLACK) as f64 / maximum;
    let start = end * TIGHT_START[refinement_bits];
    codes.clear();
    pending.clear();
    let mut squared_norm = absolute.len() as f64 * 0.25;
    let mut alignment = 0.0f64;
    for (index, value) in absolute.iter().copied().enumerate() {
        let code = ((start * value) + RESCALE_EPSILON).floor() as usize;
        codes.push(code);
        squared_norm += (code * code + code) as f64;
        alignment += (code as f64 + 0.5) * value;
        if value > f64::EPSILON {
            pending.push(RescaleEvent::new((code + 1) as f64 / value, index));
        }
    }

    // Compare `alignment / sqrt(squared_norm) > best_alignment / sqrt(best_sq_norm)`
    // without sqrt or division via `alignment^2 * best_sq_norm > best_alignment_sq * squared_norm`,
    // valid because `alignment >= 0` and `squared_norm > 0` throughout.
    let mut best_alignment_sq = 0.0f64;
    let mut best_sq_norm = 1.0f64;
    let mut best_rescale = 0.0f64;
    while let Some(mut top) = pending.peek_mut() {
        let index = top.index;
        let threshold = top.threshold;
        let code = &mut codes[index];
        *code += 1;
        let next_code = *code;
        squared_norm += (2 * next_code) as f64;
        let value = absolute[index];
        alignment += value;
        let alignment_sq = alignment * alignment;
        if alignment_sq * best_sq_norm > best_alignment_sq * squared_norm {
            best_alignment_sq = alignment_sq;
            best_sq_norm = squared_norm;
            best_rescale = threshold;
        }
        if next_code < refinement_limit {
            let next_threshold = (next_code + 1) as f64 / value;
            if next_threshold < end {
                // Update in place so Drop performs one sift-down instead of pop + push.
                top.threshold = next_threshold;
                continue;
            }
        }
        let _ = PeekMut::pop(top);
    }
    if !best_rescale.is_finite() || best_rescale <= 0.0 {
        return Err(ProjectionError::InvalidVector(
            "RaBitQ could not derive a positive rescaling factor".to_string(),
        ));
    }
    Ok(best_rescale)
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct RescaleEvent {
    threshold: f64,
    index: usize,
}

impl RescaleEvent {
    fn new(threshold: f64, index: usize) -> Self {
        Self { threshold, index }
    }
}

impl Eq for RescaleEvent {}

impl Ord for RescaleEvent {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .threshold
            .total_cmp(&self.threshold)
            .then_with(|| other.index.cmp(&self.index))
    }
}

impl PartialOrd for RescaleEvent {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_four_bit_sign_and_refinement_codes() {
        let values = [0.4, -0.2, 0.1, -0.6, 0.3];
        let mut packed = Vec::new();
        let encoding = encode(&values, RaBitQBitWidth::Four, &mut packed).unwrap();
        assert_eq!(packed.len(), 1 + values.len().saturating_mul(3).div_ceil(8));
        assert_eq!(packed[0], 0b0001_0101);
        assert!(encoding.reconstruction_scale.is_finite());
        assert!(encoding.reconstruction_offset.is_finite());
        assert!(code_at(&packed, values.len(), 0, RaBitQBitWidth::Four) >= 8);
        assert!(code_at(&packed, values.len(), 1, RaBitQBitWidth::Four) < 8);
    }

    #[test]
    fn encodes_one_bit_sign_codes_in_little_endian_bit_order() {
        let values = [1.0, -1.0, 0.0, 2.0, -3.0, 4.0, -5.0, 6.0, -7.0];
        let mut packed = Vec::new();
        let encoding = encode(&values, RaBitQBitWidth::One, &mut packed).unwrap();

        assert_eq!(packed, [0b1010_1001, 0]);
        assert_eq!(packed.len(), 2);
        assert!(encoding.reconstruction_scale.is_finite());
        assert_eq!(
            encoding.reconstruction_offset,
            -0.5 * encoding.reconstruction_scale
        );
        assert_eq!(code_at(&packed, values.len(), 0, RaBitQBitWidth::One), 1);
        assert_eq!(code_at(&packed, values.len(), 1, RaBitQBitWidth::One), 0);
        assert_eq!(code_at(&packed, values.len(), 8, RaBitQBitWidth::One), 0);
    }

    #[test]
    fn four_bit_refinement_plane_matches_faiss_little_endian_packing() {
        let dimension = 3;
        let mut packed = vec![0; encoded_vector_bytes(dimension, RaBitQBitWidth::Four)];
        set_bit(&mut packed[..1], 0);
        set_bit(&mut packed[..1], 2);
        set_refinement_code(&mut packed[1..], 0, 3, 0b001);
        set_refinement_code(&mut packed[1..], 1, 3, 0b010);
        set_refinement_code(&mut packed[1..], 2, 3, 0b111);

        assert_eq!(packed, [0b0000_0101, 0b1101_0001, 0b0000_0001]);
        assert_eq!(code_at(&packed, dimension, 0, RaBitQBitWidth::Four), 0b1001);
        assert_eq!(code_at(&packed, dimension, 1, RaBitQBitWidth::Four), 0b0010);
        assert_eq!(code_at(&packed, dimension, 2, RaBitQBitWidth::Four), 0b1111);
    }

    #[test]
    fn zero_vector_has_zero_affine_reconstruction() {
        let mut packed = Vec::new();
        let encoding = encode(&[0.0; 8], RaBitQBitWidth::One, &mut packed).unwrap();
        assert_eq!(encoding.reconstruction_scale, 0.0);
        assert_eq!(encoding.reconstruction_offset, 0.0);
    }

    #[test]
    fn affine_score_matches_the_reconstructed_coordinates() {
        let values = [0.55, -0.31, 0.14, -0.72, 0.09, 0.38, -0.26];
        let query = [-0.4, 0.8, 0.1, -0.2, 0.3, -0.5, 0.7];
        let mut packed = Vec::new();
        let encoding = encode(&values, RaBitQBitWidth::Four, &mut packed).unwrap();

        let reconstructed_score = values
            .iter()
            .enumerate()
            .map(|(index, _)| {
                let coordinate = encoding.reconstruction_scale
                    * f32::from(code_at(&packed, values.len(), index, RaBitQBitWidth::Four))
                    + encoding.reconstruction_offset;
                query[index] * coordinate
            })
            .sum::<f32>();
        let affine_score = encoding.reconstruction_scale
            * query
                .iter()
                .enumerate()
                .map(|(index, value)| {
                    *value * f32::from(code_at(&packed, values.len(), index, RaBitQBitWidth::Four))
                })
                .sum::<f32>()
            + encoding.reconstruction_offset * query.iter().sum::<f32>();

        assert!((reconstructed_score - affine_score).abs() <= f32::EPSILON);
    }

    #[test]
    fn scratch_reuse_and_squared_alignment_match_fresh_sqrt_reference() {
        let mut scratch = RaBitQScratch::with_capacity(128, RaBitQBitWidth::Four);
        let mut packed_reused = Vec::new();
        let mut packed_fresh = Vec::new();
        let mut state = 0x1234_5678_9abc_def0u64;
        for sample in 0..32 {
            let dim = if sample % 2 == 0 { 64 } else { 127 };
            let values: Vec<f32> = (0..dim)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    ((state % 2001) as f32 - 1000.0) / 1000.0
                })
                .collect();
            let enc_reused = encode_with_scratch(
                &values,
                RaBitQBitWidth::Four,
                &mut packed_reused,
                &mut scratch,
            )
            .unwrap();
            let enc_fresh = encode(&values, RaBitQBitWidth::Four, &mut packed_fresh).unwrap();
            assert_eq!(packed_reused, packed_fresh);
            assert_eq!(
                enc_reused.reconstruction_scale.to_bits(),
                enc_fresh.reconstruction_scale.to_bits()
            );
            assert_eq!(
                enc_reused.reconstruction_offset.to_bits(),
                enc_fresh.reconstruction_offset.to_bits()
            );
            // Cross-check the squared-alignment rescaling factor against direct sqrt().
            let sq_norm: f64 = values.iter().map(|v| f64::from(*v) * f64::from(*v)).sum();
            let norm = sq_norm.sqrt();
            let abs: Vec<f64> = values.iter().map(|v| f64::from(v.abs()) / norm).collect();
            let mut codes = Vec::new();
            let mut pending = BinaryHeap::new();
            let fast = best_rescale_factor(&abs, 3, &mut codes, &mut pending).unwrap();
            let maximum = abs.iter().copied().fold(0.0f64, f64::max);
            let end = (7 + RESCALE_ENUMERATION_SLACK) as f64 / maximum;
            let start = end * TIGHT_START[3];
            let mut ref_codes = Vec::with_capacity(abs.len());
            let mut ref_sq_norm = abs.len() as f64 * 0.25;
            let mut ref_align = 0.0f64;
            let mut ref_heap = BinaryHeap::with_capacity(abs.len());
            for (idx, val) in abs.iter().copied().enumerate() {
                let c = ((start * val) + RESCALE_EPSILON).floor() as usize;
                ref_codes.push(c);
                ref_sq_norm += (c * c + c) as f64;
                ref_align += (c as f64 + 0.5) * val;
                if val > f64::EPSILON {
                    ref_heap.push(RescaleEvent::new((c + 1) as f64 / val, idx));
                }
            }
            let mut best = 0.0f64;
            let mut ref_rescale = 0.0f64;
            while let Some(ev) = ref_heap.pop() {
                ref_codes[ev.index] += 1;
                ref_sq_norm += (2 * ref_codes[ev.index]) as f64;
                ref_align += abs[ev.index];
                let score = ref_align / ref_sq_norm.sqrt();
                if score > best {
                    best = score;
                    ref_rescale = ev.threshold;
                }
                if ref_codes[ev.index] < 7 {
                    let next = (ref_codes[ev.index] + 1) as f64 / abs[ev.index];
                    if next < end {
                        ref_heap.push(RescaleEvent::new(next, ev.index));
                    }
                }
            }
            assert!(
                (fast - ref_rescale).abs() <= 1e-12,
                "sample {sample}: {fast} vs {ref_rescale}"
            );
        }
    }
}
