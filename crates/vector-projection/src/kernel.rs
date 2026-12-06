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

use crate::codec::code_at;
use crate::error::{ProjectionError, Result};
use crate::model::RaBitQBitWidth;
use serde::{Deserialize, Serialize};

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
mod avx2;
#[cfg(target_arch = "aarch64")]
mod neon;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanKernel {
    Scalar,
    Avx2,
    Neon,
}

impl ScanKernel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Scalar => "scalar",
            Self::Avx2 => "avx2",
            Self::Neon => "neon",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KernelPreference {
    #[default]
    Auto,
    Scalar,
    Avx2,
    Neon,
}

pub(crate) fn select_kernel(preference: KernelPreference) -> Result<ScanKernel> {
    match preference {
        KernelPreference::Auto | KernelPreference::Avx2 if avx2_available() => Ok(ScanKernel::Avx2),
        KernelPreference::Auto if neon_available() => Ok(ScanKernel::Neon),
        KernelPreference::Auto | KernelPreference::Scalar => Ok(ScanKernel::Scalar),
        KernelPreference::Avx2 => Err(ProjectionError::UnsupportedKernel("avx2")),
        KernelPreference::Neon => select_neon(),
    }
}

pub(crate) fn avx2_available() -> bool {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    return std::is_x86_feature_detected!("avx2");
    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    false
}

pub(crate) fn neon_available() -> bool {
    #[cfg(target_arch = "aarch64")]
    return std::arch::is_aarch64_feature_detected!("neon");
    #[cfg(not(target_arch = "aarch64"))]
    false
}

#[cfg(target_arch = "aarch64")]
fn select_neon() -> Result<ScanKernel> {
    if neon_available() {
        Ok(ScanKernel::Neon)
    } else {
        Err(ProjectionError::UnsupportedKernel("neon"))
    }
}

#[cfg(target_arch = "arm")]
fn select_neon() -> Result<ScanKernel> {
    Ok(ScanKernel::Scalar)
}

#[cfg(not(any(target_arch = "aarch64", target_arch = "arm")))]
fn select_neon() -> Result<ScanKernel> {
    Err(ProjectionError::UnsupportedKernel("neon"))
}

/// Deterministic 8-lane horizontal reduction shared by Scalar, AVX2, and NEON
/// so all kernels produce bit-identical IEEE-754 sums across platforms.
///
/// Numerical contract: accumulating in 8 independent lanes and reducing with a
/// balanced tree intentionally changes `f32` rounding order relative to naive
/// left-to-right dimension-order summation (which can differ under catastrophic
/// cancellation or sub-ULP near-ties). RaBitQ scores are approximate quantized
/// candidate estimates used for shortlisting ahead of exact raw-embedding
/// reranking; cross-kernel determinism within this contract is guaranteed across
/// Scalar, AVX2, and NEON.
#[inline(always)]
pub(super) fn reduce_8_lanes(lanes: [f32; 8]) -> f32 {
    ((lanes[0] + lanes[1]) + (lanes[2] + lanes[3]))
        + ((lanes[4] + lanes[5]) + (lanes[6] + lanes[7]))
}

/// Returns the integer-code inner product using a fixed 8-lane accumulation
/// tree so Scalar, AVX2, and NEON produce bit-identical candidate scores.
/// RaBitQ reconstruction parameters are applied by the scan layer because they
/// vary per vector.
#[cfg(test)]
pub(crate) fn score_codes(codes: &[u8], query: &[f32], bit_width: RaBitQBitWidth) -> f32 {
    match bit_width {
        RaBitQBitWidth::One => score_scalar::<false>(codes, query),
        RaBitQBitWidth::Four => score_scalar::<true>(codes, query),
    }
}

#[inline]
pub(crate) fn score_scalar<const FOUR_BIT: bool>(codes: &[u8], query: &[f32]) -> f32 {
    let (signs, refinement) = codes.split_at(query.len().div_ceil(8));
    // Negative zero preserves IEEE-754 additive identity for empty/negative-zero inputs.
    let mut acc = [-0.0f32; 8];
    let (chunks, tail) = query.as_chunks::<8>();
    for (block, chunk) in chunks.iter().enumerate() {
        let sign_byte = signs[block];
        if FOUR_BIT {
            let offset = block * 3;
            let packed = u32::from_le_bytes([
                refinement[offset],
                refinement[offset + 1],
                refinement[offset + 2],
                0,
            ]);
            for lane in 0..8 {
                let sign = ((sign_byte >> lane) & 1) << 3;
                let extra = ((packed >> (lane * 3)) & 7) as u8;
                acc[lane] += chunk[lane] * f32::from(sign | extra);
            }
        } else {
            for lane in 0..8 {
                let sign = (sign_byte >> lane) & 1;
                acc[lane] += chunk[lane] * f32::from(sign);
            }
        }
    }
    let mut sum = reduce_8_lanes(acc);
    let bit_width = if FOUR_BIT {
        RaBitQBitWidth::Four
    } else {
        RaBitQBitWidth::One
    };
    for (offset, value) in tail.iter().enumerate() {
        let dimension = query.len() - tail.len() + offset;
        sum += *value * f32::from(code_at(codes, query.len(), dimension, bit_width));
    }
    sum
}

/// Dispatch the verified kernel once per segment loop, avoiding per-vector
/// CPU feature checks and indirect function-pointer calls.
pub(crate) fn dispatch_segment_scorer<R>(
    kernel: ScanKernel,
    bit_width: RaBitQBitWidth,
    dimension: usize,
    run: impl SegmentScorerConsumer<R>,
) -> R {
    let min_code_bytes = crate::model::encoded_vector_bytes(dimension, bit_width);
    match (kernel, bit_width) {
        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        (ScanKernel::Avx2, RaBitQBitWidth::One) => {
            assert!(avx2_available());
            run.consume(move |codes, query| {
                debug_assert!(codes.len() >= min_code_bytes);
                // SAFETY: AVX2 was verified above and caller validated `codes.len() == bytes_per_vector`.
                unsafe { avx2::score::<false>(codes, query) }
            })
        }
        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        (ScanKernel::Avx2, RaBitQBitWidth::Four) => {
            assert!(avx2_available());
            run.consume(move |codes, query| {
                debug_assert!(codes.len() >= min_code_bytes);
                // SAFETY: AVX2 was verified above and caller validated `codes.len() == bytes_per_vector`.
                unsafe { avx2::score::<true>(codes, query) }
            })
        }
        #[cfg(target_arch = "aarch64")]
        (ScanKernel::Neon, RaBitQBitWidth::One) => {
            assert!(neon_available());
            run.consume(move |codes, query| {
                debug_assert!(codes.len() >= min_code_bytes);
                // SAFETY: NEON was verified above and caller validated `codes.len() == bytes_per_vector`.
                unsafe { neon::score::<false>(codes, query) }
            })
        }
        #[cfg(target_arch = "aarch64")]
        (ScanKernel::Neon, RaBitQBitWidth::Four) => {
            assert!(neon_available());
            run.consume(move |codes, query| {
                debug_assert!(codes.len() >= min_code_bytes);
                // SAFETY: NEON was verified above and caller validated `codes.len() == bytes_per_vector`.
                unsafe { neon::score::<true>(codes, query) }
            })
        }
        (_, RaBitQBitWidth::One) => {
            let _ = min_code_bytes;
            run.consume(score_scalar::<false>)
        }
        (_, RaBitQBitWidth::Four) => {
            let _ = min_code_bytes;
            run.consume(score_scalar::<true>)
        }
    }
}

pub(crate) trait SegmentScorerConsumer<R> {
    fn consume<F: FnMut(&[u8], &[f32]) -> f32>(self, scorer: F) -> R;
}

#[cfg(test)]
pub(crate) type ScoreFunction = fn(&[u8], &[f32], RaBitQBitWidth) -> f32;

#[cfg(test)]
pub(crate) fn score_function(_kernel: ScanKernel) -> ScoreFunction {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    if _kernel == ScanKernel::Avx2 {
        return avx2::score_codes;
    }
    #[cfg(target_arch = "aarch64")]
    if _kernel == ScanKernel::Neon {
        return neon::score_codes;
    }
    score_codes
}

#[cfg(test)]
fn native_simd_preference() -> Option<KernelPreference> {
    [KernelPreference::Avx2, KernelPreference::Neon]
        .into_iter()
        .find(|preference| {
            matches!(
                select_kernel(*preference),
                Ok(ScanKernel::Avx2 | ScanKernel::Neon)
            )
        })
}

#[cfg(test)]
mod benchmark;
#[cfg(test)]
mod parity_tests;
#[cfg(test)]
mod scan_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_kernel_preserves_scalar_reference() {
        let dimension: usize = 67;
        let codes = (0..crate::model::encoded_vector_bytes(dimension, RaBitQBitWidth::Four))
            .map(|index| ((index * 29 + 17) & 0xff) as u8)
            .collect::<Vec<_>>();
        let query = (0..dimension)
            .map(|index| (index as f32 * 0.17).sin())
            .collect::<Vec<_>>();
        let scalar = score_codes(&codes, &query, RaBitQBitWidth::Four);
        let selected = score_function(select_kernel(KernelPreference::Auto).unwrap())(
            &codes,
            &query,
            RaBitQBitWidth::Four,
        );
        assert_eq!(scalar, selected);
    }

    #[test]
    fn kernel_selection_matches_cpu_capabilities() {
        assert_eq!(
            select_kernel(KernelPreference::Scalar).unwrap(),
            ScanKernel::Scalar
        );
        if avx2_available() {
            assert_eq!(
                select_kernel(KernelPreference::Avx2).unwrap(),
                ScanKernel::Avx2
            );
            assert_eq!(
                select_kernel(KernelPreference::Auto).unwrap(),
                ScanKernel::Avx2
            );
        } else {
            assert!(matches!(
                select_kernel(KernelPreference::Avx2),
                Err(ProjectionError::UnsupportedKernel("avx2"))
            ));
            let expected_auto = if neon_available() {
                ScanKernel::Neon
            } else {
                ScanKernel::Scalar
            };
            assert_eq!(
                select_kernel(KernelPreference::Auto).unwrap(),
                expected_auto
            );
        }
    }

    #[cfg(not(any(target_arch = "aarch64", target_arch = "arm")))]
    #[test]
    fn explicit_neon_kernel_selection_is_rejected_off_arm() {
        assert!(matches!(
            select_kernel(KernelPreference::Neon),
            Err(ProjectionError::UnsupportedKernel("neon"))
        ));
    }

    #[cfg(target_arch = "arm")]
    #[test]
    fn explicit_neon_kernel_selection_uses_the_scalar_fallback() {
        assert_eq!(
            select_kernel(KernelPreference::Neon).unwrap(),
            ScanKernel::Scalar
        );
    }

    #[cfg(target_arch = "aarch64")]
    #[test]
    fn explicit_neon_selection_matches_cpu_capabilities() {
        if std::arch::is_aarch64_feature_detected!("neon") {
            assert_eq!(
                select_kernel(KernelPreference::Neon).unwrap(),
                ScanKernel::Neon
            );
            assert_eq!(
                select_kernel(KernelPreference::Auto).unwrap(),
                ScanKernel::Neon
            );
        } else {
            assert!(matches!(
                select_kernel(KernelPreference::Neon),
                Err(ProjectionError::UnsupportedKernel("neon"))
            ));
            assert_eq!(
                select_kernel(KernelPreference::Auto).unwrap(),
                ScanKernel::Scalar
            );
        }
    }
}
