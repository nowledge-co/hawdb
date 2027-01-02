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

pub(crate) fn normalize_and_transform(input: &[f32], seed: u64, output: &mut [f32]) -> Result<f64> {
    if input.len() != output.len() {
        return Err(ProjectionError::InvalidVector(format!(
            "expected dimension {}, got {}",
            output.len(),
            input.len()
        )));
    }
    if input.is_empty() {
        return Err(ProjectionError::InvalidVector(
            "dimension must be greater than zero".to_string(),
        ));
    }

    #[cfg(all(
        any(target_arch = "x86", target_arch = "x86_64"),
        target_endian = "little"
    ))]
    if input.len() >= 8 && std::is_x86_feature_detected!("avx2") {
        // SAFETY: AVX2 support was verified above, and `input.len() == output.len() >= 8`.
        return unsafe { avx2::normalize_and_transform(input, seed, output) };
    }

    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    if input.len() >= 4
        && (cfg!(target_feature = "neon") || std::arch::is_aarch64_feature_detected!("neon"))
    {
        // SAFETY: NEON support was verified above, and `input.len() == output.len() >= 4`.
        return unsafe { neon::normalize_and_transform(input, seed, output) };
    }

    normalize_and_transform_scalar(input, seed, output)
}

fn normalize_and_transform_scalar(input: &[f32], seed: u64, output: &mut [f32]) -> Result<f64> {
    if !input.iter().all(|value| value.is_finite()) {
        return Err(ProjectionError::InvalidVector(
            "coordinates must be finite".to_string(),
        ));
    }

    let squared_norm = input
        .iter()
        .map(|value| f64::from(*value) * f64::from(*value))
        .sum::<f64>();
    if squared_norm == 0.0 {
        output.fill(0.0);
        return Ok(0.0);
    }
    let norm = squared_norm.sqrt();
    for (index, (source, target)) in input.iter().zip(output.iter_mut()).enumerate() {
        let sign = if splitmix64(seed ^ index as u64) & 1 == 0 {
            1.0
        } else {
            -1.0
        };
        *target = (f64::from(*source) / norm) as f32 * sign;
    }

    let mut offset = 0;
    while offset < output.len() {
        let block_len = largest_power_of_two(output.len() - offset);
        hadamard(&mut output[offset..offset + block_len]);
        let scale = (block_len as f32).sqrt().recip();
        for value in &mut output[offset..offset + block_len] {
            *value *= scale;
        }
        offset += block_len;
    }
    Ok(norm)
}

#[cfg(all(
    any(target_arch = "x86", target_arch = "x86_64"),
    target_endian = "little"
))]
mod avx2 {
    use super::{hadamard, largest_power_of_two, splitmix64};
    use crate::error::{ProjectionError, Result};
    #[cfg(target_arch = "x86")]
    use std::arch::x86::*;
    #[cfg(target_arch = "x86_64")]
    use std::arch::x86_64::*;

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
    #[inline]
    unsafe fn hadamard_8_in_reg(
        mut v: __m256,
        sign1: __m256,
        sign2: __m256,
        sign4: __m256,
    ) -> __m256 {
        // width = 1: (x0+x1, x0-x1, x2+x3, x2-x3, ...)
        let even = _mm256_moveldup_ps(v);
        let odd = _mm256_movehdup_ps(v);
        v = _mm256_add_ps(even, _mm256_xor_ps(odd, sign1));
        // width = 2: (v0+v2, v1+v3, v0-v2, v1-v3, ...)
        let lo2 = _mm256_permute_ps::<0x44>(v);
        let hi2 = _mm256_permute_ps::<0xee>(v);
        v = _mm256_add_ps(lo2, _mm256_xor_ps(hi2, sign2));
        // width = 4: (v0..3 + v4..7, v0..3 - v4..7)
        let lo4 = _mm256_permute2f128_ps::<0x00>(v, v);
        let hi4 = _mm256_permute2f128_ps::<0x11>(v, v);
        _mm256_add_ps(lo4, _mm256_xor_ps(hi4, sign4))
    }

    #[target_feature(enable = "avx2")]
    unsafe fn hadamard_scaled(values: &mut [f32], scale: f32) {
        let len = values.len();
        debug_assert!(len.is_power_of_two() && len >= 8);
        let ptr = values.as_mut_ptr();
        let sign1 = _mm256_castsi256_ps(_mm256_setr_epi32(
            0,
            i32::MIN,
            0,
            i32::MIN,
            0,
            i32::MIN,
            0,
            i32::MIN,
        ));
        let sign2 = _mm256_castsi256_ps(_mm256_setr_epi32(
            0,
            0,
            i32::MIN,
            i32::MIN,
            0,
            0,
            i32::MIN,
            i32::MIN,
        ));
        let sign4 = _mm256_castsi256_ps(_mm256_setr_epi32(
            0,
            0,
            0,
            0,
            i32::MIN,
            i32::MIN,
            i32::MIN,
            i32::MIN,
        ));
        let vscale = _mm256_set1_ps(scale);

        if len == 8 {
            // SAFETY: `len == 8`.
            unsafe {
                let v = hadamard_8_in_reg(_mm256_loadu_ps(ptr), sign1, sign2, sign4);
                _mm256_storeu_ps(ptr, _mm256_mul_ps(v, vscale));
            }
            return;
        }

        if len == 16 {
            // SAFETY: `len == 16`.
            unsafe {
                let v0 = hadamard_8_in_reg(_mm256_loadu_ps(ptr), sign1, sign2, sign4);
                let v1 = hadamard_8_in_reg(_mm256_loadu_ps(ptr.add(8)), sign1, sign2, sign4);
                _mm256_storeu_ps(ptr, _mm256_mul_ps(_mm256_add_ps(v0, v1), vscale));
                _mm256_storeu_ps(ptr.add(8), _mm256_mul_ps(_mm256_sub_ps(v0, v1), vscale));
            }
            return;
        }

        // Fuse stages width = 1, 2, 4, 8, 16 across 32-float blocks in 4 YMM registers:
        // one load and one store per 32 floats instead of five separate passes.
        // Flipping the sign bit and adding is IEEE-754 bit-exact with subtraction.
        let mut base = 0;
        while base < len {
            // SAFETY: `len >= 32` is a power of two and `base + 32 <= len`.
            unsafe {
                let v0 = hadamard_8_in_reg(_mm256_loadu_ps(ptr.add(base)), sign1, sign2, sign4);
                let v1 = hadamard_8_in_reg(_mm256_loadu_ps(ptr.add(base + 8)), sign1, sign2, sign4);
                let v2 =
                    hadamard_8_in_reg(_mm256_loadu_ps(ptr.add(base + 16)), sign1, sign2, sign4);
                let v3 =
                    hadamard_8_in_reg(_mm256_loadu_ps(ptr.add(base + 24)), sign1, sign2, sign4);
                // width = 8
                let a0 = _mm256_add_ps(v0, v1);
                let a1 = _mm256_sub_ps(v0, v1);
                let a2 = _mm256_add_ps(v2, v3);
                let a3 = _mm256_sub_ps(v2, v3);
                // width = 16
                let mut b0 = _mm256_add_ps(a0, a2);
                let mut b1 = _mm256_add_ps(a1, a3);
                let mut b2 = _mm256_sub_ps(a0, a2);
                let mut b3 = _mm256_sub_ps(a1, a3);
                if len == 32 {
                    b0 = _mm256_mul_ps(b0, vscale);
                    b1 = _mm256_mul_ps(b1, vscale);
                    b2 = _mm256_mul_ps(b2, vscale);
                    b3 = _mm256_mul_ps(b3, vscale);
                }
                _mm256_storeu_ps(ptr.add(base), b0);
                _mm256_storeu_ps(ptr.add(base + 8), b1);
                _mm256_storeu_ps(ptr.add(base + 16), b2);
                _mm256_storeu_ps(ptr.add(base + 24), b3);
            }
            base += 32;
        }

        if len == 32 {
            return;
        }

        let half = len / 2;
        let mut width = 32;
        while width < half {
            let step = width * 2;
            let mut base = 0;
            while base < len {
                let mut lane = 0;
                while lane < width {
                    // SAFETY: `base + width + lane + 8 <= len` because `width >= 32`
                    // and `len` is a power of two.
                    unsafe {
                        let left = _mm256_loadu_ps(ptr.add(base + lane));
                        let right = _mm256_loadu_ps(ptr.add(base + width + lane));
                        _mm256_storeu_ps(ptr.add(base + lane), _mm256_add_ps(left, right));
                        _mm256_storeu_ps(ptr.add(base + width + lane), _mm256_sub_ps(left, right));
                    }
                    lane += 8;
                }
                base += step;
            }
            width = step;
        }

        // Fuse final `* scale` into the last butterfly stage (`width == len / 2`).
        let mut lane = 0;
        while lane < half {
            // SAFETY: `half + lane + 8 <= len`.
            unsafe {
                let left = _mm256_loadu_ps(ptr.add(lane));
                let right = _mm256_loadu_ps(ptr.add(half + lane));
                _mm256_storeu_ps(
                    ptr.add(lane),
                    _mm256_mul_ps(_mm256_add_ps(left, right), vscale),
                );
                _mm256_storeu_ps(
                    ptr.add(half + lane),
                    _mm256_mul_ps(_mm256_sub_ps(left, right), vscale),
                );
            }
            lane += 8;
        }
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn normalize_and_transform(
        input: &[f32],
        seed: u64,
        output: &mut [f32],
    ) -> Result<f64> {
        let len = input.len();
        let in_ptr = input.as_ptr();
        let out_ptr = output.as_mut_ptr();

        // Exact ordered f64 squared-norm sum. Since every finite f32 squared is at
        // most 1.16e77 (<< f64::MAX), squared_norm is finite iff every input is finite.
        let mut squared_norm = 0.0f64;
        let mut index = 0;
        while index + 8 <= len {
            // SAFETY: `index + 8 <= len`.
            let v = unsafe { _mm256_loadu_ps(in_ptr.add(index)) };
            let lo = _mm256_cvtps_pd(_mm256_castps256_ps128(v));
            let hi = _mm256_cvtps_pd(_mm256_extractf128_ps::<1>(v));
            // SAFETY: AVX2 enabled on caller.
            unsafe {
                accum_scalar_4(&mut squared_norm, _mm256_mul_pd(lo, lo));
                accum_scalar_4(&mut squared_norm, _mm256_mul_pd(hi, hi));
            }
            index += 8;
        }
        while index < len {
            let value = f64::from(input[index]);
            squared_norm += value * value;
            index += 1;
        }
        if !squared_norm.is_finite() {
            return Err(ProjectionError::InvalidVector(
                "coordinates must be finite".to_string(),
            ));
        }
        if squared_norm == 0.0 {
            output.fill(0.0);
            return Ok(0.0);
        }

        let norm = squared_norm.sqrt();
        let vnorm = _mm256_set1_pd(norm);
        let mut index = 0;
        while index + 4 <= len {
            // SAFETY: `index + 4 <= len` for both `input` and `output`.
            let v = unsafe { _mm_loadu_ps(in_ptr.add(index)) };
            let scaled = _mm256_cvtpd_ps(_mm256_div_pd(_mm256_cvtps_pd(v), vnorm));
            let s0 = ((splitmix64(seed ^ index as u64) & 1) as u32) << 31;
            let s1 = ((splitmix64(seed ^ (index + 1) as u64) & 1) as u32) << 31;
            let s2 = ((splitmix64(seed ^ (index + 2) as u64) & 1) as u32) << 31;
            let s3 = ((splitmix64(seed ^ (index + 3) as u64) & 1) as u32) << 31;
            let sign_bits =
                _mm_castsi128_ps(_mm_setr_epi32(s0 as i32, s1 as i32, s2 as i32, s3 as i32));
            // SAFETY: `index + 4 <= len`.
            unsafe {
                _mm_storeu_ps(out_ptr.add(index), _mm_xor_ps(scaled, sign_bits));
            }
            index += 4;
        }
        while index < len {
            let sign = if splitmix64(seed ^ index as u64) & 1 == 0 {
                1.0
            } else {
                -1.0
            };
            output[index] = (f64::from(input[index]) / norm) as f32 * sign;
            index += 1;
        }

        let mut offset = 0;
        while offset < len {
            let block_len = largest_power_of_two(len - offset);
            let scale = (block_len as f32).sqrt().recip();
            if block_len >= 8 {
                // SAFETY: AVX2 enabled on caller and `block_len >= 8` is a power of two.
                unsafe {
                    hadamard_scaled(&mut output[offset..offset + block_len], scale);
                }
            } else {
                hadamard(&mut output[offset..offset + block_len]);
                for value in &mut output[offset..offset + block_len] {
                    *value *= scale;
                }
            }
            offset += block_len;
        }
        Ok(norm)
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
mod neon {
    use super::{hadamard, largest_power_of_two, splitmix64};
    use crate::error::{ProjectionError, Result};
    use std::arch::aarch64::*;

    #[target_feature(enable = "neon")]
    #[inline]
    unsafe fn hadamard_4_in_reg(
        v: float32x4_t,
        sign1: uint32x4_t,
        sign2: uint32x4_t,
    ) -> float32x4_t {
        // width = 1: (x0+x1, x0-x1, x2+x3, x2-x3)
        let even = vtrn1q_f32(v, v);
        let odd = vtrn2q_f32(v, v);
        let v1 = vaddq_f32(
            even,
            vreinterpretq_f32_u32(veorq_u32(vreinterpretq_u32_f32(odd), sign1)),
        );
        // width = 2: (v0+v2, v1+v3, v0-v2, v1-v3)
        let lo = vcombine_f32(vget_low_f32(v1), vget_low_f32(v1));
        let hi = vcombine_f32(vget_high_f32(v1), vget_high_f32(v1));
        vaddq_f32(
            lo,
            vreinterpretq_f32_u32(veorq_u32(vreinterpretq_u32_f32(hi), sign2)),
        )
    }

    #[target_feature(enable = "neon")]
    unsafe fn hadamard_scaled(values: &mut [f32], scale: f32) {
        let len = values.len();
        debug_assert!(len.is_power_of_two() && len >= 4);
        let ptr = values.as_mut_ptr();
        let sign1_arr: [u32; 4] = [0, 0x8000_0000, 0, 0x8000_0000];
        let sign2_arr: [u32; 4] = [0, 0, 0x8000_0000, 0x8000_0000];
        // SAFETY: fixed-size local arrays of 4 u32 elements.
        let (sign1, sign2) =
            unsafe { (vld1q_u32(sign1_arr.as_ptr()), vld1q_u32(sign2_arr.as_ptr())) };
        let vscale = vdupq_n_f32(scale);

        if len == 4 {
            // SAFETY: `len == 4`.
            unsafe {
                let v = hadamard_4_in_reg(vld1q_f32(ptr), sign1, sign2);
                vst1q_f32(ptr, vmulq_f32(v, vscale));
            }
            return;
        }

        if len == 8 {
            // SAFETY: `len == 8`.
            unsafe {
                let v0 = hadamard_4_in_reg(vld1q_f32(ptr), sign1, sign2);
                let v1 = hadamard_4_in_reg(vld1q_f32(ptr.add(4)), sign1, sign2);
                vst1q_f32(ptr, vmulq_f32(vaddq_f32(v0, v1), vscale));
                vst1q_f32(ptr.add(4), vmulq_f32(vsubq_f32(v0, v1), vscale));
            }
            return;
        }

        // Fuse stages width = 1, 2, 4, 8 across 16-float blocks in 4 Q registers.
        let mut base = 0;
        while base < len {
            // SAFETY: `len >= 16` is a power of two and `base + 16 <= len`.
            unsafe {
                let v0 = hadamard_4_in_reg(vld1q_f32(ptr.add(base)), sign1, sign2);
                let v1 = hadamard_4_in_reg(vld1q_f32(ptr.add(base + 4)), sign1, sign2);
                let v2 = hadamard_4_in_reg(vld1q_f32(ptr.add(base + 8)), sign1, sign2);
                let v3 = hadamard_4_in_reg(vld1q_f32(ptr.add(base + 12)), sign1, sign2);
                // width = 4
                let a0 = vaddq_f32(v0, v1);
                let a1 = vsubq_f32(v0, v1);
                let a2 = vaddq_f32(v2, v3);
                let a3 = vsubq_f32(v2, v3);
                // width = 8
                let mut b0 = vaddq_f32(a0, a2);
                let mut b1 = vaddq_f32(a1, a3);
                let mut b2 = vsubq_f32(a0, a2);
                let mut b3 = vsubq_f32(a1, a3);
                if len == 16 {
                    b0 = vmulq_f32(b0, vscale);
                    b1 = vmulq_f32(b1, vscale);
                    b2 = vmulq_f32(b2, vscale);
                    b3 = vmulq_f32(b3, vscale);
                }
                vst1q_f32(ptr.add(base), b0);
                vst1q_f32(ptr.add(base + 4), b1);
                vst1q_f32(ptr.add(base + 8), b2);
                vst1q_f32(ptr.add(base + 12), b3);
            }
            base += 16;
        }

        if len == 16 {
            return;
        }

        let half = len / 2;
        let mut width = 16;
        while width < half {
            let step = width * 2;
            let mut base = 0;
            while base < len {
                let mut lane = 0;
                while lane < width {
                    // SAFETY: `base + width + lane + 4 <= len`.
                    unsafe {
                        let left = vld1q_f32(ptr.add(base + lane));
                        let right = vld1q_f32(ptr.add(base + width + lane));
                        vst1q_f32(ptr.add(base + lane), vaddq_f32(left, right));
                        vst1q_f32(ptr.add(base + width + lane), vsubq_f32(left, right));
                    }
                    lane += 4;
                }
                base += step;
            }
            width = step;
        }

        let mut lane = 0;
        while lane < half {
            // SAFETY: `half + lane + 4 <= len`.
            unsafe {
                let left = vld1q_f32(ptr.add(lane));
                let right = vld1q_f32(ptr.add(half + lane));
                vst1q_f32(ptr.add(lane), vmulq_f32(vaddq_f32(left, right), vscale));
                vst1q_f32(
                    ptr.add(half + lane),
                    vmulq_f32(vsubq_f32(left, right), vscale),
                );
            }
            lane += 4;
        }
    }

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn normalize_and_transform(
        input: &[f32],
        seed: u64,
        output: &mut [f32],
    ) -> Result<f64> {
        let len = input.len();
        let in_ptr = input.as_ptr();
        let out_ptr = output.as_mut_ptr();
        let exp_mask = vdupq_n_u32(0x7f80_0000);
        let mut non_finite = vdupq_n_u32(0);
        let mut squared_norm = 0.0_f64;

        // Pass 1: inline finite check + exact sequential f64 squared-norm sum.
        let mut index = 0;
        while index + 4 <= len {
            // SAFETY: `index + 4 <= len`.
            unsafe {
                let v = vld1q_f32(in_ptr.add(index));
                let nf = vceqq_u32(vandq_u32(vreinterpretq_u32_f32(v), exp_mask), exp_mask);
                non_finite = vorrq_u32(non_finite, nf);
                let lo = vcvt_f64_f32(vget_low_f32(v));
                let hi = vcvt_high_f64_f32(v);
                let sq_lo = vmulq_f64(lo, lo);
                let sq_hi = vmulq_f64(hi, hi);
                squared_norm += vgetq_lane_f64::<0>(sq_lo);
                squared_norm += vgetq_lane_f64::<1>(sq_lo);
                squared_norm += vgetq_lane_f64::<0>(sq_hi);
                squared_norm += vgetq_lane_f64::<1>(sq_hi);
            }
            index += 4;
        }
        if vmaxvq_u32(non_finite) != 0 {
            return Err(ProjectionError::InvalidVector(
                "coordinates must be finite".to_string(),
            ));
        }
        while index < len {
            let value = input[index];
            if !value.is_finite() {
                return Err(ProjectionError::InvalidVector(
                    "coordinates must be finite".to_string(),
                ));
            }
            squared_norm += f64::from(value) * f64::from(value);
            index += 1;
        }

        if squared_norm == 0.0 {
            output.fill(0.0);
            return Ok(0.0);
        }

        let norm = squared_norm.sqrt();
        let vnorm = vdupq_n_f64(norm);
        index = 0;
        while index + 4 <= len {
            let s0 = ((splitmix64(seed ^ index as u64) & 1) as u32) << 31;
            let s1 = ((splitmix64(seed ^ (index + 1) as u64) & 1) as u32) << 31;
            let s2 = ((splitmix64(seed ^ (index + 2) as u64) & 1) as u32) << 31;
            let s3 = ((splitmix64(seed ^ (index + 3) as u64) & 1) as u32) << 31;
            let signs = [s0, s1, s2, s3];
            // SAFETY: `index + 4 <= len` and `signs` has 4 u32 elements.
            unsafe {
                let v = vld1q_f32(in_ptr.add(index));
                let lo = vdivq_f64(vcvt_f64_f32(vget_low_f32(v)), vnorm);
                let hi = vdivq_f64(vcvt_high_f64_f32(v), vnorm);
                let normalized = vcombine_f32(vcvt_f32_f64(lo), vcvt_f32_f64(hi));
                let sign_mask = vld1q_u32(signs.as_ptr());
                let signed =
                    vreinterpretq_f32_u32(veorq_u32(vreinterpretq_u32_f32(normalized), sign_mask));
                vst1q_f32(out_ptr.add(index), signed);
            }
            index += 4;
        }
        while index < len {
            let sign = if splitmix64(seed ^ index as u64) & 1 == 0 {
                1.0
            } else {
                -1.0
            };
            output[index] = (f64::from(input[index]) / norm) as f32 * sign;
            index += 1;
        }

        let mut offset = 0;
        while offset < len {
            let block_len = largest_power_of_two(len - offset);
            let scale = (block_len as f32).sqrt().recip();
            if block_len >= 4 {
                // SAFETY: NEON enabled on caller and `block_len >= 4` is a power of two.
                unsafe {
                    hadamard_scaled(&mut output[offset..offset + block_len], scale);
                }
            } else {
                hadamard(&mut output[offset..offset + block_len]);
                for value in &mut output[offset..offset + block_len] {
                    *value *= scale;
                }
            }
            offset += block_len;
        }
        Ok(norm)
    }
}

fn largest_power_of_two(value: usize) -> usize {
    debug_assert!(value > 0);
    1usize << (usize::BITS - 1 - value.leading_zeros())
}

fn hadamard(values: &mut [f32]) {
    debug_assert!(values.len().is_power_of_two());
    let mut width = 1;
    while width < values.len() {
        for base in (0..values.len()).step_by(width * 2) {
            for lane in 0..width {
                let left = values[base + lane];
                let right = values[base + width + lane];
                values[base + lane] = left + right;
                values[base + width + lane] = left - right;
            }
        }
        width *= 2;
    }
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transform_is_deterministic_and_preserves_norm() {
        let input = [1.0, -2.0, 3.0, 4.0, -1.0, 2.0, 0.5];
        let mut first = [0.0; 7];
        let mut second = [0.0; 7];
        normalize_and_transform(&input, 7, &mut first).unwrap();
        normalize_and_transform(&input, 7, &mut second).unwrap();

        assert_eq!(first, second);
        let norm = first.iter().map(|value| value * value).sum::<f32>();
        assert!((norm - 1.0).abs() < 1e-5, "norm={norm}");
    }

    #[test]
    fn zero_vector_remains_zero() {
        for dim in [5usize, 8, 16, 32, 67] {
            let mut output = vec![1.0; dim];
            let norm = normalize_and_transform(&vec![0.0; dim], 11, &mut output).unwrap();
            assert_eq!(norm, 0.0);
            assert!(output.iter().all(|&v| v == 0.0));
        }
    }

    #[test]
    fn normalize_and_transform_matches_scalar_bits_across_dimensions_and_extremes() {
        let mut dims: Vec<usize> = (1..=69).collect();
        dims.extend([127, 128, 255, 256, 384, 768, 1536, 3072]);
        let extremes = [
            0.0f32,
            -0.0,
            f32::MAX,
            -f32::MAX,
            f32::MIN_POSITIVE,
            f32::from_bits(1),
        ];
        for seed in [0u64, 7, u64::MAX] {
            for &dimension in &dims {
                let mut input: Vec<f32> = (0..dimension)
                    .map(|col| {
                        let v = splitmix64(seed ^ ((dimension as u64) << 16) ^ col as u64);
                        ((v >> 40) as f32 / 8_388_608.0) - 1.0
                    })
                    .collect();
                input[dimension / 2] = extremes[dimension % extremes.len()];
                let mut expected = vec![0.0f32; dimension];
                let mut actual = vec![0.0f32; dimension];
                let expected_norm =
                    normalize_and_transform_scalar(&input, seed, &mut expected).unwrap();
                let actual_norm = normalize_and_transform(&input, seed, &mut actual).unwrap();
                assert_eq!(
                    actual_norm.to_bits(),
                    expected_norm.to_bits(),
                    "norm mismatch dim={dimension} seed={seed}"
                );
                for (i, (a, e)) in actual.iter().zip(&expected).enumerate() {
                    assert_eq!(
                        a.to_bits(),
                        e.to_bits(),
                        "lane={i} dim={dimension} seed={seed} actual={a} expected={e}"
                    );
                }
            }
        }
    }

    #[test]
    fn nonfinite_inputs_are_rejected_at_any_position() {
        for dimension in [1usize, 7, 8, 16, 32, 67] {
            for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
                for pos in [0, dimension / 2, dimension - 1] {
                    let mut input = vec![1.0f32; dimension];
                    input[pos] = bad;
                    let mut output = vec![0.0f32; dimension];
                    assert!(
                        normalize_and_transform(&input, 7, &mut output).is_err(),
                        "dim={dimension} bad={bad} pos={pos}"
                    );
                }
            }
        }
    }

    #[test]
    #[ignore = "manual release Hadamard transform measurement"]
    fn transform_measurement() {
        if cfg!(debug_assertions) {
            panic!("use the repository-wide release profile");
        }
        use std::hint::black_box;
        use std::time::Instant;
        for dimension in [32usize, 67, 384, 768, 1536, 3072] {
            let vectors = (0..64usize)
                .map(|row| {
                    (0..dimension)
                        .map(|col| {
                            let v = splitmix64(((row as u64 + 1) * 131) ^ col as u64);
                            ((v >> 40) as f32 / 8_388_608.0) - 1.0
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            let iterations = if dimension < 128 { 1024 } else { 128 };
            let mut output = vec![0.0f32; dimension];
            let mut run = || {
                let mut checksum = 0u64;
                for _ in 0..iterations {
                    for v in &vectors {
                        let norm = normalize_and_transform(black_box(v), 7, &mut output).unwrap();
                        checksum = checksum.wrapping_add(norm.to_bits());
                        checksum = checksum.wrapping_add(u64::from(output[0].to_bits()));
                        checksum =
                            checksum.wrapping_add(u64::from(output[dimension - 1].to_bits()));
                    }
                }
                checksum
            };
            let expected = run();
            let mut samples = Vec::new();
            for _ in 0..9 {
                let t0 = Instant::now();
                assert_eq!(run(), expected);
                samples.push(t0.elapsed().as_nanos());
            }
            samples.sort_unstable();
            let med = samples[samples.len() / 2];
            let total_vecs = (iterations * vectors.len()) as f64;
            println!(
                "TRANSFORM dim={dimension:4} total_ns={med:9} ns_per_vec={:7.1} checksum={expected}",
                med as f64 / total_vecs
            );
        }
    }
}
