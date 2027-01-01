// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! IEEE-754 binary16 (`f16`) scalar conversion without external crate dependencies.

/// Converts an `f32` to IEEE-754 binary16 bit representation using round-to-nearest-even.
pub fn f32_to_f16_bits(value: f32) -> u16 {
    let bits = value.to_bits();
    let sign = ((bits >> 16) & 0x8000) as u16;
    let abs = bits & 0x7fff_ffff;

    if abs >= 0x7f80_0000 {
        // Inf or NaN.
        if abs > 0x7f80_0000 {
            let payload = ((abs & 0x007f_ffff) >> 13).max(1) as u16;
            return sign | 0x7c00 | payload;
        }
        return sign | 0x7c00;
    }

    if abs >= 0x4780_0000 {
        // Overflow to Inf (`>= 65536.0`, or rounds to 65536.0 at `65520.0`).
        return sign | 0x7c00;
    }

    if abs < 0x3880_0000 {
        // Subnormal or underflow to signed zero (`< 2^-14`).
        if abs < 0x3300_0000 {
            return sign;
        }
        let exp = (abs >> 23) as i32;
        let mantissa = (abs & 0x007f_ffff) | 0x0080_0000;
        let shift = (126 - exp) as u32;
        if shift >= 25 {
            return sign;
        }
        let half_mantissa = mantissa >> shift;
        let remainder_mask = (1u32 << shift) - 1;
        let remainder = mantissa & remainder_mask;
        let halfway = 1u32 << (shift - 1);
        let round_up = remainder > halfway || (remainder == halfway && (half_mantissa & 1) != 0);
        let rounded = (half_mantissa + u32::from(round_up)) as u16;
        return sign | rounded;
    }

    let exp = ((abs >> 23) as i32 - 112) as u16;
    let mantissa = abs & 0x007f_ffff;
    let half_mantissa = (mantissa >> 13) as u16;
    let remainder = mantissa & 0x1fff;
    let round_up = remainder > 0x1000 || (remainder == 0x1000 && (half_mantissa & 1) != 0);
    let encoded = sign | (exp << 10) | half_mantissa;
    encoded + u16::from(round_up)
}

/// Converts an IEEE-754 binary16 bit pattern back to `f32`.
pub fn f16_bits_to_f32(bits: u16) -> f32 {
    let sign = u32::from(bits & 0x8000) << 16;
    let exp = u32::from((bits >> 10) & 0x1f);
    let mantissa = u32::from(bits & 0x03ff);

    let f32_bits = if exp == 0 {
        if mantissa == 0 {
            sign
        } else {
            // Normalize subnormal.
            let shift = mantissa.leading_zeros() - 21;
            let norm_mantissa = (mantissa << shift) & 0x03ff;
            let f32_exp = 127 - 14 - shift;
            sign | (f32_exp << 23) | (norm_mantissa << 13)
        }
    } else if exp == 0x1f {
        if mantissa == 0 {
            sign | 0x7f80_0000
        } else {
            sign | 0x7fc0_0000 | (mantissa << 13)
        }
    } else {
        sign | ((exp + 112) << 23) | (mantissa << 13)
    };
    f32::from_bits(f32_bits)
}

/// Encodes `src` as packed little-endian `f16` bytes appended into `out`.
pub fn encode_f16_slice(src: &[f32], out: &mut Vec<u8>) {
    out.reserve(src.len() * 2);
    #[cfg(all(
        any(target_arch = "x86", target_arch = "x86_64"),
        target_endian = "little"
    ))]
    if src.len() >= 8
        && std::is_x86_feature_detected!("avx")
        && std::is_x86_feature_detected!("f16c")
    {
        // SAFETY: AVX and F16C support were verified above, and `out` has capacity for `src.len() * 2` bytes.
        unsafe {
            x86_f16c::encode_f16_slice(src, out);
        }
        return;
    }
    encode_f16_slice_scalar(src, out);
}

#[inline]
fn encode_f16_slice_scalar(src: &[f32], out: &mut Vec<u8>) {
    for &value in src {
        out.extend_from_slice(&f32_to_f16_bits(value).to_le_bytes());
    }
}

/// Decodes little-endian `f16` bytes into `out` (appended after clearing `out`).
pub fn decode_f16_bytes(bytes: &[u8], out: &mut Vec<f32>) {
    out.clear();
    let count = bytes.len() / 2;
    out.reserve(count);
    #[cfg(all(
        any(target_arch = "x86", target_arch = "x86_64"),
        target_endian = "little"
    ))]
    if count >= 8 && std::is_x86_feature_detected!("avx") && std::is_x86_feature_detected!("f16c") {
        // SAFETY: AVX and F16C support were verified above.
        unsafe {
            x86_f16c::decode_f16_bytes(bytes, out);
        }
        return;
    }
    decode_f16_bytes_scalar(bytes, out);
}

#[inline]
fn decode_f16_bytes_scalar(bytes: &[u8], out: &mut Vec<f32>) {
    let (chunks, _) = bytes.as_chunks::<2>();
    for &chunk in chunks {
        out.push(f16_bits_to_f32(u16::from_le_bytes(chunk)));
    }
}

#[cfg(all(
    any(target_arch = "x86", target_arch = "x86_64"),
    target_endian = "little"
))]
mod x86_f16c {
    use super::{decode_f16_bytes_scalar, encode_f16_slice_scalar};
    #[cfg(target_arch = "x86")]
    use std::arch::x86::*;
    #[cfg(target_arch = "x86_64")]
    use std::arch::x86_64::*;

    #[target_feature(enable = "avx", enable = "f16c")]
    pub(super) unsafe fn encode_f16_slice(src: &[f32], out: &mut Vec<u8>) {
        let chunks = src.len() / 8;
        let simd_elems = chunks * 8;
        let start = out.len();
        out.resize(start + simd_elems * 2, 0);
        let src_ptr = src.as_ptr();
        let dst_ptr = out.as_mut_ptr();
        let mut i = 0;
        while i < simd_elems {
            // SAFETY: `i + 8 <= simd_elems <= src.len()` and `start + (i + 8) * 2 <= out.len()`.
            unsafe {
                let v = _mm256_loadu_ps(src_ptr.add(i));
                // Round-to-nearest-even (IEEE-754 binary16).
                let h = _mm256_cvtps_ph::<_MM_FROUND_TO_NEAREST_INT>(v);
                _mm_storeu_si128(dst_ptr.add(start + i * 2).cast::<__m128i>(), h);
            }
            i += 8;
        }
        encode_f16_slice_scalar(&src[simd_elems..], out);
    }

    #[target_feature(enable = "avx", enable = "f16c")]
    pub(super) unsafe fn decode_f16_bytes(bytes: &[u8], out: &mut Vec<f32>) {
        let count = bytes.len() / 2;
        let chunks = count / 8;
        let simd_elems = chunks * 8;
        out.resize(simd_elems, 0.0);
        let src_ptr = bytes.as_ptr();
        let dst_ptr = out.as_mut_ptr();
        let mut i = 0;
        while i < simd_elems {
            // SAFETY: `(i + 8) * 2 <= bytes.len()` and `i + 8 <= out.len()`.
            unsafe {
                let h = _mm_loadu_si128(src_ptr.add(i * 2).cast::<__m128i>());
                let v = _mm256_cvtph_ps(h);
                _mm256_storeu_ps(dst_ptr.add(i), v);
            }
            i += 8;
        }
        decode_f16_bytes_scalar(&bytes[simd_elems * 2..], out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_special_values_subnormals_and_unit_vectors() {
        assert_eq!(
            f16_bits_to_f32(f32_to_f16_bits(0.0)).to_bits(),
            0.0f32.to_bits()
        );
        assert_eq!(
            f16_bits_to_f32(f32_to_f16_bits(-0.0)).to_bits(),
            (-0.0f32).to_bits()
        );
        assert_eq!(f16_bits_to_f32(f32_to_f16_bits(1.0)), 1.0);
        assert_eq!(f16_bits_to_f32(f32_to_f16_bits(-1.0)), -1.0);
        assert_eq!(f16_bits_to_f32(f32_to_f16_bits(65504.0)), 65504.0);
        assert!(f16_bits_to_f32(f32_to_f16_bits(65536.0)).is_infinite());
        assert!(f16_bits_to_f32(f32_to_f16_bits(f32::INFINITY)).is_infinite());
        assert!(f16_bits_to_f32(f32_to_f16_bits(f32::NAN)).is_nan());

        // Smallest positive f16 subnormal 2^-24.
        let min_subnormal = 2.0f32.powi(-24);
        assert!((f16_bits_to_f32(f32_to_f16_bits(min_subnormal)) - min_subnormal).abs() < 1e-10);
        // Normal embedding coordinate accuracy.
        for step in -100..=100 {
            let x = step as f32 * 0.009_137;
            let decoded = f16_bits_to_f32(f32_to_f16_bits(x));
            assert!((decoded - x).abs() <= 5e-4, "{x} -> {decoded}");
        }
    }

    #[test]
    fn batch_decode_matches_scalar_across_all_65536_f16_bit_patterns() {
        let mut bytes = Vec::with_capacity(65536 * 2 + 1);
        for bits in 0u16..=u16::MAX {
            bytes.extend_from_slice(&bits.to_le_bytes());
        }
        // Append an odd trailing byte to verify odd-byte truncation matches scalar.
        bytes.push(0xAA);

        let mut actual = Vec::new();
        decode_f16_bytes(&bytes, &mut actual);
        let mut expected = Vec::new();
        decode_f16_bytes_scalar(&bytes, &mut expected);
        assert_eq!(actual.len(), expected.len());
        for (bits, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
            if e.is_nan() {
                assert!(a.is_nan(), "f16 bits {bits:#06x} must decode to NaN");
            } else {
                assert_eq!(
                    a.to_bits(),
                    e.to_bits(),
                    "f16 decode mismatch at {bits:#06x}: {a} vs {e}"
                );
            }
        }
    }

    #[test]
    fn batch_encode_matches_scalar_across_lengths_extremes_and_tails() {
        let base_values = [
            0.0f32,
            -0.0,
            1.0,
            -1.0,
            2.0f32.powi(-24),
            -2.0f32.powi(-24),
            2.0f32.powi(-15),
            2.0f32.powi(-14),
            65504.0,
            -65504.0,
            65519.0,
            65520.0,
            65536.0,
            -65536.0,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::NAN,
            0.123_456_79,
            -0.987_654_3,
            std::f32::consts::PI,
        ];
        for len in (0..=33).chain([127, 128, 1536]) {
            let input: Vec<f32> = (0..len)
                .map(|i| base_values[i % base_values.len()])
                .collect();
            let mut actual = vec![0x55];
            encode_f16_slice(&input, &mut actual);
            let mut expected = vec![0x55];
            encode_f16_slice_scalar(&input, &mut expected);
            assert_eq!(actual.len(), expected.len(), "len={len}");
            assert_eq!(actual[0], 0x55);
            for (idx, (&a, &e)) in actual[1..]
                .as_chunks::<2>()
                .0
                .iter()
                .zip(expected[1..].as_chunks::<2>().0.iter())
                .enumerate()
            {
                let a_bits = u16::from_le_bytes(a);
                let e_bits = u16::from_le_bytes(e);
                if input[idx].is_nan() {
                    assert_eq!(a_bits & 0x7c00, 0x7c00);
                    assert_ne!(a_bits & 0x03ff, 0);
                } else {
                    assert_eq!(
                        a_bits, e_bits,
                        "encode mismatch len={len} idx={idx} val={}",
                        input[idx]
                    );
                }
            }
        }
    }
}
