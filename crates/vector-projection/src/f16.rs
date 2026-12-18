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
    for &value in src {
        out.extend_from_slice(&f32_to_f16_bits(value).to_le_bytes());
    }
}

/// Decodes little-endian `f16` bytes into `out` (appended after clearing `out`).
pub fn decode_f16_bytes(bytes: &[u8], out: &mut Vec<f32>) {
    out.clear();
    out.reserve(bytes.len() / 2);
    let (chunks, _) = bytes.as_chunks::<2>();
    for &chunk in chunks {
        out.push(f16_bits_to_f32(u16::from_le_bytes(chunk)));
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
}
