// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! First+last-byte SIMD zero-allocation ASCII case-insensitive substring matching.
//!
//! Used by `contains_lowercase_needle` when both haystack and pre-lowercased
//! needle are ASCII, replacing the O(N*M) scalar `windows().any()` scan.

#[inline]
pub(super) fn contains_ascii_lowercase(haystack: &[u8], lower_needle: &[u8]) -> bool {
    debug_assert!(
        lower_needle.iter().all(|b| !b.is_ascii_uppercase()),
        "lower_needle must already be ASCII lowercase"
    );
    let nlen = lower_needle.len();
    if nlen == 0 {
        return true;
    }
    if nlen > haystack.len() {
        return false;
    }
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    if haystack.len() >= 16
        && (cfg!(target_feature = "neon") || std::arch::is_aarch64_feature_detected!("neon"))
    {
        // SAFETY: NEON support verified and `nlen >= 1`.
        return unsafe { neon::contains_ascii_lower(haystack, lower_needle) };
    }
    #[cfg(all(target_arch = "x86_64", target_endian = "little"))]
    if haystack.len() >= 32
        && (cfg!(target_feature = "avx2") || std::is_x86_feature_detected!("avx2"))
    {
        // SAFETY: AVX2 support verified and `nlen >= 1`.
        return unsafe { avx2::contains_ascii_lower(haystack, lower_needle) };
    }
    scalar_contains_ascii_lower(haystack, lower_needle)
}

#[inline]
fn scalar_contains_ascii_lower(haystack: &[u8], lower_needle: &[u8]) -> bool {
    let nlen = lower_needle.len();
    if nlen == 1 {
        let target = lower_needle[0];
        return haystack.iter().any(|b| b.to_ascii_lowercase() == target);
    }
    let first = lower_needle[0];
    let last = lower_needle[nlen - 1];
    let limit = haystack.len() - nlen + 1;
    let middle = &lower_needle[1..nlen - 1];
    for i in 0..limit {
        if haystack[i].to_ascii_lowercase() == first
            && haystack[i + nlen - 1].to_ascii_lowercase() == last
            && haystack[i + 1..i + nlen - 1].eq_ignore_ascii_case(middle)
        {
            return true;
        }
    }
    false
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
mod neon {
    use super::scalar_contains_ascii_lower;
    use std::arch::aarch64::*;

    #[target_feature(enable = "neon")]
    #[inline]
    unsafe fn movemask_u8(cmp: uint8x16_t, weights: uint8x16_t) -> u16 {
        let masked = vandq_u8(cmp, weights);
        let lo = vaddv_u8(vget_low_u8(masked));
        let hi = vaddv_u8(vget_high_u8(masked));
        u16::from(lo) | (u16::from(hi) << 8)
    }

    #[target_feature(enable = "neon")]
    #[inline]
    unsafe fn ascii_to_lower(v: uint8x16_t) -> uint8x16_t {
        let ge_a = vcgeq_u8(v, vdupq_n_u8(b'A'));
        let le_z = vcleq_u8(v, vdupq_n_u8(b'Z'));
        let is_upper = vandq_u8(ge_a, le_z);
        vorrq_u8(v, vandq_u8(is_upper, vdupq_n_u8(0x20)))
    }

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn contains_ascii_lower(haystack: &[u8], lower_needle: &[u8]) -> bool {
        let hlen = haystack.len();
        let nlen = lower_needle.len();
        let hptr = haystack.as_ptr();
        let vfirst = vdupq_n_u8(lower_needle[0]);
        if nlen == 1 {
            let mut i = 0;
            while i + 16 <= hlen {
                // SAFETY: `i + 16 <= hlen` guarantees 16 readable bytes.
                let block = unsafe { ascii_to_lower(vld1q_u8(hptr.add(i))) };
                if vmaxvq_u8(vceqq_u8(block, vfirst)) != 0 {
                    return true;
                }
                i += 16;
            }
            return scalar_contains_ascii_lower(&haystack[i..], lower_needle);
        }
        let vlast = vdupq_n_u8(lower_needle[nlen - 1]);
        let weight_arr: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128];
        // SAFETY: constant array holds 16 initialized bytes.
        let weights = unsafe { vld1q_u8(weight_arr.as_ptr()) };
        let last_off = nlen - 1;
        let middle = &lower_needle[1..last_off];
        let mut i = 0;
        while i + last_off + 16 <= hlen {
            // SAFETY: both 16-byte loads stay within `haystack[..hlen]`.
            let (first_blk, last_blk) = unsafe {
                (
                    ascii_to_lower(vld1q_u8(hptr.add(i))),
                    ascii_to_lower(vld1q_u8(hptr.add(i + last_off))),
                )
            };
            let both = vandq_u8(vceqq_u8(first_blk, vfirst), vceqq_u8(last_blk, vlast));
            if vmaxvq_u8(both) != 0 {
                // SAFETY: NEON feature enabled on caller.
                let mut mask = unsafe { movemask_u8(both, weights) };
                while mask != 0 {
                    let off = mask.trailing_zeros() as usize;
                    if nlen == 2
                        || haystack[i + off + 1..i + off + last_off].eq_ignore_ascii_case(middle)
                    {
                        return true;
                    }
                    mask &= mask - 1;
                }
            }
            i += 16;
        }
        if i + nlen <= hlen {
            scalar_contains_ascii_lower(&haystack[i..], lower_needle)
        } else {
            false
        }
    }
}

#[cfg(all(target_arch = "x86_64", target_endian = "little"))]
mod avx2 {
    use super::scalar_contains_ascii_lower;
    use std::arch::x86_64::*;

    #[target_feature(enable = "avx2")]
    #[inline]
    unsafe fn ascii_to_lower(v: __m256i) -> __m256i {
        let gt_at = _mm256_cmpgt_epi8(v, _mm256_set1_epi8((b'A' - 1) as i8));
        let lt_br = _mm256_cmpgt_epi8(_mm256_set1_epi8((b'Z' + 1) as i8), v);
        let is_upper = _mm256_and_si256(gt_at, lt_br);
        _mm256_or_si256(v, _mm256_and_si256(is_upper, _mm256_set1_epi8(0x20)))
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn contains_ascii_lower(haystack: &[u8], lower_needle: &[u8]) -> bool {
        let hlen = haystack.len();
        let nlen = lower_needle.len();
        let hptr = haystack.as_ptr();
        let vfirst = _mm256_set1_epi8(lower_needle[0] as i8);
        if nlen == 1 {
            let mut i = 0;
            while i + 32 <= hlen {
                // SAFETY: `i + 32 <= hlen` guarantees 32 readable bytes.
                let block =
                    unsafe { ascii_to_lower(_mm256_loadu_si256(hptr.add(i).cast::<__m256i>())) };
                if _mm256_movemask_epi8(_mm256_cmpeq_epi8(block, vfirst)) != 0 {
                    return true;
                }
                i += 32;
            }
            return scalar_contains_ascii_lower(&haystack[i..], lower_needle);
        }
        let vlast = _mm256_set1_epi8(lower_needle[nlen - 1] as i8);
        let last_off = nlen - 1;
        let middle = &lower_needle[1..last_off];
        let mut i = 0;
        while i + last_off + 32 <= hlen {
            // SAFETY: both 32-byte loads stay within `haystack[..hlen]`.
            let (first_blk, last_blk) = unsafe {
                (
                    ascii_to_lower(_mm256_loadu_si256(hptr.add(i).cast::<__m256i>())),
                    ascii_to_lower(_mm256_loadu_si256(hptr.add(i + last_off).cast::<__m256i>())),
                )
            };
            let both = _mm256_and_si256(
                _mm256_cmpeq_epi8(first_blk, vfirst),
                _mm256_cmpeq_epi8(last_blk, vlast),
            );
            let mut mask = _mm256_movemask_epi8(both) as u32;
            while mask != 0 {
                let off = mask.trailing_zeros() as usize;
                if nlen == 2
                    || haystack[i + off + 1..i + off + last_off].eq_ignore_ascii_case(middle)
                {
                    return true;
                }
                mask &= mask - 1;
            }
            i += 32;
        }
        if i + nlen <= hlen {
            scalar_contains_ascii_lower(&haystack[i..], lower_needle)
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simd_contains_ascii_lowercase_matches_reference_without_allocating() {
        let needles: &[&str] = &["", "q", "ab", "hello", "hawdb_search_token"];
        for hlen in [0usize, 1, 2, 15, 16, 17, 31, 32, 33, 65, 129] {
            let mut mixed = vec![b'M'; hlen];
            for (idx, b) in mixed.iter_mut().enumerate() {
                *b = if idx % 2 == 0 { b'A' } else { b'b' };
            }
            let mixed_str = std::str::from_utf8(&mixed).unwrap();
            for &needle in needles {
                assert_eq!(
                    contains_ascii_lowercase(&mixed, needle.as_bytes()),
                    mixed_str.to_ascii_lowercase().contains(needle),
                    "mixed hlen={hlen} needle={needle:?}"
                );
                if !needle.is_empty() && needle.len() <= hlen {
                    let upper: Vec<u8> = needle.bytes().map(|b| b.to_ascii_uppercase()).collect();
                    for pos in [0, hlen / 2, hlen - needle.len()] {
                        if pos + needle.len() <= hlen {
                            let mut buf = vec![b'Z'; hlen];
                            if pos > 0 {
                                buf[0] = upper[0];
                            }
                            buf[pos..pos + needle.len()].copy_from_slice(&upper);
                            assert!(
                                contains_ascii_lowercase(&buf, needle.as_bytes()),
                                "expected case-insensitive match hlen={hlen} pos={pos} needle={needle:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    #[ignore = "manual release SIMD substring benchmark"]
    fn simd_contains_benchmark() {
        use std::hint::black_box;
        use std::time::Instant;

        let haystacks: Vec<String> = (0..1024)
            .map(|i| {
                format!(
                    "Nowledge Mem Workspace Document #{i:04}: architecture notes on embedded graph storage, compression, and vector indexes."
                )
            })
            .collect();
        let lower_needle = "vector indexes";

        let t0 = Instant::now();
        let mut hits_win = 0usize;
        for _ in 0..50 {
            for h in &haystacks {
                let hb = black_box(h.as_bytes());
                let nb = black_box(lower_needle.as_bytes());
                if hb
                    .windows(nb.len())
                    .any(|w| w.iter().zip(nb).all(|(a, b)| a.to_ascii_lowercase() == *b))
                {
                    hits_win += 1;
                }
            }
        }
        let win_us = t0.elapsed().as_micros() / 50;

        let t1 = Instant::now();
        let mut hits_ci_simd = 0usize;
        for _ in 0..50 {
            for h in &haystacks {
                if contains_ascii_lowercase(
                    black_box(h.as_bytes()),
                    black_box(lower_needle.as_bytes()),
                ) {
                    hits_ci_simd += 1;
                }
            }
        }
        let ci_simd_us = t1.elapsed().as_micros() / 50;
        assert_eq!(hits_win, hits_ci_simd);

        println!("CONTAINS_CI_1K windows_us={win_us} simd_us={ci_simd_us}");
    }
}
