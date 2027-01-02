// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Portable + NEON/AVX2 SIMD comparison kernels for 64-row columnar chunks.
//!
//! Each kernel evaluates a comparison across up to 64 contiguous values and
//! returns a 64-bit mask where bit `i` is set iff `values[i]` matches.
//! Floating-point comparisons apply the exact IEEE-754 `total_cmp` order key
//! (`bits ^ (((bits >> 63) as u64 >> 1) as i64)`) in SIMD integer registers so
//! `-0.0`, `+0.0`, `±inf`, and `NaN` match scalar `f64::total_cmp` bit-for-bit.

use super::float_total_order_key;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SimdCmpOp {
    Eq,
    Lt,
    Lte,
    Gt,
    Gte,
}

#[inline]
pub(super) fn compare_i64_chunk(values: &[i64], expected: i64, op: SimdCmpOp) -> u64 {
    debug_assert!(values.len() <= 64);
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    if values.len() == 64
        && (cfg!(target_feature = "neon") || std::arch::is_aarch64_feature_detected!("neon"))
    {
        // SAFETY: NEON support was verified and slice holds exactly 64 elements.
        return unsafe { neon::compare_i64_64(values.as_ptr(), expected, op) };
    }
    #[cfg(all(target_arch = "x86_64", target_endian = "little"))]
    if values.len() == 64
        && (cfg!(target_feature = "avx2") || std::is_x86_feature_detected!("avx2"))
    {
        // SAFETY: AVX2 support was verified and slice holds exactly 64 elements.
        return unsafe { avx2::compare_i64_64(values.as_ptr(), expected, op) };
    }
    scalar_compare_i64(values, expected, op)
}

#[inline]
pub(super) fn compare_f64_total_chunk(values: &[f64], expected_key: i64, op: SimdCmpOp) -> u64 {
    debug_assert!(values.len() <= 64);
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    if values.len() == 64
        && (cfg!(target_feature = "neon") || std::arch::is_aarch64_feature_detected!("neon"))
    {
        // SAFETY: NEON support was verified and slice holds exactly 64 elements.
        return unsafe { neon::compare_f64_total_64(values.as_ptr(), expected_key, op) };
    }
    #[cfg(all(target_arch = "x86_64", target_endian = "little"))]
    if values.len() == 64
        && (cfg!(target_feature = "avx2") || std::is_x86_feature_detected!("avx2"))
    {
        // SAFETY: AVX2 support was verified and slice holds exactly 64 elements.
        return unsafe { avx2::compare_f64_total_64(values.as_ptr(), expected_key, op) };
    }
    scalar_compare_f64_total(values, expected_key, op)
}

#[inline]
pub(super) fn compare_bool_chunk(values: &[u8], expected: u8) -> u64 {
    debug_assert!(values.len() <= 64);
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    if values.len() == 64
        && (cfg!(target_feature = "neon") || std::arch::is_aarch64_feature_detected!("neon"))
    {
        // SAFETY: NEON support was verified and slice holds exactly 64 bytes.
        return unsafe { neon::compare_bool_64(values.as_ptr(), expected) };
    }
    #[cfg(all(target_arch = "x86_64", target_endian = "little"))]
    if values.len() == 64
        && (cfg!(target_feature = "avx2") || std::is_x86_feature_detected!("avx2"))
    {
        // SAFETY: AVX2 support was verified and slice holds exactly 64 bytes.
        return unsafe { avx2::compare_bool_64(values.as_ptr(), expected) };
    }
    scalar_compare_bool(values, expected)
}

#[inline]
pub(super) fn scalar_compare_i64(values: &[i64], expected: i64, op: SimdCmpOp) -> u64 {
    let mut mask = 0u64;
    match op {
        SimdCmpOp::Eq => {
            for (bit, &v) in values.iter().enumerate() {
                mask |= u64::from(v == expected) << bit;
            }
        }
        SimdCmpOp::Lt => {
            for (bit, &v) in values.iter().enumerate() {
                mask |= u64::from(v < expected) << bit;
            }
        }
        SimdCmpOp::Lte => {
            for (bit, &v) in values.iter().enumerate() {
                mask |= u64::from(v <= expected) << bit;
            }
        }
        SimdCmpOp::Gt => {
            for (bit, &v) in values.iter().enumerate() {
                mask |= u64::from(v > expected) << bit;
            }
        }
        SimdCmpOp::Gte => {
            for (bit, &v) in values.iter().enumerate() {
                mask |= u64::from(v >= expected) << bit;
            }
        }
    }
    mask
}

#[inline]
pub(super) fn scalar_compare_f64_total(values: &[f64], expected_key: i64, op: SimdCmpOp) -> u64 {
    let mut mask = 0u64;
    match op {
        SimdCmpOp::Eq => {
            for (bit, &v) in values.iter().enumerate() {
                mask |= u64::from(float_total_order_key(v) == expected_key) << bit;
            }
        }
        SimdCmpOp::Lt => {
            for (bit, &v) in values.iter().enumerate() {
                mask |= u64::from(float_total_order_key(v) < expected_key) << bit;
            }
        }
        SimdCmpOp::Lte => {
            for (bit, &v) in values.iter().enumerate() {
                mask |= u64::from(float_total_order_key(v) <= expected_key) << bit;
            }
        }
        SimdCmpOp::Gt => {
            for (bit, &v) in values.iter().enumerate() {
                mask |= u64::from(float_total_order_key(v) > expected_key) << bit;
            }
        }
        SimdCmpOp::Gte => {
            for (bit, &v) in values.iter().enumerate() {
                mask |= u64::from(float_total_order_key(v) >= expected_key) << bit;
            }
        }
    }
    mask
}

#[inline]
pub(super) fn scalar_compare_bool(values: &[u8], expected: u8) -> u64 {
    let mut mask = 0u64;
    for (bit, &v) in values.iter().enumerate() {
        mask |= u64::from(v == expected) << bit;
    }
    mask
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
mod neon {
    use super::SimdCmpOp;
    use std::arch::aarch64::*;

    #[target_feature(enable = "neon")]
    #[inline]
    unsafe fn cmp_pair<const OP: u8>(v: int64x2_t, exp: int64x2_t) -> uint64x2_t {
        match OP {
            0 => vceqq_s64(v, exp),
            1 => vcltq_s64(v, exp),
            2 => vcleq_s64(v, exp),
            3 => vcgtq_s64(v, exp),
            _ => vcgeq_s64(v, exp),
        }
    }

    #[target_feature(enable = "neon")]
    #[inline]
    unsafe fn pack_four_masks(
        c0: uint64x2_t,
        c1: uint64x2_t,
        c2: uint64x2_t,
        c3: uint64x2_t,
        weights: uint16x8_t,
    ) -> u64 {
        let p01 = vuzp1q_u32(vreinterpretq_u32_u64(c0), vreinterpretq_u32_u64(c1));
        let p23 = vuzp1q_u32(vreinterpretq_u32_u64(c2), vreinterpretq_u32_u64(c3));
        let p = vuzp1q_u16(vreinterpretq_u16_u32(p01), vreinterpretq_u16_u32(p23));
        u64::from(vaddvq_u16(vandq_u16(p, weights)))
    }

    #[target_feature(enable = "neon")]
    unsafe fn compare_i64_64_op<const OP: u8>(ptr: *const i64, expected: i64) -> u64 {
        let exp = vdupq_n_s64(expected);
        let weight_arr: [u16; 8] = [1, 2, 4, 8, 16, 32, 64, 128];
        // SAFETY: constant array has 8 initialized u16 lanes.
        let weights = unsafe { vld1q_u16(weight_arr.as_ptr()) };
        let mut mask = 0u64;
        for group in 0..8usize {
            let base = group * 8;
            // SAFETY: caller guarantees 64 readable i64 elements from `ptr`.
            let (v0, v1, v2, v3) = unsafe {
                (
                    vld1q_s64(ptr.add(base)),
                    vld1q_s64(ptr.add(base + 2)),
                    vld1q_s64(ptr.add(base + 4)),
                    vld1q_s64(ptr.add(base + 6)),
                )
            };
            // SAFETY: NEON feature enabled on caller.
            let byte = unsafe {
                pack_four_masks(
                    cmp_pair::<OP>(v0, exp),
                    cmp_pair::<OP>(v1, exp),
                    cmp_pair::<OP>(v2, exp),
                    cmp_pair::<OP>(v3, exp),
                    weights,
                )
            };
            mask |= byte << base;
        }
        mask
    }

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn compare_i64_64(ptr: *const i64, expected: i64, op: SimdCmpOp) -> u64 {
        // SAFETY: caller established NEON support and 64 readable i64 elements.
        unsafe {
            match op {
                SimdCmpOp::Eq => compare_i64_64_op::<0>(ptr, expected),
                SimdCmpOp::Lt => compare_i64_64_op::<1>(ptr, expected),
                SimdCmpOp::Lte => compare_i64_64_op::<2>(ptr, expected),
                SimdCmpOp::Gt => compare_i64_64_op::<3>(ptr, expected),
                SimdCmpOp::Gte => compare_i64_64_op::<4>(ptr, expected),
            }
        }
    }

    #[target_feature(enable = "neon")]
    #[inline]
    unsafe fn f64_total_key_pair(v: float64x2_t) -> int64x2_t {
        let bits = vreinterpretq_s64_f64(v);
        let sign = vshrq_n_s64::<63>(bits);
        let flip = vreinterpretq_s64_u64(vshrq_n_u64::<1>(vreinterpretq_u64_s64(sign)));
        veorq_s64(bits, flip)
    }

    #[target_feature(enable = "neon")]
    unsafe fn compare_f64_total_64_op<const OP: u8>(ptr: *const f64, expected_key: i64) -> u64 {
        let exp = vdupq_n_s64(expected_key);
        let weight_arr: [u16; 8] = [1, 2, 4, 8, 16, 32, 64, 128];
        // SAFETY: constant array has 8 initialized u16 lanes.
        let weights = unsafe { vld1q_u16(weight_arr.as_ptr()) };
        let mut mask = 0u64;
        for group in 0..8usize {
            let base = group * 8;
            // SAFETY: caller guarantees 64 readable f64 elements from `ptr`.
            let (v0, v1, v2, v3) = unsafe {
                (
                    f64_total_key_pair(vld1q_f64(ptr.add(base))),
                    f64_total_key_pair(vld1q_f64(ptr.add(base + 2))),
                    f64_total_key_pair(vld1q_f64(ptr.add(base + 4))),
                    f64_total_key_pair(vld1q_f64(ptr.add(base + 6))),
                )
            };
            // SAFETY: NEON feature enabled on caller.
            let byte = unsafe {
                pack_four_masks(
                    cmp_pair::<OP>(v0, exp),
                    cmp_pair::<OP>(v1, exp),
                    cmp_pair::<OP>(v2, exp),
                    cmp_pair::<OP>(v3, exp),
                    weights,
                )
            };
            mask |= byte << base;
        }
        mask
    }

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn compare_f64_total_64(
        ptr: *const f64,
        expected_key: i64,
        op: SimdCmpOp,
    ) -> u64 {
        // SAFETY: caller established NEON support and 64 readable f64 elements.
        unsafe {
            match op {
                SimdCmpOp::Eq => compare_f64_total_64_op::<0>(ptr, expected_key),
                SimdCmpOp::Lt => compare_f64_total_64_op::<1>(ptr, expected_key),
                SimdCmpOp::Lte => compare_f64_total_64_op::<2>(ptr, expected_key),
                SimdCmpOp::Gt => compare_f64_total_64_op::<3>(ptr, expected_key),
                SimdCmpOp::Gte => compare_f64_total_64_op::<4>(ptr, expected_key),
            }
        }
    }

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn compare_bool_64(ptr: *const u8, expected: u8) -> u64 {
        let exp = vdupq_n_u8(expected);
        let bit_weights: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128];
        // SAFETY: constant array has 16 initialized bytes.
        let weights = unsafe { vld1q_u8(bit_weights.as_ptr()) };
        // SAFETY: caller guarantees 64 readable bytes from `ptr`.
        let (b0, b1, b2, b3) = unsafe {
            (
                vandq_u8(vceqq_u8(vld1q_u8(ptr), exp), weights),
                vandq_u8(vceqq_u8(vld1q_u8(ptr.add(16)), exp), weights),
                vandq_u8(vceqq_u8(vld1q_u8(ptr.add(32)), exp), weights),
                vandq_u8(vceqq_u8(vld1q_u8(ptr.add(48)), exp), weights),
            )
        };
        // Pairwise-add collapses 64 weighted match bytes directly into 8 mask bytes.
        let s0 = vpaddq_u8(b0, b1);
        let s1 = vpaddq_u8(b2, b3);
        let s2 = vpaddq_u8(s0, s1);
        let packed = vpaddq_u8(s2, s2);
        vgetq_lane_u64::<0>(vreinterpretq_u64_u8(packed))
    }
}

#[cfg(all(target_arch = "x86_64", target_endian = "little"))]
mod avx2 {
    use super::SimdCmpOp;
    use std::arch::x86_64::*;

    #[target_feature(enable = "avx2")]
    #[inline]
    unsafe fn cmp_quad<const OP: u8>(v: __m256i, exp: __m256i) -> u64 {
        let cmp = match OP {
            0 => _mm256_cmpeq_epi64(v, exp),
            1 => _mm256_cmpgt_epi64(exp, v),
            2 => _mm256_xor_si256(_mm256_cmpgt_epi64(v, exp), _mm256_set1_epi64x(-1)),
            3 => _mm256_cmpgt_epi64(v, exp),
            _ => _mm256_xor_si256(_mm256_cmpgt_epi64(exp, v), _mm256_set1_epi64x(-1)),
        };
        (_mm256_movemask_pd(_mm256_castsi256_pd(cmp)) as u32) as u64
    }

    #[target_feature(enable = "avx2")]
    unsafe fn compare_i64_64_op<const OP: u8>(ptr: *const i64, expected: i64) -> u64 {
        let exp = _mm256_set1_epi64x(expected);
        let mut mask = 0u64;
        for group in 0..16usize {
            let base = group * 4;
            // SAFETY: caller guarantees 64 readable i64 elements from `ptr`.
            let v = unsafe { _mm256_loadu_si256(ptr.add(base).cast::<__m256i>()) };
            // SAFETY: AVX2 enabled on caller.
            mask |= unsafe { cmp_quad::<OP>(v, exp) } << base;
        }
        mask
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn compare_i64_64(ptr: *const i64, expected: i64, op: SimdCmpOp) -> u64 {
        // SAFETY: caller established AVX2 support and 64 readable i64 elements.
        unsafe {
            match op {
                SimdCmpOp::Eq => compare_i64_64_op::<0>(ptr, expected),
                SimdCmpOp::Lt => compare_i64_64_op::<1>(ptr, expected),
                SimdCmpOp::Lte => compare_i64_64_op::<2>(ptr, expected),
                SimdCmpOp::Gt => compare_i64_64_op::<3>(ptr, expected),
                SimdCmpOp::Gte => compare_i64_64_op::<4>(ptr, expected),
            }
        }
    }

    #[target_feature(enable = "avx2")]
    unsafe fn compare_f64_total_64_op<const OP: u8>(ptr: *const f64, expected_key: i64) -> u64 {
        let exp = _mm256_set1_epi64x(expected_key);
        let zero = _mm256_setzero_si256();
        let mut mask = 0u64;
        for group in 0..16usize {
            let base = group * 4;
            // SAFETY: caller guarantees 64 readable f64 elements from `ptr`.
            let bits = unsafe { _mm256_loadu_si256(ptr.add(base).cast::<__m256i>()) };
            let neg_mask = _mm256_cmpgt_epi64(zero, bits);
            let flip = _mm256_srli_epi64::<1>(neg_mask);
            let key = _mm256_xor_si256(bits, flip);
            // SAFETY: AVX2 enabled on caller.
            mask |= unsafe { cmp_quad::<OP>(key, exp) } << base;
        }
        mask
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn compare_f64_total_64(
        ptr: *const f64,
        expected_key: i64,
        op: SimdCmpOp,
    ) -> u64 {
        // SAFETY: caller established AVX2 support and 64 readable f64 elements.
        unsafe {
            match op {
                SimdCmpOp::Eq => compare_f64_total_64_op::<0>(ptr, expected_key),
                SimdCmpOp::Lt => compare_f64_total_64_op::<1>(ptr, expected_key),
                SimdCmpOp::Lte => compare_f64_total_64_op::<2>(ptr, expected_key),
                SimdCmpOp::Gt => compare_f64_total_64_op::<3>(ptr, expected_key),
                SimdCmpOp::Gte => compare_f64_total_64_op::<4>(ptr, expected_key),
            }
        }
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn compare_bool_64(ptr: *const u8, expected: u8) -> u64 {
        let exp = _mm256_set1_epi8(expected as i8);
        // SAFETY: caller guarantees 64 readable bytes from `ptr` and AVX2 is enabled.
        let lo = unsafe {
            _mm256_movemask_epi8(_mm256_cmpeq_epi8(
                _mm256_loadu_si256(ptr.cast::<__m256i>()),
                exp,
            )) as u32 as u64
        };
        // SAFETY: caller guarantees 64 readable bytes from `ptr`, so `ptr.add(32)` has 32 readable bytes and AVX2 is enabled.
        let hi = unsafe {
            _mm256_movemask_epi8(_mm256_cmpeq_epi8(
                _mm256_loadu_si256(ptr.add(32).cast::<__m256i>()),
                exp,
            )) as u32 as u64
        };
        lo | (hi << 32)
    }
}

/// Counts set bits in the logical AND of two 64-bit word bitmaps up to `len` rows.
#[inline]
pub(super) fn count_bitmap_and(left: &[u64], right: &[u64], len: usize) -> usize {
    if len == 0 {
        return 0;
    }
    let full_words = len / u64::BITS as usize;
    let rem_bits = len % u64::BITS as usize;
    let mut total = 0usize;
    let common_full = full_words.min(left.len()).min(right.len());
    for i in 0..common_full {
        total += (left[i] & right[i]).count_ones() as usize;
    }
    if rem_bits != 0
        && let (Some(&l), Some(&r)) = (left.get(full_words), right.get(full_words))
    {
        let tail_mask = (1u64 << rem_bits) - 1;
        total += (l & r & tail_mask).count_ones() as usize;
    }
    total
}

/// Error returned when a columnar `i64` sum overflows signed 64-bit bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Int64SumOverflow;

/// Sums a contiguous `i64` slice with exact left-to-right overflow semantics.
///
/// Processes 64-element blocks with AVX2 (x86_64) or NEON (aarch64) when every
/// element satisfies `|v| < 2^56` and `|running_sum| < 2^61` (so no partial
/// sum in any order can possibly overflow `i64`), falling back to exact
/// left-to-right `checked_add` for any block that approaches the `i64` bounds.
/// Returns `Ok(None)` for an empty slice and `Err(Int64SumOverflow)` on overflow.
pub fn sum_i64_slice(values: &[i64]) -> std::result::Result<Option<i64>, Int64SumOverflow> {
    if values.is_empty() {
        return Ok(None);
    }
    let mut sum = 0i64;
    let mut offset = 0usize;
    #[cfg(all(target_arch = "x86_64", target_endian = "little"))]
    let use_avx2 = cfg!(target_feature = "avx2") || std::is_x86_feature_detected!("avx2");
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    let use_neon = cfg!(target_feature = "neon") || std::arch::is_aarch64_feature_detected!("neon");

    while offset + 64 <= values.len() {
        let chunk = &values[offset..offset + 64];
        if sum.unsigned_abs() < (1u64 << 61) {
            #[cfg(all(target_arch = "x86_64", target_endian = "little"))]
            if use_avx2 {
                // SAFETY: AVX2 verified and `chunk.len() == 64`.
                if let Some(chunk_sum) = unsafe { sum_i64_64_safe_avx2(chunk.as_ptr()) } {
                    sum += chunk_sum;
                    offset += 64;
                    continue;
                }
            }
            #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
            if use_neon {
                // SAFETY: NEON verified and `chunk.len() == 64`.
                if let Some(chunk_sum) = unsafe { sum_i64_64_safe_neon(chunk.as_ptr()) } {
                    sum += chunk_sum;
                    offset += 64;
                    continue;
                }
            }
        }
        for &value in chunk {
            sum = sum.checked_add(value).ok_or(Int64SumOverflow)?;
        }
        offset += 64;
    }
    for &value in &values[offset..] {
        sum = sum.checked_add(value).ok_or(Int64SumOverflow)?;
    }
    Ok(Some(sum))
}

/// Sums `i64` values selected by a 64-bit word bitmap (`len` rows) with exact
/// left-to-right overflow semantics, using word-level bit iteration.
pub fn sum_i64_bitmap(
    values: &[i64],
    words: &[u64],
    len: usize,
) -> std::result::Result<Option<i64>, Int64SumOverflow> {
    let limit = len.min(values.len());
    if limit == 0 {
        return Ok(None);
    }
    let full_words = limit / u64::BITS as usize;
    let rem_bits = limit % u64::BITS as usize;
    let mut sum = None::<i64>;

    for (word_idx, &word) in words.iter().take(full_words).enumerate() {
        if word == 0 {
            continue;
        }
        let base = word_idx * u64::BITS as usize;
        if word == u64::MAX {
            let chunk_sum = sum_i64_slice(&values[base..base + 64])?;
            if let Some(chunk_sum) = chunk_sum {
                sum = Some(
                    sum.unwrap_or(0)
                        .checked_add(chunk_sum)
                        .ok_or(Int64SumOverflow)?,
                );
            }
            continue;
        }
        let mut bits = word;
        while bits != 0 {
            let row = base + bits.trailing_zeros() as usize;
            sum = Some(
                sum.unwrap_or(0)
                    .checked_add(values[row])
                    .ok_or(Int64SumOverflow)?,
            );
            bits &= bits - 1;
        }
    }
    if rem_bits != 0
        && let Some(&word) = words.get(full_words)
    {
        let mut bits = word & ((1u64 << rem_bits) - 1);
        let base = full_words * u64::BITS as usize;
        while bits != 0 {
            let row = base + bits.trailing_zeros() as usize;
            sum = Some(
                sum.unwrap_or(0)
                    .checked_add(values[row])
                    .ok_or(Int64SumOverflow)?,
            );
            bits &= bits - 1;
        }
    }
    Ok(sum)
}

/// Sums `i64` values selected by the logical AND of two 64-bit word bitmaps.
pub(super) fn sum_i64_bitmap_and(
    values: &[i64],
    left: &[u64],
    right: &[u64],
    len: usize,
) -> std::result::Result<Option<i64>, Int64SumOverflow> {
    let limit = len.min(values.len());
    if limit == 0 {
        return Ok(None);
    }
    let full_words = limit / u64::BITS as usize;
    let rem_bits = limit % u64::BITS as usize;
    let mut sum = None::<i64>;

    let common_full = full_words.min(left.len()).min(right.len());
    for word_idx in 0..common_full {
        let word = left[word_idx] & right[word_idx];
        if word == 0 {
            continue;
        }
        let base = word_idx * u64::BITS as usize;
        if word == u64::MAX {
            if let Some(chunk_sum) = sum_i64_slice(&values[base..base + 64])? {
                sum = Some(
                    sum.unwrap_or(0)
                        .checked_add(chunk_sum)
                        .ok_or(Int64SumOverflow)?,
                );
            }
            continue;
        }
        let mut bits = word;
        while bits != 0 {
            let row = base + bits.trailing_zeros() as usize;
            sum = Some(
                sum.unwrap_or(0)
                    .checked_add(values[row])
                    .ok_or(Int64SumOverflow)?,
            );
            bits &= bits - 1;
        }
    }
    if rem_bits != 0
        && let (Some(&l), Some(&r)) = (left.get(full_words), right.get(full_words))
    {
        let mut bits = l & r & ((1u64 << rem_bits) - 1);
        let base = full_words * u64::BITS as usize;
        while bits != 0 {
            let row = base + bits.trailing_zeros() as usize;
            sum = Some(
                sum.unwrap_or(0)
                    .checked_add(values[row])
                    .ok_or(Int64SumOverflow)?,
            );
            bits &= bits - 1;
        }
    }
    Ok(sum)
}

#[cfg(all(target_arch = "x86_64", target_endian = "little"))]
#[target_feature(enable = "avx2")]
unsafe fn sum_i64_64_safe_avx2(ptr: *const i64) -> Option<i64> {
    use std::arch::x86_64::*;

    let mut acc0 = _mm256_setzero_si256();
    let mut acc1 = _mm256_setzero_si256();
    let mut abs_or = _mm256_setzero_si256();
    let zero = _mm256_setzero_si256();
    let mut i = 0;
    while i < 64 {
        // SAFETY: caller guarantees 64 readable i64 elements from `ptr`.
        unsafe {
            let v0 = _mm256_loadu_si256(ptr.add(i).cast::<__m256i>());
            let v1 = _mm256_loadu_si256(ptr.add(i + 4).cast::<__m256i>());
            acc0 = _mm256_add_epi64(acc0, v0);
            acc1 = _mm256_add_epi64(acc1, v1);
            // `mask = -1` if `v < 0` else `0`; `v ^ mask` equals `|v|` for `v >= 0`
            // and `|v| - 1` for `v < 0` (including `i64::MIN -> i64::MAX`).
            let m0 = _mm256_cmpgt_epi64(zero, v0);
            let m1 = _mm256_cmpgt_epi64(zero, v1);
            abs_or = _mm256_or_si256(abs_or, _mm256_xor_si256(v0, m0));
            abs_or = _mm256_or_si256(abs_or, _mm256_xor_si256(v1, m1));
        }
        i += 8;
    }
    let mut or_lanes = [0u64; 4];
    // SAFETY: `or_lanes` has 4 u64 elements.
    unsafe {
        _mm256_storeu_si256(or_lanes.as_mut_ptr().cast::<__m256i>(), abs_or);
    }
    if ((or_lanes[0] | or_lanes[1] | or_lanes[2] | or_lanes[3]) >> 56) != 0 {
        return None;
    }
    let total = _mm256_add_epi64(acc0, acc1);
    let mut lanes = [0i64; 4];
    // SAFETY: `lanes` has 4 i64 elements.
    unsafe {
        _mm256_storeu_si256(lanes.as_mut_ptr().cast::<__m256i>(), total);
    }
    Some(lanes[0] + lanes[1] + lanes[2] + lanes[3])
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
unsafe fn sum_i64_64_safe_neon(ptr: *const i64) -> Option<i64> {
    use std::arch::aarch64::*;

    let mut acc0 = vdupq_n_s64(0);
    let mut acc1 = vdupq_n_s64(0);
    let mut abs_or = vdupq_n_u64(0);
    let zero = vdupq_n_s64(0);
    let mut i = 0;
    while i < 64 {
        // SAFETY: caller guarantees 64 readable i64 elements from `ptr`.
        unsafe {
            let v0 = vld1q_s64(ptr.add(i));
            let v1 = vld1q_s64(ptr.add(i + 2));
            acc0 = vaddq_s64(acc0, v0);
            acc1 = vaddq_s64(acc1, v1);
            let m0 = vcltq_s64(v0, zero);
            let m1 = vcltq_s64(v1, zero);
            abs_or = vorrq_u64(abs_or, veorq_u64(vreinterpretq_u64_s64(v0), m0));
            abs_or = vorrq_u64(abs_or, veorq_u64(vreinterpretq_u64_s64(v1), m1));
        }
        i += 4;
    }
    let combined_or = vgetq_lane_u64::<0>(abs_or) | vgetq_lane_u64::<1>(abs_or);
    if (combined_or >> 56) != 0 {
        return None;
    }
    let total = vaddq_s64(acc0, acc1);
    Some(vgetq_lane_s64::<0>(total) + vgetq_lane_s64::<1>(total))
}
