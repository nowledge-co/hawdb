// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::{scalar_coordinate, Input, Mode, Sums};
use std::arch::aarch64::*;

#[target_feature(enable = "neon")]
pub(super) unsafe fn run(left: Input<'_>, right: Input<'_>, mode: Mode, sums: &mut Sums) -> bool {
    // SAFETY: caller established ISA support and equally sized initialized inputs.
    unsafe {
        match mode {
            Mode::Cosine => run_mode::<0>(left, right, sums),
            Mode::PreparedCosine => run_mode::<1>(left, right, sums),
            Mode::Euclidean => run_mode::<2>(left, right, sums),
            Mode::Norm => run_mode::<3>(left, right, sums),
        }
    }
}

/// Scores four right operands at once. Each f64 SIMD lane owns one operand and
/// adds its coordinates in order, so every sum has the exact bits of the
/// one-operand kernel. Returns false on any non-finite coordinate.
#[target_feature(enable = "neon")]
pub(super) unsafe fn run_four<const EUCLIDEAN: bool>(
    left: Input<'_>,
    right: [Input<'_>; 4],
    sums: &mut [Sums; 4],
) -> bool {
    let mut first = [0.0; 4];
    let mut second = [0.0; 4];
    for lane in 0..4 {
        first[lane] = if EUCLIDEAN {
            sums[lane].squared
        } else {
            sums[lane].dot
        };
        second[lane] = sums[lane].right;
    }
    // SAFETY: each two-element slice holds one initialized float64x2_t register.
    let (mut first_lo, mut first_hi, mut second_lo, mut second_hi) = unsafe {
        (
            vld1q_f64(first.as_ptr()),
            vld1q_f64(first.as_ptr().add(2)),
            vld1q_f64(second.as_ptr()),
            vld1q_f64(second.as_ptr().add(2)),
        )
    };
    let exponent = vdupq_n_u32(0x7f80_0000);
    let mut any_invalid = vdupq_n_u32(0);
    let is_invalid =
        |value: float32x4_t| vceqq_u32(vandq_u32(vreinterpretq_u32_f32(value), exponent), exponent);
    let mut index = 0;
    while index + 4 <= left.len() {
        // SAFETY: four-coordinate unaligned loads stay inside the equally sized
        // blocks without forming aligned references to byte-backed inputs.
        let (l, r) = unsafe {
            (
                vld1q_f32(left.as_ptr().add(index)),
                right.map(|input| vld1q_f32(input.as_ptr().add(index))),
            )
        };
        let invalid = vorrq_u32(
            vorrq_u32(
                vorrq_u32(is_invalid(r[0]), is_invalid(r[1])),
                vorrq_u32(is_invalid(r[2]), is_invalid(r[3])),
            ),
            is_invalid(l),
        );
        any_invalid = vorrq_u32(any_invalid, invalid);
        // Transpose pairs (r0, r1) and (r2, r3) so low/high halves feed
        // vcvt_f64_f32 / vcvt_high_f64_f32 directly without a second shuffle stage:
        //   t0 = [r0[0], r1[0], r0[2], r1[2]], t2 = [r2[0], r3[0], r2[2], r3[2]]
        //   t1 = [r0[1], r1[1], r0[3], r1[3]], t3 = [r2[1], r3[1], r2[3], r3[3]]
        let t0 = vtrn1q_f32(r[0], r[1]);
        let t1 = vtrn2q_f32(r[0], r[1]);
        let t2 = vtrn1q_f32(r[2], r[3]);
        let t3 = vtrn2q_f32(r[2], r[3]);

        let l_lo = vcvt_f64_f32(vget_low_f32(l));
        let l_hi = vcvt_high_f64_f32(l);

        // Coordinate 0..3 in strict coordinate order, no FMA or reordering.
        let coords = [
            (
                vdupq_laneq_f64::<0>(l_lo),
                vcvt_f64_f32(vget_low_f32(t0)),
                vcvt_f64_f32(vget_low_f32(t2)),
            ),
            (
                vdupq_laneq_f64::<1>(l_lo),
                vcvt_f64_f32(vget_low_f32(t1)),
                vcvt_f64_f32(vget_low_f32(t3)),
            ),
            (
                vdupq_laneq_f64::<0>(l_hi),
                vcvt_high_f64_f32(t0),
                vcvt_high_f64_f32(t2),
            ),
            (
                vdupq_laneq_f64::<1>(l_hi),
                vcvt_high_f64_f32(t1),
                vcvt_high_f64_f32(t3),
            ),
        ];
        for (l_col, r_lo, r_hi) in coords {
            if EUCLIDEAN {
                let d_lo = vsubq_f64(l_col, r_lo);
                let d_hi = vsubq_f64(l_col, r_hi);
                first_lo = vaddq_f64(first_lo, vmulq_f64(d_lo, d_lo));
                first_hi = vaddq_f64(first_hi, vmulq_f64(d_hi, d_hi));
            } else {
                first_lo = vaddq_f64(first_lo, vmulq_f64(l_col, r_lo));
                first_hi = vaddq_f64(first_hi, vmulq_f64(l_col, r_hi));
                second_lo = vaddq_f64(second_lo, vmulq_f64(r_lo, r_lo));
                second_hi = vaddq_f64(second_hi, vmulq_f64(r_hi, r_hi));
            }
        }
        index += 4;
    }
    if vmaxvq_u32(any_invalid) != 0 {
        return false;
    }
    // SAFETY: each two-element slice holds one float64x2_t register.
    unsafe {
        vst1q_f64(first.as_mut_ptr(), first_lo);
        vst1q_f64(first.as_mut_ptr().add(2), first_hi);
        vst1q_f64(second.as_mut_ptr(), second_lo);
        vst1q_f64(second.as_mut_ptr().add(2), second_hi);
    }
    let mode = if EUCLIDEAN {
        Mode::Euclidean
    } else {
        Mode::PreparedCosine
    };
    for lane in 0..4 {
        if EUCLIDEAN {
            sums[lane].squared = first[lane];
        } else {
            sums[lane].dot = first[lane];
            sums[lane].right = second[lane];
        }
        for index in index..left.len() {
            if !scalar_coordinate(
                left.get(index),
                right[lane].get(index),
                mode,
                &mut sums[lane],
            ) {
                return false;
            }
        }
    }
    true
}

#[target_feature(enable = "neon")]
unsafe fn run_mode<const MODE: u8>(left: Input<'_>, right: Input<'_>, sums: &mut Sums) -> bool {
    let mut index = 0;
    // SIMD lanes carry independent accumulators, preserving each coordinate's
    // addition order without spilling a product array on every iteration.
    let initial = [sums.dot, sums.right];
    // SAFETY: initial has exactly two initialized f64 lanes.
    let mut pair = unsafe { vld1q_f64(initial.as_ptr()) };
    let mut left_norm = sums.left;
    let mut squared = sums.squared;
    let exponent4 = vdupq_n_u32(0x7f80_0000);
    let mut any_invalid = vdupq_n_u32(0);
    while index + 4 <= left.len() {
        // SAFETY: complete four-coordinate unaligned loads are inside both inputs.
        let (l, r) = unsafe {
            (
                vld1q_f32(left.as_ptr().add(index)),
                vld1q_f32(right.as_ptr().add(index)),
            )
        };
        let invalid = vorrq_u32(
            vceqq_u32(vandq_u32(vreinterpretq_u32_f32(l), exponent4), exponent4),
            vceqq_u32(vandq_u32(vreinterpretq_u32_f32(r), exponent4), exponent4),
        );
        any_invalid = vorrq_u32(any_invalid, invalid);
        let halves = [
            (vcvt_f64_f32(vget_low_f32(l)), vcvt_f64_f32(vget_low_f32(r))),
            (vcvt_high_f64_f32(l), vcvt_high_f64_f32(r)),
        ];
        for (l, r) in halves {
            if MODE == 0 || MODE == 1 {
                let dot = vmulq_f64(l, r);
                let norm = vmulq_f64(r, r);
                pair = vaddq_f64(pair, vzip1q_f64(dot, norm));
                pair = vaddq_f64(pair, vzip2q_f64(dot, norm));
            }
            if MODE == 0 || MODE == 3 {
                let norm = vmulq_f64(l, l);
                left_norm += vgetq_lane_f64::<0>(norm);
                left_norm += vgetq_lane_f64::<1>(norm);
            }
            if MODE == 2 {
                let delta = vsubq_f64(l, r);
                let value = vmulq_f64(delta, delta);
                squared += vgetq_lane_f64::<0>(value);
                squared += vgetq_lane_f64::<1>(value);
            }
        }
        index += 4;
    }
    if vmaxvq_u32(any_invalid) != 0 {
        return false;
    }
    if MODE == 0 || MODE == 1 {
        sums.dot = vgetq_lane_f64::<0>(pair);
        sums.right = vgetq_lane_f64::<1>(pair);
    }
    if MODE == 0 || MODE == 3 {
        sums.left = left_norm;
    }
    if MODE == 2 {
        sums.squared = squared;
    }
    let mode = match MODE {
        0 => Mode::Cosine,
        1 => Mode::PreparedCosine,
        2 => Mode::Euclidean,
        _ => Mode::Norm,
    };
    for index in index..left.len() {
        if !scalar_coordinate(left.get(index), right.get(index), mode, sums) {
            return false;
        }
    }
    true
}
