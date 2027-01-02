// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Manual release measurement against the original ordered scalar algorithms.

use super::{scalar, Input, Kernel, Mode};
use crate::time::Instant;
use crate::vector::{PreparedVectorQuery, VectorDistance};
use std::hint::black_box;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
use wasm_bindgen_test::{console_log as println, wasm_bindgen_test as test};

fn original_distance(metric: VectorDistance, left: &[f32], right: &[f32]) -> f64 {
    let (mut dot, mut left_norm, mut right_norm, mut squared) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
    for (&left, &right) in left.iter().zip(right) {
        assert!(left.is_finite() && right.is_finite());
        let (left, right) = (f64::from(left), f64::from(right));
        match metric {
            VectorDistance::Euclidean => squared += (left - right).powi(2),
            VectorDistance::Cosine => {
                dot += left * right;
                left_norm += left * left;
                right_norm += right * right;
            }
        }
    }
    match metric {
        VectorDistance::Euclidean => squared.sqrt(),
        VectorDistance::Cosine => {
            1.0 - (dot / (left_norm.sqrt() * right_norm.sqrt())).clamp(-1.0, 1.0)
        }
    }
}

fn original_positive(left: &[f32], right: &[f32]) -> f64 {
    let dot = |a: &[f32], b: &[f32]| {
        a.iter()
            .zip(b)
            .fold(0.0, |sum, (a, b)| sum + f64::from(*a) * f64::from(*b))
    };
    (dot(left, right) / (dot(left, left).sqrt() * dot(right, right).sqrt())).clamp(0.0, 1.0)
}

fn fixture(row: usize, dimension: usize) -> Vec<f32> {
    (0..dimension)
        .map(|column| {
            let mut state = (row as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                ^ (column as u64 + 7).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            state ^= state >> 30;
            state = state.wrapping_mul(0x94d0_49bb_1331_11eb);
            ((state >> 40) as f32 / 8_388_608.0) - 1.0
        })
        .collect()
}

#[test]
#[ignore = "manual release distance comparison; not a CI performance gate"]
fn exact_distance_measurement() {
    if cfg!(debug_assertions) {
        panic!("use the repository-wide release profile");
    }
    for dimension in [3usize, 32, 384, 768, 1536, 8193] {
        let query = fixture(999, dimension);
        let rows = (0..128)
            .map(|row| fixture(row, dimension))
            .collect::<Vec<_>>();
        let iterations = if dimension < 64 { 32 } else { 4 };
        for metric in [VectorDistance::Cosine, VectorDistance::Euclidean] {
            let run = |arm: usize| {
                // Query preparation is inside timing, once per 128-candidate phase.
                let mut checksum = 0u64;
                for _ in 0..iterations {
                    let prepared =
                        (arm == 2).then(|| PreparedVectorQuery::new(black_box(&query)).unwrap());
                    for row in &rows {
                        let value = match arm {
                            0 => original_distance(
                                black_box(metric),
                                black_box(&query),
                                black_box(row),
                            ),
                            1 => metric
                                .distance_slices_with_work(
                                    black_box(&query),
                                    black_box(row),
                                    || Ok(()),
                                )
                                .unwrap(),
                            _ => prepared
                                .as_ref()
                                .unwrap()
                                .distance_slices_with_work(metric, black_box(row), || Ok(()))
                                .unwrap(),
                        };
                        checksum = checksum.wrapping_add(black_box(value.to_bits()));
                    }
                }
                checksum
            };
            let expected = run(0);
            assert_eq!(run(1), expected);
            assert_eq!(run(2), expected);
            for repetition in 0..9 {
                for offset in 0..3 {
                    let arm = (repetition + offset) % 3;
                    let start = Instant::now();
                    let checksum = run(arm);
                    let nanos = start.elapsed().as_nanos();
                    assert_eq!(checksum, expected);
                    println!("DISTANCE_RESULT {{\"scope\":\"distance\",\"dimension\":{dimension},\"rows\":128,\"iterations\":{iterations},\"metric\":\"{}\",\"arm\":{arm},\"repetition\":{repetition},\"elapsed_ns\":{nanos},\"checksum\":{checksum},\"kernel\":\"{}\"}}", metric.function_name(), crate::vector::distance_kernel_name(metric, dimension));
                }
            }
        }
        let run = |arm: usize| {
            let mut checksum = 0u64;
            for _ in 0..iterations {
                let scorer = (arm != 0).then(|| {
                    if arm == 2 {
                        PreparedVectorQuery::new(black_box(&query)).unwrap()
                    } else {
                        let kernel = Kernel(scalar, "scalar");
                        let norm = kernel
                            .calculate(
                                Input::Slice(&query),
                                Input::Slice(&query),
                                Mode::Norm,
                                || Ok(()),
                            )
                            .unwrap()
                            .left
                            .sqrt();
                        PreparedVectorQuery {
                            coordinates: &query,
                            norm,
                            kernel,
                        }
                    }
                });
                for row in &rows {
                    let value = match &scorer {
                        Some(scorer) => scorer
                            .positive_cosine_similarity(black_box(row))
                            .unwrap()
                            .unwrap(),
                        None => original_positive(black_box(&query), black_box(row)),
                    };
                    checksum = checksum.wrapping_add(black_box(value.to_bits()));
                }
            }
            checksum
        };
        let expected = run(0);
        assert_eq!(run(1), expected);
        assert_eq!(run(2), expected);
        for repetition in 0..9 {
            for offset in 0..3 {
                let arm = (repetition + offset) % 3;
                let start = Instant::now();
                let checksum = run(arm);
                let nanos = start.elapsed().as_nanos();
                assert_eq!(checksum, expected);
                println!("DISTANCE_RESULT {{\"scope\":\"positive\",\"dimension\":{dimension},\"rows\":128,\"iterations\":{iterations},\"arm\":{},\"repetition\":{repetition},\"elapsed_ns\":{nanos},\"checksum\":{checksum},\"kernel\":\"{}\"}}", arm, if arm == 2 { crate::vector::distance_kernel_name(VectorDistance::Cosine, dimension) } else { "scalar" });
            }
        }
    }
}

#[test]
#[ignore = "manual release batched distance comparison; not a CI performance gate"]
fn exact_four_distance_measurement() {
    if cfg!(debug_assertions) {
        panic!("use the repository-wide release profile");
    }
    for dimension in [32usize, 384, 768, 1536] {
        let query = fixture(999, dimension);
        let prepared = PreparedVectorQuery::new(&query).unwrap();
        let encoded_rows = (0..128)
            .map(|row| {
                let values = fixture(row, dimension);
                let mut bytes = (dimension as u32).to_le_bytes().to_vec();
                bytes.extend(values.iter().flat_map(|v| v.to_le_bytes()));
                bytes
            })
            .collect::<Vec<_>>();
        let iterations = if dimension < 64 { 256 } else { 32 };
        for metric in [VectorDistance::Cosine, VectorDistance::Euclidean] {
            let run_single = || {
                let mut checksum = 0u64;
                for _ in 0..iterations {
                    for row in &encoded_rows {
                        let d = prepared
                            .distance_to_encoded_with_work(metric, black_box(row), || Ok(()))
                            .unwrap();
                        checksum = checksum.wrapping_add(black_box(d.to_bits()));
                    }
                }
                checksum
            };
            let run_four = || {
                let mut checksum = 0u64;
                for _ in 0..iterations {
                    for chunk in encoded_rows.as_chunks::<4>().0 {
                        let batch = [
                            chunk[0].as_slice(),
                            chunk[1].as_slice(),
                            chunk[2].as_slice(),
                            chunk[3].as_slice(),
                        ];
                        let ds = prepared
                            .distances_to_encoded_with_work(metric, black_box(batch), || Ok(()))
                            .unwrap();
                        for d in ds {
                            checksum = checksum.wrapping_add(black_box(d.to_bits()));
                        }
                    }
                }
                checksum
            };
            let expected = run_single();
            assert_eq!(run_four(), expected);
            let mut single_ns = Vec::new();
            let mut four_ns = Vec::new();
            for _ in 0..7 {
                let s0 = Instant::now();
                assert_eq!(run_single(), expected);
                single_ns.push(s0.elapsed().as_nanos());
                let s1 = Instant::now();
                assert_eq!(run_four(), expected);
                four_ns.push(s1.elapsed().as_nanos());
            }
            single_ns.sort_unstable();
            four_ns.sort_unstable();
            let single_med = single_ns[single_ns.len() / 2];
            let four_med = four_ns[four_ns.len() / 2];
            let speedup = single_med as f64 / four_med as f64;
            println!(
                "FOUR_RESULT dimension={dimension} metric={} single_ns={single_med} four_ns={four_med} speedup={speedup:.2}x",
                metric.function_name()
            );
        }
    }
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
#[test]
#[ignore = "manual release WASM scalar/SIMD comparison; not a CI performance gate"]
fn wasm_kernel_measurement() {
    if cfg!(debug_assertions) {
        panic!("use the repository-wide release profile");
    }
    for dimension in [3usize, 16, 32, 384, 768, 1536, 8193] {
        let query = fixture(999, dimension);
        let rows = (0..128)
            .map(|row| fixture(row, dimension))
            .collect::<Vec<_>>();
        let encoded = rows
            .iter()
            .map(|row| {
                let mut bytes = vec![0];
                bytes.extend(row.iter().flat_map(|v| v.to_le_bytes()));
                bytes
            })
            .collect::<Vec<_>>();
        let iterations = if dimension < 64 { 128 } else { 16 };
        for (name, mode) in [
            ("cosine", Mode::Cosine),
            ("prepared", Mode::PreparedCosine),
            ("l2", Mode::Euclidean),
            ("norm", Mode::Norm),
        ] {
            for bytes in [false, true] {
                let run = |arm: usize| {
                    let kernel = if arm == 0 {
                        Kernel(scalar, "scalar")
                    } else {
                        Kernel::for_mode(mode, dimension)
                    };
                    let mut checksum = 0u64;
                    for _ in 0..iterations {
                        for (row, encoded) in rows.iter().zip(&encoded) {
                            let right = if bytes {
                                Input::Encoded(&encoded[1..])
                            } else {
                                Input::Slice(row)
                            };
                            let sums = kernel
                                .calculate(
                                    Input::Slice(black_box(&query)),
                                    black_box(right),
                                    black_box(mode),
                                    || Ok(()),
                                )
                                .unwrap();
                            for value in [sums.dot, sums.left, sums.right, sums.squared] {
                                checksum = checksum.wrapping_add(black_box(value.to_bits()));
                            }
                        }
                    }
                    checksum
                };
                let expected = run(0);
                for _ in 0..3 {
                    assert_eq!(run(0), expected);
                    assert_eq!(run(1), expected);
                }
                for repetition in 0..11 {
                    for offset in 0..2 {
                        let arm = (repetition + offset) % 2;
                        let start = Instant::now();
                        let checksum = run(arm);
                        let nanos = start.elapsed().as_nanos();
                        assert_eq!(checksum, expected);
                        println!("WASM_KERNEL_RESULT {{\"dimension\":{dimension},\"rows\":128,\"iterations\":{iterations},\"mode\":\"{name}\",\"encoded\":{bytes},\"arm\":{arm},\"repetition\":{repetition},\"elapsed_ns\":{nanos},\"checksum\":{checksum}}}");
                    }
                }
            }
        }
    }
}
