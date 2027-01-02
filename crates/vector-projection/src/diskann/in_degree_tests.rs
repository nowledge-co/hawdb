// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Reachability and degree-cap verification for low in-degree vertices (#1971)
//! on graphs above the #1972 small-domain exact fallback threshold (2,730 for
//! beam=256, max_degree=32).

use super::*;
use std::time::Instant;

fn next_u64(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn normalish(state: &mut u64) -> f32 {
    // Sum of 6 uniform [-1, 1] approximates a zero-mean Gaussian.
    let mut sum = 0.0f32;
    for _ in 0..6 {
        let u = (next_u64(state) % 20_000) as f32 / 10_000.0 - 1.0;
        sum += u;
    }
    sum
}

fn normalize(v: &mut [f32]) {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-12);
    for x in v {
        *x /= norm;
    }
}

/// 4,000-vector 64d Cosine dataset above the #1972 threshold (2,730):
/// 24 tight clusters (forming hubs that occlude boundary vertices) plus
/// 400 peripheral / weakly-clustered outlier vectors.
fn clustered_outlier_dataset(count: usize, dim: usize, seed: u64) -> Vec<(u64, Vec<f32>)> {
    let mut rng = seed;
    let num_clusters = 24usize;
    let mut centers = Vec::with_capacity(num_clusters);
    for _ in 0..num_clusters {
        let mut c: Vec<f32> = (0..dim).map(|_| normalish(&mut rng)).collect();
        normalize(&mut c);
        centers.push(c);
    }
    (0..count)
        .map(|i| {
            let mut v = if i < count * 9 / 10 {
                // Clustered points with moderate-to-wide spread create dense hubs
                // and occluded boundary vertices.
                let c = &centers[i % num_clusters];
                let spread = if i % 10 == 0 { 0.85 } else { 0.25 };
                c.iter()
                    .map(|&x| x + spread * normalish(&mut rng) / (dim as f32).sqrt())
                    .collect::<Vec<_>>()
            } else {
                // Anisotropic / peripheral vectors far from hub centers.
                let c = &centers[i % num_clusters];
                c.iter()
                    .map(|&x| x + 1.8 * normalish(&mut rng) / (dim as f32).sqrt())
                    .collect::<Vec<_>>()
            };
            normalize(&mut v);
            (i as u64, v)
        })
        .collect()
}

fn in_degrees(graph: &DiskAnnIndex) -> Vec<usize> {
    let mut deg = vec![0usize; graph.len()];
    for u in 0..graph.len() as u32 {
        for v in graph.neighbors(u).unwrap() {
            deg[v as usize] += 1;
        }
    }
    deg
}

fn exact_topk(entries: &[(u64, Vec<f32>)], query: &[f32], k: usize) -> Vec<u64> {
    let mut scored: Vec<(f64, u64)> = entries
        .iter()
        .map(|(id, v)| {
            let dot: f64 = query
                .iter()
                .zip(v.iter())
                .map(|(&a, &b)| f64::from(a) * f64::from(b))
                .sum();
            (1.0 - dot, *id)
        })
        .collect();
    scored.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    scored.truncate(k);
    scored.into_iter().map(|(_, id)| id).collect()
}

fn measure_graph(name: &str, entries: &[(u64, Vec<f32>)], dim: usize) {
    let config = DiskAnnBuildConfig {
        max_degree: 32,
        build_beam: 128,
        alpha: 1.2,
        max_working_bytes: usize::MAX,
        ..Default::default()
    };
    let t0 = Instant::now();
    let graph =
        DiskAnnIndex::build(dim, VectorDistance::Cosine, entries.to_vec(), config, None).unwrap();
    let build_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let mut max_out = 0usize;
    for u in 0..graph.len() as u32 {
        max_out = max_out.max(graph.neighbors(u).unwrap().count());
    }
    let deg = in_degrees(&graph);
    let mut sorted = deg.clone();
    sorted.sort_unstable();
    let n = sorted.len();
    let lt4 = sorted.iter().filter(|&&d| d < 4).count();
    let lt8 = sorted.iter().filter(|&&d| d < 8).count();
    let min_d = sorted[0];
    let p1 = sorted[n / 100];
    let p5 = sorted[n / 20];
    let med = sorted[n / 2];
    let max_d = sorted[n - 1];

    // Check beam=256 self-recall@1 on all vertices with in-degree <= 8 (or lowest 100).
    let mut by_deg: Vec<(usize, usize)> = deg.iter().copied().enumerate().collect();
    by_deg.sort_unstable_by_key(|&(i, d)| (d, i));
    let low_sample: Vec<usize> = by_deg.iter().take(200).map(|&(i, _)| i).collect();

    let opts = DiskAnnSearchOptions {
        beam_width: 256,
        max_visited: entries.len(),
        max_working_bytes: usize::MAX,
        task: None,
        result_bound: None,
    };
    let mut low_hits = 0usize;
    let mut low_scored = 0usize;
    let mut low_misses = Vec::new();
    let q0 = Instant::now();
    for &idx in &low_sample {
        let out = search_diskann(&graph, &entries[idx].1, 1, None, opts).unwrap();
        low_scored += out.report.distance_comparisons;
        if out.hits.first().is_some_and(|h| h.id == entries[idx].0) {
            low_hits += 1;
        } else {
            low_misses.push((idx, deg[idx]));
        }
    }
    let low_q_ms = q0.elapsed().as_secs_f64() * 1000.0;

    // Recall@10 over 200 diverse queries (including perturbed outliers).
    let mut rng = 0xfeed_face_cafe_babeu64;
    let mut recall_sum = 0.0f64;
    let mut q_scored = 0usize;
    let tq = Instant::now();
    for q_idx in 0..200 {
        let base_idx = if q_idx < 100 {
            entries.len() * 9 / 10 + (q_idx * 3) % (entries.len() / 10)
        } else {
            (q_idx * 37) % entries.len()
        };
        let mut q: Vec<f32> = entries[base_idx]
            .1
            .iter()
            .map(|&x| x + 0.05 * normalish(&mut rng) / (dim as f32).sqrt())
            .collect();
        normalize(&mut q);
        let gt = exact_topk(entries, &q, 10);
        let out = search_diskann(&graph, &q, 10, None, opts).unwrap();
        q_scored += out.report.distance_comparisons;
        let hit_ids: std::collections::BTreeSet<u64> = out.hits.iter().map(|h| h.id).collect();
        let matched = gt.iter().filter(|id| hit_ids.contains(id)).count();
        recall_sum += matched as f64 / 10.0;
    }
    let q_ms = tq.elapsed().as_secs_f64() * 1000.0;

    eprintln!(
        "[{name}] n={n} dim={dim} build={build_ms:.1}ms max_out={max_out} \
         in_deg(min={min_d}, <4={lt4}, <8={lt8}, p1={p1}, p5={p5}, med={med}, max={max_d}) \
         low200_self@1={low_hits}/200 (misses={}, scored_avg={:.1}, q_ms={low_q_ms:.1}) \
         q200_r@10={:.4} (scored_avg={:.1}, q_ms={q_ms:.1})",
        low_misses.len(),
        low_scored as f64 / low_sample.len() as f64,
        recall_sum / 200.0,
        q_scored as f64 / 200.0,
    );
    if !low_misses.is_empty() {
        eprintln!(
            "  sample misses (idx, in_deg): {:?}",
            &low_misses[..low_misses.len().min(10)]
        );
    }
    assert!(max_out <= config.max_degree);
}

#[test]
fn in_degree_floor_makes_hard_to_reach_target_traversable() {
    let (entries, query) = super::tests::hard_to_reach_entries();
    let target = entries.len() as u64 - 1;
    let config = DiskAnnBuildConfig::default();
    let graph =
        DiskAnnIndex::build(query.len(), VectorDistance::Cosine, entries, config, None).unwrap();
    for u in 0..graph.len() as u32 {
        let neighbors: Vec<u32> = graph.neighbors(u).unwrap().collect();
        assert!(neighbors.len() <= config.max_degree);
        assert!(
            neighbors.contains(&graph.successor_for_test(u)),
            "backbone ring edge missing for ordinal {u}"
        );
    }
    let deg = in_degrees(&graph);
    let target_ordinal = (0..graph.len() as u32)
        .find(|&ordinal| graph.id(ordinal).unwrap() == target)
        .unwrap() as usize;
    assert!(
        deg[target_ordinal] >= 2,
        "expected floor to raise target in-degree above backbone-only, got {}",
        deg[target_ordinal]
    );
    let options = DiskAnnSearchOptions {
        beam_width: 256,
        max_visited: graph.len(),
        max_working_bytes: usize::MAX,
        task: None,
        result_bound: None,
    };
    let mut scratch = Scratch::new(graph.len(), options.beam_width, options.max_visited).unwrap();
    let prepared = validate_query(graph.dimension(), graph.metric(), &query, None).unwrap();
    traverse(
        &graph,
        &mut scratch,
        options,
        None,
        None,
        |_| Ok(true),
        |ordinal| graph.distance_prepared(&prepared, ordinal, None),
    )
    .unwrap();
    assert!(
        scratch.beam.iter().take(10).any(|hit| hit.id == target),
        "default beam traversal should directly reach outlier target {target}"
    );
    let output = search_diskann(&graph, &query, 10, None, options).unwrap();
    assert_eq!(output.hits.first().map(|h| h.id), Some(target));
}

#[test]
fn in_degree_floor_is_deterministic_across_input_order_and_workers() {
    use hawdb_core::RuntimeTaskContext;
    use std::num::NonZeroUsize;

    let entries = clustered_outlier_dataset(600, 32, 0x1971_de7e_0001);
    let mut reversed = entries.clone();
    reversed.reverse();
    let config = DiskAnnBuildConfig {
        max_degree: 16,
        build_beam: 32,
        alpha: 1.2,
        max_working_bytes: usize::MAX,
        ..Default::default()
    };
    let seq =
        DiskAnnIndex::build(32, VectorDistance::Cosine, entries.clone(), config, None).unwrap();
    let seq_rev = DiskAnnIndex::build(32, VectorDistance::Cosine, reversed, config, None).unwrap();
    for u in 0..seq.len() as u32 {
        let seq_neighbors: Vec<u32> = seq.neighbors(u).unwrap().collect();
        assert!(seq_neighbors.len() <= config.max_degree);
        assert!(seq_neighbors.contains(&seq.successor_for_test(u)));
        assert_eq!(
            seq_neighbors,
            seq_rev.neighbors(u).unwrap().collect::<Vec<_>>()
        );
    }
    let p2 = RuntimeTaskContext::default().with_admitted_parallelism(NonZeroUsize::new(2).unwrap());
    let p4 = RuntimeTaskContext::default().with_admitted_parallelism(NonZeroUsize::new(4).unwrap());
    let par2 = DiskAnnIndex::build(
        32,
        VectorDistance::Cosine,
        entries.clone(),
        config,
        Some(&p2),
    )
    .unwrap();
    let par4 = DiskAnnIndex::build(32, VectorDistance::Cosine, entries, config, Some(&p4)).unwrap();
    for u in 0..par2.len() as u32 {
        let par2_neighbors: Vec<u32> = par2.neighbors(u).unwrap().collect();
        assert!(par2_neighbors.len() <= config.max_degree);
        assert!(par2_neighbors.contains(&par2.successor_for_test(u)));
        assert_eq!(
            par2_neighbors,
            par4.neighbors(u).unwrap().collect::<Vec<_>>()
        );
    }
}

#[test]
#[ignore = "measurement fixture for #1971; run explicitly in release"]
fn measure_low_in_degree_reachability_4k_64d() {
    let entries = clustered_outlier_dataset(4_000, 64, 0x1971_c0de_cafe_0001);
    measure_graph("4k_64d_cosine", &entries, 64);
    let entries_128 = clustered_outlier_dataset(4_000, 128, 0x1971_c0de_cafe_0002);
    measure_graph("4k_128d_cosine", &entries_128, 128);
}
