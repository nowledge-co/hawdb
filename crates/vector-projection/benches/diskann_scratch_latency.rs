// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Non-`cfg(test)` production-library latency benchmark for DiskANN `Scratch`
//! workspace sizing on a persisted 150,000-node x 32d Cosine `FileDiskAnn`.
//!
//! Because this is a Cargo `[[bench]]` target (`harness = false`), it links the
//! exact production `hawdb-vector-projection` library without `cfg(test)` peak
//! instrumentation and uses only public APIs (`search_diskann`, `FileDiskAnn`,
//! `DiskAnnIndex`, `CandidateSet`, `RuntimeTaskContext`). The exact same file
//! runs unmodified against baseline `origin/main` after adding the `[[bench]]`
//! entry to `crates/vector-projection/Cargo.toml`.
//!
//! Measures both `task_none` (`task: None`) and `task_bound` (a real deadline-
//! and cancellation-enabled `RuntimeTaskContext::with_timeout`), and prints
//! per-query tail medians for the highest-visit `unfiltered_beam32` queries.
//!
//! Replay:
//! ```console
//! HAWDB_DISKANN_150K_ARTIFACT=/tmp/hawdb_150k_32d.diskann \
//! HAWDB_DISKANN_BENCH_ROUNDS=5 \
//! cargo bench --locked -p hawdb-vector-projection --bench diskann_scratch_latency
//! ```

use hawdb_core::vector::PreparedVectorQuery;
use hawdb_core::{RuntimeTaskContext, VectorDistance};
#[cfg(feature = "storage-io")]
use hawdb_storage::file_io::File;
use hawdb_vector_projection::diskann::{
    search_diskann, DiskAnnArtifactIdentity, DiskAnnBuildConfig, DiskAnnHit, DiskAnnIndex,
    DiskAnnRead, DiskAnnSearchOptions, FileDiskAnn,
};
use hawdb_vector_projection::CandidateSet;
#[cfg(not(feature = "storage-io"))]
use std::fs::File;
use std::hint::black_box;
use std::io::BufWriter;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::{Duration, Instant};

const COUNT: usize = 150_000;
const DIM: usize = 32;
const QUERIES: usize = 50;
const TOP_K: usize = 10;
const VECTOR_SEED: u64 = 42;
const QUERY_SEED: u64 = 999;
const RECALL_SAMPLE_QUERIES: usize = 10;
const DEFAULT_ROUNDS: usize = 5;

const IDENTITY: DiskAnnArtifactIdentity = DiskAnnArtifactIdentity {
    source_digest: [0x21; 32],
    binding_digest: [0x98; 32],
    source_epoch: 1,
    generation: 1,
};

fn generate_unit_vectors(count: usize, dimension: usize, seed: u64) -> Vec<(u64, Vec<f32>)> {
    let mut state = seed;
    let mut next_u64 = || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        state
    };
    (0..count)
        .map(|index| {
            let mut vector = Vec::with_capacity(dimension);
            let mut norm_sq = 0.0f32;
            for _ in 0..dimension {
                let value = ((next_u64() >> 40) as f32 / (1u32 << 24) as f32) * 2.0 - 1.0;
                norm_sq += value * value;
                vector.push(value);
            }
            let inv_norm = 1.0 / norm_sq.sqrt().max(1e-6);
            for value in &mut vector {
                *value *= inv_norm;
            }
            (index as u64, vector)
        })
        .collect()
}

fn percentile_us(samples: &mut [f64], percentile: f64) -> f64 {
    samples.sort_by(f64::total_cmp);
    let index = (((samples.len() - 1) as f64) * percentile).round() as usize;
    samples[index]
}

fn exact_top_k_ids(
    entries: &[(u64, Vec<f32>)],
    query: &[f32],
    allow: Option<&[u64]>,
    top_k: usize,
) -> Vec<u64> {
    let prepared = PreparedVectorQuery::for_distance(VectorDistance::Cosine, query, &mut || Ok(()))
        .expect("valid benchmark query");
    let mut scored: Vec<(f64, u64)> = entries
        .iter()
        .filter(|(id, _)| allow.is_none_or(|ids| ids.binary_search(id).is_ok()))
        .map(|(id, vector)| {
            let distance = prepared
                .distance_slices_with_work(VectorDistance::Cosine, vector, &mut || Ok(()))
                .expect("valid benchmark distance");
            (distance, *id)
        })
        .collect();
    scored.sort_by(|left, right| {
        left.0
            .total_cmp(&right.0)
            .then_with(|| left.1.cmp(&right.1))
    });
    scored.into_iter().take(top_k).map(|(_, id)| id).collect()
}

fn hit_digest_step(digest: u64, hits: &[DiskAnnHit]) -> u64 {
    let mut acc = digest;
    for hit in hits {
        acc ^= hit.id.wrapping_add(hit.distance.to_bits());
        acc = acc.wrapping_mul(0x100_0000_01b3);
    }
    acc
}

fn measure_production_graph(
    graph: &impl DiskAnnRead,
    entries: &[(u64, Vec<f32>)],
    queries: &[(u64, Vec<f32>)],
    rounds: usize,
) {
    let allow_25pct: Vec<u64> = (0..graph.len() as u64).step_by(4).collect();
    let recall_n = queries.len().min(RECALL_SAMPLE_QUERIES);
    let truth_unfiltered: Vec<Vec<u64>> = queries
        .iter()
        .take(recall_n)
        .map(|(_, q)| exact_top_k_ids(entries, q, None, TOP_K))
        .collect();
    let truth_filtered25: Vec<Vec<u64>> = queries
        .iter()
        .take(recall_n)
        .map(|(_, q)| exact_top_k_ids(entries, q, Some(&allow_25pct), TOP_K))
        .collect();

    let bound_task = RuntimeTaskContext::with_timeout(Duration::from_secs(60));
    let task_modes: [(&str, Option<&RuntimeTaskContext>); 2] =
        [("task_none", None), ("task_bound", Some(&bound_task))];

    for (task_label, task) in task_modes {
        for &beam_width in &[16usize, 32, 128] {
            let options = DiskAnnSearchOptions {
                beam_width,
                max_visited: graph.len(),
                max_working_bytes: 64 << 20,
                task,
                result_bound: None,
            };
            for (filter_name, candidates, truths) in [
                ("unfiltered", None, &truth_unfiltered),
                (
                    "filtered25",
                    Some(CandidateSet {
                        ids: &allow_25pct,
                        exact: true,
                    }),
                    &truth_filtered25,
                ),
            ] {
                // Warmup pass (not timed).
                for (_, query) in queries {
                    let out = search_diskann(graph, query, TOP_K, candidates, options).unwrap();
                    black_box(&out);
                }

                let mut round_p50s = Vec::with_capacity(rounds);
                let mut round_p95s = Vec::with_capacity(rounds);
                let mut per_query_samples: Vec<Vec<f64>> = (0..queries.len())
                    .map(|_| Vec::with_capacity(rounds))
                    .collect();
                let mut per_query_visited = vec![0usize; queries.len()];
                let mut expected_digest = None;
                let mut avg_visited = 0usize;
                let mut recall = 0.0f64;

                for _ in 0..rounds {
                    let mut samples = Vec::with_capacity(queries.len());
                    let mut digest = 0xcbf2_9ce4_8422_2325u64;
                    let mut total_visited = 0usize;
                    let mut recall_hits = 0usize;

                    for (query_idx, (_, query)) in queries.iter().enumerate() {
                        let start = Instant::now();
                        let output =
                            search_diskann(graph, query, TOP_K, candidates, options).unwrap();
                        let elapsed_us = start.elapsed().as_secs_f64() * 1e6;
                        samples.push(elapsed_us);
                        per_query_samples[query_idx].push(elapsed_us);
                        per_query_visited[query_idx] = output.report.visited_nodes;
                        total_visited += output.report.visited_nodes;
                        digest = hit_digest_step(digest, &output.hits);
                        if query_idx < recall_n {
                            let truth = &truths[query_idx];
                            recall_hits += output
                                .hits
                                .iter()
                                .filter(|hit| truth.contains(&hit.id))
                                .count();
                        }
                        black_box(&output);
                    }

                    if let Some(prev) = expected_digest {
                        assert_eq!(prev, digest, "nondeterministic digest across rounds");
                    } else {
                        expected_digest = Some(digest);
                    }
                    avg_visited = total_visited / queries.len();
                    recall = recall_hits as f64 / (recall_n * TOP_K) as f64;
                    round_p50s.push(percentile_us(&mut samples, 0.50));
                    round_p95s.push(percentile_us(&mut samples, 0.95));
                }

                let mut p50_sorted = round_p50s.clone();
                let mut p95_sorted = round_p95s.clone();
                let med_p50 = percentile_us(&mut p50_sorted, 0.50);
                let med_p95 = percentile_us(&mut p95_sorted, 0.50);
                let min_p50 = p50_sorted[0];
                let max_p50 = *p50_sorted.last().unwrap();
                let min_p95 = p95_sorted[0];
                let max_p95 = *p95_sorted.last().unwrap();

                println!(
                    "prod_150k_32d_{task_label}_{filter_name}_beam{beam_width:<3} | avg_vis={avg_visited:6} | recall@10={recall:.4} | p50_med={med_p50:8.2} us [{min_p50:7.2}..{max_p50:7.2}] | p95_med={med_p95:8.2} us [{min_p95:7.2}..{max_p95:7.2}] | digest={:#018x}",
                    expected_digest.unwrap()
                );

                if filter_name == "unfiltered" && (beam_width == 32 || beam_width == 128) {
                    let mut ranked: Vec<(usize, usize, f64)> = per_query_visited
                        .iter()
                        .enumerate()
                        .map(|(q_idx, &vis)| {
                            let mut q_samples = per_query_samples[q_idx].clone();
                            (q_idx, vis, percentile_us(&mut q_samples, 0.50))
                        })
                        .collect();
                    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                    let tail_summary: Vec<String> = ranked
                        .iter()
                        .take(7)
                        .map(|(q_idx, vis, med)| format!("q{q_idx}(vis={vis})={med:.2}us"))
                        .collect();
                    println!(
                        "  tail_top7_by_vis_{task_label}_unfiltered_beam{beam_width}: {}",
                        tail_summary.join(", ")
                    );
                }
            }
        }
    }
}

fn main() {
    let rounds = std::env::var("HAWDB_DISKANN_BENCH_ROUNDS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_ROUNDS);

    let entries = generate_unit_vectors(COUNT, DIM, VECTOR_SEED);
    let queries = generate_unit_vectors(QUERIES, DIM, QUERY_SEED);
    let artifact_path = std::env::var_os("HAWDB_DISKANN_150K_ARTIFACT").map(PathBuf::from);

    if let Some(path) = artifact_path.as_ref().filter(|p| p.exists()) {
        let mut inspect = File::open(path).expect("open existing 150k artifact");
        let meta = FileDiskAnn::inspect_file(&mut inspect).expect("inspect 150k artifact");
        assert_eq!(meta.node_count, COUNT);
        assert_eq!(meta.dimension, DIM);
        let mapped = FileDiskAnn::open_file(inspect, meta.identity).expect("open 150k FileDiskAnn");
        println!(
            "=== Non-cfg(test) Production FileDiskAnn ({COUNT}x{DIM}d, max_deg={}, rounds={rounds}, loaded from {}) ===",
            meta.max_degree,
            path.display()
        );
        measure_production_graph(&mapped, &entries, &queries, rounds);
        return;
    }

    let threads = std::thread::available_parallelism()
        .map(|n| n.get().min(16))
        .unwrap_or(1);
    let config = DiskAnnBuildConfig {
        max_degree: 24,
        build_beam: 48,
        alpha: 1.2,
        max_working_bytes: 1 << 30,
        lsg: None,
        max_build_threads: NonZeroUsize::new(threads).unwrap(),
    };
    let build_start = Instant::now();
    let index =
        DiskAnnIndex::build(DIM, VectorDistance::Cosine, entries.clone(), config, None).unwrap();
    let build_ms = build_start.elapsed().as_secs_f64() * 1e3;
    println!("prod_150k_32d_build ({COUNT}x{DIM}d, {threads}t) | build={build_ms:8.2} ms");

    if let Some(path) = artifact_path {
        let file = File::create(&path).expect("create 150k artifact file");
        let mut writer = BufWriter::new(file);
        index
            .write_artifact(&mut writer, IDENTITY, None)
            .expect("write 150k DiskAnn artifact");
        drop(writer);
        let read_file = File::open(&path).expect("reopen 150k artifact");
        let mapped = FileDiskAnn::open_file(read_file, IDENTITY).expect("open 150k FileDiskAnn");
        println!(
            "=== Non-cfg(test) Production FileDiskAnn ({COUNT}x{DIM}d, max_deg=24, rounds={rounds}, saved to {}) ===",
            path.display()
        );
        measure_production_graph(&mapped, &entries, &queries, rounds);
    } else {
        println!(
            "=== Non-cfg(test) Production DiskAnnIndex ({COUNT}x{DIM}d, max_deg=24, rounds={rounds}) ==="
        );
        measure_production_graph(&index, &entries, &queries, rounds);
    }
}
