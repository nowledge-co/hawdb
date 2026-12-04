// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Manual `--release` `#[cfg(test)]` drivers for DiskANN scratch workspace peak
//! allocation (`peak_scratch`), promotion counts (`dense=X/N`), and parity.
//!
//! Because `cargo test --lib` enables `#[cfg(test)]` peak-byte accounting on the
//! `Scratch` hot path, use the separate non-`cfg(test)` production Cargo bench
//! (`crates/vector-projection/benches/diskann_scratch_latency.rs`) for
//! authoritative production-path latency comparisons:
//! ```console
//! HAWDB_DISKANN_150K_ARTIFACT=/tmp/hawdb_150k_32d.diskann \
//! HAWDB_DISKANN_BENCH_ROUNDS=5 \
//! cargo bench --locked -p hawdb-vector-projection --bench diskann_scratch_latency
//! ```
//!
//! Test-instrumented peak-memory drivers:
//!
//! 1. `diskann_scratch_benchmark`: synthetic scaling isolation (1M/2M/100k/200k),
//!    synthetic forward-chain with real 128d Cosine distance evaluations, and
//!    real 4k/24k `DiskAnnIndex` graphs:
//!    ```console
//!    cargo test --locked --release -p hawdb-vector-projection --lib \
//!        diskann::benchmark::diskann_scratch_benchmark -- --ignored --nocapture
//!    ```
//! 2. `diskann_large_vamana_150k_benchmark`: genuine 150,000-node x 32d Cosine
//!    `DiskAnnIndex` (`> DENSE_DIRECT_THRESHOLD = 131_072`), optionally persisted
//!    via `HAWDB_DISKANN_150K_ARTIFACT=/path/to/150k.diskann` so baseline and
//!    candidate benchmark the exact same persisted `FileDiskAnn` artifact across
//!    50 distinct queries covering both shallow `Sparse32` and high-visit
//!    `Sparse32 -> Dense` promotion:
//!    ```console
//!    HAWDB_DISKANN_150K_ARTIFACT=/tmp/hawdb_150k_32d.diskann \
//!    cargo test --locked --release -p hawdb-vector-projection --lib \
//!        diskann::benchmark::diskann_large_vamana_150k_benchmark -- --ignored --nocapture
//!    ```

use super::*;
use hawdb_core::vector::PreparedVectorQuery;
use hawdb_core::VectorDistance;
#[cfg(feature = "storage-io")]
use hawdb_storage::file_io::File;
#[cfg(not(feature = "storage-io"))]
use std::fs::File;
use std::hint::black_box;
use std::io::BufWriter;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Instant;

const VECTOR_SEED: u64 = 42;
const QUERY_SEED: u64 = 999;
const TOP_K: usize = 10;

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

/// Deterministic chain/DAG graph with trivial distance for isolating `Scratch` overhead.
struct SyntheticChainGraph {
    count: usize,
    active_len: usize,
    degree: usize,
}

impl DiskAnnRead for SyntheticChainGraph {
    fn len(&self) -> usize {
        self.count
    }
    fn dimension(&self) -> usize {
        4
    }
    fn max_degree(&self) -> usize {
        self.degree
    }
    fn metric(&self) -> VectorDistance {
        VectorDistance::Euclidean
    }
    fn entry_point(&self) -> Option<u32> {
        Some(0)
    }
    fn id(&self, ordinal: u32) -> Result<u64> {
        Ok(u64::from(ordinal))
    }
    fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
        let current = ordinal as usize;
        let mut out = [0u32; 8];
        let mut len = 0usize;
        for step in 1..=self.degree.min(8) {
            let next = current + step;
            if next < self.active_len {
                out[len] = next as u32;
                len += 1;
            }
        }
        Ok(out.into_iter().take(len))
    }
    fn distance(
        &self,
        _query: &[f32],
        ordinal: u32,
        _task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        Ok((self.active_len.saturating_sub(ordinal as usize)) as f64)
    }
}

/// Synthetic forward-chain graph that evaluates real 128-dim Cosine distances
/// along `0..active_len` (advertising `count` ordinals). Distinct from the real
/// multi-query Vamana benchmarks below.
struct SyntheticRealDistanceChain {
    count: usize,
    active_len: usize,
    dimension: usize,
    degree: usize,
    vectors: Vec<f32>,
}

impl SyntheticRealDistanceChain {
    fn new(count: usize, active_len: usize, query: &[f32], degree: usize, seed: u64) -> Self {
        let dimension = query.len();
        let random = generate_unit_vectors(active_len, dimension, seed);
        let mut vectors = Vec::with_capacity(active_len * dimension);
        let denom = active_len.max(1) as f32;
        for (index, (_, mut base)) in random.into_iter().enumerate() {
            let dot: f32 = base.iter().zip(query).map(|(a, b)| a * b).sum();
            let mut ortho_norm_sq = 0.0f32;
            for (v, &q) in base.iter_mut().zip(query) {
                *v -= dot * q;
                ortho_norm_sq += *v * *v;
            }
            let inv_ortho = 1.0 / ortho_norm_sq.sqrt().max(1e-6);
            let progress = (index as f32 + 0.5) / denom;
            let cos_t = 0.05 + 0.90 * progress;
            let sin_t = (1.0 - cos_t * cos_t).max(0.0).sqrt();
            for (v, &q) in base.iter().zip(query) {
                vectors.push(q * cos_t + (*v * inv_ortho) * sin_t);
            }
        }
        Self {
            count,
            active_len,
            dimension,
            degree,
            vectors,
        }
    }

    fn vector_slice(&self, ordinal: u32) -> &[f32] {
        let index = (ordinal as usize) % self.active_len;
        let start = index * self.dimension;
        &self.vectors[start..start + self.dimension]
    }
}

impl DiskAnnRead for SyntheticRealDistanceChain {
    fn len(&self) -> usize {
        self.count
    }
    fn dimension(&self) -> usize {
        self.dimension
    }
    fn max_degree(&self) -> usize {
        self.degree
    }
    fn metric(&self) -> VectorDistance {
        VectorDistance::Cosine
    }
    fn entry_point(&self) -> Option<u32> {
        Some(0)
    }
    fn id(&self, ordinal: u32) -> Result<u64> {
        Ok(u64::from(ordinal))
    }
    fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
        let current = ordinal as usize;
        let mut out = [0u32; 8];
        let mut len = 0usize;
        for step in 1..=self.degree.min(8) {
            let next = current + step;
            if next < self.active_len {
                out[len] = next as u32;
                len += 1;
            }
        }
        Ok(out.into_iter().take(len))
    }
    fn distance(
        &self,
        query: &[f32],
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        distance(
            VectorDistance::Cosine,
            query,
            self.vector_slice(ordinal),
            task,
        )
    }
    fn distance_prepared(
        &self,
        query: &PreparedVectorQuery<'_>,
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        with_distance_work(task, |checkpoint| {
            query.distance_slices_with_work(
                VectorDistance::Cosine,
                self.vector_slice(ordinal),
                checkpoint,
            )
        })
    }
}

fn measure_search_case(
    name: &str,
    graph: &impl DiskAnnRead,
    query: &[f32],
    candidates: Option<CandidateSet<'_>>,
    options: DiskAnnSearchOptions<'_>,
    reps: usize,
) {
    let (warmup, peak_scratch, final_dense) =
        search_diskann_with_scratch_stats(graph, query, TOP_K, candidates, options).unwrap();
    let visited = warmup.report.visited_nodes;
    let digest = hit_digest_step(0xcbf2_9ce4_8422_2325, &warmup.hits);

    let mut samples = Vec::with_capacity(reps);
    for _ in 0..reps {
        let start = Instant::now();
        let output = search_diskann(graph, query, TOP_K, candidates, options).unwrap();
        black_box(&output);
        samples.push(start.elapsed().as_secs_f64() * 1e6);
    }
    let p50 = percentile_us(&mut samples, 0.50);
    let p95 = percentile_us(&mut samples, 0.95);
    println!(
        "{name:38} | count={:7} | vis={visited:6} | peak_scratch={peak_scratch:8} B | dense={final_dense:<5} | p50={p50:9.2} us | p95={p95:9.2} us | digest={digest:#018x}",
        graph.len()
    );
}

fn measure_graph_queries(
    label: &str,
    graph: &impl DiskAnnRead,
    entries: &[(u64, Vec<f32>)],
    queries: &[(u64, Vec<f32>)],
    beam_widths: &[usize],
    recall_sample_queries: usize,
) {
    let count = graph.len();
    let allow: Vec<u64> = (0..count as u64).filter(|id| id % 4 == 0).collect();

    for &beam_width in beam_widths {
        let options = DiskAnnSearchOptions {
            beam_width,
            max_visited: 1_000_000,
            max_working_bytes: 64 << 20,
            task: None,
            result_bound: None,
        };
        for (filter_name, candidates) in [
            ("unfiltered", None),
            ("filtered25", Some(CandidateSet::exact(&allow))),
        ] {
            // Warmup + scratch-peak inspection pass over all queries
            let mut max_peak_scratch = 0usize;
            let mut dense_count = 0usize;
            for (_, query) in queries {
                let (out, peak, is_dense) =
                    search_diskann_with_scratch_stats(graph, query, TOP_K, candidates, options)
                        .unwrap();
                black_box(&out);
                max_peak_scratch = max_peak_scratch.max(peak);
                if is_dense {
                    dense_count += 1;
                }
            }

            // Timed pass using public `search_diskann`
            let mut samples = Vec::with_capacity(queries.len());
            let mut digest = 0xcbf2_9ce4_8422_2325u64;
            let mut total_visited = 0usize;
            let mut recall_hits = 0usize;
            let recall_n = queries.len().min(recall_sample_queries);

            for (query_idx, (_, query)) in queries.iter().enumerate() {
                let start = Instant::now();
                let output = search_diskann(graph, query, TOP_K, candidates, options).unwrap();
                samples.push(start.elapsed().as_secs_f64() * 1e6);
                total_visited += output.report.visited_nodes;
                digest = hit_digest_step(digest, &output.hits);
                if query_idx < recall_n {
                    let truth = exact_top_k_ids(entries, query, candidates.map(|c| c.ids), TOP_K);
                    recall_hits += output
                        .hits
                        .iter()
                        .filter(|hit| truth.contains(&hit.id))
                        .count();
                }
            }
            let avg_visited = total_visited / queries.len();
            let recall = recall_hits as f64 / (recall_n * TOP_K) as f64;
            let p50 = percentile_us(&mut samples, 0.50);
            let p95 = percentile_us(&mut samples, 0.95);
            println!(
                "{label}_{filter_name}_beam{beam_width:<3} | avg_vis={avg_visited:6} | peak_scratch={max_peak_scratch:8} B | dense={dense_count:>2}/{:<2} | recall@10={recall:.4} | p50={p50:9.2} us | p95={p95:9.2} us | digest={digest:#018x}",
                queries.len()
            );
        }
    }
}

fn measure_real_diskann_index(
    label: &str,
    count: usize,
    dimension: usize,
    query_count: usize,
    beam_widths: &[usize],
) {
    let entries = generate_unit_vectors(count, dimension, VECTOR_SEED);
    let queries = generate_unit_vectors(query_count, dimension, QUERY_SEED);
    let threads = std::thread::available_parallelism()
        .map(|n| n.get().min(8))
        .unwrap_or(1);
    let config = DiskAnnBuildConfig {
        max_degree: 32,
        build_beam: 64,
        alpha: 1.2,
        max_working_bytes: 512 << 20,
        lsg: None,
        max_build_threads: NonZeroUsize::new(threads).unwrap(),
    };
    let build_start = Instant::now();
    let index = DiskAnnIndex::build(
        dimension,
        VectorDistance::Cosine,
        entries.clone(),
        config,
        None,
    )
    .unwrap();
    let build_ms = build_start.elapsed().as_secs_f64() * 1e3;
    println!("{label}_build ({count}x{dimension}d, {threads}t) | build={build_ms:8.2} ms");
    measure_graph_queries(label, &index, &entries, &queries, beam_widths, 20);
}

#[test]
#[ignore = "manual release-mode DiskANN scratch workspace benchmark for issue #2198"]
fn diskann_scratch_benchmark() {
    let synth_query = [0.0f32; 4];
    let opts_1m = DiskAnnSearchOptions {
        beam_width: 128,
        max_visited: 1_000_000,
        max_working_bytes: 64 << 20,
        task: None,
        result_bound: None,
    };
    let opts_100k = DiskAnnSearchOptions {
        beam_width: 128,
        max_visited: 100_000,
        max_working_bytes: 64 << 20,
        task: None,
        result_bound: None,
    };
    let opts_200k = DiskAnnSearchOptions {
        beam_width: 128,
        max_visited: 200_000,
        max_working_bytes: 64 << 20,
        task: None,
        result_bound: None,
    };

    println!("=== Synthetic scratch isolation (4d trivial distance) ===");
    measure_search_case(
        "synth_shallow_1M_dense_bound",
        &SyntheticChainGraph {
            count: 1_000_000,
            active_len: 400,
            degree: 4,
        },
        &synth_query,
        None,
        opts_1m,
        200,
    );
    measure_search_case(
        "synth_shallow_2M_sparse_bound",
        &SyntheticChainGraph {
            count: 2_000_000,
            active_len: 400,
            degree: 4,
        },
        &synth_query,
        None,
        opts_1m,
        50,
    );
    measure_search_case(
        "synth_high_visit_100k_dense",
        &SyntheticChainGraph {
            count: 100_000,
            active_len: 20_000,
            degree: 4,
        },
        &synth_query,
        None,
        opts_100k,
        100,
    );
    measure_search_case(
        "synth_high_visit_200k_sparse_rehash",
        &SyntheticChainGraph {
            count: 200_000,
            active_len: 60_000,
            degree: 4,
        },
        &synth_query,
        None,
        opts_100k,
        50,
    );

    println!("=== Synthetic forward-chain with real 128d Cosine distances (200k ordinals) ===");
    let real_query = generate_unit_vectors(1, 128, QUERY_SEED).pop().unwrap().1;
    let chain_200k_shallow =
        SyntheticRealDistanceChain::new(200_000, 400, &real_query, 4, VECTOR_SEED);
    measure_search_case(
        "chain128_shallow_200k_sparse32",
        &chain_200k_shallow,
        &real_query,
        None,
        opts_200k,
        200,
    );
    let chain_200k_promote_d4 =
        SyntheticRealDistanceChain::new(200_000, 20_000, &real_query, 4, VECTOR_SEED);
    measure_search_case(
        "chain128_high_visit_200k_promote_d4",
        &chain_200k_promote_d4,
        &real_query,
        None,
        opts_200k,
        50,
    );
    let chain_200k_promote_d8 =
        SyntheticRealDistanceChain::new(200_000, 20_000, &real_query, 8, VECTOR_SEED);
    measure_search_case(
        "chain128_high_visit_200k_promote_d8",
        &chain_200k_promote_d8,
        &real_query,
        None,
        opts_200k,
        50,
    );
    let chain_200k_rehash =
        SyntheticRealDistanceChain::new(200_000, 60_000, &real_query, 4, VECTOR_SEED);
    measure_search_case(
        "chain128_high_visit_200k_rehash",
        &chain_200k_rehash,
        &real_query,
        None,
        opts_100k,
        30,
    );

    println!("=== Real DiskAnnIndex controls (4k & 24k <= 128 KiB direct-dense) ===");
    measure_real_diskann_index("real_vamana_4k_128d", 4_000, 128, 100, &[64]);
    measure_real_diskann_index("real_vamana_24k_128d", 24_000, 128, 50, &[16, 32, 128]);
}

#[test]
#[ignore = "manual release-mode 150k-node real DiskAnnIndex/FileDiskAnn promotion benchmark for issue #2198"]
fn diskann_large_vamana_150k_benchmark() {
    const COUNT: usize = 150_000;
    const DIM: usize = 32;
    const QUERIES: usize = 50;
    const IDENTITY: DiskAnnArtifactIdentity = DiskAnnArtifactIdentity {
        source_digest: [0x21; 32],
        binding_digest: [0x98; 32],
        source_epoch: 1,
        generation: 1,
    };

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
            "=== Real persisted FileDiskAnn ({COUNT}x{DIM}d, max_deg={}, loaded from {}) ===",
            meta.max_degree,
            path.display()
        );
        measure_graph_queries(
            "real_vamana_150k_32d",
            &mapped,
            &entries,
            &queries,
            &[16, 32, 128],
            10,
        );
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
    println!("real_vamana_150k_32d_build ({COUNT}x{DIM}d, {threads}t) | build={build_ms:8.2} ms");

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
            "=== Real persisted FileDiskAnn ({COUNT}x{DIM}d, max_deg=24, saved to {}) ===",
            path.display()
        );
        measure_graph_queries(
            "real_vamana_150k_32d",
            &mapped,
            &entries,
            &queries,
            &[16, 32, 128],
            10,
        );
    } else {
        println!("=== Real in-memory DiskAnnIndex ({COUNT}x{DIM}d, max_deg=24) ===");
        measure_graph_queries(
            "real_vamana_150k_32d",
            &index,
            &entries,
            &queries,
            &[16, 32, 128],
            10,
        );
    }
}
