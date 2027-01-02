// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Production benchmark for RaBitQ SIMD scoring, NEON Auto dispatch, shared
//! scoped worker pool scans, RaBitQ encoding/buffered writes, and buffered
//! DiskANN write + single-pass open (#2211). Uses public APIs only so the
//! identical file compiles and runs unmodified on both baseline and candidate.

use hawdb_core::VectorDistance;
#[cfg(feature = "storage-io")]
use hawdb_storage::file_io::File;
use hawdb_vector_projection::diskann::{
    DiskAnnArtifactIdentity, DiskAnnBuildConfig, DiskAnnIndex, FileDiskAnn,
};
use hawdb_vector_projection::{
    InMemoryProjection, KernelPreference, ProjectionBuildConfig, ProjectionBuilder,
    ProjectionIdentity, ProjectionSearchOptions, ProjectionWriter, RaBitQBitWidth,
};
use std::fs;
#[cfg(not(feature = "storage-io"))]
use std::fs::File;
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0100_0000_01b3;

fn mix_u64(hash: &mut u64, value: u64) {
    *hash ^= value;
    *hash = hash.wrapping_mul(FNV_PRIME);
}

fn make_vectors(count: usize, dim: usize, seed: u64) -> Vec<Vec<f32>> {
    let mut state = seed;
    (0..count)
        .map(|_| {
            (0..dim)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    ((state % 2001) as f32 - 1000.0) / 1000.0
                })
                .collect()
        })
        .collect()
}

fn build_memory_projection(
    vectors: &[Vec<f32>],
    dim: usize,
    width: RaBitQBitWidth,
    segment_rows: usize,
) -> InMemoryProjection {
    let config = ProjectionBuildConfig::new(dim, ProjectionIdentity::new(1))
        .with_bit_width(width)
        .with_segment_rows(segment_rows);
    let mut builder = ProjectionBuilder::new(config).expect("builder");
    for (id, vec) in vectors.iter().enumerate() {
        builder.push(id as u64, vec).expect("push");
    }
    builder.finish().expect("finish")
}

fn bench_rabitq_scan(
    proj: &InMemoryProjection,
    queries: &[Vec<f32>],
    kernel: KernelPreference,
    workers: usize,
    iterations: usize,
) -> (u128, u64) {
    let options = ProjectionSearchOptions::new()
        .with_kernel(kernel)
        .with_max_parallelism(NonZeroUsize::new(workers).unwrap());
    // Warmup
    let warm = proj.search(&queries[0], 10, options).expect("warmup");
    black_box(&warm);

    let mut digest = FNV_OFFSET;
    let start = Instant::now();
    for i in 0..iterations {
        let q = &queries[i % queries.len()];
        let out = proj.search(black_box(q), 10, options).expect("scan");
        mix_u64(&mut digest, out.hits.len() as u64);
        for hit in &out.hits {
            mix_u64(&mut digest, hit.id);
        }
        black_box(&out);
    }
    (start.elapsed().as_nanos(), digest)
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "hawdb-bench-2211-{tag}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn bench_rabitq_encode_and_flush(
    vectors: &[Vec<f32>],
    dim: usize,
    iterations: usize,
) -> (u128, u64) {
    let dir = temp_dir("rabitq-write");
    let mut digest = FNV_OFFSET;
    let start = Instant::now();
    for iter in 0..iterations {
        let path = dir.join(format!("proj-{iter}.hawdb"));
        let config = ProjectionBuildConfig::new(dim, ProjectionIdentity::new(iter as u64 + 1))
            .with_bit_width(RaBitQBitWidth::Four)
            .with_segment_rows(256);
        let mut writer = ProjectionWriter::create(&path, config).expect("create writer");
        for (id, vec) in vectors.iter().enumerate() {
            writer.push(id as u64, vec).expect("push");
        }
        let proj = writer.finish().expect("finish");
        mix_u64(&mut digest, proj.manifest().payload_bytes);
        mix_u64(&mut digest, u64::from(proj.manifest().payload_checksum));
        drop(proj);
        let _ = fs::remove_file(&path);
    }
    let elapsed = start.elapsed().as_nanos();
    let _ = fs::remove_dir_all(&dir);
    (elapsed, digest)
}

fn bench_diskann_write_and_open(graph: &DiskAnnIndex, iterations: usize) -> (u128, u64) {
    let dir = temp_dir("diskann-io");
    let identity = DiskAnnArtifactIdentity {
        source_digest: [7u8; 32],
        binding_digest: [11u8; 32],
        source_epoch: 1,
        generation: 1,
    };
    let mut write_ns = 0u128;
    let mut open_ns = 0u128;
    let mut digest = FNV_OFFSET;

    for iter in 0..iterations {
        let path = dir.join(format!("diskann-{iter}.hawdb"));
        let w_start = Instant::now();
        {
            let mut file = File::create(&path).expect("create diskann file");
            let meta = graph
                .write_artifact(&mut file, identity, None)
                .expect("write_artifact");
            mix_u64(&mut digest, meta.node_count as u64);
        }
        write_ns += w_start.elapsed().as_nanos();

        let o_start = Instant::now();
        {
            let file = File::open(&path).expect("open diskann file");
            let mapped = FileDiskAnn::open_file(file, identity).expect("open_file");
            mix_u64(&mut digest, mapped.metadata().dimension as u64);
            mix_u64(&mut digest, mapped.metadata().node_count as u64);
            black_box(&mapped);
        }
        open_ns += o_start.elapsed().as_nanos();
        let _ = fs::remove_file(&path);
    }
    let _ = fs::remove_dir_all(&dir);
    (write_ns + open_ns, digest)
}

fn main() {
    let vecs_1536 = make_vectors(4_096, 1536, 0x9e37_79b9_7f4a_7c15);
    let queries_1536 = make_vectors(8, 1536, 0xbf58_476d_1ce4_e5b9);
    let proj_4bit_1536 = build_memory_projection(&vecs_1536, 1536, RaBitQBitWidth::Four, 512);
    let proj_1bit_1536 = build_memory_projection(&vecs_1536, 1536, RaBitQBitWidth::One, 512);

    let vecs_768 = make_vectors(4_096, 768, 0x94d0_49bb_1331_11eb);
    let queries_768 = make_vectors(8, 768, 0x2545_f491_4f6c_dd1d);
    let proj_4bit_768 = build_memory_projection(&vecs_768, 768, RaBitQBitWidth::Four, 256);

    let diskann_entries: Vec<(u64, Vec<f32>)> = make_vectors(1_024, 384, 0x517c_c1b7_2722_0a95)
        .into_iter()
        .enumerate()
        .map(|(i, v)| (i as u64, v))
        .collect();
    let diskann_graph = DiskAnnIndex::build(
        384,
        VectorDistance::Cosine,
        diskann_entries,
        DiskAnnBuildConfig {
            max_degree: 16,
            build_beam: 32,
            ..Default::default()
        },
        None,
    )
    .expect("build diskann");

    #[cfg(target_arch = "aarch64")]
    let simd_pref = KernelPreference::Neon;
    #[cfg(not(target_arch = "aarch64"))]
    let simd_pref = KernelPreference::Auto;

    let workloads: [(&str, usize, (u128, u64)); 6] = [
        (
            "rabitq_scan_4bit_1536d_auto_1t",
            40,
            bench_rabitq_scan(
                &proj_4bit_1536,
                &queries_1536,
                KernelPreference::Auto,
                1,
                40,
            ),
        ),
        (
            "rabitq_scan_4bit_1536d_simd_1t",
            40,
            bench_rabitq_scan(&proj_4bit_1536, &queries_1536, simd_pref, 1, 40),
        ),
        (
            "rabitq_scan_1bit_1536d_auto_1t",
            40,
            bench_rabitq_scan(
                &proj_1bit_1536,
                &queries_1536,
                KernelPreference::Auto,
                1,
                40,
            ),
        ),
        (
            "rabitq_scan_4bit_768d_auto_4t",
            100,
            bench_rabitq_scan(&proj_4bit_768, &queries_768, KernelPreference::Auto, 4, 100),
        ),
        (
            "rabitq_encode_flush_4bit_768d",
            3,
            bench_rabitq_encode_and_flush(&vecs_768[..512], 768, 3),
        ),
        (
            "diskann_write_open_1024x384d",
            10,
            bench_diskann_write_and_open(&diskann_graph, 10),
        ),
    ];

    for (name, iters, (elapsed_ns, digest)) in workloads {
        let ns_per_op = elapsed_ns as f64 / iters as f64;
        println!(
            "WORKLOAD {name} iters={iters} elapsed_ns={elapsed_ns} ns_per_op={ns_per_op:.2} digest={digest:#018x}"
        );
    }
}
