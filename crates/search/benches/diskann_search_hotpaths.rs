// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use hawdb_core::VectorIndexBackend;
use hawdb_search::{
    SearchDocument, SearchEmbeddingManifest, SearchHitHydration, SearchIndex, SearchMode,
    SearchOutOfCoreExecutionContext, SearchOutOfCoreGenerationBuildOptions,
    SearchOutOfCoreGenerationWriter, SearchOutOfCoreReader, SearchProjectionDelta,
    SearchProjectionKind, SearchProjectionRow, SearchQueryOptions, VectorSearchExecutionOptions,
};

fn make_embedding(seed: usize, dim: usize) -> Vec<f32> {
    let mut out = Vec::with_capacity(dim);
    let mut state = (seed as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x517c_c1b7_2722_0a95;
    let mut norm_sq = 0.0_f64;
    for _ in 0..dim {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        let bits = state.wrapping_mul(0x2545_f491_4f6c_dd1d);
        let val = ((bits >> 40) as f32 / ((1u32 << 24) as f32)) * 2.0 - 1.0;
        norm_sq += f64::from(val) * f64::from(val);
        out.push(val);
    }
    let inv = (1.0 / norm_sq.sqrt()) as f32;
    for v in &mut out {
        *v *= inv;
    }
    out
}

fn make_doc(id: usize, dim: usize, salt: usize) -> SearchDocument {
    make_row(id, dim, salt).into_document()
}

fn make_row(id: usize, dim: usize, salt: usize) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("{id:06}"),
        title: format!("document title {id}"),
        body: format!("search content payload for benchmark document {id}"),
        embedding: Some(make_embedding(id + salt, dim)),
        source_id: Some(format!("src-{}", id % 8)),
        metadata: BTreeMap::from([("bucket".into(), format!("b{}", id % 8))]),
    }
}

fn digest_hits(hits: &[hawdb_search::SearchHit]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mix = |h: &mut u64, bytes: &[u8]| {
        for &b in bytes {
            *h ^= u64::from(b);
            *h = h.wrapping_mul(0x1000_0000_01b3);
        }
    };
    for hit in hits {
        mix(&mut hash, hit.id.as_bytes());
        mix(&mut hash, &hit.vector_score.to_bits().to_le_bytes());
        mix(&mut hash, &hit.score.to_bits().to_le_bytes());
    }
    hash
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir =
        std::env::temp_dir().join(format!("hawdb_bench_{name}_{}_{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run_case(name: &str, iters: usize, mut f: impl FnMut() -> (usize, u64)) {
    // 1 warmup iteration before timing.
    let (warm_rows, warm_digest) = f();
    black_box((warm_rows, warm_digest));
    let start = Instant::now();
    let mut last_rows = 0usize;
    let mut last_digest = 0u64;
    for _ in 0..iters {
        let (rows, digest) = f();
        last_rows = rows;
        last_digest = digest;
        black_box((rows, digest));
    }
    let us_per_iter = start.elapsed().as_secs_f64() * 1_000_000.0 / iters as f64;
    println!(
        "{name}: {us_per_iter:.2} us/iter (iters={iters}, rows={last_rows}, digest={last_digest:#018x})"
    );
}

fn main() {
    // --- Out-of-core DiskANN fixtures (2,048 docs x 128d) ---
    let ooc_dim = 128usize;
    let ooc_count = 2_048usize;
    let ooc_query = make_embedding(999_001, ooc_dim);

    let single_root = temp_dir("ooc_diskann_single");
    {
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &single_root,
            SearchOutOfCoreGenerationBuildOptions {
                embedding_manifest: Some(SearchEmbeddingManifest {
                    model: "bench-diskann".into(),
                    version: Some("v1".into()),
                    dimension: ooc_dim,
                }),
                vector_backend: Some(VectorIndexBackend::default()),
                ..Default::default()
            },
        )
        .unwrap();
        for id in 0..ooc_count {
            writer.push(make_doc(id, ooc_dim, 0)).unwrap();
        }
        writer.finish().unwrap();
    }
    let single_reader = SearchOutOfCoreReader::open(&single_root).unwrap();

    let multi_root = temp_dir("ooc_diskann_multi");
    {
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &multi_root,
            SearchOutOfCoreGenerationBuildOptions {
                embedding_manifest: Some(SearchEmbeddingManifest {
                    model: "bench-diskann".into(),
                    version: Some("v1".into()),
                    dimension: ooc_dim,
                }),
                vector_backend: Some(VectorIndexBackend::default()),
                ..Default::default()
            },
        )
        .unwrap();
        for id in 0..ooc_count {
            writer.push(make_doc(id, ooc_dim, 0)).unwrap();
        }
        writer.finish().unwrap();
        // Delta generation activates multi-layer visibility.
        let base_reader = SearchOutOfCoreReader::open(&multi_root).unwrap();
        let delta_rows: Vec<SearchProjectionRow> = (0..ooc_count)
            .step_by(16)
            .map(|id| make_row(id, ooc_dim, 50_000))
            .collect();
        let update = SearchOutOfCoreGenerationWriter::prepare_delta(
            &base_reader,
            SearchProjectionDelta {
                upserts: delta_rows,
                ..Default::default()
            },
            SearchOutOfCoreGenerationBuildOptions {
                embedding_manifest: Some(SearchEmbeddingManifest {
                    model: "bench-diskann".into(),
                    version: Some("v1".into()),
                    dimension: ooc_dim,
                }),
                vector_backend: Some(VectorIndexBackend::default()),
                ..Default::default()
            },
        )
        .unwrap();
        update.finish().unwrap();
        drop(base_reader);
    }
    let multi_reader = SearchOutOfCoreReader::open(&multi_root).unwrap();

    let ooc_options = SearchQueryOptions {
        limit: 10,
        offset: 0,
        rank_window: None,
        fusion_weights: Default::default(),
        metadata_filters: BTreeMap::new(),
        policy_epoch: None,
    };

    run_case("ooc_diskann_vector_2k_d128_top10", 30, || {
        let out = single_reader
            .search_with_hydration(
                "",
                Some(&ooc_query),
                SearchMode::Vector,
                ooc_options.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Documents,
            )
            .unwrap();
        (out.result.hits.len(), digest_hits(&out.result.hits))
    });

    run_case(
        "ooc_diskann_multilayer_visibility_2k_d128_top10",
        30,
        || {
            let out = multi_reader
                .search_with_hydration(
                    "",
                    Some(&ooc_query),
                    SearchMode::Vector,
                    ooc_options.clone(),
                    SearchOutOfCoreExecutionContext::default(),
                    SearchHitHydration::Documents,
                )
                .unwrap();
            (out.result.hits.len(), digest_hits(&out.result.hits))
        },
    );

    // --- Resident DiskANN fixtures (4,096 docs x 64d) ---
    let res_dim = 64usize;
    let res_count = 4_096usize;
    let res_query = make_embedding(777_001, res_dim);

    let mut clean_index = SearchIndex::in_memory();
    for id in 0..res_count {
        clean_index.upsert(make_doc(id, res_dim, 0)).unwrap();
    }
    // Warm the resident DiskANN cache before timing queries.
    let warm_opts = SearchQueryOptions {
        limit: 10,
        offset: 0,
        rank_window: None,
        fusion_weights: Default::default(),
        metadata_filters: BTreeMap::new(),
        policy_epoch: None,
    };
    let _ = clean_index
        .try_search_with_options_context(
            "",
            Some(&res_query),
            SearchMode::Vector,
            warm_opts.clone(),
            VectorSearchExecutionOptions::default(),
        )
        .unwrap();

    run_case("resident_diskann_unfiltered_4k_d64_top10", 50, || {
        let out = clean_index
            .try_search_with_options_context(
                "",
                Some(&res_query),
                SearchMode::Vector,
                warm_opts.clone(),
                VectorSearchExecutionOptions::default(),
            )
            .unwrap();
        (out.hits.len(), digest_hits(&out.hits))
    });

    let mut filtered_opts = warm_opts.clone();
    filtered_opts
        .metadata_filters
        .insert("bucket".into(), "b3".into());
    run_case("resident_diskann_filtered_4k_d64_top10", 50, || {
        let out = clean_index
            .try_search_with_options_context(
                "",
                Some(&res_query),
                SearchMode::Vector,
                filtered_opts.clone(),
                VectorSearchExecutionOptions::default(),
            )
            .unwrap();
        (out.hits.len(), digest_hits(&out.hits))
    });

    // Dirty overlay (16 mutated docs on top of cached DiskANN graph).
    for id in (0..res_count).step_by(256) {
        clean_index.upsert(make_doc(id, res_dim, 90_000)).unwrap();
    }
    run_case("resident_diskann_dirty_overlay_4k_d64_top10", 50, || {
        let out = clean_index
            .try_search_with_options_context(
                "",
                Some(&res_query),
                SearchMode::Vector,
                warm_opts.clone(),
                VectorSearchExecutionOptions::default(),
            )
            .unwrap();
        (out.hits.len(), digest_hits(&out.hits))
    });

    drop((single_reader, multi_reader));
    let _ = std::fs::remove_dir_all(single_root);
    let _ = std::fs::remove_dir_all(multi_root);
}
