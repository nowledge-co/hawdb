// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use hawdb_search::{
    SearchDocument, SearchHitHydration, SearchMode, SearchOutOfCoreExecutionContext,
    SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter, SearchOutOfCoreReader,
    SearchQueryOptions,
};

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
        mix(&mut hash, &hit.text_score.to_bits().to_le_bytes());
        mix(&mut hash, &hit.score.to_bits().to_le_bytes());
    }
    hash
}

fn run_case(name: &str, iters: usize, mut f: impl FnMut() -> (usize, u64)) {
    // 5 warmup iterations ensure OS page cache and allocator pools stabilize.
    for _ in 0..5 {
        let (warm_rows, warm_digest) = f();
        black_box((warm_rows, warm_digest));
    }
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
    let doc_count = 16_384usize;
    let root = temp_dir("lexical_bm25_hotpaths");
    {
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &root,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        for id in 0..doc_count {
            let content = if id < 24 {
                // High-TF early hits establish a strong Top-10 BM25 floor in frame 0.
                "storage storage storage storage storage graph graph graph graph index index index query query query engine engine engine distributed transaction latency memory throughput vector search".to_string()
            } else if id % 256 == 0 {
                "storage graph index query engine distributed transaction latency memory throughput vector search".to_string()
            } else if id % 17 == 0 {
                format!(
                    "storage graph engine latency memory vector common{} payload text words",
                    id % 64
                )
            } else if id % 5 == 0 {
                format!(
                    "storage query distributed throughput search common{} body text",
                    id % 96
                )
            } else if id % 3 == 0 {
                format!("storage common{} ordinary document content body", id % 128)
            } else {
                format!("common{} generic note text without rare keywords", id % 256)
            };
            writer
                .push(SearchDocument {
                    id: format!("doc:{id:06}"),
                    title: format!("note {id}"),
                    content,
                    embedding: None,
                    metadata: BTreeMap::from([
                        ("kind".into(), "memory".into()),
                        ("bucket".into(), format!("b{}", id % 8)),
                    ]),
                })
                .unwrap();
        }
        writer.finish().unwrap();
    }
    let reader = SearchOutOfCoreReader::open(&root).unwrap();

    let top10 = SearchQueryOptions {
        limit: 10,
        offset: 0,
        rank_window: None,
        fusion_weights: Default::default(),
        metadata_filters: BTreeMap::new(),
        policy_epoch: None,
    };
    let top50 = SearchQueryOptions {
        limit: 50,
        ..top10.clone()
    };

    run_case("bm25_wand_16k_top10_3terms_scores_only", 40, || {
        let out = reader
            .search_with_hydration(
                "storage graph index",
                None,
                SearchMode::Text,
                top10.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::ScoresOnly,
            )
            .unwrap();
        (out.result.hits.len(), digest_hits(&out.result.hits))
    });

    run_case("bm25_wand_16k_top10_6terms_scores_only", 40, || {
        let out = reader
            .search_with_hydration(
                "storage graph index query engine transaction",
                None,
                SearchMode::Text,
                top10.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::ScoresOnly,
            )
            .unwrap();
        (out.result.hits.len(), digest_hits(&out.result.hits))
    });

    run_case("bm25_wand_16k_top10_12terms_scores_only", 40, || {
        let out = reader
            .search_with_hydration(
                "storage graph index query engine distributed transaction latency memory throughput vector search",
                None,
                SearchMode::Text,
                top10.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::ScoresOnly,
            )
            .unwrap();
        (out.result.hits.len(), digest_hits(&out.result.hits))
    });

    run_case("bm25_wand_16k_top50_3terms_documents", 30, || {
        let out = reader
            .search_with_hydration(
                "storage graph engine",
                None,
                SearchMode::Text,
                top50.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Documents,
            )
            .unwrap();
        (out.result.hits.len(), digest_hits(&out.result.hits))
    });

    run_case("bm25_single_term_16k_top10_scores_only", 40, || {
        let out = reader
            .search_with_hydration(
                "storage",
                None,
                SearchMode::Text,
                top10.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::ScoresOnly,
            )
            .unwrap();
        (out.result.hits.len(), digest_hits(&out.result.hits))
    });

    drop(reader);
    let _ = std::fs::remove_dir_all(root);
}
