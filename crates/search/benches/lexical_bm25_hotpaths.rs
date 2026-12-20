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

    // Wide queries (16 and 30 distinct words -> ~32 and ~60 analyzed terms,
    // right up to the 64-term analyzer cap) over a monotonically rising corpus
    // to exercise frequent heap-floor threshold updates in full search.
    let wide_token = |t: usize| -> String {
        let hi = (b'a' + (t / 26) as u8) as char;
        let lo = (b'a' + (t % 26) as u8) as char;
        format!("wterm{hi}{lo}")
    };
    let wide_root = temp_dir("lexical_bm25_wide_frequent_updates");
    {
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &wide_root,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        for id in 0..4096usize {
            let mut words = Vec::with_capacity(48);
            // Rising TF with document ordinal forces repeated top-10 floor updates.
            let reps = 1 + (id / 512);
            for t in 0..30usize {
                if (id + t).is_multiple_of(3) {
                    let token = wide_token(t);
                    for _ in 0..reps {
                        words.push(token.clone());
                    }
                }
            }
            writer
                .push(SearchDocument {
                    id: format!("wdoc:{id:06}"),
                    title: format!("wide {id}"),
                    content: words.join(" "),
                    embedding: None,
                    metadata: BTreeMap::new(),
                })
                .unwrap();
        }
        writer.finish().unwrap();
    }
    let wide_reader = SearchOutOfCoreReader::open(&wide_root).unwrap();
    let query_16: String = (0..16).map(wide_token).collect::<Vec<_>>().join(" ");
    let query_30: String = (0..30).map(wide_token).collect::<Vec<_>>().join(" ");

    run_case("bm25_wand_4k_top10_32analyzed_frequent_updates", 25, || {
        let out = wide_reader
            .search_with_hydration(
                &query_16,
                None,
                SearchMode::Text,
                top10.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::ScoresOnly,
            )
            .unwrap();
        (out.result.hits.len(), digest_hits(&out.result.hits))
    });

    run_case("bm25_wand_4k_top10_60analyzed_frequent_updates", 20, || {
        let out = wide_reader
            .search_with_hydration(
                &query_30,
                None,
                SearchMode::Text,
                top10.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::ScoresOnly,
            )
            .unwrap();
        (out.result.hits.len(), digest_hits(&out.result.hits))
    });

    drop(wide_reader);
    let _ = std::fs::remove_dir_all(wide_root);

    // High-DF multi-frame WAND pruning case (#2210): a common term spans 128
    // 128-posting LXP1 frames (16,384 postings), while rare anchor terms appear
    // only in frame 0 and establish a Top-10 BM25 floor that prunes frames 1..127.
    let pruned_root = temp_dir("lexical_bm25_pruned_high_df_frames");
    {
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &pruned_root,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        for id in 0..doc_count {
            let content = if id < 16 {
                "rareanchor rareanchor rareanchor beacon beacon commonword filler payload body"
                    .to_string()
            } else {
                format!(
                    "commonword ordinary{} document payload body words text",
                    id % 128
                )
            };
            writer
                .push(SearchDocument {
                    id: format!("pdoc:{id:06}"),
                    title: format!("pruned {id}"),
                    content,
                    embedding: None,
                    metadata: BTreeMap::new(),
                })
                .unwrap();
        }
        writer.finish().unwrap();
    }
    let pruned_reader = SearchOutOfCoreReader::open(&pruned_root).unwrap();
    let pruned_top10 = SearchQueryOptions {
        limit: 10,
        rank_window: Some(10),
        ..top10.clone()
    };
    run_case("bm25_wand_16k_top10_pruned_high_df_frames", 80, || {
        let out = pruned_reader
            .search_with_hydration(
                "rareanchor beacon commonword",
                None,
                SearchMode::Hybrid,
                pruned_top10.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::ScoresOnly,
            )
            .unwrap();
        (out.result.hits.len(), digest_hits(&out.result.hits))
    });
    run_case("bm25_text_16k_top10_exhaustive_high_df", 40, || {
        let out = pruned_reader
            .search_with_hydration(
                "rareanchor beacon commonword",
                None,
                SearchMode::Text,
                top10.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::ScoresOnly,
            )
            .unwrap();
        (out.result.hits.len(), digest_hits(&out.result.hits))
    });
    drop(pruned_reader);
    let _ = std::fs::remove_dir_all(pruned_root);

    drop(reader);
    let _ = std::fs::remove_dir_all(root);
}
