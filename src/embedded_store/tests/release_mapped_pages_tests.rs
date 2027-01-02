// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::search::SearchOutOfCoreGenerationBuildOptions;
use crate::IncrementalSearchMaintenanceOptions;

fn unit_vector(seed: usize, dim: usize) -> Vec<f32> {
    let mut vector = (0..dim)
        .map(|d| ((seed as f32 + 1.0) * 0.37 + (d as f32) * 0.19).sin())
        .collect::<Vec<_>>();
    let norm = vector.iter().map(|v| v * v).sum::<f32>().sqrt().max(1e-6);
    for value in &mut vector {
        *value /= norm;
    }
    vector
}

fn seed_out_of_core_vector_store(root: &std::path::Path, docs: usize, dim: usize) {
    let search_path = root.join("search");
    let mut index = SearchIndex::open(&search_path).unwrap();
    for id in 0..docs {
        index
            .upsert_projection_row(SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: format!("d{id:05}"),
                title: format!("doc {id}"),
                body: format!("release mapped pages test doc {id} topic {}", id % 17),
                embedding: Some(unit_vector(id, dim)),
                source_id: None,
                metadata: BTreeMap::new(),
            })
            .unwrap();
    }
    index.checkpoint().unwrap();

    // Build an out-of-core DiskANN + RaBitQ generation via incremental open +
    // publish so query handles map immutable `FileDiskAnn` / `FileProjection`.
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions {
        build_options: SearchOutOfCoreGenerationBuildOptions::default(),
        ..Default::default()
    });
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: format!("d{docs:05}"),
                title: format!("doc {docs}"),
                body: "release mapped pages sentinel".into(),
                embedding: Some(unit_vector(docs, dim)),
                source_id: None,
                metadata: BTreeMap::new(),
            }],
            max_operations: Some(1),
            ..Default::default()
        })
        .unwrap();
}

#[cfg(target_os = "linux")]
fn mapped_file_rss_under(root: &std::path::Path) -> (Vec<String>, u64) {
    let prefix = root.to_string_lossy();
    let smaps = std::fs::read_to_string("/proc/self/smaps").expect("read /proc/self/smaps");
    let mut perms = Vec::new();
    let mut rss_kib = 0u64;
    let mut active = false;
    for line in smaps.lines() {
        if let Some((_, rest)) = line.split_once(' ')
            && line.contains('-')
        {
            let mut fields = rest.split_whitespace();
            let perm = fields.next().unwrap_or("");
            let path = fields.nth(3).unwrap_or("");
            active = !path.is_empty() && path.starts_with(prefix.as_ref());
            if active {
                perms.push(perm.to_string());
            }
            continue;
        }
        if active
            && let Some(value) = line.strip_prefix("Rss:")
            && let Some(kib_str) = value.split_whitespace().next()
            && let Ok(kib) = kib_str.parse::<u64>()
        {
            rss_kib = rss_kib.saturating_add(kib);
        }
    }
    (perms, rss_kib)
}

#[test]
fn concurrent_queries_with_release_mapped_pages_match_disabled_baseline() {
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot,
    };
    use std::num::NonZeroUsize;

    const WORKERS: usize = 4;
    const DOCS: usize = 600;
    const DIM: usize = 64;
    let root = unique_embedded_store_test_dir("release_mapped_pages_concurrent");
    seed_out_of_core_vector_store(&root, DOCS, DIM);

    let queries: Vec<Vec<f32>> = (0..6).map(|q| unit_vector(10_000 + q, DIM)).collect();

    // Each out-of-core query needs one foreground I/O slot. Give both
    // variants the same capacity so all workers can enter without waiting
    // even when the host disk reports a shallower queue.
    let open = |options| {
        // Each vector admission reserves about 536 MiB plus store overhead.
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(4 << 30),
                result_budget_bytes: 256 << 20,
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(WORKERS).unwrap(), None, None),
                // Shared-host admission can use a quarter of available memory.
                RuntimeMemorySnapshot::from_limits(
                    Some(24 << 30),
                    Some(16 << 30),
                    None,
                    None,
                    None,
                ),
            ),
            IoConcurrencyBudget::new(WORKERS, 1),
        );
        assert_eq!(governor.snapshot().limits.memory_budget_bytes, 4 << 30);
        EmbeddedStoreHandle::open_with_options_and_runtime_governor(options, governor)
            .unwrap()
            .0
    };

    // Baseline with release_mapped_pages_after_search = false (default).
    let baseline_options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        root.join("search"),
        GraphMode::ShadowReadOnly,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default());
    assert!(!baseline_options.release_mapped_pages_after_search);
    let baseline_handle = open(baseline_options);

    let baseline_results: Vec<Vec<(String, u64)>> = queries
        .iter()
        .map(|embedding| {
            let output = baseline_handle
                .search_candidates(
                    &SearchCandidateRequest::vector(embedding.clone(), 12)
                        .with_rank_window(Some(48)),
                )
                .unwrap();
            output
                .into_bounded()
                .result
                .hits
                .iter()
                .map(|hit| (hit.id.clone(), hit.score.to_bits()))
                .collect()
        })
        .collect();
    drop(baseline_handle);

    // Reopen with release_mapped_pages_after_search = true and query concurrently.
    let enabled_options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        root.join("search"),
        GraphMode::ShadowReadOnly,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_release_mapped_pages_after_search(true);
    let enabled_handle = open(enabled_options);

    std::thread::scope(|scope| {
        for worker in 0..WORKERS {
            let handle = &enabled_handle;
            let queries = &queries;
            let baseline_results = &baseline_results;
            scope.spawn(move || {
                for round in 0..4 {
                    let q_idx = (worker + round) % queries.len();
                    let output = handle
                        .search_candidates(
                            &SearchCandidateRequest::vector(queries[q_idx].clone(), 12)
                                .with_rank_window(Some(48)),
                        )
                        .unwrap();
                    let actual: Vec<(String, u64)> = output
                        .into_bounded()
                        .result
                        .hits
                        .iter()
                        .map(|hit| (hit.id.clone(), hit.score.to_bits()))
                        .collect();
                    assert_eq!(
                        actual, baseline_results[q_idx],
                        "worker {worker} round {round} query {q_idx} diverged"
                    );
                }
            });
        }
    });

    drop(enabled_handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn single_query_with_release_mapped_pages_drops_rss_file_on_unix() {
    const DOCS: usize = 2500;
    const DIM: usize = 128;
    let root = unique_embedded_store_test_dir("release_mapped_pages_rss_drop");
    seed_out_of_core_vector_store(&root, DOCS, DIM);
    let query_vec = unit_vector(77_777, DIM);

    // Phase 1: default (release_mapped_pages_after_search = false) keeps RssFile resident.
    let retained_rss_kib = {
        let options = EmbeddedStoreOpenOptions::with_search_projection(
            root.join("graph"),
            root.join("search"),
            GraphMode::ShadowReadOnly,
        )
        .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default());
        let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
        let output = handle
            .search_candidates(
                &SearchCandidateRequest::vector(query_vec.clone(), 10).with_rank_window(Some(64)),
            )
            .unwrap();
        assert_eq!(output.into_bounded().result.hits.len(), 10);
        let (perms, rss_kib) = mapped_file_rss_under(&root.join("search"));
        assert!(!perms.is_empty(), "expected mapped search files under root");
        for perm in &perms {
            assert!(
                perm.starts_with("r-") && !perm.contains('w') && perm.ends_with('s'),
                "expected read-only shared mapping, got {perm}"
            );
        }
        assert!(
            rss_kib >= 128,
            "expected faulted RssFile >= 128 KiB with option off, got {rss_kib} KiB"
        );
        drop(handle);
        rss_kib
    };

    // Phase 2: release_mapped_pages_after_search = true drops RssFile right after the query.
    let enabled_options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        root.join("search"),
        GraphMode::ShadowReadOnly,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_release_mapped_pages_after_search(true);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(enabled_options).unwrap();
    let output = handle
        .search_candidates(
            &SearchCandidateRequest::vector(query_vec, 10).with_rank_window(Some(64)),
        )
        .unwrap();
    assert_eq!(output.into_bounded().result.hits.len(), 10);
    let (_, rss_after_release_kib) = mapped_file_rss_under(&root.join("search"));
    assert!(
        rss_after_release_kib < retained_rss_kib / 4,
        "expected RssFile drop after query with release_mapped_pages_after_search=true: off={retained_rss_kib} KiB on={rss_after_release_kib} KiB"
    );

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}
