// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! P2 burst-write path regressions:
//! - Bounded open FDs (`<= 48` pooled search FDs, total process FDs `< 120` on
//!   Linux) during 125+ consecutive mixed incremental deltas with `autotick=OFF`.
//! - Automatic bounded L0 micro-compaction keeping segment count and
//!   `search_projection/` file count bounded without rewriting large base
//!   segments.
//! - Eviction-triggered RAII reader pins preventing concurrent compaction
//!   cleanup from unlinking artifacts referenced by a live reader snapshot.
//! - Zero-obsolete cleanup fast-path still running full closure verification
//!   whenever an obsolete file exists.

use super::*;
use crate::{SearchOutOfCoreGenerationBuildOptions, SearchProjectionCleanupOptions};
use std::num::NonZeroU64;
use std::path::Path;

fn make_body(id: usize, revision: usize) -> String {
    let mut state = (id as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (revision as u64 + 17);
    let mut words = Vec::with_capacity(48);
    words.push(format!("doc{id}"));
    words.push(format!("rev{revision}"));
    for _ in 0..46 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        words.push(format!("tok{:x}", state & 0xffff_ffff));
    }
    words.join(" ")
}

fn make_row(id: usize, revision: usize, dim: usize) -> SearchProjectionRow {
    let mut embedding = vec![0.0f32; dim];
    embedding[id % dim] = 1.0;
    embedding[(id + revision + 1) % dim] += 0.25;
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("m{id:05}"),
        title: format!("burst doc {id} rev {revision}"),
        body: make_body(id, revision),
        embedding: Some(embedding),
        source_id: None,
        metadata: BTreeMap::from([("kind".to_string(), "thread_msg".to_string())]),
    }
}

fn count_dir_files(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.path().is_file())
        .count()
}

/// Open descriptors of this process that point under `root`. Counting every
/// entry of `/proc/self/fd` would include descriptors of other tests running
/// concurrently in the same lib-test process (hawdb#2370).
#[cfg(target_os = "linux")]
fn open_fd_count(root: &Path) -> usize {
    let root = std::fs::canonicalize(root).unwrap();
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .filter(|target| target.starts_with(&root))
        .count()
}

#[test]
fn burst_125_mixed_writes_with_autotick_off_bounds_fds_files_segments_and_preserves_recall() {
    const BASE_DOCS: usize = 300;
    const BURST_WRITES: usize = 125;
    const DIM: usize = 64;

    let root = unique_embedded_store_test_dir("search_burst_125_writes");
    let search_path = root.join("search");
    {
        let mut index = SearchIndex::open(&search_path).unwrap();
        for id in 0..BASE_DOCS {
            index.upsert_projection_row(make_row(id, 0, DIM)).unwrap();
        }
        index.checkpoint().unwrap();
    }

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        search_path.clone(),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(
        super::super::IncrementalSearchMaintenanceOptions::default(),
    );
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    #[cfg(target_os = "linux")]
    let fds_before = open_fd_count(&root);

    let mut expected_revisions = BTreeMap::<usize, usize>::new();
    for id in 0..BASE_DOCS {
        expected_revisions.insert(id, 0);
    }

    // 125 consecutive mixed deltas (new inserts + repeated updates of existing
    // base & burst docs creating mutation runs), with no external compaction tick.
    for step in 0..BURST_WRITES {
        let (doc_id, rev) = match step % 3 {
            0 => {
                let id = BASE_DOCS + step;
                (id, 1)
            }
            1 => {
                // Update an existing base document (retains mutation run targeting base).
                let id = (step / 3) % 20;
                let next_rev = expected_revisions.get(&id).copied().unwrap_or(0) + 1;
                (id, next_rev)
            }
            _ => {
                // Repeatedly update a recently inserted burst document (like Thread metadata).
                let id = BASE_DOCS;
                let next_rev = expected_revisions.get(&id).copied().unwrap_or(0) + 1;
                (id, next_rev)
            }
        };
        expected_revisions.insert(doc_id, rev);
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: vec![make_row(doc_id, rev, DIM)],
                max_operations: Some(1),
                ..Default::default()
            })
            .unwrap();
    }

    let counts = handle.search_projection_segment_counts().unwrap().unwrap();
    let files_after = count_dir_files(&search_path);
    assert_eq!(counts.document_count(), expected_revisions.len());
    assert!(
        counts.segment_count() <= 24,
        "expected bounded live segments after {BURST_WRITES} burst writes, got {} ({:?})",
        counts.segment_count(),
        counts.segments_by_level()
    );
    assert!(
        files_after <= 240,
        "expected bounded search_projection file count after {BURST_WRITES} burst writes, got {files_after}"
    );

    // Check reader's pooled FD cap directly and process FD delta on Linux.
    {
        let store = handle.read_store().unwrap();
        let reader = &store.out_of_core_search_projection().unwrap().reader;
        assert!(
            reader.pooled_open_file_count() <= 48,
            "search FD pool exceeded 48: {}",
            reader.pooled_open_file_count()
        );
    }
    #[cfg(target_os = "linux")]
    {
        let fds_after = open_fd_count(&root);
        let fd_growth = fds_after.saturating_sub(fds_before);
        assert!(
            fd_growth < 60,
            "FD growth over {BURST_WRITES} writes must stay bounded (< 60), before={fds_before}, after={fds_after}, growth={fd_growth}"
        );
    }

    // Verify search recall & exact latest revisions for updated base doc,
    // repeatedly updated burst doc, and newly inserted final doc.
    for &(check_id, expected_rev) in &[
        (0usize, expected_revisions[&0]),
        (BASE_DOCS, expected_revisions[&BASE_DOCS]),
        (BASE_DOCS + 123, expected_revisions[&(BASE_DOCS + 123)]),
    ] {
        let query = format!("doc{check_id} rev{expected_rev}");
        let hits = handle
            .search_candidates(&SearchCandidateRequest::text(&query, 5))
            .unwrap()
            .into_bounded()
            .result
            .hits;
        let expected_key = format!("memory:m{check_id:05}");
        assert!(
            hits.iter().any(|hit| hit.id == expected_key),
            "expected {expected_key} (rev {expected_rev}) in text hits for '{query}', got {hits:?}"
        );
    }

    // Reopen fresh reader directly from disk to verify full on-disk closure
    // integrity and `0.46.0`-compatible reopen.
    let reopened = crate::SearchOutOfCoreReader::open(&search_path).unwrap();
    assert_eq!(reopened.document_count(), expected_revisions.len());
    assert!(reopened.pooled_open_file_count() <= 48);
    drop(reopened);

    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn evicted_pooled_reader_snapshot_survives_concurrent_compaction_and_cleanup() {
    const DIM: usize = 16;
    let root = unique_embedded_store_test_dir("search_evicted_pin_survives_compaction");
    let search_path = root.join("search");
    {
        let mut index = SearchIndex::open(&search_path).unwrap();
        index.upsert_projection_row(make_row(0, 0, DIM)).unwrap();
        index.checkpoint().unwrap();
    }

    // Append 15 segments directly via generation writer (60 pooled files > 48
    // cap), forcing LRU eviction + eviction-triggered RAII `OrdinaryReaderPin`s.
    let mut reader = crate::SearchOutOfCoreReader::open(&search_path).unwrap();
    for step in 1..=15usize {
        crate::SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            SearchProjectionDelta {
                upserts: vec![make_row(step, 1, DIM)],
                ..Default::default()
            },
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
        reader.refresh().unwrap();
    }
    assert!(
        reader.pooled_open_file_count() <= 48,
        "pooled FDs must stay <= 48, got {}",
        reader.pooled_open_file_count()
    );

    // Compact segments twice on disk while `reader` (the old snapshot) stays alive.
    let policy = crate::SearchOutOfCoreSegmentCompactionPolicy::new(
        std::num::NonZeroUsize::new(2).unwrap(),
        NonZeroU64::new(64 * 1024 * 1024).unwrap(),
    )
    .unwrap();
    let mut compactor = crate::SearchOutOfCoreReader::open(&search_path).unwrap();
    for _ in 0..3 {
        if crate::SearchOutOfCoreGenerationWriter::compact_segments(
            &compactor,
            policy,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap()
        .is_some()
        {
            compactor.refresh().unwrap();
        }
    }
    drop(compactor);

    // Every document in the old snapshot (including those whose FDs were
    // evicted before compaction ran!) must remain readable without ENOENT.
    for step in 0..=15usize {
        let id = format!("memory:m{step:05}");
        let hydrated = reader.hydrate_documents(std::slice::from_ref(&id)).unwrap();
        assert_eq!(
            hydrated.documents.len(),
            1,
            "missing {id} in pinned snapshot"
        );
        assert_eq!(hydrated.documents[0].id, id);
    }

    // Dropping the old snapshot releases all RAII pins so a subsequent delta
    // cleanup reclaims the superseded generation files.
    drop(reader);
    let latest = crate::SearchOutOfCoreReader::open(&search_path).unwrap();
    crate::SearchOutOfCoreGenerationWriter::prepare_delta(
        &latest,
        SearchProjectionDelta {
            upserts: vec![make_row(99, 1, DIM)],
            ..Default::default()
        },
        SearchOutOfCoreGenerationBuildOptions::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    drop(latest);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn zero_obsolete_fast_path_reclaims_planted_obsolete_and_respects_verification_ceiling() {
    const DIM: usize = 16;
    let root = unique_embedded_store_test_dir("search_zero_obsolete_fast_path");
    let search_path = root.join("search");
    {
        let mut index = SearchIndex::open(&search_path).unwrap();
        for id in 0..10 {
            index.upsert_projection_row(make_row(id, 0, DIM)).unwrap();
        }
        index.checkpoint().unwrap();
    }

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        search_path.clone(),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(super::super::IncrementalSearchMaintenanceOptions {
        build_options: SearchOutOfCoreGenerationBuildOptions {
            cleanup_options: SearchProjectionCleanupOptions {
                max_verification_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
                ..SearchProjectionCleanupOptions::default()
            },
            ..Default::default()
        },
        ..Default::default()
    });
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    // 1. No obsolete files present -> fast-path succeeds with 0 deletions.
    let report = handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![make_row(100, 1, DIM)],
            max_operations: Some(1),
            ..Default::default()
        })
        .unwrap();
    let cleanup = report.projection_cleanup.unwrap();
    assert_eq!(cleanup.deleted_files, 0);
    assert!(!cleanup.retry_required);
    assert!(!cleanup.closure_unverified);

    // 2. Plant an obsolete file -> fast-path detects it and delegates to full
    // verified cleanup, reclaiming it safely.
    let obsolete = search_path.join("search_projection_segment_payloads.0.hawdb");
    std::fs::write(&obsolete, b"superseded test artifact").unwrap();
    let report = handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![make_row(101, 1, DIM)],
            max_operations: Some(1),
            ..Default::default()
        })
        .unwrap();
    let cleanup = report.projection_cleanup.unwrap();
    assert_eq!(cleanup.deleted_files, 1);
    assert!(!cleanup.retry_required);
    assert!(!obsolete.exists());

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn concurrent_reader_eviction_and_compaction_cleanup_never_races() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier};

    const DIM: usize = 16;
    const SEGMENTS: usize = 20; // 20 * 4 = 80 pooled artifact files > 48 cap.
    let root = unique_embedded_store_test_dir("search_concurrent_evict_cleanup");
    let search_path = root.join("search");
    {
        let mut index = SearchIndex::open(&search_path).unwrap();
        index.upsert_projection_row(make_row(0, 0, DIM)).unwrap();
        index.checkpoint().unwrap();
    }
    let mut reader = crate::SearchOutOfCoreReader::open(&search_path).unwrap();
    for step in 1..SEGMENTS {
        crate::SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            SearchProjectionDelta {
                upserts: vec![make_row(step, 1, DIM)],
                ..Default::default()
            },
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
        reader.refresh().unwrap();
    }
    assert!(reader.pooled_open_file_count() <= 48);

    // Clone the multi-segment snapshot shared by two concurrent reader threads
    // hammering all 20 segments (forcing continuous LRU eviction & reopen)
    // while the writer thread compacts and triggers generation cleanups.
    let snapshot = Arc::new(reader);
    let stop = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(3));

    let mut threads = Vec::new();
    for worker in 0..2usize {
        let snap = Arc::clone(&snapshot);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&barrier);
        threads.push(std::thread::spawn(move || {
            barrier.wait();
            let mut round = 0usize;
            while !stop.load(Ordering::Relaxed) || round < 4 {
                for offset in 0..SEGMENTS {
                    let step = (offset + worker * 7 + round) % SEGMENTS;
                    let id = format!("memory:m{step:05}");
                    let hydrated = snap.hydrate_documents(std::slice::from_ref(&id)).unwrap();
                    assert_eq!(hydrated.documents.len(), 1);
                    assert_eq!(hydrated.documents[0].id, id);
                }
                round += 1;
            }
        }));
    }

    let policy = crate::SearchOutOfCoreSegmentCompactionPolicy::new(
        std::num::NonZeroUsize::new(2).unwrap(),
        NonZeroU64::new(64 * 1024 * 1024).unwrap(),
    )
    .unwrap()
    .with_level_zero_target_bytes(NonZeroU64::new(64 * 1024 * 1024).unwrap())
    .unwrap()
    .with_max_merge_segments(std::num::NonZeroUsize::new(32).unwrap())
    .unwrap();

    barrier.wait();
    let mut writer_reader = crate::SearchOutOfCoreReader::open(&search_path).unwrap();
    while crate::SearchOutOfCoreGenerationWriter::compact_segments(
        &writer_reader,
        policy,
        SearchOutOfCoreGenerationBuildOptions::default(),
    )
    .unwrap()
    .is_some()
    {
        writer_reader.refresh().unwrap();
    }
    // Run additional delta + cleanup cycles to maximize overlap with reader eviction.
    for extra in 0..6usize {
        crate::SearchOutOfCoreGenerationWriter::prepare_delta(
            &writer_reader,
            SearchProjectionDelta {
                upserts: vec![make_row(SEGMENTS + extra, 1, DIM)],
                ..Default::default()
            },
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
        writer_reader.refresh().unwrap();
    }

    stop.store(true, Ordering::Relaxed);
    for thread in threads {
        thread.join().unwrap();
    }
    drop(snapshot);
    drop(writer_reader);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn multi_segment_burst_cleanup_succeeds_under_tight_working_memory() {
    use crate::SearchOutOfCoreGenerationWriter;
    use std::num::NonZeroUsize;

    const SEGMENTS: usize = 16;
    const DOCS_PER_SEG: usize = 80;
    const DIM: usize = 16;

    let root = unique_embedded_store_test_dir("search_multi_seg_tight_mem");
    let search_path = root.join("search");
    {
        let opts = SearchOutOfCoreGenerationBuildOptions {
            max_content_documents: NonZeroUsize::new(DOCS_PER_SEG).unwrap(),
            ..Default::default()
        };
        let mut writer = SearchOutOfCoreGenerationWriter::create(&search_path, opts).unwrap();
        for seg in 0..SEGMENTS {
            for i in 0..DOCS_PER_SEG {
                let id = seg * DOCS_PER_SEG + i;
                let mut row = make_row(id, 0, DIM);
                let extra = (0..120)
                    .map(|w| format!("seg{seg}doc{i}w{w}"))
                    .collect::<Vec<_>>()
                    .join(" ");
                row.body = format!("{} {extra}", row.body);
                writer.push(row.into_document()).unwrap();
            }
        }
        writer.finish().unwrap();
    }

    // Reserve only 12 MiB total working memory — enough for a single delta
    // build (~8.5 MiB blocking_state) while remaining tight across 16+ segments
    // for O(1) streaming closure verification.
    let build_options = SearchOutOfCoreGenerationBuildOptions {
        lexical_build_memory_bytes: NonZeroU64::new(2 * 1024 * 1024).unwrap(),
        rabitq_build_memory_bytes: NonZeroUsize::new(2 * 1024 * 1024).unwrap(),
        ..Default::default()
    };
    let maintenance = super::super::IncrementalSearchMaintenanceOptions {
        working_memory_bytes: NonZeroU64::new(12 * 1024 * 1024).unwrap(),
        build_options,
        ..Default::default()
    };
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        search_path.clone(),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(maintenance);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    assert_eq!(
        handle
            .search_projection_segment_counts()
            .unwrap()
            .unwrap()
            .segment_count(),
        SEGMENTS
    );

    let mut total_deleted = 0usize;
    for step in 0..24usize {
        let doc_id = if step % 2 == 0 {
            SEGMENTS * DOCS_PER_SEG + step
        } else {
            (step * DOCS_PER_SEG) % (SEGMENTS * DOCS_PER_SEG)
        };
        let report = handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: vec![make_row(doc_id, step + 1, DIM)],
                max_operations: Some(1),
                ..Default::default()
            })
            .unwrap();
        let cleanup = report.projection_cleanup.unwrap();
        assert!(
            !cleanup.closure_unverified,
            "step {step} cleanup failed verification under 12 MiB budget: {cleanup:?}"
        );
        total_deleted += cleanup.deleted_files;
    }

    assert!(
        total_deleted > 0,
        "expected superseded segments from micro-compaction to be reclaimed"
    );
    let counts = handle.search_projection_segment_counts().unwrap().unwrap();
    assert!(
        counts.segment_count() <= SEGMENTS + 8,
        "segment count leaked: {:?}",
        counts
    );

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}
