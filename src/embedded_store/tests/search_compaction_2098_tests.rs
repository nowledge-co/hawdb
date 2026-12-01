// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Search segment compaction through the embedded facade (#2098).
//!
//! `compact_search_projection_segments_with_context` used to build its
//! `BuildMemory` without a host admission (unlike the delta path, which goes
//! through `SearchGenerationAdmission::from_permit`), so every compaction's
//! generation cleanup refused with "bound cleanup requires the originating
//! admission". It now runs the build under its permit. Its selection also
//! skips merges whose vectors exceed the DiskANN build bound instead of
//! selecting them and being refused on every call.

use super::*;
use crate::search::{
    SearchOutOfCoreSegmentCompactionPolicy, SearchOutOfCoreSegmentCompactionStopReason,
};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

const BOOTSTRAP_DOCUMENTS: usize = 8;

fn row(id: usize) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("m{id}"),
        title: format!("memory {id}"),
        body: format!("compactiontoken{id} shared body words"),
        embedding: Some((0..16).map(|axis| ((id + axis) % 7) as f32 + 0.5).collect()),
        source_id: None,
        metadata: BTreeMap::new(),
    }
}

fn delta(id: usize) -> SearchProjectionDelta {
    SearchProjectionDelta {
        upserts: vec![row(id)],
        max_operations: Some(1),
        ..Default::default()
    }
}

fn files(root: &Path) -> BTreeSet<String> {
    std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

/// Generation numbers of every generation-named projection file.
fn file_generations(root: &Path) -> BTreeSet<u64> {
    files(root)
        .iter()
        .filter_map(|name| {
            let stem = name.strip_prefix("search_")?.strip_suffix(".hawdb")?;
            stem.rsplit('.').next()?.parse().ok()
        })
        .collect()
}

fn plant_obsolete(root: &Path) -> PathBuf {
    let path = root.join("search_projection_segment_payloads.0.hawdb");
    std::fs::write(&path, b"superseded by an earlier generation").unwrap();
    path
}

fn bootstrap(search_path: &Path) {
    let mut index = SearchIndex::open(search_path).unwrap();
    for id in 0..BOOTSTRAP_DOCUMENTS {
        index.upsert_projection_row(row(id)).unwrap();
    }
    index.checkpoint().unwrap();
}

fn open_maintained(root: &Path) -> (EmbeddedStoreHandle, EmbeddedStoreOpenOptions) {
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        root.join("search"),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(Default::default());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options.clone()).unwrap();
    (handle, options)
}

/// Bootstrap segment plus three single-document delta segments, all level 0.
fn four_segment_store(name: &str) -> (PathBuf, EmbeddedStoreHandle, EmbeddedStoreOpenOptions) {
    let root = unique_embedded_store_test_dir(name);
    bootstrap(&root.join("search"));
    let (handle, options) = open_maintained(&root);
    for round in 1..=3 {
        let report = handle
            .apply_search_projection_delta_and_checkpoint(delta(BOOTSTRAP_DOCUMENTS + round))
            .unwrap();
        let cleanup = report.projection_cleanup.expect("delta ran cleanup");
        eprintln!("delta {round} cleanup: {cleanup:?}");
    }
    (root, handle, options)
}

fn text_hits(handle: &EmbeddedStoreHandle, token: &str) -> Vec<String> {
    handle
        .search_candidates(&SearchCandidateRequest::text(token, 5))
        .unwrap()
        .into_bounded()
        .result
        .hits
        .into_iter()
        .map(|hit| hit.id)
        .collect()
}

fn all_ids() -> Vec<String> {
    (0..BOOTSTRAP_DOCUMENTS)
        .chain(BOOTSTRAP_DOCUMENTS + 1..=BOOTSTRAP_DOCUMENTS + 3)
        .map(|id| format!("memory:m{id}"))
        .collect()
}

fn check_search(handle: &EmbeddedStoreHandle, label: &str) {
    for id in [0, BOOTSTRAP_DOCUMENTS + 1, BOOTSTRAP_DOCUMENTS + 3] {
        let hits = text_hits(handle, &format!("compactiontoken{id}"));
        eprintln!("{label}: compactiontoken{id} -> {hits:?}");
        assert_eq!(
            hits.first(),
            Some(&format!("memory:m{id}")),
            "{label}: top hit"
        );
    }
    let ids = all_ids();
    let rows = handle.search_projection_documents(&ids, ids.len()).unwrap();
    assert_eq!(rows.len(), BOOTSTRAP_DOCUMENTS + 3, "{label}");
}

// Fields are read through `Debug` in failure messages.
#[allow(dead_code)]
#[derive(Debug)]
struct Observation {
    label: &'static str,
    source_segment_count: usize,
    deleted_files: usize,
    pending_files: usize,
    pending_stages: usize,
    retry_required: bool,
    closure_unverified: bool,
    planted_survived: bool,
    removed: BTreeSet<String>,
    added: BTreeSet<String>,
    generations_after: BTreeSet<u64>,
}

fn compact_through_handle(
    handle: &EmbeddedStoreHandle,
    search_path: &Path,
    label: &'static str,
) -> Observation {
    let planted = plant_obsolete(search_path);
    let before = files(search_path);
    let report = handle
        .compact_search_projection_segments_with_context(
            SearchOutOfCoreSegmentCompactionPolicy::default(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed,
        "{label}"
    );
    let compaction = report.compaction().expect("a compaction ran");
    let build = compaction.build();
    let after = files(search_path);
    let observation = Observation {
        label,
        source_segment_count: compaction.source_segment_count(),
        deleted_files: build.cleanup_deleted_files,
        pending_files: build.cleanup_pending_files,
        pending_stages: build.cleanup_pending_stages,
        retry_required: build.cleanup_retry_required,
        closure_unverified: build.cleanup_closure_unverified,
        planted_survived: planted.exists(),
        removed: before.difference(&after).cloned().collect(),
        added: after.difference(&before).cloned().collect(),
        generations_after: file_generations(search_path),
    };
    eprintln!("{observation:#?}");
    observation
}

/// The public handle path Mem uses. Correct behavior: a completed compaction
/// verifies the new closure and reclaims superseded generation files.
#[test]
#[cfg(feature = "background-maintenance")]
fn issue_2098_handle_compaction_reclaims_superseded_generations() {
    let (root, handle, options) = four_segment_store("issue_2098_handle_compaction_cleanup");
    let search_path = root.join("search");
    eprintln!(
        "before compaction: generations {:?} files {:?}",
        file_generations(&search_path),
        files(&search_path)
    );
    check_search(&handle, "before compaction");

    let first = compact_through_handle(&handle, &search_path, "first handle compaction");
    check_search(&handle, "after first compaction");
    let second = compact_through_handle(&handle, &search_path, "second handle compaction");
    check_search(&handle, "after second compaction");

    drop(handle);
    let (reopened, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    let planted_after_reopen = search_path
        .join("search_projection_segment_payloads.0.hawdb")
        .exists();
    eprintln!(
        "after reopen: planted survives {planted_after_reopen}, generations {:?}",
        file_generations(&search_path)
    );
    check_search(&reopened, "after reopen");

    // A later delta publication (permit-backed admission) runs its own
    // cleanup; before #2098 it was what reclaimed the compactions' leftovers.
    let later = reopened
        .apply_search_projection_delta_and_checkpoint(delta(BOOTSTRAP_DOCUMENTS + 4))
        .unwrap()
        .projection_cleanup
        .expect("delta ran cleanup");
    let planted_after_delta = search_path
        .join("search_projection_segment_payloads.0.hawdb")
        .exists();
    eprintln!(
        "later delta cleanup: {later:?}; planted survives {planted_after_delta}; generations {:?}",
        file_generations(&search_path)
    );
    let planted = plant_obsolete(&search_path);

    // The explicit cleanup entry point (Foreground typed-maintenance
    // admission) still reclaims a planted obsolete file.
    let explicit = reopened
        .retry_search_projection_cleanup(Default::default())
        .unwrap();
    eprintln!(
        "explicit retry_search_projection_cleanup: deleted {} retry {} unverified {} failures {:?}; generations now {:?}",
        explicit.deleted_files,
        explicit.retry_required,
        explicit.closure_unverified,
        explicit.failure_kinds,
        file_generations(&search_path)
    );
    assert!(!planted.exists());
    check_search(&reopened, "after explicit cleanup");
    let snapshot = reopened.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(reopened);
    std::fs::remove_dir_all(&root).unwrap();

    for observation in [&first, &second] {
        assert_eq!(observation.source_segment_count, 2, "{observation:#?}");
        assert!(!observation.closure_unverified, "{observation:#?}");
        assert!(!observation.retry_required, "{observation:#?}");
        assert_eq!(observation.pending_stages, 0, "{observation:#?}");
        assert!(!observation.planted_survived, "{observation:#?}");
        assert!(observation.deleted_files > 0, "{observation:#?}");
    }
}

/// The cleanup-retry flag a host polls stays clear after a handle compaction,
/// and the compaction itself, not a later delta, removes the superseded
/// segment generations.
#[test]
#[cfg(feature = "background-maintenance")]
fn issue_2098_handle_compaction_leaves_no_cleanup_retry() {
    let (root, handle, _) = four_segment_store("issue_2098_handle_compaction_retry_flag");
    let search_path = root.join("search");
    let before = file_generations(&search_path);
    let report = handle
        .compact_search_projection_segments_with_context(
            SearchOutOfCoreSegmentCompactionPolicy::default(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
    let outcome = report
        .compaction()
        .expect("a compaction ran")
        .build()
        .cleanup_outcome();
    let after = file_generations(&search_path);
    eprintln!("cleanup {outcome:?}; generations {before:?} -> {after:?}");
    assert!(!outcome.retry_required, "{outcome:?}");
    assert!(!outcome.closure_unverified, "{outcome:?}");
    assert_eq!(outcome.pending_files, 0, "{outcome:?}");
    assert!(outcome.deleted_files > 0, "{outcome:?}");
    // The two merged segments' generations are gone; the unselected ones and
    // the new generation remain.
    let before: Vec<u64> = before.into_iter().collect();
    let newest = *after.last().unwrap();
    assert!(newest > before[3]);
    assert_eq!(
        after,
        BTreeSet::from([before[2], before[3], newest]),
        "{before:?}"
    );
    check_search(&handle, "after compaction");
    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(handle);
    std::fs::remove_dir_all(&root).unwrap();
}

/// Reference: the same store state compacted through the unbound,
/// no-reservation crate API (`compact_segments`, default task context).
#[test]
fn issue_2098_direct_unbound_compaction_reclaims_superseded_generations() {
    let (root, handle, _) = four_segment_store("issue_2098_direct_compaction_cleanup");
    let search_path = root.join("search");
    drop(handle);
    let planted = plant_obsolete(&search_path);
    let reader = crate::SearchOutOfCoreReader::open(&search_path).unwrap();
    let report = crate::SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        SearchOutOfCoreSegmentCompactionPolicy::default(),
        Default::default(),
    )
    .unwrap()
    .expect("a compaction ran");
    drop(reader);
    let build = report.build();
    eprintln!(
        "direct compaction: deleted {} pending {} stages {} retry {} unverified {} planted survives {} generations {:?}",
        build.cleanup_deleted_files,
        build.cleanup_pending_files,
        build.cleanup_pending_stages,
        build.cleanup_retry_required,
        build.cleanup_closure_unverified,
        planted.exists(),
        file_generations(&search_path)
    );
    let unverified = build.cleanup_closure_unverified;
    let survived = planted.exists();
    std::fs::remove_dir_all(&root).unwrap();
    assert!(!unverified);
    assert!(!survived);
}

// ---------------------------------------------------------------------------
// Suspicion B: DiskANN construction budget for compaction outputs.
// ---------------------------------------------------------------------------

/// Mem's embedding width (Qwen3-Embedding-0.6B).
const DIMENSION: usize = 1024;

fn diskann_default_config(
    max_working_bytes: usize,
) -> hawdb_vector_projection::diskann::DiskAnnBuildConfig {
    // The out-of-core writer maps `VectorIndexBackend::default()` (DiskANN,
    // degree 32, beam 128, alpha 1.2, no LSG) and caps the bound by
    // `rabitq_build_memory_bytes`.
    let hawdb_core::VectorIndexBackend::DiskAnn {
        max_degree,
        build_beam,
        alpha_milli,
        lsg,
    } = hawdb_core::VectorIndexBackend::default()
    else {
        panic!("default vector backend is not DiskANN");
    };
    assert!(lsg.is_none());
    hawdb_vector_projection::diskann::DiskAnnBuildConfig {
        max_degree: max_degree as usize,
        build_beam: build_beam as usize,
        alpha: f64::from(alpha_milli) / 1000.0,
        lsg: None,
        max_working_bytes,
        max_build_threads: std::num::NonZeroUsize::MAX,
    }
}

fn fits(count: usize, dimension: usize, budget: usize) -> bool {
    hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound(
        count,
        dimension,
        diskann_default_config(budget),
    )
    .is_ok()
}

fn max_fitting(dimension: usize, budget: usize) -> usize {
    let (mut low, mut high) = (0usize, budget);
    while low < high {
        let middle = low + (high - low).div_ceil(2);
        if fits(middle, dimension, budget) {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    low
}

/// Characterizes the preflight the compaction writer runs before reading any
/// source vector (`DiskAnnArtifactBuilder::new`).
#[test]
fn issue_2098_diskann_bound_at_default_budget_and_mem_dimension() {
    let defaults = crate::SearchOutOfCoreGenerationBuildOptions::default();
    let maintenance = super::super::IncrementalSearchMaintenanceOptions::default();
    assert_eq!(maintenance.build_options, defaults);
    assert!(matches!(
        defaults.vector_backend,
        Some(hawdb_core::VectorIndexBackend::DiskAnn { .. })
    ));
    let budget = defaults.rabitq_build_memory_bytes.get();
    let segment = defaults.max_content_documents.get();
    let maximum = max_fitting(DIMENSION, budget);
    let config = diskann_default_config(budget);
    let bound = |count| {
        hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound(count, DIMENSION, config)
    };
    let unbounded = |count| {
        hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound(
            count,
            DIMENSION,
            diskann_default_config(usize::MAX),
        )
        .unwrap()
    };
    eprintln!(
        "budget {budget} bytes, d {DIMENSION}, max_content_documents {segment}: \
         max fitting vectors {maximum}; bound({maximum}) = {:?}; bound({}) = {:?}; \
         bound({segment}) = {:?}; bound({}) = {:?}; per-vector delta = {}",
        bound(maximum),
        maximum + 1,
        bound(maximum + 1),
        bound(segment),
        2 * segment,
        bound(2 * segment),
        unbounded(10_001) - unbounded(10_000),
    );
    assert!(fits(segment, DIMENSION, budget));
    assert!(!fits(2 * segment, DIMENSION, budget));
    assert!(fits(maximum, DIMENSION, budget));
    assert!(!fits(maximum + 1, DIMENSION, budget));
}

fn unit_vector(id: usize) -> Vec<f32> {
    let mut state = (id as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut vector: Vec<f32> = (0..DIMENSION)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ((state >> 40) as f32 / (1u64 << 24) as f32) - 0.5
        })
        .collect();
    let norm = vector.iter().map(|value| value * value).sum::<f32>().sqrt();
    vector.iter_mut().for_each(|value| *value /= norm);
    vector
}

fn vector_row(id: usize) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("v{id}"),
        title: format!("vector {id}"),
        body: format!("vectortoken{id} shared body"),
        embedding: Some(unit_vector(id)),
        source_id: None,
        metadata: BTreeMap::new(),
    }
}

/// Segment descriptor files on disk (one per content segment generation;
/// superseded ones count until cleanup removes them).
fn segment_files(root: &Path) -> usize {
    files(root)
        .iter()
        .filter(|name| {
            name.strip_prefix("search_projection_segments.")
                .and_then(|rest| rest.strip_suffix(".hawdb"))
                .is_some_and(|number| number.parse::<u64>().is_ok())
        })
        .count()
}

#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    Completed {
        sources: usize,
        documents: usize,
        vectors: usize,
    },
    Stopped(String),
    Refused {
        error: String,
        retryable: bool,
    },
}

/// Builds `deltas` delta publications of `per_delta` 1024-d vectors on top of
/// a small vector-free bootstrap, then calls handle compaction repeatedly.
fn run_vector_compactions(
    name: &str,
    maintenance: super::super::IncrementalSearchMaintenanceOptions,
    per_delta: usize,
    deltas: usize,
    calls: usize,
) -> Vec<Outcome> {
    let root = unique_embedded_store_test_dir(name);
    let search_path = root.join("search");
    {
        let mut index = SearchIndex::open(&search_path).unwrap();
        for id in 0..BOOTSTRAP_DOCUMENTS {
            let mut bootstrap = row(id);
            bootstrap.embedding = None;
            index.upsert_projection_row(bootstrap).unwrap();
        }
        index.checkpoint().unwrap();
    }
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        search_path.clone(),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(maintenance);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    for publication in 0..deltas {
        let started = std::time::Instant::now();
        let first = publication * per_delta;
        let report = handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: (first..first + per_delta).map(vector_row).collect(),
                max_operations: Some(per_delta),
                ..Default::default()
            })
            .unwrap();
        eprintln!(
            "{name}: delta {publication} upserted {} in {:?}; segment files now {}",
            report.upserted_documents,
            started.elapsed(),
            segment_files(&search_path)
        );
    }
    let mut outcomes = Vec::new();
    for call in 0..calls {
        let started = std::time::Instant::now();
        let outcome = match handle.compact_search_projection_segments_with_context(
            SearchOutOfCoreSegmentCompactionPolicy::default(),
            Default::default(),
            Default::default(),
        ) {
            Ok(report) => match report.compaction() {
                Some(compaction) => Outcome::Completed {
                    sources: compaction.source_segment_count(),
                    documents: compaction.build().document_count,
                    vectors: compaction.build().vector_document_count,
                },
                None => Outcome::Stopped(format!("{:?}", report.stop_reason())),
            },
            Err(error) => Outcome::Refused {
                retryable: error.is_retryable(),
                error: format!("{error} | {error:?}"),
            },
        };
        eprintln!(
            "{name}: compaction call {call} ({:?}): {outcome:?}; segment files now {}",
            started.elapsed(),
            segment_files(&search_path)
        );
        let stop = matches!(outcome, Outcome::Stopped(_));
        outcomes.push(outcome);
        if stop {
            break;
        }
    }
    let hits = handle
        .search_candidates(&SearchCandidateRequest::text("vectortoken3", 3))
        .unwrap()
        .into_bounded()
        .result
        .hits
        .into_iter()
        .map(|hit| hit.id)
        .collect::<Vec<_>>();
    eprintln!("{name}: vectortoken3 -> {hits:?}");
    assert_eq!(hits.first().map(String::as_str), Some("memory:v3"));
    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(handle);
    std::fs::remove_dir_all(&root).unwrap();
    outcomes
}

fn assert_never_refused(outcomes: &[Outcome]) {
    assert!(
        outcomes
            .iter()
            .all(|outcome| !matches!(outcome, Outcome::Refused { .. })),
        "{outcomes:#?}"
    );
}

/// Same shape as Mem at full size: default maintenance options, 1024-d
/// vectors, delta publications of `max_content_documents` (8192) each.
/// Observed: one 8192-vector delta publishes as two ~4096-document segments
/// (the 64 MiB `max_content_artifact_bytes` target) and took ~1113 s on one
/// admitted CPU slot, so this full-size run is opt-in.
#[test]
#[cfg(feature = "background-maintenance")]
#[ignore = "full size, ~1 hour (#2098)"]
fn issue_2098_full_size_compaction_of_full_segments_fits_diskann_budget() {
    let segment = crate::SearchOutOfCoreGenerationBuildOptions::default()
        .max_content_documents
        .get();
    let outcomes = run_vector_compactions(
        "issue_2098_full_size_diskann",
        Default::default(),
        segment,
        3,
        4,
    );
    assert_never_refused(&outcomes);
}

/// The same crossing at 1/16 scale: 512-vector segments with the DiskANN
/// budget shrunk so that 512 fit and 1024 (a two-segment merge) do not.
#[test]
#[cfg(feature = "background-maintenance")]
fn issue_2098_scaled_compaction_of_full_segments_fits_diskann_budget() {
    const PER_DELTA: usize = 512;
    let budget = hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound(
        PER_DELTA + PER_DELTA / 2,
        DIMENSION,
        diskann_default_config(usize::MAX),
    )
    .unwrap();
    assert!(fits(PER_DELTA + 8, DIMENSION, budget));
    assert!(!fits(2 * PER_DELTA, DIMENSION, budget));
    let mut maintenance = super::super::IncrementalSearchMaintenanceOptions::default();
    maintenance.build_options.rabitq_build_memory_bytes =
        std::num::NonZeroUsize::new(budget).unwrap();
    let outcomes =
        run_vector_compactions("issue_2098_scaled_diskann", maintenance, PER_DELTA, 3, 4);
    assert_never_refused(&outcomes);
    // The vector-free bootstrap merges with the first delta (512 vectors fit).
    // The two remaining level-0 deltas would need 1024 and are never selected:
    // the next call stops cleanly instead of being refused every time.
    assert_eq!(
        outcomes,
        [
            Outcome::Completed {
                sources: 2,
                documents: BOOTSTRAP_DOCUMENTS + 3 * PER_DELTA,
                vectors: PER_DELTA,
            },
            Outcome::Stopped(format!(
                "{:?}",
                SearchOutOfCoreSegmentCompactionStopReason::NoEligibleSegments
            )),
        ]
    );
}
