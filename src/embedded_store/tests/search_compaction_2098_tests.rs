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

// Helpers serve the `background-maintenance` tests; the minimal build omits them.
#![cfg_attr(
    not(feature = "background-maintenance"),
    allow(dead_code, unused_imports)
)]

use super::*;
use crate::search::{
    SearchOutOfCoreSegmentCompactionPolicy, SearchOutOfCoreSegmentCompactionStopReason,
};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

pub(super) const BOOTSTRAP_DOCUMENTS: usize = 8;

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

pub(super) fn delta(id: usize) -> SearchProjectionDelta {
    SearchProjectionDelta {
        upserts: vec![row(id)],
        max_operations: Some(1),
        ..Default::default()
    }
}

pub(super) fn files(root: &Path) -> BTreeSet<String> {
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

/// Pairwise merges, so two compactions over the four level-0 segments each
/// supersede a pair. The default policy folds all four at once (#2116).
pub(super) fn pairwise() -> SearchOutOfCoreSegmentCompactionPolicy {
    SearchOutOfCoreSegmentCompactionPolicy::default()
        .with_max_merge_segments(std::num::NonZeroUsize::new(2).unwrap())
        .unwrap()
}

/// Bootstrap segment plus three single-document delta segments, all level 0.
pub(super) fn four_segment_store(
    name: &str,
) -> (PathBuf, EmbeddedStoreHandle, EmbeddedStoreOpenOptions) {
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

pub(super) fn check_search(handle: &EmbeddedStoreHandle, label: &str) {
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
            pairwise(),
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

/// The cleanup-retry flag a host polls stays clear after a handle compaction.
/// The pre-compaction closure is kept as the previous selector's closure (the
/// open-time fallback), so the compaction deletes nothing yet; the next
/// content publication reclaims the merged segments' generations.
#[test]
#[cfg(feature = "background-maintenance")]
fn issue_2098_handle_compaction_leaves_no_cleanup_retry() {
    let (root, handle, _) = four_segment_store("issue_2098_handle_compaction_retry_flag");
    let search_path = root.join("search");
    let before = file_generations(&search_path);
    let manifest_before = manifest_bytes(&search_path);
    let report = handle
        .compact_search_projection_segments_with_context(
            pairwise(),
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
    // The active manifest grows per segment and is read back under a 1 MiB
    // cap (`MAX_OUT_OF_CORE_MANIFEST_BYTES`); record its size (#2116).
    eprintln!(
        "manifest bytes: 4 segments {}, 3 segments {}",
        manifest_before.len(),
        manifest_bytes(&search_path).len()
    );
    assert!(!outcome.retry_required, "{outcome:?}");
    assert!(!outcome.closure_unverified, "{outcome:?}");
    assert_eq!(outcome.pending_files, 0, "{outcome:?}");
    // The previous selector (the pre-compaction closure) is the open-time
    // fallback, so cleanup retains its generations: nothing is deleted yet.
    assert_eq!(outcome.deleted_files, 0, "{outcome:?}");
    let before: Vec<u64> = before.into_iter().collect();
    let newest = *after.last().unwrap();
    assert!(newest > before[3]);
    let mut retained = before.clone();
    retained.push(newest);
    assert_eq!(after.iter().copied().collect::<Vec<_>>(), retained);
    // The next content publication moves the previous selector to the
    // compaction's closure, and its cleanup reclaims the merged segments'
    // generations.
    handle
        .apply_search_projection_delta_and_checkpoint(delta(BOOTSTRAP_DOCUMENTS + 4))
        .unwrap();
    let later = file_generations(&search_path);
    assert!(
        !later.contains(&before[0]) && !later.contains(&before[1]),
        "{before:?} -> {later:?}"
    );
    assert!(later.contains(&before[2]) && later.contains(&before[3]) && later.contains(&newest));
    check_search(&handle, "after compaction");
    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(handle);
    std::fs::remove_dir_all(&root).unwrap();
}

/// Health and release of the retained previous generation through the handle:
/// after a compaction the pre-compaction closure is retained and reported; a
/// full verification of the current generation releases it.
#[test]
#[cfg(feature = "background-maintenance")]
fn issue_2369_handle_verification_releases_the_retained_previous_generation() {
    let (root, handle, _) = four_segment_store("issue_2369_handle_reclaim");
    let search_path = root.join("search");
    let before = file_generations(&search_path);
    handle
        .compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
    let retention = handle
        .search_projection_previous_retention()
        .unwrap()
        .expect("maintained store");
    assert!(retention.awaiting_verification, "{retention:?}");
    assert!(retention.retained_bytes > 0, "{retention:?}");
    assert_eq!(file_generations(&search_path).len(), before.len() + 1);

    let outcome = handle
        .verify_search_projection_and_reclaim_previous()
        .unwrap();
    assert!(
        matches!(
            outcome,
            crate::search::projection_recovery::PreviousReclaim::Reclaimed {
                deleted_files,
                reclaimed_bytes
            } if deleted_files > 0 && reclaimed_bytes == retention.retained_bytes
        ),
        "{outcome:?}"
    );
    let after = handle
        .search_projection_previous_retention()
        .unwrap()
        .unwrap();
    assert!(!after.awaiting_verification && after.retained_bytes == 0);
    // A merged segment's generation is gone; a generation shared with the
    // current closure stays.
    let generations = file_generations(&search_path);
    let merged_only = *before.iter().nth(1).unwrap();
    assert!(
        !generations.contains(&merged_only),
        "{before:?} -> {generations:?}"
    );
    assert_eq!(
        generations.len(),
        before.len(),
        "{before:?} -> {generations:?}"
    );
    check_search(&handle, "after reclaim");
    drop(handle);
    std::fs::remove_dir_all(&root).unwrap();
}

fn manifest_bytes(search_path: &Path) -> Vec<u8> {
    std::fs::read(search_path.join("search_projection.out_of_core.manifest.hawdb")).unwrap()
}

/// The compaction's memory (DiskANN construction included) is admitted up
/// front: a governor without room for its reservation refuses it at once,
/// typed and retryable, before anything is selected, built or written, and
/// the same call completes once memory frees.
#[test]
#[cfg(feature = "background-maintenance")]
fn issue_2098_crowded_governor_refuses_compaction_before_building_and_later_succeeds() {
    let (root, handle, _) = four_segment_store("issue_2098_crowded_governor");
    let search_path = root.join("search");
    let manifest = manifest_bytes(&search_path);
    let files_before = files(&search_path);
    let governor = handle
        .read_store()
        .unwrap()
        .graph
        .runtime_governor()
        .clone();
    // Freeze the host-detected memory budget before measuring `free` and sizing
    // the competing crowd: otherwise a periodic `refresh_from_host_if_due`
    // while other tests allocate or free RAM can raise `memory_budget_bytes`
    // above the crowd + reservation (or shrink it before `try_admit`).
    governor.pin_resources();
    // The automatic checkpoint owner is the background work that admits and
    // releases governor memory on this store (since #2124 also the release
    // of a caught-up tail's charge at adoption). Keep it from starting an
    // attempt for the crowded phase, then wait for any attempt already
    // running to finish: once the governor is idle with unchanged admitted
    // memory, nothing else can release memory before the call, so the crowd
    // sized below stays a crowd.
    let suspension = handle
        .write_store()
        .unwrap()
        .graph
        .database_mut()
        .suspend_automatic_checkpoint_for_test()
        .unwrap();
    let give_up = std::time::Instant::now() + std::time::Duration::from_secs(120);
    let mut stable = 0;
    let mut previous = None;
    let snapshot = loop {
        let snapshot = governor.snapshot();
        let idle = snapshot.active_foreground_tasks == 0
            && snapshot.active_background_tasks == 0
            && snapshot.active_blocking_tasks == 0
            && snapshot.queued_admission_waiters == 0;
        if idle && previous == Some(snapshot.admitted_memory_bytes) {
            stable += 1;
        } else {
            stable = 0;
        }
        previous = Some(snapshot.admitted_memory_bytes);
        if stable >= 5 {
            break snapshot;
        }
        assert!(
            std::time::Instant::now() < give_up,
            "governor never settled: {snapshot:?}"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    let free = snapshot.limits.memory_budget_bytes - snapshot.admitted_memory_bytes;
    let reservation = super::super::super::IncrementalSearchMaintenanceOptions::default()
        .working_memory_bytes
        .get();
    assert!(free > reservation, "{snapshot:?}");
    // Leave less room than the compaction's reservation.
    let crowd = governor
        .try_admit(
            hawdb_qos::RuntimeWorkRequest::new(
                hawdb_qos::RuntimeWorkPriority::Foreground,
                hawdb_qos::RuntimeWorkKind::Query,
            )
            .with_memory_bytes(free - reservation / 2),
        )
        .unwrap();
    // The premise, checked right before the call: the compaction's
    // reservation does not fit. (Admission precedes selection, so the
    // window the policy would pick does not change what is requested.)
    let crowded = governor.snapshot();
    assert!(crowded.resources_pinned, "{crowded:?}");
    assert_eq!(
        crowded.limits.memory_budget_bytes, snapshot.limits.memory_budget_bytes,
        "{crowded:?}"
    );
    assert!(
        crowded.limits.memory_budget_bytes - crowded.admitted_memory_bytes < reservation,
        "{crowded:?}"
    );
    let error = handle
        .compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            Default::default(),
        )
        .unwrap_err();
    eprintln!("crowded: {error}");
    assert!(
        matches!(error, HawDBError::RuntimeAdmissionRefused(_)),
        "{error:?}"
    );
    assert!(error.is_retryable(), "{error:?}");
    assert_eq!(manifest_bytes(&search_path), manifest);
    assert_eq!(files(&search_path), files_before);
    // The default policy's wider window (#2116) is refused the same way:
    // the reservation is admitted before anything is selected.
    let error = handle
        .compact_search_projection_segments_with_context(
            SearchOutOfCoreSegmentCompactionPolicy::default(),
            Default::default(),
            Default::default(),
        )
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::RuntimeAdmissionRefused(_)),
        "{error:?}"
    );
    assert_eq!(manifest_bytes(&search_path), manifest);
    assert_eq!(files(&search_path), files_before);
    drop(crowd);
    // Automatic checkpoints may run again for the retry.
    drop(suspension);
    let report = handle
        .compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    check_search(&handle, "after crowded retry");
    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(handle);
    std::fs::remove_dir_all(&root).unwrap();
}

/// The store write lock covers only the reader refreshes, and waiting for it
/// honours the caller's deadline: a writer holding the lock past the deadline
/// makes the compaction stop typed (`RuntimeTaskStopped`) with nothing built,
/// and releases its permit.
#[test]
#[cfg(feature = "background-maintenance")]
fn issue_2098_store_lock_wait_honours_the_compaction_deadline() {
    let (root, handle, _) = four_segment_store("issue_2098_store_lock_deadline");
    let search_path = root.join("search");
    let manifest = manifest_bytes(&search_path);
    let files_before = files(&search_path);
    let deadline = std::time::Duration::from_millis(300);
    let (outcome, waited) = {
        let _writer = handle.write_store().unwrap();
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let started = std::time::Instant::now();
                    let outcome = handle.compact_search_projection_segments_with_context(
                        pairwise(),
                        Default::default(),
                        crate::RuntimeTaskContext::with_timeout(deadline),
                    );
                    (outcome, started.elapsed())
                })
                .join()
                .unwrap()
        })
    };
    let error = outcome.unwrap_err();
    eprintln!("lock wait stopped after {waited:?}: {error}");
    assert!(
        matches!(
            error,
            HawDBError::RuntimeTaskStopped(crate::RuntimeCancellationReason::DeadlineExceeded)
        ),
        "{error:?}"
    );
    assert!(waited >= deadline && waited < deadline * 10, "{waited:?}");
    assert_eq!(manifest_bytes(&search_path), manifest);
    assert_eq!(files(&search_path), files_before);
    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    // Unblocked, the same call completes.
    let report = handle
        .compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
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
        pairwise(),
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

// The DiskANN bound lives in `hawdb-vector-projection`, which only builds
// with `vector-search` (the minimal unit-test binary omits it).
#[cfg(feature = "vector-search")]
mod diskann_budget {
    use super::*;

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
        hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound_mapped(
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
        let maintenance = super::super::super::IncrementalSearchMaintenanceOptions::default();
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
            hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound_mapped(
                count, DIMENSION, config,
            )
        };
        let unbounded = |count| {
            hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound_mapped(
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
        // 128 MiB (#2098): the build is memory-mapped, so the memory bound
        // charges only graph, scratch and build state: 556,902 vectors at
        // d = 1024 (30,775 when the build copied every vector onto the heap),
        // that is 67 full 8,192-document segments fit and 68 do not. One merge
        // is further capped by build work (`MAX_DISKANN_MERGE_VECTORS`).
        assert_eq!(budget, 128 * 1024 * 1024);
        assert_eq!(maximum, 556_902);
        assert!(fits(2 * segment, DIMENSION, budget));
        assert!(fits(67 * segment, DIMENSION, budget));
        assert!(!fits(68 * segment, DIMENSION, budget));
        assert!(fits(maximum, DIMENSION, budget));
        assert!(!fits(maximum + 1, DIMENSION, budget));
        // The default maintenance reservation leaves the full budget beside the
        // lexical build memory.
        assert!(
            maintenance.working_memory_bytes.get()
                >= (budget as u64) + defaults.lexical_build_memory_bytes.get()
        );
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
        Stopped {
            reason: String,
            skipped_for_vector_budget: usize,
        },
        Refused {
            error: String,
            retryable: bool,
        },
    }

    /// Builds `deltas` delta publications of `per_delta` 1024-d vectors on top of
    /// a small vector-free bootstrap, then calls handle compaction repeatedly.
    fn run_vector_compactions(
        name: &str,
        maintenance: super::super::super::IncrementalSearchMaintenanceOptions,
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
                    None => Outcome::Stopped {
                        reason: format!("{:?}", report.stop_reason()),
                        skipped_for_vector_budget: report.skipped_for_vector_budget(),
                    },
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
            let stop = matches!(outcome, Outcome::Stopped { .. });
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
        let budget = hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound_mapped(
            PER_DELTA + PER_DELTA / 2,
            DIMENSION,
            diskann_default_config(usize::MAX),
        )
        .unwrap();
        assert!(fits(PER_DELTA + 8, DIMENSION, budget));
        assert!(!fits(2 * PER_DELTA, DIMENSION, budget));
        let mut maintenance = super::super::super::IncrementalSearchMaintenanceOptions::default();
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
                // Blocked by the budget, not idle: the level-0 pair was skipped.
                Outcome::Stopped {
                    reason: format!(
                        "{:?}",
                        SearchOutOfCoreSegmentCompactionStopReason::NoEligibleSegments
                    ),
                    skipped_for_vector_budget: 1,
                },
            ]
        );
    }
}

/// #2155: a host reads the count of scheduled compaction rounds that did not
/// complete a merge from the handle, also after a round that returned an
/// error and so no report.
#[test]
#[cfg(feature = "background-maintenance")]
fn issue_2155_handle_reports_unfinished_compaction_rounds() {
    let (root, handle, _) = four_segment_store("issue_2155_unfinished_rounds");
    assert_eq!(handle.search_compaction_unfinished_rounds().unwrap(), 0);
    let starved = hawdb_qos::BackgroundWorkHint {
        tenant_budget_remaining_operations: Some(1),
        ..Default::default()
    };
    for expected in 1..=2 {
        let report = handle
            .compact_search_projection_segments_with_context(
                pairwise(),
                starved.clone(),
                Default::default(),
            )
            .unwrap();
        assert_eq!(
            report.stop_reason(),
            SearchOutOfCoreSegmentCompactionStopReason::Deferred(
                hawdb_qos::QosAdmissionCode::TenantBudgetExceeded
            )
        );
        assert_eq!(report.consecutive_unfinished_rounds(), expected);
        assert_eq!(
            handle.search_compaction_unfinished_rounds().unwrap(),
            expected
        );
    }
    let report = handle
        .compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    assert_eq!(handle.search_compaction_unfinished_rounds().unwrap(), 0);
    drop(handle);
    std::fs::remove_dir_all(&root).unwrap();
}

/// Manual measurement (hawdb#2376): handle compaction wall time while writer
/// threads run multi-statement transactions that hold locks and keep asking
/// for new ones. The compaction's final `Database` X queues behind their locks;
/// with the holder exception the writers pass it, without it they deadlock
/// with it. Prints per-compaction milliseconds and the writer outcomes.
#[test]
#[ignore = "manual measurement; run with --ignored --nocapture"]
fn measure_compaction_with_lock_holding_writers() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    let writers = 4;
    let stores = 3;
    let stop = AtomicBool::new(false);
    let (committed, deadlocked, other) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    let first_other = std::sync::Mutex::new(None::<String>);
    let mut times = Vec::new();
    for round in 0..stores {
        let (root, handle, _options) =
            four_segment_store(&format!("measure_lock_compaction_{round}"));
        stop.store(false, Ordering::SeqCst);
        std::thread::scope(|scope| {
            for _ in 0..writers {
                scope.spawn(|| {
                    while !stop.load(Ordering::SeqCst) {
                        let result = handle.with_transaction(|tx| {
                            for _ in 0..5 {
                                tx.query("CREATE (:Note {n: 1})")?;
                                std::thread::sleep(std::time::Duration::from_millis(2));
                            }
                            Ok(())
                        });
                        match result {
                            Ok(()) => committed.fetch_add(1, Ordering::Relaxed),
                            Err(error) if error.to_string().contains("deadlock") => {
                                deadlocked.fetch_add(1, Ordering::Relaxed)
                            }
                            Err(error) => {
                                first_other
                                    .lock()
                                    .unwrap()
                                    .get_or_insert_with(|| error.to_string());
                                other.fetch_add(1, Ordering::Relaxed)
                            }
                        };
                    }
                });
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
            for _ in 0..2 {
                let started = std::time::Instant::now();
                let report = handle
                    .compact_search_projection_segments_with_context(
                        pairwise(),
                        Default::default(),
                        Default::default(),
                    )
                    .unwrap();
                times.push((
                    started.elapsed().as_secs_f64() * 1000.0,
                    report.stop_reason(),
                ));
            }
            stop.store(true, Ordering::SeqCst);
        });
        drop(handle);
        let _ = std::fs::remove_dir_all(root);
    }
    eprintln!(
        "MEASURE compaction_ms={:?} committed={} deadlocked={} other_errors={} first_other={:?}",
        times,
        committed.load(Ordering::Relaxed),
        deadlocked.load(Ordering::Relaxed),
        other.load(Ordering::Relaxed),
        first_other.lock().unwrap()
    );
}

pub(super) fn pin_search_task_budget(
    handle: &EmbeddedStoreHandle,
    cpus: usize,
) -> hawdb_qos::RuntimeGovernor {
    let governor = handle
        .read_store()
        .unwrap()
        .graph
        .runtime_governor()
        .clone();
    governor.pin_resources();
    let mut resources = governor.snapshot().resources;
    resources.cpu = crate::RuntimeResourceBudget::from_limits(
        std::num::NonZeroUsize::new(cpus).unwrap(),
        None,
        None,
    );
    governor.update_resources(resources);
    governor
}

#[test]
#[cfg(feature = "background-maintenance")]
fn issue_2379_compaction_must_not_cause_reader_unavailable_window_during_concurrent_writes() {
    use crate::{
        EmbeddedReadSnapshotBudget, IncrementalSearchMaintenanceOptions, RuntimeTaskContext,
    };
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let root = unique_embedded_store_test_dir("issue_2379_repro");
    let search_path = root.join("search");
    {
        let mut index = SearchIndex::open(&search_path).unwrap();
        for id in 0..32usize {
            index.upsert_projection_row(row(id)).unwrap();
        }
        index.checkpoint().unwrap();
    }
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_externally_owned_search_kinds([SearchProjectionKind::Memory]);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    // Reproduce the shared-host budget on a four-core Actions runner.
    // Compaction must leave post-write sync usable with one background task.
    let governor = pin_search_task_budget(&handle, 4);
    assert_eq!(governor.snapshot().limits.background_task_limit.get(), 1);

    // Seed graph epoch and 10 delta segments (~60 docs each) so compaction
    // runs real staging, building, PerPublish sync, and generation cleanup.
    handle
        .with_transaction(|tx| tx.query("CREATE (:Memory {id: 'seed'})"))
        .unwrap();
    let seed_epoch = handle.runtime_status().unwrap().graph_commit_epoch;
    let mut doc_seq = 100usize;
    for _seg in 0..10 {
        let mut upserts = Vec::new();
        for _ in 0..60 {
            let mut r = row(doc_seq);
            r.body = format!("corpus payload {} {}", doc_seq, "word ".repeat(32));
            upserts.push(r);
            doc_seq += 1;
        }
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts,
                max_operations: Some(60),
                source_graph_commit_epoch: Some(seed_epoch),
                ..Default::default()
            })
            .unwrap();
    }
    let base_epoch = handle.runtime_status().unwrap().graph_commit_epoch;
    assert_eq!(
        handle
            .runtime_status()
            .unwrap()
            .projection_freshness
            .unwrap()
            .source_graph_commit_epoch,
        Some(base_epoch)
    );

    let stop = Arc::new(AtomicBool::new(false));
    let reader_unavailable = Arc::new(AtomicU64::new(0));
    let reader_checks = Arc::new(AtomicU64::new(0));
    let sync_busy = Arc::new(AtomicU64::new(0));
    let sync_refused = Arc::new(AtomicU64::new(0));
    let write_sync_in_flight = Arc::new(AtomicBool::new(false));

    let stop_r = Arc::clone(&stop);
    let handle_r = handle.clone();
    let reader_unavailable_c = Arc::clone(&reader_unavailable);
    let reader_checks_c = Arc::clone(&reader_checks);
    let write_sync_r = Arc::clone(&write_sync_in_flight);
    let reader_thread = std::thread::spawn(move || {
        while !stop_r.load(Ordering::Acquire) {
            // Skip checking during the brief expected in-flight post-write window
            // (Mem waits on `write_sync_generation`); measure windows where no
            // post-write sync is in flight OR a prior post-write sync failed!
            let was_syncing = write_sync_r.load(Ordering::Acquire);
            let res = handle_r.with_bounded_read_snapshot_context(
                EmbeddedReadSnapshotBudget {
                    max_rows: 64,
                    max_payload_bytes: 1 << 20,
                },
                &RuntimeTaskContext::with_timeout(Duration::from_secs(5)),
                |snapshot| {
                    let report = snapshot.report();
                    let ready = report.search_projection_present
                        && report.search_projection_source_graph_commit_epoch
                            == Some(report.commit_epoch)
                        && report.search_projection_durable_source_graph_commit_epoch
                            == Some(report.commit_epoch);
                    Ok(ready)
                },
            );
            let still_syncing = write_sync_r.load(Ordering::Acquire);
            reader_checks_c.fetch_add(1, Ordering::Relaxed);
            if !was_syncing && !still_syncing {
                match res {
                    Ok(true) => {}
                    Ok(false) | Err(_) => {
                        reader_unavailable_c.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            std::thread::yield_now();
        }
    });

    let stop_w = Arc::clone(&stop);
    let handle_w = handle.clone();
    let sync_busy_w = Arc::clone(&sync_busy);
    let sync_refused_w = Arc::clone(&sync_refused);
    let write_sync_w = Arc::clone(&write_sync_in_flight);
    let writer_thread = std::thread::spawn(move || {
        for i in 0..40usize {
            if stop_w.load(Ordering::Acquire) {
                break;
            }
            write_sync_w.store(true, Ordering::Release);
            let query = format!("CREATE (:Memory {{id: 'w{i}'}})");
            handle_w.with_transaction(|tx| tx.query(&query)).unwrap();
            let epoch = handle_w.runtime_status().unwrap().graph_commit_epoch;
            match handle_w.advance_search_projection_source_epoch(epoch) {
                Ok(_) => {}
                Err(HawDBError::ProjectionBusy) => {
                    sync_busy_w.fetch_add(1, Ordering::Relaxed);
                }
                Err(HawDBError::RuntimeAdmissionRefused(refusal)) => {
                    eprintln!("epoch advance refused: {refusal:?}");
                    sync_refused_w.fetch_add(1, Ordering::Relaxed);
                }
                Err(other) => panic!("unexpected epoch advance error: {other:?}"),
            }
            write_sync_w.store(false, Ordering::Release);
            std::thread::sleep(Duration::from_millis(5));
        }
    });

    let started = Instant::now();
    let mut compacted = 0usize;
    let mut conflicts = 0usize;
    for _ in 0..6 {
        // Wait for the writer thread's brief post-write epoch-advance
        // Background permit instead of panicking on a transient
        // `background_task_saturated` try_admit collision (#2646).
        let task = RuntimeTaskContext::with_timeout(Duration::from_secs(10))
            .with_admission_wait(Duration::from_secs(10));
        match handle.compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            task,
        ) {
            Ok(report) => {
                if report.stop_reason() == SearchOutOfCoreSegmentCompactionStopReason::Completed {
                    compacted += 1;
                }
            }
            Err(HawDBError::TransactionConflict { .. }) => {
                conflicts += 1;
            }
            Err(other) => panic!("unexpected compaction error: {other:?}"),
        }
    }
    writer_thread.join().unwrap();
    stop.store(true, Ordering::Release);
    reader_thread.join().unwrap();
    let elapsed = started.elapsed();

    let unavailable = reader_unavailable.load(Ordering::Acquire);
    let checks = reader_checks.load(Ordering::Acquire);
    let busy = sync_busy.load(Ordering::Acquire);
    let refused = sync_refused.load(Ordering::Acquire);
    eprintln!(
        "REPRO #2379 elapsed={elapsed:?} compacted={compacted} conflicts={conflicts} \
         sync_busy={busy} sync_refused={refused} reader_unavailable={unavailable}/{checks}"
    );
    drop(handle);
    let _ = std::fs::remove_dir_all(root);
    assert_eq!(
        unavailable + busy + refused,
        0,
        "compaction must not block post-write sync or open reader unavailable windows"
    );
}

#[cfg(feature = "background-maintenance")]
#[test]
fn issue_2379_pure_readers_without_concurrent_writes_stay_available() {
    use crate::{
        EmbeddedReadSnapshotBudget, IncrementalSearchMaintenanceOptions, RuntimeTaskContext,
    };
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    let root = unique_embedded_store_test_dir("issue_2379_pure_readers");
    let search_path = root.join("search");
    {
        let mut index = SearchIndex::open(&search_path).unwrap();
        for id in 0..32usize {
            index.upsert_projection_row(row(id)).unwrap();
        }
        index.checkpoint().unwrap();
    }
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_externally_owned_search_kinds([SearchProjectionKind::Memory]);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    handle
        .with_transaction(|tx| tx.query("CREATE (:Memory {id: 'seed'})"))
        .unwrap();
    let seed_epoch = handle.runtime_status().unwrap().graph_commit_epoch;
    let mut doc_seq = 100usize;
    for _seg in 0..10 {
        let mut upserts = Vec::new();
        for _ in 0..60 {
            let mut r = row(doc_seq);
            r.body = format!("corpus payload {} {}", doc_seq, "word ".repeat(32));
            upserts.push(r);
            doc_seq += 1;
        }
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts,
                max_operations: Some(60),
                source_graph_commit_epoch: Some(seed_epoch),
                ..Default::default()
            })
            .unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let reader_unavailable = Arc::new(AtomicU64::new(0));
    let reader_checks = Arc::new(AtomicU64::new(0));
    let stop_r = Arc::clone(&stop);
    let handle_r = handle.clone();
    let reader_unavailable_c = Arc::clone(&reader_unavailable);
    let reader_checks_c = Arc::clone(&reader_checks);
    let reader_thread = std::thread::spawn(move || {
        while !stop_r.load(Ordering::Acquire) {
            let res = handle_r.with_bounded_read_snapshot_context(
                EmbeddedReadSnapshotBudget {
                    max_rows: 64,
                    max_payload_bytes: 1 << 20,
                },
                &RuntimeTaskContext::with_timeout(Duration::from_secs(5)),
                |snapshot| {
                    let report = snapshot.report();
                    Ok(report.search_projection_present
                        && report.search_projection_source_graph_commit_epoch
                            == Some(report.commit_epoch)
                        && report.search_projection_durable_source_graph_commit_epoch
                            == Some(report.commit_epoch))
                },
            );
            reader_checks_c.fetch_add(1, Ordering::Relaxed);
            if !matches!(res, Ok(true)) {
                reader_unavailable_c.fetch_add(1, Ordering::Relaxed);
            }
            std::thread::yield_now();
        }
    });

    for _ in 0..6 {
        handle
            .compact_search_projection_segments_with_context(
                pairwise(),
                Default::default(),
                RuntimeTaskContext::with_timeout(Duration::from_secs(10)),
            )
            .unwrap();
    }
    stop.store(true, Ordering::Release);
    reader_thread.join().unwrap();

    let unavailable = reader_unavailable.load(Ordering::Acquire);
    let checks = reader_checks.load(Ordering::Acquire);
    eprintln!("PURE READERS #2379 unavailable={unavailable}/{checks}");
    drop(handle);
    let _ = std::fs::remove_dir_all(root);
    assert_eq!(unavailable, 0);
}

#[cfg(feature = "background-maintenance")]
#[test]
fn issue_2379_compaction_must_not_block_concurrent_foreground_deltas_or_conflict() {
    use crate::{
        EmbeddedReadSnapshotBudget, IncrementalSearchMaintenanceOptions, RuntimeTaskContext,
        SearchMaintenanceAdmission,
    };
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let root = unique_embedded_store_test_dir("issue_2379_fg_delta");
    let search_path = root.join("search");
    {
        let mut index = SearchIndex::open(&search_path).unwrap();
        for id in 0..32usize {
            index.upsert_projection_row(row(id)).unwrap();
        }
        index.checkpoint().unwrap();
    }
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_externally_owned_search_kinds([SearchProjectionKind::Memory]);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    handle
        .with_transaction(|tx| tx.query("CREATE (:Memory {id: 'seed'})"))
        .unwrap();
    let seed_epoch = handle.runtime_status().unwrap().graph_commit_epoch;
    let mut doc_seq = 100usize;
    for _seg in 0..10 {
        let mut upserts = Vec::new();
        for _ in 0..60 {
            let mut r = row(doc_seq);
            r.body = format!("corpus payload {} {}", doc_seq, "word ".repeat(32));
            upserts.push(r);
            doc_seq += 1;
        }
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts,
                max_operations: Some(60),
                source_graph_commit_epoch: Some(seed_epoch),
                ..Default::default()
            })
            .unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let reader_unavailable = Arc::new(AtomicU64::new(0));
    let reader_checks = Arc::new(AtomicU64::new(0));
    let sync_busy = Arc::new(AtomicU64::new(0));
    let sync_refused = Arc::new(AtomicU64::new(0));
    let write_sync_in_flight = Arc::new(AtomicBool::new(false));

    let stop_r = Arc::clone(&stop);
    let handle_r = handle.clone();
    let reader_unavailable_c = Arc::clone(&reader_unavailable);
    let reader_checks_c = Arc::clone(&reader_checks);
    let write_sync_r = Arc::clone(&write_sync_in_flight);
    let reader_thread = std::thread::spawn(move || {
        while !stop_r.load(Ordering::Acquire) {
            let was_syncing = write_sync_r.load(Ordering::Acquire);
            let res = handle_r.with_bounded_read_snapshot_context(
                EmbeddedReadSnapshotBudget {
                    max_rows: 64,
                    max_payload_bytes: 1 << 20,
                },
                &RuntimeTaskContext::with_timeout(Duration::from_secs(5)),
                |snapshot| {
                    let report = snapshot.report();
                    Ok(report.search_projection_present
                        && report.search_projection_source_graph_commit_epoch
                            == Some(report.commit_epoch)
                        && report.search_projection_durable_source_graph_commit_epoch
                            == Some(report.commit_epoch))
                },
            );
            let still_syncing = write_sync_r.load(Ordering::Acquire);
            reader_checks_c.fetch_add(1, Ordering::Relaxed);
            if !was_syncing && !still_syncing && !matches!(res, Ok(true)) {
                reader_unavailable_c.fetch_add(1, Ordering::Relaxed);
            }
            std::thread::yield_now();
        }
    });

    let stop_w = Arc::clone(&stop);
    let handle_w = handle.clone();
    let sync_busy_w = Arc::clone(&sync_busy);
    let sync_refused_w = Arc::clone(&sync_refused);
    let write_sync_w = Arc::clone(&write_sync_in_flight);
    let writer_thread = std::thread::spawn(move || {
        let admission = SearchMaintenanceAdmission::default().foreground();
        for i in 0..40usize {
            if stop_w.load(Ordering::Acquire) {
                break;
            }
            write_sync_w.store(true, Ordering::Release);
            let query = format!("CREATE (:Memory {{id: 'fg{i}'}})");
            handle_w.with_transaction(|tx| tx.query(&query)).unwrap();
            let epoch = handle_w.runtime_status().unwrap().graph_commit_epoch;
            let mut r = row(10_000 + i);
            r.body = format!("foreground write {i} payload");
            match handle_w.apply_search_projection_delta_and_checkpoint_with_admission(
                SearchProjectionDelta {
                    upserts: vec![r],
                    max_operations: Some(1),
                    source_graph_commit_epoch: Some(epoch),
                    ..Default::default()
                },
                &admission,
            ) {
                Ok(_) => {}
                Err(HawDBError::ProjectionBusy) => {
                    sync_busy_w.fetch_add(1, Ordering::Relaxed);
                }
                Err(HawDBError::RuntimeAdmissionRefused(_)) => {
                    sync_refused_w.fetch_add(1, Ordering::Relaxed);
                }
                Err(other) => panic!("unexpected fg delta error: {other:?}"),
            }
            write_sync_w.store(false, Ordering::Release);
            std::thread::sleep(Duration::from_millis(5));
        }
    });

    let started = Instant::now();
    let mut compacted = 0usize;
    let mut conflicts = 0usize;
    let mut busy_compact = 0usize;
    for _ in 0..6 {
        match handle.compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            RuntimeTaskContext::with_timeout(Duration::from_secs(10)),
        ) {
            Ok(report) => {
                if report.stop_reason() == SearchOutOfCoreSegmentCompactionStopReason::Completed {
                    compacted += 1;
                }
            }
            Err(HawDBError::TransactionConflict { .. }) => {
                conflicts += 1;
            }
            Err(HawDBError::ProjectionBusy) => {
                busy_compact += 1;
            }
            Err(other) => panic!("unexpected compaction error: {other:?}"),
        }
    }
    writer_thread.join().unwrap();
    stop.store(true, Ordering::Release);
    reader_thread.join().unwrap();
    let elapsed = started.elapsed();

    let unavailable = reader_unavailable.load(Ordering::Acquire);
    let checks = reader_checks.load(Ordering::Acquire);
    let busy = sync_busy.load(Ordering::Acquire);
    let refused = sync_refused.load(Ordering::Acquire);
    eprintln!(
        "REPRO #2379 FG-DELTA elapsed={elapsed:?} compacted={compacted} conflicts={conflicts} \
         busy_compact={busy_compact} sync_busy={busy} sync_refused={refused} \
         reader_unavailable={unavailable}/{checks}"
    );
    drop(handle);
    let _ = std::fs::remove_dir_all(root);
    assert_eq!(
        unavailable + busy + refused + conflicts as u64 + busy_compact as u64,
        0,
        "compaction must not block foreground deltas or abort with TransactionConflict"
    );
}

#[cfg(feature = "background-maintenance")]
#[test]
fn issue_2379_concurrent_update_delete_in_compacted_range_never_resurrects() {
    use crate::{
        IncrementalSearchMaintenanceOptions, RuntimeTaskContext, SearchMaintenanceAdmission,
    };
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    let root = unique_embedded_store_test_dir("issue_2379_non_resurrection");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    {
        let mut index = SearchIndex::open(&search_path).unwrap();
        for id in 0..8usize {
            index.upsert_projection_row(row(id)).unwrap();
        }
        index.checkpoint().unwrap();
    }
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_externally_owned_search_kinds([SearchProjectionKind::Memory]);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    handle
        .with_transaction(|tx| tx.query("CREATE (:Memory {id: 'seed'})"))
        .unwrap();
    let seed_epoch = handle.runtime_status().unwrap().graph_commit_epoch;

    fn alpha_tag(prefix: &str, id: usize) -> String {
        let letters: String = id
            .to_string()
            .bytes()
            .map(|b| (b'a' + (b - b'0')) as char)
            .collect();
        format!("{prefix}{letters}")
    }

    // Create 8 L0 delta segments (ids 100..=179). Early segments will be
    // selected by pairwise compaction while concurrent foreground deltas
    // update and delete documents inside them.
    for seg in 0..8usize {
        let mut upserts = Vec::new();
        for k in 0..10usize {
            let id = 100 + seg * 10 + k;
            let mut r = row(id);
            r.body = format!("{} shared body words", alpha_tag("oldtok", id));
            upserts.push(r);
        }
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts,
                max_operations: Some(10),
                source_graph_commit_epoch: Some(seed_epoch),
                ..Default::default()
            })
            .unwrap();
    }

    let updated_ids: Vec<usize> = (100..110).collect();
    let deleted_ids: Vec<usize> = (110..120).collect();
    let sync_busy = Arc::new(AtomicU64::new(0));
    let sync_refused = Arc::new(AtomicU64::new(0));

    let handle_w = handle.clone();
    let sync_busy_w = Arc::clone(&sync_busy);
    let sync_refused_w = Arc::clone(&sync_refused);
    let updated_w = updated_ids.clone();
    let deleted_w = deleted_ids.clone();
    let writer = std::thread::spawn(move || {
        let admission = SearchMaintenanceAdmission::default().foreground();
        for i in 0..updated_w.len() {
            let up_id = updated_w[i];
            let del_id = deleted_w[i];
            let mut up = row(up_id);
            up.title = format!("updated {up_id}");
            up.body = format!("{} replacement payload", alpha_tag("newtok", up_id));
            let del_doc = format!("memory:m{del_id}");
            handle_w
                .with_transaction(|tx| tx.query(&format!("CREATE (:Memory {{id: 'u{i}'}})")))
                .unwrap();
            let epoch = handle_w.runtime_status().unwrap().graph_commit_epoch;
            match handle_w.apply_search_projection_delta_and_checkpoint_with_admission(
                SearchProjectionDelta {
                    upserts: vec![up],
                    deletes: vec![del_doc],
                    max_operations: Some(2),
                    source_graph_commit_epoch: Some(epoch),
                },
                &admission,
            ) {
                Ok(_) => {}
                Err(HawDBError::ProjectionBusy) => {
                    sync_busy_w.fetch_add(1, Ordering::Relaxed);
                }
                Err(HawDBError::RuntimeAdmissionRefused(_)) => {
                    sync_refused_w.fetch_add(1, Ordering::Relaxed);
                }
                Err(other) => panic!("unexpected fg update/delete error: {other:?}"),
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    });

    for _ in 0..6 {
        let _ = handle.compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            RuntimeTaskContext::with_timeout(Duration::from_secs(10)),
        );
    }
    writer.join().unwrap();

    // Drain any remaining compaction cleanly after concurrent writes complete.
    for _ in 0..4 {
        let _ = handle
            .compact_search_projection_segments_with_context(
                pairwise(),
                Default::default(),
                RuntimeTaskContext::with_timeout(Duration::from_secs(10)),
            )
            .unwrap();
    }

    assert_eq!(sync_busy.load(Ordering::Acquire), 0);
    assert_eq!(sync_refused.load(Ordering::Acquire), 0);

    // 8 initial + 80 delta - 10 deleted = 78 live documents.
    let counts = handle.search_projection_segment_counts().unwrap().unwrap();
    assert_eq!(counts.document_count(), 78);

    // Verify updated documents have only new content, deleted documents never resurrect.
    let updated_keys: Vec<String> = updated_ids
        .iter()
        .map(|id| format!("memory:m{id}"))
        .collect();
    let updated_docs = handle
        .search_projection_documents(&updated_keys, 16)
        .unwrap();
    assert_eq!(updated_docs.len(), updated_ids.len());
    for id in &updated_ids {
        let new_hits = text_hits(&handle, &alpha_tag("newtok", *id));
        assert_eq!(
            new_hits,
            vec![format!("memory:m{id}")],
            "missing updated doc {id}"
        );

        let old_hits = text_hits(&handle, &alpha_tag("oldtok", *id));
        assert!(old_hits.is_empty(), "stale token resurrected for {id}");
    }
    for id in &deleted_ids {
        let key = format!("memory:m{id}");
        let hydrated = handle.search_projection_documents(std::slice::from_ref(&key), 16);
        assert!(
            matches!(hydrated, Err(HawDBError::Semantic(_))),
            "deleted document {key} resurrected or unexpected result: {hydrated:?}"
        );
        let del_hits = text_hits(&handle, &alpha_tag("oldtok", *id));
        assert!(
            del_hits.is_empty(),
            "deleted doc {id} found in lexical search"
        );
    }

    // Reopen through IncrementalMaintenance and OutOfCoreSearchProjection after
    // concurrent compaction/update/delete + checkpoint.
    let reopen_opts = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_externally_owned_search_kinds([SearchProjectionKind::Memory]);
    drop(handle);

    let projection = crate::OutOfCoreSearchProjection::open(&search_path).unwrap();
    assert_eq!(
        projection
            .reader()
            .production_qualification_identity()
            .document_count,
        78
    );
    drop(projection);

    let (reopened, _) = EmbeddedStoreHandle::open_with_options(reopen_opts).unwrap();
    assert_eq!(
        reopened
            .search_projection_segment_counts()
            .unwrap()
            .unwrap()
            .document_count(),
        78
    );
    let reopened_hits = text_hits(&reopened, &alpha_tag("newtok", updated_ids[0]));
    assert_eq!(reopened_hits, vec![format!("memory:m{}", updated_ids[0])]);
    for id in &deleted_ids {
        assert!(text_hits(&reopened, &alpha_tag("oldtok", *id)).is_empty());
    }
    drop(reopened);
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(all(feature = "background-maintenance", not(target_arch = "wasm32")))]
#[test]
fn compaction_yields_to_automatic_checkpoint_on_one_slot_host_and_resumes_in_place() {
    use crate::{IncrementalSearchMaintenanceOptions, RuntimeTaskContext};
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot,
    };
    use std::num::NonZeroUsize;
    use std::time::Duration;

    let root = unique_embedded_store_test_dir("compaction_yield_one_slot");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    SearchIndex::open(&search_path)
        .unwrap()
        .checkpoint()
        .unwrap();
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(2 << 30),
            result_budget_bytes: 128 << 20,
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(6 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(1, 1),
    );
    assert_eq!(governor.snapshot().limits.effective_cpu_slots.get(), 1);
    assert_eq!(governor.snapshot().limits.background_task_limit.get(), 1);
    assert_eq!(governor.snapshot().limits.blocking_task_limit.get(), 1);

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_database_config(DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_millis(20),
        ..DatabaseConfig::default()
    });
    let (handle, _) =
        EmbeddedStoreHandle::open_with_options_and_runtime_governor(options, governor.clone())
            .unwrap();

    let alpha_tag = |prefix: &str, id: usize| -> String {
        let letters: String = id
            .to_string()
            .bytes()
            .map(|b| (b'a' + (b - b'0')) as char)
            .collect();
        format!("{prefix}{letters}")
    };
    let vec_row = |id: usize| SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("m{id}"),
        title: format!("memory {id}"),
        body: format!("{} shared body words", alpha_tag("yieldtok", id)),
        embedding: Some(
            (0..64)
                .map(|axis| (((id * 7 + axis * 3) % 29) as f32 + 0.25) / 10.0)
                .collect(),
        ),
        source_id: None,
        metadata: BTreeMap::new(),
    };

    // Build 4 L0 segments totaling 800 docs with 64-d vectors so DiskANN compaction
    // runs well over 20ms on 1 CPU and must yield to automatic_checkpoint mid-build.
    for seg in 0..4usize {
        let upserts: Vec<_> = (0..200usize).map(|k| vec_row(seg * 200 + k)).collect();
        let epoch = handle.runtime_status().unwrap().graph_commit_epoch;
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts,
                max_operations: Some(200),
                source_graph_commit_epoch: Some(epoch),
                ..Default::default()
            })
            .unwrap();
    }

    let checkpoint_epoch = |h: &EmbeddedStoreHandle| {
        h.read_store()
            .unwrap()
            .graph
            .database()
            .storage_reclamation_watermark()
            .unwrap()
            .checkpoint_epoch
    };
    let completed_checkpoints = |h: &EmbeddedStoreHandle| {
        h.read_store()
            .unwrap()
            .graph
            .database()
            .automatic_checkpoint_report()
            .unwrap()
            .map_or(0, |r| r.completed_checkpoints)
    };
    let before_checkpoints = completed_checkpoints(&handle);
    let before_ckpt_epoch = checkpoint_epoch(&handle).unwrap_or(0);

    let handle_c = handle.clone();
    let compact_thread = std::thread::spawn(move || {
        handle_c.compact_search_projection_segments_with_context(
            SearchOutOfCoreSegmentCompactionPolicy::default(),
            Default::default(),
            RuntimeTaskContext::with_timeout(Duration::from_secs(60)),
        )
    });

    // Wait until compaction owns the single Background permit, then commit
    // graph WAL debt so automatic_checkpoint triggers (max_age=20ms) and queues.
    let wait_start = std::time::Instant::now();
    while !governor
        .active_background_tasks()
        .iter()
        .any(|task| task.label == "search_compaction")
    {
        assert!(
            wait_start.elapsed() < Duration::from_secs(10),
            "compaction never acquired Background permit"
        );
        std::thread::yield_now();
    }
    let tx_ctx = RuntimeTaskContext::default().with_admission_wait(Duration::from_secs(10));
    for i in 0..3usize {
        handle
            .with_transaction_context(&tx_ctx, |tx| {
                tx.query(&format!("CREATE (:Memory {{id: 'debt{i}'}})"))
            })
            .unwrap();
    }

    // Observe automatic checkpoint advancing in < 30s while compaction is still active.
    let ckpt_wait = std::time::Instant::now();
    loop {
        let completed = completed_checkpoints(&handle);
        let ckpt_epoch = checkpoint_epoch(&handle).unwrap_or(0);
        if completed > before_checkpoints && ckpt_epoch > before_ckpt_epoch {
            break;
        }
        assert!(
            ckpt_wait.elapsed() < Duration::from_secs(30),
            "automatic_checkpoint stalled >= 30s during 1-slot compaction"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let advanced_mid_compaction = !compact_thread.is_finished();

    let report = compact_thread.join().unwrap().unwrap();
    eprintln!(
        "1-slot compaction report: stop={:?} yield_count={} elapsed={:?} advanced_mid_compaction={advanced_mid_compaction}",
        report.stop_reason(),
        report.yield_count(),
        ckpt_wait.elapsed()
    );
    assert!(
        advanced_mid_compaction,
        "expected automatic_checkpoint to complete before compaction finished"
    );
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    assert!(
        report.yield_count() >= 1,
        "expected >= 1 cooperative yield on 1-slot host, got {}",
        report.yield_count()
    );
    let counts = handle.search_projection_segment_counts().unwrap().unwrap();
    assert_eq!(counts.document_count(), 800);
    assert_eq!(
        counts.segment_count(),
        1,
        "expected all 4 segments to merge into 1 generation, got {}",
        counts.segment_count()
    );
    assert_eq!(
        text_hits(&handle, &alpha_tag("yieldtok", 799)),
        vec!["memory:m799".to_string()]
    );
    drop(handle);
    let snap = governor.snapshot();
    assert_eq!(snap.active_background_tasks, 0);
    assert_eq!(snap.active_cpu_slots, 0);
    assert_eq!(snap.active_background_io_slots, 0);
    assert_eq!(snap.admitted_memory_bytes, 0);

    let _ = std::fs::remove_dir_all(root);
}

#[cfg(all(feature = "background-maintenance", not(target_arch = "wasm32")))]
#[test]
fn compaction_stops_with_runtime_task_stopped_and_zero_leaks_when_stopped_during_yield() {
    use crate::{IncrementalSearchMaintenanceOptions, RuntimeTaskContext};
    use hawdb_core::{RuntimeCancellationReason, RuntimeWorkPriority};
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
    };
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    for cancel_mode in [true, false] {
        let root = unique_embedded_store_test_dir(if cancel_mode {
            "compaction_yield_cancel"
        } else {
            "compaction_yield_deadline"
        });
        SearchIndex::open(root.join("search"))
            .unwrap()
            .checkpoint()
            .unwrap();
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(2 << 30),
                result_budget_bytes: 128 << 20,
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
                RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(6 << 30), None, None, None),
            ),
            IoConcurrencyBudget::new(1, 1),
        );
        let options = EmbeddedStoreOpenOptions::with_search_projection(
            root.join("graph"),
            root.join("search"),
            GraphMode::WritableCutover,
        )
        .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default());
        let (handle, _) =
            EmbeddedStoreHandle::open_with_options_and_runtime_governor(options, governor.clone())
                .unwrap();

        let alpha_tag = |prefix: &str, id: usize| -> String {
            let letters: String = id
                .to_string()
                .bytes()
                .map(|b| (b'a' + (b - b'0')) as char)
                .collect();
            format!("{prefix}{letters}")
        };
        let vec_row = |id: usize| SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: format!("m{id}"),
            title: format!("memory {id}"),
            body: format!("{} shared body words", alpha_tag("stoptok", id)),
            embedding: Some(
                (0..64)
                    .map(|axis| (((id * 5 + axis * 3) % 23) as f32 + 0.25) / 10.0)
                    .collect(),
            ),
            source_id: None,
            metadata: BTreeMap::new(),
        };
        for seg in 0..4usize {
            let upserts: Vec<_> = (0..200usize).map(|k| vec_row(seg * 200 + k)).collect();
            let epoch = handle.runtime_status().unwrap().graph_commit_epoch;
            handle
                .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                    upserts,
                    max_operations: Some(200),
                    source_graph_commit_epoch: Some(epoch),
                    ..Default::default()
                })
                .unwrap();
        }
        let counts_before = handle.search_projection_segment_counts().unwrap().unwrap();
        assert!(
            counts_before.segment_count() >= 2,
            "expected multiple segments before compaction, got {:?}",
            counts_before
        );

        let task = if cancel_mode {
            RuntimeTaskContext::with_timeout(Duration::from_secs(30))
        } else {
            RuntimeTaskContext::with_timeout(Duration::from_millis(250))
        };
        let cancellation = task.cancellation().clone();

        let blocker_acquired = Arc::new(AtomicBool::new(false));
        let blocker_release = Arc::new(AtomicBool::new(false));
        let acquired_b = Arc::clone(&blocker_acquired);
        let release_b = Arc::clone(&blocker_release);
        let gov_b = governor.clone();
        let blocker = std::thread::spawn(move || {
            let wait_start = std::time::Instant::now();
            while !gov_b
                .active_background_tasks()
                .iter()
                .any(|task| task.label == "search_compaction")
            {
                assert!(wait_start.elapsed() < Duration::from_secs(10));
                std::thread::yield_now();
            }
            let permit = gov_b
                .admit_waiting(
                    RuntimeWorkRequest::background_maintenance(64).with_label("yield_blocker"),
                    &RuntimeTaskContext::default()
                        .with_admission_priority(RuntimeWorkPriority::Background),
                    Some(std::time::Instant::now() + Duration::from_secs(15)),
                )
                .unwrap();
            acquired_b.store(true, Ordering::Release);
            while !release_b.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(permit);
        });

        let handle_c = handle.clone();
        let compact_thread = std::thread::spawn(move || {
            handle_c.compact_search_projection_segments_with_context(
                SearchOutOfCoreSegmentCompactionPolicy::default(),
                Default::default(),
                task,
            )
        });

        let wait_start = std::time::Instant::now();
        while !blocker_acquired.load(Ordering::Acquire) {
            assert!(
                wait_start.elapsed() < Duration::from_secs(10),
                "blocker never acquired permit during compaction yield"
            );
            std::thread::yield_now();
        }
        if cancel_mode {
            cancellation.cancel();
        }
        let result = compact_thread.join().unwrap();
        blocker_release.store(true, Ordering::Release);
        blocker.join().unwrap();

        let expected = if cancel_mode {
            RuntimeCancellationReason::Cancelled
        } else {
            RuntimeCancellationReason::DeadlineExceeded
        };
        assert!(
            matches!(result, Err(HawDBError::RuntimeTaskStopped(reason)) if reason == expected),
            "expected RuntimeTaskStopped({expected:?}), got {result:?}"
        );

        let counts_after = handle.search_projection_segment_counts().unwrap().unwrap();
        assert_eq!(counts_after, counts_before);
        assert_eq!(
            text_hits(&handle, &alpha_tag("stoptok", 799)),
            vec!["memory:m799".to_string()]
        );

        drop(handle);
        let snap = governor.snapshot();
        assert_eq!(snap.active_background_tasks, 0);
        assert_eq!(snap.active_cpu_slots, 0);
        assert_eq!(snap.active_background_io_slots, 0);
        assert_eq!(snap.admitted_memory_bytes, 0);
        assert!(!governor.has_queued_waiters());

        let _ = std::fs::remove_dir_all(root);
    }
}

#[cfg(all(feature = "background-maintenance", not(target_arch = "wasm32")))]
#[test]
fn compaction_with_memory_blocked_waiter_does_not_thrash_and_completes_promptly() {
    use crate::{IncrementalSearchMaintenanceOptions, RuntimeTaskContext};
    use hawdb_core::RuntimeCancellationToken;
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
    };
    use std::num::NonZeroUsize;
    use std::time::Duration;

    for cpus in [2usize, 1usize] {
        let root = unique_embedded_store_test_dir(if cpus == 2 {
            "compaction_mem_waiter_2cpu"
        } else {
            "compaction_mem_waiter_1cpu"
        });
        SearchIndex::open(root.join("search"))
            .unwrap()
            .checkpoint()
            .unwrap();
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(512 << 20),
                result_budget_bytes: 128 << 20,
                background_task_limit: NonZeroUsize::new(cpus),
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(cpus).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(6 << 30), None, None, None),
            ),
            IoConcurrencyBudget::new(cpus, cpus),
        );
        let options = EmbeddedStoreOpenOptions::with_search_projection(
            root.join("graph"),
            root.join("search"),
            GraphMode::WritableCutover,
        )
        .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default());
        let (handle, _) =
            EmbeddedStoreHandle::open_with_options_and_runtime_governor(options, governor.clone())
                .unwrap();

        let alpha_tag = |prefix: &str, id: usize| -> String {
            let letters: String = id
                .to_string()
                .bytes()
                .map(|b| (b'a' + (b - b'0')) as char)
                .collect();
            format!("{prefix}{letters}")
        };
        let vec_row = |id: usize| SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: format!("m{id}"),
            title: format!("memory {id}"),
            body: format!("{} shared body words", alpha_tag("memwait", id)),
            embedding: Some(
                (0..64)
                    .map(|axis| (((id * 7 + axis * 3) % 29) as f32 + 0.25) / 10.0)
                    .collect(),
            ),
            source_id: None,
            metadata: BTreeMap::new(),
        };
        for seg in 0..4usize {
            let upserts: Vec<_> = (0..200usize).map(|k| vec_row(seg * 200 + k)).collect();
            let epoch = handle.runtime_status().unwrap().graph_commit_epoch;
            handle
                .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                    upserts,
                    max_operations: Some(200),
                    source_graph_commit_epoch: Some(epoch),
                    ..Default::default()
                })
                .unwrap();
        }

        let waiter_cancel = RuntimeCancellationToken::new();
        let waiter_ctx = RuntimeTaskContext::without_deadline(waiter_cancel.clone());
        let gov_w = governor.clone();
        let waiter = std::thread::spawn(move || {
            let wait_start = std::time::Instant::now();
            while !gov_w
                .active_background_tasks()
                .iter()
                .any(|task| task.label == "search_compaction")
            {
                if wait_start.elapsed() >= Duration::from_secs(10) {
                    return;
                }
                std::thread::yield_now();
            }
            let _ = gov_w.admit_waiting(
                RuntimeWorkRequest::foreground_query(400 << 20, 0).with_label("mem_waiter"),
                &waiter_ctx,
                Some(std::time::Instant::now() + Duration::from_secs(15)),
            );
        });

        let started = std::time::Instant::now();
        let report = handle
            .compact_search_projection_segments_with_context(
                SearchOutOfCoreSegmentCompactionPolicy::default(),
                Default::default(),
                RuntimeTaskContext::with_timeout(Duration::from_secs(60)),
            )
            .unwrap();
        let elapsed = started.elapsed();

        waiter_cancel.cancel();
        waiter.join().unwrap();

        eprintln!(
            "memory-blocked waiter test cpus={cpus} elapsed={elapsed:?} yield_count={}",
            report.yield_count()
        );
        assert_eq!(
            report.stop_reason(),
            SearchOutOfCoreSegmentCompactionStopReason::Completed
        );
        assert!(
            elapsed < Duration::from_secs(10),
            "compaction took too long under memory-blocked waiter: {elapsed:?}"
        );
        if cpus == 2 {
            assert_eq!(
                report.yield_count(),
                0,
                "multi-slot compaction must not yield to memory-only waiter"
            );
        } else {
            let cooldown_bound = (elapsed.as_millis() as u64 / 25).saturating_add(2);
            assert!(
                report.yield_count() <= cooldown_bound,
                "1-slot compaction yield_count={} exceeded cooldown bound {}",
                report.yield_count(),
                cooldown_bound
            );
        }
        let counts = handle.search_projection_segment_counts().unwrap().unwrap();
        assert_eq!(counts.document_count(), 800);
        assert_eq!(counts.segment_count(), 1);
        drop(handle);
        let snap = governor.snapshot();
        assert_eq!(snap.active_background_tasks, 0);
        assert_eq!(snap.active_cpu_slots, 0);
        assert_eq!(snap.active_background_io_slots, 0);
        assert_eq!(snap.admitted_memory_bytes, 0);

        let _ = std::fs::remove_dir_all(root);
    }
}
