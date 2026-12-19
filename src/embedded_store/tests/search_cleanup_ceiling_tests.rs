// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Search-projection generation cleanup above the verification ceiling
//! through the embedded facade (#1755).
//!
//! Cleanup re-verifies the active closure before it deletes anything, bounded
//! by `max_verification_bytes`. Once a generation exceeded that ceiling every
//! pass refused, nothing was reclaimed and callers were not told. The ceiling
//! is lowered here so a small corpus exercises the same over-ceiling path.

use super::*;
use crate::{SearchOutOfCoreGenerationBuildOptions, SearchProjectionCleanupOptions};
use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

const CEILING: u64 = 64 * 1024;
const DOCUMENTS: usize = 120;

fn cleanup_options(max_verification_bytes: u64) -> SearchProjectionCleanupOptions {
    SearchProjectionCleanupOptions {
        max_verification_bytes: NonZeroU64::new(max_verification_bytes).unwrap(),
        ..SearchProjectionCleanupOptions::default()
    }
}

fn body(id: usize, revision: usize) -> String {
    let mut state = (id as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ revision as u64;
    (0..160)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            format!("w{:x}", state & 0xffff_ffff)
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn row(id: usize, revision: usize) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("m{id}"),
        title: format!("memory {id} revision {revision}"),
        body: body(id, revision),
        embedding: Some((0..16).map(|axis| ((id + axis) % 7) as f32 + 0.5).collect()),
        source_id: None,
        metadata: BTreeMap::new(),
    }
}

fn delta(id: usize, revision: usize) -> SearchProjectionDelta {
    SearchProjectionDelta {
        upserts: vec![row(id, revision)],
        max_operations: Some(1),
        ..Default::default()
    }
}

/// Generation numbers of every generation-named projection file.
fn file_generations(root: &Path) -> BTreeSet<u64> {
    std::fs::read_dir(root)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            let stem = name.strip_prefix("search_")?.strip_suffix(".hawdb")?;
            stem.rsplit('.').next()?.parse().ok()
        })
        .collect()
}

fn projection_bytes(root: &Path) -> u64 {
    std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("search_"))
        .map(|entry| entry.metadata().unwrap().len())
        .sum()
}

/// What a new process knows: no file of the closure was hashed by it yet.
fn forget_verifications(root: &Path) {
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            hawdb_storage::immutable_object::forget_published_object(&path).unwrap();
        }
    }
}

fn plant_obsolete(root: &Path) -> PathBuf {
    let path = root.join("search_projection_segment_payloads.0.hawdb");
    std::fs::write(&path, b"superseded by an earlier process").unwrap();
    path
}

fn bootstrap(search_path: &Path) -> u64 {
    let mut index = SearchIndex::open(search_path).unwrap();
    index.set_projection_cleanup_options(cleanup_options(CEILING));
    for id in 0..DOCUMENTS {
        index.upsert_projection_row(row(id, 0)).unwrap();
    }
    let report = index.checkpoint_with_report().unwrap();
    assert!(projection_bytes(search_path) > 4 * CEILING);
    report.projection_generation
}

#[test]
fn resident_checkpoints_above_the_ceiling_reclaim_and_report_cleanup() {
    let root = unique_embedded_store_test_dir("search_cleanup_ceiling_resident");
    let search_path = root.join("search");
    bootstrap(&search_path);
    let mut index = SearchIndex::open(&search_path).unwrap();
    index.set_projection_cleanup_options(cleanup_options(CEILING));
    let graph = EmbeddedGraph::from_database(Database::new(), GraphMode::WritableCutover);
    let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(
        graph,
        Some(SearchProjection::from_index(index)),
    ))
    .unwrap();

    for round in 1..=5 {
        let report = handle
            .apply_search_projection_delta_and_checkpoint(delta(round, round))
            .unwrap();
        let cleanup = report.projection_cleanup.expect("checkpoint ran cleanup");
        assert!(!cleanup.retry_required, "round {round}: {cleanup:?}");
        assert!(!cleanup.closure_unverified, "round {round}: {cleanup:?}");
        assert!(cleanup.verification_reused_bytes > CEILING, "{cleanup:?}");
        let generations = file_generations(&search_path);
        assert!(generations.len() <= 2, "round {round}: {generations:?}");
    }
    let report = handle.checkpoint_initial_import_projection().unwrap();
    let cleanup = report.projection_cleanup.expect("checkpoint ran cleanup");
    assert!(!cleanup.retry_required, "{cleanup:?}");
    assert!(cleanup.deleted_files > 0, "{cleanup:?}");
    assert!(file_generations(&search_path).len() <= 2);

    // A restarted process has verified nothing; the explicit call with
    // limits that cover the generation reclaims, a smaller one refuses.
    let obsolete = plant_obsolete(&search_path);
    forget_verifications(&search_path);
    let refused = handle
        .retry_search_projection_cleanup(cleanup_options(CEILING))
        .unwrap();
    assert!(refused.retry_required, "{refused:?}");
    assert!(refused
        .failure_kinds
        .contains_key("captured_closure_unverified"));
    assert!(obsolete.exists());
    let reclaimed = handle
        .retry_search_projection_cleanup(cleanup_options(64 * CEILING))
        .unwrap();
    assert!(!reclaimed.retry_required, "{reclaimed:?}");
    assert_eq!(reclaimed.deleted_files, 1, "{reclaimed:?}");
    assert!(!obsolete.exists());
    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn incremental_publications_above_the_ceiling_reclaim_and_report_cleanup() {
    let root = unique_embedded_store_test_dir("search_cleanup_ceiling_incremental");
    let search_path = root.join("search");
    let bootstrap_generation = bootstrap(&search_path);
    let maintenance = super::super::IncrementalSearchMaintenanceOptions {
        build_options: SearchOutOfCoreGenerationBuildOptions {
            cleanup_options: cleanup_options(CEILING),
            ..Default::default()
        },
        ..Default::default()
    };
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        search_path.clone(),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(maintenance);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    let mut current = bootstrap_generation;
    for round in 1..=5 {
        // Appended segments stay referenced by the manifest; a superseded
        // generation file is what a publication must reclaim.
        let obsolete = plant_obsolete(&search_path);
        let report = handle
            .apply_search_projection_delta_and_checkpoint(delta(DOCUMENTS + round, 0))
            .unwrap();
        let cleanup = report.projection_cleanup.expect("publication ran cleanup");
        assert!(!cleanup.retry_required, "round {round}: {cleanup:?}");
        assert!(!cleanup.closure_unverified, "round {round}: {cleanup:?}");
        assert_eq!(cleanup.deleted_files, 1, "round {round}: {cleanup:?}");
        assert!(!obsolete.exists());
        let reader = crate::SearchOutOfCoreReader::open(&search_path).unwrap();
        assert!(reader.generation() > current);
        current = reader.generation();
        drop(reader);
        // Nothing an unbounded pass could still reclaim was left behind.
        let unbounded = handle
            .retry_search_projection_cleanup(cleanup_options(u64::MAX))
            .unwrap();
        assert!(!unbounded.retry_required, "round {round}: {unbounded:?}");
        assert_eq!(unbounded.deleted_files, 0, "round {round}: {unbounded:?}");
    }
    assert!(projection_bytes(&search_path) > 4 * CEILING);

    let obsolete = plant_obsolete(&search_path);
    forget_verifications(&search_path);
    let refused = handle
        .retry_search_projection_cleanup(cleanup_options(CEILING))
        .unwrap();
    assert!(refused.retry_required, "{refused:?}");
    assert_eq!(refused.delete_attempts, 0, "{refused:?}");
    assert!(obsolete.exists());
    let reclaimed = handle
        .retry_search_projection_cleanup(cleanup_options(64 * CEILING))
        .unwrap();
    assert!(!reclaimed.retry_required, "{reclaimed:?}");
    assert!(!obsolete.exists());
    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn explicit_search_cleanup_requires_an_open_projection() {
    let graph = EmbeddedGraph::from_database(Database::new(), GraphMode::WritableCutover);
    let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap();
    assert!(handle
        .retry_search_projection_cleanup(SearchProjectionCleanupOptions::default())
        .is_err());
}

fn large_incompressible_blob(seed: u64, bytes: usize) -> String {
    let mut state = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut out = String::with_capacity(bytes);
    for _ in 0..bytes {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        // Printable ASCII excluding quotes/backslash to avoid JSON escapes.
        let ch = match (state % 90) as u8 {
            b if b + 35 == b'\\' => b'~',
            b => b + 35,
        };
        out.push(ch as char);
    }
    out
}

fn large_out_of_core_store(name: &str) -> (PathBuf, PathBuf, EmbeddedStoreHandle) {
    let root = unique_embedded_store_test_dir(name);
    let search_path = root.join("search");
    bootstrap(&search_path);
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        search_path.clone(),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(Default::default());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    // Write three segments with ~46 MiB incompressible metadata each so the
    // active out-of-core closure itself exceeds 128 MiB across restarts.
    for segment in 0..3usize {
        let mut upserts = Vec::with_capacity(23);
        for row_idx in 0..23usize {
            let doc_idx = segment * 23 + row_idx;
            let mut metadata = BTreeMap::new();
            metadata.insert(
                "blob".to_string(),
                large_incompressible_blob((doc_idx as u64) + 1, 2 * 1024 * 1024),
            );
            upserts.push(SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: format!("large:{doc_idx}"),
                title: format!("large doc {doc_idx}"),
                body: format!("large body {doc_idx}"),
                embedding: None,
                source_id: None,
                metadata,
            });
        }
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts,
                ..Default::default()
            })
            .unwrap();
    }
    let active_bytes = projection_bytes(&search_path);
    assert!(
        active_bytes > 128 * 1024 * 1024,
        "expected >128 MiB active projection, got {active_bytes}"
    );
    (root, search_path, handle)
}

#[test]
fn default_cleanup_reclaims_above_128_mib_closure_and_over_256_files_across_restart() {
    let (root, search_path, handle) = large_out_of_core_store("search_cleanup_over_128mib_and_256");

    // Simulate a fresh process (empty PUBLISHED cache) with >256 obsolete files.
    let mut planted = Vec::new();
    for seq in 0..320usize {
        let p = search_path.join(format!(
            "search_projection_segment_payloads.0.hawdb.corrupt.1.{seq}"
        ));
        std::fs::write(&p, b"orphaned").unwrap();
        planted.push(p);
    }
    let gen0_obsolete = plant_obsolete(&search_path);
    forget_verifications(&search_path);

    // 1. Bounded batch convergence when explicit limits are below orphan count.
    let bounded = SearchProjectionCleanupOptions {
        max_pending_files: std::num::NonZeroUsize::new(64).unwrap(),
        max_delete_attempts: std::num::NonZeroUsize::new(64).unwrap(),
        ..Default::default()
    };
    let mut total_deleted = 0usize;
    let mut passes = 0usize;
    loop {
        passes += 1;
        let report = handle.retry_search_projection_cleanup(bounded).unwrap();
        assert!(!report.closure_unverified, "pass {passes}: {report:?}");
        if passes > 1 {
            assert!(
                report.verification_rehashed_bytes < 1024 * 1024,
                "pass {passes} must reuse PUBLISHED: {report:?}"
            );
            assert!(
                report.verification_reused_bytes > 128 * 1024 * 1024,
                "pass {passes}: {report:?}"
            );
        }
        total_deleted += report.deleted_files;
        if !report.retry_required {
            assert_eq!(report.pending_after, 0, "{report:?}");
            break;
        }
        assert!(passes < 12, "bounded cleanup did not converge: {report:?}");
    }
    assert_eq!(total_deleted, 321);
    assert!(!gen0_obsolete.exists());
    assert!(planted.iter().all(|p| !p.exists()));

    // 2. Single-pass convergence under SearchProjectionCleanupOptions::default()
    //    after another simulated restart (PUBLISHED empty, >128 MiB closure, >256 orphans).
    for (seq, path) in planted.iter().enumerate() {
        std::fs::write(path, format!("orphaned-again-{seq}")).unwrap();
    }
    forget_verifications(&search_path);
    let report = handle
        .retry_search_projection_cleanup(SearchProjectionCleanupOptions::default())
        .unwrap();
    assert!(!report.retry_required, "{report:?}");
    assert!(!report.closure_unverified, "{report:?}");
    assert_eq!(report.deleted_files, 320, "{report:?}");
    assert!(
        report.verification_rehashed_bytes > 128 * 1024 * 1024,
        "{report:?}"
    );
    assert!(planted.iter().all(|p| !p.exists()));

    // 3. Subsequent default cleanup pass reuses PUBLISHED with zero re-hashing.
    let extra = plant_obsolete(&search_path);
    let reused = handle
        .retry_search_projection_cleanup(SearchProjectionCleanupOptions::default())
        .unwrap();
    assert!(!reused.retry_required, "{reused:?}");
    assert_eq!(reused.deleted_files, 1, "{reused:?}");
    assert!(
        reused.verification_rehashed_bytes < 1024 * 1024,
        "{reused:?}"
    );
    assert!(
        reused.verification_reused_bytes > 128 * 1024 * 1024,
        "{reused:?}"
    );
    assert!(!extra.exists());

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn default_cleanup_fails_closed_when_active_closure_is_corrupt() {
    let root = unique_embedded_store_test_dir("search_cleanup_default_corrupt_closure");
    let search_path = root.join("search");
    bootstrap(&search_path);
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        search_path.clone(),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(Default::default());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    handle
        .apply_search_projection_delta_and_checkpoint(delta(DOCUMENTS + 1, 0))
        .unwrap();
    let active_gen = crate::SearchOutOfCoreReader::open(&search_path)
        .unwrap()
        .generation();

    let obsolete = plant_obsolete(&search_path);
    let active_payload = search_path.join(format!(
        "search_projection_segment_payloads.{active_gen}.hawdb"
    ));
    std::thread::sleep(std::time::Duration::from_millis(50));
    let mut bytes = std::fs::read(&active_payload).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0x5a;
    std::fs::write(&active_payload, bytes).unwrap();
    forget_verifications(&search_path);

    let report = handle
        .retry_search_projection_cleanup(SearchProjectionCleanupOptions::default())
        .unwrap();
    assert!(report.closure_unverified, "{report:?}");
    assert!(report.retry_required, "{report:?}");
    assert_eq!(report.delete_attempts, 0, "{report:?}");
    assert_eq!(report.deleted_files, 0, "{report:?}");
    assert!(obsolete.exists());

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}
