// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::search::{SearchEmbeddingManifest, SearchProjectionKind, SearchProjectionRow};
use crate::{Database, RuntimeTaskContext};
use std::sync::atomic::{AtomicUsize, Ordering};

const DIM: usize = 8;
static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

fn unique_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "hawdb_resumable_rebuild_{name}_{}_{}",
        std::process::id(),
        NEXT_DIR.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn embedding_for(id: &str) -> Vec<f32> {
    let mut state = id
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        })
        .max(1);
    (0..DIM)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 40) as f32 / (1u64 << 23) as f32 - 0.6
        })
        .collect()
}

fn rebuild_options() -> SearchProjectionRebuildOptions {
    let mut maintenance = IncrementalSearchMaintenanceOptions::default();
    maintenance.build_options.embedding_manifest = Some(SearchEmbeddingManifest {
        model: "resumable-test".into(),
        version: None,
        dimension: DIM,
    });
    SearchProjectionRebuildOptions {
        maintenance,
        hydration_batch_rows: NonZeroUsize::new(4).unwrap(),
        ..Default::default()
    }
}

fn seed_handle(dir: &Path, node_count: usize) -> EmbeddedStoreHandle {
    let mut db = Database::open(dir).unwrap();
    for i in 0..node_count {
        db.query(&format!(
            "CREATE (:Memory {{id: 'm-{i}', title: 'Title {i}', content: 'Resumable rebuild content body {i}'}})"
        ))
        .unwrap();
    }
    db.checkpoint().unwrap();
    let graph = EmbeddedGraph::from_database(db, GraphMode::WritableCutover);
    EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap()
}

struct CountingSource {
    identity: String,
    hydrated_batches: usize,
    host_passes: usize,
}

impl CountingSource {
    fn new(identity: &str) -> Self {
        Self {
            identity: identity.to_string(),
            hydrated_batches: 0,
            host_passes: 0,
        }
    }
}

impl SearchProjectionRebuildSource for CountingSource {
    fn hydrate_graph_rows(
        &mut self,
        _snapshot: &mut DatabaseReadTransaction,
        rows: &mut Vec<SearchProjectionRow>,
    ) -> Result<()> {
        self.hydrated_batches += 1;
        for row in rows {
            row.embedding = Some(embedding_for(&format!(
                "{}:{}",
                row.kind.as_str(),
                row.external_id
            )));
        }
        Ok(())
    }

    fn visit_host_rows(
        &mut self,
        _snapshot: &mut DatabaseReadTransaction,
        emit: &mut dyn FnMut(SearchProjectionRow) -> Result<()>,
    ) -> Result<()> {
        self.host_passes += 1;
        emit(SearchProjectionRow {
            kind: SearchProjectionKind::Source,
            external_id: "host-1".into(),
            title: "host source".into(),
            body: "host body for resumable rebuild".into(),
            embedding: Some(embedding_for("source:host-1")),
            source_id: None,
            metadata: BTreeMap::from([("space_id".into(), "default".into())]),
        })
    }

    fn source_identity(&self) -> String {
        self.identity.clone()
    }
}

#[test]
fn resume_after_scan_build_and_verify_matches_uninterrupted_rebuild() {
    let dir = unique_dir("phases");
    let db_dir = dir.join("db");
    let handle = seed_handle(&db_dir, 12);
    let options = rebuild_options();

    // Baseline uninterrupted rebuild.
    let target_full = dir.join("full");
    let mut full_src = CountingSource::new("host-v1");
    let t_full = Instant::now();
    let full = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_full,
            options.clone(),
            &mut full_src,
            RuntimeTaskContext::default(),
        )
        .unwrap();
    let full_elapsed = t_full.elapsed();
    assert_eq!(full.resumed_from_phase, None);
    assert!(!full.discarded_stale_stage);
    assert_eq!(full.report.graph_documents, 12);
    assert_eq!(full.report.host_documents, 1);

    // Interrupt after Scan -> resume skips build-pass graph hydration.
    let target_scan = dir.join("after_scan");
    let mut s1 = CountingSource::new("host-v1");
    resumable_hooks::fail_after_scan();
    let err = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_scan,
            options.clone(),
            &mut s1,
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    assert!(matches!(err, HawDBError::RuntimeTaskStopped(_)));
    assert!(!target_scan.exists());

    let mut s2 = CountingSource::new("host-v1");
    let resumed_scan = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_scan,
            options.clone(),
            &mut s2,
            RuntimeTaskContext::default(),
        )
        .unwrap();
    assert_eq!(
        resumed_scan.resumed_from_phase,
        Some(SearchProjectionRebuildPhase::Build)
    );
    assert!(!resumed_scan.discarded_stale_stage);
    // Only the Verify pass ran on resume (no Build-pass host visit).
    assert_eq!(s2.host_passes, 1);
    assert_eq!(
        resumed_scan.report.verification.generation,
        full.report.verification.generation
    );

    // Two interruptions: after Scan, then after Build -> resume runs only Verify + Install.
    let target_two = dir.join("two_interrupts");
    let t_two = Instant::now();
    resumable_hooks::fail_after_scan();
    let _ = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_two,
            options.clone(),
            &mut CountingSource::new("host-v1"),
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    resumable_hooks::fail_after_build();
    let _ = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_two,
            options.clone(),
            &mut CountingSource::new("host-v1"),
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    let mut s_verify = CountingSource::new("host-v1");
    let resumed_two = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_two,
            options.clone(),
            &mut s_verify,
            RuntimeTaskContext::default(),
        )
        .unwrap();
    let two_elapsed = t_two.elapsed();
    assert_eq!(
        resumed_two.resumed_from_phase,
        Some(SearchProjectionRebuildPhase::Verify)
    );
    assert_eq!(s_verify.host_passes, 1);
    assert_eq!(
        resumed_two.report.verification.generation,
        full.report.verification.generation
    );

    // Interrupt after Verify -> resume runs Install only with zero host passes.
    let target_install = dir.join("after_verify");
    resumable_hooks::fail_after_verify();
    let _ = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_install,
            options.clone(),
            &mut CountingSource::new("host-v1"),
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    let mut s_install = CountingSource::new("host-v1");
    let resumed_install = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_install,
            options.clone(),
            &mut s_install,
            RuntimeTaskContext::default(),
        )
        .unwrap();
    assert_eq!(
        resumed_install.resumed_from_phase,
        Some(SearchProjectionRebuildPhase::Install)
    );
    assert_eq!(s_install.host_passes, 0);
    assert_eq!(
        resumed_install.report.verification.generation,
        full.report.verification.generation
    );

    // Record measured elapsed timings for test evidence.
    eprintln!(
        "resumable_rebuild timings: uninterrupted={:?} two_interrupts_total={:?}",
        full_elapsed, two_elapsed
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stale_corrupt_or_mismatched_stage_is_discarded_safely_and_cleanup_apis_work() {
    let dir = unique_dir("discard");
    let db_dir = dir.join("db");
    let handle = seed_handle(&db_dir, 6);
    let options = rebuild_options();

    // 1. Source identity mismatch discards stage and rebuilds cleanly.
    let target = dir.join("proj_mismatch");
    resumable_hooks::fail_after_scan();
    let _ = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target,
            options.clone(),
            &mut CountingSource::new("host-v1"),
            RuntimeTaskContext::default(),
        )
        .unwrap_err();

    let stages = EmbeddedStoreHandle::list_search_projection_rebuild_stages(&dir).unwrap();
    assert_eq!(stages.len(), 1);
    assert!(stages[0].scan_complete);
    assert!(!stages[0].generation_built);

    let rebuilt = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target,
            options.clone(),
            &mut CountingSource::new("host-v2"),
            RuntimeTaskContext::default(),
        )
        .unwrap();
    assert_eq!(rebuilt.resumed_from_phase, None);
    assert!(rebuilt.discarded_stale_stage);

    // 2. Corrupt checkpoint manifest is discarded cleanly without affecting target.
    let target_corrupt = dir.join("proj_corrupt");
    resumable_hooks::fail_after_scan();
    let _ = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_corrupt,
            options.clone(),
            &mut CountingSource::new("host-v1"),
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    let stage_path = EmbeddedStoreHandle::list_search_projection_rebuild_stages(&dir).unwrap()[0]
        .stage_path
        .clone();
    std::fs::write(stage_path.join("rebuild-checkpoint.json"), b"{corrupt").unwrap();
    assert!(!target_corrupt.exists());

    let rebuilt = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_corrupt,
            options.clone(),
            &mut CountingSource::new("host-v1"),
            RuntimeTaskContext::default(),
        )
        .unwrap();
    assert!(rebuilt.discarded_stale_stage);
    assert_eq!(rebuilt.resumed_from_phase, None);

    // 3. Epoch advance discards stale stage.
    let target_epoch = dir.join("proj_epoch");
    resumable_hooks::fail_after_scan();
    let _ = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_epoch,
            options.clone(),
            &mut CountingSource::new("host-v1"),
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    handle
        .with_transaction(|tx| {
            tx.query("CREATE (:Memory {id: 'new', title: 'New', content: 'after'})")?;
            Ok(())
        })
        .unwrap();
    let rebuilt = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_epoch,
            options.clone(),
            &mut CountingSource::new("host-v1"),
            RuntimeTaskContext::default(),
        )
        .unwrap();
    assert!(rebuilt.discarded_stale_stage);
    assert_eq!(rebuilt.report.graph_documents, 7);

    // 4. Cleanup APIs refuse non-stage directories and clean abandoned stages.
    let err =
        EmbeddedStoreHandle::cleanup_search_projection_rebuild_stage(&target_epoch).unwrap_err();
    assert!(matches!(err, HawDBError::Semantic(_)));

    let target_abandoned = dir.join("abandoned");
    resumable_hooks::fail_after_scan();
    let _ = handle
        .rebuild_out_of_core_search_projection_resumable(
            &target_abandoned,
            options,
            &mut CountingSource::new("host-v1"),
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    assert_eq!(
        EmbeddedStoreHandle::list_search_projection_rebuild_stages(&dir)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        EmbeddedStoreHandle::cleanup_abandoned_search_projection_rebuild_stages(&dir).unwrap(),
        1
    );
    assert!(
        EmbeddedStoreHandle::list_search_projection_rebuild_stages(&dir)
            .unwrap()
            .is_empty()
    );

    let _ = std::fs::remove_dir_all(&dir);
}
