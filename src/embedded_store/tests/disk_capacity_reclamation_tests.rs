// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Disk-capacity search/consumer write admission, reclaimable-space inventory,
//! and zero-WAL-allocation coordinated reclamation through `EmbeddedStoreHandle`.

use super::*;
use crate::search::projection_recovery::PreviousReclaim;
use crate::{
    BranchReclamationLimits, DiskCapacityPolicy, DiskCapacityState, SearchProjectionCleanupOptions,
};
#[cfg(feature = "test-support")]
use crate::{DiskCapacityObserver, DiskCapacityTransition};
#[cfg(feature = "test-support")]
use std::sync::{Arc, Mutex};

#[cfg(feature = "test-support")]
#[derive(Debug, Default)]
struct RecordingDiskCapacityObserver {
    transitions: Mutex<Vec<DiskCapacityTransition>>,
}

#[cfg(feature = "test-support")]
impl DiskCapacityObserver for RecordingDiskCapacityObserver {
    fn on_transition(&self, transition: DiskCapacityTransition) {
        self.transitions.lock().unwrap().push(transition);
    }
}

#[cfg(feature = "test-support")]
impl RecordingDiskCapacityObserver {
    fn states(&self) -> Vec<(DiskCapacityState, DiskCapacityState)> {
        self.transitions
            .lock()
            .unwrap()
            .iter()
            .map(|transition| (transition.previous, transition.current))
            .collect()
    }
}

fn memory_row(id: usize) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("mem-{id}"),
        title: format!("memory {id}"),
        body: format!("reclaimable body content {id} shared terms"),
        embedding: None,
        source_id: None,
        metadata: BTreeMap::new(),
    }
}

fn memory_delta(id: usize) -> SearchProjectionDelta {
    SearchProjectionDelta {
        upserts: vec![memory_row(id)],
        max_operations: Some(1),
        ..Default::default()
    }
}

fn bootstrap_search_index(search_path: &std::path::Path) {
    let mut index = SearchIndex::open(search_path).unwrap();
    for id in 0..4 {
        index.upsert_projection_row(memory_row(id)).unwrap();
    }
    index.checkpoint().unwrap();
}

#[test]
fn reclaimable_inventory_and_coordinated_reclamation_reclaim_search_previous_and_preserve_quarantine(
) {
    let root = unique_embedded_store_test_dir("disk_capacity_reclaim_inventory");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    bootstrap_search_index(&search_path);

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(Default::default())
    .with_disk_capacity_policy(DiskCapacityPolicy::new(1, 2, 3, Some(1024)).unwrap());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    handle
        .query_with_report("CREATE (:Memory {id: 'm1'})")
        .unwrap();
    handle.checkpoint().unwrap();
    handle
        .query_with_report("CREATE (:Memory {id: 'm2'})")
        .unwrap();
    handle.checkpoint().unwrap();

    // Incremental updates leave a retained `.prev` search generation awaiting
    // verification. When `background-maintenance` is enabled, a pairwise
    // compaction also supersedes level-0 segments into `.prev`.
    for id in 10..=12 {
        handle
            .apply_search_projection_delta_and_checkpoint(memory_delta(id))
            .unwrap();
    }
    #[cfg(feature = "background-maintenance")]
    {
        let compaction_policy = crate::search::SearchOutOfCoreSegmentCompactionPolicy::default()
            .with_max_merge_segments(std::num::NonZeroUsize::new(2).unwrap())
            .unwrap();
        handle
            .compact_search_projection_segments_with_context(
                compaction_policy,
                Default::default(),
                Default::default(),
            )
            .unwrap();
    }

    // Plant WAL doctor quarantine evidence; inventory counts it, reclamation never deletes it.
    let quarantine_dir = graph_path.join("doctor").join("quarantine");
    std::fs::create_dir_all(&quarantine_dir).unwrap();
    let quarantine_file = quarantine_dir.join("audit.tail");
    std::fs::write(&quarantine_file, vec![b'q'; 4096]).unwrap();

    let before = handle.reclaimable_storage_inventory().unwrap();
    assert_eq!(before.doctor_quarantine_bytes, 4096);
    assert_eq!(
        before.disk_capacity.unwrap().state,
        DiskCapacityState::Healthy
    );
    let retained_before = before
        .search_previous_retention
        .expect("incremental search reports previous retention");
    assert!(retained_before.awaiting_verification);
    #[cfg(feature = "background-maintenance")]
    assert!(retained_before.retained_bytes > 0);
    assert_eq!(before.estimated_reclaimable_bytes(), 0);

    // A damaged current generation must keep the fallback. Restore the
    // synthetic payload before exercising successful reclamation below.
    #[cfg(feature = "background-maintenance")]
    {
        use std::io::{Read, Seek, Write};
        let (_, payload) = std::fs::read_dir(&search_path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter_map(|path| {
                let generation = path
                    .file_name()?
                    .to_str()?
                    .strip_prefix("search_projection_segment_payloads.")?
                    .strip_suffix(".hawdb")?
                    .parse::<u64>()
                    .ok()?;
                Some((generation, path))
            })
            .max_by_key(|(generation, _)| *generation)
            .unwrap();
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(payload)
            .unwrap();
        let mut byte = [0];
        file.read_exact(&mut byte).unwrap();
        file.rewind().unwrap();
        file.write_all(&[byte[0] ^ 1]).unwrap();
        let outcome = handle
            .verify_search_projection_and_reclaim_previous()
            .unwrap();
        assert!(
            matches!(
                outcome,
                PreviousReclaim::Kept(
                    crate::search::projection_recovery::PreviousKept::CurrentDamaged(_)
                )
            ),
            "{outcome:?}"
        );
        let kept = handle.reclaimable_storage_inventory().unwrap();
        assert_eq!(kept.search_previous_retention, Some(retained_before));
        assert_eq!(kept.estimated_reclaimable_bytes(), 0);
        file.rewind().unwrap();
        file.write_all(&byte).unwrap();
    }

    let report = handle
        .reclaim_storage_space(
            BranchReclamationLimits::default(),
            SearchProjectionCleanupOptions::default(),
        )
        .unwrap();
    assert!(report.search_cleanup.is_some());
    assert!(
        matches!(
            report.search_previous,
            Some(PreviousReclaim::Reclaimed { .. })
        ),
        "expected previous search generation to be reclaimed: {:?}",
        report.search_previous
    );
    #[cfg(feature = "background-maintenance")]
    assert!(report.reclaimed_bytes() > 0);
    assert_eq!(
        report.disk_capacity.unwrap().state,
        DiskCapacityState::Healthy
    );

    let after = handle.reclaimable_storage_inventory().unwrap();
    assert!(
        !after
            .search_previous_retention
            .unwrap()
            .awaiting_verification
    );
    assert_eq!(after.search_previous_retention.unwrap().retained_bytes, 0);
    assert_eq!(after.doctor_quarantine_bytes, 4096);
    assert!(quarantine_file.exists());
}

#[cfg(feature = "test-support")]
#[test]
fn disk_capacity_gates_search_rebuild_consumer_and_allows_reclamation_when_stopped() {
    use crate::{
        DiskCapacityErrorKind, DiskCapacityRecovery, GraphOnlySearchProjectionRebuild,
        SearchProjectionConsumerId, SearchProjectionConsumerOptions,
        SearchProjectionRebuildOptions,
    };
    use hawdb_core::RuntimeTaskContext;
    use std::num::NonZeroU64;

    let root = unique_embedded_store_test_dir("disk_capacity_gates_and_reclaim");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    let rebuild_target = root.join("search_rebuild");
    let consumer_target = root.join("consumer");
    bootstrap_search_index(&search_path);

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(Default::default())
    .with_disk_capacity_policy(DiskCapacityPolicy::new(1, 2, 3, None).unwrap());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    let observer = Arc::new(RecordingDiskCapacityObserver::default());
    handle
        .set_disk_capacity_observer(Some(observer.clone()))
        .unwrap();

    // Healthy writes succeed (observe source snapshot first since search writes
    // probe the projection volume with an independent one-shot monitor).
    handle
        .set_disk_capacity_sample_override(Some(Some((5_000_000, 100_000_000))))
        .unwrap();
    assert_eq!(
        handle.disk_capacity_snapshot().unwrap().unwrap().state,
        DiskCapacityState::Healthy
    );
    handle
        .apply_search_projection_delta_and_checkpoint(memory_delta(20))
        .unwrap();
    handle
        .apply_search_projection_delta_and_checkpoint(memory_delta(21))
        .unwrap();

    // Drop into Stopped (< 1% of 100MB).
    handle
        .set_disk_capacity_sample_override(Some(Some((500_000, 100_000_000))))
        .unwrap();

    // 1. Search projection delta write is refused before mutation.
    let err = handle
        .apply_search_projection_delta_and_checkpoint(memory_delta(22))
        .unwrap_err();
    assert!(
        matches!(
            &err,
            HawDBError::DiskCapacity(error)
                if error.kind == DiskCapacityErrorKind::Admission
                    && error.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
                    && error.operation == "search_projection_write"
        ),
        "unexpected search write error: {err:?}"
    );

    // 2. Search projection compaction is refused before merging segments.
    let compaction_policy = crate::search::SearchOutOfCoreSegmentCompactionPolicy::default()
        .with_max_merge_segments(std::num::NonZeroUsize::new(2).unwrap())
        .unwrap();
    let err = handle
        .compact_search_projection_segments_with_context(
            compaction_policy,
            Default::default(),
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    assert!(
        matches!(
            &err,
            HawDBError::DiskCapacity(error)
                if error.kind == DiskCapacityErrorKind::Admission
                    && error.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
                    && error.operation == "search_projection_compaction"
        ),
        "unexpected compaction error: {err:?}"
    );

    // 3. Search projection rebuild is refused before creating staging directory.
    let err = handle
        .rebuild_out_of_core_search_projection(
            &rebuild_target,
            SearchProjectionRebuildOptions::default(),
            &mut GraphOnlySearchProjectionRebuild,
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    assert!(
        matches!(
            &err,
            HawDBError::DiskCapacity(error)
                if error.kind == DiskCapacityErrorKind::Admission
                    && error.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
                    && error.operation == "search_projection_rebuild"
        ),
        "unexpected rebuild error: {err:?}"
    );
    assert!(!rebuild_target.exists());

    // 4. Registered search projection consumer creation is refused before disk allocation.
    {
        let mut store = handle.write_store().unwrap();
        let err = store
            .graph_mut()
            .database_mut()
            .create_search_projection_consumer(
                SearchProjectionConsumerId::new("mem-consumer").unwrap(),
                &consumer_target,
                SearchProjectionConsumerOptions::new(NonZeroU64::new(16).unwrap()),
                |_tx, _index| Ok(()),
            )
            .unwrap_err();
        let err_str = err.to_string();
        assert!(
            err_str.contains("search_projection_consumer_create"),
            "expected disk capacity refusal on consumer create, got: {err:?}"
        );
        assert!(!consumer_target.exists());
    }

    // 5. Inventory and zero-WAL-allocation reclamation STILL SUCCEED while Stopped.
    let inventory = handle.reclaimable_storage_inventory().unwrap();
    assert_eq!(
        inventory.disk_capacity.unwrap().state,
        DiskCapacityState::Stopped
    );
    assert!(
        inventory
            .search_previous_retention
            .unwrap()
            .awaiting_verification
    );

    let reclaimed = handle
        .reclaim_storage_space(
            BranchReclamationLimits::default(),
            SearchProjectionCleanupOptions::default(),
        )
        .unwrap();
    assert!(matches!(
        reclaimed.search_previous,
        Some(PreviousReclaim::Reclaimed { .. })
    ));
    assert_eq!(
        reclaimed.disk_capacity.unwrap().state,
        DiskCapacityState::Stopped
    );

    // 6. Space recovers above recovery_bytes; reclamation refreshes snapshot and notifies Healthy.
    handle
        .set_disk_capacity_sample_override(Some(Some((5_000_000, 100_000_000))))
        .unwrap();
    let recovered = handle
        .reclaim_storage_space(
            BranchReclamationLimits::default(),
            SearchProjectionCleanupOptions::default(),
        )
        .unwrap();
    assert_eq!(
        recovered.disk_capacity.unwrap().state,
        DiskCapacityState::Healthy
    );
    assert_eq!(
        observer.states(),
        vec![
            (DiskCapacityState::Unknown, DiskCapacityState::Healthy),
            (DiskCapacityState::Healthy, DiskCapacityState::Stopped),
            (DiskCapacityState::Stopped, DiskCapacityState::Healthy),
        ]
    );

    // Search projection writes resume without reopen.
    handle
        .apply_search_projection_delta_and_checkpoint(memory_delta(22))
        .unwrap();
}

#[cfg(feature = "test-support")]
#[test]
fn reclaim_storage_space_retries_pending_graph_generation_debt_while_stopped() {
    let root = unique_embedded_store_test_dir("disk_capacity_reclaim_gen_debt");
    let graph_path = root.join("graph");
    let mut options = EmbeddedStoreOpenOptions::graph_only(&graph_path, GraphMode::WritableCutover);
    options.database_config = Some(crate::DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_secs(24 * 60 * 60),
        ..crate::DatabaseConfig::default()
    });
    let options =
        options.with_disk_capacity_policy(DiskCapacityPolicy::new(1, 2, 3, None).unwrap());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    handle
        .set_disk_capacity_sample_override(Some(Some((5_000_000, 100_000_000))))
        .unwrap();

    for id in 0..3 {
        handle
            .query_with_report(&format!("CREATE (:Memory {{id: 'gen-{id}'}})"))
            .unwrap();
        handle.checkpoint().unwrap();
    }
    let hawdb_storage::branch_project::ProjectManifest::Branch(selector) =
        hawdb_storage::branch_project::inspect_project_manifest(&graph_path).unwrap()
    else {
        panic!("expected a branch project");
    };
    let data_dir = graph_path
        .join("branches")
        .join(selector.main_branch_id().as_uuid().to_string())
        .join("data");
    let oldest_path = std::fs::read_dir(&data_dir)
        .unwrap()
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            let generation = path
                .file_name()?
                .to_str()?
                .strip_prefix("checkpoint.")?
                .strip_suffix(".hawdb")?
                .parse::<u64>()
                .ok()?;
            Some((generation, path))
        })
        .min_by_key(|(generation, _)| *generation)
        .unwrap()
        .1;
    let oldest_name = oldest_path
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let oldest_bytes = std::fs::metadata(&oldest_path).unwrap().len();

    handle
        .query_with_report("CREATE (:Memory {id: 'gen-3'})")
        .unwrap();
    hawdb_storage::store::set_generation_reclamation_remove_failpoint(Some(oldest_name));
    let checkpoint = handle.checkpoint();
    hawdb_storage::store::set_generation_reclamation_remove_failpoint(None);
    checkpoint.unwrap();

    assert!(oldest_path.exists());
    let before = handle.reclaimable_storage_inventory().unwrap();
    assert_eq!(before.estimated_reclaimable_bytes(), oldest_bytes);

    // While Stopped (so checkpoint cannot run), reclaim_storage_space must unlink
    // the failed obsolete generation without writing any WAL record.
    handle
        .set_disk_capacity_sample_override(Some(Some((500_000, 100_000_000))))
        .unwrap();
    let report = handle
        .reclaim_storage_space(
            BranchReclamationLimits::default(),
            SearchProjectionCleanupOptions::default(),
        )
        .unwrap();
    assert!(!oldest_path.exists());
    assert_eq!(report.graph_generation_reclaimed_bytes, oldest_bytes);
    assert!(report.reclaimed_bytes() >= oldest_bytes);
    assert_eq!(
        report.disk_capacity.unwrap().state,
        DiskCapacityState::Stopped
    );

    let after = handle.reclaimable_storage_inventory().unwrap();
    assert_eq!(after.estimated_reclaimable_bytes(), 0);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-support")]
#[test]
fn at_checkpoint_pending_search_batch_refused_on_stopped_volume_preserves_delta_and_retries() {
    use crate::{
        DiskCapacityErrorKind, DiskCapacityRecovery, IncrementalSearchMaintenanceOptions,
        SearchCandidateRequest, SearchProjectionBatchPublishOptions, SearchProjectionDurability,
    };

    let root = unique_embedded_store_test_dir("disk_capacity_at_checkpoint_batch");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    bootstrap_search_index(&search_path);

    let maintenance = IncrementalSearchMaintenanceOptions {
        projection_durability: SearchProjectionDurability::AtCheckpoint,
        ..Default::default()
    }
    .with_batch_publish(SearchProjectionBatchPublishOptions::default());
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(maintenance)
    .with_disk_capacity_policy(DiskCapacityPolicy::new(1, 2, 3, None).unwrap());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    let gen0 = handle.search_projection_generation().unwrap().unwrap();

    handle
        .set_disk_capacity_sample_override(Some(Some((5_000_000, 100_000_000))))
        .unwrap();
    // Buffer a delta into the AtCheckpoint in-memory overlay (does not flush yet).
    handle
        .apply_search_projection_delta_and_checkpoint(memory_delta(40))
        .unwrap();
    assert_eq!(
        handle.search_projection_generation().unwrap().unwrap(),
        gen0
    );
    assert!(handle.pending_search_overlay_bytes().unwrap().is_some());
    let hits = handle
        .search_candidates(&SearchCandidateRequest::text(
            "reclaimable body content 40",
            5,
        ))
        .unwrap()
        .into_bounded();
    assert!(
        hits.result.hits.iter().any(|hit| hit.id == "memory:mem-40"),
        "buffered AtCheckpoint delta should be searchable before flush"
    );

    // Stop ONLY the projection destination volume while keeping the graph source Healthy.
    handle
        .set_destination_capacity_sample_override(Some(Some((500_000, 100_000_000))))
        .unwrap();
    // Direct EmbeddedStore AtCheckpoint buffering stays in-memory and succeeds even while Stopped.
    handle
        .write_store()
        .unwrap()
        .apply_search_projection_delta_and_checkpoint(memory_delta(41))
        .unwrap();
    assert_eq!(
        handle.search_projection_generation().unwrap().unwrap(),
        gen0
    );
    let err = handle.flush_search_projection().unwrap_err();
    assert!(
        matches!(
            &err,
            HawDBError::DiskCapacity(error)
                if error.kind == DiskCapacityErrorKind::Admission
                    && error.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
                    && error.operation == "search_projection_write"
        ),
        "expected DiskCapacity refusal on AtCheckpoint flush, got: {err:?}"
    );
    assert_eq!(
        handle.disk_capacity_snapshot().unwrap().unwrap().state,
        DiskCapacityState::Healthy,
        "stopped search destination must not transition the source WAL monitor"
    );
    assert_eq!(
        handle.search_projection_generation().unwrap().unwrap(),
        gen0
    );
    assert!(
        handle.pending_search_overlay_bytes().unwrap().is_some(),
        "refused flush must retain pending AtCheckpoint overlay"
    );
    for (query, expected_id) in [
        ("reclaimable body content 40", "memory:mem-40"),
        ("reclaimable body content 41", "memory:mem-41"),
    ] {
        let still_buffered = handle
            .search_candidates(&SearchCandidateRequest::text(query, 5))
            .unwrap()
            .into_bounded();
        assert!(
            still_buffered
                .result
                .hits
                .iter()
                .any(|hit| hit.id == expected_id),
            "refused flush must keep buffered AtCheckpoint delta {expected_id} searchable"
        );
    }

    // Once the destination volume recovers, retrying flush publishes both preserved deltas.
    handle
        .set_destination_capacity_sample_override(Some(Some((5_000_000, 100_000_000))))
        .unwrap();
    let flushed = handle
        .flush_search_projection()
        .unwrap()
        .expect("pending AtCheckpoint batch should flush on retry");
    assert_eq!(flushed.upserted_documents, 2);
    assert!(handle.search_projection_generation().unwrap().unwrap() > gen0);
    assert!(handle.pending_search_overlay_bytes().unwrap().is_none());
    let persisted = handle
        .search_projection_documents(
            &["memory:mem-40".to_string(), "memory:mem-41".to_string()],
            4,
        )
        .unwrap();
    assert_eq!(persisted.len(), 2);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-support")]
#[test]
fn destination_volume_admission_is_independent_of_source_wal_monitor() {
    use crate::{
        DiskCapacityErrorKind, GraphOnlySearchProjectionRebuild, SearchProjectionConsumerId,
        SearchProjectionConsumerOptions, SearchProjectionRebuildOptions,
    };
    use hawdb_core::RuntimeTaskContext;
    use std::num::NonZeroU64;

    let root = unique_embedded_store_test_dir("disk_capacity_dest_independent");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    let rebuild_stopped = root.join("rebuild_stopped");
    let rebuild_healthy = root.join("rebuild_healthy");
    let consumer_stopped = root.join("consumer_stopped");
    let consumer_healthy = root.join("consumer_healthy");
    bootstrap_search_index(&search_path);

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(Default::default())
    .with_disk_capacity_policy(DiskCapacityPolicy::new(1, 2, 3, None).unwrap());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    let observer = Arc::new(RecordingDiskCapacityObserver::default());
    handle
        .set_disk_capacity_observer(Some(observer.clone()))
        .unwrap();

    // Healthy source + Stopped destination -> destination writes are refused and source stays Healthy.
    handle
        .set_disk_capacity_sample_override(Some(Some((5_000_000, 100_000_000))))
        .unwrap();
    assert_eq!(
        handle.disk_capacity_snapshot().unwrap().unwrap().state,
        DiskCapacityState::Healthy
    );
    handle
        .set_destination_capacity_sample_override(Some(Some((500_000, 100_000_000))))
        .unwrap();
    let err = handle
        .rebuild_out_of_core_search_projection(
            &rebuild_stopped,
            SearchProjectionRebuildOptions::default(),
            &mut GraphOnlySearchProjectionRebuild,
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    assert!(matches!(
        &err,
        HawDBError::DiskCapacity(error)
            if error.kind == DiskCapacityErrorKind::Admission
                && error.operation == "search_projection_rebuild"
    ));
    assert!(!rebuild_stopped.exists());
    {
        let mut store = handle.write_store().unwrap();
        let err = store
            .graph_mut()
            .database_mut()
            .create_search_projection_consumer(
                SearchProjectionConsumerId::new("stopped-dest-consumer").unwrap(),
                &consumer_stopped,
                SearchProjectionConsumerOptions::new(NonZeroU64::new(16).unwrap()),
                |_tx, _index| Ok(()),
            )
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("search_projection_consumer_create"));
        assert!(!consumer_stopped.exists());
    }
    assert_eq!(
        observer.states(),
        vec![(DiskCapacityState::Unknown, DiskCapacityState::Healthy)]
    );

    // Stopped source + Healthy destination -> rebuild & consumer succeed without clearing source Stopped.
    handle
        .set_disk_capacity_sample_override(Some(Some((500_000, 100_000_000))))
        .unwrap();
    assert_eq!(
        handle.disk_capacity_snapshot().unwrap().unwrap().state,
        DiskCapacityState::Stopped
    );
    handle
        .set_destination_capacity_sample_override(Some(Some((5_000_000, 100_000_000))))
        .unwrap();
    handle
        .rebuild_out_of_core_search_projection(
            &rebuild_healthy,
            SearchProjectionRebuildOptions::default(),
            &mut GraphOnlySearchProjectionRebuild,
            RuntimeTaskContext::default(),
        )
        .unwrap();
    assert!(rebuild_healthy.exists());
    {
        let mut store = handle.write_store().unwrap();
        let _consumer = store
            .graph_mut()
            .database_mut()
            .create_search_projection_consumer(
                SearchProjectionConsumerId::new("healthy-dest-consumer").unwrap(),
                &consumer_healthy,
                SearchProjectionConsumerOptions::new(NonZeroU64::new(16).unwrap()),
                |_tx, _index| Ok(()),
            )
            .unwrap();
        assert!(consumer_healthy.exists());
    }
    assert_eq!(
        handle.disk_capacity_snapshot().unwrap().unwrap().state,
        DiskCapacityState::Stopped
    );
    assert_eq!(
        observer.states(),
        vec![
            (DiskCapacityState::Unknown, DiskCapacityState::Healthy),
            (DiskCapacityState::Healthy, DiskCapacityState::Stopped),
        ]
    );
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-support")]
#[test]
fn registered_consumer_successor_refuses_stopped_destination_without_new_birth() {
    use crate::{
        SearchProjectionConsumerId, SearchProjectionConsumerOptions,
        SearchProjectionRelationalDelta,
    };
    use std::num::NonZeroU64;

    fn sorted_entries(dir: &std::path::Path) -> Vec<std::ffi::OsString> {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    }

    let root = unique_embedded_store_test_dir("disk_capacity_consumer_successor_dest");
    let graph_path = root.join("graph");
    let consumers_dir = root.join("consumers");
    let consumer_path = consumers_dir.join("host");
    std::fs::create_dir_all(&consumers_dir).unwrap();

    let options = EmbeddedStoreOpenOptions::graph_only(&graph_path, GraphMode::WritableCutover)
        .with_disk_capacity_policy(DiskCapacityPolicy::new(1, 2, 3, None).unwrap());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    handle
        .set_disk_capacity_sample_override(Some(Some((5_000_000, 100_000_000))))
        .unwrap();
    handle
        .set_destination_capacity_sample_override(Some(Some((5_000_000, 100_000_000))))
        .unwrap();

    handle
        .query_with_report("CREATE (:Memory {id: 'm1'})")
        .unwrap();
    let mut consumer = {
        let mut store = handle.write_store().unwrap();
        let db = store.graph_mut().database_mut();
        db.create_search_projection_consumer(
            SearchProjectionConsumerId::new("successor-dest-consumer").unwrap(),
            &consumer_path,
            SearchProjectionConsumerOptions::new(NonZeroU64::new(16).unwrap()),
            |_tx, _index| Ok(()),
        )
        .unwrap()
    };
    handle
        .query_with_report("CREATE (:Memory {id: 'm2'})")
        .unwrap();

    let receipt_before = consumer.projection().receipt();
    let entries_before = sorted_entries(&consumers_dir);

    // Stop only the consumer destination volume while keeping the graph volume Healthy.
    handle
        .set_destination_capacity_sample_override(Some(Some((500_000, 100_000_000))))
        .unwrap();
    {
        let mut store = handle.write_store().unwrap();
        let db = store.graph_mut().database_mut();
        let err = db
            .catch_up_search_projection_consumer(&mut consumer, 32, 32, 8, |_tx, _batch| {
                Ok(SearchProjectionRelationalDelta::default())
            })
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("search_projection_consumer_publish"),
            "expected disk capacity refusal on consumer successor publish, got: {err:?}"
        );
        assert_eq!(
            db.disk_capacity_snapshot().unwrap().unwrap().state,
            DiskCapacityState::Healthy
        );
    }
    assert_eq!(consumer.projection().receipt(), receipt_before);
    assert_eq!(sorted_entries(&consumers_dir), entries_before);

    // Recover destination volume and retry; catch-up publishes cleanly.
    handle
        .set_destination_capacity_sample_override(Some(Some((5_000_000, 100_000_000))))
        .unwrap();
    {
        let mut store = handle.write_store().unwrap();
        let report = store
            .graph_mut()
            .database_mut()
            .catch_up_search_projection_consumer(&mut consumer, 32, 32, 8, |_tx, _batch| {
                Ok(SearchProjectionRelationalDelta::default())
            })
            .unwrap();
        assert!(report.catch_up.complete);
        assert_ne!(consumer.projection().receipt(), receipt_before);
    }

    drop(consumer);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn disabled_disk_capacity_policy_skips_lazy_estimate_and_probe() {
    let root = unique_embedded_store_test_dir("disk_capacity_disabled_fast_path");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    bootstrap_search_index(&search_path);

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(Default::default());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    let store = handle.read_store().unwrap();
    assert_eq!(store.disk_capacity_policy(), None);

    let estimated = std::cell::Cell::new(0usize);
    store
        .ensure_out_of_core_search_projection_write_capacity("search_projection_write", || {
            estimated.set(estimated.get() + 1);
            1024
        })
        .unwrap();
    store
        .ensure_resident_search_projection_write_capacity("search_projection_write", || {
            estimated.set(estimated.get() + 1);
            1024
        })
        .unwrap();
    assert_eq!(
        estimated.get(),
        0,
        "disabled policy must not invoke delta byte estimator"
    );
    assert!(store.out_of_core_search_projection_is_healthy());
    assert_eq!(
        store
            .graph
            .database()
            .disk_capacity_snapshot_for_destination(&root.join("missing/nested/dir"), 0)
            .unwrap(),
        None
    );

    drop(store);
    handle
        .set_disk_capacity_policy(Some(DiskCapacityPolicy::new(1, 2, 3, Some(1024)).unwrap()))
        .unwrap();
    let store = handle.read_store().unwrap();
    let _ = store.ensure_out_of_core_search_projection_write_capacity(
        "search_projection_write",
        || {
            estimated.set(estimated.get() + 1);
            1024
        },
    );
    assert_eq!(
        estimated.get(),
        1,
        "enabled policy must invoke delta byte estimator once"
    );
    drop(store);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn reopen_reclaim_storage_space_preserves_previous_carried_graph_and_adjacency_until_aged_out() {
    let root = unique_embedded_store_test_dir("disk_capacity_reopen_reclaim_carried_graph");
    let graph_path = root.join("graph");
    let open_explicit = |path: &std::path::Path| {
        let mut options = EmbeddedStoreOpenOptions::graph_only(path, GraphMode::WritableCutover);
        options.database_config = Some(crate::DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(24 * 60 * 60),
            ..crate::DatabaseConfig::default()
        });
        let options =
            options.with_disk_capacity_policy(DiskCapacityPolicy::new(1, 2, 3, None).unwrap());
        EmbeddedStoreHandle::open_with_options(options).unwrap().0
    };

    let handle = open_explicit(&graph_path);
    let hawdb_storage::branch_project::ProjectManifest::Branch(selector) =
        hawdb_storage::branch_project::inspect_project_manifest(&graph_path).unwrap()
    else {
        panic!("expected a branch project");
    };
    let branch_dir = graph_path
        .join("branches")
        .join(selector.main_branch_id().as_uuid().to_string());
    let data_dir = branch_dir.join("data");

    let load_manifest = || {
        let head =
            hawdb_storage::branch_head::read_branch_head(&branch_dir.join("branch.head")).unwrap();
        let objects = hawdb_storage::immutable_object::ImmutableObjectStore::open(
            graph_path.join("branches").join("objects"),
        )
        .unwrap();
        let sealed = hawdb_storage::sealed_root::SealedRoot::decode(
            &objects.read(head.sealed_root).unwrap(),
        )
        .unwrap();
        hawdb_storage::durable_manifest::DurableManifest::load(
            &objects.object_path(sealed.durable_manifest),
        )
        .unwrap()
    };

    // Gen A_adj: nodes + relationship -> fresh graph bundle and adjacency.
    handle
        .query_with_report(
            "CREATE (a:Note {id: 'n1', v: 0})-[:LINK {w: 0}]->(b:Note {id: 'n2', v: 0})",
        )
        .unwrap();
    handle.checkpoint().unwrap();
    let manifest_a_adj = load_manifest();
    let adj_gen = manifest_a_adj
        .canonical_adjacency_generation_artifacts
        .unwrap()
        .generation;
    let adj_files = std::fs::read_dir(&data_dir)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.ok()?.file_name().into_string().ok()?;
            (hawdb_storage::artifact_files::parse_adjacency_generation_file(&name) == Some(adj_gen))
                .then_some(name)
        })
        .collect::<Vec<_>>();
    assert!(!adj_files.is_empty());

    // Gen A_graph: node-only property update -> fresh graph bundle while
    // independently carrying `adj_gen`.
    handle
        .query_with_report("MATCH (n:Note {id: 'n1'}) SET n.v = 1")
        .unwrap();
    handle.checkpoint().unwrap();
    let manifest_a_graph = load_manifest();
    let graph_gen = manifest_a_graph.graph_generation().unwrap();
    assert!(graph_gen > adj_gen);
    assert_eq!(
        manifest_a_graph
            .canonical_adjacency_generation_artifacts
            .unwrap()
            .generation,
        adj_gen
    );
    let graph_non_adj_files = std::fs::read_dir(&data_dir)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.ok()?.file_name().into_string().ok()?;
            (hawdb_storage::artifact_files::parse_adjacency_generation_file(&name).is_none()
                && hawdb_storage::artifact_files::parse_graph_generation_file(&name)
                    == Some(graph_gen))
            .then_some(name)
        })
        .collect::<Vec<_>>();
    assert!(!graph_non_adj_files.is_empty());

    // Gen B: relational-only checkpoint carrying `graph_gen` and `adj_gen`.
    handle
        .write_store()
        .unwrap()
        .graph_mut()
        .database_mut()
        .query_sql("CREATE TABLE carry_guard (id BIGINT PRIMARY KEY)")
        .unwrap();
    handle.checkpoint().unwrap();
    let manifest_b = load_manifest();
    let gen_b = manifest_b.checkpoint_epoch;
    assert!(gen_b > graph_gen);
    assert_eq!(manifest_b.graph_generation(), Some(graph_gen));
    assert_eq!(
        manifest_b
            .canonical_adjacency_generation_artifacts
            .unwrap()
            .generation,
        adj_gen
    );
    let checkpoint_b = data_dir.join(format!("checkpoint.{gen_b}.hawdb"));

    // Gen C: add a new relationship so both graph bundle and adjacency advance past B.
    handle
        .query_with_report(
            "MATCH (a:Note {id: 'n2'}), (b:Note {id: 'n1'}) CREATE (a)-[:LINK {w: 1}]->(b)",
        )
        .unwrap();
    handle.checkpoint().unwrap();
    let manifest_c = load_manifest();
    assert!(manifest_c.checkpoint_epoch > gen_b);
    assert!(manifest_c.graph_generation().unwrap() > gen_b);
    assert!(
        manifest_c
            .canonical_adjacency_generation_artifacts
            .unwrap()
            .generation
            > gen_b
    );
    assert!(checkpoint_b.exists());
    for name in &graph_non_adj_files {
        assert!(data_dir.join(name).exists());
    }
    for name in &adj_files {
        assert!(data_dir.join(name).exists());
    }
    drop(handle);

    // Reopen at C and call reclaim_storage_space before any further checkpoint.
    let reopened = open_explicit(&graph_path);
    let _report = reopened
        .reclaim_storage_space(
            BranchReclamationLimits::default(),
            SearchProjectionCleanupOptions::default(),
        )
        .unwrap();
    assert!(
        checkpoint_b.exists(),
        "rollback checkpoint B must survive reopen reclaim_storage_space"
    );
    for name in &graph_non_adj_files {
        assert!(
            data_dir.join(name).exists(),
            "carried graph file {name} for previous checkpoint B must survive reopen reclaim_storage_space"
        );
    }
    for name in &adj_files {
        assert!(
            data_dir.join(name).exists(),
            "independently carried adjacency file {name} for previous checkpoint B must survive reopen reclaim_storage_space"
        );
    }

    // Publish D so B ages out; B's checkpoint and carried files are now reclaimed.
    reopened
        .write_store()
        .unwrap()
        .graph_mut()
        .database_mut()
        .query_sql("INSERT INTO carry_guard VALUES (1)")
        .unwrap();
    reopened.checkpoint().unwrap();
    assert!(!checkpoint_b.exists());
    for name in &graph_non_adj_files {
        assert!(
            !data_dir.join(name).exists(),
            "carried graph file {name} should be reclaimed once B ages out"
        );
    }
    for name in &adj_files {
        assert!(
            !data_dir.join(name).exists(),
            "independently carried adjacency file {name} should be reclaimed once B ages out"
        );
    }

    drop(reopened);
    std::fs::remove_dir_all(root).unwrap();
}

fn collect_recovery_delta_files(
    dir: &std::path::Path,
    marker: Option<&[u8]>,
) -> (Vec<std::path::PathBuf>, Vec<std::path::PathBuf>, usize) {
    fn visit(
        dir: &std::path::Path,
        marker: Option<&[u8]>,
        row_deltas: &mut Vec<std::path::PathBuf>,
        index_deltas: &mut Vec<std::path::PathBuf>,
        marker_hits: &mut usize,
    ) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(&path, marker, row_deltas, index_deltas, marker_hits);
                continue;
            }
            let name = path.file_name().unwrap().to_string_lossy();
            if name.starts_with("relational-row-delta-") && name.ends_with(".hawdb") {
                row_deltas.push(path.clone());
            } else if name.starts_with("relational-index-recovery-") && name.ends_with(".hawdb") {
                index_deltas.push(path.clone());
            }
            if let Some(marker) = marker {
                let bytes = std::fs::read(&path).unwrap();
                if bytes.windows(marker.len()).any(|part| part == marker) {
                    *marker_hits += 1;
                }
            }
        }
    }
    let mut row_deltas = Vec::new();
    let mut index_deltas = Vec::new();
    let mut marker_hits = 0;
    visit(
        dir,
        marker,
        &mut row_deltas,
        &mut index_deltas,
        &mut marker_hits,
    );
    (row_deltas, index_deltas, marker_hits)
}

#[test]
fn folded_relational_row_delta_runs_reclaimed_with_and_without_pre_close_checkpoint() {
    const WORD: &str = "zanzibarquokka";

    for checkpoint_before_close in [true, false] {
        let root = unique_embedded_store_test_dir(&format!(
            "folded_row_delta_reclaim_{checkpoint_before_close}"
        ));
        let config = || crate::DatabaseConfig {
            checkpoint_generation_retention: crate::CheckpointGenerationRetention::CurrentOnly,
            automatic_checkpoint_max_age: Duration::from_secs(24 * 60 * 60),
            ..crate::DatabaseConfig::default()
        };

        let mut db = crate::Database::open_with_config(&root, config()).unwrap();
        db.query_sql("CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        db.query_sql("CREATE INDEX idx_notes_body ON notes (body)")
            .unwrap();
        db.checkpoint().unwrap();

        for cycle in 0..5 {
            for row in 0..200 {
                let body = format!("{WORD} {row} {}", "x".repeat(256));
                db.query_sql_with_params(
                    "INSERT INTO notes (id, body) VALUES ($1, $2)",
                    &[
                        crate::Value::Int(cycle * 200 + row),
                        crate::Value::String(body),
                    ],
                )
                .unwrap();
            }
            if checkpoint_before_close {
                db.checkpoint().unwrap();
            }
            drop(db);
            db = crate::Database::open_with_config(&root, config()).unwrap();
            db.checkpoint().unwrap();

            let (row_deltas, index_deltas, _) = collect_recovery_delta_files(&root, None);
            assert!(
                row_deltas.is_empty(),
                "checkpoint_before_close={checkpoint_before_close} cycle {}: stale row deltas remained: {row_deltas:?}",
                cycle + 1
            );
            assert!(
                index_deltas.is_empty(),
                "checkpoint_before_close={checkpoint_before_close} cycle {}: stale index recovery deltas remained: {index_deltas:?}",
                cycle + 1
            );
        }

        db.query_sql("DELETE FROM notes WHERE id >= 0").unwrap();
        db.checkpoint().unwrap();
        let mut compaction = crate::RelationalRowPageCompactionConfig::default();
        compaction.rewrite.max_live_ratio_percent = 100;
        db.compact_relational_row_pages(compaction).unwrap();
        drop(db);

        let options = EmbeddedStoreOpenOptions::graph_only(&root, GraphMode::WritableCutover)
            .with_database_config(config());
        let (store, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
        store.checkpoint().unwrap();
        store
            .reclaim_storage_space(
                BranchReclamationLimits::default(),
                SearchProjectionCleanupOptions::default(),
            )
            .unwrap();
        let (row_deltas, index_deltas, marker_hits) =
            collect_recovery_delta_files(&root, Some(WORD.as_bytes()));
        assert!(
            row_deltas.is_empty(),
            "checkpoint_before_close={checkpoint_before_close}: row deltas survived reclaim: {row_deltas:?}"
        );
        assert!(
            index_deltas.is_empty(),
            "checkpoint_before_close={checkpoint_before_close}: index recovery deltas survived reclaim: {index_deltas:?}"
        );
        assert_eq!(
            marker_hits, 0,
            "checkpoint_before_close={checkpoint_before_close}: deleted row payload survived on disk"
        );
        drop(store);

        let mut db = crate::Database::open_with_config(&root, config()).unwrap();
        let result = db.query_sql("SELECT COUNT(*) FROM notes").unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values().cloned().collect::<Vec<_>>(),
            vec![crate::Value::Int(0)]
        );
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn folded_relational_row_delta_runs_respect_previous_retention_and_live_delta() {
    let root = unique_embedded_store_test_dir("row_delta_retention_and_live");
    let default_config = || crate::DatabaseConfig {
        checkpoint_generation_retention: crate::CheckpointGenerationRetention::CurrentAndPrevious,
        automatic_checkpoint_max_age: Duration::from_secs(24 * 60 * 60),
        ..crate::DatabaseConfig::default()
    };

    let mut db = crate::Database::open_with_config(&root, default_config()).unwrap();
    db.query_sql("CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    db.checkpoint().unwrap();
    for row in 0..50 {
        db.query_sql_with_params(
            "INSERT INTO notes (id, body) VALUES ($1, $2)",
            &[
                crate::Value::Int(row),
                crate::Value::String(format!("row-{row}-{}", "a".repeat(128))),
            ],
        )
        .unwrap();
    }
    drop(db);

    // Reopen without checkpointing: the recovered delta belongs to the current
    // base generation and must survive zero-WAL reclamation.
    let (store, _) = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::graph_only(&root, GraphMode::WritableCutover)
            .with_database_config(default_config()),
    )
    .unwrap();
    let (live_deltas, _, _) = collect_recovery_delta_files(&root, None);
    assert!(
        !live_deltas.is_empty(),
        "expected WAL recovery on reopen to create relational row delta files"
    );
    store
        .reclaim_storage_space(
            BranchReclamationLimits::default(),
            SearchProjectionCleanupOptions::default(),
        )
        .unwrap();
    let (after_reclaim_live_deltas, _, _) = collect_recovery_delta_files(&root, None);
    assert_eq!(
        after_reclaim_live_deltas, live_deltas,
        "live uncheckpointed delta on the current generation must not be reclaimed"
    );
    drop(store);

    // Reopen again on the same base generation before checkpointing, then
    // checkpoint once past it. Under default CurrentAndPrevious retention,
    // every recovery delta bound to the previous base generation stays alive.
    let mut db = crate::Database::open_with_config(&root, default_config()).unwrap();
    let gen_prev_deltas = collect_recovery_delta_files(&root, None).0;
    assert!(gen_prev_deltas.len() >= live_deltas.len());
    for path in &live_deltas {
        assert!(gen_prev_deltas.contains(path));
    }
    db.checkpoint().unwrap();
    let after_next_checkpoint = collect_recovery_delta_files(&root, None).0;
    for path in &gen_prev_deltas {
        assert!(
            after_next_checkpoint.contains(path),
            "CurrentAndPrevious must retain previous checkpoint's row delta file {path:?}"
        );
    }
    let prev_base = hawdb_storage::artifact_files::parse_relational_row_delta_generation_file(
        gen_prev_deltas[0].file_name().unwrap().to_str().unwrap(),
    )
    .unwrap();
    for path in &after_next_checkpoint {
        assert_eq!(
            hawdb_storage::artifact_files::parse_relational_row_delta_generation_file(
                path.file_name().unwrap().to_str().unwrap(),
            ),
            Some(prev_base),
            "unexpected delta base generation retained: {path:?}"
        );
    }

    // Advance one more checkpoint so gen1 ages out of CurrentAndPrevious.
    for row in 50..100 {
        db.query_sql_with_params(
            "INSERT INTO notes (id, body) VALUES ($1, $2)",
            &[
                crate::Value::Int(row),
                crate::Value::String(format!("row-{row}-{}", "b".repeat(128))),
            ],
        )
        .unwrap();
    }
    db.checkpoint().unwrap();
    let after_gen3 = collect_recovery_delta_files(&root, None).0;
    assert!(
        after_gen3.is_empty(),
        "gen1 row delta files must be reclaimed once aged out of CurrentAndPrevious: {after_gen3:?}"
    );

    let count = db.query_sql("SELECT COUNT(*) FROM notes").unwrap();
    assert_eq!(count.rows.len(), 1);
    assert_eq!(
        count.rows[0].values().cloned().collect::<Vec<_>>(),
        vec![crate::Value::Int(100)]
    );
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
