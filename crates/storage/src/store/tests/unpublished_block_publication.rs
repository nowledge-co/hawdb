// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::background::{CheckpointOperationError, CheckpointWorkContext};
use crate::immutable_object::{ObjectKind, ObjectReference};
use hawdb_core::{
    RuntimeCancellationToken, RuntimeIoWaveController, RuntimeIoWaveError, RuntimeIoWavePermit,
    RuntimeTaskContext,
};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug)]
struct PauseAfterPublication {
    objects: PathBuf,
    kind: ObjectKind,
    baseline: BTreeSet<ObjectReference>,
    cancellation: RuntimeCancellationToken,
    hit: AtomicBool,
}

impl RuntimeIoWaveController for PauseAfterPublication {
    fn acquire(
        &self,
        slots: NonZeroUsize,
        task: &RuntimeTaskContext,
    ) -> std::result::Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
        assert_eq!(slots.get(), 1);
        task.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
        let objects = ImmutableObjectStore::open(&self.objects).unwrap();
        let reached = objects
            .inventory(1000, 1 << 30)
            .unwrap()
            .objects
            .into_iter()
            .any(|reference| {
                if reference.kind != self.kind || self.baseline.contains(&reference) {
                    return false;
                }
                if self.kind == ObjectKind::CheckpointBlockManifest {
                    // Wait for the completed publication barrier, not merely the
                    // first visible hard link to its synced staging inode.
                    let file = crate::file_io::File::open(objects.object_path(reference)).unwrap();
                    return file
                        .with_native(|native| {
                            Ok(crate::immutable_object::skip_published_rehash(
                                reference, native,
                            ))
                        })
                        .unwrap();
                }
                // Block-byte publication finishes synchronously before this next
                // wave can be requested by its retained preparation.
                true
            });
        if reached {
            self.hit.store(true, Ordering::SeqCst);
            self.cancellation.cancel();
            return Err(RuntimeIoWaveError::Stopped(task.checkpoint().unwrap_err()));
        }
        Ok(Box::new(()))
    }

    fn try_acquire(
        &self,
        slots: NonZeroUsize,
        task: &RuntimeTaskContext,
    ) -> std::result::Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
        self.acquire(slots, task).map(Some)
    }
}

fn inventory(objects: &Path) -> BTreeSet<ObjectReference> {
    ImmutableObjectStore::open(objects)
        .unwrap()
        .inventory(1000, 1 << 30)
        .unwrap()
        .objects
        .into_iter()
        .collect()
}

#[test]
fn foreign_reclamation_preserves_block_preparation_before_candidate_pin() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        for point in [
            ObjectKind::CheckpointBlock,
            ObjectKind::CheckpointBlockManifest,
        ] {
            for abandon in [false, true] {
                let fixture = BranchFixture::new();
                let mut source = fixture
                    .try_admit(
                        fixture.main,
                        durability,
                        WalReplayConfig {
                            checkpoint_block_mode: crate::config::CheckpointBlockMode::Block,
                            ..Default::default()
                        },
                    )
                    .unwrap();
                write_schema_and_graph(&mut source);
                {
                    let (store, catalog) = source.store_and_catalog_mut();
                    store.checkpoint(catalog).unwrap();
                }
                let child = branch_id(2);
                fixture.fork(&source, child, "collector");
                let mut collector = fixture.admit(child, durability);
                write_row(&mut source, "pending-canonical-generation");
                {
                    let (store, catalog) = source.store_and_catalog_mut();
                    store
                        .create_node(
                            catalog,
                            "Marker",
                            BTreeMap::from([(
                                "body".into(),
                                Value::String("unselected data block".into()),
                            )]),
                        )
                        .unwrap();
                }
                let expected_nodes: BTreeMap<_, _> = source
                    .store()
                    .node_records_owned()
                    .map(|node| {
                        let node = node.unwrap();
                        (node.id, node)
                    })
                    .collect();
                let expected_rows = source.store().relational_state().row_count("messages");
                let source_epoch = source.store().commit_epoch();
                let old_head = *source.head();
                let baseline = inventory(&fixture.objects);
                let observer = Arc::new(PauseAfterPublication {
                    objects: fixture.objects.clone(),
                    kind: point,
                    baseline: baseline.clone(),
                    cancellation: RuntimeCancellationToken::default(),
                    hit: AtomicBool::new(false),
                });
                let work = CheckpointWorkContext::new(
                    RuntimeTaskContext::without_deadline(observer.cancellation.clone())
                        .with_io_wave_controller(observer.clone()),
                );
                let mut frame = source
                    .store()
                    .begin_checkpoint_preparation(source.catalog())
                    .unwrap()
                    .unwrap();
                let result =
                    work.classify(|scoped| frame.prepare_candidate_with_work_context(scoped));
                assert!(
                    matches!(result, Err(CheckpointOperationError::Work(_))),
                    "must retain a work-refused frame at {point:?}"
                );
                assert!(
                    observer.hit.load(Ordering::SeqCst),
                    "publication boundary was not reached: {point:?}"
                );
                let paused = inventory(&fixture.objects);
                let new_objects: Vec<_> = paused.difference(&baseline).copied().collect();
                assert!(new_objects.iter().any(|reference| reference.kind == point));
                assert!(
                    new_objects
                        .iter()
                        .all(|reference| reference.kind != ObjectKind::SealedRoot),
                    "the pause must precede candidate root publication/pinning"
                );
                let report = collector
                    .store_mut()
                    .reclaim_branch_storage(Default::default())
                    .unwrap();
                assert!(
                    report.deferred_for_active_leases,
                    "unpublished dependencies were exposed to foreign GC: {point:?}"
                );
                assert_eq!(
                    branch_head::read_branch_head(&fixture.head_path(fixture.main)).unwrap(),
                    old_head
                );
                let objects = ImmutableObjectStore::open(&fixture.objects).unwrap();
                for reference in &new_objects {
                    objects.verify_stored(*reference).unwrap();
                }
                drop(objects);
                if abandon {
                    drop(frame);
                    let report = collector
                        .store_mut()
                        .reclaim_branch_storage(Default::default())
                        .unwrap();
                    assert!(
                        !report.deferred_for_active_leases,
                        "abandonment retained unpublished custody"
                    );
                } else {
                    let mut candidate = frame
                        .prepare_candidate_with_work_context(&CheckpointWorkContext::default())
                        .unwrap()
                        .unwrap();
                    drop(frame);
                    let candidate_root = candidate.prepared_branch_root_for_test().unwrap();
                    let report = collector
                        .store_mut()
                        .reclaim_branch_storage(Default::default())
                        .unwrap();
                    assert!(
                        !report.deferred_for_active_leases,
                        "a complete exact pin must replace unpublished custody"
                    );
                    assert_eq!(
                        branch_head::read_branch_head(&fixture.head_path(fixture.main)).unwrap(),
                        old_head
                    );
                    let pins = crate::read_view::PhysicalGenerationPins::from_views([source
                        .store()
                        .published_read_view()]);
                    let (store, catalog) = source.store_and_catalog_mut();
                    *catalog = store
                        .publish_checkpoint_candidate(&mut candidate, Some(source_epoch), &pins)
                        .unwrap();
                    assert_eq!(source.head().sealed_root, candidate_root);
                    drop(candidate);
                }
                drop(collector);
                drop(source);
                let reopened = fixture.try_admit(fixture.main, durability, WalReplayConfig::default())
                    .unwrap_or_else(|error| panic!("durability={durability:?} point={point:?} abandon={abandon}: {error:?}"));
                let actual_nodes: BTreeMap<_, _> = reopened
                    .store()
                    .node_records_owned()
                    .map(|node| {
                        let node = node.unwrap();
                        (node.id, node)
                    })
                    .collect();
                assert_eq!(
                    actual_nodes, expected_nodes,
                    "durability={durability:?} point={point:?} abandon={abandon}"
                );
                assert_eq!(
                    reopened.store().relational_state().row_count("messages"),
                    expected_rows
                );
                drop(reopened);
                let catalog = branch_catalog::read_catalog(&fixture.catalog_path).unwrap();
                let revision = catalog
                    .branches
                    .iter()
                    .find(|record| record.id == fixture.main)
                    .unwrap()
                    .metadata_revision;
                let read_only =
                    GraphStore::admit_read_only_branch_from_head(BranchAdmissionRequest {
                        catalog_path: &fixture.catalog_path,
                        branch_id: fixture.main,
                        expected_metadata_revision: revision,
                        head_path: &fixture.head_path(fixture.main),
                        immutable_store_root: &fixture.objects,
                        durability,
                        replay_config: WalReplayConfig {
                            recovery_mode: RecoveryMode::Strict,
                            ..Default::default()
                        },
                    })
                    .unwrap();
                let read_only_nodes: BTreeMap<_, _> = read_only
                    .store()
                    .node_records_owned()
                    .map(|node| {
                        let node = node.unwrap();
                        (node.id, node)
                    })
                    .collect();
                assert_eq!(read_only_nodes, expected_nodes);
                assert_eq!(
                    read_only.store().relational_state().row_count("messages"),
                    expected_rows
                );
            }
        }
    }
}
