// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::background::CheckpointWorkProbe;
use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};
use std::sync::atomic::Ordering;
use std::sync::Arc;

fn local() -> LocalQosScheduler {
    LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..Default::default()
    })
}

fn publish_all(
    publication: &mut ObjectPublication,
    store: &mut ImmutableObjectStore,
    work: &CheckpointWorkContext,
) -> Result<(ObjectReference, PublishOutcome), ImmutableObjectError> {
    loop {
        if let Some(output) = publication.advance(store, work)? {
            return Ok(output);
        }
    }
}

#[test]
fn retained_publication_resumes_io_cuts_and_preserves_live_staging() {
    let payload = vec![0x73; STREAM_BUFFER_BYTES * 3 + 17];
    let root = std::env::temp_dir().join(format!(
        "hawdb-retained-publish-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let fresh = CheckpointWorkContext::default();
    let mut baseline =
        ObjectPublication::new(ObjectKind::CheckpointArtifact, 1, payload.clone()).unwrap();
    let baseline_probe = Arc::new(CheckpointWorkProbe::default());
    let scheduler = local();
    let expected = publish_all(
        &mut baseline,
        &mut store,
        &baseline_probe.context(scheduler.clone()),
    )
    .unwrap();
    baseline_probe.assert_released(&scheduler);
    assert_eq!(expected.1, PublishOutcome::Published);
    let waves = baseline_probe.io_waves.load(Ordering::SeqCst);
    assert!(waves > 4);
    for reuse in [false, true] {
        for cut in 1..=waves {
            let mut store =
                ImmutableObjectStore::open(root.join(format!("case-{reuse}-{cut}"))).unwrap();
            if reuse {
                store.publish(expected.0, &payload).unwrap();
            }
            // Reuse has its own streamed authentication path. Every observed
            // refusal preserves staged bytes and all original inode custody.
            let mut publication =
                ObjectPublication::new(ObjectKind::CheckpointArtifact, 1, payload.clone()).unwrap();
            let probe = Arc::new(CheckpointWorkProbe::default());
            probe.cancel_on_io_wave.store(cut, Ordering::SeqCst);
            let scheduler = local();
            assert!(
                publish_all(
                    &mut publication,
                    &mut store,
                    &probe.context(scheduler.clone())
                )
                .is_err(),
                "cut={cut}"
            );
            probe.assert_released(&scheduler);
            if cut == 3 {
                assert_eq!(
                    publication.offset, STREAM_BUFFER_BYTES,
                    "accepted first chunk was lost"
                );
            }
            if let Some(staging) = &publication.staging {
                let path = staging.0.clone();
                assert!(staging_is_live(&path).unwrap());
                let roots = if store.object_path(expected.0).exists() {
                    std::slice::from_ref(&expected.0)
                } else {
                    &[]
                };
                let report = store
                    .sweep_unreachable_bounded(
                        roots,
                        &Default::default(),
                        ObjectSweepBudget {
                            max_objects: usize::MAX,
                            max_bytes: u64::MAX,
                            max_verified_reachable_bytes: u64::MAX,
                            max_closure_metadata_bytes: u64::MAX,
                            skip_unverifiable: false,
                        },
                        &mut || Ok(()),
                        None,
                    )
                    .unwrap();
                assert!(report.retry_required);
                assert!(path.exists(), "collector removed live staging at cut={cut}");
            }
            let output = publish_all(&mut publication, &mut store, &fresh).unwrap();
            assert_eq!(
                output,
                (
                    expected.0,
                    if reuse {
                        PublishOutcome::Reused
                    } else {
                        PublishOutcome::Published
                    }
                )
            );
            assert_eq!(store.read(output.0).unwrap(), payload);
            assert_eq!(
                publish_all(&mut publication, &mut store, &fresh).unwrap(),
                output
            );
        }
    }
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn publication_and_reuse_progress_with_one_admitted_io_wave_per_attempt() {
    let root = std::env::temp_dir().join(format!(
        "hawdb-one-wave-publish-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let payload = vec![0x4f; 3 * STREAM_BUFFER_BYTES + 31];
    let reference = ObjectReference::for_bytes(ObjectKind::CheckpointArtifact, 1, &payload);
    for expected in [PublishOutcome::Published, PublishOutcome::Reused] {
        let mut publication =
            ObjectPublication::new(ObjectKind::CheckpointArtifact, 1, payload.clone()).unwrap();
        let mut completed = false;
        for _ in 0..32 {
            let probe = Arc::new(CheckpointWorkProbe::default());
            probe.cancel_on_io_wave.store(2, Ordering::SeqCst);
            let scheduler = local();
            let result = publish_all(
                &mut publication,
                &mut store,
                &probe.context(scheduler.clone()),
            );
            probe.assert_released(&scheduler);
            if let Ok(output) = result {
                assert_eq!(output, (reference, expected));
                completed = true;
                break;
            }
        }
        assert!(
            completed,
            "one-wave attempts must advance every publication phase"
        );
        assert_eq!(store.read(reference).unwrap(), payload);
    }
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
