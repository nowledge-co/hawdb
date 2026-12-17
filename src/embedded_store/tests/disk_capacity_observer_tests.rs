// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Disk-capacity observer, runtime policy tuning, and single-request hysteresis
//! isolation through `EmbeddedStoreHandle`.

use super::*;
use crate::{DiskCapacityObserver, DiskCapacityPolicy, DiskCapacityState, DiskCapacityTransition};
use std::sync::{Arc, Mutex};

#[derive(Debug, Default)]
struct RecordingDiskCapacityObserver {
    transitions: Mutex<Vec<DiskCapacityTransition>>,
}

impl DiskCapacityObserver for RecordingDiskCapacityObserver {
    fn on_transition(&self, transition: DiskCapacityTransition) {
        self.transitions.lock().unwrap().push(transition);
    }
}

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

#[test]
fn embedded_open_options_configures_policy_and_runtime_observer() {
    let root = unique_embedded_store_test_dir("disk_capacity_embedded_options");
    let policy = DiskCapacityPolicy::new(1, 2, 3, Some(1024)).unwrap();
    let options =
        EmbeddedStoreOpenOptions::graph_only(root.join("graph"), GraphMode::WritableCutover)
            .with_disk_capacity_policy(policy);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    assert_eq!(handle.disk_capacity_policy().unwrap(), Some(policy));

    let observer = Arc::new(RecordingDiskCapacityObserver::default());
    handle
        .set_disk_capacity_observer(Some(observer.clone()))
        .unwrap();

    let first = handle.disk_capacity_snapshot().unwrap().unwrap();
    assert_eq!(first.state, DiskCapacityState::Healthy);
    assert_eq!(
        observer.states(),
        vec![(DiskCapacityState::Unknown, DiskCapacityState::Healthy)]
    );

    // Unchanged state does not re-fire.
    let second = handle.disk_capacity_snapshot().unwrap().unwrap();
    assert_eq!(second.state, DiskCapacityState::Healthy);
    assert_eq!(observer.states().len(), 1);

    // Clearing the policy at runtime disables admission and snapshots.
    handle.set_disk_capacity_policy(None).unwrap();
    assert_eq!(handle.disk_capacity_policy().unwrap(), None);
    assert_eq!(handle.disk_capacity_snapshot().unwrap(), None);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-support")]
#[test]
fn oversized_single_request_refusal_does_not_latch_global_wal_hysteresis() {
    use crate::DiskCapacityErrorKind;

    let root = unique_embedded_store_test_dir("disk_capacity_single_request_no_latch");
    let options =
        EmbeddedStoreOpenOptions::graph_only(root.join("graph"), GraphMode::WritableCutover);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    // Install the synthetic sample before enabling the uncapped policy so the
    // test is independent of the host disk's ambient free percentage.
    handle
        .set_disk_capacity_sample_override(Some(Some((2_500_000, 100_000_000))))
        .unwrap();
    handle
        .set_disk_capacity_policy(Some(DiskCapacityPolicy::new(1, 2, 3, None).unwrap()))
        .unwrap();
    let observer = Arc::new(RecordingDiskCapacityObserver::default());
    handle
        .set_disk_capacity_observer(Some(observer.clone()))
        .unwrap();

    // Volume is at 2.5% (Healthy, between warning 2% and recovery 3%).
    assert_eq!(
        handle.disk_capacity_snapshot().unwrap().unwrap().state,
        DiskCapacityState::Healthy
    );

    // One oversized 2 MB estimate must be refused without latching global monitor to Stopped.
    let err = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .ensure_disk_capacity_admits_write("search_projection_write", 2_000_000)
        .unwrap_err();
    assert!(matches!(
        err,
        HawDBError::DiskCapacity(error) if error.kind == DiskCapacityErrorKind::Admission
    ));
    assert_eq!(
        handle.disk_capacity_snapshot().unwrap().unwrap().state,
        DiskCapacityState::Healthy
    );
    assert_eq!(
        observer.states(),
        vec![(DiskCapacityState::Unknown, DiskCapacityState::Healthy)]
    );

    // Ordinary small writes continue to succeed.
    handle
        .query_with_report("CREATE (:Memory {id: 'still-healthy'})")
        .unwrap();
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}
