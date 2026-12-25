// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use hawdb_qos::{
    LocalQosPolicy, QosTelemetryEvent, QosTelemetryOutcome, QosTelemetryPhase, QosTelemetrySink,
    QosUnitEvent, QosUnitPhase,
};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Default)]
struct Units {
    admitted: AtomicUsize,
    denied: AtomicUsize,
    oversized: AtomicUsize,
    started: AtomicUsize,
    ended: AtomicUsize,
}

impl QosTelemetrySink for Units {
    fn record_qos(&self, event: QosTelemetryEvent) {
        if event.phase != QosTelemetryPhase::Admission {
            return;
        }
        if event.estimated_operations != 1 {
            self.oversized.fetch_add(1, Ordering::SeqCst);
        }
        if event.outcome == QosTelemetryOutcome::Admitted {
            self.admitted.fetch_add(1, Ordering::SeqCst);
        } else {
            self.denied.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn observes_units(&self) -> bool {
        true
    }

    fn record_qos_unit(&self, event: QosUnitEvent) {
        assert!(event.unit_in_batch <= hawdb_storage::background::CHECKPOINT_UNITS_PER_ADMISSION);
        if event.phase == QosUnitPhase::Started {
            self.started.fetch_add(1, Ordering::SeqCst);
        } else {
            self.ended.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[test]
fn actual_owner_prepares_and_replays_with_one_local_operation_available() {
    let fixture = Fixture::new();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&fixture.0, &mut catalog).unwrap();
    let properties = |id| {
        std::collections::BTreeMap::from([
            ("id".into(), crate::Value::Int(id)),
            ("body".into(), crate::Value::String("p".repeat(512))),
        ])
    };
    for id in 0..32 {
        store
            .create_node(&mut catalog, "Memory", properties(id))
            .unwrap();
    }
    let control = Arc::new(Control::default());
    let (sealed, observed) = std::sync::mpsc::channel();
    let (resume, continuation) = std::sync::mpsc::channel();
    control.lock().unwrap().prefix_seal_probe = Some(Arc::new(PrefixSealProbe {
        sealed,
        resume: Mutex::new(continuation),
    }));
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..LocalQosPolicy::default()
    });
    let units = Arc::new(Units::default());
    scheduler.set_telemetry_sink(Some(units.clone()));
    let resources = governor(512 * 1024 * 1024);
    let mut owner = Owner::start(
        control.clone(),
        &store,
        &catalog,
        Arc::new(Mutex::new(ReaderPins::default())),
        &DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        },
        scheduler.clone(),
        Some(resources.clone()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(observed.recv_timeout(Duration::from_secs(15)).unwrap(), 32);
    let base = fixture.0.join("checkpoint.1.hawdb");
    let base_bytes = std::fs::read(&base).unwrap();
    {
        let mut state = control.lock_frontend().unwrap();
        store
            .create_node(&mut catalog, "Memory", properties(32))
            .unwrap();
        let retired = control.submit(&mut state, &store, &catalog);
        state.prefix_seal_probe = None;
        drop(state);
        drop(retired);
    }
    resume.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let mut state = control.lock_frontend().unwrap();
        if state.selected.is_some() {
            control.adopt(&mut state, &mut store).unwrap();
            break;
        }
        assert!(
            Instant::now() < deadline,
            "unit owner did not publish: {:?}",
            state.report
        );
        drop(state);
        std::thread::sleep(Duration::from_millis(5));
    }
    owner.stop();
    assert_eq!(std::fs::read(&base).unwrap(), base_bytes);
    assert_eq!(scheduler.state().running_background_operations, 0);
    // Every builder unit ran under a one-operation local admission, and
    // those admissions are batched (#1616).
    let admitted = units.admitted.load(Ordering::SeqCst);
    let started = units.started.load(Ordering::SeqCst);
    assert!(started > 32);
    assert_eq!(units.ended.load(Ordering::SeqCst), started);
    assert!(admitted >= 1);
    assert!(admitted < started, "admitted={admitted} units={started}");
    assert_eq!(units.denied.load(Ordering::SeqCst), 0);
    assert_eq!(units.oversized.load(Ordering::SeqCst), 0);
    assert_eq!(control.lock().unwrap().report.failed_attempts, 0);
    assert_eq!(resources.snapshot().active_background_tasks, 0);
    assert_eq!(resources.snapshot().active_background_io_slots, 0);
    for id in 0..33 {
        assert_eq!(
            store
                .node_owned(hawdb_storage::NodeId(id))
                .unwrap()
                .unwrap()
                .properties,
            properties(id as i64)
        );
    }
    drop(owner);
    drop(store);
    assert_eq!(resources.snapshot().admitted_memory_bytes, 0);
    let recovered = GraphStore::open(&fixture.0, &mut catalog).unwrap();
    assert_eq!(recovered.node_count_for_label(None), 33);
    for id in 0..33 {
        assert_eq!(
            recovered
                .node_owned(hawdb_storage::NodeId(id))
                .unwrap()
                .unwrap()
                .properties,
            properties(id as i64)
        );
    }
}

/// #2163: the writer-thread wait counters the catch-up benchmark reads. A
/// commit passes the automatic checkpoint's publication barrier (counted
/// with its time) and requests no local QoS slot.
#[test]
fn commit_wait_counters_count_the_barrier_and_no_local_qos_admission() {
    let fixture = Fixture::new();
    let mut db = crate::Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    db.query("CREATE (:Waits {id: 0})").unwrap();
    let _ = crate::unstable::take_automatic_checkpoint_thread_waits();
    let _ = hawdb_qos::unstable::take_thread_local_qos_admissions();
    let mut transaction = db.begin_transaction().unwrap();
    transaction.query("CREATE (:Waits {id: 1})").unwrap();
    transaction.commit().unwrap();
    let waits = crate::unstable::take_automatic_checkpoint_thread_waits();
    assert!(waits.barrier_waits >= 1, "{waits:?}");
    assert!(waits.barrier_lock <= waits.barrier, "{waits:?}");
    assert_eq!(waits.adoptions, 0);
    assert_eq!(
        hawdb_qos::unstable::take_thread_local_qos_admissions().admissions,
        0
    );
    // Taken: reset.
    assert_eq!(
        crate::unstable::take_automatic_checkpoint_thread_waits(),
        crate::unstable::AutomaticCheckpointThreadWaits::default()
    );
}

#[test]
fn preparation_groups_qos_units_to_reduce_accounted_overhead() {
    let fixture = Fixture::new();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&fixture.0, &mut catalog).unwrap();
    let body = "p".repeat(512);
    for id in 0..500_i64 {
        store
            .create_node(
                &mut catalog,
                "Memory",
                std::collections::BTreeMap::from([
                    ("id".into(), crate::Value::Int(id)),
                    ("body".into(), crate::Value::String(body.clone())),
                ]),
            )
            .unwrap();
    }
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..LocalQosPolicy::default()
    });
    let units = Arc::new(Units::default());
    scheduler.set_telemetry_sink(Some(units.clone()));
    let resources = governor(512 * 1024 * 1024);
    let task = RuntimeTaskContext::default();
    let mut source = super::Source::capture(&store, &catalog);
    let mut report = super::PreparationReport::default();
    let outcome =
        super::preparation::prepare(&mut source, &scheduler, &resources, &task, &mut report)
            .unwrap();
    assert!(outcome.is_some());
    let qos_started = units.started.load(Ordering::SeqCst);
    let qos_ended = units.ended.load(Ordering::SeqCst);
    let qos_admitted = units.admitted.load(Ordering::SeqCst);
    // Without grouping, preparing 500 512B nodes starts ~45,071 accounted units.
    // Grouping by CHECKPOINT_UNITS_PER_GROUP (16) cuts accounted units by >10x.
    assert!(
        qos_started > 0 && qos_started < 8_000,
        "qos_started={qos_started}"
    );
    assert_eq!(qos_started, qos_ended);
    assert!(qos_admitted >= 1 && qos_admitted <= qos_started);
    assert_eq!(units.denied.load(Ordering::SeqCst), 0);
    assert_eq!(units.oversized.load(Ordering::SeqCst), 0);
    assert_eq!(scheduler.state().running_background_operations, 0);
    drop(outcome);
    drop(source);
    drop(store);
    assert_eq!(resources.snapshot().admitted_memory_bytes, 0);
}
