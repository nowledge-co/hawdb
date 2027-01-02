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
use hawdb_core::RuntimeCancellationToken;
use hawdb_qos::{
    IoConcurrencyBudget, LocalQosPolicy, LocalQosScheduler, QosTelemetryEvent, QosTelemetryPhase,
    QosTelemetrySink, QosUnitEvent, QosUnitPhase, RuntimeGovernor, RuntimeGovernorConfig,
    RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
    WorkClass, WorkRequest,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

fn resources() -> RuntimeGovernor {
    RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(512 * 1024 * 1024),
            background_task_limit: Some(NonZeroUsize::MIN),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
    )
}

fn root() -> PathBuf {
    std::env::temp_dir().join(format!(
        "hawdb-unit-qos-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ))
}

fn add(store: &mut GraphStore, catalog: &mut Catalog, id: i64) {
    store
        .create_node(
            catalog,
            "Memory",
            BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("body".into(), Value::String("p".repeat(512))),
            ]),
        )
        .unwrap();
}

#[test]
fn fresh_catch_up_keeps_local_admission_and_resumes_the_same_base_after_denial() {
    let root = root();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&root, &mut catalog).unwrap();
    for id in 0..2 {
        add(&mut store, &mut catalog, id);
    }
    let old = store.snapshot();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(4),
        max_total_background_operations: Some(4),
        ..LocalQosPolicy::default()
    });
    let governor = resources();
    let admission = governor
        .try_admit(
            RuntimeWorkRequest::background_maintenance(
                store.checkpoint_candidate_admission_bytes().unwrap(),
            )
            .with_io_wave_slots(1),
        )
        .unwrap();
    let initial = admission.bind_task_context(RuntimeTaskContext::default());
    let work =
        crate::background::CheckpointWorkContext::new(initial).with_scheduler(scheduler.clone());
    let source = store.checkpoint_source();
    let mut candidate = source
        .prepare_checkpoint_candidate_with_work_context(&catalog, &work)
        .unwrap()
        .unwrap();
    let generation = candidate.prepared.as_ref().unwrap().generation;
    let base = root.join(format!("checkpoint.{generation}.hawdb"));
    let base_bytes = fs::read(&base).unwrap();
    let private_wal = candidate
        .store
        .as_ref()
        .unwrap()
        .durable
        .as_ref()
        .unwrap()
        .wal_path
        .clone();
    let wal = fs::read(&private_wal).unwrap();
    add(&mut store, &mut catalog, 2);
    let captured = store.checkpoint_source();
    let competing = scheduler
        .try_start(WorkRequest::background(WorkClass::Mutation, 4))
        .unwrap();
    let fresh = admission.bind_task_context(RuntimeTaskContext::default());
    assert!(candidate
        .catch_up_with_task_context(&captured, &fresh)
        .is_err());
    assert!(candidate.can_continue_from(&captured));
    assert_eq!(fs::read(&base).unwrap(), base_bytes);
    assert_eq!(fs::read(&private_wal).unwrap(), wal);
    captured.ensure_usable().unwrap();
    store.ensure_usable().unwrap();
    competing.finish_with_outcome(true);
    let next = admission.bind_task_context(RuntimeTaskContext::default());
    assert_eq!(
        candidate
            .catch_up_with_task_context(&captured, &next)
            .unwrap()
            .entries,
        1
    );
    candidate.finish_catch_up().unwrap();
    assert_eq!(fs::read(&base).unwrap(), base_bytes);
    assert_eq!(scheduler.state().running_background_operations, 0);
    catalog = store
        .publish_checkpoint_candidate(&mut candidate, None, &Default::default())
        .unwrap();
    assert_eq!(store.node_count_for_label(None), 3);
    assert_eq!(old.node_count_for_label(None), 2);
    for id in 0..3 {
        assert_eq!(
            store.node_owned(NodeId(id)).unwrap().unwrap().properties["id"],
            Value::Int(id as i64)
        );
    }
    drop(candidate);
    drop(captured);
    drop(source);
    drop(old);
    drop(work);
    drop(next);
    drop(fresh);
    drop(admission);
    drop(store);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    let recovered = GraphStore::open(&root, &mut catalog).unwrap();
    assert_eq!(recovered.node_count_for_label(None), 3);
    for id in 0..3 {
        let node = recovered.node_owned(NodeId(id)).unwrap().unwrap();
        assert_eq!(node.properties["id"], Value::Int(id as i64));
        assert_eq!(node.properties["body"], Value::String("p".repeat(512)));
    }
    drop(recovered);
    fs::remove_dir_all(root).unwrap();
}

#[derive(Debug)]
struct CancelPlanning {
    calls: AtomicUsize,
    cancellation: RuntimeCancellationToken,
}

/// Cancels when the tenth planning unit starts. Units share batched local
/// admissions (#1616), each of one operation.
impl QosTelemetrySink for CancelPlanning {
    fn record_qos(&self, event: QosTelemetryEvent) {
        if event.phase == QosTelemetryPhase::Admission {
            assert_eq!(event.estimated_operations, 1);
        }
    }

    fn observes_units(&self) -> bool {
        true
    }

    fn record_qos_unit(&self, event: QosUnitEvent) {
        if event.phase == QosUnitPhase::Started
            && self.calls.fetch_add(1, Ordering::SeqCst) + 1 == 10
        {
            self.cancellation.cancel();
        }
    }
}

#[test]
fn planning_preserves_exact_size_and_cancellation_releases_the_last_unit() {
    let root = root();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&root, &mut catalog).unwrap();
    for id in 0..32 {
        add(&mut store, &mut catalog, id);
    }
    // Literal legacy size: node header + one label + id/body key/value cells.
    let expected = 128 * 1024 * 1024 + 16 * 32 * (32 + 4 + (2 + 8 + 16) + (4 + 512 + 16));
    assert_eq!(
        store.checkpoint_candidate_admission_bytes().unwrap(),
        expected
    );
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..LocalQosPolicy::default()
    });
    let work =
        crate::background::CheckpointWorkContext::default().with_scheduler(scheduler.clone());
    assert_eq!(
        store
            .checkpoint_candidate_admission_bytes_with_work_context(&work)
            .unwrap(),
        expected
    );
    let identity = store.checkpoint_source_identity();
    let cancellation = RuntimeCancellationToken::new();
    let observer = Arc::new(CancelPlanning {
        calls: AtomicUsize::new(0),
        cancellation: cancellation.clone(),
    });
    scheduler.set_telemetry_sink(Some(observer.clone()));
    let task = RuntimeTaskContext::without_deadline(cancellation);
    let cancelled =
        crate::background::CheckpointWorkContext::new(task).with_scheduler(scheduler.clone());
    assert!(store
        .checkpoint_candidate_admission_bytes_with_work_context(&cancelled)
        .is_err());
    assert_eq!(observer.calls.load(Ordering::SeqCst), 10);
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(store.checkpoint_source_identity(), identity);
    store.ensure_usable().unwrap();
    assert_eq!(
        store
            .checkpoint_candidate_admission_bytes_with_work_context(&work)
            .unwrap(),
        expected
    );
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn nested_graph_size_visits_every_cell_and_propagates_each_denial() {
    let value = Value::Map(BTreeMap::from([(
        "λ".into(),
        Value::List(vec![
            Value::Null,
            Value::Bool(true),
            Value::Int(i64::MAX),
            Value::Float(f64::NAN),
            Value::String("雪".into()),
            Value::Binary(vec![0; 5]),
            Value::Uuid(hawdb_core::generate_uuidv7().unwrap()),
            Value::Map(BTreeMap::from([("μ".into(), Value::Binary(vec![0; 3]))])),
        ]),
    )]));
    // UTF-8 keys, property cells, list header and all scalar variants.
    assert_eq!(crate::mutation::estimated_value_bytes(&value), 97);
    let mut visits = 0;
    let size = crate::mutation::estimated_value_bytes_with_visit(&value, &mut || {
        visits += 1;
        Ok::<_, usize>(())
    })
    .unwrap();
    assert_eq!(size, 97);
    assert_eq!(visits, 13);
    for denied in 1..=visits {
        let mut reached = 0;
        let result = crate::mutation::estimated_value_bytes_with_visit(&value, &mut || {
            reached += 1;
            if reached == denied {
                Err(denied)
            } else {
                Ok(())
            }
        });
        assert_eq!(result, Err(denied));
        assert_eq!(reached, denied);
    }
}

/// Cancels when the `cancel_at`-th accounted unit (unit group) starts.
#[derive(Debug)]
struct CancelGroup {
    groups: AtomicUsize,
    cancel_at: usize,
    cancellation: RuntimeCancellationToken,
}

impl QosTelemetrySink for CancelGroup {
    fn record_qos(&self, _: QosTelemetryEvent) {}

    fn observes_units(&self) -> bool {
        true
    }

    fn record_qos_unit(&self, event: QosUnitEvent) {
        if event.phase == QosUnitPhase::Started
            && self.groups.fetch_add(1, Ordering::SeqCst) + 1 == self.cancel_at
        {
            self.cancellation.cancel();
        }
    }
}

/// #2163: catch-up charges its builder units to local QoS in groups, but a
/// cancellation in the middle of a long catch-up still stops it within the
/// builder unit that observes it, and the candidate resumes afterwards.
#[test]
fn grouped_catch_up_stops_at_the_first_builder_unit_after_cancellation_and_resumes() {
    const CANCEL_AT: usize = 5;
    let group = crate::background::CHECKPOINT_UNITS_PER_GROUP;
    let root = root();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&root, &mut catalog).unwrap();
    add(&mut store, &mut catalog, 0);
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..LocalQosPolicy::default()
    });
    let source = store.checkpoint_source();
    let mut candidate = source
        .prepare_checkpoint_candidate_with_work_context(
            &catalog,
            &crate::background::CheckpointWorkContext::default().with_scheduler(scheduler.clone()),
        )
        .unwrap()
        .unwrap();
    // A long tail: far more builder units than the groups before the cut.
    let commits = 200;
    for id in 1..=commits {
        add(&mut store, &mut catalog, id);
    }
    let captured = store.checkpoint_source();
    let cancellation = RuntimeCancellationToken::new();
    let sink = Arc::new(CancelGroup {
        groups: AtomicUsize::new(0),
        cancel_at: CANCEL_AT,
        cancellation: cancellation.clone(),
    });
    scheduler.set_telemetry_sink(Some(sink.clone()));
    let progress = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let work = crate::background::CheckpointWorkContext::new(RuntimeTaskContext::without_deadline(
        cancellation,
    ))
    .with_served_charges(candidate.served_charges())
    .with_scheduler(scheduler.clone())
    .with_progress_counter(progress.clone())
    .with_grouped_units(group);
    let error = candidate
        .catch_up_with_work_context(&captured, &work)
        .unwrap_err();
    assert!(
        matches!(
            error,
            crate::background::CheckpointOperationError::Work(
                crate::background::CheckpointWorkError::Stopped(
                    hawdb_core::RuntimeCancellationReason::Cancelled
                )
            )
        ),
        "{error:?}"
    );
    let stats = work.unit_batch_stats();
    // `CANCEL_AT - 1` groups of at most `group` builder units ran (nested
    // classifications end a group early); the builder unit that started the
    // next group observed the cancellation and was abandoned. Nothing ran
    // after it.
    assert_eq!(stats.units, CANCEL_AT as u64);
    assert_eq!(stats.abandoned_units, 1);
    assert!(
        stats.builder_units > CANCEL_AT as u64
            && stats.builder_units <= ((CANCEL_AT - 1) * group + 1) as u64,
        "{stats:?}"
    );
    assert_eq!(sink.groups.load(Ordering::SeqCst), CANCEL_AT);
    // Progress counts the finished builder units: not the classification
    // units (the outer one and nested ones, each of which ended a group),
    // not the abandoned one.
    let progress = progress.load(Ordering::Relaxed);
    assert!(
        progress + 2 <= stats.builder_units
            && progress + 2 + (CANCEL_AT as u64 - 1) >= stats.builder_units,
        "progress={progress} {stats:?}"
    );
    assert_eq!(scheduler.state().running_background_operations, 0);
    scheduler.set_telemetry_sink(None);
    assert!(candidate.can_continue_from(&captured));
    let resumed = crate::background::CheckpointWorkContext::default()
        .with_served_charges(candidate.served_charges())
        .with_scheduler(scheduler.clone())
        .with_grouped_units(group);
    let tail = candidate
        .catch_up_with_work_context(&captured, &resumed)
        .unwrap();
    assert_eq!(tail.entries, commits as u64);
    // The whole catch-up is far longer than the cut.
    assert!(
        resumed.unit_batch_stats().builder_units > 4 * (CANCEL_AT * group) as u64,
        "{:?}",
        resumed.unit_batch_stats()
    );
    candidate
        .finish_catch_up_with_work_context(&resumed)
        .unwrap();
    assert_eq!(scheduler.state().running_background_operations, 0);
    catalog = store
        .publish_checkpoint_candidate(&mut candidate, None, &Default::default())
        .unwrap();
    assert_eq!(store.node_count_for_label(None), commits as usize + 1);
    drop(candidate);
    drop(captured);
    drop(source);
    drop(store);
    let recovered = GraphStore::open(&root, &mut catalog).unwrap();
    assert_eq!(recovered.node_count_for_label(None), commits as usize + 1);
    drop(recovered);
    fs::remove_dir_all(root).unwrap();
}

/// Blocks the `block_at`-th I/O wave until released, like a wave waiting
/// for a governor I/O slot; reports how many waves were acquired.
#[derive(Debug)]
struct ParkWave {
    waves: AtomicUsize,
    block_at: usize,
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl hawdb_core::RuntimeIoWaveController for ParkWave {
    fn try_acquire(
        &self,
        slots: NonZeroUsize,
        context: &RuntimeTaskContext,
    ) -> std::result::Result<
        Option<Box<dyn hawdb_core::RuntimeIoWavePermit>>,
        hawdb_core::RuntimeIoWaveError,
    > {
        self.acquire(slots, context).map(Some)
    }

    fn acquire(
        &self,
        _: NonZeroUsize,
        _: &RuntimeTaskContext,
    ) -> std::result::Result<Box<dyn hawdb_core::RuntimeIoWavePermit>, hawdb_core::RuntimeIoWaveError>
    {
        if self.waves.fetch_add(1, Ordering::SeqCst) + 1 == self.block_at {
            self.entered
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(())
                .unwrap();
            let release = self.release.lock().unwrap().take().unwrap();
            release.recv().unwrap();
        }
        Ok(Box::new(()))
    }
}

/// #2163: catch-up parked in an I/O wave in the middle of its replay does
/// not keep its unit group's local QoS slot: another background task gets
/// the one-operation slot while catch-up waits, and catch-up then finishes.
#[test]
fn catch_up_parked_in_an_io_wave_releases_the_local_qos_slot() {
    let group = crate::background::CHECKPOINT_UNITS_PER_GROUP;
    let root = root();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&root, &mut catalog).unwrap();
    add(&mut store, &mut catalog, 0);
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..LocalQosPolicy::default()
    });
    let source = store.checkpoint_source();
    let mut candidate = source
        .prepare_checkpoint_candidate_with_work_context(
            &catalog,
            &crate::background::CheckpointWorkContext::default().with_scheduler(scheduler.clone()),
        )
        .unwrap()
        .unwrap();
    let commits = 50;
    for id in 1..=commits {
        add(&mut store, &mut catalog, id);
    }
    let captured = store.checkpoint_source();
    let (entered_tx, entered) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel();
    let waves = Arc::new(ParkWave {
        waves: AtomicUsize::new(0),
        block_at: 3,
        entered: Mutex::new(Some(entered_tx)),
        release: Mutex::new(Some(release_rx)),
    });
    let task = RuntimeTaskContext::default().with_io_wave_controller(waves.clone());
    let work = crate::background::CheckpointWorkContext::new(task)
        .with_served_charges(candidate.served_charges())
        .with_scheduler(scheduler.clone())
        .with_grouped_units(group);
    let groups_before = crate::background::unstable::checkpoint_unit_group_stats();
    std::thread::scope(|scope| {
        let catch_up = scope.spawn(|| {
            candidate
                .catch_up_with_work_context(&captured, &work)
                .unwrap()
                .entries
        });
        entered.recv().unwrap();
        // Parked in the third wave, with builder units before it.
        let units = work.unit_batch_stats().units;
        let competitor = scheduler.try_start(WorkRequest::background(WorkClass::Projection, 1));
        let freed = competitor.is_ok();
        if let Ok(competitor) = competitor {
            competitor.finish_with_outcome(true);
        }
        release.send(()).unwrap();
        assert_eq!(catch_up.join().unwrap(), commits as u64);
        assert!(units >= 1);
        assert!(freed, "parked catch-up holds no local QoS slot");
    });
    assert!(waves.waves.load(Ordering::SeqCst) >= 3);
    assert!(
        crate::background::unstable::checkpoint_unit_group_stats().wave_ended_groups
            > groups_before.wave_ended_groups
    );
    candidate.finish_catch_up_with_work_context(&work).unwrap();
    assert_eq!(scheduler.state().running_background_operations, 0);
    catalog = store
        .publish_checkpoint_candidate(&mut candidate, None, &Default::default())
        .unwrap();
    assert_eq!(store.node_count_for_label(None), commits as usize + 1);
    drop(candidate);
    drop(captured);
    drop(source);
    drop(work);
    drop(store);
    let recovered = GraphStore::open(&root, &mut catalog).unwrap();
    assert_eq!(recovered.node_count_for_label(None), commits as usize + 1);
    drop(recovered);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn governed_checkpoint_catch_up_streams_chunked_txn_within_single_chunk_memory_budget() {
    use crate::store::GraphMutation;
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
    };

    let root = std::env::temp_dir().join(format!(
        "hawdb-governed-catch-up-chunked-budget-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let record_limit = 16 * 1024;
    let replay_config = WalReplayConfig {
        max_record_bytes: Some(record_limit),
        ..WalReplayConfig::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &root,
        &mut catalog,
        DurabilityPolicy::default(),
        replay_config,
    )
    .unwrap();
    store
        .create_node(
            &mut catalog,
            "Memory",
            BTreeMap::from([("id".to_string(), Value::Int(0))]),
        )
        .unwrap();
    let source = store.checkpoint_source();
    let mut candidate = source
        .prepare_checkpoint_candidate(&catalog)
        .unwrap()
        .unwrap();

    // Commit one multi-op suffix transaction whose raw chunks total ~640 KiB
    // (~42 chunks of <= 16 KiB each).
    let batch_size = 300i64;
    let mutations: Vec<GraphMutation> = (1..=batch_size)
        .map(|id| GraphMutation::CreateNode {
            label: "Memory".to_string(),
            properties: BTreeMap::from([
                ("id".to_string(), Value::Int(id)),
                ("body".to_string(), Value::String("m".repeat(2048))),
            ]),
        })
        .collect();
    store.commit_mutations(&mut catalog, mutations).unwrap();

    let captured = store.checkpoint_source();
    let wal_path = store.durable.as_ref().unwrap().wal_path.clone();
    let wal_generation = store.durable.as_ref().unwrap().wal_generation;
    let wal_replay_start_lsn = store.durable.as_ref().unwrap().wal_replay_start_lsn;
    let wal_bytes = store.durable.as_ref().unwrap().wal_bytes;
    let from_offset = candidate
        .captured_wal_bytes
        .max(crate::wal::frame::WAL_BINARY_FILE_HEADER_BYTES as u64);

    // Measure exact decoded `WalOp` admitted memory and total raw chunk payload size.
    let probe_ceiling = 16 * 1024 * 1024;
    let probe_governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(probe_ceiling),
            background_task_limit: Some(NonZeroUsize::MIN),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
    );
    let probe_permit = probe_governor
        .try_admit(RuntimeWorkRequest::background_maintenance(probe_ceiling).with_io_wave_slots(1))
        .unwrap();
    let probe_task = probe_permit.bind_task_context(RuntimeTaskContext::default());
    let probe_work = crate::background::CheckpointWorkContext::new(probe_task.clone());
    let used_bytes = |task: &RuntimeTaskContext, ceiling: u64| -> u64 {
        match task.reserve_working_memory(ceiling) {
            Err(hawdb_core::RuntimeMemoryError::ReservationExceeded {
                available_bytes, ..
            }) => ceiling - available_bytes,
            other => panic!("unexpected working memory probe result: {other:?}"),
        }
    };
    let mut probe_cursor = crate::wal::CheckpointWalRecordCursor::open_range(
        &wal_path,
        Some(record_limit),
        wal_generation,
        wal_replay_start_lsn,
        from_offset,
        wal_bytes,
        &probe_work,
    )
    .unwrap();
    let (decoded_entry, total_raw_chunk_bytes) = match probe_cursor.next().unwrap() {
        crate::wal::CheckpointWalCursorEvent::Entry {
            entry,
            payload_len,
            payloads,
            ..
        } => {
            assert!(
                matches!(payloads, crate::wal::CheckpointWalRecordPayloads::Chunked(ref spans) if spans.len() >= 10),
                "expected >= 10 WAL chunks"
            );
            (entry, payload_len)
        }
        _ => panic!("expected chunked entry in probe cursor"),
    };
    drop(probe_cursor);
    let decoded_ops_bytes = used_bytes(&probe_task, probe_ceiling);
    assert!(decoded_ops_bytes > 0);
    drop(decoded_entry);
    assert_eq!(used_bytes(&probe_task, probe_ceiling), 0);
    drop(probe_work);
    drop(probe_task);
    drop(probe_permit);
    assert_eq!(probe_governor.snapshot().admitted_memory_bytes, 0);

    // Choose a tight RuntimeGovernor ceiling where `decoded_ops + 1 chunk + reader/replay overhead`
    // fits, while `decoded_ops + all_chunks` would exceed the budget by > 240 KiB.
    let tight_ceiling = decoded_ops_bytes + 384 * 1024;
    assert!(
        tight_ceiling < decoded_ops_bytes + total_raw_chunk_bytes,
        "test ceiling ({tight_ceiling}) must be strictly smaller than decoded_ops ({decoded_ops_bytes}) + all_chunks ({total_raw_chunk_bytes})"
    );

    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(tight_ceiling),
            background_task_limit: Some(NonZeroUsize::MIN),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
    );
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(tight_ceiling).with_io_wave_slots(1))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let work = crate::background::CheckpointWorkContext::new(task.clone())
        .with_served_charges(candidate.served_charges());

    let receipt = candidate
        .catch_up_with_work_context(&captured, &work)
        .expect("chunked catch_up must fit within decoded_ops + 1 chunk ceiling");
    assert_eq!(receipt.entries, 1);
    candidate.finish_catch_up_with_work_context(&work).unwrap();
    let _ = store
        .publish_checkpoint_candidate(&mut candidate, None, &Default::default())
        .unwrap();
    assert_eq!(store.node_count_for_label(None), batch_size as usize + 1);
    drop(candidate);
    assert_eq!(used_bytes(&task, tight_ceiling), 0);
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    drop(captured);
    drop(source);
    drop(store);

    let mut reopened_catalog = Catalog::default();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &root,
        &mut reopened_catalog,
        DurabilityPolicy::default(),
        replay_config,
    )
    .unwrap();
    assert_eq!(reopened.node_count_for_label(None), batch_size as usize + 1);
    drop(reopened);
    fs::remove_dir_all(root).unwrap();
}
