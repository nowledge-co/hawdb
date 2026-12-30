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
use crate::background::CheckpointWorkProbe;
use crate::property_spill::{PersistentPropertySpillDescriptorTree, PropertySpillConfig};
use hawdb_core::{RuntimeMemoryError, RuntimeTaskContext};
use hawdb_qos::{
    IoConcurrencyBudget, LocalQosPolicy, LocalQosScheduler, RuntimeGovernor, RuntimeGovernorConfig,
    RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
};
use std::num::NonZeroUsize;
use std::sync::atomic::Ordering;

fn encode_node_once(
    node: &NodeRecord,
    spills: Option<&mut PropertySpillWriter>,
    dictionary: &mut PropertyKeyDictionary,
    config: CanonicalSegmentConfig,
) -> Result<CheckpointBytes, CanonicalSegmentError> {
    node_with_preparation(node, spills, dictionary, config, &mut None)
}

fn encode_relationship_once(
    relationship: &RelRecord,
    spills: Option<&mut PropertySpillWriter>,
    dictionary: &mut PropertyKeyDictionary,
    config: CanonicalSegmentConfig,
) -> Result<CheckpointBytes, CanonicalSegmentError> {
    relationship_with_preparation(relationship, spills, dictionary, config, &mut None)
}

fn governor(ceiling: u64) -> RuntimeGovernor {
    RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(ceiling),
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

fn local() -> hawdb_qos::LocalQosScheduler {
    LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..Default::default()
    })
}

fn used(task: &RuntimeTaskContext, ceiling: u64) -> u64 {
    match task.reserve_working_memory(ceiling) {
        Err(RuntimeMemoryError::ReservationExceeded {
            available_bytes, ..
        }) => ceiling - available_bytes,
        other => panic!("full-ceiling probe must include the concrete lease charge: {other:?}"),
    }
}

fn tree(directory: &Path) -> PersistentPropertySpillDescriptorTree {
    PersistentPropertySpillDescriptorTree::new(
        GraphDescriptorTreePaths::new(
            directory.join("spill-descriptors.pages.hawdb"),
            directory.join("spill-descriptors.root.hawdb"),
        ),
        GraphDescriptorTreeBuildConfig::default(),
    )
}

fn source() -> NodeRecord {
    NodeRecord {
        id: NodeId(17),
        labels: (0..4097).map(LabelId).collect(),
        properties: BTreeMap::from([
            ("binary".into(), Value::Binary(vec![0x9f; 257 * 1024 + 3])),
            ("text".into(), Value::String("界".repeat(87_723) + "🦀\0")),
        ]),
    }
}

fn reference(node: &NodeRecord) -> (Vec<u8>, Vec<String>) {
    let mut dictionary = PropertyKeyDictionary::default();
    let bytes = encode_node_with_property_spills(node, None, Some(&mut dictionary)).unwrap();
    (bytes, dictionary.into_keys().values)
}

fn attempt(
    work: &CheckpointWorkContext,
    node: &NodeRecord,
) -> Result<(CheckpointBytes, Keys), CheckpointOperationError<CanonicalSegmentError>> {
    work.classify(|work| {
        let mut dictionary = PropertyKeyDictionary::with_work_context(work.clone());
        let bytes = encode_node_once(
            node,
            None,
            &mut dictionary,
            CanonicalSegmentConfig::default(),
        )?;
        Ok((bytes, dictionary.into_keys()))
    })
}

fn failure<T>(error: CheckpointOperationError<CanonicalSegmentError>) -> T {
    match error {
        CheckpointOperationError::Work(error) => panic!("unexpected work failure: {error:?}"),
        CheckpointOperationError::Operation(error) => panic!("unexpected codec failure: {error}"),
    }
}

#[test]
fn checkpoint_units_canonical_record_memory_related_complete_wire_and_buffer_lifetime() {
    let ceiling = 32 * 1024 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let local = local();
    let work = CheckpointWorkContext::new(task.clone()).with_scheduler(local.clone());
    let mut values = vec![
        Value::Null,
        Value::Bool(false),
        Value::Bool(true),
        Value::Int(i64::MIN),
        Value::Int(i64::MAX),
        Value::Float(-0.0),
        Value::Float(f64::from_bits(0x7ff8_0123_4567_89ab)),
        Value::Uuid(hawdb_core::Uuid::from_bytes([0x9f; 16])),
        Value::List(Vec::new()),
        Value::Map(BTreeMap::new()),
    ];
    for count in [0, 1, 65535, 65536, 65537, 257 * 1024 + 3] {
        values.push(Value::Binary(vec![0x9f; count]));
        values.push(Value::String("界".repeat(count / 3) + "🦀\0"));
    }
    values.push(Value::Map(BTreeMap::from([(
        "nested".into(),
        Value::List(vec![Value::Null, Value::Int(19)]),
    )])));
    for value in values {
        let node = NodeRecord {
            id: NodeId(17),
            labels: BTreeSet::from([LabelId(7)]),
            properties: BTreeMap::from([("payload".into(), value)]),
        };
        let (expected, names) = reference(&node);
        let (actual, keys) = attempt(&work, &node).unwrap_or_else(failure);
        assert_eq!(&*actual, expected);
        assert_eq!(keys.values, names);
        assert!(used(&task, ceiling) >= actual.len() as u64);
        drop(actual);
        drop(keys);
        assert_eq!(used(&task, ceiling), 0);
    }
    for count in [0, 1, 1023, 1024, 1025, 4097, 65_793] {
        let probe = Arc::new(CheckpointWorkProbe::default());
        local.set_telemetry_sink(Some(probe.clone()));
        let node = NodeRecord {
            id: NodeId(17),
            labels: (0..count).map(LabelId).collect(),
            properties: BTreeMap::new(),
        };
        let (expected, names) = reference(&node);
        let (actual, keys) = attempt(&work, &node).unwrap_or_else(failure);
        assert_eq!(&*actual, expected);
        assert_eq!(keys.values, names);
        assert!(
            probe.completed.load(Ordering::SeqCst)
                >= 2 * usize::try_from(count).unwrap().div_ceil(1024)
        );
        assert_eq!(probe.peak_units.load(Ordering::SeqCst), 1);
        assert_eq!(probe.io_waves.load(Ordering::SeqCst), 0);
        probe.assert_released(&local);
        drop(actual);
        drop(keys);
        assert_eq!(used(&task, ceiling), 0);
    }
    local.set_telemetry_sink(None);
    let node = source();
    let rel = RelRecord {
        id: RelId(23),
        source: NodeId(u64::MAX),
        target: NodeId(0),
        rel_type: RelTypeId(u32::MAX),
        properties: node.properties.clone(),
    };
    let mut ordinary = PropertyKeyDictionary::default();
    let expected =
        encode_relationship_with_property_spills(&rel, None, Some(&mut ordinary)).unwrap();
    let mut dictionary = PropertyKeyDictionary::with_work_context(work.clone());
    let actual = encode_relationship_once(
        &rel,
        None,
        &mut dictionary,
        CanonicalSegmentConfig::default(),
    )
    .unwrap();
    assert_eq!(&*actual, expected);
    assert_eq!(dictionary.into_keys().values, ordinary.into_keys().values);
    drop(actual);
    assert_eq!(used(&task, ceiling), 0);
    let (output, keys) = attempt(&work, &node).unwrap_or_else(failure);
    drop(keys);
    assert!(used(&task, ceiling) >= output.len() as u64);
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, ceiling);
    drop(output);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn checkpoint_units_canonical_record_memory_related_every_cpu_cut_releases_and_fully_retries() {
    let node = source();
    let (expected, names) = reference(&node);
    let ceiling = 8 * 1024 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let local = local();
    let work = CheckpointWorkContext::new(task.clone()).with_scheduler(local.clone());
    let baseline = Arc::new(CheckpointWorkProbe::default());
    local.set_telemetry_sink(Some(baseline.clone()));
    let (bytes, keys) = attempt(&work, &node).unwrap_or_else(failure);
    assert_eq!(&*bytes, expected);
    assert_eq!(keys.values, names);
    drop(bytes);
    drop(keys);
    let total = baseline.completed.load(Ordering::SeqCst);
    assert!(total > 32);
    assert_eq!(baseline.peak_units.load(Ordering::SeqCst), 1);
    assert_eq!(baseline.io_waves.load(Ordering::SeqCst), 0);
    baseline.assert_released(&local);
    assert_eq!(used(&task, ceiling), 0);
    for cut in 1..=total {
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_after.store(cut, Ordering::SeqCst);
        local.set_telemetry_sink(Some(probe.clone()));
        let stopped = CheckpointWorkContext::new(permit.bind_task_context(
            RuntimeTaskContext::without_deadline(probe.cancellation.clone()),
        ))
        .with_scheduler(local.clone());
        assert!(matches!(
            attempt(&stopped, &node),
            Err(CheckpointOperationError::Work(
                CheckpointWorkError::Stopped(_)
            ))
        ));
        assert_eq!(probe.completed.load(Ordering::SeqCst), cut);
        assert_eq!(probe.peak_units.load(Ordering::SeqCst), 1);
        probe.assert_released(&local);
        drop(stopped);
        assert_eq!(used(&task, ceiling), 0);
        local.set_telemetry_sink(None);
        let (bytes, keys) = attempt(&work, &node).unwrap_or_else(failure);
        assert_eq!(&*bytes, expected);
        assert_eq!(keys.values, names);
        drop(bytes);
        drop(keys);
        assert_eq!(used(&task, ceiling), 0);
        assert_eq!(reference(&node), (expected.clone(), names.clone()));
    }
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn checkpoint_units_canonical_record_memory_related_size_and_depth_errors_preserve_cleanup() {
    let node = source();
    let (expected, _) = reference(&node);
    let ceiling = 8 * 1024 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let work = CheckpointWorkContext::new(task.clone()).with_scheduler(local());
    let max = expected.len() as u64 + 11;
    let config = CanonicalSegmentConfig {
        max_record_bytes: NonZeroU64::new(max).unwrap(),
        ..Default::default()
    };
    let mut dictionary = PropertyKeyDictionary::with_work_context(work.clone());
    assert!(
        matches!(encode_node_once(&node, None, &mut dictionary, config), Err(CanonicalSegmentError::RecordTooLarge { record_bytes, max_bytes }) if record_bytes == expected.len() as u64 + 12 && max_bytes == max)
    );
    drop(dictionary);
    assert_eq!(used(&task, ceiling), 0);
    let mut invalid = Value::Null;
    for _ in 0..MAX_VALUE_DEPTH + 2 {
        invalid = Value::List(vec![invalid]);
    }
    let node = NodeRecord {
        id: NodeId(17),
        labels: BTreeSet::new(),
        properties: BTreeMap::from([("invalid".into(), invalid)]),
    };
    let mut ordinary = PropertyKeyDictionary::default();
    let expected = encode_node_with_property_spills(&node, None, Some(&mut ordinary))
        .unwrap_err()
        .to_string();
    let error = match attempt(&work, &node) {
        Err(CheckpointOperationError::Operation(error)) => error,
        _ => panic!("invalid depth must remain an ordinary codec diagnostic"),
    };
    assert_eq!(error.to_string(), expected);
    assert_eq!(used(&task, ceiling), 0);
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn checkpoint_units_canonical_record_memory_related_full_borrowed_writer_matches_ordinary_files_and_reads(
) {
    let directory = std::env::temp_dir().join(format!(
        "hawdb-record-wire-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    std::fs::create_dir(&directory).unwrap();
    let nodes = [
        source(),
        NodeRecord {
            id: NodeId(19),
            labels: BTreeSet::from([LabelId(7)]),
            properties: BTreeMap::from([(
                "inline".into(),
                Value::List((0..16).map(Value::Int).collect()),
            )]),
        },
    ];
    let rel = RelRecord {
        id: RelId(23),
        source: NodeId(17),
        target: NodeId(19),
        rel_type: RelTypeId(7),
        properties: nodes[0].properties.clone(),
    };
    let ordinary = directory.join("ordinary");
    let controlled = directory.join("controlled");
    std::fs::create_dir(&ordinary).unwrap();
    std::fs::create_dir(&controlled).unwrap();
    let ordinary_path = ordinary.join("canonical.hawdb");
    let ordinary_spill = ordinary.join("properties.hawdb");
    let _ = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
        .write_fallible_with_property_spills(
            &ordinary_path,
            ManifestGeneration(47),
            nodes.iter().cloned().map(Ok::<_, CanonicalSegmentError>),
            [Ok(rel.clone())],
            PropertySpillWriteOptions {
                artifact_path: &ordinary_spill,
                source_commit_epoch: 47,
                config: PropertySpillConfig::default(),
                descriptor_tree: tree(&ordinary),
            },
        )
        .unwrap();
    let ceiling = 16 * 1024 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling).with_io_wave_slots(1))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let work = CheckpointWorkContext::new(task.clone());
    let path = controlled.join("canonical.hawdb");
    let spill = controlled.join("properties.hawdb");
    // Whole-writer descriptor/spill construction still has separate work-unit
    // obligations. The direct record codec tests above enforce one local unit.
    let (manifest, output) = work
        .classify(|work| {
            CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
                .with_work_context(work.clone())
                .write_checkpoint_steps(
                    &path,
                    ManifestGeneration(47),
                    nodes.iter().map(|node| Ok(Some(node))),
                    [Ok(Some(&rel))],
                    PropertySpillWriteOptions {
                        artifact_path: &spill,
                        source_commit_epoch: 47,
                        config: PropertySpillConfig::default(),
                        descriptor_tree: tree(&controlled),
                    },
                )
        })
        .unwrap_or_else(failure);
    assert_eq!(
        std::fs::read(&path).unwrap(),
        std::fs::read(&ordinary_path).unwrap()
    );
    assert_eq!(
        std::fs::read(&spill).unwrap(),
        std::fs::read(&ordinary_spill).unwrap()
    );
    let cache = Arc::new(SegmentCache::new(0));
    let spills = PropertySpillReader::open(
        &spill,
        output.manifest,
        tree(&controlled),
        cache.clone(),
        StoreId(47),
        NonZeroU64::new(32 * 1024 * 1024).unwrap(),
    )
    .unwrap();
    let reader = CanonicalSegmentReader::open_with_property_spills(
        &path,
        manifest.manifest.clone(),
        cache,
        StoreId(47),
        NonZeroU64::new(32 * 1024 * 1024).unwrap(),
        spills,
    )
    .unwrap();
    for node in &nodes {
        assert_eq!(reader.get_node(node.id).unwrap().unwrap(), *node);
    }
    assert_eq!(reader.get_relationship(rel.id).unwrap().unwrap(), rel);
    drop(reader);
    drop(manifest);
    assert_eq!(used(&task, ceiling), 0);
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn retained_record_plan_finishes_wide_keys_without_restarting_first_seen_ids() {
    let ceiling = 4 * 1024 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let local = local();
    let work = CheckpointWorkContext::new(task.clone()).with_scheduler(local.clone());
    let node = NodeRecord {
        id: NodeId(17),
        labels: BTreeSet::from([LabelId(7)]),
        properties: (0..4)
            .map(|id| (format!("{id}-{}", "界🙂".repeat(36 * 1024)), Value::Int(id)))
            .collect(),
    };
    let config = CanonicalSegmentConfig::default();
    let mut reference = PropertyKeyDictionary::default();
    let expected = encode_node_with_property_spills(&node, None, Some(&mut reference)).unwrap();
    let mut dictionary = PropertyKeyDictionary::with_work_context(work.clone());
    let mut planning = None;
    let mut complete = None;
    let mut previous = 0;
    let mut attempts = 0;
    for attempt in 1..=16 {
        attempts = attempt;
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_after.store(32, Ordering::SeqCst);
        local.set_telemetry_sink(Some(probe.clone()));
        let fresh = CheckpointWorkContext::new(permit.bind_task_context(
            RuntimeTaskContext::without_deadline(probe.cancellation.clone()),
        ))
        .with_scheduler(local.clone());
        dictionary.checkpoint.as_mut().unwrap().work = fresh;
        let result = node_with_preparation(&node, None, &mut dictionary, config, &mut planning);
        probe.assert_released(&local);
        assert!(probe.completed.load(Ordering::SeqCst) <= 32);
        let prefix = planning.as_ref().unwrap().ids.len();
        assert!(prefix >= previous);
        previous = prefix;
        match result {
            Ok(bytes) => {
                complete = Some(bytes);
                break;
            }
            Err(CanonicalSegmentError::Work(CheckpointWorkError::Stopped(_))) => {}
            other => panic!("attempt={attempt}: {other:?}"),
        }
    }
    let output = complete.expect("fixed 32-unit attempts must finish retained key planning");
    assert!(attempts > 1);
    assert_eq!(&*output, expected);
    assert_eq!(planning.as_ref().unwrap().ids, [0, 1, 2, 3]);
    assert_eq!(dictionary.checkpoint.as_ref().unwrap().keys, reference.keys);
    local.set_telemetry_sink(None);
    drop(output);
    drop(planning);
    drop(dictionary);
    assert_eq!(used(&task, ceiling), 0);
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn retained_record_plan_retries_every_cpu_cut_with_identical_ids_and_bytes() {
    let ceiling = 4 * 1024 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let local = local();
    let work = CheckpointWorkContext::new(task.clone()).with_scheduler(local.clone());
    let node = NodeRecord {
        id: NodeId(17),
        labels: BTreeSet::from([LabelId(7), LabelId(8)]),
        properties: (0..8)
            .map(|id| (format!("key-{id}-界🙂"), Value::Int(id)))
            .collect(),
    };
    let config = CanonicalSegmentConfig::default();
    let mut ordinary = PropertyKeyDictionary::default();
    let expected = encode_node_with_property_spills(&node, None, Some(&mut ordinary)).unwrap();
    let baseline = Arc::new(CheckpointWorkProbe::default());
    local.set_telemetry_sink(Some(baseline.clone()));
    let mut dictionary = PropertyKeyDictionary::with_work_context(work.clone());
    let output = node_with_preparation(&node, None, &mut dictionary, config, &mut None).unwrap();
    assert_eq!(&*output, expected);
    let units = baseline.completed.load(Ordering::SeqCst);
    baseline.assert_released(&local);
    drop(output);
    drop(dictionary);
    assert!(units > 32);
    for cut in 1..=units {
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_after.store(cut, Ordering::SeqCst);
        local.set_telemetry_sink(Some(probe.clone()));
        let stopped = CheckpointWorkContext::new(permit.bind_task_context(
            RuntimeTaskContext::without_deadline(probe.cancellation.clone()),
        ))
        .with_scheduler(local.clone());
        let mut dictionary = PropertyKeyDictionary::with_work_context(stopped);
        let mut planning = None;
        assert!(matches!(
            node_with_preparation(&node, None, &mut dictionary, config, &mut planning),
            Err(CanonicalSegmentError::Work(CheckpointWorkError::Stopped(_)))
        ));
        probe.assert_released(&local);
        local.set_telemetry_sink(None);
        dictionary.checkpoint.as_mut().unwrap().work = work.clone();
        let output =
            node_with_preparation(&node, None, &mut dictionary, config, &mut planning).unwrap();
        assert_eq!(&*output, expected, "cut={cut}");
        assert_eq!(
            planning.as_ref().unwrap().ids,
            (0..8).collect::<Vec<_>>(),
            "cut={cut}"
        );
        assert_eq!(
            dictionary.checkpoint.as_ref().unwrap().keys,
            ordinary.keys,
            "cut={cut}"
        );
        drop(output);
        drop(planning);
        drop(dictionary);
        assert_eq!(used(&task, ceiling), 0);
    }
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn retained_record_body_finishes_many_properties_for_nodes_and_relationships() {
    let ceiling = 4 * 1024 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let local = local();
    let work = CheckpointWorkContext::new(task.clone()).with_scheduler(local.clone());
    let node = NodeRecord {
        id: NodeId(17),
        labels: BTreeSet::from([LabelId(7), LabelId(8)]),
        properties: (0..64)
            .map(|id| (format!("key-{id:03}-界🙂"), Value::Int(id)))
            .collect(),
    };
    let relationship = RelRecord {
        id: RelId(19),
        source: NodeId(17),
        target: NodeId(23),
        rel_type: RelTypeId(5),
        properties: node.properties.clone(),
    };
    for is_node in [true, false] {
        let mut ordinary = PropertyKeyDictionary::default();
        let expected = if is_node {
            encode_node_with_property_spills(&node, None, Some(&mut ordinary)).unwrap()
        } else {
            encode_relationship_with_property_spills(&relationship, None, Some(&mut ordinary))
                .unwrap()
        };
        let mut dictionary = PropertyKeyDictionary::with_work_context(work.clone());
        let mut planning = None;
        let mut complete = None;
        let mut previous_bytes = 0;
        let mut body_attempts = 0;
        for _ in 0..128 {
            let probe = Arc::new(CheckpointWorkProbe::default());
            probe.cancel_after.store(32, Ordering::SeqCst);
            local.set_telemetry_sink(Some(probe.clone()));
            dictionary.checkpoint.as_mut().unwrap().work =
                CheckpointWorkContext::new(permit.bind_task_context(
                    RuntimeTaskContext::without_deadline(probe.cancellation.clone()),
                ))
                .with_scheduler(local.clone());
            let result = if is_node {
                node_with_preparation(
                    &node,
                    None,
                    &mut dictionary,
                    CanonicalSegmentConfig::default(),
                    &mut planning,
                )
            } else {
                relationship_with_preparation(
                    &relationship,
                    None,
                    &mut dictionary,
                    CanonicalSegmentConfig::default(),
                    &mut planning,
                )
            };
            probe.assert_released(&local);
            assert!(probe.completed.load(Ordering::SeqCst) <= 32);
            if let Some(bytes) = planning.as_ref().unwrap().body.output.as_ref() {
                body_attempts += 1;
                assert!(bytes.len() >= previous_bytes);
                previous_bytes = bytes.len();
            }
            match result {
                Ok(bytes) => {
                    complete = Some(bytes);
                    break;
                }
                Err(CanonicalSegmentError::Work(CheckpointWorkError::Stopped(_))) => {}
                other => panic!("node={is_node}: {other:?}"),
            }
        }
        let output = complete.expect("fixed 32-unit attempts must complete record body");
        assert!(body_attempts >= 4);
        assert_eq!(&*output, expected);
        assert_eq!(dictionary.checkpoint.as_ref().unwrap().keys, ordinary.keys);
        local.set_telemetry_sink(None);
        drop(output);
        drop(planning);
        drop(dictionary);
        assert_eq!(used(&task, ceiling), 0);
    }
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn planning_reuses_bounded_buffers_handles_empty_key_and_releases_oversized_key() {
    let ceiling = 16 * 1024 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let work = CheckpointWorkContext::new(task.clone());
    let config = CanonicalSegmentConfig::default();

    let big_key = "k".repeat(MAX_REUSED_PROPERTY_KEY_BYTES + 1024);
    let nodes = [
        NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([
                (String::new(), Value::String("empty-key".into())),
                ("alpha".into(), Value::Int(1)),
                (big_key, Value::Int(2)),
                ("zeta".into(), Value::Int(3)),
            ]),
        },
        NodeRecord {
            id: NodeId(2),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([
                (String::new(), Value::Int(9)),
                ("beta".into(), Value::String("ok".into())),
            ]),
        },
    ];
    let mut expected_dict = PropertyKeyDictionary::default();
    let expected: Vec<Vec<u8>> = nodes
        .iter()
        .map(|node| encode_node_with_property_spills(node, None, Some(&mut expected_dict)).unwrap())
        .collect();

    let mut dictionary = PropertyKeyDictionary::with_work_context(work.clone());
    let mut planning = None;
    for (node, expected_bytes) in nodes.iter().zip(&expected) {
        let encoded =
            node_with_preparation(node, None, &mut dictionary, config, &mut planning).unwrap();
        assert_eq!(&*encoded, expected_bytes.as_slice());
        drop(encoded);
        let plan = planning.as_mut().expect("retained planning");
        plan.reset_for_next_record();
        // Oversized key buffer must have been released; normal small buffer stays reusable.
        for text in [&plan.previous_property, &plan.current_property]
            .into_iter()
            .flatten()
        {
            assert!(
                text.capacity() <= MAX_REUSED_PROPERTY_KEY_BYTES,
                "retained key capacity {} exceeded cap {}",
                text.capacity(),
                MAX_REUSED_PROPERTY_KEY_BYTES
            );
            assert!(text.is_empty());
        }
        assert!(plan.ids.capacity() <= MAX_REUSED_PROPERTY_IDS);
        assert!(plan.ids.is_empty());
    }
    assert_eq!(
        dictionary.checkpoint.as_ref().unwrap().keys,
        expected_dict.keys
    );
    drop(planning);
    drop(dictionary);
    assert_eq!(used(&task, ceiling), 0);
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn relationship_header_stack_buffer_matches_reference_across_varint_bounds() {
    let ceiling = 16 * 1024 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let work = CheckpointWorkContext::new(task.clone());
    let config = CanonicalSegmentConfig::default();

    let cases = [
        (0u64, 0u64, 0u32),
        (0x7f, 0x80, 0x7f),
        (0x80, 0x3fff, 0x80),
        (u64::MAX, u64::MAX, u32::MAX),
    ];
    let relationships: Vec<RelRecord> = cases
        .into_iter()
        .enumerate()
        .map(|(idx, (source, target, rel_type))| RelRecord {
            id: RelId(idx as u64 + 1),
            source: NodeId(source),
            target: NodeId(target),
            rel_type: RelTypeId(rel_type),
            properties: BTreeMap::from([("w".into(), Value::Int(idx as i64))]),
        })
        .collect();

    let mut expected_dict = PropertyKeyDictionary::default();
    let expected: Vec<Vec<u8>> = relationships
        .iter()
        .map(|rel| {
            encode_relationship_with_property_spills(rel, None, Some(&mut expected_dict)).unwrap()
        })
        .collect();

    let mut dictionary = PropertyKeyDictionary::with_work_context(work.clone());
    let mut planning = None;
    for (rel, expected_bytes) in relationships.iter().zip(&expected) {
        let encoded =
            relationship_with_preparation(rel, None, &mut dictionary, config, &mut planning)
                .unwrap();
        assert_eq!(&*encoded, expected_bytes.as_slice());
        drop(encoded);
        planning
            .as_mut()
            .expect("retained planning")
            .reset_for_next_record();
    }
    // Verify the final (max, max, max) record produced the full 25-byte header + properties.
    let (s_len, t_len, r_len) = (
        encode_varint_u64_array(u64::MAX).1,
        encode_varint_u64_array(u64::MAX).1,
        encode_varint_u32_array(u32::MAX).1,
    );
    assert_eq!(s_len + t_len + r_len, 25);
    assert_eq!(
        dictionary.checkpoint.as_ref().unwrap().keys,
        expected_dict.keys
    );
    drop(planning);
    drop(dictionary);
    assert_eq!(used(&task, ceiling), 0);
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn reused_record_body_buffer_recycles_within_cap_and_drops_oversized() {
    let ceiling = 128 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let work = CheckpointWorkContext::new(task.clone());
    let config = CanonicalSegmentConfig {
        target_segment_bytes: NonZeroU64::new(64 * 1024).unwrap(),
        max_record_bytes: NonZeroU64::new(64 * 1024).unwrap(),
    };
    let small = NodeRecord {
        id: NodeId(1),
        labels: BTreeSet::from([LabelId(1)]),
        properties: BTreeMap::from([("v".into(), Value::String("abc".into()))]),
    };
    let medium = NodeRecord {
        id: NodeId(2),
        labels: BTreeSet::from([LabelId(1)]),
        properties: BTreeMap::from([("v".into(), Value::String("m".repeat(512)))]),
    };
    let oversized = NodeRecord {
        id: NodeId(3),
        labels: BTreeSet::from([LabelId(1)]),
        properties: BTreeMap::from([(
            "v".into(),
            Value::String("x".repeat(MAX_REUSED_RECORD_BODY_BYTES + 1024)),
        )]),
    };
    let mut expected_dict = PropertyKeyDictionary::default();
    let expected = [&small, &medium, &small, &oversized, &small]
        .into_iter()
        .map(|node| encode_node_with_property_spills(node, None, Some(&mut expected_dict)).unwrap())
        .collect::<Vec<_>>();

    let mut dictionary = PropertyKeyDictionary::with_work_context(work.clone());
    let mut planning = None;

    // 1. Small record recycles its admitted buffer.
    let buf1 = node_with_preparation(&small, None, &mut dictionary, config, &mut planning).unwrap();
    assert_eq!(&*buf1, expected[0].as_slice());
    let cap1 = buf1.capacity();
    let ptr1 = buf1.as_ptr();
    assert!(cap1 <= MAX_REUSED_RECORD_BODY_BYTES);
    let plan = planning.as_mut().unwrap();
    plan.recycle_output(buf1);
    plan.reset_for_next_record();
    assert_eq!(plan.reused_output.as_ref().unwrap().capacity(), cap1);

    // 2. Same-size record reuses the exact same allocation without reallocating.
    let buf1b =
        node_with_preparation(&small, None, &mut dictionary, config, &mut planning).unwrap();
    assert_eq!(&*buf1b, expected[0].as_slice());
    assert_eq!(buf1b.as_ptr(), ptr1);
    assert_eq!(buf1b.capacity(), cap1);
    let plan = planning.as_mut().unwrap();
    plan.recycle_output(buf1b);
    plan.reset_for_next_record();

    // 3. Larger record within cap releases smaller buffer first and grows cleanly.
    let buf2 =
        node_with_preparation(&medium, None, &mut dictionary, config, &mut planning).unwrap();
    assert_eq!(&*buf2, expected[1].as_slice());
    let cap2 = buf2.capacity();
    let ptr2 = buf2.as_ptr();
    assert!(cap2 > cap1 && cap2 <= MAX_REUSED_RECORD_BODY_BYTES);
    let plan = planning.as_mut().unwrap();
    plan.recycle_output(buf2);
    plan.reset_for_next_record();

    // 4. Subsequent smaller record reuses the medium buffer directly.
    let buf3 = node_with_preparation(&small, None, &mut dictionary, config, &mut planning).unwrap();
    assert_eq!(&*buf3, expected[2].as_slice());
    assert_eq!(buf3.as_ptr(), ptr2);
    assert_eq!(buf3.capacity(), cap2);
    let plan = planning.as_mut().unwrap();
    plan.recycle_output(buf3);
    plan.reset_for_next_record();

    // 5. Oversized record (> 4 KiB) is dropped immediately upon recycle.
    let buf4 =
        node_with_preparation(&oversized, None, &mut dictionary, config, &mut planning).unwrap();
    assert_eq!(&*buf4, expected[3].as_slice());
    assert!(buf4.capacity() > MAX_REUSED_RECORD_BODY_BYTES);
    let plan = planning.as_mut().unwrap();
    plan.recycle_output(buf4);
    plan.reset_for_next_record();
    assert!(plan.reused_output.is_none());

    // 6. Explicit release_reused_output drops the retained buffer and its permit.
    let buf5 = node_with_preparation(&small, None, &mut dictionary, config, &mut planning).unwrap();
    assert_eq!(&*buf5, expected[4].as_slice());
    let plan = planning.as_mut().unwrap();
    plan.recycle_output(buf5);
    plan.reset_for_next_record();
    assert!(plan.reused_output.is_some());
    plan.release_reused_output();
    assert!(plan.reused_output.is_none());

    // 7. RecordTooLarge drops any previously retained buffer instead of leaking it.
    let buf6 = node_with_preparation(&small, None, &mut dictionary, config, &mut planning).unwrap();
    let plan = planning.as_mut().unwrap();
    plan.recycle_output(buf6);
    plan.reset_for_next_record();
    let tiny_config = CanonicalSegmentConfig {
        target_segment_bytes: NonZeroU64::new(16).unwrap(),
        max_record_bytes: NonZeroU64::new(16).unwrap(),
    };
    let err = node_with_preparation(&small, None, &mut dictionary, tiny_config, &mut planning)
        .unwrap_err();
    assert!(matches!(err, CanonicalSegmentError::RecordTooLarge { .. }));
    assert!(planning.as_ref().unwrap().reused_output.is_none());

    drop(planning);
    drop(dictionary);
    assert_eq!(used(&task, ceiling), 0);
    drop(work);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}
