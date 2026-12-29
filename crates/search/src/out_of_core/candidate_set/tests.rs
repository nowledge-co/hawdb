// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::build_memory::{
    read::{tests::governor, QueryIoScope, ReadAdmission, ReadPermit},
    BuildMemory,
};
use hawdb_qos::RuntimeWorkRequest;
use hawdb_storage::{file_descriptors::ProjectFileDescriptors, file_io::SourceDirectory};

struct Directory(PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(in crate::out_of_core) fn with_query(
    work: impl FnOnce(&Path, &ProjectFileDescriptors, &BuildMemory, QueryContext<'_>, &ScratchDirectory),
) {
    with_query_memory(4 << 20, work)
}

pub(in crate::out_of_core) fn with_query_memory(
    memory_bytes: u64,
    work: impl FnOnce(&Path, &ProjectFileDescriptors, &BuildMemory, QueryContext<'_>, &ScratchDirectory),
) {
    let directory = Directory(crate::test_temp_dir().join(format!(
        "candidate-spill-{}",
        hawdb_core::generate_uuidv7().unwrap()
    )));
    std::fs::create_dir(&directory.0).unwrap();
    let project =
        ProjectFileDescriptors::acquire_with_capacity_limit(&directory.0, 64, true).unwrap();
    let parent = SourceDirectory::capture(&directory.0, &project.io_context()).unwrap();
    let governor = governor();
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(memory_bytes).with_io_wave_slots(1))
        .unwrap();
    let task = permit.bind_task_context(hawdb_core::RuntimeTaskContext::with_timeout(
        std::time::Duration::from_secs(10),
    ));
    let memory = BuildMemory::new(&task).unwrap();
    let admission = ReadAdmission {
        memory: &memory,
        task: &task,
        permit: ReadPermit::Governed(&permit),
    };
    let mut stage = generation_writer::StageDirectory::create_captured(
        &directory.0,
        &parent,
        &memory,
        &task,
        Some(&admission),
    )
    .unwrap();
    stage.reserve_disk(1 << 20);
    let scratch = stage.scratch_directory().unwrap();
    let scope = QueryIoScope::acquire(&task).unwrap();
    let context = QueryContext {
        memory: &memory.spool,
        task: &task,
        execution: Some(&permit),
        io_scope: Some(&scope),
    };
    assert_eq!(governor.snapshot().active_background_io_slots, 1);
    work(&directory.0, &project, &memory, context, &scratch);
    drop(scope);
    drop(scratch);
    drop(stage);
    assert_eq!(memory.ledger.snapshot().used_bytes, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    drop(memory);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn captured_candidate_spill_uses_original_fd_domain_and_one_query_io_slot() {
    with_query(|root, project, _, context, scratch| {
        let diagnostic = root.join("not-a-directory");
        std::fs::write(&diagnostic, b"preserve").unwrap();
        let config = SearchOutOfCoreConfig {
            spill_directory: diagnostic.clone(),
            ..Default::default()
        };
        let before = project.metrics();
        let ready = std::sync::Barrier::new(2);
        let release = std::sync::Barrier::new(2);
        std::thread::scope(|threads| {
            threads.spawn(|| {
                let grant = project
                    .reserve(before.limit - before.open - before.reserved)
                    .unwrap();
                ready.wait();
                release.wait();
                drop(grant);
            });
            ready.wait();
            let result = SpillFile::create(&config, Some(context), Some(scratch), true);
            release.wait();
            let error = result.err().expect("original project is full");
            assert!(matches!(error, HawDBError::FileDescriptors(_)), "{error:?}");
        });
        let foreign_task = context.task.clone();
        let error = SpillFile::create(
            &config,
            Some(QueryContext {
                task: &foreign_task,
                ..context
            }),
            Some(scratch),
            true,
        )
        .err()
        .expect("scope belongs to exact original task");
        assert!(matches!(error, HawDBError::Execution(_)), "{error:?}");
        let mut file = SpillFile::create(&config, Some(context), Some(scratch), true).unwrap();
        assert_eq!(project.metrics().open, before.open + 1);
        file.write_all(b"private candidates").unwrap();
        file.sync_all().unwrap();
        let mut bytes = [0; 18];
        file.read_exact_at(0, &mut bytes).unwrap();
        assert_eq!(&bytes, b"private candidates");
        assert_eq!(std::fs::read(diagnostic).unwrap(), b"preserve");
        drop(file);
        assert_eq!(project.metrics().open, before.open);
    });
}

fn set<'a>(context: QueryContext<'a>, scratch: &'a ScratchDirectory) -> SpilledCandidateSet<'a> {
    let mut file =
        SpillFile::create(&Default::default(), Some(context), Some(scratch), true).unwrap();
    let mut blocks = Vec::new();
    let mut offset = 0;
    for (segment_id, id) in ["a", "b"].into_iter().enumerate() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(id.len() as u32).to_le_bytes());
        bytes.extend_from_slice(id.as_bytes());
        bytes.extend_from_slice(&(segment_id as u64).to_le_bytes());
        file.write_all(&bytes).unwrap();
        blocks.push(CandidateBlock {
            layer: 0,
            segment_id: segment_id as u64,
            first_document_id: id,
            last_document_id: id,
            offset,
            length: bytes.len() as u64,
            cardinality: 1,
        });
        offset += bytes.len() as u64;
    }
    file.sync_all().unwrap();
    SpilledCandidateSet {
        file,
        blocks,
        cardinality: 2,
        max_block_bytes: 1024,
        cache: Mutex::new(CacheState::default()),
        _memory: None,
    }
}

#[test]
fn candidate_cache_refusal_keeps_previous_cache_and_refunds_new_block() {
    with_query(|_, _, memory, context, scratch| {
        let baseline = memory.ledger.snapshot().used_bytes;
        let set = set(context, scratch);
        let mut metrics = SearchOutOfCoreMetrics::default();
        assert!(set.contains("a", &mut metrics).unwrap());
        let cached = memory.ledger.snapshot().used_bytes;
        let blocked = context
            .memory
            .reserve(context.memory.available_bytes())
            .unwrap();
        assert!(matches!(
            set.contains("b", &mut metrics),
            Err(HawDBError::ResourceBudgetExceeded(_))
        ));
        assert!(set.contains("a", &mut metrics).unwrap());
        assert_eq!(metrics.candidate_block_reads, 1);
        drop(blocked);
        assert_eq!(memory.ledger.snapshot().used_bytes, cached);
        assert!(set.contains("b", &mut metrics).unwrap());
        assert_eq!(metrics.candidate_block_reads, 2);
        drop(set);
        assert_eq!(memory.ledger.snapshot().used_bytes, baseline);
    });
}

#[test]
#[cfg(feature = "vector-search")]
fn candidate_ordinals_over_working_budget_are_a_typed_refusal() {
    with_query(|_, _, _, context, scratch| {
        let set = set(context, scratch);
        let mut metrics = SearchOutOfCoreMetrics::default();
        let (_, _, required) = set.vector_allowlist_layout(0).unwrap();
        // One byte short of the allowlist and its largest block is a resource
        // refusal naming the option the caller says bound it (#1767).
        let Err(error) = set.vector_ordinals_for_layer(
            0,
            required - 1,
            hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes,
            Some(context.task),
            &mut metrics,
        ) else {
            panic!("an allowlist over its working budget was admitted");
        };
        match error {
            HawDBError::ResourceBudgetExceeded(details) => {
                assert_eq!(
                    details.resource,
                    hawdb_core::ResourceBudgetKind::MemoryBytes
                );
                assert_eq!(details.requested, required);
                assert_eq!(details.budget, required - 1);
                assert_eq!(
                    details.budget_option,
                    hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes
                );
            }
            other => panic!("{other:?}"),
        }
    });
}

#[test]
#[cfg(feature = "vector-search")]
fn candidate_ordinals_keep_funding_after_spill_closes() {
    with_query(|_, _, memory, context, scratch| {
        let baseline = memory.ledger.snapshot().used_bytes;
        let set = set(context, scratch);
        let mut metrics = SearchOutOfCoreMetrics::default();
        let ordinals = set
            .vector_ordinals_for_layer(
                0,
                1024,
                hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxVectorSearchWorkingBytes,
                Some(context.task),
                &mut metrics,
            )
            .unwrap();
        assert_eq!(ordinals.values, [0, 1]);
        drop(set);
        assert_eq!(
            memory.ledger.snapshot().used_bytes,
            baseline + ordinals.capacity() * size_of::<u64>()
        );
        drop(ordinals);
        assert_eq!(memory.ledger.snapshot().used_bytes, baseline);
    });
}

#[test]
fn cancelled_candidate_spill_retains_funded_debt_until_fresh_original_cleanup() {
    let directory = Directory(crate::test_temp_dir().join(format!(
        "candidate-spill-cancel-{}",
        hawdb_core::generate_uuidv7().unwrap()
    )));
    #[cfg(unix)]
    let moved = Directory(directory.0.with_extension("moved"));
    std::fs::create_dir(&directory.0).unwrap();
    let project = ProjectFileDescriptors::acquire(&directory.0, 64).unwrap();
    let parent = SourceDirectory::capture(&directory.0, &project.io_context()).unwrap();
    let governor = governor();
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(4 << 20).with_io_wave_slots(1))
        .unwrap();
    let task = permit.bind_task_context(Default::default());
    let memory = BuildMemory::new(&task).unwrap();
    let admission = ReadAdmission {
        memory: &memory,
        task: &task,
        permit: ReadPermit::Governed(&permit),
    };
    let mut stage = generation_writer::StageDirectory::create_captured(
        &directory.0,
        &parent,
        &memory,
        &task,
        Some(&admission),
    )
    .unwrap();
    stage.reserve_disk(1024);
    let scratch = stage.scratch_directory().unwrap();
    let scope = QueryIoScope::acquire(&task).unwrap();
    let context = QueryContext {
        memory: &memory.spool,
        task: &task,
        execution: Some(&permit),
        io_scope: Some(&scope),
    };
    let mut file =
        SpillFile::create(&Default::default(), Some(context), Some(&scratch), true).unwrap();
    file.write_all(b"retained private bytes").unwrap();
    task.cancellation().cancel();
    assert!(matches!(
        file.write_all(b"refused"),
        Err(HawDBError::RuntimeTaskStopped(_))
    ));
    drop(file);
    drop(scope);
    drop(scratch);
    drop(stage);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    assert!(governor.snapshot().admitted_memory_bytes > 0);
    assert!(memory.ledger.snapshot().used_bytes > 0);
    let report = SearchOutOfCoreGenerationWriter::retry_staging_cleanup(&directory.0, 1).unwrap();
    assert_eq!(report.pending_stages, 1);
    assert_eq!(report.blocked_stages, 1);
    assert_eq!(report.reserved_disk_bytes, 1024);
    #[cfg(unix)]
    {
        std::fs::rename(&directory.0, &moved.0).unwrap();
        std::fs::create_dir(&directory.0).unwrap();
        std::fs::write(directory.0.join("foreign"), b"preserve").unwrap();
    }
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(4 << 20).with_io_wave_slots(1))
        .unwrap();
    let task = permit.bind_task_context(Default::default());
    let report =
        SearchOutOfCoreGenerationWriter::retry_staging_cleanup_with_context(&directory.0, 1, &task)
            .unwrap();
    assert_eq!(report.pending_stages, 0);
    assert_eq!(report.removed_stages, 1);
    assert_eq!(memory.ledger.snapshot().used_bytes, 0);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    #[cfg(unix)]
    {
        assert_eq!(
            std::fs::read(directory.0.join("foreign")).unwrap(),
            b"preserve"
        );
        assert_eq!(std::fs::read_dir(&moved.0).unwrap().count(), 0);
    }
    drop(parent);
    assert_eq!(project.metrics().open, 0);
}

#[test]
fn visibility_only_all_vector_candidate_scan_skips_metadata_blocks() {
    let dir = Directory(crate::test_temp_dir().join(format!(
        "candidate-vec-head-{}",
        hawdb_core::generate_uuidv7().unwrap()
    )));
    std::fs::create_dir(&dir.0).unwrap();
    let row = |id: u64, seed: f32| crate::SearchProjectionRow {
        kind: crate::SearchProjectionKind::Memory,
        external_id: format!("{id:04}"),
        title: format!("doc {id}"),
        body: format!("body {id}"),
        embedding: Some(vec![seed, 1.0 - seed, 0.5, 0.25]),
        source_id: None,
        metadata: BTreeMap::from([("team".to_string(), "alpha".to_string())]),
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&dir.0, Default::default()).unwrap();
    let mut expected_ids = BTreeSet::new();
    for id in 0..8u64 {
        let doc = row(id, (id as f32 + 1.0) / 10.0).into_document();
        expected_ids.insert(doc.id.clone());
        writer.push(doc).unwrap();
    }
    writer.finish().unwrap();

    // Update doc 1 and delete doc 2 so visibility retractions are non-empty.
    let updated = row(1, 0.9);
    expected_ids.remove("memory:0002");
    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        crate::SearchProjectionDelta {
            upserts: vec![updated],
            deletes: vec!["memory:0002".to_string()],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    drop(reader);

    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert!(!reader.visibility.is_empty());
    let empty_filters = BTreeMap::new();
    let predicates =
        hawdb_optimizer_predicate::SearchPredicateSet::from_metadata_filters(&empty_filters)
            .unwrap();
    let mut report = SearchPredicatePushdownReport::default();
    let mut metrics = SearchOutOfCoreMetrics::default();
    let set = reader
        .build_candidate_set(
            CandidateFilter {
                predicates: &predicates,
                typed_predicates: None,
                eligible: None,
                overlay: None,
            },
            &mut report,
            &mut metrics,
            None,
            None,
            super::super::query_output::Memory(None),
        )
        .unwrap();
    assert_eq!(metrics.metadata_segment_bytes_read, 0);
    assert!(metrics.vector_segment_bytes_read > 0);
    let actual_ids = set
        .entries_for_test()
        .into_iter()
        .map(|(_, _, id, ordinal)| {
            assert!(ordinal.is_some());
            id
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(actual_ids, expected_ids);
}

#[test]
#[cfg(feature = "vector-search")]
fn candidate_block_reads_reuse_single_buffer_across_multiple_blocks() {
    with_query(|_, _, memory, context, scratch| {
        let baseline = memory.ledger.snapshot().used_bytes;
        let mut buffer = BlockBuffer::default();
        let first_ptr = buffer.prepare(18, Some(context)).unwrap().as_ptr();
        let shrunk_ptr = buffer.prepare(14, Some(context)).unwrap().as_ptr();
        assert_eq!(shrunk_ptr, first_ptr);
        let regrown_ptr = buffer.prepare(16, Some(context)).unwrap().as_ptr();
        assert_eq!(regrown_ptr, first_ptr);
        assert_eq!(buffer.values.capacity(), 18);
        assert_eq!(memory.ledger.snapshot().used_bytes, baseline + 18);
        let larger = buffer.prepare(24, Some(context)).unwrap();
        assert_eq!(larger.len(), 24);
        assert_eq!(buffer.values.capacity(), 24);
        assert_eq!(memory.ledger.snapshot().used_bytes, baseline + 24);
        drop(buffer);
        assert_eq!(memory.ledger.snapshot().used_bytes, baseline);

        let mut file =
            SpillFile::create(&Default::default(), Some(context), Some(scratch), true).unwrap();
        let ids = ["a", "bbbbb", "ccc", "dddddddddd"];
        let mut blocks = Vec::new();
        let mut offset = 0u64;
        let mut total_bytes = 0u64;
        for (segment_id, id) in ids.into_iter().enumerate() {
            let mut bytes = Vec::new();
            bytes.extend_from_slice(&(id.len() as u32).to_le_bytes());
            bytes.extend_from_slice(id.as_bytes());
            bytes.extend_from_slice(&(segment_id as u64).to_le_bytes());
            file.write_all(&bytes).unwrap();
            blocks.push(CandidateBlock {
                layer: 0,
                segment_id: segment_id as u64,
                first_document_id: id,
                last_document_id: id,
                offset,
                length: bytes.len() as u64,
                cardinality: 1,
            });
            offset += bytes.len() as u64;
            total_bytes += bytes.len() as u64;
        }
        file.sync_all().unwrap();
        let set = SpilledCandidateSet {
            file,
            blocks,
            cardinality: ids.len(),
            max_block_bytes: 1024,
            cache: Mutex::new(CacheState::default()),
            _memory: None,
        };
        let mut metrics = SearchOutOfCoreMetrics::default();
        let (_, max_block_bytes, required) = set.vector_allowlist_layout(0).unwrap();
        assert_eq!(max_block_bytes, (4 + ids[3].len() + 8) as u64);
        let ordinals = set
            .vector_ordinals_for_layer(
                0,
                required,
                hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxVectorSearchWorkingBytes,
                Some(context.task),
                &mut metrics,
            )
            .unwrap();
        assert_eq!(ordinals.values, [0, 1, 2, 3]);
        assert_eq!(metrics.candidate_block_reads, ids.len() as u64);
        assert_eq!(metrics.candidate_bytes_read, total_bytes);
        for id in ids {
            assert!(set.contains(id, &mut metrics).unwrap());
        }
        assert!(!set.contains("zzz", &mut metrics).unwrap());
        assert_eq!(metrics.candidate_block_reads, (ids.len() * 2) as u64);
        assert_eq!(metrics.candidate_bytes_read, total_bytes * 2);
        drop(set);
        assert_eq!(
            memory.ledger.snapshot().used_bytes,
            baseline + ordinals.capacity() * size_of::<u64>()
        );
        drop(ordinals);
        assert_eq!(memory.ledger.snapshot().used_bytes, baseline);
    });
}

#[test]
fn encoded_capacity_target_respects_estimate_limit_budget_and_overflow() {
    // First entry with known count sizes once to avoid doubling reallocs.
    assert_eq!(
        encoded_capacity_target(true, 0, 25, 25, Some(256), 1 << 20, Some(1 << 20)),
        6_400
    );
    // Clamped to max_candidate_block_bytes.
    assert_eq!(
        encoded_capacity_target(true, 0, 25, 25, Some(256), 1_000, Some(1 << 20)),
        1_000
    );
    // Oversized single entry still reaches caller's block-limit refusal.
    assert_eq!(
        encoded_capacity_target(true, 0, 120, 120, Some(10), 100, Some(1 << 20)),
        120
    );
    // Tight budget caps overestimate to available_bytes without failing early.
    assert_eq!(
        encoded_capacity_target(true, 0, 25, 25, Some(256), 1 << 20, Some(100)),
        100
    );
    // When available < required, pass required so admission refuses cleanly.
    assert_eq!(
        encoded_capacity_target(true, 0, 25, 25, Some(256), 1 << 20, Some(10)),
        25
    );
    // Multiplication overflow falls back to doubling safely.
    assert_eq!(
        encoded_capacity_target(true, 32, 25, 64, Some(usize::MAX), 1 << 20, None),
        64
    );
    // Non-empty buffer keeps doubling bounded by limit.
    assert_eq!(
        encoded_capacity_target(false, 100, 25, 110, Some(1_000), 180, Some(1 << 20)),
        180
    );
    // Unadmitted query (available_bytes = None) uses exact estimate bounded by limit.
    assert_eq!(
        encoded_capacity_target(true, 0, 25, 25, Some(32), 1 << 20, None),
        800
    );
}

#[test]
fn encoded_candidate_block_presize_preserves_bytes_and_tight_budget_admission() {
    let dir = Directory(crate::test_temp_dir().join(format!(
        "candidate-presize-{}",
        hawdb_core::generate_uuidv7().unwrap()
    )));
    std::fs::create_dir(&dir.0).unwrap();
    let row = |id: u64| crate::SearchProjectionRow {
        kind: crate::SearchProjectionKind::Memory,
        external_id: format!("{id:06}"),
        title: format!("doc {id}"),
        body: format!("body {id}"),
        embedding: Some(vec![(id as f32 + 1.0) / 100.0, 0.5, 0.25, 0.125]),
        source_id: None,
        metadata: BTreeMap::from([("bucket".to_string(), format!("b{}", id % 4))]),
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&dir.0, Default::default()).unwrap();
    for id in 0..64u64 {
        writer.push(row(id).into_document()).unwrap();
    }
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();

    // Indexed postings path produces exact sorted entries and identical bytes.
    let filters = BTreeMap::from([("bucket".to_string(), "b1".to_string())]);
    let predicates =
        hawdb_optimizer_predicate::SearchPredicateSet::from_metadata_filters(&filters).unwrap();
    let mut report = SearchPredicatePushdownReport::default();
    let mut metrics = SearchOutOfCoreMetrics::default();
    let set = reader
        .build_candidate_set(
            CandidateFilter {
                predicates: &predicates,
                typed_predicates: None,
                eligible: None,
                overlay: None,
            },
            &mut report,
            &mut metrics,
            None,
            None,
            super::super::query_output::Memory(None),
        )
        .unwrap();
    let entries = set.entries_for_test();
    assert_eq!(entries.len(), 16);
    assert_eq!(entries[0].2, "memory:000001");
    assert_eq!(entries[15].2, "memory:000061");

    // Admitted query path under tight memory settles ledger usage to 0.
    with_query(|_, _, memory, context, scratch| {
        let baseline = memory.ledger.snapshot().used_bytes;
        let mut report = SearchPredicatePushdownReport::default();
        let mut metrics = SearchOutOfCoreMetrics::default();
        let admitted = reader
            .build_candidate_set(
                CandidateFilter {
                    predicates: &predicates,
                    typed_predicates: None,
                    eligible: None,
                    overlay: None,
                },
                &mut report,
                &mut metrics,
                Some(context),
                Some(scratch),
                super::super::query_output::Memory(None),
            )
            .unwrap();
        assert_eq!(admitted.entries_for_test(), entries);
        drop(admitted);
        assert_eq!(memory.ledger.snapshot().used_bytes, baseline);
    });
}
