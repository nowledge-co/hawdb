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
use hawdb_qos::{
    IoConcurrencyBudget, LocalQosPolicy, LocalQosScheduler, RuntimeGovernor, RuntimeGovernorConfig,
    RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeTaskContext,
    RuntimeWorkRequest,
};
use std::num::NonZeroUsize;
use std::sync::{atomic::Ordering, Arc};

#[test]
fn checkpoint_units_wal_decode_actual_cursor_splits_a_batch_beyond_default_operation_limit() {
    let directory = std::env::temp_dir().join(format!(
        "hawdb-checkpoint-wal-decode-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("captured.wal");
    let operation_count = 1057;
    let entry = WalEntry {
        lsn: 17,
        op: WalOp::Batch(
            (0..operation_count)
                .map(|id| WalOp::DeleteNode {
                    id: crate::NodeId(id as u64),
                })
                .collect(),
        ),
    };
    let payload = binary::encode_binary_wal_record(&entry, 19).unwrap();
    let mut complete_file = frame::encode_binary_wal_header(23, entry.lsn);
    complete_file.extend(frame::frame_binary_wal_record(23, &payload, 0));
    std::fs::write(&path, &complete_file).unwrap();
    let ceiling = 2 * 1024 * 1024;
    let governor = RuntimeGovernor::new(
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
    );
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling).with_io_wave_slots(1))
        .unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..Default::default()
    });
    let probe = Arc::new(CheckpointWorkProbe::default());
    scheduler.set_telemetry_sink(Some(probe.clone()));
    let task = permit.bind_task_context(RuntimeTaskContext::without_deadline(
        probe.cancellation.clone(),
    ));
    let work = CheckpointWorkContext::new(task).with_scheduler(scheduler.clone());
    let mut cursor = CheckpointWalRecordCursor::open_range(
        &path,
        Some(128 * 1024),
        23,
        entry.lsn,
        frame::WAL_BINARY_FILE_HEADER_BYTES as u64,
        complete_file.len() as u64,
        &work,
    )
    .unwrap();
    let recovered = match cursor.next().unwrap() {
        CheckpointWalCursorEvent::Entry {
            entry,
            payload_len,
            payload_sha256,
            ..
        } => {
            assert_eq!(payload_len, payload.len() as u64);
            assert_eq!(payload_sha256, hawdb_integrity::sha256(&payload));
            entry
        }
        _ => panic!("the complete captured transaction must be decoded"),
    };
    assert_eq!(
        binary::encode_binary_wal_record(&recovered, 19).unwrap(),
        payload
    );
    assert!(matches!(
        cursor.next().unwrap(),
        CheckpointWalCursorEvent::Eof
    ));
    assert_eq!(std::fs::read(&path).unwrap(), complete_file);
    assert_eq!(probe.peak_units.load(Ordering::SeqCst), 1);
    assert!(
        probe.completed.load(Ordering::SeqCst) >= operation_count,
        "a 1057-operation transaction must not decode inside one dataset-sized unit; observed {} completed units",
        probe.completed.load(Ordering::SeqCst),
    );
    drop(recovered);
    drop(cursor);
    drop(work);
    probe.assert_released(&scheduler);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn checkpoint_units_wal_record_cursor_assembles_chunked_transaction_with_digest_parity() {
    let directory = std::env::temp_dir().join(format!(
        "hawdb-checkpoint-wal-chunked-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("captured-chunked.wal");
    let ops: Vec<WalOp> = (0..40u64)
        .map(|i| WalOp::CreateNode {
            id: crate::NodeId(i + 1),
            label: "Memory".into(),
            properties: std::collections::BTreeMap::from([
                ("id".into(), hawdb_core::Value::String(format!("m-{i:04}"))),
                ("content".into(), hawdb_core::Value::String("x".repeat(400))),
            ]),
        })
        .collect();
    let entry = WalEntry {
        lsn: 11,
        op: WalOp::Batch(ops.clone()),
    };
    let full_batch = binary::encode_binary_wal_record(&entry, 29).unwrap();
    let binary::EncodedWalCommit::ChunkedRecords(chunks) =
        binary::split_encoded_batch_into_chunks(full_batch, Some(4096)).unwrap()
    else {
        panic!("expected chunked WAL records for 40x400B batch under 4096B limit");
    };
    assert!(
        chunks.len() >= 4,
        "expected >=4 chunks, got {}",
        chunks.len()
    );
    for chunk in &chunks {
        assert!(chunk.len() <= 4096);
    }

    let mut file_bytes = frame::encode_binary_wal_header(24, entry.lsn);
    let mut position = 0u64;
    for chunk in &chunks {
        let framed = frame::frame_binary_wal_record(24, chunk, position);
        position += framed.len() as u64;
        file_bytes.extend_from_slice(&framed);
    }
    std::fs::write(&path, &file_bytes).unwrap();

    let WalOpenOutcome::Cursor(mut ordinary) = WalRecordCursor::open(&path, Some(4096)).unwrap()
    else {
        panic!("expected open cursor");
    };
    let (ordinary_entry, ordinary_payload_len, ordinary_sha256, ordinary_encoded_len) =
        match ordinary.next().unwrap() {
            WalCursorEvent::Entry {
                entry,
                payload_len,
                payload_sha256,
                encoded_len,
                ..
            } => (entry, payload_len, payload_sha256, encoded_len),
            _ => panic!("expected chunked Entry from ordinary cursor"),
        };
    assert!(matches!(ordinary.next().unwrap(), WalCursorEvent::Eof));
    assert_eq!(ordinary_entry.lsn, entry.lsn);
    let WalOp::Batch(ordinary_ops) = &ordinary_entry.op else {
        panic!("expected Batch");
    };
    assert_eq!(ordinary_ops.len(), ops.len());

    let ceiling = 2 * 1024 * 1024;
    let governor = RuntimeGovernor::new(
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
    );
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling).with_io_wave_slots(1))
        .unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..Default::default()
    });
    let probe = Arc::new(CheckpointWorkProbe::default());
    scheduler.set_telemetry_sink(Some(probe.clone()));
    let task = permit.bind_task_context(RuntimeTaskContext::without_deadline(
        probe.cancellation.clone(),
    ));
    let work = CheckpointWorkContext::new(task).with_scheduler(scheduler.clone());
    let mut cursor = CheckpointWalRecordCursor::open_range(
        &path,
        Some(4096),
        24,
        entry.lsn,
        frame::WAL_BINARY_FILE_HEADER_BYTES as u64,
        file_bytes.len() as u64,
        &work,
    )
    .unwrap();
    let (recovered, payloads) = match cursor.next().unwrap() {
        CheckpointWalCursorEvent::Entry {
            entry,
            commit_epoch,
            payloads,
            encoded_len,
            payload_len,
            payload_sha256,
            ..
        } => {
            assert_eq!(commit_epoch, 29);
            assert_eq!(encoded_len, ordinary_encoded_len);
            assert_eq!(payload_len, ordinary_payload_len);
            assert_eq!(payload_sha256, ordinary_sha256);
            match &payloads {
                CheckpointWalRecordPayloads::Chunked(spans) => {
                    assert_eq!(spans.len(), chunks.len());
                    assert_eq!(
                        spans.iter().map(|span| span.payload_len).sum::<u64>(),
                        ordinary_payload_len
                    );
                }
                CheckpointWalRecordPayloads::Single(_) => {
                    panic!("expected Chunked payload spans for multi-chunk transaction");
                }
            }
            (entry, payloads)
        }
        _ => panic!("expected chunked Entry from checkpoint cursor"),
    };
    assert_eq!(recovered.lsn, entry.lsn);
    let WalOp::Batch(recovered_ops) = &recovered.op else {
        panic!("expected Batch");
    };
    assert_eq!(recovered_ops.len(), ops.len());
    assert!(matches!(
        cursor.next().unwrap(),
        CheckpointWalCursorEvent::Eof
    ));
    drop(payloads);
    drop(recovered);
    drop(cursor);
    drop(work);
    probe.assert_released(&scheduler);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_wal_cursors_reject_sequence_corruption_and_report_incomplete_chunks_as_torn_tail() {
    let directory = std::env::temp_dir().join(format!(
        "hawdb-chunked-wal-corruption-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    std::fs::create_dir(&directory).unwrap();
    let ops: Vec<WalOp> = (0..30u64)
        .map(|i| WalOp::CreateNode {
            id: crate::NodeId(i + 1),
            label: "Memory".into(),
            properties: std::collections::BTreeMap::from([
                ("id".into(), hawdb_core::Value::String(format!("m-{i:04}"))),
                ("content".into(), hawdb_core::Value::String("x".repeat(400))),
            ]),
        })
        .collect();
    let full_batch = binary::encode_binary_wal_record(
        &WalEntry {
            lsn: 5,
            op: WalOp::Batch(ops),
        },
        13,
    )
    .unwrap();
    let binary::EncodedWalCommit::ChunkedRecords(chunks) =
        binary::split_encoded_batch_into_chunks(full_batch, Some(4096)).unwrap()
    else {
        panic!("expected chunked records");
    };
    assert!(chunks.len() >= 3);

    let write_wal = |name: &str, payloads: &[Vec<u8>]| -> std::path::PathBuf {
        let path = directory.join(name);
        let mut bytes = frame::encode_binary_wal_header(9, 5);
        let mut pos = 0u64;
        for payload in payloads {
            let framed = frame::frame_binary_wal_record(9, payload, pos);
            pos += framed.len() as u64;
            bytes.extend_from_slice(&framed);
        }
        std::fs::write(&path, &bytes).unwrap();
        path
    };

    let check_both_corrupt = |name: &str, payloads: &[Vec<u8>]| {
        let path = write_wal(name, payloads);
        let len = std::fs::metadata(&path).unwrap().len();
        let WalOpenOutcome::Cursor(mut ordinary) =
            WalRecordCursor::open(&path, Some(4096)).unwrap()
        else {
            panic!("{name}: expected cursor");
        };
        assert!(
            matches!(ordinary.next().unwrap(), WalCursorEvent::Corrupt { .. }),
            "{name}: ordinary cursor must report Corrupt"
        );
        let ceiling = 2 * 1024 * 1024;
        let governor = RuntimeGovernor::new(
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
        );
        let permit = governor
            .try_admit(RuntimeWorkRequest::background_maintenance(ceiling).with_io_wave_slots(1))
            .unwrap();
        let scheduler = LocalQosScheduler::new(LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(1),
            ..Default::default()
        });
        let probe = Arc::new(CheckpointWorkProbe::default());
        scheduler.set_telemetry_sink(Some(probe.clone()));
        let task = permit.bind_task_context(RuntimeTaskContext::without_deadline(
            probe.cancellation.clone(),
        ));
        let work = CheckpointWorkContext::new(task).with_scheduler(scheduler.clone());
        let mut ckpt = CheckpointWalRecordCursor::open_range(
            &path,
            Some(4096),
            9,
            5,
            frame::WAL_BINARY_FILE_HEADER_BYTES as u64,
            len,
            &work,
        )
        .unwrap();
        assert!(
            matches!(
                ckpt.next().unwrap(),
                CheckpointWalCursorEvent::Corrupt { .. }
            ),
            "{name}: checkpoint cursor must report Corrupt"
        );
        drop(ckpt);
        drop(work);
        probe.assert_released(&scheduler);
        drop(permit);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    };

    // 1. Orphan BATCH_COMMIT without preceding chunks.
    check_both_corrupt("orphan_commit.wal", &[chunks.last().unwrap().clone()]);

    // 2. Non-zero starting chunk_index.
    let mut bad_start = chunks[0].clone();
    bad_start[21..25].copy_from_slice(&1u32.to_le_bytes());
    check_both_corrupt("bad_start.wal", &[bad_start]);

    // 3. Gap in chunk_index (dropped chunk 1).
    let mut dropped_middle = vec![chunks[0].clone()];
    dropped_middle.extend_from_slice(&chunks[2..]);
    check_both_corrupt("dropped_middle.wal", &dropped_middle);

    // 4. Mismatched LSN on chunk 1.
    let mut bad_lsn = chunks.clone();
    bad_lsn[1][0..8].copy_from_slice(&99u64.to_le_bytes());
    check_both_corrupt("bad_lsn.wal", &bad_lsn);

    // 5. Mismatched commit_epoch on final commit chunk.
    let mut bad_epoch = chunks.clone();
    let last = bad_epoch.len() - 1;
    bad_epoch[last][9..17].copy_from_slice(&999u64.to_le_bytes());
    check_both_corrupt("bad_epoch.wal", &bad_epoch);

    // 6. Regular SINGLE record interrupting an open chunked transaction.
    let single = binary::encode_binary_wal_record(
        &WalEntry {
            lsn: 6,
            op: WalOp::DeleteNode {
                id: crate::NodeId(1),
            },
        },
        14,
    )
    .unwrap();
    check_both_corrupt("interrupted.wal", &[chunks[0].clone(), single]);

    // 7. Incomplete chunked transaction (missing final COMMIT chunk) is TornTail
    // anchored at chunk 0's start offset.
    let torn_path = write_wal("incomplete.wal", &chunks[..chunks.len() - 1]);
    let WalOpenOutcome::Cursor(mut ordinary) =
        WalRecordCursor::open(&torn_path, Some(4096)).unwrap()
    else {
        panic!("expected cursor");
    };
    match ordinary.next().unwrap() {
        WalCursorEvent::TornTail {
            valid_prefix_len, ..
        } => assert_eq!(valid_prefix_len, frame::WAL_BINARY_FILE_HEADER_BYTES as u64),
        _ => panic!("incomplete chunked txn must report TornTail"),
    }

    std::fs::remove_dir_all(directory).unwrap();
}
