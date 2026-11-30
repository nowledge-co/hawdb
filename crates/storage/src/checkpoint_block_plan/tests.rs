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
use crate::checkpoint_block::{
    decode, BLOCK_DIGEST_BYTES, BLOCK_HEADER_BYTES, MAX_CHECKPOINT_BLOCK_BYTES,
    MIN_CHECKPOINT_BLOCK_BYTES,
};
use crate::checkpoint_block_payload::CheckpointBlockPayload;

fn record(key: u64, payload: &'static [u8]) -> CheckpointBlockRecord<'static> {
    CheckpointBlockRecord::new(key, payload)
}

fn config(bucket_keys: u64, target_block_bytes: u64) -> CheckpointBlockPlanConfig {
    CheckpointBlockPlanConfig {
        bucket_keys: NonZeroU64::new(bucket_keys).unwrap(),
        target_block_bytes: NonZeroU64::new(target_block_bytes).unwrap(),
        spill_namespace: None,
    }
}

fn digest(byte: u8) -> Sha256Digest {
    Sha256Digest::from_bytes([byte; SHA256_BYTES])
}

fn plan_records(
    kind: CheckpointBlockKind,
    records: &[(u64, &[u8])],
    config: CheckpointBlockPlanConfig,
) -> CheckpointBlockPlan {
    plan_blocks(
        kind,
        records
            .iter()
            .map(|(key, payload)| CheckpointBlockRecord::new(*key, payload)),
        config,
    )
    .unwrap()
}

fn decoded_payload(block: &PlannedCheckpointBlock) -> CheckpointBlockPayload<'_> {
    let decoded = decode(block.encoded()).unwrap();
    CheckpointBlockPayload::decode(decoded.payload(), decoded.header().record_count).unwrap()
}

fn keys(block: &PlannedCheckpointBlock) -> Vec<u64> {
    decoded_payload(block)
        .records()
        .map(|record| record.key())
        .collect()
}

#[test]
fn plans_stable_buckets_and_parts() {
    let plan = plan_records(
        CheckpointBlockKind::CanonicalNodes,
        &[
            (0, b"a"),
            (1, b"bb"),
            (2, b"ccc"),
            (4, b"dddd"),
            (5, b"eeeee"),
            (9, b"ffffff"),
        ],
        config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
    );
    assert_eq!(plan.kind(), CheckpointBlockKind::CanonicalNodes);
    assert_eq!(plan.len(), 3);
    assert!(!plan.is_empty());

    let expected = [(0, 3, 3), (4, 7, 2), (8, 11, 1)];
    for (block, (bucket_start, bucket_end, record_count)) in plan.blocks().iter().zip(expected) {
        let entry = block.entry();
        assert_eq!(entry.kind, CheckpointBlockKind::CanonicalNodes);
        assert_eq!(entry.bucket_start, bucket_start);
        assert_eq!(entry.bucket_end, bucket_end);
        assert_eq!(entry.part, 0);
        assert_eq!(entry.record_count, record_count);
        assert_eq!(entry.spill_namespace, None);

        let decoded = decode(block.encoded()).unwrap();
        let header = decoded.header();
        assert_eq!(header.kind, entry.kind);
        assert_eq!(header.bucket_start, entry.bucket_start);
        assert_eq!(header.bucket_end, entry.bucket_end);
        assert_eq!(header.part, entry.part);
        assert_eq!(header.record_count, entry.record_count);
        assert_eq!(header.payload_len, decoded.payload().len() as u64);
        assert_eq!(entry.block, decoded.object_reference());
        assert_eq!(entry.block.byte_length, block.encoded().len() as u64);
        assert_eq!(decoded_payload(block).record_count(), record_count);
    }
    assert_eq!(keys(&plan.blocks()[0]), vec![0, 1, 2]);
    assert_eq!(keys(&plan.blocks()[1]), vec![4, 5]);
    assert_eq!(keys(&plan.blocks()[2]), vec![9]);
    assert_eq!(plan.blocks()[0].entry().first_key, 0);
    assert_eq!(plan.blocks()[0].entry().last_key, 2);
    assert_eq!(plan.blocks()[1].entry().first_key, 4);
    assert_eq!(plan.blocks()[1].entry().last_key, 5);
    assert_eq!(plan.blocks()[2].entry().first_key, 9);
    assert_eq!(plan.blocks()[2].entry().last_key, 9);
    assert_eq!(plan.table().unwrap().len(), 3);
}

#[test]
fn splits_oversized_buckets_into_contiguous_parts() {
    let target = (BLOCK_HEADER_BYTES + BLOCK_DIGEST_BYTES + 22 * 2) as u64;
    let plan = plan_records(
        CheckpointBlockKind::CanonicalRelationships,
        &[(0, b"0123456789"), (1, b"0123456789"), (2, b"0123456789")],
        config(8, target),
    );
    assert_eq!(plan.kind(), CheckpointBlockKind::CanonicalRelationships);
    assert_eq!(plan.len(), 2);
    let expected = [(0, 7, 0, 2), (0, 7, 1, 1)];
    for (block, (bucket_start, bucket_end, part, record_count)) in
        plan.blocks().iter().zip(expected)
    {
        let entry = block.entry();
        assert_eq!(entry.kind, CheckpointBlockKind::CanonicalRelationships);
        assert_eq!(entry.bucket_start, bucket_start);
        assert_eq!(entry.bucket_end, bucket_end);
        assert_eq!(entry.part, part);
        assert_eq!(entry.record_count, record_count);
    }
    assert_eq!(keys(&plan.blocks()[0]), vec![0, 1]);
    assert_eq!(keys(&plan.blocks()[1]), vec![2]);
    assert_eq!(plan.blocks()[0].entry().first_key, 0);
    assert_eq!(plan.blocks()[0].entry().last_key, 1);
    assert_eq!(plan.blocks()[1].entry().first_key, 2);
    assert_eq!(plan.blocks()[1].entry().last_key, 2);
    assert_eq!(plan.table().unwrap().len(), 2);
}

#[test]
fn single_record_may_exceed_the_soft_target() {
    let target = MIN_CHECKPOINT_BLOCK_BYTES;
    let payload = [0x5a; 200];
    let plan = plan_records(
        CheckpointBlockKind::CanonicalNodes,
        &[(0, &payload)],
        config(8, target),
    );
    assert_eq!(plan.len(), 1);
    let encoded = plan.blocks()[0].encoded();
    assert_eq!(
        encoded.len() as u64,
        (BLOCK_HEADER_BYTES + BLOCK_DIGEST_BYTES) as u64 + 12 + payload.len() as u64
    );
    assert!(encoded.len() as u64 > target);
    assert!(encoded.len() as u64 <= MAX_CHECKPOINT_BLOCK_BYTES);
    assert_eq!(keys(&plan.blocks()[0]), vec![0]);
}

#[test]
fn enforces_the_exact_maximum_record_size() {
    let max_payload =
        MAX_CHECKPOINT_BLOCK_BYTES as usize - BLOCK_HEADER_BYTES - BLOCK_DIGEST_BYTES - 12;
    let payload = vec![0x5a; max_payload];
    let plan = plan_records(
        CheckpointBlockKind::CanonicalNodes,
        &[(0, &payload)],
        config(8, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
    );
    assert_eq!(
        plan.blocks()[0].encoded().len() as u64,
        MAX_CHECKPOINT_BLOCK_BYTES
    );

    let oversized = vec![0x5a; max_payload + 1];
    let error = plan_blocks(
        CheckpointBlockKind::CanonicalNodes,
        [CheckpointBlockRecord::new(0, &oversized)],
        config(8, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
    )
    .unwrap_err();
    assert!(matches!(
        error,
        CheckpointBlockPlanError::RecordTooLarge {
            record_bytes,
            max_bytes: MAX_CHECKPOINT_BLOCK_BYTES,
        } if record_bytes == MAX_CHECKPOINT_BLOCK_BYTES + 1
    ));
}

#[test]
fn saturates_the_final_bucket_endpoint() {
    let plan = plan_records(
        CheckpointBlockKind::CanonicalNodes,
        &[(u64::MAX, b"x")],
        config(6, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
    );
    let entry = plan.blocks()[0].entry();
    assert_eq!(entry.bucket_start, u64::MAX - 3);
    assert_eq!(entry.bucket_end, u64::MAX);
    assert_eq!(
        decode(plan.blocks()[0].encoded())
            .unwrap()
            .header()
            .bucket_end,
        u64::MAX
    );
}

#[test]
fn changing_one_bucket_keeps_other_bucket_identities() {
    let plan_config = config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES);
    let base = plan_records(
        CheckpointBlockKind::CanonicalNodes,
        &[
            (0, b"a"),
            (1, b"b"),
            (2, b"c"),
            (3, b"d"),
            (4, b"e"),
            (5, b"f"),
        ],
        plan_config,
    );
    assert_eq!(base.len(), 2);

    let deleted = plan_records(
        CheckpointBlockKind::CanonicalNodes,
        &[(0, b"a"), (2, b"c"), (3, b"d"), (4, b"e"), (5, b"f")],
        plan_config,
    );
    assert_ne!(
        base.blocks()[0].entry().block,
        deleted.blocks()[0].entry().block
    );
    assert_eq!(
        base.blocks()[1].entry().block,
        deleted.blocks()[1].entry().block
    );

    let inserted = plan_records(
        CheckpointBlockKind::CanonicalNodes,
        &[
            (0, b"a"),
            (1, b"b"),
            (2, b"c"),
            (3, b"d"),
            (4, b"e"),
            (5, b"f"),
            (6, b"g"),
        ],
        plan_config,
    );
    assert_eq!(
        base.blocks()[0].entry().block,
        inserted.blocks()[0].entry().block
    );
    assert_ne!(
        base.blocks()[1].entry().block,
        inserted.blocks()[1].entry().block
    );

    let appended = plan_records(
        CheckpointBlockKind::CanonicalNodes,
        &[
            (0, b"a"),
            (1, b"b"),
            (2, b"c"),
            (3, b"d"),
            (4, b"e"),
            (5, b"f"),
            (100, b"g"),
        ],
        plan_config,
    );
    assert_eq!(appended.len(), 3);
    assert_eq!(
        base.blocks()[0].entry().block,
        appended.blocks()[0].entry().block
    );
    assert_eq!(
        base.blocks()[1].entry().block,
        appended.blocks()[1].entry().block
    );
}

#[test]
fn plans_adjacent_bucket_boundaries() {
    let plan = plan_records(
        CheckpointBlockKind::CanonicalNodes,
        &[(1023, b"a"), (1024, b"b")],
        config(1024, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
    );
    assert_eq!(plan.len(), 2);
    assert_eq!(plan.blocks()[0].entry().bucket_start, 0);
    assert_eq!(plan.blocks()[0].entry().bucket_end, 1023);
    assert_eq!(plan.blocks()[1].entry().bucket_start, 1024);
    assert_eq!(plan.blocks()[1].entry().bucket_end, 2047);
}

#[test]
fn empty_input_plans_no_blocks() {
    let plan = plan_blocks(
        CheckpointBlockKind::CanonicalNodes,
        std::iter::empty(),
        config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
    )
    .unwrap();
    assert!(plan.is_empty());
    assert_eq!(plan.len(), 0);
    assert!(plan.table().unwrap().is_empty());
}

#[test]
fn binds_the_spill_namespace() {
    let mut spill = config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES);
    spill.spill_namespace = Some(digest(9));
    let with_spill = plan_records(
        CheckpointBlockKind::CanonicalRelationships,
        &[(0, b"a"), (1, b"b")],
        spill,
    );
    let entry = with_spill.blocks()[0].entry();
    assert_eq!(entry.spill_namespace, Some(digest(9)));
    assert_eq!(
        decode(with_spill.blocks()[0].encoded())
            .unwrap()
            .header()
            .spill_namespace,
        Some(digest(9))
    );

    let without_spill = plan_records(
        CheckpointBlockKind::CanonicalRelationships,
        &[(0, b"a"), (1, b"b")],
        config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
    );
    assert_ne!(entry.block, without_spill.blocks()[0].entry().block);
}

#[test]
fn rejects_invalid_configuration() {
    for target in [
        MIN_CHECKPOINT_BLOCK_BYTES - 1,
        MAX_CHECKPOINT_BLOCK_BYTES + 1,
    ] {
        let error = plan_blocks(
            CheckpointBlockKind::CanonicalNodes,
            std::iter::empty(),
            config(4, target),
        )
        .unwrap_err();
        assert!(matches!(error, CheckpointBlockPlanError::Corrupt(_)));
    }
    let mut empty_spill = config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES);
    empty_spill.spill_namespace = Some(digest(0));
    let error = plan_blocks(
        CheckpointBlockKind::CanonicalNodes,
        std::iter::empty(),
        empty_spill,
    )
    .unwrap_err();
    assert!(matches!(error, CheckpointBlockPlanError::Corrupt(_)));
}

#[test]
fn rejects_unsupported_block_kinds() {
    for kind in [
        CheckpointBlockKind::Adjacency,
        CheckpointBlockKind::PropertyProjection,
    ] {
        let error = plan_blocks(
            kind,
            std::iter::empty(),
            config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            CheckpointBlockPlanError::UnsupportedKind(found) if found == kind
        ));
    }
}

#[test]
fn rejects_unordered_records() {
    for records in [
        vec![record(2, b"a"), record(2, b"b")],
        vec![record(1024, b"a"), record(3, b"b")],
    ] {
        let error = plan_blocks(
            CheckpointBlockKind::CanonicalNodes,
            records,
            config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            CheckpointBlockPlanError::Payload(
                checkpoint_block_payload::CheckpointBlockPayloadError::Corrupt(
                    "checkpoint block record keys are not strictly increasing"
                )
            )
        ));
    }
}

#[test]
fn rejects_empty_record_payloads() {
    for records in [
        vec![record(0, b"")],
        vec![record(0, b"a"), record(1, b"")],
        vec![record(0, b""), record(1, b"b")],
        vec![record(0, b"a"), record(4, b"")],
    ] {
        let error = plan_blocks(
            CheckpointBlockKind::CanonicalNodes,
            records,
            config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            CheckpointBlockPlanError::Payload(
                checkpoint_block_payload::CheckpointBlockPayloadError::Corrupt(
                    "checkpoint block record payload is empty"
                )
            )
        ));
    }
}

#[test]
fn planner_error_stops_the_stream() {
    let mut planner = CheckpointBlockPlanner::new(
        CheckpointBlockKind::CanonicalNodes,
        [record(0, b"a"), record(1, b"")].into_iter(),
        config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
    )
    .unwrap();
    assert!(matches!(
        planner.next(),
        Some(Err(CheckpointBlockPlanError::Payload(
            checkpoint_block_payload::CheckpointBlockPayloadError::Corrupt(_)
        )))
    ));
    assert!(planner.next().is_none());
}

#[test]
fn streams_blocks_without_draining_the_input() {
    use std::cell::Cell;

    let records: Vec<(u64, &'static [u8])> = (0..1000)
        .map(|key| (key, b"payload" as &'static [u8]))
        .collect();
    let consumed = Cell::new(0usize);
    let iterator = records.iter().map(|(key, payload)| {
        consumed.set(consumed.get() + 1);
        CheckpointBlockRecord::new(*key, payload)
    });
    let mut planner = CheckpointBlockPlanner::new(
        CheckpointBlockKind::CanonicalNodes,
        iterator,
        config(4, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES),
    )
    .unwrap();

    let first = planner.next().unwrap().unwrap();
    assert_eq!(first.entry().bucket_start, 0);
    assert_eq!(first.entry().bucket_end, 3);
    assert_eq!(
        consumed.get(),
        5,
        "one lookahead record detects the bucket change"
    );
    assert!(consumed.get() < records.len());
    assert!(planner.buffered_payload_bytes() < DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES);

    let mut count = 1usize;
    for block in planner {
        block.unwrap();
        count += 1;
    }
    assert_eq!(count, 250);
    assert_eq!(consumed.get(), records.len());
}

#[test]
fn keeps_only_one_part_in_flight() {
    let target = (BLOCK_HEADER_BYTES + BLOCK_DIGEST_BYTES + 22 * 2) as u64;
    let mut planner = CheckpointBlockPlanner::new(
        CheckpointBlockKind::CanonicalRelationships,
        [
            record(0, b"0123456789"),
            record(1, b"0123456789"),
            record(2, b"0123456789"),
            record(3, b"0123456789"),
            record(4, b"0123456789"),
            record(5, b"0123456789"),
        ]
        .into_iter(),
        config(8, target),
    )
    .unwrap();

    let mut parts = Vec::new();
    while let Some(block) = planner.next() {
        let block = block.unwrap();
        assert!(planner.buffered_payload_bytes() < target);
        parts.push(block);
    }
    assert_eq!(planner.buffered_payload_bytes(), 0);
    assert_eq!(parts.len(), 3);
    for (index, part) in parts.iter().enumerate() {
        assert_eq!(part.entry().part, index as u32);
        assert_eq!(part.entry().record_count, 2);
        assert_eq!(keys(part), vec![index as u64 * 2, index as u64 * 2 + 1]);
    }
}
