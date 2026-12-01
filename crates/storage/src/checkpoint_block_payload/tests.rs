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

fn record(key: u64, payload: &'static [u8]) -> CheckpointBlockRecord<'static> {
    CheckpointBlockRecord::new(key, payload)
}

#[test]
fn roundtrips_ordered_records() {
    let records = [
        record(0, b"first"),
        record(7, b"second record"),
        record(u64::MAX, &[0xff, 0x00, 0x7f]),
    ];
    let payload = encode(&records).unwrap();
    assert_eq!(
        payload.len(),
        CHECKPOINT_BLOCK_RECORD_PREFIX_BYTES * 3 + 5 + 13 + 3
    );

    let decoded = CheckpointBlockPayload::decode(&payload, 3).unwrap();
    assert_eq!(decoded.record_count(), 3);
    let found: Vec<_> = decoded.records().collect();
    assert_eq!(found, records);
    assert_eq!(found[0].key(), 0);
    assert_eq!(found[0].payload(), b"first");
    assert_eq!(found[2].key(), u64::MAX);
    assert_eq!(decoded.records().len(), 3);
}

#[test]
fn rejects_empty_and_unordered_records() {
    assert!(matches!(
        encode(&[]),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block payload contains no records"
        ))
    ));
    assert!(matches!(
        encode(&[record(1, b"")]),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record payload is empty"
        ))
    ));
    for records in [
        [record(2, b"a"), record(2, b"b")],
        [record(2, b"a"), record(1, b"b")],
    ] {
        assert!(matches!(
            encode(&records),
            Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block record keys are not strictly increasing"
            ))
        ));
    }
}

#[test]
fn rejects_record_count_mismatch() {
    let payload = encode(&[record(1, b"a"), record(2, b"b")]).unwrap();
    assert!(matches!(
        CheckpointBlockPayload::decode(&payload, 0),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block payload declares no records"
        ))
    ));
    assert!(matches!(
        CheckpointBlockPayload::decode(&payload, 1),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block payload has trailing bytes"
        ))
    ));
    assert!(matches!(
        CheckpointBlockPayload::decode(&payload, 3),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record prefix is truncated"
        ))
    ));
}

#[test]
fn rejects_truncated_frames_and_trailing_bytes() {
    let payload = encode(&[record(1, b"record payload")]).unwrap();
    assert!(matches!(
        CheckpointBlockPayload::decode(&payload[..11], 1),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record prefix is truncated"
        ))
    ));
    assert!(matches!(
        CheckpointBlockPayload::decode(&payload[..payload.len() - 1], 1),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record length exceeds the payload"
        ))
    ));
    assert!(matches!(
        CheckpointBlockPayload::decode(&[payload.as_slice(), b"x"].concat(), 1),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block payload has trailing bytes"
        ))
    ));

    let mut zero_length = Vec::new();
    zero_length.extend_from_slice(&1u64.to_le_bytes());
    zero_length.extend_from_slice(&0u32.to_le_bytes());
    assert!(matches!(
        CheckpointBlockPayload::decode(&zero_length, 1),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record payload is empty"
        ))
    ));

    let mut oversized = Vec::new();
    oversized.extend_from_slice(&1u64.to_le_bytes());
    oversized.extend_from_slice(&100u32.to_le_bytes());
    oversized.push(0x5a);
    assert!(matches!(
        CheckpointBlockPayload::decode(&oversized, 1),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record length exceeds the payload"
        ))
    ));
}

#[test]
fn rejects_payloads_above_the_block_maximum() {
    let oversized = vec![0x5a; MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES as usize + 1];
    assert!(matches!(
        encode(&[CheckpointBlockRecord::new(1, &oversized)]),
        Err(CheckpointBlockPayloadError::TooLarge { .. })
    ));
    assert!(matches!(
        CheckpointBlockPayload::decode(&oversized, 1),
        Err(CheckpointBlockPayloadError::TooLarge { .. })
    ));
}
