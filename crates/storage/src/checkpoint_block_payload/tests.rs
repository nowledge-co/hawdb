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
    let expected_len = (varint_u64_len(0) + varint_u32_len(5) + 5)
        + (varint_u64_len(7) + varint_u32_len(13) + 13)
        + (varint_u64_len(u64::MAX - 7) + varint_u32_len(3) + 3);
    assert_eq!(payload.len(), expected_len);

    let decoded = CheckpointBlockPayload::decode(&payload, 3).unwrap();
    assert_eq!(decoded.record_count(), 3);
    let found: Vec<_> = decoded.records().collect();
    assert_eq!(found, records);
    assert_eq!(found[0].key(), 0);
    assert_eq!(found[0].payload(), b"first");
    assert_eq!(found[2].key(), u64::MAX);
    assert_eq!(decoded.records().len(), 3);

    // Cross multiple 64-record persisted offset index boundaries and verify
    // corrupted offset index trailer fails closed.
    let many_payloads: Vec<[u8; 3]> = (0..140u16).map(|i| [i as u8, 0x5a, 0xa5]).collect();
    let many: Vec<_> = many_payloads
        .iter()
        .enumerate()
        .map(|(i, p)| CheckpointBlockRecord::new(100 + i as u64 * 3, p.as_slice()))
        .collect();
    let encoded_many = encode(&many).unwrap();
    let decoded_many = CheckpointBlockPayload::decode(&encoded_many, many.len() as u32).unwrap();
    assert_eq!(decoded_many.records().collect::<Vec<_>>(), many);
    let mut bad_index = encoded_many.clone();
    let last = bad_index.len() - 1;
    bad_index[last] ^= 0x01;
    assert!(matches!(
        CheckpointBlockPayload::decode(&bad_index, many.len() as u32),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block offset index does not match frame boundary"
        ))
    ));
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
        CheckpointBlockPayload::decode(&payload[..1], 1),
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

    let zero_length = vec![1u8, 0u8];
    assert!(matches!(
        CheckpointBlockPayload::decode(&zero_length, 1),
        Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record payload is empty"
        ))
    ));

    let oversized = vec![1u8, 100u8, 0x5a];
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
