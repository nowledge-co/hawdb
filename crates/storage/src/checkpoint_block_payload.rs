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

//! Record framing inside an immutable checkpoint block.
//!
//! A block payload is an ordered sequence of
//! `record key (u64 LE) | payload length (u32 LE) | record payload` frames,
//! matching the canonical segment framing so a block can carry canonical node
//! or relationship record payloads without a second record encoding. The
//! outer block header owns the codec version; this module only owns the
//! framing, key ordering and record-count consistency rules.
//!
//! The codec is intentionally independent of generation manifests, block
//! planning and the checkpoint writer. See
//! `docs/specs/BLOCK_COW_CHECKPOINT_SPEC.md`.

use crate::checkpoint_block::{BLOCK_DIGEST_BYTES, BLOCK_HEADER_BYTES, MAX_CHECKPOINT_BLOCK_BYTES};
use std::fmt::{self, Display, Formatter};

pub const CHECKPOINT_BLOCK_RECORD_PREFIX_BYTES: usize = 12;
pub const MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES: u64 =
    MAX_CHECKPOINT_BLOCK_BYTES - (BLOCK_HEADER_BYTES + BLOCK_DIGEST_BYTES) as u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointBlockRecord<'a> {
    key: u64,
    payload: &'a [u8],
}

impl<'a> CheckpointBlockRecord<'a> {
    pub const fn new(key: u64, payload: &'a [u8]) -> Self {
        Self { key, payload }
    }

    pub const fn key(&self) -> u64 {
        self.key
    }

    pub const fn payload(&self) -> &'a [u8] {
        self.payload
    }

    /// Encoded frame length, or `None` when the payload length cannot be
    /// represented by the frame.
    pub fn framed_len(&self) -> Option<u64> {
        CHECKPOINT_BLOCK_RECORD_PREFIX_BYTES
            .checked_add(self.payload.len())?
            .try_into()
            .ok()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckpointBlockPayloadError {
    Corrupt(&'static str),
    TooManyRecords { count: usize, max: u32 },
    TooLarge { bytes: u64, max: u64 },
}

impl Display for CheckpointBlockPayloadError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Corrupt(message) => formatter.write_str(message),
            Self::TooManyRecords { count, max } => write!(
                formatter,
                "checkpoint block payload contains {count} records, exceeding its {max}-record limit"
            ),
            Self::TooLarge { bytes, max } => write!(
                formatter,
                "checkpoint block payload uses {bytes} bytes, exceeding its {max}-byte limit"
            ),
        }
    }
}

impl std::error::Error for CheckpointBlockPayloadError {}

/// Encodes strictly increasing records into one block payload.
pub fn encode(
    records: &[CheckpointBlockRecord<'_>],
) -> Result<Vec<u8>, CheckpointBlockPayloadError> {
    if records.is_empty() {
        return Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block payload contains no records",
        ));
    }
    if records.len() > u32::MAX as usize {
        return Err(CheckpointBlockPayloadError::TooManyRecords {
            count: records.len(),
            max: u32::MAX,
        });
    }
    let mut total = 0u64;
    let mut previous_key = None;
    for record in records {
        validate_record(*record, previous_key)?;
        let frame_len = record
            .framed_len()
            .ok_or(CheckpointBlockPayloadError::TooLarge {
                bytes: u64::MAX,
                max: MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES,
            })?;
        total = total
            .checked_add(frame_len)
            .ok_or(CheckpointBlockPayloadError::TooLarge {
                bytes: u64::MAX,
                max: MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES,
            })?;
        if total > MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES {
            return Err(CheckpointBlockPayloadError::TooLarge {
                bytes: total,
                max: MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES,
            });
        }
        previous_key = Some(record.key());
    }

    let mut payload = Vec::with_capacity(total as usize);
    for record in records {
        write_record(&mut payload, *record)?;
    }
    Ok(payload)
}

/// Appends one record frame. Callers must validate ordering first; both the
/// payload encoder and the block planner use this helper so their framing can
/// never diverge.
pub(crate) fn write_record(
    payload: &mut Vec<u8>,
    record: CheckpointBlockRecord<'_>,
) -> Result<(), CheckpointBlockPayloadError> {
    let length = u32::try_from(record.payload().len()).map_err(|_| {
        CheckpointBlockPayloadError::TooLarge {
            bytes: u64::MAX,
            max: MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES,
        }
    })?;
    payload.extend_from_slice(&record.key().to_le_bytes());
    payload.extend_from_slice(&length.to_le_bytes());
    payload.extend_from_slice(record.payload());
    Ok(())
}

pub(crate) fn validate_record(
    record: CheckpointBlockRecord<'_>,
    previous_key: Option<u64>,
) -> Result<(), CheckpointBlockPayloadError> {
    if record.payload().is_empty() {
        return Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record payload is empty",
        ));
    }
    if previous_key.is_some_and(|previous| record.key() <= previous) {
        return Err(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record keys are not strictly increasing",
        ));
    }
    Ok(())
}

/// A validated payload view. Construction validates every frame, key ordering
/// and the declared record count, so iteration cannot fail.
#[derive(Debug, Clone, Copy)]
pub struct CheckpointBlockPayload<'a> {
    payload: &'a [u8],
    record_count: u32,
}

impl<'a> CheckpointBlockPayload<'a> {
    pub fn decode(
        payload: &'a [u8],
        declared_record_count: u32,
    ) -> Result<Self, CheckpointBlockPayloadError> {
        if declared_record_count == 0 {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block payload declares no records",
            ));
        }
        if payload.is_empty() {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block payload is empty",
            ));
        }
        if payload.len() as u64 > MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES {
            return Err(CheckpointBlockPayloadError::TooLarge {
                bytes: payload.len() as u64,
                max: MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES,
            });
        }
        let mut offset = 0usize;
        let mut previous_key = None;
        for _ in 0..declared_record_count {
            let (key, length) = read_prefix(payload, offset)?;
            if previous_key.is_some_and(|previous| key <= previous) {
                return Err(CheckpointBlockPayloadError::Corrupt(
                    "checkpoint block record keys are not strictly increasing",
                ));
            }
            if length == 0 {
                return Err(CheckpointBlockPayloadError::Corrupt(
                    "checkpoint block record payload is empty",
                ));
            }
            offset = offset
                .checked_add(CHECKPOINT_BLOCK_RECORD_PREFIX_BYTES)
                .and_then(|offset| offset.checked_add(length))
                .ok_or(CheckpointBlockPayloadError::Corrupt(
                    "checkpoint block record length overflows the payload",
                ))?;
            if offset > payload.len() {
                return Err(CheckpointBlockPayloadError::Corrupt(
                    "checkpoint block record length exceeds the payload",
                ));
            }
            previous_key = Some(key);
        }
        if offset != payload.len() {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block payload has trailing bytes",
            ));
        }
        Ok(Self {
            payload,
            record_count: declared_record_count,
        })
    }

    pub fn record_count(&self) -> u32 {
        self.record_count
    }

    pub fn records(&self) -> CheckpointBlockRecords<'a> {
        CheckpointBlockRecords {
            payload: self.payload,
            offset: 0,
            remaining: self.record_count,
        }
    }
}

fn read_prefix(payload: &[u8], offset: usize) -> Result<(u64, usize), CheckpointBlockPayloadError> {
    let end = offset
        .checked_add(CHECKPOINT_BLOCK_RECORD_PREFIX_BYTES)
        .ok_or(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record prefix overflows the payload",
        ))?;
    let prefix = payload
        .get(offset..end)
        .ok_or(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record prefix is truncated",
        ))?;
    let key = u64::from_le_bytes(
        prefix[..8]
            .try_into()
            .expect("checkpoint block record key is eight bytes"),
    );
    let length = u32::from_le_bytes(
        prefix[8..12]
            .try_into()
            .expect("checkpoint block record length is four bytes"),
    );
    Ok((key, length as usize))
}

#[derive(Debug, Clone)]
pub struct CheckpointBlockRecords<'a> {
    payload: &'a [u8],
    offset: usize,
    remaining: u32,
}

impl<'a> Iterator for CheckpointBlockRecords<'a> {
    type Item = CheckpointBlockRecord<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let (key, length) = read_prefix(self.payload, self.offset).ok()?;
        let start = self
            .offset
            .checked_add(CHECKPOINT_BLOCK_RECORD_PREFIX_BYTES)?;
        let end = start.checked_add(length)?;
        let payload = self.payload.get(start..end)?;
        self.offset = end;
        self.remaining -= 1;
        Some(CheckpointBlockRecord::new(key, payload))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.remaining as usize;
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for CheckpointBlockRecords<'_> {}

#[cfg(test)]
mod tests;
