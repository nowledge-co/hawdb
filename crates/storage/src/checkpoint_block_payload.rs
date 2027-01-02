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
//! A block payload is an ordered sequence of compact varint record frames
//! (`varint_u64(key or delta) | varint_u32(payload length) | record payload`)
//! followed by a persisted `u32` LE offset index trailer for every 64th record,
//! matching the canonical segment framing so a block can carry canonical node
//! or relationship record payloads without a second record encoding. The
//! outer block header owns the codec version; this module only owns the
//! framing, key ordering and record-count consistency rules.
//!
//! The codec is intentionally independent of generation manifests, block
//! planning and the checkpoint writer. See
//! `docs/specs/BLOCK_COW_CHECKPOINT_SPEC.md`.

use crate::canonical::SEGMENT_OFFSET_INDEX_STRIDE;
use crate::checkpoint_block::{BLOCK_DIGEST_BYTES, BLOCK_HEADER_BYTES, MAX_CHECKPOINT_BLOCK_BYTES};
use std::fmt::{self, Display, Formatter};

/// Maximum varint prefix size per record (`varint_u64` <= 10 bytes + `varint_u32` <= 5 bytes).
pub const CHECKPOINT_BLOCK_RECORD_PREFIX_BYTES: usize = 15;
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

    /// Encoded frame length when written as an un-delta-encoded record (or upper
    /// bound when written after a previous key), or `None` when the payload
    /// length cannot be represented by the frame.
    pub fn framed_len(&self) -> Option<u64> {
        self.framed_len_at(0, None)
    }

    /// Exact encoded frame length for this record at `record_index` after
    /// `previous_key`, excluding any persisted offset index trailer entry.
    pub(crate) fn framed_len_at(
        &self,
        record_index: u32,
        previous_key: Option<u64>,
    ) -> Option<u64> {
        let payload_len = u32::try_from(self.payload.len()).ok()?;
        let encoded_key = if record_index.is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE) {
            self.key
        } else {
            self.key.checked_sub(previous_key?)?
        };
        let prefix_len = varint_u64_len(encoded_key) + varint_u32_len(payload_len);
        prefix_len.checked_add(self.payload.len())?.try_into().ok()
    }
}

pub(crate) const fn offset_index_entries(record_count: u32) -> usize {
    (record_count.saturating_sub(1) / SEGMENT_OFFSET_INDEX_STRIDE) as usize
}

pub(crate) const fn varint_u64_len(value: u64) -> usize {
    if value == 0 {
        1
    } else {
        (64 - value.leading_zeros() as usize).div_ceil(7)
    }
}

pub(crate) const fn varint_u32_len(value: u32) -> usize {
    if value == 0 {
        1
    } else {
        (32 - value.leading_zeros() as usize).div_ceil(7)
    }
}

fn push_varint_u64(output: &mut Vec<u8>, mut value: u64) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        output.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn push_varint_u32(output: &mut Vec<u8>, mut value: u32) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        output.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn read_varint_u64(payload: &[u8], offset: &mut usize) -> Result<u64, CheckpointBlockPayloadError> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let Some(&byte) = payload.get(*offset) else {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block record prefix is truncated",
            ));
        };
        *offset += 1;
        if shift == 63 && byte > 1 {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block record prefix overflows u64",
            ));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
        if shift >= 64 {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block record prefix overflows u64",
            ));
        }
    }
}

fn read_varint_u32(payload: &[u8], offset: &mut usize) -> Result<u32, CheckpointBlockPayloadError> {
    let mut value = 0u32;
    let mut shift = 0u32;
    loop {
        let Some(&byte) = payload.get(*offset) else {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block record prefix is truncated",
            ));
        };
        *offset += 1;
        if shift == 28 && byte > 0x0f {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block record length overflows u32",
            ));
        }
        value |= u32::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
        if shift >= 32 {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block record length overflows u32",
            ));
        }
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
    let record_count =
        u32::try_from(records.len()).map_err(|_| CheckpointBlockPayloadError::TooManyRecords {
            count: records.len(),
            max: u32::MAX,
        })?;
    let mut total = (offset_index_entries(record_count) as u64)
        .checked_mul(4)
        .ok_or(CheckpointBlockPayloadError::TooLarge {
            bytes: u64::MAX,
            max: MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES,
        })?;
    let mut previous_key = None;
    for (index, record) in records.iter().enumerate() {
        validate_record(*record, previous_key)?;
        let frame_len = record.framed_len_at(index as u32, previous_key).ok_or(
            CheckpointBlockPayloadError::TooLarge {
                bytes: u64::MAX,
                max: MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES,
            },
        )?;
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
    let mut offset_index = Vec::with_capacity(offset_index_entries(record_count));
    let mut previous_key = None;
    for (index, record) in records.iter().enumerate() {
        write_record(
            &mut payload,
            &mut offset_index,
            *record,
            index as u32,
            previous_key,
        )?;
        previous_key = Some(record.key());
    }
    append_offset_index(&mut payload, &offset_index);
    debug_assert_eq!(payload.len(), total as usize);
    Ok(payload)
}

/// Appends one record frame. Callers must validate ordering first; both the
/// payload encoder and the block planner use this helper so their framing can
/// never diverge.
pub(crate) fn write_record(
    payload: &mut Vec<u8>,
    offset_index: &mut Vec<u32>,
    record: CheckpointBlockRecord<'_>,
    record_index: u32,
    previous_key: Option<u64>,
) -> Result<(), CheckpointBlockPayloadError> {
    let length = u32::try_from(record.payload().len()).map_err(|_| {
        CheckpointBlockPayloadError::TooLarge {
            bytes: u64::MAX,
            max: MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES,
        }
    })?;
    if record_index > 0 && record_index.is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE) {
        let offset =
            u32::try_from(payload.len()).map_err(|_| CheckpointBlockPayloadError::TooLarge {
                bytes: payload.len() as u64,
                max: MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES,
            })?;
        offset_index.push(offset);
    }
    let encoded_key = if record_index.is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE) {
        record.key()
    } else {
        let previous = previous_key.ok_or(CheckpointBlockPayloadError::Corrupt(
            "checkpoint block record missing previous key for delta",
        ))?;
        record
            .key()
            .checked_sub(previous)
            .filter(|delta| *delta > 0)
            .ok_or(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block record keys are not strictly increasing",
            ))?
    };
    push_varint_u64(payload, encoded_key);
    push_varint_u32(payload, length);
    payload.extend_from_slice(record.payload());
    Ok(())
}

pub(crate) fn append_offset_index(payload: &mut Vec<u8>, offset_index: &[u32]) {
    for &offset in offset_index {
        payload.extend_from_slice(&offset.to_le_bytes());
    }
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

/// A validated payload view. Construction validates every frame, key ordering,
/// persisted offset index and the declared record count, so iteration cannot
/// fail.
#[derive(Debug, Clone, Copy)]
pub struct CheckpointBlockPayload<'a> {
    frames: &'a [u8],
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
        let index_entries = offset_index_entries(declared_record_count);
        let index_bytes =
            index_entries
                .checked_mul(4)
                .ok_or(CheckpointBlockPayloadError::Corrupt(
                    "checkpoint block offset index overflows usize",
                ))?;
        if index_bytes > payload.len() {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block offset index is truncated",
            ));
        }
        let frames_end = payload.len() - index_bytes;
        let frames = &payload[..frames_end];
        let index_trailer = &payload[frames_end..];
        let mut offset = 0usize;
        let mut previous_key: Option<u64> = None;
        for record_index in 0..declared_record_count {
            if record_index > 0 && record_index.is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE) {
                let slot = ((record_index / SEGMENT_OFFSET_INDEX_STRIDE) - 1) as usize;
                let expected_offset = u32::from_le_bytes(
                    index_trailer[slot * 4..slot * 4 + 4]
                        .try_into()
                        .expect("offset index entry is four bytes"),
                ) as usize;
                if offset != expected_offset {
                    return Err(CheckpointBlockPayloadError::Corrupt(
                        "checkpoint block offset index does not match frame boundary",
                    ));
                }
            }
            let raw_key = read_varint_u64(frames, &mut offset)?;
            let key = if record_index.is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE) {
                if previous_key.is_some_and(|previous| raw_key <= previous) {
                    return Err(CheckpointBlockPayloadError::Corrupt(
                        "checkpoint block record keys are not strictly increasing",
                    ));
                }
                raw_key
            } else {
                if raw_key == 0 {
                    return Err(CheckpointBlockPayloadError::Corrupt(
                        "checkpoint block record keys are not strictly increasing",
                    ));
                }
                previous_key
                    .expect("non-anchor record has previous key")
                    .checked_add(raw_key)
                    .ok_or(CheckpointBlockPayloadError::Corrupt(
                        "checkpoint block record key overflows u64",
                    ))?
            };
            let length = read_varint_u32(frames, &mut offset)? as usize;
            if length == 0 {
                return Err(CheckpointBlockPayloadError::Corrupt(
                    "checkpoint block record payload is empty",
                ));
            }
            offset = offset
                .checked_add(length)
                .ok_or(CheckpointBlockPayloadError::Corrupt(
                    "checkpoint block record length overflows the payload",
                ))?;
            if offset > frames_end {
                return Err(CheckpointBlockPayloadError::Corrupt(
                    "checkpoint block record length exceeds the payload",
                ));
            }
            previous_key = Some(key);
        }
        if offset != frames_end {
            return Err(CheckpointBlockPayloadError::Corrupt(
                "checkpoint block payload has trailing bytes",
            ));
        }
        Ok(Self {
            frames,
            record_count: declared_record_count,
        })
    }

    pub fn record_count(&self) -> u32 {
        self.record_count
    }

    pub fn records(&self) -> CheckpointBlockRecords<'a> {
        CheckpointBlockRecords {
            frames: self.frames,
            offset: 0,
            index: 0,
            remaining: self.record_count,
            previous_key: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CheckpointBlockRecords<'a> {
    frames: &'a [u8],
    offset: usize,
    index: u32,
    remaining: u32,
    previous_key: Option<u64>,
}

impl<'a> Iterator for CheckpointBlockRecords<'a> {
    type Item = CheckpointBlockRecord<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let raw_key = read_varint_u64(self.frames, &mut self.offset).ok()?;
        let key = if self.index.is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE) {
            raw_key
        } else {
            self.previous_key?.checked_add(raw_key)?
        };
        let length = read_varint_u32(self.frames, &mut self.offset).ok()? as usize;
        let end = self.offset.checked_add(length)?;
        let payload = self.frames.get(self.offset..end)?;
        self.offset = end;
        self.index += 1;
        self.remaining -= 1;
        self.previous_key = Some(key);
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
