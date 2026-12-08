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

//! Deterministic block planning for block-level COW checkpoint generations.
//!
//! The planner assigns canonical records to stable ID buckets, splits an
//! oversized bucket into contiguous parts and encodes each part through the
//! immutable block codec. It returns the block bytes and the matching
//! [`CheckpointBlockTable`] entries; it does not publish, select or reclaim
//! blocks. Publication integration remains in #2020.
//!
//! Bucket boundaries depend only on the record key and the configured bucket
//! width, never on the current data set. Inserting, updating or deleting a
//! record therefore changes only its bucket's blocks.
//!
//! See `docs/specs/BLOCK_COW_CHECKPOINT_SPEC.md`.

use crate::checkpoint_block::{
    self, CheckpointBlockKind, CheckpointBlockSpec, BLOCK_DIGEST_BYTES, BLOCK_FORMAT_VERSION,
    BLOCK_HEADER_BYTES, DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES, MAX_CHECKPOINT_BLOCK_BYTES,
    MIN_CHECKPOINT_BLOCK_BYTES,
};
use crate::checkpoint_block_payload::{self, CheckpointBlockRecord};
use crate::checkpoint_block_table::{
    CheckpointBlockEntry, CheckpointBlockTable, CheckpointBlockTableError,
};
use crate::immutable_object::{ObjectKind, ObjectReference};
use hawdb_integrity::{Sha256Digest, SHA256_BYTES};
use std::fmt::{self, Display, Formatter};
use std::num::NonZeroU64;

/// Provisional writer policy: one stable bucket covers 1,024 record keys, so a
/// fully rewritten bucket stays near the default block target for records of
/// roughly one to two KiB. Bucket size is a writer policy and may change
/// without changing block identity rules; readers must not assume it.
pub const DEFAULT_CHECKPOINT_BLOCK_BUCKET_KEYS: u64 = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointBlockPlanConfig {
    /// Number of consecutive record keys assigned to one stable bucket.
    pub bucket_keys: NonZeroU64,
    /// Soft target for one encoded block. A single record is never split, so a
    /// block may exceed this target but never the block codec maximum.
    pub target_block_bytes: NonZeroU64,
    /// Immutable spill namespace every block in this plan was encoded against.
    pub spill_namespace: Option<Sha256Digest>,
}

impl Default for CheckpointBlockPlanConfig {
    fn default() -> Self {
        Self {
            bucket_keys: NonZeroU64::new(DEFAULT_CHECKPOINT_BLOCK_BUCKET_KEYS)
                .expect("default checkpoint block bucket width is non-zero"),
            target_block_bytes: NonZeroU64::new(DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES)
                .expect("default checkpoint block target is non-zero"),
            spill_namespace: None,
        }
    }
}

impl CheckpointBlockPlanConfig {
    fn validate(&self) -> Result<(), CheckpointBlockPlanError> {
        if !(MIN_CHECKPOINT_BLOCK_BYTES..=MAX_CHECKPOINT_BLOCK_BYTES)
            .contains(&self.target_block_bytes.get())
        {
            return Err(CheckpointBlockPlanError::Corrupt(
                "checkpoint block target size is outside the supported block bounds",
            ));
        }
        if self
            .spill_namespace
            .is_some_and(|digest| digest.as_bytes() == &[0; SHA256_BYTES])
        {
            return Err(CheckpointBlockPlanError::Corrupt(
                "checkpoint block plan has an empty spill namespace",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedCheckpointBlock {
    entry: CheckpointBlockEntry,
    encoded: Vec<u8>,
}

impl PlannedCheckpointBlock {
    pub fn entry(&self) -> &CheckpointBlockEntry {
        &self.entry
    }

    pub fn encoded(&self) -> &[u8] {
        &self.encoded
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointBlockPlan {
    kind: CheckpointBlockKind,
    blocks: Vec<PlannedCheckpointBlock>,
}

impl CheckpointBlockPlan {
    pub fn kind(&self) -> CheckpointBlockKind {
        self.kind
    }

    pub fn blocks(&self) -> &[PlannedCheckpointBlock] {
        &self.blocks
    }

    pub fn entries(&self) -> impl Iterator<Item = &CheckpointBlockEntry> {
        self.blocks.iter().map(PlannedCheckpointBlock::entry)
    }

    pub fn len(&self) -> usize {
        self.blocks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// Builds the ordered block table for this plan. A mixed generation table
    /// is built from the entries of each plan in block-kind order.
    pub fn table(&self) -> Result<CheckpointBlockTable, CheckpointBlockPlanError> {
        CheckpointBlockTable::new(self.entries().cloned().collect()).map_err(Into::into)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckpointBlockPlanError {
    UnsupportedKind(CheckpointBlockKind),
    Corrupt(&'static str),
    RecordTooLarge { record_bytes: u64, max_bytes: u64 },
    Block(checkpoint_block::CheckpointBlockError),
    Payload(checkpoint_block_payload::CheckpointBlockPayloadError),
    Table(CheckpointBlockTableError),
}

impl Display for CheckpointBlockPlanError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedKind(kind) => write!(
                formatter,
                "checkpoint block planning does not support {} blocks",
                kind.as_str()
            ),
            Self::Corrupt(message) => formatter.write_str(message),
            Self::RecordTooLarge {
                record_bytes,
                max_bytes,
            } => write!(
                formatter,
                "checkpoint block record uses {record_bytes} bytes, exceeding {max_bytes}"
            ),
            Self::Block(error) => Display::fmt(error, formatter),
            Self::Payload(error) => Display::fmt(error, formatter),
            Self::Table(error) => Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for CheckpointBlockPlanError {}

impl From<checkpoint_block::CheckpointBlockError> for CheckpointBlockPlanError {
    fn from(error: checkpoint_block::CheckpointBlockError) -> Self {
        Self::Block(error)
    }
}

impl From<checkpoint_block_payload::CheckpointBlockPayloadError> for CheckpointBlockPlanError {
    fn from(error: checkpoint_block_payload::CheckpointBlockPayloadError) -> Self {
        Self::Payload(error)
    }
}

impl From<CheckpointBlockTableError> for CheckpointBlockPlanError {
    fn from(error: CheckpointBlockTableError) -> Self {
        Self::Table(error)
    }
}

/// Plans canonical node or relationship blocks for strictly increasing
/// records and collects every block. The returned plan owns all encoded block
/// bytes, so planning a large stream should use [`CheckpointBlockPlanner`],
/// which keeps only one part in flight.
pub fn plan_blocks<'a, I>(
    kind: CheckpointBlockKind,
    records: I,
    config: CheckpointBlockPlanConfig,
) -> Result<CheckpointBlockPlan, CheckpointBlockPlanError>
where
    I: IntoIterator<Item = CheckpointBlockRecord<'a>>,
{
    let mut planner = CheckpointBlockPlanner::new(kind, records.into_iter(), config)?;
    let mut blocks = Vec::new();
    for block in &mut planner {
        blocks.push(block?);
    }
    Ok(CheckpointBlockPlan { kind, blocks })
}

/// Bounded, fallible block producer.
///
/// The planner retains only the in-flight part payload and yields each finished
/// block to the caller, so a caller that publishes or drops a block before
/// requesting the next one keeps peak retained bytes near one block target.
/// An error stops the iterator; a later `next` returns `None`.
pub struct CheckpointBlockPlanner<I> {
    kind: CheckpointBlockKind,
    records: I,
    config: CheckpointBlockPlanConfig,
    previous_key: Option<u64>,
    pending: Option<PendingBlock>,
    done: bool,
}

impl<I> CheckpointBlockPlanner<I> {
    pub fn new(
        kind: CheckpointBlockKind,
        records: I,
        config: CheckpointBlockPlanConfig,
    ) -> Result<Self, CheckpointBlockPlanError> {
        config.validate()?;
        if !matches!(
            kind,
            CheckpointBlockKind::CanonicalNodes | CheckpointBlockKind::CanonicalRelationships
        ) {
            return Err(CheckpointBlockPlanError::UnsupportedKind(kind));
        }
        Ok(Self {
            kind,
            records,
            config,
            previous_key: None,
            pending: None,
            done: false,
        })
    }

    pub fn kind(&self) -> CheckpointBlockKind {
        self.kind
    }

    /// Payload bytes held for the in-flight part. Finished blocks are never
    /// retained by the planner.
    pub fn buffered_payload_bytes(&self) -> u64 {
        self.pending
            .as_ref()
            .map_or(0, |pending| pending.payload.len() as u64)
    }

    fn flush(&mut self) -> Result<Option<PlannedCheckpointBlock>, CheckpointBlockPlanError> {
        self.pending
            .take()
            .map(|pending| pending.finish(self.kind, self.config.spill_namespace))
            .transpose()
    }

    fn push(
        &mut self,
        record: CheckpointBlockRecord<'_>,
    ) -> Result<Option<PlannedCheckpointBlock>, CheckpointBlockPlanError> {
        checkpoint_block_payload::validate_record(record, self.previous_key)?;
        self.previous_key = Some(record.key());

        let frame_len = record
            .framed_len()
            .ok_or(CheckpointBlockPlanError::RecordTooLarge {
                record_bytes: u64::MAX,
                max_bytes: MAX_CHECKPOINT_BLOCK_BYTES,
            })?;
        let record_block_bytes = ((BLOCK_HEADER_BYTES + BLOCK_DIGEST_BYTES) as u64)
            .checked_add(frame_len)
            .ok_or(CheckpointBlockPlanError::RecordTooLarge {
                record_bytes: u64::MAX,
                max_bytes: MAX_CHECKPOINT_BLOCK_BYTES,
            })?;
        if record_block_bytes > MAX_CHECKPOINT_BLOCK_BYTES {
            return Err(CheckpointBlockPlanError::RecordTooLarge {
                record_bytes: record_block_bytes,
                max_bytes: MAX_CHECKPOINT_BLOCK_BYTES,
            });
        }

        let bucket_keys = self.config.bucket_keys.get();
        let target_bytes = self.config.target_block_bytes.get();
        let bucket_start = record.key() / bucket_keys * bucket_keys;
        let bucket_end = bucket_start.saturating_add(bucket_keys - 1);

        let mut finished = None;
        if self
            .pending
            .as_ref()
            .is_some_and(|current| current.bucket_start != bucket_start)
        {
            finished = self.flush()?;
        }
        if let Some(current) = self.pending.as_ref()
            && current.encoded_len_with(record)? > target_bytes
        {
            let done = self.flush()?.expect("pending checkpoint block");
            let next_part =
                done.entry
                    .part
                    .checked_add(1)
                    .ok_or(CheckpointBlockPlanError::Corrupt(
                        "checkpoint block part ordinal overflow",
                    ))?;
            debug_assert!(finished.is_none());
            finished = Some(done);
            self.pending = Some(PendingBlock::new(bucket_start, bucket_end, next_part));
        }
        if self.pending.is_none() {
            self.pending = Some(PendingBlock::new(bucket_start, bucket_end, 0));
        }
        self.pending
            .as_mut()
            .expect("pending checkpoint block")
            .push(record)?;
        Ok(finished)
    }
}

impl<'a, I> Iterator for CheckpointBlockPlanner<I>
where
    I: Iterator<Item = CheckpointBlockRecord<'a>>,
{
    type Item = Result<PlannedCheckpointBlock, CheckpointBlockPlanError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        loop {
            let Some(record) = self.records.next() else {
                self.done = true;
                return match self.flush() {
                    Ok(Some(block)) => Some(Ok(block)),
                    Ok(None) => None,
                    Err(error) => Some(Err(error)),
                };
            };
            match self.push(record) {
                Ok(Some(block)) => return Some(Ok(block)),
                Ok(None) => {}
                Err(error) => {
                    self.done = true;
                    self.pending = None;
                    return Some(Err(error));
                }
            }
        }
    }
}

struct PendingBlock {
    bucket_start: u64,
    bucket_end: u64,
    part: u32,
    payload: Vec<u8>,
    offset_index: Vec<u32>,
    record_count: u32,
    first_key: Option<u64>,
    last_key: u64,
}

impl PendingBlock {
    fn new(bucket_start: u64, bucket_end: u64, part: u32) -> Self {
        Self {
            bucket_start,
            bucket_end,
            part,
            payload: Vec::new(),
            offset_index: Vec::new(),
            record_count: 0,
            first_key: None,
            last_key: 0,
        }
    }

    fn encoded_len_with(
        &self,
        record: CheckpointBlockRecord<'_>,
    ) -> Result<u64, CheckpointBlockPlanError> {
        let previous = (self.record_count > 0).then_some(self.last_key);
        let frame_len = record.framed_len_at(self.record_count, previous).ok_or(
            CheckpointBlockPlanError::RecordTooLarge {
                record_bytes: u64::MAX,
                max_bytes: MAX_CHECKPOINT_BLOCK_BYTES,
            },
        )?;
        let next_count = self.record_count.saturating_add(1);
        let next_index_bytes =
            (checkpoint_block_payload::offset_index_entries(next_count) as u64).saturating_mul(4);
        Ok(((BLOCK_HEADER_BYTES + BLOCK_DIGEST_BYTES) as u64)
            .saturating_add(self.payload.len() as u64)
            .saturating_add(frame_len)
            .saturating_add(next_index_bytes))
    }

    fn push(&mut self, record: CheckpointBlockRecord<'_>) -> Result<(), CheckpointBlockPlanError> {
        let record_index = self.record_count;
        let previous = (record_index > 0).then_some(self.last_key);
        self.record_count =
            self.record_count
                .checked_add(1)
                .ok_or(CheckpointBlockPlanError::Corrupt(
                    "checkpoint block record count overflow",
                ))?;
        self.first_key.get_or_insert(record.key());
        self.last_key = record.key();
        checkpoint_block_payload::write_record(
            &mut self.payload,
            &mut self.offset_index,
            record,
            record_index,
            previous,
        )?;
        Ok(())
    }

    fn finish(
        mut self,
        kind: CheckpointBlockKind,
        spill_namespace: Option<Sha256Digest>,
    ) -> Result<PlannedCheckpointBlock, CheckpointBlockPlanError> {
        checkpoint_block_payload::append_offset_index(&mut self.payload, &self.offset_index);
        let encoded = checkpoint_block::encode(CheckpointBlockSpec {
            kind,
            bucket_start: self.bucket_start,
            bucket_end: self.bucket_end,
            part: self.part,
            record_count: self.record_count,
            spill_namespace,
            payload: &self.payload,
        })?;
        let entry = CheckpointBlockEntry {
            kind,
            bucket_start: self.bucket_start,
            bucket_end: self.bucket_end,
            first_key: self.first_key.expect("finished part contains a record"),
            last_key: self.last_key,
            part: self.part,
            record_count: self.record_count,
            block: ObjectReference::for_bytes(
                ObjectKind::CheckpointBlock,
                BLOCK_FORMAT_VERSION,
                &encoded,
            ),
            spill_namespace,
        };
        Ok(PlannedCheckpointBlock { entry, encoded })
    }
}

#[cfg(test)]
mod tests;
