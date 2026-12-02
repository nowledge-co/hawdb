// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! One-entry-at-a-time validation and table encoding. The publication owner
//! admits the complete retained buffer bound before calling `prepare`.

use super::*;
use crate::background::{CheckpointWorkContext, CheckpointWorkError};

pub(crate) struct TablePreparation {
    entries: Vec<CheckpointBlockEntry>,
    cursor: usize,
    encoded: Vec<u8>,
    hasher: IntegrityHasher,
    initialized: bool,
    finished: bool,
}

impl TablePreparation {
    pub(crate) fn new(
        entries: Vec<CheckpointBlockEntry>,
    ) -> Result<Self, CheckpointBlockTableError> {
        validate_capacity(entries.len())?;
        Ok(Self {
            entries,
            cursor: 0,
            encoded: Vec::new(),
            hasher: IntegrityHasher::new(),
            initialized: false,
            finished: false,
        })
    }

    pub(crate) fn prepare(
        &mut self,
        work: &CheckpointWorkContext,
    ) -> Result<(), CheckpointWorkError> {
        if self.initialized {
            return work.checkpoint();
        }
        let unit = work.start_unit()?;
        // `new` established all codec count and arithmetic bounds. Keep the
        // input entries owned if allocation or the next work step is refused.
        let capacity = BLOCK_TABLE_HEADER_BYTES
            + self.entries.len() * BLOCK_TABLE_ENTRY_BYTES
            + BLOCK_TABLE_DIGEST_BYTES;
        let mut encoded = Vec::new();
        encoded.try_reserve_exact(capacity).map_err(|error| {
            work.record_failure(CheckpointWorkError::Allocation {
                bytes: capacity as u64,
                reason: error.to_string(),
            })
        })?;
        if encoded.capacity() != capacity {
            return Err(work.record_failure(CheckpointWorkError::Allocation {
                bytes: capacity as u64,
                reason: "table buffer exceeds its admitted capacity".into(),
            }));
        }
        encoded.extend_from_slice(BLOCK_TABLE_MAGIC);
        encoded.extend_from_slice(&BLOCK_TABLE_FORMAT_VERSION.to_le_bytes());
        encoded.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        encoded.extend_from_slice(&0u16.to_le_bytes());
        self.hasher.update(&encoded);
        self.encoded = encoded;
        self.initialized = true;
        unit.finish();
        work.checkpoint()
    }

    /// Validate before opening a referenced block or accepting its encoding.
    pub(crate) fn next_entry(
        &self,
    ) -> Result<Option<CheckpointBlockEntry>, CheckpointBlockTableError> {
        if self.finished {
            return Err(CheckpointBlockTableError::Corrupt(
                "table preparation already consumed",
            ));
        }
        let Some(entry) = self.entries.get(self.cursor) else {
            return Ok(None);
        };
        validate_entry(entry)?;
        if self.cursor > 0 {
            validate_order(&self.entries[self.cursor - 1], entry)?;
        } else if entry.part != 0 {
            return Err(CheckpointBlockTableError::Corrupt(
                "checkpoint block table first part is not zero",
            ));
        }
        Ok(Some(*entry))
    }

    /// The caller authenticates the block before this constant-size step and
    /// owns its CPU unit. No fallible work follows acceptance of the entry.
    pub(crate) fn accept_entry(&mut self) -> Result<(), CheckpointBlockTableError> {
        if !self.initialized {
            return Err(CheckpointBlockTableError::Corrupt(
                "table buffer is not prepared",
            ));
        }
        let entry = self
            .next_entry()?
            .ok_or(CheckpointBlockTableError::Corrupt(
                "table preparation has no pending entry",
            ))?;
        let start = self.encoded.len();
        append_entry(&entry, &mut self.encoded);
        self.hasher.update(&self.encoded[start..]);
        self.cursor += 1;
        Ok(())
    }

    pub(crate) fn finish(
        &mut self,
    ) -> Result<(CheckpointBlockTable, Vec<u8>), CheckpointBlockTableError> {
        if !self.initialized || self.finished || self.cursor != self.entries.len() {
            return Err(CheckpointBlockTableError::Corrupt(
                "table preparation is incomplete or consumed",
            ));
        }
        self.encoded
            .extend_from_slice(self.hasher.clone().finish().sha256.as_bytes());
        self.finished = true;
        Ok((
            CheckpointBlockTable {
                entries: std::mem::take(&mut self.entries),
            },
            std::mem::take(&mut self.encoded),
        ))
    }
}

pub(super) fn append_entry(entry: &CheckpointBlockEntry, encoded: &mut Vec<u8>) {
    encoded.push(entry.kind as u8);
    encoded.push(u8::from(entry.spill_namespace.is_some()) * FLAG_SPILL_NAMESPACE);
    encoded.extend_from_slice(&entry.bucket_start.to_le_bytes());
    encoded.extend_from_slice(&entry.bucket_end.to_le_bytes());
    encoded.extend_from_slice(&entry.first_key.to_le_bytes());
    encoded.extend_from_slice(&entry.last_key.to_le_bytes());
    encoded.extend_from_slice(&entry.part.to_le_bytes());
    encoded.extend_from_slice(&entry.record_count.to_le_bytes());
    encoded.extend_from_slice(&entry.block.format_version.to_le_bytes());
    encoded.extend_from_slice(&entry.block.byte_length.to_le_bytes());
    encoded.extend_from_slice(entry.block.sha256.as_bytes());
    encoded.extend_from_slice(
        &entry
            .spill_namespace
            .map_or([0; SHA256_BYTES], |digest| *digest.as_bytes()),
    );
}
