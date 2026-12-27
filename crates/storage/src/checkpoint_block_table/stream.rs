// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Allocation-free table decoding with one retained wire frame. The consumer
//! owns the returned entry before requesting another; resource refusal can
//! retain that entry without replaying bytes or weakening authentication.

use super::*;
use crate::checkpoint_block::CheckpointBlockKind;
use hawdb_integrity::IntegrityHasher;

#[derive(Debug)]
enum Phase {
    Header,
    Entries(usize),
    Digest,
    Complete,
}

pub(crate) struct TableStream {
    encoded_len: usize,
    frame: [u8; BLOCK_TABLE_ENTRY_BYTES],
    filled: usize,
    phase: Phase,
    hasher: IntegrityHasher,
    previous: Option<CheckpointBlockEntry>,
}

impl TableStream {
    pub(crate) fn new(encoded_len: usize) -> Result<Self, CheckpointBlockTableError> {
        if !(BLOCK_TABLE_HEADER_BYTES + BLOCK_TABLE_DIGEST_BYTES
            ..=MAX_CHECKPOINT_BLOCK_TABLE_BYTES as usize)
            .contains(&encoded_len)
        {
            return Err(CheckpointBlockTableError::Corrupt(
                "streamed block table length is outside its codec bounds",
            ));
        }
        Ok(Self {
            encoded_len,
            frame: [0; BLOCK_TABLE_ENTRY_BYTES],
            filled: 0,
            phase: Phase::Header,
            hasher: IntegrityHasher::new(),
            previous: None,
        })
    }

    pub(crate) fn is_complete(&self) -> bool {
        matches!(self.phase, Phase::Complete)
    }

    pub(crate) fn next(
        &mut self,
        input: &mut &[u8],
    ) -> Result<Option<CheckpointBlockEntry>, CheckpointBlockTableError> {
        loop {
            let length = match self.phase {
                Phase::Header => BLOCK_TABLE_HEADER_BYTES,
                Phase::Entries(_) => BLOCK_TABLE_ENTRY_BYTES,
                Phase::Digest => BLOCK_TABLE_DIGEST_BYTES,
                Phase::Complete if input.is_empty() => return Ok(None),
                Phase::Complete => {
                    return Err(CheckpointBlockTableError::Corrupt(
                        "streamed block table has trailing bytes",
                    ));
                }
            };
            let count = (length - self.filled).min(input.len());
            self.frame[self.filled..self.filled + count].copy_from_slice(&input[..count]);
            self.filled += count;
            *input = &input[count..];
            if self.filled != length {
                return Ok(None);
            }
            match self.phase {
                Phase::Header => {
                    let count = decode_header(&self.frame[..length], self.encoded_len)?;
                    self.hasher.update(&self.frame[..length]);
                    self.phase = if count == 0 {
                        Phase::Digest
                    } else {
                        Phase::Entries(count)
                    };
                }
                Phase::Entries(remaining) => {
                    let entry = decode_entry(&self.frame)?;
                    if let Some(previous) = &self.previous {
                        validate_order(previous, &entry)?;
                    } else if entry.part != 0 {
                        return Err(CheckpointBlockTableError::Corrupt(
                            "checkpoint block table first part is not zero",
                        ));
                    }
                    self.hasher.update(&self.frame);
                    self.previous = Some(entry);
                    self.phase = if remaining == 1 {
                        Phase::Digest
                    } else {
                        Phase::Entries(remaining - 1)
                    };
                    self.filled = 0;
                    return Ok(Some(entry));
                }
                Phase::Digest => {
                    if self.hasher.clone().finish().sha256.as_bytes() != &self.frame[..length] {
                        return Err(CheckpointBlockTableError::Corrupt(
                            "checkpoint block table digest mismatch",
                        ));
                    }
                    self.phase = Phase::Complete;
                }
                Phase::Complete => unreachable!("complete stream handled above"),
            }
            self.filled = 0;
        }
    }
}

/// An admitted entry inventory for callers that need deterministic descriptor
/// verification. Reclamation uses `TableStream` alone and retains no table Vec.
pub(crate) struct TableDecoder {
    stream: TableStream,
    entries: Vec<CheckpointBlockEntry>,
    expected_entries: usize,
    kinds: std::collections::BTreeSet<CheckpointBlockKind>,
    spills: bool,
    memory: crate::background::CheckpointAllocationOwner,
}

impl TableDecoder {
    pub(crate) fn new(
        encoded_len: usize,
        work: &crate::background::CheckpointWorkContext,
    ) -> std::result::Result<
        Self,
        crate::background::CheckpointOperationError<CheckpointBlockTableError>,
    > {
        use crate::background::{CheckpointOperationError, CheckpointWorkError};
        let stream = TableStream::new(encoded_len).map_err(CheckpointOperationError::Operation)?;
        let count = (encoded_len - BLOCK_TABLE_HEADER_BYTES - BLOCK_TABLE_DIGEST_BYTES)
            / BLOCK_TABLE_ENTRY_BYTES;
        let bytes = count
            .checked_mul(std::mem::size_of::<CheckpointBlockEntry>())
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or(CheckpointOperationError::Operation(
                CheckpointBlockTableError::Corrupt("decoded block table capacity overflows"),
            ))?;
        let unit = work.start_unit().map_err(CheckpointOperationError::Work)?;
        let mut memory = crate::background::CheckpointAllocationOwner::default();
        memory
            .reserve(bytes, work)
            .map_err(CheckpointOperationError::Work)?;
        let mut entries = Vec::new();
        entries.try_reserve_exact(count).map_err(|error| {
            CheckpointOperationError::Work(work.record_failure(CheckpointWorkError::Allocation {
                bytes: bytes as u64,
                reason: error.to_string(),
            }))
        })?;
        if entries.capacity() != count {
            return Err(CheckpointOperationError::Work(work.record_failure(
                CheckpointWorkError::Allocation {
                    bytes: bytes as u64,
                    reason: "decoded table exceeds its admitted capacity".into(),
                },
            )));
        }
        unit.finish();
        Ok(Self {
            stream,
            entries,
            expected_entries: count,
            kinds: Default::default(),
            spills: false,
            memory,
        })
    }

    /// The authentication caller owns this bounded unit and its read scratch.
    /// No work or allocation admission occurs after a chunk starts consuming.
    pub(crate) fn feed(&mut self, mut input: &[u8]) -> Result<(), CheckpointBlockTableError> {
        if input.len() > 64 * 1024 {
            return Err(CheckpointBlockTableError::Corrupt(
                "table decoder chunk exceeds its work bound",
            ));
        }
        while !input.is_empty() {
            if let Some(entry) = self.stream.next(&mut input)? {
                if self.entries.len() == self.expected_entries {
                    return Err(CheckpointBlockTableError::Corrupt(
                        "decoded table exceeds its admitted entry count",
                    ));
                }
                self.kinds.insert(entry.kind);
                self.spills |= entry.spill_namespace.is_some();
                self.entries.push(entry);
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn decoded_entries(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn finish(
        self,
    ) -> Result<
        (
            CheckpointBlockTable,
            std::collections::BTreeSet<CheckpointBlockKind>,
            bool,
            crate::background::CheckpointAllocationOwner,
        ),
        CheckpointBlockTableError,
    > {
        if !self.stream.is_complete() || self.entries.len() != self.expected_entries {
            return Err(CheckpointBlockTableError::Corrupt(
                "decoded table is incomplete",
            ));
        }
        // Only feed can populate this private Vec, from the same validating
        // stream used by the allocation-free marker. No full-table rescan.
        Ok((
            CheckpointBlockTable::from_validated_entries(self.entries),
            self.kinds,
            self.spills,
            self.memory,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(
        encoded: &[u8],
        chunk: usize,
    ) -> Result<Vec<CheckpointBlockEntry>, CheckpointBlockTableError> {
        let mut decoder = TableStream::new(encoded.len())?;
        let mut entries = Vec::new();
        for bytes in encoded.chunks(chunk) {
            let mut input = bytes;
            while !input.is_empty() {
                if let Some(entry) = decoder.next(&mut input)? {
                    entries.push(entry);
                }
            }
        }
        if !decoder.is_complete() {
            return Err(CheckpointBlockTableError::Corrupt("incomplete test stream"));
        }
        Ok(entries)
    }

    #[test]
    fn stream_matches_full_codec_across_frame_cuts_and_rejects_mutations() {
        for count in [0, 1, 9] {
            let entries: Vec<_> = (0..count)
                .map(|key| CheckpointBlockEntry {
                    kind: CheckpointBlockKind::CanonicalNodes,
                    bucket_start: key,
                    bucket_end: key,
                    first_key: key,
                    last_key: key,
                    part: 0,
                    record_count: 1,
                    block: ObjectReference {
                        kind: ObjectKind::CheckpointBlock,
                        format_version: BLOCK_FORMAT_VERSION,
                        byte_length: MIN_CHECKPOINT_BLOCK_BYTES,
                        sha256: Sha256Digest::from_bytes([7; SHA256_BYTES]),
                    },
                    spill_namespace: None,
                })
                .collect();
            let table = CheckpointBlockTable::new(entries).unwrap();
            let encoded = encode(&table).unwrap();
            for chunk in [1, 15, 16, 31, 115, 116, 117, 64 * 1024] {
                assert_eq!(
                    stream(&encoded, chunk).unwrap(),
                    decode(&encoded).unwrap().entries()
                );
            }
            for offset in 0..encoded.len() {
                let mut corrupt = encoded.clone();
                corrupt[offset] ^= 1;
                assert!(decode(&corrupt).is_err());
                assert!(
                    stream(&corrupt, 117).is_err(),
                    "accepted mutation at {offset}"
                );
            }
        }
    }
}
