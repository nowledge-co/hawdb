// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Allocation-free table decoding with one retained wire frame. The consumer
//! owns the returned entry before requesting another; resource refusal can
//! retain that entry without replaying bytes or weakening authentication.

use super::*;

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
