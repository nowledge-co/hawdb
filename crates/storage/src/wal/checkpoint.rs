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

//! Read only the captured suffix with admitted input ownership and block units.
//! Decoded WalOp/runtime allocation ownership requires separate qualification.

use super::*;
use crate::background::{CheckpointBytes, CheckpointWorkContext};

mod entry;
pub(crate) use entry::CheckpointWalEntry;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CheckpointWalChunkSpan {
    pub(crate) start_offset: u64,
    pub(crate) end_offset: u64,
    pub(crate) payload_len: u64,
}

pub(crate) enum CheckpointWalRecordPayloads {
    Single(CheckpointBytes),
    /// Multi-chunk transaction: raw chunk `CheckpointBytes` were dropped
    /// immediately after decoding and hashing each chunk so peak checkpoint
    /// memory stays `decoded_ops + 1 chunk` instead of `decoded_ops + all_chunks`.
    Chunked(Vec<CheckpointWalChunkSpan>),
}

pub(crate) enum CheckpointWalCursorEvent {
    Entry {
        entry: CheckpointWalEntry,
        commit_epoch: u64,
        payloads: CheckpointWalRecordPayloads,
        start_offset: u64,
        encoded_len: u64,
        payload_len: u64,
        payload_sha256: hawdb_integrity::Sha256Digest,
    },
    TornTail {
        valid_prefix_len: u64,
        reason: String,
    },
    Corrupt {
        offset: u64,
        reason: String,
    },
    Eof,
}

#[cfg(test)]
mod tests;

pub(crate) struct CheckpointWalRecordCursor {
    reader: frame::CheckpointBinaryWalReader<File>,
    work: CheckpointWorkContext,
}

pub(crate) fn open_validated_wal_range_reader(
    path: &Path,
    max_record_bytes: Option<usize>,
    generation: u64,
    start_lsn: u64,
    from_offset: u64,
    to_offset: u64,
    work: &CheckpointWorkContext,
) -> Result<frame::CheckpointBinaryWalReader<File>> {
    let wave = work.io_wave().map_err(HawDBError::from_storage_error)?;
    let mut file = File::open(path)?;
    let mut header = [0; frame::WAL_BINARY_FILE_HEADER_BYTES];
    let mut filled = 0;
    while filled < header.len() {
        let read = file.read(&mut header[filled..])?;
        if read == 0 {
            break;
        }
        filled += read;
    }
    if filled != header.len() {
        return Err(HawDBError::StorageIntegrity(
            "captured WAL has an invalid header".into(),
        ));
    }
    let identity = frame::decode_binary_wal_header(&header).map_err(|error| match error {
        error @ HawDBError::UnsupportedStorageFormat(_) => error,
        _ => HawDBError::StorageIntegrity("captured WAL has an invalid header".into()),
    })?;
    if identity != (generation, start_lsn) {
        return Err(HawDBError::StorageIntegrity(
            "captured WAL header identity changed".into(),
        ));
    }
    if file.metadata()?.len() < to_offset {
        return Err(HawDBError::StorageIntegrity(
            "captured WAL interval lost previously committed bytes".into(),
        ));
    }
    drop(wave);
    // Reuse the validated handle. No BufReader introduces an unaccounted
    // buffer; the physical reader admits its complete 32 KiB allocation.
    frame::CheckpointBinaryWalReader::range(
        file,
        generation,
        max_record_bytes,
        from_offset,
        to_offset,
        work,
    )
}

impl CheckpointWalRecordCursor {
    pub(crate) fn open_range(
        path: &Path,
        max_record_bytes: Option<usize>,
        generation: u64,
        start_lsn: u64,
        from_offset: u64,
        to_offset: u64,
        work: &CheckpointWorkContext,
    ) -> Result<Self> {
        Ok(Self {
            reader: open_validated_wal_range_reader(
                path,
                max_record_bytes,
                generation,
                start_lsn,
                from_offset,
                to_offset,
                work,
            )?,
            work: work.clone(),
        })
    }

    pub(crate) fn next(&mut self) -> Result<CheckpointWalCursorEvent> {
        struct PendingCheckpointChunkedTxn {
            lsn: u64,
            commit_epoch: u64,
            next_chunk_index: u32,
            start_offset: u64,
            payload_len: u64,
            hasher: hawdb_integrity::IntegrityHasher,
            chunk_spans: Vec<CheckpointWalChunkSpan>,
            ops: Vec<WalOp>,
            // Declared last so `ops` drops before its allocation inventory.
            memory: crate::background::CheckpointAllocationOwner,
        }

        let mut pending: Option<PendingCheckpointChunkedTxn> = None;
        loop {
            match self.reader.next_event()? {
                frame::CheckpointWalReadEvent::Record {
                    payload,
                    start_offset,
                    end_offset,
                } => {
                    let chunk_len = payload.len() as u64;
                    if let Some(active) = pending.as_mut() {
                        let decoded = binary::decode_binary_wal_frame_into_with_work_context(
                            &payload,
                            &self.work,
                            &mut active.memory,
                            &mut active.ops,
                        )?;
                        match decoded {
                            binary::BinaryWalFrameDecode::BatchChunk {
                                lsn,
                                commit_epoch,
                                chunk_index,
                            } => {
                                if lsn != active.lsn
                                    || commit_epoch != active.commit_epoch
                                    || chunk_index != active.next_chunk_index
                                {
                                    return Ok(CheckpointWalCursorEvent::Corrupt {
                                        offset: start_offset,
                                        reason: format!(
                                            "chunked WAL sequence mismatch: expected lsn={} epoch={} chunk={}, got lsn={lsn} epoch={commit_epoch} chunk={chunk_index}",
                                            active.lsn, active.commit_epoch, active.next_chunk_index
                                        ),
                                    });
                                }
                                let Some(next_chunk_index) = active.next_chunk_index.checked_add(1)
                                else {
                                    return Ok(CheckpointWalCursorEvent::Corrupt {
                                        offset: start_offset,
                                        reason: "chunked WAL chunk_index overflow".to_string(),
                                    });
                                };
                                update_integrity_with_work(
                                    &mut active.hasher,
                                    &payload,
                                    &self.work,
                                )?;
                                drop(payload);
                                active.next_chunk_index = next_chunk_index;
                                active.payload_len = active.payload_len.saturating_add(chunk_len);
                                active.chunk_spans.push(CheckpointWalChunkSpan {
                                    start_offset,
                                    end_offset,
                                    payload_len: chunk_len,
                                });
                            }
                            binary::BinaryWalFrameDecode::BatchCommit {
                                lsn,
                                commit_epoch,
                                chunk_index,
                            } => {
                                if lsn != active.lsn
                                    || commit_epoch != active.commit_epoch
                                    || chunk_index != active.next_chunk_index
                                {
                                    return Ok(CheckpointWalCursorEvent::Corrupt {
                                        offset: start_offset,
                                        reason: format!(
                                            "chunked WAL commit mismatch: expected lsn={} epoch={} chunk={}, got lsn={lsn} epoch={commit_epoch} chunk={chunk_index}",
                                            active.lsn, active.commit_epoch, active.next_chunk_index
                                        ),
                                    });
                                }
                                let mut completed = pending.take().expect("open chunked txn");
                                update_integrity_with_work(
                                    &mut completed.hasher,
                                    &payload,
                                    &self.work,
                                )?;
                                drop(payload);
                                completed.payload_len =
                                    completed.payload_len.saturating_add(chunk_len);
                                completed.chunk_spans.push(CheckpointWalChunkSpan {
                                    start_offset,
                                    end_offset,
                                    payload_len: chunk_len,
                                });
                                let payload_sha256 = completed.hasher.finish().sha256;
                                let entry = CheckpointWalEntry::new(
                                    WalEntry {
                                        lsn: completed.lsn,
                                        op: WalOp::Batch(completed.ops),
                                    },
                                    completed.memory,
                                );
                                self.work
                                    .checkpoint()
                                    .map_err(HawDBError::from_storage_error)?;
                                return Ok(CheckpointWalCursorEvent::Entry {
                                    entry,
                                    commit_epoch: completed.commit_epoch,
                                    payloads: CheckpointWalRecordPayloads::Chunked(
                                        completed.chunk_spans,
                                    ),
                                    start_offset: completed.start_offset,
                                    encoded_len: end_offset - completed.start_offset,
                                    payload_len: completed.payload_len,
                                    payload_sha256,
                                });
                            }
                            binary::BinaryWalFrameDecode::Entry { .. } => {
                                return Ok(CheckpointWalCursorEvent::Corrupt {
                                    offset: start_offset,
                                    reason:
                                        "non-chunk WAL record interrupts an open chunked transaction"
                                            .to_string(),
                                });
                            }
                            binary::BinaryWalFrameDecode::Corrupt(reason) => {
                                return Ok(CheckpointWalCursorEvent::Corrupt {
                                    offset: start_offset,
                                    reason,
                                });
                            }
                        }
                    } else {
                        let mut memory = crate::background::CheckpointAllocationOwner::default();
                        let mut chunk_ops = Vec::new();
                        let decoded = binary::decode_binary_wal_frame_into_with_work_context(
                            &payload,
                            &self.work,
                            &mut memory,
                            &mut chunk_ops,
                        )?;
                        match decoded {
                            binary::BinaryWalFrameDecode::Entry {
                                entry,
                                commit_epoch,
                            } => {
                                let payload_sha256 = self
                                    .work
                                    .integrity(&payload)
                                    .map_err(HawDBError::from_storage_error)?
                                    .sha256;
                                self.work
                                    .checkpoint()
                                    .map_err(HawDBError::from_storage_error)?;
                                return Ok(CheckpointWalCursorEvent::Entry {
                                    entry,
                                    commit_epoch,
                                    payloads: CheckpointWalRecordPayloads::Single(payload),
                                    start_offset,
                                    encoded_len: end_offset - start_offset,
                                    payload_len: chunk_len,
                                    payload_sha256,
                                });
                            }
                            binary::BinaryWalFrameDecode::BatchChunk {
                                lsn,
                                commit_epoch,
                                chunk_index,
                            } => {
                                if chunk_index != 0 {
                                    drop(chunk_ops);
                                    drop(memory);
                                    return Ok(CheckpointWalCursorEvent::Corrupt {
                                        offset: start_offset,
                                        reason: format!(
                                            "chunked WAL transaction starts with chunk_index {chunk_index}"
                                        ),
                                    });
                                }
                                let mut hasher = hawdb_integrity::IntegrityHasher::new();
                                update_integrity_with_work(&mut hasher, &payload, &self.work)?;
                                drop(payload);
                                pending = Some(PendingCheckpointChunkedTxn {
                                    lsn,
                                    commit_epoch,
                                    next_chunk_index: 1,
                                    start_offset,
                                    payload_len: chunk_len,
                                    hasher,
                                    chunk_spans: vec![CheckpointWalChunkSpan {
                                        start_offset,
                                        end_offset,
                                        payload_len: chunk_len,
                                    }],
                                    ops: chunk_ops,
                                    memory,
                                });
                            }
                            binary::BinaryWalFrameDecode::BatchCommit { .. } => {
                                drop(chunk_ops);
                                drop(memory);
                                return Ok(CheckpointWalCursorEvent::Corrupt {
                                    offset: start_offset,
                                    reason: "chunked WAL commit record without preceding chunks"
                                        .to_string(),
                                });
                            }
                            binary::BinaryWalFrameDecode::Corrupt(reason) => {
                                drop(chunk_ops);
                                drop(memory);
                                return Ok(CheckpointWalCursorEvent::Corrupt {
                                    offset: start_offset,
                                    reason,
                                });
                            }
                        }
                    }
                }
                frame::CheckpointWalReadEvent::TornTail {
                    valid_prefix_len,
                    reason,
                } => {
                    let valid_prefix_len = pending
                        .as_ref()
                        .map_or(valid_prefix_len, |active| active.start_offset);
                    return Ok(CheckpointWalCursorEvent::TornTail {
                        valid_prefix_len,
                        reason,
                    });
                }
                frame::CheckpointWalReadEvent::Corrupt { offset, reason } => {
                    return Ok(CheckpointWalCursorEvent::Corrupt { offset, reason });
                }
                frame::CheckpointWalReadEvent::Eof => {
                    if let Some(active) = pending {
                        return Ok(CheckpointWalCursorEvent::TornTail {
                            valid_prefix_len: active.start_offset,
                            reason: "incomplete chunked WAL transaction at end of file".to_string(),
                        });
                    }
                    return Ok(CheckpointWalCursorEvent::Eof);
                }
            }
        }
    }
}

pub(crate) fn update_integrity_with_work(
    hasher: &mut hawdb_integrity::IntegrityHasher,
    bytes: &[u8],
    work: &CheckpointWorkContext,
) -> Result<()> {
    for block in bytes.chunks(64 * 1024) {
        let unit = work.start_unit().map_err(HawDBError::from_storage_error)?;
        hasher.update(block);
        unit.finish();
    }
    work.checkpoint().map_err(HawDBError::from_storage_error)
}
