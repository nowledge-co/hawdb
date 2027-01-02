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

//! Pending block and retained directory ownership for one lexical build.

use super::{
    block_encoding, visit_merged_postings_with_control, BlockDescriptor, Digest, HawDBError,
    LexicalProjectionConfig, Posting, Result, SpillControl, ARTIFACT_HEADER, SPILL_IO_BUFFER_BYTES,
};
use crate::build_control::{checkpoint, yield_checkpoint, CheckedWriter};
use crate::build_memory::{checked_add, grow_slots, path::OwnedPath, BuildMemory};
use hawdb_core::RuntimeTaskContext;
use hawdb_executor::QueryMemoryLease;
use hawdb_storage::file_io::{File, OpenOptions};
use hawdb_storage::immutable_object::{ObjectKind, ObjectReference, ObjectReferenceWriter};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;

#[cfg(test)]
mod tests;

pub(super) struct ArtifactBuilder {
    writer: BufWriter<File>,
    _path: OwnedPath,
    generation: u64,
    config: LexicalProjectionConfig,
    offset: u64,
    next_block_id: u64,
    document_pending: Vec<(String, u32)>,
    document_pending_bytes: u64,
    document_id_bytes: Vec<u32>,
    document_count: u64,
    posting_pending: Vec<Posting>,
    posting_pending_bytes: u64,
    posting_count: u64,
    legacy_posting_bytes: u64,
    posting_bytes: u64,
    max_term_bytes: u64,
    blocks: Vec<BlockDescriptor>,
    failed: bool,
    task: RuntimeTaskContext,
    memory: BuildMemory,
    // Payload fields precede every capacity owner, including on error.
    _writer_memory: QueryMemoryLease,
    document_slots: QueryMemoryLease,
    document_strings: QueryMemoryLease,
    document_id_slots: QueryMemoryLease,
    posting_slots: QueryMemoryLease,
    posting_strings: QueryMemoryLease,
    directory_memory: DirectoryMemory,
}

pub(super) struct ArtifactSummary {
    pub(super) len: u64,
    pub(super) object: ObjectReference,
    pub(super) checksum: u64,
    pub(super) posting_count: u64,
    pub(super) legacy_posting_bytes: u64,
    pub(super) posting_bytes: u64,
    pub(super) max_term_bytes: u64,
    pub(super) blocks: Vec<BlockDescriptor>,
    pub(super) memory: DirectoryMemory,
}

pub(super) struct DirectoryMemory {
    block_slots: QueryMemoryLease,
    block_strings: QueryMemoryLease,
}

impl DirectoryMemory {
    fn new(memory: &BuildMemory) -> Result<Self> {
        Ok(Self {
            block_slots: memory.retained.reserve(0)?,
            block_strings: memory.retained.reserve(0)?,
        })
    }
}

impl ArtifactBuilder {
    #[cfg(test)]
    pub(super) fn new(
        path: &Path,
        generation: u64,
        config: LexicalProjectionConfig,
    ) -> Result<Self> {
        let task = RuntimeTaskContext::default();
        Self::new_with_context(path, generation, config, BuildMemory::new(&task)?, task)
    }

    pub(super) fn new_with_context(
        path: &Path,
        generation: u64,
        config: LexicalProjectionConfig,
        memory: BuildMemory,
        task: RuntimeTaskContext,
    ) -> Result<Self> {
        checkpoint(&task)?;
        let path = OwnedPath::copy(path, &memory, &task)?;
        let writer_memory = memory.spool.reserve(SPILL_IO_BUFFER_BYTES)?;
        let mut writer = BufWriter::with_capacity(
            SPILL_IO_BUFFER_BYTES,
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)?,
        );
        let mut output = CheckedWriter::new(&mut writer, Some(&task));
        output.write_all(ARTIFACT_HEADER)?;
        output.write_all(&generation.to_le_bytes())?;
        Ok(Self {
            writer,
            _path: path,
            generation,
            config,
            offset: ARTIFACT_HEADER.len() as u64 + 8,
            next_block_id: 0,
            document_pending: Vec::new(),
            document_pending_bytes: 0,
            document_id_bytes: Vec::new(),
            document_count: 0,
            posting_pending: Vec::new(),
            posting_pending_bytes: 0,
            posting_count: 0,
            legacy_posting_bytes: 0,
            posting_bytes: 0,
            max_term_bytes: 0,
            blocks: Vec::new(),
            failed: false,
            document_slots: memory.retained.reserve(0)?,
            document_strings: memory.retained.reserve(0)?,
            document_id_slots: memory.retained.reserve(0)?,
            posting_slots: memory.retained.reserve(0)?,
            posting_strings: memory.retained.reserve(0)?,
            directory_memory: DirectoryMemory::new(&memory)?,
            task,
            memory,
            _writer_memory: writer_memory,
        })
    }

    fn check(&self) -> Result<()> {
        if self.failed {
            return Err(HawDBError::Storage(
                "lexical artifact builder is poisoned".into(),
            ));
        }
        checkpoint(&self.task)
    }

    pub(super) fn push_document(&mut self, ordinal: u64, id: &str, length: u32) -> Result<()> {
        self.check()?;
        let result = self.push_document_inner(ordinal, id, length);
        self.failed = result.is_err();
        result
    }

    fn push_document_inner(&mut self, ordinal: u64, id: &str, length: u32) -> Result<()> {
        let expected_ordinal = self
            .document_count
            .checked_add(self.document_pending.len() as u64)
            .ok_or_else(|| {
                HawDBError::Storage("lexical document ordinal range overflows".into())
            })?;
        if ordinal != expected_ordinal {
            return Err(HawDBError::Storage(format!(
                "lexical document ordinal {ordinal} does not follow {}",
                expected_ordinal
            )));
        }
        let bytes = 4u64.saturating_add(id.len() as u64).saturating_add(4);
        if !self.document_pending.is_empty()
            && self.document_pending_bytes.saturating_add(bytes)
                > self.config.target_block_bytes.get()
        {
            self.flush_documents()?;
        }
        grow_slots(&mut self.document_pending, &mut self.document_slots)?;
        self.document_strings.grow(id.len())?;
        let id_bytes = u32::try_from(id.len())
            .map_err(|_| HawDBError::Storage("lexical document ID exceeds u32".into()))?;
        grow_slots(&mut self.document_id_bytes, &mut self.document_id_slots)?;
        self.document_id_bytes.push(id_bytes);
        self.document_pending.push((id.to_owned(), length));
        self.document_pending_bytes = self.document_pending_bytes.saturating_add(bytes);
        Ok(())
    }

    pub(super) fn finish_documents(&mut self) -> Result<()> {
        self.check()?;
        let result = self.flush_documents();
        self.failed = result.is_err();
        result
    }

    fn flush_documents(&mut self) -> Result<()> {
        if self.document_pending.is_empty() {
            return Ok(());
        }
        grow_slots(&mut self.blocks, &mut self.directory_memory.block_slots)?;
        let entries = block_encoding::Entries::Documents(&self.document_pending);
        let (min, max) = entries.bounds()?;
        self.directory_memory
            .block_strings
            .grow(checked_add(min.len(), max.len())?)?;
        let mut descriptor = block_encoding::write_block_with_context(
            &mut self.writer,
            self.generation,
            self.next_block_id,
            self.offset,
            self.config.max_block_bytes.get(),
            entries,
            Some(&self.task),
        )?;
        descriptor.ordinal_start = self.document_count;
        self.commit_block(descriptor);
        self.document_count = self
            .document_count
            .checked_add(self.document_pending.len() as u64)
            .ok_or_else(|| {
                HawDBError::Storage("lexical document ordinal range overflows".into())
            })?;
        self.document_pending.clear();
        self.document_strings.shrink(self.document_strings.bytes());
        self.document_pending_bytes = 0;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn merge_postings(
        &mut self,
        paths: &[PathBuf],
        config: LexicalProjectionConfig,
    ) -> Result<()> {
        self.merge_postings_with_control(paths, config, &SpillControl::fixture(None, None))
    }

    pub(super) fn merge_postings_with_control(
        &mut self,
        paths: &[impl AsRef<Path>],
        config: LexicalProjectionConfig,
        control: &SpillControl,
    ) -> Result<()> {
        self.check()?;
        let control = control.with_task(self.task.clone());
        let result = visit_merged_postings_with_control(paths, config, &control, |posting| {
            self.push_posting(posting)
        })
        .and_then(|()| self.flush_postings());
        self.failed = result.is_err();
        result
    }

    pub(super) fn push_posting(&mut self, posting: &Posting) -> Result<()> {
        self.check()?;
        let result = self.push_posting_inner(posting);
        self.failed = result.is_err();
        result
    }

    fn push_posting_inner(&mut self, posting: &Posting) -> Result<()> {
        let document_id_bytes =
            self.document_id_bytes
                .get(usize::try_from(posting.ordinal).map_err(|_| {
                    HawDBError::Storage("lexical posting ordinal exceeds usize".into())
                })?)
                .copied()
                .unwrap_or(0);
        let bytes = Posting::resident_bytes(&posting.term);
        if !self.posting_pending.is_empty()
            && self.posting_pending_bytes.saturating_add(bytes)
                > self.config.target_block_bytes.get()
        {
            self.flush_postings()?;
        }
        grow_slots(&mut self.posting_pending, &mut self.posting_slots)?;
        self.posting_strings
            .grow(posting.term.retained_clone_bytes())?;
        self.posting_pending.push(Posting {
            term: posting.term.clone_for_retention(),
            ordinal: posting.ordinal,
            term_frequency: posting.term_frequency,
        });
        self.posting_pending_bytes = self.posting_pending_bytes.saturating_add(bytes);
        self.legacy_posting_bytes = self.legacy_posting_bytes.saturating_add(
            (posting.term.len() as u64)
                .saturating_add(u64::from(document_id_bytes))
                .saturating_add(16),
        );
        self.max_term_bytes = self.max_term_bytes.max(posting.term.len() as u64);
        Ok(())
    }

    fn flush_postings(&mut self) -> Result<()> {
        if self.posting_pending.is_empty() {
            return Ok(());
        }
        let max_bytes = self.config.max_block_bytes.get();
        let mut start = 0usize;
        while start < self.posting_pending.len() {
            yield_checkpoint(&self.task)?;
            grow_slots(&mut self.blocks, &mut self.directory_memory.block_slots)?;
            let remaining = self.posting_pending.len() - start;
            let mut count = remaining;
            let descriptor = loop {
                let slice = &self.posting_pending[start..start + count];
                let entries = block_encoding::Entries::Postings(slice);
                match block_encoding::write_block_if_within_limit(
                    &mut self.writer,
                    self.generation,
                    self.next_block_id,
                    self.offset,
                    max_bytes,
                    entries,
                    Some(&self.task),
                )? {
                    Ok(descriptor) => {
                        let (min, max) = entries.bounds()?;
                        self.directory_memory
                            .block_strings
                            .grow(checked_add(min.len(), max.len())?)?;
                        break descriptor;
                    }
                    Err(length) if count > 1 => {
                        // Rare fallback when dense distinct terms / long FST keys
                        // push encoded bytes past `max_block_bytes` despite staying
                        // under `target_block_bytes`.
                        let _ = length;
                        count /= 2;
                    }
                    Err(length) => {
                        return Err(HawDBError::Storage(format!(
                            "lexical build produced a {length} byte block, exceeding {max_bytes}"
                        )));
                    }
                }
            };
            self.posting_count = self.posting_count.saturating_add(count as u64);
            self.posting_bytes = self.posting_bytes.saturating_add(descriptor.length);
            self.commit_block(descriptor);
            start += count;
        }
        self.posting_pending.clear();
        self.posting_strings.shrink(self.posting_strings.bytes());
        self.posting_pending_bytes = 0;
        Ok(())
    }

    fn commit_block(&mut self, descriptor: BlockDescriptor) {
        // Encoding checked these additions; directory storage was admitted before I/O.
        self.offset += descriptor.length;
        self.next_block_id += 1;
        self.blocks.push(descriptor);
    }

    pub(super) fn finish(mut self) -> Result<ArtifactSummary> {
        self.check()?;
        self.writer.flush()?;
        self.writer.get_ref().sync_all()?;
        yield_checkpoint(&self.task)?;
        // Retain the writer buffer through this independently admitted digest pass.
        let _scratch_memory = self.memory.spool.reserve(SPILL_IO_BUFFER_BYTES)?;
        let mut scratch = vec![0u8; SPILL_IO_BUFFER_BYTES];
        let file = self.writer.get_mut();
        file.seek(SeekFrom::Start(0))?;
        let mut object = ObjectReferenceWriter::new(ObjectKind::CheckpointArtifact, 1, self.offset)
            .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
        let mut digest = Digest::new();
        let mut length = 0u64;
        loop {
            yield_checkpoint(&self.task)?;
            let count = file.read(&mut scratch)?;
            if count == 0 {
                break;
            }
            digest.update(&scratch[..count]);
            object.write_all(&scratch[..count])?;
            length = length
                .checked_add(count as u64)
                .ok_or_else(|| HawDBError::Storage("lexical artifact length exceeds u64".into()))?;
        }
        checkpoint(&self.task)?;
        Ok(ArtifactSummary {
            len: length,
            object: object
                .finish()
                .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?,
            checksum: digest.finish(),
            posting_count: self.posting_count,
            legacy_posting_bytes: self.legacy_posting_bytes,
            posting_bytes: self.posting_bytes,
            max_term_bytes: self.max_term_bytes,
            blocks: self.blocks,
            memory: self.directory_memory,
        })
    }
}
