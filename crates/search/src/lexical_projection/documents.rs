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

use super::{
    decode_block_header, BlockDescriptor, BlockKind, HawDBError, LexicalProjectionReader, Result,
    SliceCursor,
};
use crate::SearchProjectionKind;
use hawdb_core::RuntimeTaskContext;
use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DocumentIdProbe {
    pub present: bool,
    pub bytes_read: u64,
}

/// One bounded mapping block serves the monotonically increasing posting merge.
pub(super) struct DocumentLookup<'a> {
    projection: &'a LexicalProjectionReader,
    task: Option<&'a RuntimeTaskContext>,
    bytes: Vec<u8>,
    block: Option<&'a BlockDescriptor>,
    cursor: usize,
    next_ordinal: u64,
    pub(super) bytes_read: u64,
}

impl<'a> DocumentLookup<'a> {
    pub(super) fn new(
        projection: &'a LexicalProjectionReader,
        task: Option<&'a RuntimeTaskContext>,
    ) -> Self {
        Self {
            projection,
            task,
            bytes: Vec::new(),
            block: None,
            cursor: 0,
            next_ordinal: 0,
            bytes_read: 0,
        }
    }

    pub(super) fn get(&mut self, ordinal: u64) -> Result<(&str, u32)> {
        if let Some(task) = self.task {
            super::query_context::checkpoint(task)?;
        }
        if ordinal >= self.projection.manifest.document_count || ordinal < self.next_ordinal {
            return Err(HawDBError::Storage(
                "lexical document lookup ordinal is invalid or unordered".to_string(),
            ));
        }
        if self
            .block
            .is_none_or(|block| ordinal >= block.ordinal_start + u64::from(block.entry_count))
        {
            let blocks = &self.projection.manifest.blocks;
            let index = blocks.partition_point(|block| {
                block.kind == BlockKind::Documents
                    && block.ordinal_start + u64::from(block.entry_count) <= ordinal
            });
            let block = blocks.get(index).ok_or_else(|| {
                HawDBError::Storage("lexical document mapping is missing".to_string())
            })?;
            if block.kind != BlockKind::Documents || ordinal < block.ordinal_start {
                return Err(HawDBError::Storage(
                    "lexical document mapping is missing".to_string(),
                ));
            }
            self.projection
                .read_block_into(block, self.task, &mut self.bytes)?;
            validate_document_block(&self.bytes, self.projection.manifest.generation, block)?;
            self.bytes_read = self.bytes_read.saturating_add(self.bytes.len() as u64);
            self.block = Some(block);
            self.cursor = 29;
            self.next_ordinal = block.ordinal_start;
        }
        let mut cursor = SliceCursor {
            bytes: &self.bytes,
            offset: self.cursor,
        };
        // Skip earlier entries by their length prefixes. The block's IDs were
        // UTF-8 validated when it was loaded, and only the requested entry is
        // decoded. The walk stays within this one admitted mapping block,
        // which bounds the work between the checkpoints above and at load.
        for _ in self.next_ordinal..ordinal {
            cursor.skip_string(1024 * 1024)?;
            cursor.u32()?;
        }
        let id = cursor.borrowed_string(1024 * 1024)?;
        let length = cursor.u32()?;
        self.next_ordinal = ordinal
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("lexical document ordinal overflow".to_string()))?;
        self.cursor = cursor.offset;
        Ok((id, length))
    }
}

impl LexicalProjectionReader {
    /// Exact encoded capacity of the largest document mapping block. ID-page
    /// iteration holds only one such block and borrows decoded IDs from it.
    pub(crate) fn document_id_page_memory_bytes(&self) -> Result<usize> {
        let largest = self
            .manifest
            .blocks
            .iter()
            .filter(|block| block.kind == BlockKind::Documents)
            .map(|block| block.length)
            .max()
            .unwrap_or(0);
        usize::try_from(largest)
            .map_err(|_| HawDBError::Execution("document ID page exceeds address space".into()))
    }

    /// Visits ordered document IDs after an exclusive cursor by decoding only
    /// document mapping blocks. Returning `false` stops before later IDs.
    pub(crate) fn visit_document_ids_with_task(
        &self,
        kinds: &BTreeSet<SearchProjectionKind>,
        after: Option<&str>,
        task: &RuntimeTaskContext,
        visitor: &mut dyn FnMut(&str) -> Result<bool>,
    ) -> Result<()> {
        super::query_context::checkpoint(task)?;
        // Reuse the block buffer across document mapping pages; each page is
        // checksum-validated after the in-place read.
        let mut bytes = Vec::new();
        for block in self
            .manifest
            .blocks
            .iter()
            .filter(|block| block.kind == BlockKind::Documents)
        {
            super::query_context::checkpoint(task)?;
            if after.is_some_and(|after| block.max_key.as_str() <= after) {
                continue;
            }
            if !crate::projection_id_page::kind_range_intersects(
                &block.min_key,
                &block.max_key,
                kinds,
            ) {
                continue;
            }
            self.read_block_into(block, Some(task), &mut bytes)?;
            validate_document_block(&bytes, self.manifest.generation, block)?;
            let mut cursor = SliceCursor::new(&bytes);
            let count = decode_block_header(
                &mut cursor,
                self.manifest.generation,
                block,
                BlockKind::Documents,
            )?;
            for _ in 0..count {
                super::query_context::checkpoint(task)?;
                let id = cursor.borrowed_string(1024 * 1024)?;
                let _length = cursor.u32()?;
                if after.is_some_and(|after| id <= after) {
                    continue;
                }
                if !visitor(id)? {
                    return Ok(());
                }
            }
        }
        super::query_context::checkpoint(task)
    }

    /// Maps a strictly ascending list of document IDs to their strictly
    /// ascending lexical document ordinals by reading only the document
    /// mapping blocks whose `[min_key, max_key]` bounds intersect the slice.
    pub(crate) fn resolve_sorted_document_ordinals(
        &self,
        sorted_ids: &[String],
        context: Option<super::QueryContext<'_>>,
    ) -> Result<Vec<u64>> {
        super::query_context::check(context)?;
        if sorted_ids.is_empty() {
            return Ok(Vec::new());
        }
        let task = context.map(|ctx| ctx.task);
        let mut ordinals = Vec::with_capacity(sorted_ids.len());
        let mut cursor = 0usize;
        let mut bytes = Vec::new();
        for block in self
            .manifest
            .blocks
            .iter()
            .filter(|block| block.kind == BlockKind::Documents)
        {
            super::query_context::check(context)?;
            if cursor >= sorted_ids.len() {
                break;
            }
            if block.max_key.as_str() < sorted_ids[cursor].as_str() {
                continue;
            }
            if sorted_ids[cursor].as_str() < block.min_key.as_str() {
                cursor +=
                    sorted_ids[cursor..].partition_point(|id| id.as_str() < block.min_key.as_str());
                if cursor >= sorted_ids.len() {
                    break;
                }
            }
            if sorted_ids[cursor].as_str() > block.max_key.as_str() {
                continue;
            }
            self.read_block_into(block, task, &mut bytes)?;
            validate_document_block(&bytes, self.manifest.generation, block)?;
            let mut slice = SliceCursor::new(&bytes);
            let count = decode_block_header(
                &mut slice,
                self.manifest.generation,
                block,
                BlockKind::Documents,
            )?;
            for offset in 0..count {
                super::query_context::check(context)?;
                let id = slice.borrowed_string(1024 * 1024)?;
                let _length = slice.u32()?;
                while cursor < sorted_ids.len() && sorted_ids[cursor].as_str() < id {
                    cursor += 1;
                }
                if cursor >= sorted_ids.len() {
                    break;
                }
                if sorted_ids[cursor].as_str() == id {
                    let ordinal = block
                        .ordinal_start
                        .checked_add(u64::from(offset))
                        .ok_or_else(|| {
                            HawDBError::Storage("lexical document ordinal overflow".to_string())
                        })?;
                    ordinals.push(ordinal);
                    cursor += 1;
                }
            }
        }
        Ok(ordinals)
    }

    /// Conservative capacity for one mapping block and transient decoded IDs.
    /// Probes run sequentially, so a caller can retain this admission across them.
    pub(crate) fn document_id_probe_memory_bytes(&self) -> Result<usize> {
        let largest = self
            .manifest
            .blocks
            .iter()
            .filter(|block| block.kind == BlockKind::Documents)
            .map(|block| block.length)
            .max()
            .unwrap_or(0);
        let bytes = usize::try_from(largest)
            .map_err(|_| HawDBError::Execution("document ID probe exceeds address space".into()))?;
        bytes
            .checked_mul(8)
            .and_then(|bytes| bytes.checked_add(4 * std::mem::size_of::<String>()))
            .ok_or_else(|| HawDBError::Execution("document ID probe capacity overflow".into()))
    }

    /// Probes one document ID through its bounded, file-backed mapping block.
    ///
    /// The manifest keeps document blocks ordered by their ID bounds, so a
    /// membership probe reads at most one already-admitted block. This keeps
    /// callers from retaining a complete artifact ID set merely to resolve a
    /// newer segment's version of a document.
    pub(crate) fn probe_document_id(&self, document_id: &str) -> Result<DocumentIdProbe> {
        self.probe_document_id_with_admission(document_id, None)
    }

    pub(crate) fn probe_document_id_with_admission(
        &self,
        document_id: &str,
        admission: Option<(&crate::build_memory::read::ReadAdmission<'_>, u64)>,
    ) -> Result<DocumentIdProbe> {
        let context =
            admission.map(|(admission, _)| super::QueryContext::from_read_admission(admission));
        super::query_context::check(context)?;
        let Some(block) = self.document_id_probe_block(document_id) else {
            return Ok(DocumentIdProbe {
                present: false,
                bytes_read: 0,
            });
        };

        let _decode = admission
            .map(|(admission, _)| admission.scratch(self.document_id_probe_memory_bytes()?))
            .transpose()?;
        if block.length > self.config.max_block_bytes.get() {
            return Err(HawDBError::Storage(
                "lexical document block exceeds read budget".into(),
            ));
        }
        let bytes = match admission {
            Some((admission, maximum)) => admission.read_file_range(
                &self.file,
                self.manifest.artifact_len,
                maximum,
                crate::build_memory::read::FileRange {
                    offset: block.offset,
                    length: block.length,
                    checksum: block.checksum,
                },
            )?,
            None => crate::build_memory::read::ReadBytes::unaccounted(self.read_block(block)?),
        };
        probe_document_bytes(
            &bytes,
            self.manifest.generation,
            block,
            document_id,
            context,
        )
    }

    /// Borrow one query-funded block under the original task's I/O scope.
    pub(crate) fn probe_document_id_with_query(
        &self,
        document_id: &str,
        context: super::QueryContext<'_>,
    ) -> Result<DocumentIdProbe> {
        context.checkpoint()?;
        let Some(block) = self.document_id_probe_block(document_id) else {
            return Ok(DocumentIdProbe {
                present: false,
                bytes_read: 0,
            });
        };
        let (bytes, _memory) = self.read_probe_block_with_query(block, context)?;
        let result = probe_document_bytes(
            &bytes,
            self.manifest.generation,
            block,
            document_id,
            Some(context),
        )?;
        context.checkpoint()?;
        Ok(result)
    }

    /// Reads and checksums one query-funded document mapping block.
    fn read_probe_block_with_query(
        &self,
        block: &BlockDescriptor,
        context: super::QueryContext<'_>,
    ) -> Result<(Vec<u8>, hawdb_executor::QueryMemoryLease)> {
        if block.length > self.config.max_block_bytes.get()
            || block
                .offset
                .checked_add(block.length)
                .is_none_or(|end| end > self.manifest.artifact_len)
        {
            return Err(HawDBError::Storage(
                "lexical document range exceeds its artifact or read budget".into(),
            ));
        }
        let length = usize::try_from(block.length)
            .map_err(|_| HawDBError::Execution("document ID probe exceeds address space".into()))?;
        let memory = context.memory.reserve(length)?;
        let mut bytes = vec![0; length];
        let mut input = crate::build_memory::read::QueryFileRange {
            file: &self.file,
            expected_length: Some(self.manifest.artifact_len),
            offset: block.offset,
            remaining: block.length,
            context,
            require_execution: context.execution.is_some(),
        };
        std::io::Read::read_exact(&mut input, &mut bytes)
            .map_err(crate::build_memory::read::io_error)?;
        if super::checksum(&bytes) != block.checksum {
            return Err(HawDBError::SearchProjectionIntegrity {
                detail: "lexical document block checksum mismatch".into(),
                artifact: None,
            });
        }
        Ok((bytes, memory))
    }

    /// A prober for ascending document IDs that reads, verifies and validates
    /// each document mapping block once, however many probed IDs it holds
    /// (#1917). It holds at most one block, query-funded under `context`.
    pub(crate) fn document_id_prober<'a>(
        &'a self,
        context: Option<super::QueryContext<'a>>,
    ) -> DocumentIdProber<'a> {
        DocumentIdProber {
            projection: self,
            context,
            current: None,
        }
    }

    fn document_id_probe_block(&self, document_id: &str) -> Option<&BlockDescriptor> {
        let blocks = &self.manifest.blocks;
        let index = blocks.partition_point(|block| {
            block.kind == BlockKind::Documents && block.max_key.as_str() < document_id
        });
        blocks.get(index).filter(|block| {
            block.kind == BlockKind::Documents && block.min_key.as_str() <= document_id
        })
    }
}

/// The verified block a [`DocumentIdProber`] scans forward.
struct ProbedBlock<'a> {
    descriptor: &'a BlockDescriptor,
    bytes: Vec<u8>,
    _memory: Option<hawdb_executor::QueryMemoryLease>,
    /// Offset of the first entry not yet passed, and the entries from it on.
    offset: usize,
    remaining: usize,
    /// The last passed entry; a probe at or below its ID rescans the block.
    passed: Option<usize>,
    first_entry: usize,
    count: usize,
}

pub(crate) struct DocumentIdProber<'a> {
    projection: &'a LexicalProjectionReader,
    context: Option<super::QueryContext<'a>>,
    current: Option<ProbedBlock<'a>>,
}

impl DocumentIdProber<'_> {
    /// Equals [`LexicalProjectionReader::probe_document_id_with_query`] (or
    /// `probe_document_id` without a query), except that `bytes_read` is
    /// zero when the block was already read for an earlier probe.
    pub(crate) fn probe(&mut self, document_id: &str) -> Result<DocumentIdProbe> {
        if let Some(context) = self.context {
            context.checkpoint()?;
        }
        let projection = self.projection;
        let Some(descriptor) = projection.document_id_probe_block(document_id) else {
            return Ok(DocumentIdProbe {
                present: false,
                bytes_read: 0,
            });
        };
        let mut bytes_read = 0;
        if self
            .current
            .as_ref()
            .is_none_or(|current| !std::ptr::eq(current.descriptor, descriptor))
        {
            // Release the previous block before admitting the next one.
            self.current = None;
            let (bytes, memory) = match self.context {
                Some(context) => {
                    let (bytes, memory) =
                        projection.read_probe_block_with_query(descriptor, context)?;
                    (bytes, Some(memory))
                }
                None => {
                    if descriptor.length > projection.config.max_block_bytes.get() {
                        return Err(HawDBError::Storage(
                            "lexical document block exceeds read budget".into(),
                        ));
                    }
                    (projection.read_block(descriptor)?, None)
                }
            };
            validate_document_block_with_context(
                &bytes,
                projection.manifest.generation,
                descriptor,
                self.context,
            )?;
            let mut cursor = SliceCursor::new(&bytes);
            let count = decode_block_header(
                &mut cursor,
                projection.manifest.generation,
                descriptor,
                BlockKind::Documents,
            )? as usize;
            bytes_read = bytes.len() as u64;
            let first_entry = cursor.offset;
            self.current = Some(ProbedBlock {
                descriptor,
                bytes,
                _memory: memory,
                offset: first_entry,
                remaining: count,
                passed: None,
                first_entry,
                count,
            });
        }
        let block = self.current.as_mut().expect("a probed block was loaded");
        if let Some(passed) = block.passed {
            let mut cursor = SliceCursor {
                bytes: &block.bytes,
                offset: passed,
            };
            if cursor.borrowed_string(1024 * 1024)? >= document_id {
                block.offset = block.first_entry;
                block.remaining = block.count;
                block.passed = None;
            }
        }
        let mut cursor = SliceCursor {
            bytes: &block.bytes,
            offset: block.offset,
        };
        let mut present = false;
        while block.remaining > 0 {
            super::query_context::check(self.context)?;
            let entry = cursor.offset;
            let id = cursor.borrowed_string(1024 * 1024)?;
            let ordering = id.cmp(document_id);
            if ordering.is_ge() {
                // Later probes start at this entry again.
                present = ordering.is_eq();
                cursor.offset = entry;
                break;
            }
            let _length = cursor.u32()?;
            block.remaining -= 1;
            block.passed = Some(entry);
        }
        block.offset = cursor.offset;
        Ok(DocumentIdProbe {
            present,
            bytes_read,
        })
    }
}

fn probe_document_bytes(
    bytes: &[u8],
    generation: u64,
    block: &BlockDescriptor,
    document_id: &str,
    context: Option<super::QueryContext<'_>>,
) -> Result<DocumentIdProbe> {
    validate_document_block_with_context(bytes, generation, block, context)?;
    let mut cursor = SliceCursor::new(bytes);
    let count = decode_block_header(&mut cursor, generation, block, BlockKind::Documents)?;
    for _ in 0..count {
        super::query_context::check(context)?;
        let id = cursor.borrowed_string(1024 * 1024)?;
        let ordering = id.cmp(document_id);
        if ordering.is_ge() {
            return Ok(DocumentIdProbe {
                present: ordering.is_eq(),
                bytes_read: bytes.len() as u64,
            });
        }
        let _length = cursor.u32()?;
    }
    Ok(DocumentIdProbe {
        present: false,
        bytes_read: bytes.len() as u64,
    })
}

pub(super) fn validate_document_block(
    bytes: &[u8],
    generation: u64,
    descriptor: &BlockDescriptor,
) -> Result<()> {
    validate_document_block_with_context(bytes, generation, descriptor, None)
}

fn validate_document_block_with_context(
    bytes: &[u8],
    generation: u64,
    descriptor: &BlockDescriptor,
    context: Option<super::QueryContext<'_>>,
) -> Result<()> {
    let mut cursor = SliceCursor::new(bytes);
    let count = decode_block_header(&mut cursor, generation, descriptor, BlockKind::Documents)?;
    let mut first = None;
    let mut previous = None;
    for _ in 0..count {
        super::query_context::check(context)?;
        let id = cursor.borrowed_string(1024 * 1024)?;
        let _length = cursor.u32()?;
        if previous.is_some_and(|previous: &str| previous >= id) {
            return Err(HawDBError::Storage(
                "lexical document IDs are not ordered".to_string(),
            ));
        }
        first.get_or_insert(id);
        previous = Some(id);
    }
    if !cursor.is_empty()
        || first != Some(descriptor.min_key.as_str())
        || previous != Some(descriptor.max_key.as_str())
    {
        return Err(HawDBError::Storage(
            "lexical document mapping bounds are invalid".to_string(),
        ));
    }
    Ok(())
}
