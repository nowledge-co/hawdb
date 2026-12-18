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

//! Private compaction output is discarded if any later source check fails.

use super::*;
use crate::out_of_core::hydration::{self, selected_body, RangeReader, ReadAdmission};
use hawdb_storage::file_io::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

struct Consumer<'a, 'g> {
    file: File,
    writer: &'a mut SearchOutOfCoreGenerationWriter,
    reader: &'a SearchOutOfCoreReader,
    memory: &'a BuildMemory,
    task: &'a RuntimeTaskContext,
    /// The scheduled merge's QoS slices, admitted once per copied document.
    gate: Option<&'a mut SliceGate<'g>>,
    artifact_index: usize,
    #[cfg(feature = "vector-search")]
    selection_start: usize,
    incremental_base_index: Option<usize>,
    content_segment_id: u64,
    external_vectors: Option<(crate::out_of_core::vector_segment::SegmentVectorIndex, u64)>,
    base_vector_index: Option<crate::out_of_core::vector_segment::SegmentVectorIndex>,
    documents: usize,
    bytes: u64,
}
impl selected_body::Consumer for Consumer<'_, '_> {
    fn start(&mut self, id: &str) -> Result<bool> {
        let selected = self
            .reader
            .visibility
            .is_visible(self.content_segment_id, id);
        if selected {
            self.file.set_len(0)?;
            self.file.seek(SeekFrom::Start(0))?;
        }
        Ok(selected)
    }
    fn body(&mut self, bytes: &[u8]) -> Result<()> {
        self.file.write_all(bytes)?;
        Ok(())
    }
    fn finish(&mut self, mut receipt: selected_body::Receipt) -> Result<()> {
        #[cfg(test)]
        stop_after::copied();
        if let Some(gate) = self.gate.as_deref_mut() {
            gate.admit(self.task)?;
        }
        let drops_raw = self.reader.segments[self.artifact_index]
            .vector_quantization
            .drops_raw_vectors();
        let mut _embedding_lease = None;
        let quantized_vec_ordinal = if drops_raw {
            match self.external_vectors.as_ref() {
                Some((index, _)) => index.lookup_ordinal(&receipt.header.header.id)?,
                None => None,
            }
        } else {
            if receipt.header.header.embedding.is_none()
                && let Some((ref index, payload_offset)) = self.external_vectors
                && let Some((embedding, lease)) = self.reader.segments[self.artifact_index]
                    .lookup_external_embedding(
                        index,
                        payload_offset,
                        &receipt.header.header.id,
                        self.memory,
                        self.task,
                    )?
            {
                receipt.header.header.embedding = Some(embedding);
                _embedding_lease = Some(lease);
            }
            None
        };
        let has_embedding = receipt.header.header.embedding.is_some();
        let base_ordinal =
            if has_embedding && self.incremental_base_index == Some(self.artifact_index) {
                let index = self
                    .base_vector_index
                    .as_ref()
                    .or_else(|| self.external_vectors.as_ref().map(|(index, _)| index))
                    .ok_or_else(|| HawDBError::SearchProjectionIntegrity {
                        detail: "incremental DiskANN base vector directory is missing".into(),
                        artifact: None,
                    })?;
                Some(
                    index
                        .lookup_ordinal(&receipt.header.header.id)?
                        .ok_or_else(|| HawDBError::SearchProjectionIntegrity {
                            detail: format!(
                            "document {} is missing from incremental DiskANN base vector directory",
                            receipt.header.header.id
                        ),
                            artifact: None,
                        })?,
                )
            } else {
                None
            };
        self.writer.push_reader(
            receipt.header.header,
            RangeReader {
                file: &self.file,
                offset: 0,
                remaining: receipt.body_bytes,
            },
            crate::SearchDocumentBody {
                bytes: receipt.body_bytes,
                expected_checksum: Some(receipt.body_checksum),
            },
        )?;
        if drops_raw {
            #[cfg(feature = "vector-search")]
            self.writer.record_raw_quantized_source(
                (self.artifact_index - self.selection_start) as u32,
                quantized_vec_ordinal,
            )?;
            #[cfg(not(feature = "vector-search"))]
            let _ = quantized_vec_ordinal;
        }
        if let Some(old_ordinal) = base_ordinal {
            self.writer.record_incremental_base_vector(old_ordinal)?;
        } else if has_embedding {
            self.writer.record_incremental_inserted_vector()?;
        }
        self.documents = self
            .documents
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("compaction document count overflow".into()))?;
        self.bytes = self
            .bytes
            .checked_add(receipt.body_bytes)
            .ok_or_else(|| HawDBError::Storage("compaction body bytes overflow".into()))?;
        Ok(())
    }
}

pub(super) fn copy(
    reader: &SearchOutOfCoreReader,
    selection: &Selection,
    writer: &mut SearchOutOfCoreGenerationWriter,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
    gate: Option<&mut SliceGate<'_>>,
    incremental_base_index: Option<usize>,
) -> Result<SearchOutOfCoreMetrics> {
    #[cfg(feature = "vector-search")]
    if writer.options.vector_quantization.drops_raw_vectors()
        && crate::out_of_core::migration::source_vector_quantization(&reader.manifest)
            .drops_raw_vectors()
    {
        let sources = reader.segments[selection.start..selection.end]
            .iter()
            .map(|segment| {
                segment
                    .rabitq_projection
                    .as_ref()
                    .and_then(|projection| projection.quantized_source())
            })
            .collect();
        writer.enable_raw_quantized_compaction(sources)?;
    }
    let mut previous = None;
    let ordered = reader.segments[selection.start..selection.end]
        .iter()
        .flat_map(|artifact| &artifact.descriptor.segments)
        .all(|segment| {
            let ordered = previous.is_none_or(|last| last < segment.first_document_id.as_str());
            previous = Some(segment.last_document_id.as_str());
            ordered
        });
    if !ordered {
        return merge::copy(
            reader,
            selection,
            writer,
            memory,
            task,
            gate,
            incremental_base_index,
        );
    }
    let path = crate::build_memory::path::OwnedPath::join(
        &writer.stage.path,
        Path::new("compaction-source.body"),
        memory,
        task,
    )?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&*path)?;
    let mut consumer = Consumer {
        file,
        writer,
        reader,
        memory,
        task,
        gate,
        artifact_index: selection.start,
        #[cfg(feature = "vector-search")]
        selection_start: selection.start,
        incremental_base_index,
        content_segment_id: 0,
        external_vectors: None,
        base_vector_index: None,
        documents: 0,
        bytes: 0,
    };
    let mut metrics = SearchOutOfCoreMetrics::default();
    let mut previous_last = None;
    for (offset, artifact) in reader.segments[selection.start..selection.end]
        .iter()
        .enumerate()
    {
        consumer.artifact_index = selection.start + offset;
        consumer.content_segment_id = artifact.content_segment_id;
        for segment in &artifact.descriptor.segments {
            checkpoint(task)?;
            consumer.external_vectors = None;
            consumer.base_vector_index = None;
            if artifact.vector_storage.is_deduplicated() {
                consumer.external_vectors = Some(artifact.open_external_vector_index(
                    segment,
                    reader.manifest.embedding_dimension,
                    memory,
                    task,
                )?);
            } else if incremental_base_index == Some(consumer.artifact_index) {
                consumer.base_vector_index = Some(
                    artifact
                        .open_external_vector_index(
                            segment,
                            reader.manifest.embedding_dimension,
                            memory,
                            task,
                        )?
                        .0,
                );
            }
            if previous_last.is_some_and(|previous| previous >= segment.first_document_id.as_str())
            {
                return Err(HawDBError::Storage(
                    "compaction source document ranges overlap".into(),
                ));
            }
            previous_last = Some(segment.last_document_id.as_str());
            let range = segment.payload_range.ok_or_else(|| {
                HawDBError::Storage("compaction source has no payload range".into())
            })?;
            let admission = ReadAdmission {
                memory,
                task,
                max_header_bytes: reader.config.max_document_header_bytes.get(),
            };
            hydration::read_validated(
                RangeReader {
                    file: &artifact.payload,
                    offset: range.offset,
                    remaining: range.length,
                },
                range.length,
                range.checksum,
                reader.config.max_uncompressed_segment_bytes.get(),
                Some(admission),
                |text| {
                    selected_body::visit(
                        text,
                        segment,
                        &mut consumer,
                        reader
                            .lexical_source_policy()
                            .max_document_source_bytes()
                            .get(),
                        admission,
                    )
                },
            )?;
            metrics.segment_range_reads += 1;
            metrics.segment_bytes_read = metrics
                .segment_bytes_read
                .checked_add(range.length)
                .ok_or_else(|| HawDBError::Storage("compaction read bytes overflow".into()))?;
        }
    }
    metrics.hydration_segment_bytes_read = metrics.segment_bytes_read;
    metrics.streamed_documents = consumer.documents;
    metrics.streamed_body_bytes = consumer.bytes;
    Ok(metrics)
}

mod merge;

/// Test hook: cancels an armed token once more than the armed number of
/// documents have been copied, so the copy's next checkpoint stops the merge
/// exactly as the task deadline would.
#[cfg(test)]
pub(in crate::out_of_core::generation_writer) mod stop_after {
    use hawdb_core::RuntimeCancellationToken;
    use std::cell::RefCell;
    thread_local! {
        static ARMED: RefCell<Option<(usize, RuntimeCancellationToken)>> = const { RefCell::new(None) };
    }
    pub(in crate::out_of_core::generation_writer) fn arm(
        documents: usize,
        token: RuntimeCancellationToken,
    ) {
        ARMED.with(|armed| *armed.borrow_mut() = Some((documents, token)));
    }
    pub(in crate::out_of_core::generation_writer) fn disarm() {
        ARMED.with(|armed| *armed.borrow_mut() = None);
    }
    pub(super) fn copied() {
        ARMED.with(|armed| {
            if let Some((remaining, token)) = armed.borrow_mut().as_mut() {
                if *remaining == 0 {
                    token.cancel();
                } else {
                    *remaining -= 1;
                }
            }
        });
    }
}
