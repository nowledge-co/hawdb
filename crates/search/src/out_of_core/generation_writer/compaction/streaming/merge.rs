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

//! Merge overlapping content ranges without retaining document bodies in RAM.

use super::*;
use crate::analyzer_stream::Control;
use crate::build_memory::reserve_capacity;
use crate::document_encoding::{streamed, HeaderSource};
use crate::out_of_core::generation_writer::spool::{
    SpoolCursor, SpoolRecord, SpoolSource, SPOOL_HEADER,
};
use crate::SearchDocumentBody;

struct Capture<'a> {
    body: File,
    output: File,
    reader: &'a SearchOutOfCoreReader,
    writer: &'a mut SearchOutOfCoreGenerationWriter,
    memory: &'a BuildMemory,
    task: &'a RuntimeTaskContext,
    artifact_index: usize,
    content_segment_id: u64,
    external_vectors: Option<(crate::out_of_core::vector_segment::SegmentVectorIndex, u64)>,
    base_vector_index: Option<crate::out_of_core::vector_segment::SegmentVectorIndex>,
    base_ordinals: Option<std::io::BufWriter<File>>,
    quantized_ordinals: Option<std::io::BufWriter<File>>,
    documents: usize,
    spool_bytes: &'a mut u64,
    body_bytes: u64,
}

impl selected_body::Consumer for Capture<'_> {
    fn start(&mut self, id: &str) -> Result<bool> {
        let selected = self
            .reader
            .visibility
            .is_visible(self.content_segment_id, id);
        if selected {
            self.body.set_len(0)?;
            self.body.seek(SeekFrom::Start(0))?;
        }
        Ok(selected)
    }

    fn body(&mut self, bytes: &[u8]) -> Result<()> {
        self.body.write_all(bytes)?;
        Ok(())
    }

    fn finish(&mut self, mut receipt: selected_body::Receipt) -> Result<()> {
        #[cfg(test)]
        super::stop_after::copied();
        checkpoint(self.task)?;
        let drops_raw = self.reader.segments[self.artifact_index]
            .vector_quantization
            .drops_raw_vectors();
        let mut _embedding_lease = None;
        if drops_raw {
            let quantized_vec_ordinal = match self.external_vectors.as_ref() {
                Some((index, _)) => index.lookup_ordinal(&receipt.header.header.id)?,
                None => None,
            };
            if let Some(q_writer) = self.quantized_ordinals.as_mut() {
                self.writer.stage.reserve_additional_disk(8)?;
                q_writer.write_all(&quantized_vec_ordinal.unwrap_or(u64::MAX).to_le_bytes())?;
            }
        } else if receipt.header.header.embedding.is_none()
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
        if receipt.header.header.embedding.is_some()
            && let Some(base_ordinals) = self.base_ordinals.as_mut()
        {
            let index = self
                .base_vector_index
                .as_ref()
                .or_else(|| self.external_vectors.as_ref().map(|(index, _)| index))
                .ok_or_else(|| HawDBError::SearchProjectionIntegrity {
                    detail: "incremental DiskANN base vector directory is missing".into(),
                    artifact: None,
                })?;
            let ordinal = index
                .lookup_ordinal(&receipt.header.header.id)?
                .ok_or_else(|| HawDBError::SearchProjectionIntegrity {
                    detail: format!(
                        "document {} is missing from incremental DiskANN base vector directory",
                        receipt.header.header.id
                    ),
                    artifact: None,
                })?;
            let ordinal_u32 = u32::try_from(ordinal).map_err(|_| {
                HawDBError::Storage("incremental DiskANN ordinal exceeds u32".into())
            })?;
            self.writer.stage.reserve_additional_disk(4)?;
            base_ordinals.write_all(&ordinal_u32.to_le_bytes())?;
        }
        let binary_spool = self.writer.options.storage_format()
            != crate::out_of_core::SearchOutOfCoreStorageFormat::Compatible;
        let bytes = if binary_spool {
            streamed::binary_record_len(receipt.header.header(), receipt.body_bytes)?
        } else {
            streamed::record_len(receipt.header.header(), receipt.body_bytes)?
        }
        .checked_add(16)
        .ok_or_else(|| HawDBError::Storage("compaction spool size overflow".into()))?;
        let next_spool_bytes = self
            .spool_bytes
            .checked_add(bytes)
            .ok_or_else(|| HawDBError::Storage("compaction spool size overflow".into()))?;
        if next_spool_bytes > self.writer.options.max_spool_bytes.get() {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::SpillBytes,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "search compaction input spool",
                requested: bytes,
                used: *self.spool_bytes,
                budget: self.writer.options.max_spool_bytes.get(),
                budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxSpoolBytes,
                message: "compaction input spool exceeds admission".into(),
            }
            .into_error());
        }
        let total = next_spool_bytes;
        self.writer.stage.reserve_additional_disk(bytes)?;
        let control = Control {
            memory: Some(crate::analyzer_memory::Memory::Build(self.memory)),
            task: Some(self.task),
            ..Control::default()
        };
        if binary_spool {
            let mut emb_scratch = Vec::new();
            let digest_emb = super::super::super::spool::canonical_digest_embedding(
                receipt.header.header().embedding,
                self.writer.options.vector_quantization,
                &mut emb_scratch,
            );
            streamed::write_binary_frame_with_digest_embedding(
                &mut self.output,
                receipt.header.header(),
                &mut RangeReader {
                    file: &self.body,
                    offset: 0,
                    remaining: receipt.body_bytes,
                },
                SearchDocumentBody {
                    bytes: receipt.body_bytes,
                    expected_checksum: Some(receipt.body_checksum),
                },
                self.writer.options.max_record_bytes.get(),
                control,
                Some(digest_emb),
            )?;
        } else {
            streamed::write_frame(
                &mut self.output,
                receipt.header.header(),
                &mut RangeReader {
                    file: &self.body,
                    offset: 0,
                    remaining: receipt.body_bytes,
                },
                SearchDocumentBody {
                    bytes: receipt.body_bytes,
                    expected_checksum: Some(receipt.body_checksum),
                },
                self.writer.options.max_record_bytes.get(),
                control,
            )?;
        }
        *self.spool_bytes = total;
        self.documents = self
            .documents
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("compaction document count overflow".into()))?;
        self.body_bytes = self
            .body_bytes
            .checked_add(receipt.body_bytes)
            .ok_or_else(|| HawDBError::Storage("compaction body bytes overflow".into()))?;
        Ok(())
    }
}

struct Source {
    cursor: SpoolCursor,
    head: Option<SpoolRecord>,
    quantized_ordinals: Option<std::io::BufReader<File>>,
}

pub(super) fn copy(
    reader: &SearchOutOfCoreReader,
    selection: &Selection,
    writer: &mut SearchOutOfCoreGenerationWriter,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
    mut gate: Option<&mut SliceGate<'_>>,
    incremental_base_index: Option<usize>,
) -> Result<SearchOutOfCoreMetrics> {
    let body_path = crate::build_memory::path::OwnedPath::join(
        &writer.stage.path,
        Path::new("compaction-source.body"),
        memory,
        task,
    )?;
    let base_offset = incremental_base_index.and_then(|idx| idx.checked_sub(selection.start));
    let base_ordinals_path = if base_offset.is_some() {
        Some(crate::build_memory::path::OwnedPath::join(
            &writer.stage.path,
            Path::new("compaction-base-ordinals.bin"),
            memory,
            task,
        )?)
    } else {
        None
    };
    let fan_in = selection.end - selection.start;
    let mut sources = Vec::<Source>::new();
    let mut source_memory = memory.retained.reserve(0)?;
    reserve_capacity(&mut sources, fan_in, &mut source_memory)?;
    let mut metrics = SearchOutOfCoreMetrics::default();
    let mut spool_bytes = 0u64;
    for (ordinal, artifact) in reader.segments[selection.start..selection.end]
        .iter()
        .enumerate()
    {
        checkpoint(task)?;
        let name_memory = memory.retained.reserve(64)?;
        let name = format!("compaction-source-{ordinal}.spool");
        let path = crate::build_memory::path::OwnedPath::join(
            &writer.stage.path,
            Path::new(&name),
            memory,
            task,
        )?;
        drop(name);
        drop(name_memory);
        let mut output = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&*path)?;
        let header_bytes = SPOOL_HEADER.len() as u64;
        let next_spool_bytes = spool_bytes
            .checked_add(header_bytes)
            .ok_or_else(|| HawDBError::Storage("compaction spool size overflow".into()))?;
        if next_spool_bytes > writer.options.max_spool_bytes.get() {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::SpillBytes,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "search compaction input spool",
                requested: header_bytes,
                used: spool_bytes,
                budget: writer.options.max_spool_bytes.get(),
                budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxSpoolBytes,
                message: "compaction input spool exceeds admission".into(),
            }
            .into_error());
        }
        spool_bytes = next_spool_bytes;
        writer
            .stage
            .reserve_additional_disk(SPOOL_HEADER.len() as u64)?;
        output.write_all(SPOOL_HEADER)?;
        let body = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&*body_path)?;
        let base_ordinals = if base_offset == Some(ordinal) {
            let ordinals_path = base_ordinals_path
                .as_ref()
                .expect("base_ordinals_path present when base_offset is Some");
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&**ordinals_path)?;
            Some(std::io::BufWriter::with_capacity(
                crate::build_memory::SPOOL_BUFFER_BYTES,
                file,
            ))
        } else {
            None
        };
        let quantized_ordinals_path = if artifact.vector_quantization.drops_raw_vectors() {
            let q_name = format!("compaction-quantized-ordinals-{ordinal}.bin");
            let q_path = crate::build_memory::path::OwnedPath::join(
                &writer.stage.path,
                Path::new(&q_name),
                memory,
                task,
            )?;
            Some(q_path)
        } else {
            None
        };
        let quantized_ordinals = if let Some(q_path) = quantized_ordinals_path.as_ref() {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&**q_path)?;
            Some(std::io::BufWriter::with_capacity(
                crate::build_memory::SPOOL_BUFFER_BYTES,
                file,
            ))
        } else {
            None
        };
        let mut capture = Capture {
            body,
            output,
            reader,
            writer,
            memory,
            task,
            artifact_index: selection.start + ordinal,
            content_segment_id: artifact.content_segment_id,
            external_vectors: None,
            base_vector_index: None,
            base_ordinals,
            quantized_ordinals,
            documents: 0,
            spool_bytes: &mut spool_bytes,
            body_bytes: 0,
        };
        for segment in &artifact.descriptor.segments {
            checkpoint(task)?;
            capture.external_vectors = None;
            capture.base_vector_index = None;
            if artifact.vector_storage.is_deduplicated() {
                capture.external_vectors = Some(artifact.open_external_vector_index(
                    segment,
                    reader.manifest.embedding_dimension,
                    memory,
                    task,
                )?);
            } else if base_offset == Some(ordinal) {
                capture.base_vector_index = Some(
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
                        &mut capture,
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
        metrics.streamed_documents += capture.documents;
        metrics.streamed_body_bytes = metrics
            .streamed_body_bytes
            .checked_add(capture.body_bytes)
            .ok_or_else(|| HawDBError::Storage("compaction body bytes overflow".into()))?;
        let document_count = capture.documents;
        capture.output.flush()?;
        if let Some(mut base_ordinals) = capture.base_ordinals.take() {
            base_ordinals.flush()?;
        }
        if let Some(mut quantized_ordinals) = capture.quantized_ordinals.take() {
            quantized_ordinals.flush()?;
        }
        drop(capture);
        let quantized_ordinals_reader = if let Some(q_path) = quantized_ordinals_path.as_ref() {
            Some(std::io::BufReader::with_capacity(
                crate::build_memory::SPOOL_BUFFER_BYTES,
                OpenOptions::new().read(true).open(&**q_path)?,
            ))
        } else {
            None
        };
        let mut cursor = SpoolSource {
            // Auxiliary producer custody remains tracked in #231/#232; this legacy path must migrate.
            held: None,
            path: &path,
            document_count,
            max_record_bytes: writer.options.max_record_bytes.get(),
            max_metadata_fields: writer.options.max_metadata_fields.get(),
            memory: memory.clone(),
        }
        .cursor(task)?;
        let head = cursor.next()?;
        sources.push(Source {
            cursor,
            head,
            quantized_ordinals: quantized_ordinals_reader,
        });
    }
    let mut base_ordinals_reader = if let Some(ordinals_path) = base_ordinals_path.as_ref() {
        let file = OpenOptions::new().read(true).open(&**ordinals_path)?;
        Some(std::io::BufReader::with_capacity(
            crate::build_memory::SPOOL_BUFFER_BYTES,
            file,
        ))
    } else {
        None
    };
    loop {
        checkpoint(task)?;
        let Some(index) = sources
            .iter()
            .enumerate()
            .filter_map(|(index, source)| {
                source
                    .head
                    .as_ref()
                    .map(|head| (index, head.header.id.as_str()))
            })
            .min_by(|left, right| left.1.cmp(right.1))
            .map(|(index, _)| index)
        else {
            break;
        };
        let record = sources[index].head.take().expect("selected merge head");
        if sources.iter().any(|source| {
            source
                .head
                .as_ref()
                .is_some_and(|head| head.header.id == record.header.id)
        }) {
            return Err(HawDBError::Storage(
                "duplicate visible document during compaction".into(),
            ));
        }
        if let Some(gate) = gate.as_deref_mut() {
            gate.admit(task)?;
        }
        let (header, body, bytes) = record.into_body()?;
        let has_embedding = header.embedding.is_some();
        writer.push_admitted_reader(
            header,
            body,
            SearchDocumentBody {
                bytes,
                expected_checksum: None,
            },
        )?;
        if let Some(q_reader) = sources[index].quantized_ordinals.as_mut() {
            use std::io::Read as _;
            let mut buf = [0u8; 8];
            q_reader.read_exact(&mut buf)?;
            let raw_ord = u64::from_le_bytes(buf);
            #[cfg(feature = "vector-search")]
            writer.record_raw_quantized_source(
                index as u32,
                (raw_ord != u64::MAX).then_some(raw_ord),
            )?;
            #[cfg(not(feature = "vector-search"))]
            let _ = raw_ord;
        }
        if has_embedding {
            if base_offset == Some(index)
                && let Some(ordinals_reader) = base_ordinals_reader.as_mut()
            {
                use std::io::Read as _;
                let mut buf = [0u8; 4];
                ordinals_reader.read_exact(&mut buf)?;
                let old_ordinal = u32::from_le_bytes(buf);
                writer.record_incremental_base_vector(u64::from(old_ordinal))?;
            } else {
                writer.record_incremental_inserted_vector()?;
            }
        }
        sources[index].head = sources[index].cursor.next()?;
    }
    metrics.hydration_segment_bytes_read = metrics.segment_bytes_read;
    Ok(metrics)
}
