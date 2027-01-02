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

use super::super::{
    append_sidecar_payload_with_context, postings, SearchOutOfCoreLayoutBody,
    SearchOutOfCoreSegmentLayout, OUT_OF_CORE_LAYOUT_FORMAT,
};
#[cfg(test)]
use super::spool::SpoolSource;
use super::{SearchOutOfCoreGenerationBuildOptions, STAGE_METADATA_FILE, STAGE_VECTOR_FILE};
use crate::build_control::{checkpoint, temporary::RemoveOnDrop};
use crate::build_memory::path::OwnedPath;
use crate::build_memory::{
    checked_mul, grow_slots, reserve_capacity, BuildMemory, SPOOL_BUFFER_BYTES,
};
use crate::document_encoding::{SegmentEncoding, SegmentKind, HEX_BUFFER_BYTES};
use crate::error::{HawDBError, Result};
#[cfg(test)]
use crate::{build_memory::AdmittedDocument, SearchDocument};
use crate::{
    SearchSegmentDescriptorEntry, SearchSegmentPayloadRange,
    SEARCH_FILTER_SEGMENT_TARGET_DOCUMENTS, SEARCH_SEGMENT_PAYLOAD_ARTIFACT_ID,
    SEARCH_SEGMENT_PAYLOAD_FILE,
};
use hawdb_core::RuntimeTaskContext;
use hawdb_executor::QueryMemoryLease;
use hawdb_storage::file_io::{File, OpenOptions};
use std::collections::BTreeSet;
use std::io::{BufWriter, Write};
use std::path::Path;

mod descriptor;
mod descriptor_spool;
use descriptor_spool::DescriptorSpool;
mod document;
use crate::document_encoding::{HeaderSource, RecordSource};
use document::SegmentDocument;
pub(super) mod encoding;
mod paths;

#[cfg(test)]
mod tests;

/// Documents per new segment.
fn segment_target_documents() -> usize {
    #[cfg(test)]
    if let Some(documents) =
        crate::out_of_core::content_blocks::tests::WRITE_SEGMENT_DOCUMENTS.get()
    {
        // Packs several records into one block of one segment for tests.
        return documents;
    }
    SEARCH_FILTER_SEGMENT_TARGET_DOCUMENTS
}

pub(super) struct SegmentArtifactBuilder<'a> {
    descriptor_path: OwnedPath,
    descriptor_temporary: OwnedPath,
    generation: u64,
    options: &'a SearchOutOfCoreGenerationBuildOptions,
    fields: &'a BTreeSet<String>,
    document_file: File,
    metadata_file: File,
    vector_file: File,
    documents: Vec<SegmentDocument>,
    document_has_external_vector: Vec<bool>,
    memory: BuildMemory,
    task: RuntimeTaskContext,
    segment_encoded_bytes: u64,
    descriptor: DescriptorSpool,
    layouts: Vec<SearchOutOfCoreSegmentLayout>,
    document_offset: u64,
    metadata_offset: u64,
    vector_offset: u64,
    next_vector_ordinal: u64,
    storage_format: super::super::SearchOutOfCoreStorageFormat,
    typed_metadata_synopsis: bool,
    id_only_vectors: bool,
    embedding_dimension: Option<usize>,
    next_document_ordinal: u64,
    descriptor_working_bytes: u64,
    peak_segment_document_count: usize,
    peak_segment_encoded_bytes: u64,
    _documents_memory: QueryMemoryLease,
    descriptor_memory: QueryMemoryLease,
    layout_memory: QueryMemoryLease,
    failed: bool,
}

pub(super) struct SegmentArtifactOutput {
    pub(super) layout: SearchOutOfCoreLayoutBody,
    pub(super) descriptor_working_bytes: u64,
    pub(super) descriptor_bytes: u64,
    /// `Some(4)` when the descriptor omits a value set (#1746).
    pub(super) descriptor_version: Option<u16>,
    pub(super) document_payload_bytes: u64,
    pub(super) metadata_payload_bytes: u64,
    pub(super) vector_payload_bytes: u64,
    pub(super) peak_segment_document_count: usize,
    pub(super) peak_segment_encoded_bytes: u64,
    _layout_memory: QueryMemoryLease,
}

impl<'a> SegmentArtifactBuilder<'a> {
    #[cfg(test)]
    pub(super) fn new(
        stage: &Path,
        generation: u64,
        fields: &'a BTreeSet<String>,
        options: &'a SearchOutOfCoreGenerationBuildOptions,
    ) -> Result<Self> {
        Self::new_with_memory(
            stage,
            generation,
            fields,
            options,
            BuildMemory::new(&hawdb_core::RuntimeTaskContext::default())?,
        )
    }

    #[cfg(test)]
    pub(super) fn new_with_memory(
        stage: &Path,
        generation: u64,
        fields: &'a BTreeSet<String>,
        options: &'a SearchOutOfCoreGenerationBuildOptions,
        memory: BuildMemory,
    ) -> Result<Self> {
        Self::new_with_context(
            stage,
            generation,
            fields,
            options,
            memory,
            RuntimeTaskContext::default(),
        )
    }

    pub(super) fn new_with_context(
        stage: &Path,
        generation: u64,
        fields: &'a BTreeSet<String>,
        options: &'a SearchOutOfCoreGenerationBuildOptions,
        memory: BuildMemory,
        task: RuntimeTaskContext,
    ) -> Result<Self> {
        checkpoint(&task)?;
        let documents_memory = memory.retained.reserve(checked_mul(
            segment_target_documents(),
            std::mem::size_of::<SegmentDocument>(),
        )?)?;
        let mut documents = Vec::new();
        documents
            .try_reserve_exact(segment_target_documents())
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!(
                        "search segment document allocation failed: {error}"
                    ))
                })
            })?;
        if documents.capacity() > segment_target_documents() {
            return Err(HawDBError::Execution(
                "search segment document capacity exceeded admission".into(),
            ));
        }
        let descriptor_memory = memory.retained.reserve(0)?;
        let layout_memory = memory.retained.reserve(OUT_OF_CORE_LAYOUT_FORMAT.len())?;
        let paths = paths::Paths::new(stage, &memory, &task)?;
        let descriptor = DescriptorSpool::new(stage, &memory, &task)?;
        Ok(Self {
            descriptor_path: paths.descriptor,
            descriptor_temporary: paths.temporary,
            generation,
            options,
            fields,
            document_file: OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&paths.document)?,
            metadata_file: OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&paths.metadata)?,
            vector_file: File::create(&paths.vector)?,
            documents,
            document_has_external_vector: Vec::with_capacity(segment_target_documents()),
            memory,
            task,
            segment_encoded_bytes: 0,
            descriptor,
            layouts: Vec::new(),
            document_offset: 0,
            metadata_offset: 0,
            vector_offset: 0,
            next_vector_ordinal: 0,
            storage_format: super::super::SearchOutOfCoreStorageFormat::default(),
            typed_metadata_synopsis: false,
            id_only_vectors: false,
            embedding_dimension: None,
            next_document_ordinal: 0,
            descriptor_working_bytes: 0,
            peak_segment_document_count: 0,
            peak_segment_encoded_bytes: 0,
            _documents_memory: documents_memory,
            descriptor_memory,
            layout_memory,
            failed: false,
        })
    }

    pub(super) fn with_storage_format(
        mut self,
        storage_format: super::super::SearchOutOfCoreStorageFormat,
    ) -> Self {
        self.storage_format = storage_format;
        self
    }

    pub(super) fn with_typed_metadata_synopsis(mut self, enabled: bool) -> Self {
        self.typed_metadata_synopsis = enabled;
        self.descriptor.has_typed_synopses = enabled;
        self
    }

    pub(super) fn with_id_only_vectors(mut self, id_only_vectors: bool) -> Self {
        self.id_only_vectors = id_only_vectors;
        self
    }

    pub(super) fn with_embedding_dimension(mut self, embedding_dimension: Option<usize>) -> Self {
        self.embedding_dimension = embedding_dimension;
        self
    }

    #[cfg(test)]
    pub(super) fn build(mut self, source: &SpoolSource) -> Result<SegmentArtifactOutput> {
        source.scan(&mut |ordinal, document| self.push(ordinal, document))?;
        self.finish(source.document_count)
    }

    pub(super) fn finish(mut self, document_count: usize) -> Result<SegmentArtifactOutput> {
        if u64::try_from(document_count).ok() != Some(self.next_document_ordinal) {
            return Err(HawDBError::Storage(
                "search segment document count disagrees with source ordinals".to_string(),
            ));
        }
        self.flush_segment()?;
        for file in [&self.document_file, &self.metadata_file, &self.vector_file] {
            checkpoint(&self.task)?;
            file.sync_all()?;
        }
        let descriptor_bytes = self.write_descriptor(document_count)?;
        Ok(SegmentArtifactOutput {
            layout: SearchOutOfCoreLayoutBody {
                format: postings::layout_format().to_string(),
                generation: self.generation,
                document_count,
                segments: self.layouts,
            },
            descriptor_working_bytes: self.descriptor_working_bytes,
            descriptor_bytes,
            descriptor_version: if self.descriptor.has_typed_synopses {
                Some(crate::out_of_core::TYPED_SYNOPSIS_DESCRIPTOR_VERSION)
            } else if self.descriptor.omits_value_summaries {
                Some(crate::out_of_core::VALUE_SUMMARY_DESCRIPTOR_VERSION)
            } else {
                None
            },
            document_payload_bytes: self.document_offset,
            metadata_payload_bytes: self.metadata_offset,
            vector_payload_bytes: self.vector_offset,
            peak_segment_document_count: self.peak_segment_document_count,
            peak_segment_encoded_bytes: self.peak_segment_encoded_bytes,
            _layout_memory: self.layout_memory,
        })
    }

    #[cfg(test)]
    pub(super) fn push(&mut self, ordinal: u64, document: SearchDocument) -> Result<()> {
        let document = self.memory.admit_document(document)?;
        self.push_admitted(ordinal, document)
    }

    #[cfg(test)]
    pub(super) fn push_admitted(&mut self, ordinal: u64, document: AdmittedDocument) -> Result<()> {
        self.push_document(ordinal, SegmentDocument::Owned(document), false)
    }

    pub(super) fn push_record(
        &mut self,
        ordinal: u64,
        document: super::spool::SpoolRecord,
    ) -> Result<()> {
        self.push_record_with_vector(ordinal, document, false)
    }

    pub(super) fn push_record_with_vector(
        &mut self,
        ordinal: u64,
        document: super::spool::SpoolRecord,
        has_external_vector: bool,
    ) -> Result<()> {
        self.push_document(
            ordinal,
            SegmentDocument::Spool(crate::build_memory::shared::Shared::new(document)),
            has_external_vector,
        )
    }

    fn push_document(
        &mut self,
        ordinal: u64,
        document: SegmentDocument,
        has_external_vector: bool,
    ) -> Result<()> {
        self.check_healthy()?;
        let result = self.push_inner(ordinal, document, has_external_vector);
        self.failed = result.is_err();
        result
    }

    fn push_inner(
        &mut self,
        ordinal: u64,
        document: SegmentDocument,
        has_external_vector: bool,
    ) -> Result<()> {
        checkpoint(&self.task)?;
        if ordinal != self.next_document_ordinal {
            return Err(HawDBError::Storage(format!(
                "search segment document ordinal {ordinal} does not follow {}",
                self.next_document_ordinal
            )));
        }
        let next_document_ordinal = ordinal.checked_add(1).ok_or_else(|| {
            HawDBError::Storage("search segment document ordinal overflow".to_string())
        })?;
        let encoded_bytes = document.encoded_len(Some(&self.task))? as u64;
        let projected = self.segment_encoded_bytes.saturating_add(encoded_bytes);
        if !self.documents.is_empty()
            && (self.documents.len() == segment_target_documents()
                || projected > self.options.max_segment_uncompressed_bytes.get())
        {
            self.flush_segment()?;
        }
        if encoded_bytes.saturating_add(64) > self.options.max_segment_uncompressed_bytes.get() {
            return Err(HawDBError::Storage(format!(
                "search generation document {} cannot fit the admitted segment buffer",
                document.header().id
            )));
        }
        self.segment_encoded_bytes = self.segment_encoded_bytes.saturating_add(encoded_bytes);
        self.documents.push(document);
        self.document_has_external_vector.push(has_external_vector);
        self.next_document_ordinal = next_document_ordinal;
        Ok(())
    }

    fn doc_has_external_vector(&self, idx: usize) -> bool {
        self.document_has_external_vector
            .get(idx)
            .copied()
            .unwrap_or(false)
    }

    fn flush_segment(&mut self) -> Result<()> {
        self.check_healthy()?;
        let result = self.flush_segment_inner();
        self.failed = result.is_err();
        result
    }

    fn check_healthy(&self) -> Result<()> {
        if self.failed {
            return Err(HawDBError::Storage(
                "search segment writer already failed".into(),
            ));
        }
        checkpoint(&self.task)
    }

    fn flush_segment_inner(&mut self) -> Result<()> {
        if self.documents.is_empty() {
            return Ok(());
        }
        grow_slots(&mut self.layouts, &mut self.layout_memory)?;
        let segment_id = self.descriptor.segment_count;
        let (mut descriptor, projected_descriptor_bytes) = descriptor::build_with_typed_synopsis(
            segment_id,
            &self.documents,
            self.fields,
            self.descriptor_working_bytes,
            self.options.max_descriptor_working_bytes.get(),
            self.typed_metadata_synopsis,
            descriptor::Admission {
                memory: &self.memory,
                task: &self.task,
                retained: &mut self.descriptor_memory,
            },
        )?;

        let document_encoding = SegmentEncoding::new_with_context(
            &self.documents,
            SegmentKind::Documents,
            Some(&self.task),
        )?;
        let omit_embeddings = self.storage_format.uses_deduplicated_vectors();
        let (document_length, checksum) =
            match super::super::content_blocks::written_content_encoding() {
                super::super::content_blocks::ContentEncoding::Blocks1 => {
                    encoding::append_block_segment(
                        &mut self.document_file,
                        &document_encoding,
                        self.options.max_segment_uncompressed_bytes.get(),
                        self.options.max_segment_compressed_bytes.get(),
                        omit_embeddings,
                        &self.memory,
                        &self.task,
                    )?
                }
                // Only compatibility tests write the pre-#1917 envelope.
                super::super::content_blocks::ContentEncoding::Stream1 => {
                    let payload =
                        self.encode_segment_payload(segment_id, SegmentKind::Documents)?;
                    let range = append_sidecar_payload_with_context(
                        &mut self.document_file,
                        &mut 0,
                        payload.as_ref(),
                        self.documents.len(),
                        Some(&self.task),
                    )?;
                    (range.length, range.checksum)
                }
            };
        descriptor.payload_range = Some(SearchSegmentPayloadRange {
            artifact_id: SEARCH_SEGMENT_PAYLOAD_ARTIFACT_ID,
            offset: self.document_offset,
            length: document_length,
            checksum,
        });
        self.document_offset = self
            .document_offset
            .checked_add(document_length)
            .ok_or_else(|| HawDBError::Storage("search generation payload overflow".to_string()))?;

        let vector_ordinal_base = self.next_vector_ordinal;
        let metadata = if self.storage_format.uses_metadata_blocks() {
            super::super::metadata_blocks::append_segment_with_vector_flags(
                &mut self.metadata_file,
                &mut self.metadata_offset,
                &self.documents,
                &self.document_has_external_vector,
                vector_ordinal_base,
                super::super::metadata_blocks::AppendMetadataLimits {
                    max_uncompressed_bytes: self.options.max_segment_uncompressed_bytes.get(),
                    max_compressed_bytes: self.options.max_segment_compressed_bytes.get(),
                },
                &self.memory,
                &self.task,
            )?
        } else {
            let metadata_payload = self.encode_segment_payload(
                segment_id,
                SegmentKind::Metadata {
                    vector_ordinal_base,
                },
            )?;
            let range = append_sidecar_payload_with_context(
                &mut self.metadata_file,
                &mut self.metadata_offset,
                metadata_payload.as_ref(),
                self.documents.len(),
                Some(&self.task),
            )?;
            drop(metadata_payload);
            range
        };
        let postings = match self.encode_postings()? {
            Some(encoded) => Some(append_sidecar_payload_with_context(
                &mut self.metadata_file,
                &mut self.metadata_offset,
                &encoded.payload,
                self.documents.len(),
                Some(&self.task),
            )?),
            None => None,
        };

        let vector_count = self
            .documents
            .iter()
            .enumerate()
            .filter(|(idx, document)| {
                document.header().embedding.is_some() || self.doc_has_external_vector(*idx)
            })
            .count();
        self.next_vector_ordinal = vector_ordinal_base.saturating_add(vector_count as u64);
        let (vector_payload, vector_memory) = self.encode_vector_payload(segment_id)?;
        let vectors = append_sidecar_payload_with_context(
            &mut self.vector_file,
            &mut self.vector_offset,
            &vector_payload,
            vector_count,
            Some(&self.task),
        )?;
        drop(vector_payload);
        drop(vector_memory);
        self.descriptor_working_bytes = projected_descriptor_bytes;
        self.descriptor.push(
            &descriptor,
            &self.memory,
            &self.task,
            self.options.max_descriptor_working_bytes.get(),
        )?;
        drop(descriptor);
        self.descriptor_memory
            .shrink(self.descriptor_memory.bytes());
        self.layouts.push(SearchOutOfCoreSegmentLayout {
            segment_id,
            vector_ordinal_base,
            metadata,
            vectors,
            postings,
        });
        self.peak_segment_document_count =
            self.peak_segment_document_count.max(self.documents.len());
        self.peak_segment_encoded_bytes = self
            .peak_segment_encoded_bytes
            .max(self.segment_encoded_bytes);
        self.documents.clear();
        self.document_has_external_vector.clear();
        self.segment_encoded_bytes = 0;
        Ok(())
    }

    fn write_descriptor(&mut self, document_count: usize) -> Result<u64> {
        checkpoint(&self.task)?;
        let _io_memory = self
            .memory
            .spool
            .reserve(SPOOL_BUFFER_BYTES + HEX_BUFFER_BYTES + 32)?;
        let descriptor_bytes;
        {
            let mut file = BufWriter::with_capacity(
                SPOOL_BUFFER_BYTES,
                File::create(&self.descriptor_temporary)?,
            );
            descriptor_bytes = self.descriptor.write_descriptor(
                &mut file,
                document_count,
                self.options.max_descriptor_working_bytes.get(),
                &self.task,
            )?;
            file.flush()?;
            file.get_ref().sync_all()?;
        }
        let mut temporary_guard = RemoveOnDrop::new(&self.descriptor_temporary);
        checkpoint(&self.task)?;
        // Private staging directory: file data is already synced above, and
        // publication syncs the live root directory once before committing the
        // manifest selector.
        hawdb_storage::durability::replace_file_without_dir_sync(
            &self.descriptor_temporary,
            &self.descriptor_path,
        )?;
        temporary_guard.disarm();
        checkpoint(&self.task)?;
        Ok(descriptor_bytes)
    }

    /// Metadata value postings follow the metadata sidecar (#1613).
    fn encode_postings(&self) -> Result<Option<postings::Encoded>> {
        if !postings::write_enabled() {
            return Ok(None);
        }
        let limit = self
            .options
            .max_segment_uncompressed_bytes
            .get()
            .min(self.options.max_segment_compressed_bytes.get());
        postings::encode_with_format_and_vector_flags(
            &self.documents,
            &self.document_has_external_vector,
            Some(postings::EncodeAdmission {
                scratch: &self.memory.spool,
                payload: &self.memory.retained,
            }),
            limit,
            self.storage_format.uses_metadata_blocks(),
            || checkpoint(&self.task),
        )
    }

    /// Binary raw-vector rows are stored uncompressed so serving can read and
    /// verify only selected rows (`out_of_core::vector_segment`).
    fn encode_vector_payload(&self, segment_id: u64) -> Result<(Vec<u8>, QueryMemoryLease)> {
        checkpoint(&self.task)?;
        let mut rows_memory = self.memory.spool.reserve(0)?;
        let limit = self
            .options
            .max_segment_uncompressed_bytes
            .get()
            .min(self.options.max_segment_compressed_bytes.get());
        if self.id_only_vectors {
            let mut ids = Vec::new();
            reserve_capacity(&mut ids, self.documents.len(), &mut rows_memory)?;
            let mut id_bytes = 0usize;
            let mut seen_dimension = None;
            for (idx, document) in self.documents.iter().enumerate() {
                let header = document.header();
                if header.embedding.is_some() || self.doc_has_external_vector(idx) {
                    id_bytes = id_bytes
                        .checked_add(header.id.len())
                        .ok_or_else(|| HawDBError::Storage("search vector IDs overflow".into()))?;
                    if let Some(embedding) = header.embedding {
                        if embedding.is_empty()
                            || seen_dimension.is_some_and(|dim| dim != embedding.len())
                        {
                            return Err(HawDBError::Storage(format!(
                                "search document {} has an invalid embedding dimension",
                                header.id
                            )));
                        }
                        if embedding.iter().any(|value| !value.is_finite()) {
                            return Err(HawDBError::Storage(format!(
                                "search document {} has a non-finite embedding value",
                                header.id
                            )));
                        }
                        seen_dimension = Some(embedding.len());
                    }
                    ids.push(header.id);
                }
            }
            let dimension = seen_dimension.or(self.embedding_dimension).unwrap_or(0);
            let length = super::super::vector_segment::encoded_len_id_only(ids.len(), id_bytes)?;
            if length as u64 > limit {
                return Err(crate::build_control::ConfiguredBudgetRefusal {
                    resource: hawdb_core::ResourceBudgetKind::SpillBytes,
                    scope: hawdb_core::ResourceBudgetScope::Operator,
                    owner: "search generation vector segment",
                    requested: length as u64,
                    used: 0,
                    budget: limit,
                    budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxVectorSegmentBytes,
                    message: format!(
                        "search generation vector segment {segment_id} requires {length} stored bytes, exceeding {limit}"
                    ),
                }
                .into_error());
            }
            let mut payload_memory = self.memory.retained.reserve(0)?;
            let mut payload = Vec::new();
            reserve_capacity(&mut payload, length, &mut payload_memory)?;
            super::super::vector_segment::encode_id_only_ids_into(
                &ids,
                dimension,
                &mut payload,
                || checkpoint(&self.task),
            )?;
            if payload.len() != length {
                return Err(HawDBError::Storage(
                    "search vector segment encoding did not match its admitted length".into(),
                ));
            }
            return Ok((payload, payload_memory));
        }

        let mut rows = Vec::new();
        reserve_capacity(&mut rows, self.documents.len(), &mut rows_memory)?;
        let mut id_bytes = 0usize;
        let mut dimension = 0usize;
        for document in &self.documents {
            let header = document.header();
            if let Some(embedding) = header.embedding {
                id_bytes = id_bytes
                    .checked_add(header.id.len())
                    .ok_or_else(|| HawDBError::Storage("search vector IDs overflow".into()))?;
                dimension = embedding.len();
                rows.push((header.id, embedding));
            }
        }
        let length = super::super::vector_segment::encoded_len(rows.len(), id_bytes, dimension)?;
        if length as u64 > limit {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::SpillBytes,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "search generation vector segment",
                requested: length as u64,
                used: 0,
                budget: limit,
                budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxVectorSegmentBytes,
                message: format!(
                    "search generation vector segment {segment_id} requires {length} stored bytes, exceeding {limit}"
                ),
            }
            .into_error());
        }
        let mut payload_memory = self.memory.retained.reserve(0)?;
        let mut payload = Vec::new();
        reserve_capacity(&mut payload, length, &mut payload_memory)?;
        super::super::vector_segment::encode_into(&rows, &mut payload, || checkpoint(&self.task))?;
        if payload.len() != length {
            return Err(HawDBError::Storage(
                "search vector segment encoding did not match its admitted length".into(),
            ));
        }
        Ok((payload, payload_memory))
    }

    fn encode_segment_payload(
        &self,
        segment_id: u64,
        kind: SegmentKind,
    ) -> Result<encoding::CompressedBuffer> {
        let encoding = SegmentEncoding::new_with_context(&self.documents, kind, Some(&self.task))?;
        encoding::encode_segment_payload_with_context(
            &encoding,
            segment_id,
            kind.name(),
            self.options.max_segment_uncompressed_bytes.get(),
            self.options.max_segment_compressed_bytes.get(),
            &self.memory,
            &self.task,
        )
    }
}

#[cfg(test)]
fn descriptor_working_bytes(descriptor: &SearchSegmentDescriptorEntry) -> u64 {
    let mut bytes = 256u64
        .saturating_add(descriptor.first_document_id.len() as u64)
        .saturating_add(descriptor.last_document_id.len() as u64);
    for (field, summary) in &descriptor.metadata {
        bytes = bytes.saturating_add(192).saturating_add(field.len() as u64);
        for value in &summary.values {
            bytes = bytes.saturating_add(32).saturating_add(value.len() as u64);
        }
    }
    bytes
}
