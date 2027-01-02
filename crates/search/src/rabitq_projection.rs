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

use super::SearchDocument;
use crate::error::{HawDBError, Result};
use hawdb_core::RuntimeTaskContext;
use hawdb_storage::file_io::File;
pub use hawdb_vector_projection::RaBitQBitWidth;
use hawdb_vector_projection::{
    FileProjection, InMemoryProjection, KernelPreference, ProjectionBuildConfig,
    ProjectionBuildReport, ProjectionBuilder, ProjectionError, ProjectionIdentity,
    ProjectionManifest, ProjectionSearchOptions, ProjectionSearchReport, ProjectionWriter,
    DEFAULT_BUILD_MEMORY_BYTES, DEFAULT_SEGMENT_ROWS, DEFAULT_TRANSFORM_SEED,
};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::Path;

const DEFAULT_RABITQ_SEARCH_MEMORY_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaBitQCandidateProjectionBuildOptions {
    pub bit_width: RaBitQBitWidth,
    pub segment_rows: usize,
    pub max_working_bytes: usize,
    pub transform_seed: u64,
}

impl Default for RaBitQCandidateProjectionBuildOptions {
    fn default() -> Self {
        Self {
            bit_width: RaBitQBitWidth::default(),
            segment_rows: DEFAULT_SEGMENT_ROWS,
            max_working_bytes: DEFAULT_BUILD_MEMORY_BYTES,
            transform_seed: DEFAULT_TRANSFORM_SEED,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RaBitQCandidateScanOptions<'a> {
    pub max_parallelism: NonZeroUsize,
    pub max_working_bytes: usize,
    pub kernel: KernelPreference,
    pub task_context: Option<&'a RuntimeTaskContext>,
    pub release_mapped_pages: bool,
}

impl RaBitQCandidateScanOptions<'_> {
    pub fn sequential() -> Self {
        Self {
            max_parallelism: NonZeroUsize::MIN,
            max_working_bytes: DEFAULT_RABITQ_SEARCH_MEMORY_BYTES,
            kernel: KernelPreference::Auto,
            task_context: None,
            release_mapped_pages: false,
        }
    }
}

impl Default for RaBitQCandidateScanOptions<'_> {
    fn default() -> Self {
        Self::sequential()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RaBitQCandidate {
    pub id: String,
    pub score: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RaBitQCandidateOutput {
    pub candidates: Vec<RaBitQCandidate>,
    pub report: ProjectionSearchReport,
}

#[derive(Debug)]
pub struct RaBitQCandidateProjection {
    storage: RaBitQCandidateProjectionStorage,
    ordinal_to_document_id: Vec<String>,
    document_to_ordinal: BTreeMap<String, u64>,
    build_report: ProjectionBuildReport,
}

// Keep ownership dispatch here. Both variants already use vector-projection's
// private SegmentReader scan kernel; exposing that lower-level trait would
// couple the search facade to scan buffers and per-segment execution details.
#[derive(Debug)]
enum RaBitQCandidateProjectionStorage {
    InMemory(Box<InMemoryProjection>),
    File(FileProjection),
}

#[derive(Debug)]
pub(crate) enum RaBitQCandidateProjectionLoadError {
    Corrupt(HawDBError),
    NotApplicable(HawDBError),
    Resource(HawDBError),
}

impl RaBitQCandidateProjectionLoadError {
    pub(crate) const fn should_quarantine(&self) -> bool {
        matches!(self, Self::Corrupt(_))
    }

    pub(crate) fn into_hawdb_error(self) -> HawDBError {
        match self {
            Self::Corrupt(error) | Self::NotApplicable(error) | Self::Resource(error) => error,
        }
    }
}

struct RaBitQDocumentIdMap {
    dimension: usize,
    ordinal_to_document_id: Vec<String>,
    document_to_ordinal: BTreeMap<String, u64>,
}

impl RaBitQCandidateProjection {
    /// Conservative peak for all retained segments, ID maps and the one
    /// serialized build workspace. Includes vector growth and manifest copies;
    /// overflow or an invalid configuration refuses admission before allocation.
    pub(crate) fn in_memory_capacity_bound(
        documents: &impl crate::resident_documents::DocumentView,
        identity: ProjectionIdentity,
        options: RaBitQCandidateProjectionBuildOptions,
    ) -> usize {
        Self::in_memory_capacity_bound_with_context(documents, identity, options, None)
            .unwrap_or(usize::MAX)
    }

    pub(crate) fn in_memory_capacity_bound_with_context(
        documents: &impl crate::resident_documents::DocumentView,
        identity: ProjectionIdentity,
        options: RaBitQCandidateProjectionBuildOptions,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<usize> {
        task.map_or(Ok(()), crate::build_control::checkpoint)?;
        let mut count = 0usize;
        let mut ids = 0usize;
        let mut dimension = 0;
        for document in documents.values() {
            task.map_or(Ok(()), crate::build_control::checkpoint)?;
            if let Some(embedding) = &document.embedding {
                count = count.saturating_add(1);
                dimension = dimension.max(embedding.len());
                ids = ids.saturating_add(document.id.len().saturating_mul(2));
            }
        }
        task.map_or(Ok(()), crate::build_control::checkpoint)?;
        if count == 0 {
            return Ok(0);
        }
        let identity_bytes = identity
            .embedding_model
            .as_ref()
            .map_or(0, String::capacity)
            .saturating_add(
                identity
                    .embedding_version
                    .as_ref()
                    .map_or(0, String::capacity),
            );
        let Ok(admission) = build_config(
            dimension,
            identity,
            options,
            hawdb_core::VectorDistance::Cosine,
        )
        .resource_admission() else {
            return Ok(usize::MAX);
        };
        let segments = count.div_ceil(admission.admitted_segment_rows);
        Ok(ids
            .saturating_add(identity_bytes.saturating_mul(2))
            .saturating_add(documents.len().saturating_mul(
                crate::build_memory::MAP_ENTRY_BYTES + std::mem::size_of::<String>(),
            ))
            .saturating_add(
                segments.saturating_add(1).saturating_mul(
                    admission
                        .peak_working_bytes
                        .saturating_add(4096)
                        .saturating_mul(2),
                ),
            ))
    }

    pub(crate) fn retained_capacity_bytes(&self) -> usize {
        let storage = match &self.storage {
            RaBitQCandidateProjectionStorage::InMemory(value) => value.retained_capacity_bytes(),
            RaBitQCandidateProjectionStorage::File(value) => value.retained_capacity_bytes(),
        };
        let strings = self
            .ordinal_to_document_id
            .iter()
            .chain(self.document_to_ordinal.keys());
        strings
            .fold(
                storage.saturating_add(std::mem::size_of::<Self>()),
                |bytes, id| bytes.saturating_add(id.capacity()),
            )
            .saturating_add(
                self.ordinal_to_document_id
                    .capacity()
                    .saturating_mul(std::mem::size_of::<String>()),
            )
            .saturating_add(
                self.document_to_ordinal
                    .len()
                    .saturating_mul(crate::build_memory::MAP_ENTRY_BYTES),
            )
    }

    pub fn build_from_documents(
        documents: &BTreeMap<String, SearchDocument>,
        identity: ProjectionIdentity,
        options: RaBitQCandidateProjectionBuildOptions,
    ) -> Result<Option<Self>> {
        Self::build_from_view(
            documents,
            identity,
            options,
            hawdb_core::VectorDistance::Cosine,
            None,
        )
    }

    pub(crate) fn build_from_view(
        documents: &impl crate::resident_documents::DocumentView,
        identity: ProjectionIdentity,
        options: RaBitQCandidateProjectionBuildOptions,
        metric: hawdb_core::VectorDistance,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Option<Self>> {
        task.map_or(Ok(()), crate::build_control::checkpoint)?;
        let Some(RaBitQDocumentIdMap {
            dimension,
            ordinal_to_document_id,
            document_to_ordinal,
        }) = validate_and_map_documents(documents, task)?
        else {
            return Ok(None);
        };
        let config = build_config(dimension, identity, options, metric);
        let mut builder = ProjectionBuilder::new(config).map_err(projection_error)?;
        for (ordinal, document_id) in ordinal_to_document_id.iter().enumerate() {
            task.map_or(Ok(()), crate::build_control::checkpoint)?;
            let embedding = documents
                .get(document_id)
                .expect("mapped document exists")
                .embedding
                .as_deref()
                .expect("mapped RaBitQ document has an embedding");
            task.map_or(Ok(()), crate::build_control::checkpoint)?;
            builder
                .push(ordinal as u64, embedding)
                .map_err(projection_error)?;
        }
        task.map_or(Ok(()), crate::build_control::checkpoint)?;
        let projection = builder.finish().map_err(projection_error)?;
        task.map_or(Ok(()), crate::build_control::checkpoint)?;
        let build_report = projection.build_report().clone();
        Ok(Some(Self {
            storage: RaBitQCandidateProjectionStorage::InMemory(Box::new(projection)),
            ordinal_to_document_id,
            document_to_ordinal,
            build_report,
        }))
    }

    pub fn write_from_documents(
        artifact_path: impl AsRef<Path>,
        documents: &BTreeMap<String, SearchDocument>,
        identity: ProjectionIdentity,
        options: RaBitQCandidateProjectionBuildOptions,
    ) -> Result<Option<Self>> {
        Self::write_from_view(
            artifact_path,
            documents,
            identity,
            options,
            hawdb_core::VectorDistance::Cosine,
        )
    }

    pub(crate) fn write_from_view(
        artifact_path: impl AsRef<Path>,
        documents: &impl crate::resident_documents::DocumentView,
        identity: ProjectionIdentity,
        options: RaBitQCandidateProjectionBuildOptions,
        metric: hawdb_core::VectorDistance,
    ) -> Result<Option<Self>> {
        let Some(RaBitQDocumentIdMap {
            dimension,
            ordinal_to_document_id,
            document_to_ordinal,
        }) = validate_and_map_documents(documents, None)?
        else {
            return Ok(None);
        };
        let config = build_config(dimension, identity, options, metric);
        let mut writer =
            ProjectionWriter::create(artifact_path, config).map_err(projection_error)?;
        for (ordinal, document_id) in ordinal_to_document_id.iter().enumerate() {
            let embedding = documents
                .get(document_id)
                .expect("mapped document exists")
                .embedding
                .as_deref()
                .expect("mapped RaBitQ document has an embedding");
            writer
                .push(ordinal as u64, embedding)
                .map_err(projection_error)?;
        }
        let projection = writer.finish().map_err(projection_error)?;
        let build_report = projection.build_report();
        Ok(Some(Self {
            storage: RaBitQCandidateProjectionStorage::File(projection),
            ordinal_to_document_id,
            document_to_ordinal,
            build_report,
        }))
    }

    pub fn load_from_path(
        artifact_path: impl AsRef<Path>,
        documents: &BTreeMap<String, SearchDocument>,
        expected_identity: &ProjectionIdentity,
    ) -> Result<Self> {
        Self::load_from_path_classified(artifact_path, documents, expected_identity)
            .map_err(RaBitQCandidateProjectionLoadError::into_hawdb_error)
    }

    pub(crate) fn load_from_path_classified(
        artifact_path: impl AsRef<Path>,
        documents: &impl crate::resident_documents::DocumentView,
        expected_identity: &ProjectionIdentity,
    ) -> std::result::Result<Self, RaBitQCandidateProjectionLoadError> {
        let projection = FileProjection::open(artifact_path).map_err(classify_load_error)?;
        Self::load_projection_classified(projection, documents, expected_identity)
    }

    pub(crate) fn load_from_file_classified(
        file: File,
        identity_path: &Path,
        documents: &impl crate::resident_documents::DocumentView,
        expected_identity: &ProjectionIdentity,
    ) -> std::result::Result<Self, RaBitQCandidateProjectionLoadError> {
        let projection =
            FileProjection::open_file(file, identity_path).map_err(classify_load_error)?;
        Self::load_projection_classified(projection, documents, expected_identity)
    }

    fn load_projection_classified(
        projection: FileProjection,
        documents: &impl crate::resident_documents::DocumentView,
        expected_identity: &ProjectionIdentity,
    ) -> std::result::Result<Self, RaBitQCandidateProjectionLoadError> {
        let Some(RaBitQDocumentIdMap {
            dimension,
            ordinal_to_document_id,
            document_to_ordinal,
        }) = validate_and_map_documents(documents, None)
            .map_err(RaBitQCandidateProjectionLoadError::NotApplicable)?
        else {
            return Err(RaBitQCandidateProjectionLoadError::NotApplicable(
                HawDBError::Storage(
                    "HawDB RaBitQ projection exists without vector documents".to_string(),
                ),
            ));
        };
        let manifest = projection.manifest();
        if manifest.dimension != dimension {
            return Err(RaBitQCandidateProjectionLoadError::NotApplicable(
                HawDBError::Storage(format!(
                    "HawDB RaBitQ projection dimension {} does not match search dimension {dimension}",
                    manifest.dimension
                )),
            ));
        }
        if &manifest.identity != expected_identity {
            return Err(RaBitQCandidateProjectionLoadError::NotApplicable(
                HawDBError::Storage(format!(
                    "HawDB RaBitQ projection identity {:?} does not match expected {:?}",
                    manifest.identity, expected_identity
                )),
            ));
        }
        if manifest.document_count != ordinal_to_document_id.len() {
            return Err(RaBitQCandidateProjectionLoadError::NotApplicable(
                HawDBError::Storage(
                    "HawDB RaBitQ projection vector count does not match search documents"
                        .to_string(),
                ),
            ));
        }
        // The canonical search snapshot persists IDs and embeddings. Rebuild
        // its rank-to-ID mapping, then bind it to the artifact's ordered vectors.
        let expected_digest =
            hawdb_vector_projection::source_digest(ordinal_to_document_id.iter().enumerate().map(
                |(ordinal, document_id)| {
                    (
                        ordinal as u64,
                        documents
                            .get(document_id)
                            .expect("mapped document exists")
                            .embedding
                            .as_deref()
                            .expect("mapped RaBitQ document has an embedding"),
                    )
                },
            ));
        if manifest.source_digest != expected_digest {
            return Err(RaBitQCandidateProjectionLoadError::NotApplicable(
                HawDBError::Storage(
                    "HawDB RaBitQ projection source digest does not match search documents"
                        .to_string(),
                ),
            ));
        }
        let build_report = projection.build_report();
        Ok(Self {
            storage: RaBitQCandidateProjectionStorage::File(projection),
            ordinal_to_document_id,
            document_to_ordinal,
            build_report,
        })
    }

    pub fn search(
        &self,
        query_embedding: &[f32],
        limit: usize,
        allowlist: Option<&[&str]>,
    ) -> Result<RaBitQCandidateOutput> {
        self.search_with_options(
            query_embedding,
            limit,
            allowlist,
            RaBitQCandidateScanOptions::default(),
        )
    }

    pub fn search_with_options(
        &self,
        query_embedding: &[f32],
        limit: usize,
        allowlist: Option<&[&str]>,
        options: RaBitQCandidateScanOptions<'_>,
    ) -> Result<RaBitQCandidateOutput> {
        let allowed_ordinals = allowlist.map(|allowed| {
            let mut ids = allowed
                .iter()
                .filter_map(|id| self.document_to_ordinal.get(*id).copied())
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ids.dedup();
            ids
        });
        self.search_with_ordinal_allowlist(query_embedding, limit, allowed_ordinals, options)
    }

    pub(super) fn search_candidates_for_documents_with_options(
        &self,
        query_embedding: &[f32],
        limit: usize,
        allowlist: Option<&[&SearchDocument]>,
        options: RaBitQCandidateScanOptions<'_>,
    ) -> Result<RaBitQCandidateOutput> {
        let allowed_ordinals = allowlist.map(|allowed| {
            let mut ids = allowed
                .iter()
                .filter_map(|document| self.document_to_ordinal.get(&document.id).copied())
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ids.dedup();
            ids
        });
        self.search_with_ordinal_allowlist(query_embedding, limit, allowed_ordinals, options)
    }

    fn search_with_ordinal_allowlist(
        &self,
        query_embedding: &[f32],
        limit: usize,
        allowed_ordinals: Option<Vec<u64>>,
        options: RaBitQCandidateScanOptions<'_>,
    ) -> Result<RaBitQCandidateOutput> {
        let allowlist_bytes = allowed_ordinals.as_ref().map_or(0, |ids| {
            ids.len().saturating_mul(std::mem::size_of::<u64>())
        });
        let scan_working_bytes = options
            .max_working_bytes
            .checked_sub(allowlist_bytes)
            .ok_or_else(|| {
                HawDBError::Storage(format!(
                    "HawDB RaBitQ projection allowlist requires {allowlist_bytes} bytes but the search budget is {} bytes",
                    options.max_working_bytes
                ))
            })?;
        let mut scan_options = ProjectionSearchOptions::new()
            .with_max_parallelism(options.max_parallelism)
            .with_max_working_bytes(scan_working_bytes)
            .with_kernel(options.kernel)
            .with_release_mapped_pages(options.release_mapped_pages);
        if let Some(allowed) = &allowed_ordinals {
            scan_options = scan_options.with_allowed_ids(allowed);
        }
        if let Some(context) = options.task_context {
            scan_options = scan_options.with_task_context(context);
        }
        let mut output = match &self.storage {
            RaBitQCandidateProjectionStorage::InMemory(projection) => {
                projection.search(query_embedding, limit, scan_options)
            }
            RaBitQCandidateProjectionStorage::File(projection) => {
                projection.search(query_embedding, limit, scan_options)
            }
        }
        .map_err(projection_error)?;
        output.report.admitted_working_bytes = output
            .report
            .admitted_working_bytes
            .saturating_add(allowlist_bytes);
        let candidates = output
            .hits
            .into_iter()
            .map(|hit| {
                let id = usize::try_from(hit.id)
                    .ok()
                    .and_then(|ordinal| self.ordinal_to_document_id.get(ordinal))
                    .cloned()
                    .ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "HawDB RaBitQ projection returned unknown vector ordinal {}",
                            hit.id
                        ))
                    })?;
                Ok(RaBitQCandidate {
                    id,
                    score: hit.score,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RaBitQCandidateOutput {
            candidates,
            report: output.report,
        })
    }

    pub fn manifest(&self) -> &ProjectionManifest {
        match &self.storage {
            RaBitQCandidateProjectionStorage::InMemory(projection) => projection.manifest(),
            RaBitQCandidateProjectionStorage::File(projection) => projection.manifest(),
        }
    }

    pub(crate) fn file_artifact_reference(
        &self,
    ) -> Option<(hawdb_storage::immutable_object::ObjectReference, u64)> {
        match &self.storage {
            RaBitQCandidateProjectionStorage::InMemory(_) => None,
            RaBitQCandidateProjectionStorage::File(projection) => projection
                .object_reference()
                .zip(projection.artifact_checksum()),
        }
    }

    pub fn build_report(&self) -> &ProjectionBuildReport {
        &self.build_report
    }

    pub fn is_file_backed(&self) -> bool {
        matches!(self.storage, RaBitQCandidateProjectionStorage::File(_))
    }

    pub fn contains_document_id(&self, document_id: &str) -> bool {
        self.document_to_ordinal.contains_key(document_id)
    }
}

fn validate_and_map_documents(
    documents: &impl crate::resident_documents::DocumentView,
    task: Option<&RuntimeTaskContext>,
) -> Result<Option<RaBitQDocumentIdMap>> {
    let mut dimension = None;
    let mut ordinal_to_document_id = Vec::new();
    let mut document_to_ordinal = BTreeMap::new();
    // Match the out-of-core generation writer: ascending document IDs, with
    // vectorless documents omitted. Ordinals belong only to this generation.
    for (document_id, document) in documents.iter() {
        task.map_or(Ok(()), crate::build_control::checkpoint)?;
        if document_id != &document.id {
            return Err(HawDBError::Storage(format!(
                "HawDB RaBitQ projection document key {document_id:?} does not match id {:?}",
                document.id
            )));
        }
        let Some(embedding) = document.embedding.as_deref() else {
            continue;
        };
        if embedding.is_empty() || !embedding.iter().all(|value| value.is_finite()) {
            return Err(HawDBError::Storage(format!(
                "HawDB RaBitQ projection rejected empty or non-finite embedding for {}",
                document.id
            )));
        }
        match dimension {
            Some(existing) if existing != embedding.len() => {
                return Err(HawDBError::Storage(format!(
                    "HawDB RaBitQ projection dimension mismatch: expected {existing}, got {}",
                    embedding.len()
                )));
            }
            Some(_) => {}
            None => dimension = Some(embedding.len()),
        }
        let ordinal = u64::try_from(ordinal_to_document_id.len()).map_err(|_| {
            HawDBError::Storage("HawDB RaBitQ projection vector ordinal overflow".to_string())
        })?;
        ordinal_to_document_id.push(document.id.clone());
        document_to_ordinal.insert(document.id.clone(), ordinal);
    }
    Ok(dimension.map(|dimension| RaBitQDocumentIdMap {
        dimension,
        ordinal_to_document_id,
        document_to_ordinal,
    }))
}

fn build_config(
    dimension: usize,
    identity: ProjectionIdentity,
    options: RaBitQCandidateProjectionBuildOptions,
    metric: hawdb_core::VectorDistance,
) -> ProjectionBuildConfig {
    ProjectionBuildConfig::new(dimension, identity)
        .with_metric(metric.into())
        .with_bit_width(options.bit_width)
        .with_segment_rows(options.segment_rows)
        .with_max_working_bytes(options.max_working_bytes)
        .with_transform_seed(options.transform_seed)
}

fn classify_load_error(error: ProjectionError) -> RaBitQCandidateProjectionLoadError {
    let corrupt = matches!(
        &error,
        ProjectionError::CorruptArtifact(_) | ProjectionError::Serialization(_)
    ) || matches!(
        &error,
        ProjectionError::Io(error)
            if matches!(error.kind(), std::io::ErrorKind::InvalidData | std::io::ErrorKind::UnexpectedEof)
    );
    let admission = matches!(&error, ProjectionError::Admission(_));
    let error = projection_error(error);
    if admission || matches!(error, HawDBError::FileDescriptors(_)) {
        RaBitQCandidateProjectionLoadError::Resource(error)
    } else if corrupt {
        RaBitQCandidateProjectionLoadError::Corrupt(error)
    } else {
        RaBitQCandidateProjectionLoadError::NotApplicable(error)
    }
}

fn projection_error(error: ProjectionError) -> HawDBError {
    map_projection_error(error, "HawDB RaBitQ projection")
}

// Resident load, generation build and mapped serving must preserve the same
// typed IO cause. Keep their diagnostic context separate from classification.
pub(crate) fn map_projection_error(error: ProjectionError, context: &str) -> HawDBError {
    match error {
        ProjectionError::Admission(error) => error,
        ProjectionError::UnsupportedFormat(error) => HawDBError::UnsupportedStorageFormat(error),
        ProjectionError::Io(error) => HawDBError::from_storage_error(error),
        ProjectionError::Cancelled(reason) => {
            let _ = context;
            HawDBError::RuntimeTaskStopped(reason)
        }
        error => HawDBError::Storage(format!("{context}: {error}")),
    }
}

#[cfg(test)]
mod ordinal_tests;

#[cfg(test)]
mod cancellation_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn rabitq_projection_round_trips_string_ids_and_raw_identity() {
        let documents = sample_documents();
        let root = unique_test_dir("roundtrip");
        fs::create_dir_all(&root).unwrap();
        let artifact = root.join("search_rabitq.1.hawdb");
        let identity = ProjectionIdentity {
            generation: 1,
            source_epoch: Some(9),
            embedding_model: Some("test-model".to_string()),
            embedding_version: Some("v1".to_string()),
        };
        let written = RaBitQCandidateProjection::write_from_documents(
            &artifact,
            &documents,
            identity.clone(),
            RaBitQCandidateProjectionBuildOptions {
                bit_width: RaBitQBitWidth::One,
                ..RaBitQCandidateProjectionBuildOptions::default()
            },
        )
        .unwrap()
        .unwrap();
        assert!(written.is_file_backed());
        assert_eq!(written.manifest().bit_width, 1);

        let loaded =
            RaBitQCandidateProjection::load_from_path(&artifact, &documents, &identity).unwrap();
        let output = loaded
            .search(&[1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0], 1, None)
            .unwrap();
        assert_eq!(output.candidates[0].id, "memory:a");
        drop(loaded);
        drop(written);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn candidate_allowlist_is_charged_to_the_search_budget() {
        let projection = RaBitQCandidateProjection::build_from_documents(
            &sample_documents(),
            ProjectionIdentity::new(1),
            RaBitQCandidateProjectionBuildOptions::default(),
        )
        .unwrap()
        .unwrap();
        let allowed = ["memory:a", "memory:b"];
        let result = projection.search_with_options(
            &[1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            1,
            Some(&allowed),
            RaBitQCandidateScanOptions {
                max_working_bytes: std::mem::size_of::<u64>(),
                ..RaBitQCandidateScanOptions::default()
            },
        );

        assert!(result
            .unwrap_err()
            .to_string()
            .contains("allowlist requires 16 bytes"));
    }

    #[test]
    fn unfiltered_candidate_scan_does_not_materialize_an_allowlist() {
        let projection = RaBitQCandidateProjection::build_from_documents(
            &sample_documents(),
            ProjectionIdentity::new(1),
            RaBitQCandidateProjectionBuildOptions::default(),
        )
        .unwrap()
        .unwrap();
        let query = [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let baseline = projection.search(&query, 1, None).unwrap();
        let exact_budget = baseline.report.admitted_working_bytes;

        projection
            .search_with_options(
                &query,
                1,
                None,
                RaBitQCandidateScanOptions {
                    max_working_bytes: exact_budget,
                    ..RaBitQCandidateScanOptions::default()
                },
            )
            .unwrap();
        let all_documents = ["memory:a", "memory:b"];
        let filtered = projection.search_with_options(
            &query,
            1,
            Some(&all_documents),
            RaBitQCandidateScanOptions {
                max_working_bytes: exact_budget,
                ..RaBitQCandidateScanOptions::default()
            },
        );
        assert!(filtered
            .unwrap_err()
            .to_string()
            .contains("resource budget exceeded"));
    }

    pub(super) fn sample_documents() -> BTreeMap<String, SearchDocument> {
        [
            ("memory:a", vec![1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]),
            ("memory:b", vec![0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]),
        ]
        .into_iter()
        .map(|(id, embedding)| {
            (
                id.to_string(),
                SearchDocument {
                    id: id.to_string(),
                    title: id.to_string(),
                    content: String::new(),
                    embedding: Some(embedding),
                    metadata: BTreeMap::new(),
                },
            )
        })
        .collect()
    }

    pub(super) fn unique_test_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "hawdb_rabitq_candidate_projection_{name}_{}_{nanos}",
            std::process::id()
        ))
    }

    #[test]
    fn map_projection_error_preserves_unsupported_format() {
        let format_error = hawdb_core::StorageFormatError::UnsupportedVersion {
            format: hawdb_core::VECTOR_QUANTIZATION_FORMAT,
            found: 3,
            supported: 2,
        };
        assert_eq!(
            map_projection_error(
                ProjectionError::UnsupportedFormat(format_error.clone()),
                "ctx"
            ),
            HawDBError::UnsupportedStorageFormat(format_error)
        );
    }
}
