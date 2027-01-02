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

//! File-backed vector metadata follows the same shared segment lifetime.
use super::{
    open_rabitq_projection, vector_projection_error, SearchOutOfCoreManifestBody,
    SearchOutOfCoreSegmentManifest,
};
use crate::build_memory::{
    path::OwnedPath,
    read::{ReadAdmission, ReaderMemory},
};
use crate::{HawDBError, Result};
use hawdb_vector_projection::{
    FileProjection, ProjectionManifest, ProjectionSearchOptions, ProjectionSearchOutput,
};
use std::path::Path;

mod diskann;
#[cfg(test)]
pub(in crate::out_of_core) use diskann::{
    f16_tier_calls_for_tests, override_f16_coarse_linear_max_eligible_for_tests,
    reset_f16_tier_calls_for_tests,
};
#[cfg(test)]
pub(super) use diskann::{
    RETRACTED_EXCLUSION_SEARCHES, RETRACTED_PASS_COMPARISONS, RETRACTED_WINDOW_ANSWERS,
};

/// Algorithm-neutral borrowed diagnostics for the selected candidate artifact.
pub(super) struct Manifest<'a> {
    pub(super) identity: &'a hawdb_vector_projection::ProjectionIdentity,
    pub(super) algorithm: &'a str,
    pub(super) format_version: u32,
    pub(super) dimension: usize,
    pub(super) document_count: usize,
    pub(super) source_digest: u64,
    pub(super) payload_bytes: u64,
    pub(super) payload_checksum: u32,
    pub(super) bit_width: u8,
    pub(super) transform_seed: u64,
    pub(super) segment_count: usize,
    pub(super) requested_segment_rows: usize,
    pub(super) admitted_segment_rows: usize,
    pub(super) configured_build_working_bytes: usize,
    pub(super) peak_build_working_bytes: usize,
}

impl<'a> From<&'a ProjectionManifest> for Manifest<'a> {
    fn from(value: &'a ProjectionManifest) -> Self {
        Self {
            identity: &value.identity,
            algorithm: &value.algorithm,
            format_version: value.format_version,
            dimension: value.dimension,
            document_count: value.document_count,
            source_digest: value.source_digest,
            payload_bytes: value.payload_bytes,
            payload_checksum: value.payload_checksum,
            bit_width: value.bit_width,
            transform_seed: value.transform_seed,
            segment_count: value.segments.len(),
            requested_segment_rows: value.requested_segment_rows,
            admitted_segment_rows: value.admitted_segment_rows,
            configured_build_working_bytes: value.configured_build_working_bytes,
            peak_build_working_bytes: value.peak_build_working_bytes,
        }
    }
}

#[derive(Debug)]
pub(super) enum Projection {
    Ordinary(FileProjection),
    Admitted(FileProjection<ReaderMemory>),
    DiskAnn(Box<diskann::GraphProjection<()>>),
    AdmittedDiskAnn(Box<diskann::GraphProjection<ReaderMemory>>),
}

#[derive(Debug, Clone)]
pub(super) enum QuantizedFileSource {
    Ordinary(FileProjection),
    Admitted(FileProjection<ReaderMemory>),
}

impl QuantizedFileSource {
    pub(super) fn read_raw_quantized_by_id(
        &self,
        id: u64,
    ) -> hawdb_vector_projection::Result<Option<hawdb_vector_projection::RawQuantizedVector<'_>>>
    {
        match self {
            Self::Ordinary(value) => value.read_raw_quantized_by_id(id),
            Self::Admitted(value) => value.read_raw_quantized_by_id(id),
        }
    }
}

/// The candidate score a graph projection reports for a raw distance.
/// DiskANN layers report cosine as `1 - distance` and Euclidean as
/// `-(distance * distance)`; both preserve distance ordering.
pub(super) fn projection_score(metric: hawdb_core::VectorDistance, distance: f64) -> f64 {
    match metric {
        hawdb_core::VectorDistance::Cosine => 1.0 - distance,
        hawdb_core::VectorDistance::Euclidean => -distance * distance,
    }
}

/// The ordinals of one layer that later runs updated or deleted.
#[derive(Clone, Copy)]
pub(super) struct Retracted<'a> {
    pub(super) ordinals: hawdb_vector_projection::diskann::ExcludedOrdinals<'a>,
    pub(super) count: usize,
}

/// How one DiskANN layer is traversed.
#[derive(Clone, Copy)]
pub(super) struct GraphWalk<'a> {
    pub(super) navigation_beam: usize,
    /// Raw distance of the worst result kept from earlier layers.
    pub(super) result_bound: Option<f64>,
    /// Ordinals to leave out; needs [`Projection::supports_exclusion`].
    pub(super) retracted: Option<Retracted<'a>>,
}

impl Projection {
    pub(super) fn is_diskann(&self) -> bool {
        matches!(self, Self::DiskAnn(_) | Self::AdmittedDiskAnn(_))
    }

    /// Whether graph vertices can be retracted by their vector ordinal.
    pub(super) fn supports_exclusion(&self) -> hawdb_vector_projection::Result<bool> {
        match self {
            Self::DiskAnn(value) => value.supports_exclusion(),
            Self::AdmittedDiskAnn(value) => value.supports_exclusion(),
            Self::Ordinary(_) | Self::Admitted(_) => Ok(false),
        }
    }

    pub(super) fn is_diskann_float16(&self) -> bool {
        match self {
            Self::DiskAnn(value) => value.is_float16(),
            Self::AdmittedDiskAnn(value) => value.is_float16(),
            Self::Ordinary(_) | Self::Admitted(_) => false,
        }
    }

    pub(super) fn score_quantized_id(
        &self,
        query: &[f32],
        id: u64,
    ) -> hawdb_vector_projection::Result<Option<f64>> {
        let score_file =
            |proj: &FileProjection<ReaderMemory>| -> hawdb_vector_projection::Result<Option<f64>> {
                let m = proj.manifest();
                let bit_width = hawdb_vector_projection::RaBitQBitWidth::from_bits(m.bit_width)?;
                let prepared = hawdb_vector_projection::PreparedRaBitQQuery::new(
                    query,
                    m.dimension,
                    m.transform_seed,
                    m.metric,
                    bit_width,
                    hawdb_vector_projection::KernelPreference::Auto,
                )?;
                prepared.score_id(proj, id)
            };
        match self {
            Self::Ordinary(proj) => {
                let m = proj.manifest();
                let bit_width = hawdb_vector_projection::RaBitQBitWidth::from_bits(m.bit_width)?;
                let prepared = hawdb_vector_projection::PreparedRaBitQQuery::new(
                    query,
                    m.dimension,
                    m.transform_seed,
                    m.metric,
                    bit_width,
                    hawdb_vector_projection::KernelPreference::Auto,
                )?;
                prepared.score_id(proj, id)
            }
            Self::Admitted(proj) => score_file(proj),
            Self::DiskAnn(_) | Self::AdmittedDiskAnn(_) => Ok(None),
        }
    }

    pub(super) fn quantized_source(&self) -> Option<QuantizedFileSource> {
        match self {
            Self::Ordinary(value) => Some(QuantizedFileSource::Ordinary(value.clone())),
            Self::Admitted(value) => Some(QuantizedFileSource::Admitted(value.clone())),
            Self::DiskAnn(_) | Self::AdmittedDiskAnn(_) => None,
        }
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn diskann_base_source(
        &self,
    ) -> Option<hawdb_vector_projection::diskann::DiskAnnBaseSource> {
        match self {
            Self::DiskAnn(value) => Some(value.base_source()),
            Self::AdmittedDiskAnn(value) => Some(value.base_source()),
            Self::Ordinary(_) | Self::Admitted(_) => None,
        }
    }

    pub(super) fn release_pages(&self) {
        match self {
            Self::Ordinary(value) => value.release_pages(),
            Self::Admitted(value) => value.release_pages(),
            Self::DiskAnn(value) => value.release_pages(),
            Self::AdmittedDiskAnn(value) => value.release_pages(),
        }
    }

    pub(super) fn read_diskann_embedding(
        &self,
        id: u64,
        out: &mut Vec<f32>,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Option<hawdb_vector_projection::Result<bool>> {
        match self {
            Self::DiskAnn(value) => Some(value.read_embedding_by_id(id, out, task)),
            Self::AdmittedDiskAnn(value) => Some(value.read_embedding_by_id(id, out, task)),
            Self::Ordinary(_) | Self::Admitted(_) => None,
        }
    }

    pub(super) fn open_diskann_resumable_cursor(
        &self,
        query: &[f32],
        allowed_ids: Option<Vec<u64>>,
        options: hawdb_vector_projection::diskann::DiskAnnResumableCursorOptions,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Option<
        hawdb_vector_projection::Result<hawdb_vector_projection::diskann::DiskAnnResumableCursor>,
    > {
        match self {
            Self::DiskAnn(value) => {
                Some(value.open_resumable_cursor(query, allowed_ids, options, task))
            }
            Self::AdmittedDiskAnn(value) => {
                Some(value.open_resumable_cursor(query, allowed_ids, options, task))
            }
            Self::Ordinary(_) | Self::Admitted(_) => None,
        }
    }

    pub(super) fn next_diskann_resumable_batch(
        &self,
        cursor: &mut hawdb_vector_projection::diskann::DiskAnnResumableCursor,
        expected_snapshot_identity: &str,
        batch_size: usize,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Option<hawdb_vector_projection::Result<hawdb_vector_projection::diskann::DiskAnnCursorBatch>>
    {
        match self {
            Self::DiskAnn(value) => Some(value.next_resumable_cursor_batch(
                cursor,
                expected_snapshot_identity,
                batch_size,
                task,
            )),
            Self::AdmittedDiskAnn(value) => Some(value.next_resumable_cursor_batch(
                cursor,
                expected_snapshot_identity,
                batch_size,
                task,
            )),
            Self::Ordinary(_) | Self::Admitted(_) => None,
        }
    }

    /// Distance metric recorded in the artifact, shared by candidate selection
    /// and raw reranking. Squared L2 and Euclidean have identical ordering.
    pub(super) fn metric(&self) -> hawdb_core::VectorDistance {
        match self {
            Self::DiskAnn(value) => value.metric(),
            Self::AdmittedDiskAnn(value) => value.metric(),
            Self::Ordinary(value) => value.manifest().metric.into(),
            Self::Admitted(value) => value.manifest().metric.into(),
        }
    }

    /// Recover the raw graph distance from a projection score. This is the
    /// inverse of [`projection_score`] and exists because a later segment graph
    /// needs the distances of the results an earlier graph returned.
    pub(super) fn distance_from_score(&self, score: f64) -> f64 {
        match self.metric() {
            hawdb_core::VectorDistance::Cosine => 1.0 - score,
            hawdb_core::VectorDistance::Euclidean => (-score).sqrt(),
        }
    }

    pub(super) fn backend(&self) -> Result<hawdb_core::VectorIndexBackend> {
        match self {
            Self::DiskAnn(value) => value.backend(),
            Self::AdmittedDiskAnn(value) => value.backend(),
            _ => {
                let metadata = self.manifest();
                Ok(hawdb_core::VectorIndexBackend::RaBitQ {
                    bit_width: metadata.bit_width,
                    segment_rows: u32::try_from(metadata.requested_segment_rows).map_err(|_| {
                        HawDBError::StorageIntegrity(
                            "RaBitQ segment rows exceed canonical bounds".into(),
                        )
                    })?,
                    transform_seed: metadata.transform_seed,
                })
            }
        }
    }

    pub(super) fn manifest(&self) -> Manifest<'_> {
        match self {
            Self::Ordinary(value) => value.manifest().into(),
            Self::Admitted(value) => value.manifest().into(),
            Self::DiskAnn(value) => value.manifest(),
            Self::AdmittedDiskAnn(value) => value.manifest(),
        }
    }
    pub(super) fn compatible(&self, other: &Self) -> bool {
        let left = self.manifest();
        let right = other.manifest();
        if left.algorithm != right.algorithm
            || self.metric() != other.metric()
            || left.bit_width != right.bit_width
            || left.transform_seed != right.transform_seed
        {
            return false;
        }
        match (self, other) {
            (Self::DiskAnn(left), Self::DiskAnn(right)) => left.parameters() == right.parameters(),
            (Self::DiskAnn(left), Self::AdmittedDiskAnn(right)) => {
                left.parameters() == right.parameters()
            }
            (Self::AdmittedDiskAnn(left), Self::DiskAnn(right)) => {
                left.parameters() == right.parameters()
            }
            (Self::AdmittedDiskAnn(left), Self::AdmittedDiskAnn(right)) => {
                left.parameters() == right.parameters()
            }
            _ => true,
        }
    }
    /// RaBitQ layers ignore `walk`, which must then exclude nothing.
    pub(super) fn search(
        &self,
        query: &[f32],
        top_k: usize,
        options: ProjectionSearchOptions<'_>,
        walk: GraphWalk<'_>,
        diskann_scratch: &mut hawdb_vector_projection::diskann::DiskAnnSearchScratch,
    ) -> hawdb_vector_projection::Result<ProjectionSearchOutput> {
        if walk.retracted.is_some() && !self.is_diskann() {
            return Err(
                hawdb_vector_projection::ProjectionError::InvalidConfiguration(
                    "only DiskANN layers can exclude ordinals".into(),
                ),
            );
        }
        match self {
            Self::Ordinary(value) => value.search(query, top_k, options),
            Self::Admitted(value) => value.search(query, top_k, options),
            Self::DiskAnn(value) => value.search(query, top_k, options, walk, diskann_scratch),
            Self::AdmittedDiskAnn(value) => {
                value.search(query, top_k, options, walk, diskann_scratch)
            }
        }
    }
}

pub(super) use crate::diskann_identity::embedding as embedding_identity_digest;

/// Verified artifact checksums keyed by their cryptographic SHA-256
/// `ObjectReference`. Bounded; a forgotten entry simply restores a full stream
/// checksum pass.
static VERIFIED_VECTOR_CHECKSUMS: std::sync::Mutex<
    std::collections::BTreeMap<hawdb_storage::immutable_object::ObjectReference, u64>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());
const MAX_VERIFIED_VECTOR_CHECKSUMS: usize = 512;

pub(super) fn known_vector_checksum(
    reference: hawdb_storage::immutable_object::ObjectReference,
) -> Option<u64> {
    VERIFIED_VECTOR_CHECKSUMS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(&reference)
        .copied()
}

pub(super) fn remember_vector_checksum(
    reference: hawdb_storage::immutable_object::ObjectReference,
    checksum: u64,
) {
    let mut cache = VERIFIED_VECTOR_CHECKSUMS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    if !cache.contains_key(&reference) && cache.len() >= MAX_VERIFIED_VECTOR_CHECKSUMS {
        cache.pop_first();
    }
    cache.insert(reference, checksum);
}

/// Validates `file` against `(length, checksum)`, reusing an in-process
/// verified checksum when this exact unmodified inode was already verified
/// against its cryptographic `ObjectReference`.
pub(super) fn validate_captured_vector_file(
    file: hawdb_storage::file_io::File,
    reference: Option<hawdb_storage::immutable_object::ObjectReference>,
    length: u64,
    checksum: u64,
    admission: &ReadAdmission<'_>,
    max_read_bytes: u64,
) -> Result<hawdb_storage::file_io::File> {
    if let Some(reference) = reference
        && known_vector_checksum(reference) == Some(checksum)
        && hawdb_storage::immutable_object::verified_file_unchanged(reference, &file)
    {
        crate::build_control::checkpoint(admission.task)?;
        admission.require_read_limit(length, max_read_bytes)?;
        if file.metadata()?.len() != length {
            return Err(HawDBError::StorageIntegrity(
                "captured vector artifact length mismatch".into(),
            ));
        }
        return Ok(file);
    }
    let file = admission.visit_file_bound(file, length, checksum, max_read_bytes, |_| Ok(()))?;
    if let Some(reference) = reference
        && hawdb_storage::immutable_object::verified_file_unchanged(reference, &file)
    {
        remember_vector_checksum(reference, checksum);
    }
    Ok(file)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct VerifiedVectorArtifactKey {
    object: hawdb_storage::immutable_object::ObjectReference,
    generation: u64,
    source_graph_commit_epoch: Option<u64>,
    embedding_model: Option<String>,
    embedding_version: Option<String>,
    embedding_dimension: Option<usize>,
    vector_index_binding: Option<String>,
    vector_scoring: u8,
    vector_quantization: u8,
    rabitq_artifact_len: Option<u64>,
    rabitq_artifact_checksum: Option<u64>,
    rabitq_source_digest: Option<u64>,
    diskann_source_digest: Option<[u8; 32]>,
    rabitq_vector_document_count: Option<usize>,
    rabitq_payload_checksum: Option<u32>,
    rabitq_peak_build_working_bytes: Option<usize>,
    max_working_bytes: usize,
}

static VERIFIED_VECTOR_ARTIFACTS: std::sync::Mutex<
    std::collections::BTreeSet<VerifiedVectorArtifactKey>,
> = std::sync::Mutex::new(std::collections::BTreeSet::new());
const MAX_VERIFIED_VECTOR_ARTIFACTS: usize = 512;

fn build_verified_vector_artifact_key(
    active: &SearchOutOfCoreManifestBody,
    manifest: &SearchOutOfCoreSegmentManifest,
    max_working_bytes: usize,
) -> Option<VerifiedVectorArtifactKey> {
    let object = manifest.objects.rabitq?.reference();
    let vector_scoring = match active.vector_scoring {
        crate::SearchVectorScoring::ProjectionMetric => 0,
        crate::SearchVectorScoring::LinearSquaredL2 => 1,
    };
    let vector_quantization = match active.vector_quantization {
        crate::out_of_core::SearchVectorQuantizationMode::Float32 => 0,
        crate::out_of_core::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ => 1,
        crate::out_of_core::SearchVectorQuantizationMode::RaBitQ4BitOnly => 2,
    };
    Some(VerifiedVectorArtifactKey {
        object,
        generation: manifest.generation,
        source_graph_commit_epoch: manifest.source_graph_commit_epoch,
        embedding_model: active.embedding_model.clone(),
        embedding_version: active.embedding_version.clone(),
        embedding_dimension: active.embedding_dimension,
        vector_index_binding: active.vector_index_binding.clone(),
        vector_scoring,
        vector_quantization,
        rabitq_artifact_len: manifest.rabitq_artifact_len,
        rabitq_artifact_checksum: manifest.rabitq_artifact_checksum,
        rabitq_source_digest: manifest.rabitq_source_digest,
        diskann_source_digest: manifest.diskann_source_digest,
        rabitq_vector_document_count: manifest.rabitq_vector_document_count,
        rabitq_payload_checksum: manifest.rabitq_payload_checksum,
        rabitq_peak_build_working_bytes: manifest.rabitq_peak_build_working_bytes,
        max_working_bytes,
    })
}

/// Validates a vector projection artifact during captured cleanup closure
/// verification without mapping/re-streaming a file this process already
/// validated against the exact same cryptographic `ObjectReference` and
/// manifest binding on an unmodified inode.
pub(super) fn verify_for_cleanup(
    root: &Path,
    active: &SearchOutOfCoreManifestBody,
    manifest: &SearchOutOfCoreSegmentManifest,
    max_working_bytes: usize,
    admission: Option<&ReadAdmission<'_>>,
    max_artifact_read_bytes: u64,
    captured_file: Option<hawdb_storage::file_io::File>,
) -> Result<()> {
    let key = build_verified_vector_artifact_key(active, manifest, max_working_bytes);
    let file_verified = match (&key, &captured_file) {
        (Some(key), Some(file)) => {
            hawdb_storage::immutable_object::verified_file_unchanged(key.object, file)
        }
        _ => false,
    };
    if file_verified
        && let (Some(key), Some(file)) = (&key, &captured_file)
        && VERIFIED_VECTOR_ARTIFACTS
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .contains(key)
    {
        if let Some(admission) = admission {
            crate::build_control::checkpoint(admission.task)?;
            if let Some(length) = manifest.rabitq_artifact_len {
                admission.require_read_limit(length, max_artifact_read_bytes)?;
                if file.metadata()?.len() != length {
                    return Err(HawDBError::StorageIntegrity(
                        "captured vector artifact length mismatch".into(),
                    ));
                }
            }
        }
        return Ok(());
    }
    let opened = open(
        root,
        active,
        manifest,
        max_working_bytes,
        admission,
        max_artifact_read_bytes,
        captured_file,
        false,
    )?;
    if opened.is_some()
        && file_verified
        && let Some(key) = key
    {
        let mut cache = VERIFIED_VECTOR_ARTIFACTS
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !cache.contains(&key) && cache.len() >= MAX_VERIFIED_VECTOR_ARTIFACTS {
            cache.pop_first();
        }
        cache.insert(key);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn open(
    root: &Path,
    active: &SearchOutOfCoreManifestBody,
    manifest: &SearchOutOfCoreSegmentManifest,
    max_working_bytes: usize,
    admission: Option<&ReadAdmission<'_>>,
    max_artifact_read_bytes: u64,
    captured_file: Option<hawdb_storage::file_io::File>,
    lazy_verify: bool,
) -> Result<Option<Projection>> {
    if manifest.diskann_source_digest.is_some() {
        return diskann::open(
            root,
            active,
            manifest,
            admission,
            max_artifact_read_bytes,
            captured_file,
            lazy_verify,
        )
        .map(Some);
    }
    let Some(admission) = admission else {
        return open_rabitq_projection(
            root,
            active,
            manifest,
            max_working_bytes,
            captured_file,
            lazy_verify,
        )
        .map(|value| value.map(Projection::Ordinary));
    };
    if admission.is_synchronous()
        && manifest.rabitq_artifact_file.is_some()
        && captured_file.is_none()
    {
        return Err(HawDBError::Execution(
            "synchronous vector decoding requires a source-held file".into(),
        ));
    }
    let Some(name) = manifest.rabitq_artifact_file.as_deref() else {
        return Ok(None);
    };
    if manifest
        .rabitq_peak_build_working_bytes
        .expect("validated vector memory bound")
        > max_working_bytes
    {
        return Err(HawDBError::Execution(
            "search RaBitQ artifact exceeds serving admission".into(),
        ));
    }
    let length = manifest
        .rabitq_artifact_len
        .expect("validated vector length");
    let checksum = manifest
        .rabitq_artifact_checksum
        .expect("validated vector checksum");
    let path = OwnedPath::join(root, Path::new(name), admission.memory, admission.task)?;
    let captured_file_was_none = captured_file.is_none();
    let file = match captured_file {
        Some(file) => validate_captured_vector_file(
            file,
            manifest.objects.rabitq.map(|object| object.reference()),
            length,
            checksum,
            admission,
            max_artifact_read_bytes,
        )?,
        None if lazy_verify => {
            admission.open_bound_length(&path, length, max_artifact_read_bytes)?
        }
        None => {
            admission.visit_bound(&path, length, checksum, max_artifact_read_bytes, |_| Ok(()))?
        }
    };
    // A logical File alone could be evicted and cold-validated inside vector
    // metadata()/read()/map(). Keep its admitted native lease until mapping and
    // metadata construction finish; the projection retains the map, not the FD.
    let file = admission.pin_bound_file(file, length, max_artifact_read_bytes)?;
    let projection = if lazy_verify && captured_file_was_none {
        FileProjection::open_lazy_admitted_file(file, &path, admission)
    } else {
        FileProjection::open_admitted_file(file, &path, admission)
    }
    .map_err(vector_projection_error)?;
    active
        .vector_scoring
        .validate(active.vector_index_binding.is_some())?;
    let artifact = projection.manifest();
    if let Some(encoded) = &active.vector_index_binding {
        let _definition_memory = admission
            .memory
            .spool
            .reserve(hawdb_core::vector_index::MAX_VECTOR_INDEX_DESCRIPTOR_BYTES * 2)?;
        let definition = crate::vector_index::decode(encoded)?;
        crate::vector_index::validate_projection(&definition, artifact)?;
    } else if artifact.metric != active.vector_scoring.metric(None).into() {
        return Err(HawDBError::StorageIntegrity(
            "RaBitQ artifact metric differs from its projection".into(),
        ));
    }
    if artifact.identity.generation != manifest.generation
        || artifact.identity.source_epoch != manifest.source_graph_commit_epoch
        || artifact.identity.embedding_model.as_deref() != active.embedding_model.as_deref()
        || artifact.identity.embedding_version.as_deref() != active.embedding_version.as_deref()
        || Some(artifact.dimension) != active.embedding_dimension
        || Some(artifact.document_count) != manifest.rabitq_vector_document_count
        || Some(artifact.source_digest) != manifest.rabitq_source_digest
        || Some(artifact.payload_checksum) != manifest.rabitq_payload_checksum
    {
        return Err(HawDBError::Storage(
            "search out-of-core RaBitQ identity does not match its generation".into(),
        ));
    }
    Ok(Some(Projection::Admitted(projection)))
}
