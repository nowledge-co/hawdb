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

use super::checkpoint::CheckpointAppendRows;
use crate::background::CheckpointWorkContext;

mod checkpoint;
mod manifest_encoding;
mod partition_index;
mod retention;
pub(crate) use retention::{AppendRetentionCursor, AppendRetentionStep};

use super::binary::{
    compare_rows, read_u16_at as read_u16, read_u32_at as read_u32, read_u64_at as read_u64,
    to_usize, Decoder, Encoder,
};
use super::{
    decode_append_wal_batch, AppendDecodeLimits, AppendSegmentArtifactMetadata,
    AppendSegmentConfig, AppendSegmentReadOutput, AppendSegmentReadReport, AppendSegmentReader,
    AppendSegmentWriter, AppendTableError, AppendTableRow, AppendTableSchema, AppendWrite,
};
use crate::file_io::{self as fs, File};
use crate::{durability::durable_replace_file, relational::RelationalKey};
use hawdb_integrity::{integrity_digest, Sha256Digest, SHA256_BYTES};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const MANIFEST_MAGIC_PREFIX: &[u8; 7] = b"SKAPMAN";
const MANIFEST_MAGIC: &[u8; 8] = b"SKAPMAN1";
const MANIFEST_MAGIC_VERSION: u16 = 1;
const MANIFEST_VERSION: u16 = 2;
const MANIFEST_HEADER_BYTES: usize = 128;
const MANIFEST_INTEGRITY_OFFSET: usize = 84;
const MANIFEST_INTEGRITY_TRAILER_OFFSET: usize = 120;

pub fn append_segment_file(generation: u64) -> String {
    format!("append-{generation}.segment.hawdb")
}

pub fn append_generation_manifest_file(generation: u64) -> String {
    format!("append-{generation}.manifest.hawdb")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendPublicationConfig {
    pub segment: AppendSegmentConfig,
    pub max_manifest_bytes: usize,
    pub max_schemas: usize,
    pub max_segments: usize,
    pub compact_after_segments: usize,
    pub max_compaction_rows: usize,
    pub max_compaction_payload_bytes: usize,
    pub max_schema_bytes: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct AppendPublicationState<'a> {
    pub schemas: &'a BTreeMap<String, AppendTableSchema>,
    pub generated_order_watermarks: &'a BTreeMap<String, i64>,
}

impl<'a> AppendPublicationState<'a> {
    pub fn new(
        schemas: &'a BTreeMap<String, AppendTableSchema>,
        generated_order_watermarks: &'a BTreeMap<String, i64>,
    ) -> Self {
        Self {
            schemas,
            generated_order_watermarks,
        }
    }
}

impl Default for AppendPublicationConfig {
    fn default() -> Self {
        Self {
            segment: AppendSegmentConfig::default(),
            max_manifest_bytes: 64 * 1024 * 1024,
            max_schemas: 4096,
            max_segments: 65_536,
            compact_after_segments: 16,
            max_compaction_rows: 1_000_000,
            max_compaction_payload_bytes: 256 * 1024 * 1024,
            max_schema_bytes: 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendSegmentBinding {
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub artifact: AppendSegmentArtifactMetadata,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendGenerationManifest {
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub previous_generation: Option<u64>,
    pub root_set_digest: Sha256Digest,
    pub schemas: BTreeMap<String, AppendTableSchema>,
    pub generated_order_watermarks: BTreeMap<String, i64>,
    pub segments: Vec<AppendSegmentBinding>,
}

impl AppendGenerationManifest {
    pub(crate) fn read_file(
        path: &Path,
        config: AppendPublicationConfig,
    ) -> Result<Self, AppendTableError> {
        validate_config(config)?;
        let encoded = read_bounded(
            path,
            config.max_manifest_bytes,
            "append generation manifest",
        )?;
        decode_manifest(&encoded, config)
    }

    /// Reads one self-authenticating historical generation manifest without
    /// requiring the current durable-manifest binding. This is used by
    /// generation reclamation to retain immutable segments referenced by a
    /// pinned historical reader.
    pub fn read_generation(
        directory: &Path,
        generation: u64,
        config: AppendPublicationConfig,
    ) -> Result<Self, AppendTableError> {
        validate_config(config)?;
        let path = directory.join(append_generation_manifest_file(generation));
        let manifest = Self::read_file(&path, config)?;
        if manifest.generation != generation {
            return Err(AppendTableError::Corruption(format!(
                "append generation manifest {} identifies generation {}",
                path.display(),
                manifest.generation
            )));
        }
        Ok(manifest)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendGenerationArtifacts {
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub root_set_digest: Sha256Digest,
    pub manifest_artifact: AppendSegmentArtifactMetadata,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendPublicationPhase {
    CandidateStarted,
    CandidateSegmentDurable,
    CandidateManifestDurable,
    CanonicalSelectionDeferred,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendPublicationReport {
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub rows_written: usize,
    pub segment_bytes_written: u64,
    pub manifest_bytes_written: u64,
    pub compacted_segments: usize,
    pub rows_rewritten: usize,
    pub compaction_deferred: bool,
    pub generation_artifacts: AppendGenerationArtifacts,
    pub events: [AppendPublicationPhase; 4],
}

pub struct AppendPublisher;

#[derive(Debug)]
struct AppendCompactionPlan {
    due: bool,
    checkpoint_rows: Option<CheckpointAppendRows>,
}

fn plan_compaction(
    previous: Option<&AppendGenerationReader>,
    rows: &[AppendTableRow],
    config: AppendPublicationConfig,
) -> Result<AppendCompactionPlan, AppendTableError> {
    let prior_segment_count = previous.map_or(0, |reader| reader.manifest.segments.len());
    let due =
        !rows.is_empty() && prior_segment_count.saturating_add(1) > config.compact_after_segments;
    if !due || rows.len() > config.max_compaction_rows {
        return Ok(AppendCompactionPlan {
            due,
            checkpoint_rows: None,
        });
    }

    let live_payload_bytes = rows.iter().try_fold(0usize, |total, row| {
        total
            .checked_add(super::estimated_row_bytes(&row.row)?)
            .ok_or_else(|| {
                AppendTableError::Admission(
                    "append compaction payload size overflows usize".to_string(),
                )
            })
    })?;
    if live_payload_bytes > config.max_compaction_payload_bytes {
        return Ok(AppendCompactionPlan {
            due,
            checkpoint_rows: None,
        });
    }

    let previous = previous.ok_or_else(|| {
        AppendTableError::Corruption("append compaction requires a previous generation".to_string())
    })?;
    let mut checkpoint_rows = previous.checkpoint_rows_bounded(
        config.max_compaction_rows - rows.len(),
        config.max_compaction_payload_bytes - live_payload_bytes,
    )?;
    if let Some(checkpoint_rows) = checkpoint_rows.as_mut() {
        checkpoint_rows.extend_from_slice(rows);
        checkpoint_rows.sort_unstable_by(compare_rows);
    }
    Ok(AppendCompactionPlan {
        due,
        checkpoint_rows: checkpoint_rows.map(CheckpointAppendRows::unadmitted),
    })
}

impl AppendPublisher {
    pub fn publish_candidate(
        directory: &Path,
        generation: u64,
        source_commit_epoch: u64,
        previous: Option<&AppendGenerationReader>,
        schemas: &BTreeMap<String, AppendTableSchema>,
        rows: &[AppendTableRow],
        config: AppendPublicationConfig,
    ) -> Result<AppendPublicationReport, AppendTableError> {
        let watermarks = effective_publication_watermarks(previous, rows);
        let generated_order_watermarks =
            super::derive_generated_order_watermarks(schemas, &watermarks)?;
        Self::publish_candidate_with_state(
            directory,
            generation,
            source_commit_epoch,
            previous,
            AppendPublicationState::new(schemas, &generated_order_watermarks),
            rows,
            config,
        )
    }

    pub fn publish_candidate_with_state(
        directory: &Path,
        generation: u64,
        source_commit_epoch: u64,
        previous: Option<&AppendGenerationReader>,
        state: AppendPublicationState<'_>,
        rows: &[AppendTableRow],
        config: AppendPublicationConfig,
    ) -> Result<AppendPublicationReport, AppendTableError> {
        publish_checkpoint_request(
            AppendCheckpointPublicationRequest {
                directory,
                generation,
                source_commit_epoch,
                previous,
                state,
                rows,
                config,
            },
            None,
        )
    }

    pub(crate) fn publish_checkpoint_with_work_context(
        request: AppendCheckpointPublicationRequest<'_>,
        work: &CheckpointWorkContext,
    ) -> Result<AppendPublicationReport, AppendTableError> {
        publish_checkpoint_request(request, Some(work))
    }
}

/// Internal private-generation publication, carrying the existing identity and
/// state arguments alongside the owner's cooperative task.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AppendCheckpointPublicationRequest<'a> {
    pub(crate) directory: &'a Path,
    pub(crate) generation: u64,
    pub(crate) source_commit_epoch: u64,
    pub(crate) previous: Option<&'a AppendGenerationReader>,
    pub(crate) state: AppendPublicationState<'a>,
    pub(crate) rows: &'a [AppendTableRow],
    pub(crate) config: AppendPublicationConfig,
}

fn publish_checkpoint_request(
    request: AppendCheckpointPublicationRequest<'_>,
    work: Option<&CheckpointWorkContext>,
) -> Result<AppendPublicationReport, AppendTableError> {
    if let Some(work) = work {
        work.checkpoint().map_err(super::checkpoint::work_error)?;
    }
    checkpoint::validate_request(&request, work)?;
    let AppendCheckpointPublicationRequest {
        directory,
        generation,
        source_commit_epoch,
        previous,
        state,
        rows,
        config,
    } = request;

    if let Some(work) = work {
        let unit = work.start_unit().map_err(super::checkpoint::work_error)?;
        let wave = work.io_wave().map_err(super::checkpoint::work_error)?;
        fs::create_dir_all(directory).map_err(durability("create append directory"))?;
        drop(wave);
        unit.finish();
    } else {
        fs::create_dir_all(directory).map_err(durability("create append directory"))?;
    }

    let prior_segment_count = previous.map_or(0, |reader| reader.manifest.segments.len());
    let compaction = if let Some(work) = work {
        checkpoint::plan_compaction(previous, rows, config, work)?
    } else {
        plan_compaction(previous, rows, config)?
    };
    let compact = compaction.checkpoint_rows.is_some();
    let rows_to_write = compaction.checkpoint_rows.as_deref().unwrap_or(rows);
    let segments = if compact {
        &[][..]
    } else {
        previous.map_or(&[][..], |reader| reader.manifest.segments.as_slice())
    };
    let mut tail = None;
    let mut segment_bytes_written = 0;
    let mut published_segment = None;
    if !rows_to_write.is_empty() {
        enum Output {
            Ordinary(super::AppendSegmentWriteOutput),
            Admitted(super::segment::checkpoint::CheckpointSegmentWriteOutput),
        }
        let output = if let Some(work) = work {
            Output::Admitted(AppendSegmentWriter::encode_with_work_context(
                generation,
                source_commit_epoch,
                rows_to_write,
                config.segment,
                work,
            )?)
        } else {
            Output::Ordinary(AppendSegmentWriter::encode(
                generation,
                source_commit_epoch,
                rows_to_write,
                config.segment,
            )?)
        };
        let (encoded, artifact): (&[u8], _) = match &output {
            Output::Ordinary(output) => (&output.encoded, output.artifact),
            Output::Admitted(output) => (&output.encoded, output.artifact),
        };
        let segment_file = append_segment_file(generation);
        checkpoint::write_artifact(directory, &segment_file, encoded, work)?;
        published_segment = Some(directory.join(segment_file));
        segment_bytes_written = artifact.encoded_len;
        tail = Some(AppendSegmentBinding {
            generation,
            source_commit_epoch,
            artifact,
        });
    }
    let publication = (|| {
        let mut manifest = manifest_encoding::Manifest {
            generation,
            source_commit_epoch,
            previous_generation: previous.map(|reader| reader.manifest.generation),
            root_set_digest: integrity_digest(&[]).sha256,
            schemas: state.schemas,
            generated_order_watermarks: state.generated_order_watermarks,
            segments,
            tail: tail.as_slice(),
        };
        let segment_count = manifest.segment_count()?;
        if segment_count > config.max_segments {
            return Err(AppendTableError::Admission(format!(
                "append generation contains {segment_count} segments, exceeding limit {}",
                config.max_segments
            )));
        }
        enum ManifestBytes {
            Ordinary(Vec<u8>),
            Admitted(crate::background::CheckpointBytes),
        }
        impl std::ops::Deref for ManifestBytes {
            type Target = [u8];
            fn deref(&self) -> &Self::Target {
                match self {
                    Self::Ordinary(bytes) => bytes,
                    Self::Admitted(bytes) => bytes,
                }
            }
        }
        let (encoded_manifest, manifest_digest) = if let Some(work) = work {
            let encoded = manifest_encoding::encode(&mut manifest, config, work)?;
            let digest = work
                .integrity(&encoded)
                .map_err(super::checkpoint::work_error)?;
            (ManifestBytes::Admitted(encoded), digest)
        } else {
            let payload = encode_manifest_payload(manifest, config)?;
            manifest.root_set_digest = integrity_digest(&payload).sha256;
            let encoded = encode_manifest_with_payload(manifest, payload, config)?;
            let digest = integrity_digest(&encoded);
            (ManifestBytes::Ordinary(encoded), digest)
        };
        let manifest_artifact = AppendSegmentArtifactMetadata {
            encoded_len: encoded_manifest.len() as u64,
            encoded_crc32c: manifest_digest.crc32c.get(),
            encoded_sha256: manifest_digest.sha256,
        };
        checkpoint::write_artifact(
            directory,
            &append_generation_manifest_file(generation),
            &encoded_manifest,
            work,
        )?;
        let generation_artifacts = AppendGenerationArtifacts {
            generation,
            source_commit_epoch,
            root_set_digest: manifest.root_set_digest,
            manifest_artifact,
        };
        Ok(AppendPublicationReport {
            generation,
            source_commit_epoch,
            rows_written: rows.len(),
            segment_bytes_written,
            manifest_bytes_written: manifest_artifact.encoded_len,
            compacted_segments: if compact { prior_segment_count } else { 0 },
            rows_rewritten: if compact { rows_to_write.len() } else { 0 },
            compaction_deferred: compaction.due && !compact,
            generation_artifacts,
            events: [
                AppendPublicationPhase::CandidateStarted,
                AppendPublicationPhase::CandidateSegmentDurable,
                AppendPublicationPhase::CandidateManifestDurable,
                AppendPublicationPhase::CanonicalSelectionDeferred,
            ],
        })
    })();
    match published_segment {
        Some(destination) => checkpoint::after_publication(publication, &destination),
        None => publication,
    }
}

#[derive(Debug, Clone)]
pub struct AppendGenerationReader {
    manifest: AppendManifestRoot,
    segments: AppendSegmentRoots,
}

#[derive(Debug)]
struct CheckpointAppendManifest {
    // Destroy decoded allocations before their inventory.
    data: AppendGenerationManifest,
    memory: crate::background::CheckpointAllocationOwner,
}

impl std::ops::Deref for CheckpointAppendManifest {
    type Target = AppendGenerationManifest;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

impl PartialEq<AppendGenerationManifest> for CheckpointAppendManifest {
    fn eq(&self, other: &AppendGenerationManifest) -> bool {
        self.data == *other
    }
}

impl CheckpointAppendManifest {
    #[cfg(test)]
    fn into_unadmitted(self) -> AppendGenerationManifest {
        assert!(
            self.memory.is_empty(),
            "admitted manifest cannot detach its inventory"
        );
        self.data
    }
}

#[derive(Debug, Clone)]
enum AppendManifestRoot {
    Inline(AppendGenerationManifest),
    Shared(Arc<CheckpointAppendManifest>),
}

impl PartialEq for AppendManifestRoot {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl From<CheckpointAppendManifest> for AppendManifestRoot {
    fn from(manifest: CheckpointAppendManifest) -> Self {
        if manifest.schemas.is_empty()
            && manifest.segments.is_empty()
            && manifest.generated_order_watermarks.is_empty()
        {
            assert!(
                manifest.memory.is_empty(),
                "empty root must not retain admission"
            );
            Self::Inline(manifest.data)
        } else {
            Self::Shared(Arc::new(manifest))
        }
    }
}

impl From<AppendGenerationManifest> for AppendManifestRoot {
    fn from(data: AppendGenerationManifest) -> Self {
        CheckpointAppendManifest {
            data,
            memory: Default::default(),
        }
        .into()
    }
}

impl std::ops::Deref for AppendManifestRoot {
    type Target = AppendGenerationManifest;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Inline(data) => data,
            Self::Shared(data) => data,
        }
    }
}

#[derive(Debug)]
struct IndexedSegments {
    items: Vec<AppendSegmentReader>,
    index: partition_index::Index,
}

impl IndexedSegments {
    fn new(items: Vec<AppendSegmentReader>) -> Self {
        Self {
            items,
            index: Default::default(),
        }
    }
}

#[derive(Debug, Clone)]
enum AppendSegmentRoots {
    Empty,
    Shared {
        readers: Arc<IndexedSegments>,
        _memory: crate::background::CheckpointAllocationOwner,
    },
}

impl From<Vec<AppendSegmentReader>> for AppendSegmentRoots {
    fn from(readers: Vec<AppendSegmentReader>) -> Self {
        if readers.is_empty() {
            Self::Empty
        } else {
            Self::Shared {
                readers: Arc::new(IndexedSegments::new(readers)),
                _memory: Default::default(),
            }
        }
    }
}

impl std::ops::Deref for AppendSegmentRoots {
    type Target = [AppendSegmentReader];
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Empty => &[],
            Self::Shared { readers, .. } => &readers.items,
        }
    }
}

impl AppendGenerationReader {
    pub(crate) fn checkpoint_state_with_work_context(
        &self,
        work: &CheckpointWorkContext,
    ) -> hawdb_core::Result<super::AppendState> {
        checkpoint::state::build(self, work)
    }

    pub(crate) fn open_bound_with_work_context(
        directory: &Path,
        expected: AppendGenerationArtifacts,
        config: AppendPublicationConfig,
        work: &CheckpointWorkContext,
    ) -> Result<Self, AppendTableError> {
        checkpoint::read::open(directory, expected, config, work)
    }

    pub fn open_bound(
        directory: &Path,
        expected: AppendGenerationArtifacts,
        config: AppendPublicationConfig,
    ) -> Result<Self, AppendTableError> {
        Self::open_with_watermarks(directory, expected, config).map(|(reader, _)| reader)
    }

    /// Recovery transfers this validated map directly into the live append state.
    pub(crate) fn open_with_watermarks(
        directory: &Path,
        expected: AppendGenerationArtifacts,
        config: AppendPublicationConfig,
    ) -> Result<(Self, super::AppendPartitionWatermarks), AppendTableError> {
        validate_config(config)?;
        let manifest_path = directory.join(append_generation_manifest_file(expected.generation));
        let encoded = read_bounded(
            &manifest_path,
            config.max_manifest_bytes,
            "append generation manifest",
        )?;
        verify_artifact(
            &encoded,
            expected.manifest_artifact,
            "append generation manifest",
        )?;
        let manifest = decode_manifest(&encoded, config)?;
        if manifest.generation != expected.generation
            || manifest.source_commit_epoch != expected.source_commit_epoch
            || manifest.root_set_digest != expected.root_set_digest
        {
            return Err(AppendTableError::Corruption(
                "append generation manifest does not match its canonical binding".to_string(),
            ));
        }

        let mut readers = Vec::with_capacity(manifest.segments.len());
        let mut watermarks: BTreeMap<String, BTreeMap<RelationalKey, RelationalKey>> =
            BTreeMap::new();
        for binding in &manifest.segments {
            let path = directory.join(append_segment_file(binding.generation));
            let encoded_len = usize::try_from(binding.artifact.encoded_len).map_err(|_| {
                AppendTableError::Admission("append segment length overflows usize".to_string())
            })?;
            if encoded_len > config.segment.max_segment_bytes {
                return Err(AppendTableError::Admission(format!(
                    "bound append segment contains {encoded_len} bytes, exceeding limit {}",
                    config.segment.max_segment_bytes
                )));
            }
            let reader =
                AppendSegmentReader::open_bound_file(&path, binding.artifact, config.segment)?;
            if reader.generation() != binding.generation
                || reader.source_commit_epoch() != binding.source_commit_epoch
            {
                return Err(AppendTableError::Corruption(
                    "append segment identity differs from its generation binding".to_string(),
                ));
            }
            for descriptor in reader.descriptors() {
                if !manifest.schemas.contains_key(&descriptor.table) {
                    return Err(AppendTableError::Corruption(format!(
                        "append segment references unknown table {}",
                        descriptor.table
                    )));
                }
                let partition_watermarks = match watermarks.get_mut(&descriptor.table) {
                    Some(partitions) => partitions,
                    None => watermarks.entry(descriptor.table.clone()).or_default(),
                };
                let prior = partition_watermarks.get(&descriptor.partition_key);
                if prior.is_some_and(|prior| prior >= &descriptor.min_order_key) {
                    return Err(AppendTableError::Corruption(format!(
                        "append segments overlap or regress table {} partition watermark",
                        descriptor.table
                    )));
                }
                partition_watermarks.insert(
                    descriptor.partition_key.clone(),
                    descriptor.max_order_key.clone(),
                );
            }
            readers.push(reader);
        }
        super::validate_generated_order_watermarks(
            &manifest.schemas,
            &watermarks,
            &manifest.generated_order_watermarks,
        )?;
        Ok((
            Self {
                manifest: manifest.into(),
                segments: readers.into(),
            },
            watermarks,
        ))
    }

    pub fn manifest(&self) -> &AppendGenerationManifest {
        &self.manifest
    }

    pub fn segment_bindings(&self) -> &[AppendSegmentBinding] {
        &self.manifest.segments
    }

    pub fn segment_payload_resident_bytes(&self) -> usize {
        self.segments
            .iter()
            .map(AppendSegmentReader::payload_resident_bytes)
            .fold(0, usize::saturating_add)
    }

    pub fn descriptor_count(&self) -> usize {
        self.segments
            .iter()
            .map(|segment| segment.descriptors().len())
            .fold(0, usize::saturating_add)
    }

    pub fn deep_scrub(&self) -> Result<AppendSegmentReadReport, AppendTableError> {
        let mut report = AppendSegmentReadReport::default();
        for segment in self.segments.iter() {
            report.merge(segment.deep_scrub()?);
        }
        Ok(report)
    }

    pub fn checkpoint_rows(
        &self,
        max_rows: usize,
    ) -> Result<Vec<AppendTableRow>, AppendTableError> {
        let mut rows = Vec::new();
        for segment in self.segments.iter() {
            let remaining = max_rows.checked_sub(rows.len()).ok_or_else(|| {
                AppendTableError::Admission(
                    "append checkpoint row count exceeds configured limit".to_string(),
                )
            })?;
            rows.extend(segment.checkpoint_rows(remaining)?);
        }
        rows.sort_unstable_by(compare_rows);
        if !rows
            .windows(2)
            .all(|pair| compare_rows(&pair[0], &pair[1]).is_lt())
        {
            return Err(AppendTableError::Corruption(
                "append checkpoint rows overlap or regress".to_string(),
            ));
        }
        Ok(rows)
    }

    pub fn checkpoint_rows_bounded(
        &self,
        max_rows: usize,
        max_payload_bytes: usize,
    ) -> Result<Option<Vec<AppendTableRow>>, AppendTableError> {
        let expected_rows = self.segments.iter().try_fold(0usize, |total, segment| {
            segment
                .descriptors()
                .iter()
                .try_fold(total, |total, descriptor| {
                    total
                        .checked_add(descriptor.row_count as usize)
                        .ok_or_else(|| {
                            AppendTableError::Admission("append row count overflow".to_string())
                        })
                })
        })?;
        if expected_rows > max_rows {
            return Ok(None);
        }

        let mut rows = Vec::with_capacity(expected_rows);
        let mut payload_bytes = 0usize;
        for segment in self.segments.iter() {
            let Some(segment_rows) = segment.checkpoint_rows_bounded(
                max_rows.saturating_sub(rows.len()),
                max_payload_bytes.saturating_sub(payload_bytes),
            )?
            else {
                return Ok(None);
            };
            for row in &segment_rows {
                let Ok(row_bytes) = super::estimated_row_bytes(&row.row) else {
                    return Ok(None);
                };
                payload_bytes = match payload_bytes.checked_add(row_bytes) {
                    Some(payload_bytes) if payload_bytes <= max_payload_bytes => payload_bytes,
                    _ => return Ok(None),
                };
            }
            rows.extend(segment_rows);
        }
        rows.sort_unstable_by(compare_rows);
        if rows.len() != expected_rows
            || !rows
                .windows(2)
                .all(|pair| compare_rows(&pair[0], &pair[1]).is_lt())
        {
            return Err(AppendTableError::Corruption(
                "append checkpoint rows overlap or regress".to_string(),
            ));
        }
        Ok(Some(rows))
    }

    pub fn read_partition(
        &self,
        table: &str,
        partition: &RelationalKey,
        after: Option<&RelationalKey>,
        max_rows: usize,
    ) -> Result<AppendSegmentReadOutput, AppendTableError> {
        self.read_partition_bounded(table, partition, after, max_rows, usize::MAX)
    }

    pub fn read_partition_bounded(
        &self,
        table: &str,
        partition: &RelationalKey,
        after: Option<&RelationalKey>,
        max_rows: usize,
        max_payload_bytes: usize,
    ) -> Result<AppendSegmentReadOutput, AppendTableError> {
        if !self.manifest.schemas.contains_key(table) {
            return Err(AppendTableError::Schema(format!(
                "unknown append table {table}"
            )));
        }
        let mut rows = Vec::with_capacity(max_rows);
        let mut report = AppendSegmentReadReport::default();
        let mut probe = match &self.segments {
            AppendSegmentRoots::Shared { readers, .. }
                if (4..=64).contains(&readers.items.len()) && max_rows != 0 =>
            {
                Some(readers.index.probe(&readers.items, table, partition))
            }
            _ => None,
        };
        if let Some(hit_mask) = probe.as_ref().and_then(partition_index::Probe::hit_mask) {
            let mut remaining = hit_mask;
            let mut cursor = 0usize;
            while remaining != 0 {
                if rows.len() == max_rows {
                    return Ok(AppendSegmentReadOutput { rows, report });
                }
                let ordinal = remaining.trailing_zeros() as usize;
                remaining &= remaining - 1;
                report.segments_pruned += ordinal - cursor;
                cursor = ordinal + 1;
                let (read, _) = self.segments[ordinal].read_partition_located(
                    table,
                    partition,
                    after,
                    max_rows - rows.len(),
                    max_payload_bytes.saturating_sub(report.output_payload_bytes),
                )?;
                report.merge(read.report);
                rows.extend(read.rows);
            }
            if rows.len() < max_rows {
                report.segments_pruned += self.segments.len() - cursor;
            }
            return Ok(AppendSegmentReadOutput { rows, report });
        }
        for (ordinal, segment) in self.segments.iter().enumerate() {
            if rows.len() == max_rows {
                // A LIMIT can stop before later segments containing this key.
                return Ok(AppendSegmentReadOutput { rows, report });
            }
            let (read, anchor) = segment.read_partition_located(
                table,
                partition,
                after,
                max_rows - rows.len(),
                max_payload_bytes.saturating_sub(report.output_payload_bytes),
            )?;
            if let (Some(probe), Some(anchor)) = (&mut probe, anchor) {
                probe.observe(ordinal, anchor);
            }
            report.merge(read.report);
            rows.extend(read.rows);
        }
        if let Some(probe) = probe {
            probe.complete(self.segments.len(), table, partition);
        }
        Ok(AppendSegmentReadOutput { rows, report })
    }

    pub fn watermarks(&self) -> BTreeMap<String, BTreeMap<RelationalKey, RelationalKey>> {
        let mut watermarks: BTreeMap<String, BTreeMap<RelationalKey, RelationalKey>> =
            BTreeMap::new();
        for reader in self.segments.iter() {
            for descriptor in reader.descriptors() {
                let partitions = match watermarks.get_mut(&descriptor.table) {
                    Some(partitions) => partitions,
                    None => watermarks.entry(descriptor.table.clone()).or_default(),
                };
                partitions.insert(
                    descriptor.partition_key.clone(),
                    descriptor.max_order_key.clone(),
                );
            }
        }
        watermarks
    }

    pub fn generated_order_watermarks(&self) -> &BTreeMap<String, i64> {
        &self.manifest.generated_order_watermarks
    }
}

fn validate_publication_request(
    generation: u64,
    source_commit_epoch: u64,
    previous: Option<&AppendGenerationReader>,
    schemas: &BTreeMap<String, AppendTableSchema>,
    generated_order_watermarks: &BTreeMap<String, i64>,
    rows: &[AppendTableRow],
    config: AppendPublicationConfig,
) -> Result<(), AppendTableError> {
    validate_config(config)?;
    let empty_epoch_zero = source_commit_epoch == 0
        && schemas.is_empty()
        && rows.is_empty()
        && previous.is_none_or(|reader| {
            reader.manifest.schemas.is_empty() && reader.manifest.segments.is_empty()
        });
    if generation == 0 || (source_commit_epoch == 0 && !empty_epoch_zero) {
        return Err(AppendTableError::Admission(
            "append generation must be non-zero and source commit epoch zero is reserved for an empty append generation"
                .to_string(),
        ));
    }
    if schemas.len() > config.max_schemas {
        return Err(AppendTableError::Admission(format!(
            "append generation contains {} schemas, exceeding limit {}",
            schemas.len(),
            config.max_schemas
        )));
    }
    for (name, schema) in schemas {
        if name != &schema.name {
            return Err(AppendTableError::Schema(format!(
                "append schema map key {name} differs from schema name {}",
                schema.name
            )));
        }
    }
    let base_watermarks = effective_publication_watermarks(previous, rows);
    super::validate_generated_order_watermarks(
        schemas,
        &base_watermarks,
        generated_order_watermarks,
    )?;
    if let Some(previous) = previous {
        if generation <= previous.manifest.generation
            || source_commit_epoch < previous.manifest.source_commit_epoch
        {
            return Err(AppendTableError::Constraint(
                "append generation and commit epoch must advance monotonically".to_string(),
            ));
        }
        for (name, prior) in &previous.manifest.schemas {
            if schemas.get(name) != Some(prior) {
                return Err(AppendTableError::Schema(format!(
                    "append table {name} cannot be removed or rewritten"
                )));
            }
        }
        for (table, prior) in &previous.manifest.generated_order_watermarks {
            if generated_order_watermarks
                .get(table)
                .is_none_or(|current| current < prior)
            {
                return Err(AppendTableError::Constraint(format!(
                    "append generated-order watermark for table {table} cannot regress"
                )));
            }
        }
    }
    if let Some(row) = rows.iter().find(|row| !schemas.contains_key(&row.table)) {
        return Err(AppendTableError::Schema(format!(
            "append checkpoint row references unknown table {}",
            row.table
        )));
    }
    Ok(())
}

fn record_watermark(
    watermarks: &mut BTreeMap<String, BTreeMap<RelationalKey, RelationalKey>>,
    table: &str,
    partition_key: &RelationalKey,
    order_key: &RelationalKey,
) {
    let partitions = match watermarks.get_mut(table) {
        Some(partitions) => partitions,
        None => watermarks.entry(table.to_owned()).or_default(),
    };
    if let Some(watermark) = partitions.get_mut(partition_key) {
        if order_key > watermark {
            *watermark = order_key.clone();
        }
    } else {
        partitions.insert(partition_key.clone(), order_key.clone());
    }
}

fn effective_publication_watermarks(
    previous: Option<&AppendGenerationReader>,
    rows: &[AppendTableRow],
) -> BTreeMap<String, BTreeMap<RelationalKey, RelationalKey>> {
    let mut watermarks = previous.map_or_else(BTreeMap::new, AppendGenerationReader::watermarks);
    for row in rows {
        record_watermark(
            &mut watermarks,
            &row.table,
            &row.partition_key,
            &row.order_key,
        );
    }
    watermarks
}

fn validate_config(config: AppendPublicationConfig) -> Result<(), AppendTableError> {
    if config.max_manifest_bytes < MANIFEST_HEADER_BYTES
        || config.max_schemas == 0
        || config.max_segments == 0
        || config.compact_after_segments == 0
        || config.compact_after_segments > config.max_segments
        || config.max_compaction_rows == 0
        || config.max_compaction_rows > config.segment.max_rows
        || config.max_compaction_payload_bytes == 0
        || config.max_schema_bytes == 0
    {
        return Err(AppendTableError::Admission(
            "append publication limits must be non-zero and admit the fixed manifest header"
                .to_string(),
        ));
    }
    Ok(())
}

fn encode_manifest_payload<'a>(
    manifest: impl Into<manifest_encoding::Manifest<'a>>,
    config: AppendPublicationConfig,
) -> Result<Vec<u8>, AppendTableError> {
    let manifest = manifest.into();
    let _len = manifest_encoding::length(&manifest, config, None)?;
    let mut encoder = Encoder::default();
    manifest_encoding::payload(&mut encoder, &manifest, None)?;
    Ok(encoder.finish())
}

fn encode_manifest_with_payload<'a>(
    manifest: impl Into<manifest_encoding::Manifest<'a>>,
    payload: Vec<u8>,
    config: AppendPublicationConfig,
) -> Result<Vec<u8>, AppendTableError> {
    let manifest = manifest.into();
    let encoded_len = MANIFEST_HEADER_BYTES
        .checked_add(payload.len())
        .ok_or_else(|| AppendTableError::Admission("append manifest size overflow".to_string()))?;
    if encoded_len > config.max_manifest_bytes {
        return Err(AppendTableError::Admission(format!(
            "append manifest contains {encoded_len} bytes, exceeding limit {}",
            config.max_manifest_bytes
        )));
    }
    let mut encoded = Vec::with_capacity(encoded_len);
    encoded.extend_from_slice(&manifest_encoding::header(&manifest, payload.len())?);
    encoded.extend_from_slice(&payload);
    let mut hasher = hawdb_integrity::IntegrityHasher::new();
    hasher.update(&encoded[..MANIFEST_INTEGRITY_OFFSET]);
    hasher.update(&encoded[MANIFEST_INTEGRITY_TRAILER_OFFSET..]);
    let digest = hasher.finish();
    encoded[84..88].copy_from_slice(&digest.crc32c.get().to_le_bytes());
    encoded[88..120].copy_from_slice(digest.sha256.as_bytes());
    Ok(encoded)
}

fn decode_manifest(
    encoded: &[u8],
    config: AppendPublicationConfig,
) -> Result<AppendGenerationManifest, AppendTableError> {
    if let hawdb_core::VersionedMagic::Newer(found) =
        hawdb_core::parse_versioned_magic(MANIFEST_MAGIC_PREFIX, 1, encoded, MANIFEST_MAGIC_VERSION)
    {
        return Err(AppendTableError::UnsupportedFormat(
            hawdb_core::StorageFormatError::unsupported_version(
                hawdb_core::APPEND_TABLE_MANIFEST_FORMAT,
                found,
                MANIFEST_MAGIC_VERSION,
            ),
        ));
    }
    if encoded.len() < MANIFEST_HEADER_BYTES || &encoded[..8] != MANIFEST_MAGIC {
        return Err(AppendTableError::Corruption(
            "append manifest header is invalid".to_string(),
        ));
    }
    let version = read_u16(encoded, 8);
    if version > MANIFEST_VERSION {
        return Err(AppendTableError::UnsupportedFormat(
            hawdb_core::StorageFormatError::unsupported_version(
                hawdb_core::APPEND_TABLE_MANIFEST_FORMAT,
                version,
                MANIFEST_VERSION,
            ),
        ));
    }
    if version != MANIFEST_VERSION || read_u16(encoded, 10) != 0 || read_u32(encoded, 124) != 0 {
        return Err(AppendTableError::Corruption(format!(
            "unsupported append manifest version {version} or non-zero reserved fields"
        )));
    }
    let generation = read_u64(encoded, 12);
    let source_commit_epoch = read_u64(encoded, 20);
    let previous_raw = read_u64(encoded, 28);
    let schema_count = read_u32(encoded, 36) as usize;
    let segment_count = read_u32(encoded, 40) as usize;
    let generated_order_watermark_count = read_u32(encoded, 120) as usize;
    let payload_len = to_usize(read_u64(encoded, 44), "manifest payload length")?;
    if generation == 0
        || (source_commit_epoch == 0 && (schema_count != 0 || segment_count != 0))
        || schema_count > config.max_schemas
        || generated_order_watermark_count > config.max_schemas
        || segment_count > config.max_segments
        || MANIFEST_HEADER_BYTES.checked_add(payload_len) != Some(encoded.len())
    {
        return Err(AppendTableError::Corruption(
            "append manifest identity, counts, or payload length is invalid".to_string(),
        ));
    }
    let root_set_digest =
        Sha256Digest::from_bytes(encoded[52..84].try_into().expect("fixed root digest"));
    let payload = &encoded[MANIFEST_HEADER_BYTES..];
    if integrity_digest(payload).sha256 != root_set_digest {
        return Err(AppendTableError::Corruption(
            "append manifest root-set digest mismatch".to_string(),
        ));
    }
    let mut integrity_input = Vec::with_capacity(
        MANIFEST_INTEGRITY_OFFSET
            + (MANIFEST_HEADER_BYTES - MANIFEST_INTEGRITY_TRAILER_OFFSET)
            + payload.len(),
    );
    integrity_input.extend_from_slice(&encoded[..MANIFEST_INTEGRITY_OFFSET]);
    integrity_input
        .extend_from_slice(&encoded[MANIFEST_INTEGRITY_TRAILER_OFFSET..MANIFEST_HEADER_BYTES]);
    integrity_input.extend_from_slice(payload);
    let digest = integrity_digest(&integrity_input);
    let expected_crc = read_u32(encoded, 84);
    let expected_sha: &[u8; SHA256_BYTES] = encoded[88..120].try_into().expect("fixed digest");
    if digest.crc32c.get() != expected_crc || digest.sha256.as_bytes() != expected_sha {
        return Err(AppendTableError::Corruption(
            "append manifest checksum mismatch".to_string(),
        ));
    }
    let mut decoder = Decoder::new(payload);
    let mut schemas = BTreeMap::new();
    for _ in 0..schema_count {
        let schema_record = decoder.bytes(config.max_schema_bytes, "append schema")?;
        let batch = decode_append_wal_batch(schema_record, AppendDecodeLimits::wal())?;
        let [AppendWrite::CreateTable { schema }] = batch.transaction.writes.as_slice() else {
            return Err(AppendTableError::Corruption(
                "append manifest schema record has an invalid shape".to_string(),
            ));
        };
        if batch.epoch != 0
            || schemas
                .insert(schema.name.clone(), schema.clone())
                .is_some()
        {
            return Err(AppendTableError::Corruption(
                "append manifest schema record has a non-zero epoch or duplicate name".to_string(),
            ));
        }
    }
    let mut generated_order_watermarks = BTreeMap::new();
    for _ in 0..generated_order_watermark_count {
        let table = decoder.string(config.max_schema_bytes, "append generated-order table")?;
        let watermark = i64::from_le_bytes(
            decoder
                .take(
                    std::mem::size_of::<i64>(),
                    "append generated-order watermark",
                )?
                .try_into()
                .expect("fixed i64"),
        );
        if generated_order_watermarks
            .insert(table, watermark)
            .is_some()
        {
            return Err(AppendTableError::Corruption(
                "append manifest contains duplicate generated-order watermarks".to_string(),
            ));
        }
    }
    let mut segments = Vec::with_capacity(segment_count);
    for _ in 0..segment_count {
        segments.push(AppendSegmentBinding {
            generation: decoder.u64()?,
            source_commit_epoch: decoder.u64()?,
            artifact: decode_artifact(&mut decoder)?,
        });
    }
    decoder.finish("append manifest")?;
    if !segments.windows(2).all(|pair| {
        pair[0].generation < pair[1].generation
            && pair[0].source_commit_epoch <= pair[1].source_commit_epoch
    }) || segments.last().is_some_and(|binding| {
        binding.generation > generation || binding.source_commit_epoch > source_commit_epoch
    }) {
        return Err(AppendTableError::Corruption(
            "append manifest segment bindings are unordered or newer than the generation"
                .to_string(),
        ));
    }
    let previous_generation = (previous_raw != 0).then_some(previous_raw);
    if previous_generation.is_some_and(|previous| previous >= generation) {
        return Err(AppendTableError::Corruption(
            "append manifest previous generation does not precede the current generation"
                .to_string(),
        ));
    }
    Ok(AppendGenerationManifest {
        generation,
        source_commit_epoch,
        previous_generation,
        root_set_digest,
        schemas,
        generated_order_watermarks,
        segments,
    })
}

fn decode_artifact(
    decoder: &mut Decoder<'_>,
) -> Result<AppendSegmentArtifactMetadata, AppendTableError> {
    let artifact = AppendSegmentArtifactMetadata {
        encoded_len: decoder.u64()?,
        encoded_crc32c: decoder.u32()?,
        encoded_sha256: Sha256Digest::from_bytes(
            decoder
                .take(SHA256_BYTES, "append artifact digest")?
                .try_into()
                .expect("fixed SHA-256"),
        ),
    };
    if artifact.encoded_len == 0 {
        return Err(AppendTableError::Corruption(
            "append artifact binding has zero length".to_string(),
        ));
    }
    Ok(artifact)
}

fn write_durable_artifact(
    directory: &Path,
    file_name: &str,
    bytes: &[u8],
) -> Result<(), AppendTableError> {
    let destination = directory.join(file_name);
    let temporary = temporary_path(&destination);
    {
        let mut file = File::create(&temporary).map_err(durability("create append candidate"))?;
        file.write_all(bytes)
            .map_err(durability("write append candidate"))?;
        file.sync_all()
            .map_err(durability("synchronize append candidate"))?;
    }
    durable_replace_file(&temporary, &destination).map_err(durability("publish append candidate"))
}

fn temporary_path(destination: &Path) -> PathBuf {
    let mut name = destination.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    destination.with_file_name(name)
}

fn read_bounded(path: &Path, max_bytes: usize, context: &str) -> Result<Vec<u8>, AppendTableError> {
    let file = File::open(path).map_err(durability("open append artifact"))?;
    let encoded_len = file
        .metadata()
        .map_err(durability("read append artifact metadata"))?
        .len();
    if encoded_len > max_bytes as u64 {
        return Err(AppendTableError::Admission(format!(
            "{context} contains {encoded_len} bytes, exceeding limit {max_bytes}"
        )));
    }
    let mut encoded = Vec::with_capacity(encoded_len as usize);
    file.take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut encoded)
        .map_err(durability("read append artifact"))?;
    if encoded.len() > max_bytes {
        return Err(AppendTableError::Admission(format!(
            "{context} exceeds limit {max_bytes}"
        )));
    }
    Ok(encoded)
}

fn verify_artifact(
    encoded: &[u8],
    expected: AppendSegmentArtifactMetadata,
    context: &str,
) -> Result<(), AppendTableError> {
    let digest = integrity_digest(encoded);
    if encoded.len() as u64 != expected.encoded_len
        || digest.crc32c.get() != expected.encoded_crc32c
        || digest.sha256 != expected.encoded_sha256
    {
        return Err(AppendTableError::Corruption(format!(
            "{context} does not match its canonical binding"
        )));
    }
    Ok(())
}

fn durability(context: &'static str) -> impl FnOnce(std::io::Error) -> AppendTableError {
    move |error| match hawdb_core::error::file_descriptor_error(&error) {
        Some(error) => AppendTableError::FileDescriptors(error),
        None => AppendTableError::Durability(format!("{context}: {error}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relational::{
        RelationalColumnSchema, RelationalRow, RelationalScalarType, RelationalValue,
    };
    use std::time::{SystemTime, UNIX_EPOCH};

    fn directory(name: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        std::env::temp_dir().join(format!("hawdb-append-{name}-{nonce}"))
    }

    fn schema() -> AppendTableSchema {
        AppendTableSchema {
            name: "events".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "stream".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "sequence".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
            ],
            partition_key: vec!["stream".to_string()],
            order_key: vec!["sequence".to_string()],
            order_mode: Default::default(),
        }
    }

    pub(super) fn row(sequence: i64) -> AppendTableRow {
        AppendTableRow {
            table: "events".to_string(),
            partition_key: RelationalKey(vec![RelationalValue::Text("alpha".to_string())]),
            order_key: RelationalKey(vec![RelationalValue::BigInt(sequence)]),
            row: RelationalRow::new(vec![
                RelationalValue::Text("alpha".to_string()),
                RelationalValue::BigInt(sequence),
            ]),
        }
    }

    #[test]
    fn sparse_reads_preserve_earlier_cursors_limits_and_pinned_generations() {
        let path = directory("partition-index");
        let config = AppendPublicationConfig::default();
        let schemas = BTreeMap::from([("events".to_owned(), schema())]);
        let mut previous = None;
        let alpha = row(1).partition_key;
        let read = |reader: &AppendGenerationReader, after: Option<i64>, limit| {
            reader
                .read_partition(
                    "events",
                    &alpha,
                    after
                        .map(|v| RelationalKey(vec![RelationalValue::BigInt(v)]))
                        .as_ref(),
                    limit,
                )
                .unwrap()
        };
        let mut pinned = None;
        for generation in 1..=5 {
            let mut event = row(generation as i64);
            if generation == 2 || generation == 4 {
                event.partition_key = RelationalKey(vec![RelationalValue::Text("beta".into())]);
                event.row = RelationalRow::new(vec![
                    RelationalValue::Text("beta".into()),
                    RelationalValue::BigInt(generation as i64),
                ]);
            }
            let report = AppendPublisher::publish_candidate(
                &path,
                generation,
                generation,
                previous.as_ref(),
                &schemas,
                &[event],
                config,
            )
            .unwrap();
            let (reader, watermarks) = AppendGenerationReader::open_with_watermarks(
                &path,
                report.generation_artifacts,
                config,
            )
            .unwrap();
            assert_eq!(watermarks, reader.watermarks());
            if generation == 4 {
                assert_eq!(read(&reader, None, 1).rows, vec![row(1)]);
                let tail = read(&reader, Some(1), 10);
                assert_eq!(tail.rows, vec![row(3)]);
                assert_eq!(tail.report.segments_examined, 4);
                let history = read(&reader, None, 10);
                assert_eq!(history.rows, vec![row(1), row(3)]);
                assert_eq!(history.report.segments_examined, 2);
                assert_eq!(history.report.segments_pruned, 2);
                let limited_alpha = read(&reader, None, 1);
                assert_eq!(limited_alpha.rows, vec![row(1)]);
                assert_eq!(limited_alpha.report.segments_examined, 1);
                // Segment 0 hits the result cache populated by the first LIMIT 1 read above.
                assert_eq!(limited_alpha.report.segments_pruned, 1);
                let beta = RelationalKey(vec![RelationalValue::Text("beta".into())]);
                let beta_full = reader.read_partition("events", &beta, None, 10).unwrap();
                assert_eq!(beta_full.rows.len(), 2);
                let beta_limited = reader.read_partition("events", &beta, None, 1).unwrap();
                assert_eq!(beta_limited.rows.len(), 1);
                assert_eq!(beta_limited.report.segments_examined, 1);
                assert_eq!(beta_limited.report.segments_pruned, 1);
                assert!(read(&reader, Some(3), 10).rows.is_empty());
                assert!(read(&reader, None, 0).rows.is_empty());
                assert!(reader
                    .read_partition_bounded("events", &alpha, None, 10, 0)
                    .is_err());
                pinned = Some(reader.clone());
            }
            previous = Some(reader);
        }
        let current = previous.unwrap();
        assert_eq!(read(&current, None, 10).rows, vec![row(1), row(3), row(5)]);
        let old = pinned.unwrap();
        assert_eq!(read(&old, None, 10).rows, vec![row(1), row(3)]);
        assert_eq!(read(&old, None, 10).report.segments_examined, 2);
        drop((old, current));
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn retention_cursor_checks_large_manifests_incrementally_and_obeys_cancellation() {
        use hawdb_qos::{RuntimeCancellationToken, RuntimeTaskContext};
        let directory = directory("retention-cursor");
        fs::create_dir_all(&directory).unwrap();
        let config = AppendPublicationConfig::default();
        let mut manifest = AppendGenerationManifest {
            generation: 2048,
            source_commit_epoch: 2048,
            previous_generation: Some(2047),
            root_set_digest: integrity_digest(&[]).sha256,
            schemas: BTreeMap::from([("events".to_string(), schema())]),
            generated_order_watermarks: BTreeMap::from([("events".to_string(), 42)]),
            segments: (1..=2048)
                .map(|generation| AppendSegmentBinding {
                    generation,
                    source_commit_epoch: generation,
                    artifact: AppendSegmentArtifactMetadata {
                        encoded_len: 1,
                        encoded_crc32c: 0,
                        encoded_sha256: integrity_digest(&[0]).sha256,
                    },
                })
                .collect(),
        };
        let payload = encode_manifest_payload(&manifest, config).unwrap();
        manifest.root_set_digest = integrity_digest(&payload).sha256;
        let encoded = encode_manifest_with_payload(&manifest, payload, config).unwrap();
        assert!(encoded.len() > 64 * 1024);
        let path = directory.join(append_generation_manifest_file(manifest.generation));
        fs::write(&path, &encoded).unwrap();
        let expected = AppendGenerationManifest::read_generation(&directory, 2048, config).unwrap();
        let mut cursor = AppendRetentionCursor::open(&directory, 2048, config).unwrap();
        let token = RuntimeCancellationToken::new();
        let work = CheckpointWorkContext::new(RuntimeTaskContext::without_deadline(token.clone()));
        assert!(matches!(
            cursor.advance(&work).unwrap(),
            AppendRetentionStep::Pending
        ));
        token.cancel();
        assert!(matches!(
            cursor.advance(&work),
            Err(AppendTableError::Stopped(_))
        ));
        let work = CheckpointWorkContext::new(RuntimeTaskContext::default());
        let mut actual = Vec::new();
        let mut steps = 1;
        loop {
            steps += 1;
            match cursor.advance(&work).unwrap() {
                AppendRetentionStep::Pending => {}
                AppendRetentionStep::Generation(generation) => actual.push(generation),
                AppendRetentionStep::Complete => break,
            }
        }
        assert!(steps > 2048);
        assert_eq!(
            actual,
            expected
                .segments
                .iter()
                .map(|s| s.generation)
                .collect::<Vec<_>>()
        );
        // Both decoders reject corrupt identity/counts/checksums and payload.
        for offset in [
            0,
            8,
            12,
            28,
            36,
            40,
            44,
            52,
            84,
            120,
            124,
            128,
            encoded.len() - 1,
        ] {
            let mut damaged = encoded.clone();
            damaged[offset] ^= 0x80;
            assert!(decode_manifest(&damaged, config).is_err());
            fs::write(&path, damaged).unwrap();
            let rejected = match AppendRetentionCursor::open(&directory, 2048, config) {
                Err(_) => true,
                Ok(mut cursor) => loop {
                    match cursor.advance(&work) {
                        Err(_) => break true,
                        Ok(AppendRetentionStep::Complete) => break false,
                        Ok(_) => {}
                    }
                },
            };
            assert!(rejected, "accepted corruption at {offset}");
        }
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn descriptor_exhaustion_preserves_bound_append_generation_for_retry() {
        use crate::file_descriptors::ProjectFileDescriptors;
        use hawdb_core::error::{file_descriptor_error, FileDescriptorError, HawDBError};

        let directory = directory("descriptor-retry");
        let project =
            ProjectFileDescriptors::acquire_with_capacity_limit(&directory, 16, true).unwrap();
        let config = AppendPublicationConfig::default();
        let report = AppendPublisher::publish_candidate(
            &directory,
            1,
            1,
            None,
            &BTreeMap::from([("events".to_string(), schema())]),
            &[row(1), row(2)],
            config,
        )
        .unwrap();
        let path = directory.join("held-descriptor");
        std::fs::write(&path, b"held").unwrap();
        let held = (0..16)
            .map(|_| crate::file_io::File::open(&path).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(project.metrics().open, 16);
        let error =
            AppendGenerationReader::open_bound(&directory, report.generation_artifacts, config)
                .unwrap_err();
        let expected = FileDescriptorError::BudgetExceeded {
            requested: 1,
            available: 0,
            limit: 16,
        };
        assert_eq!(file_descriptor_error(&error), Some(expected.clone()));
        assert_eq!(
            HawDBError::from_storage_error(error),
            HawDBError::FileDescriptors(expected)
        );
        assert_eq!(project.metrics().open, 16);
        assert_eq!(project.metrics().reserved, 0);
        drop(held);
        let reader =
            AppendGenerationReader::open_bound(&directory, report.generation_artifacts, config)
                .unwrap();
        let rows = reader
            .read_partition(
                "events",
                &RelationalKey(vec![RelationalValue::Text("alpha".to_string())]),
                None,
                10,
            )
            .unwrap();
        assert_eq!(rows.rows.len(), 2);
        drop(reader);
        assert_eq!(project.metrics().open, 0);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn candidate_is_opened_only_through_exact_binding() {
        let directory = directory("binding");
        let schemas = BTreeMap::from([("events".to_string(), schema())]);
        let report = AppendPublisher::publish_candidate(
            &directory,
            1,
            1,
            None,
            &schemas,
            &[row(1), row(2)],
            AppendPublicationConfig::default(),
        )
        .expect("publish candidate");
        assert_eq!(
            report.events[3],
            AppendPublicationPhase::CanonicalSelectionDeferred
        );
        let reader = AppendGenerationReader::open_bound(
            &directory,
            report.generation_artifacts,
            AppendPublicationConfig::default(),
        )
        .expect("open bound generation");
        assert_eq!(reader.segment_payload_resident_bytes(), 0);
        assert_eq!(reader.descriptor_count(), 1);
        assert!(reader.segment_bindings()[0].artifact.encoded_len > 0);
        let read = reader
            .read_partition(
                "events",
                &RelationalKey(vec![RelationalValue::Text("alpha".to_string())]),
                None,
                10,
            )
            .expect("read generation");
        assert_eq!(read.rows.len(), 2);
        assert!(reader.segment_payload_resident_bytes() > 0);
        let cached = reader
            .read_partition(
                "events",
                &RelationalKey(vec![RelationalValue::Text("alpha".to_string())]),
                None,
                10,
            )
            .expect("read cached generation");
        assert_eq!(cached.report.read_result_cache_hits, 1);
        assert_eq!(cached.report.compressed_bytes_read, 0);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn source_epoch_zero_is_reserved_for_an_empty_generation() {
        let directory = directory("empty-epoch-zero");
        let empty = AppendPublisher::publish_candidate(
            &directory,
            1,
            0,
            None,
            &BTreeMap::new(),
            &[],
            AppendPublicationConfig::default(),
        )
        .expect("publish empty epoch-zero generation");
        AppendGenerationReader::open_bound(
            &directory,
            empty.generation_artifacts,
            AppendPublicationConfig::default(),
        )
        .expect("open empty epoch-zero generation");

        let schemas = BTreeMap::from([("events".to_string(), schema())]);
        assert!(matches!(
            AppendPublisher::publish_candidate(
                &directory,
                2,
                0,
                None,
                &schemas,
                &[],
                AppendPublicationConfig::default(),
            ),
            Err(AppendTableError::Admission(_))
        ));
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn large_segment_requires_both_canonical_and_body_bindings() {
        let path = directory("verify-both");
        let config = AppendSegmentConfig::default();
        // Use deterministic, poorly compressible bytes so the on-disk body
        // crosses the helper threshold even with overflow compression.
        let mut state = 13_u64;
        let payload: Vec<u8> = (0..5 * 1024 * 1024 / 8)
            .flat_map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                state.to_le_bytes()
            })
            .collect();
        let mut event = row(1);
        event.row = RelationalRow::new(vec![
            RelationalValue::Text("alpha".into()),
            RelationalValue::BigInt(1),
            RelationalValue::Bytea(payload),
        ]);
        let output = AppendSegmentWriter::encode(1, 1, &[event], config).unwrap();
        assert!(output.encoded.len() > 4 * 1024 * 1024);
        fs::write(&path, &output.encoded).unwrap();
        AppendSegmentReader::open_bound_file(&path, output.artifact, config).unwrap();

        let mut bytes = output.encoded.to_vec();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            AppendSegmentReader::open_bound_file(&path, output.artifact, config),
            Err(AppendTableError::Corruption(message)) if message.contains("canonical binding")
        ));

        // Even a matching external binding cannot bypass the header's body check.
        let digest = integrity_digest(&bytes);
        let rebound = AppendSegmentArtifactMetadata {
            encoded_len: bytes.len() as u64,
            encoded_crc32c: digest.crc32c.get(),
            encoded_sha256: digest.sha256,
        };
        assert!(matches!(
            AppendSegmentReader::open_bound_file(&path, rebound, config),
            Err(AppendTableError::Corruption(message)) if message.contains("checksum mismatch")
        ));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn tampered_segment_is_rejected_during_streaming_open() {
        let directory = directory("segment-tamper");
        let schemas = BTreeMap::from([("events".to_string(), schema())]);
        let report = AppendPublisher::publish_candidate(
            &directory,
            1,
            1,
            None,
            &schemas,
            &[row(1)],
            AppendPublicationConfig::default(),
        )
        .expect("publish candidate");
        let path = directory.join(append_segment_file(1));
        let mut encoded = fs::read(&path).expect("read segment");
        let last = encoded.len() - 1;
        encoded[last] ^= 1;
        fs::write(&path, encoded).expect("tamper segment");

        assert!(matches!(
            AppendGenerationReader::open_bound(
                &directory,
                report.generation_artifacts,
                AppendPublicationConfig::default()
            ),
            Err(AppendTableError::Corruption(_))
        ));
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn newer_orphan_candidate_does_not_change_pinned_generation() {
        let directory = directory("orphan");
        let schemas = BTreeMap::from([("events".to_string(), schema())]);
        let first = AppendPublisher::publish_candidate(
            &directory,
            1,
            1,
            None,
            &schemas,
            &[row(1)],
            AppendPublicationConfig::default(),
        )
        .expect("publish first candidate");
        let first_reader = AppendGenerationReader::open_bound(
            &directory,
            first.generation_artifacts,
            AppendPublicationConfig::default(),
        )
        .expect("open first generation");
        let _orphan = AppendPublisher::publish_candidate(
            &directory,
            2,
            2,
            Some(&first_reader),
            &schemas,
            &[row(2)],
            AppendPublicationConfig::default(),
        )
        .expect("publish orphan candidate");

        let pinned = AppendGenerationReader::open_bound(
            &directory,
            first.generation_artifacts,
            AppendPublicationConfig::default(),
        )
        .expect("reopen pinned generation");
        assert_eq!(pinned.manifest().generation, 1);
        assert_eq!(pinned.manifest().segments.len(), 1);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn tampered_manifest_is_rejected_by_canonical_binding() {
        let directory = directory("tamper");
        let schemas = BTreeMap::from([("events".to_string(), schema())]);
        let report = AppendPublisher::publish_candidate(
            &directory,
            1,
            1,
            None,
            &schemas,
            &[row(1)],
            AppendPublicationConfig::default(),
        )
        .expect("publish candidate");
        let path = directory.join(append_generation_manifest_file(1));
        let mut encoded = fs::read(&path).expect("read manifest");
        let last = encoded.len() - 1;
        encoded[last] ^= 1;
        fs::write(&path, encoded).expect("tamper manifest");
        assert!(matches!(
            AppendGenerationReader::open_bound(
                &directory,
                report.generation_artifacts,
                AppendPublicationConfig::default()
            ),
            Err(AppendTableError::Corruption(_))
        ));
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn manifest_integrity_covers_the_generated_watermark_count() {
        let directory = directory("watermark-count-tamper");
        let schemas = BTreeMap::from([("events".to_string(), schema())]);
        AppendPublisher::publish_candidate(
            &directory,
            1,
            1,
            None,
            &schemas,
            &[row(1)],
            AppendPublicationConfig::default(),
        )
        .expect("publish candidate");
        let path = directory.join(append_generation_manifest_file(1));
        let mut encoded = fs::read(path).expect("read manifest");
        encoded[MANIFEST_INTEGRITY_TRAILER_OFFSET] = 1;

        assert!(matches!(
            decode_manifest(&encoded, AppendPublicationConfig::default()),
            Err(AppendTableError::Corruption(message)) if message.contains("checksum mismatch")
        ));
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn bounded_compaction_replaces_incremental_segments_without_changing_rows() {
        let directory = directory("compaction");
        let schemas = BTreeMap::from([("events".to_string(), schema())]);
        let config = AppendPublicationConfig {
            compact_after_segments: 2,
            ..AppendPublicationConfig::default()
        };
        let first =
            AppendPublisher::publish_candidate(&directory, 1, 1, None, &schemas, &[row(1)], config)
                .expect("publish first segment");
        let first_reader =
            AppendGenerationReader::open_bound(&directory, first.generation_artifacts, config)
                .expect("open first generation");
        let second = AppendPublisher::publish_candidate(
            &directory,
            2,
            2,
            Some(&first_reader),
            &schemas,
            &[row(2)],
            config,
        )
        .expect("publish second segment");
        let second_reader =
            AppendGenerationReader::open_bound(&directory, second.generation_artifacts, config)
                .expect("open second generation");
        assert_eq!(second_reader.segment_bindings().len(), 2);

        let third = AppendPublisher::publish_candidate(
            &directory,
            3,
            3,
            Some(&second_reader),
            &schemas,
            &[row(3)],
            config,
        )
        .expect("compact third generation");
        assert_eq!(third.compacted_segments, 2);
        assert_eq!(third.rows_rewritten, 3);
        assert!(!third.compaction_deferred);
        let third_reader =
            AppendGenerationReader::open_bound(&directory, third.generation_artifacts, config)
                .expect("open compacted generation");
        assert_eq!(third_reader.segment_bindings().len(), 1);
        assert_eq!(third_reader.segment_bindings()[0].generation, 3);
        assert_eq!(third_reader.checkpoint_rows(3).expect("read rows").len(), 3);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn compaction_defers_without_blocking_incremental_checkpoint() {
        let directory = directory("compaction-deferred");
        let schemas = BTreeMap::from([("events".to_string(), schema())]);
        let config = AppendPublicationConfig {
            compact_after_segments: 2,
            max_compaction_rows: 2,
            ..AppendPublicationConfig::default()
        };
        let first =
            AppendPublisher::publish_candidate(&directory, 1, 1, None, &schemas, &[row(1)], config)
                .expect("publish first segment");
        let first_reader =
            AppendGenerationReader::open_bound(&directory, first.generation_artifacts, config)
                .expect("open first generation");
        let second = AppendPublisher::publish_candidate(
            &directory,
            2,
            2,
            Some(&first_reader),
            &schemas,
            &[row(2)],
            config,
        )
        .expect("publish second segment");
        let second_reader =
            AppendGenerationReader::open_bound(&directory, second.generation_artifacts, config)
                .expect("open second generation");
        let third = AppendPublisher::publish_candidate(
            &directory,
            3,
            3,
            Some(&second_reader),
            &schemas,
            &[row(3)],
            config,
        )
        .expect("publish incremental segment when compaction is over budget");

        assert!(third.compaction_deferred);
        assert_eq!(third.compacted_segments, 0);
        assert_eq!(third.rows_rewritten, 0);
        let third_reader =
            AppendGenerationReader::open_bound(&directory, third.generation_artifacts, config)
                .expect("open deferred generation");
        assert_eq!(third_reader.segment_bindings().len(), 3);
        assert_eq!(third_reader.checkpoint_rows(3).expect("read rows").len(), 3);
        fs::remove_dir_all(directory).expect("remove test directory");
    }

    #[test]
    fn newer_append_manifest_magic_returns_typed_unsupported_format() {
        let error = decode_manifest(b"SKAPMAN2", AppendPublicationConfig::default())
            .expect_err("newer append manifest magic must refuse");
        assert!(matches!(
            error,
            AppendTableError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::APPEND_TABLE_MANIFEST_FORMAT,
                    found: 2,
                    supported: 1,
                }
            )
        ));
    }

    #[test]
    fn effective_publication_watermarks_tracks_max_per_table_and_partition() {
        let rows = vec![
            AppendTableRow {
                table: "events".to_string(),
                partition_key: RelationalKey(vec![RelationalValue::Text("a".to_string())]),
                order_key: RelationalKey(vec![RelationalValue::BigInt(10)]),
                row: RelationalRow::new(vec![RelationalValue::BigInt(10)]),
            },
            AppendTableRow {
                table: "events".to_string(),
                partition_key: RelationalKey(vec![RelationalValue::Text("a".to_string())]),
                order_key: RelationalKey(vec![RelationalValue::BigInt(5)]),
                row: RelationalRow::new(vec![RelationalValue::BigInt(5)]),
            },
            AppendTableRow {
                table: "events".to_string(),
                partition_key: RelationalKey(vec![RelationalValue::Text("a".to_string())]),
                order_key: RelationalKey(vec![RelationalValue::BigInt(20)]),
                row: RelationalRow::new(vec![RelationalValue::BigInt(20)]),
            },
            AppendTableRow {
                table: "events".to_string(),
                partition_key: RelationalKey(vec![RelationalValue::Text("b".to_string())]),
                order_key: RelationalKey(vec![RelationalValue::BigInt(7)]),
                row: RelationalRow::new(vec![RelationalValue::BigInt(7)]),
            },
            AppendTableRow {
                table: "logs".to_string(),
                partition_key: RelationalKey(vec![RelationalValue::Text("a".to_string())]),
                order_key: RelationalKey(vec![RelationalValue::BigInt(3)]),
                row: RelationalRow::new(vec![RelationalValue::BigInt(3)]),
            },
        ];

        let watermarks = effective_publication_watermarks(None, &rows);
        assert_eq!(watermarks.len(), 2);
        assert_eq!(watermarks["events"].len(), 2);
        assert_eq!(
            watermarks["events"][&RelationalKey(vec![RelationalValue::Text("a".to_string())])],
            RelationalKey(vec![RelationalValue::BigInt(20)])
        );
        assert_eq!(
            watermarks["events"][&RelationalKey(vec![RelationalValue::Text("b".to_string())])],
            RelationalKey(vec![RelationalValue::BigInt(7)])
        );
        assert_eq!(
            watermarks["logs"][&RelationalKey(vec![RelationalValue::Text("a".to_string())])],
            RelationalKey(vec![RelationalValue::BigInt(3)])
        );
    }
}
