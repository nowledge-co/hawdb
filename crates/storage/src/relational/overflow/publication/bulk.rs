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

//! Streaming generation-1 overflow extent writer for offline physical bulk import.
//!
//! Writes unique overflow extents sequentially to disk as rows stream in using a
//! reusable Zstd `FrameEncoder` and scratch buffers, retaining only fixed-size
//! descriptors in memory and emitting the sorted descriptor file and manifest
//! once at seal.

use super::super::envelope::encode_overflow_envelope_into;
use super::super::{RelationalOverflowConfig, RelationalOverflowRef};
use super::{
    durability, manifest, reader, relational_overflow_descriptor_file,
    relational_overflow_extent_file, relational_overflow_manifest_generation_file,
    RelationalOverflowArtifactMetadata, RelationalOverflowExtentDescriptor,
    RelationalOverflowGenerationArtifacts, RelationalOverflowPublicationConfig,
    RelationalOverflowPublicationError, RelationalOverflowPublicationReport,
    RelationalOverflowRootManifest,
};
use crate::compression::FrameEncoder;
use crate::file_io::{File, SourceDirectory};
use crate::native_file_identity::NativeIdentity;
use crate::physical_bulk_import::{
    remove_verified_child_at, with_tmp_extension, PhysicalBulkImportStage,
};
use crate::relational::RelationalScalarType;
use hawdb_integrity::{integrity_digest, IntegrityHasher, Sha256Digest};
use std::collections::BTreeMap;
use std::io::{BufWriter, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const STREAMING_IO_BUFFER_BYTES: usize = 256 * 1024;

pub(crate) struct StreamingOverflowBulkWriter {
    directory: PathBuf,
    stage: Arc<PhysicalBulkImportStage>,
    captured_dir: Arc<SourceDirectory>,
    generation: u64,
    source_commit_epoch: u64,
    config: RelationalOverflowPublicationConfig,
    overflow_config: RelationalOverflowConfig,
    max_extents_effective: u64,
    extent_name: String,
    extent_tmp_name: String,
    extent_tmp_id: Option<NativeIdentity>,
    descriptor_name: String,
    descriptor_tmp_name: String,
    descriptor_tmp_id: Option<NativeIdentity>,
    manifest_name: String,
    manifest_tmp_name: String,
    manifest_tmp_id: Option<NativeIdentity>,
    extent_writer: Option<BufWriter<File>>,
    extent_hasher: IntegrityHasher,
    extent_bytes: u64,
    descriptors: BTreeMap<Sha256Digest, RelationalOverflowExtentDescriptor>,
    encoder: Option<FrameEncoder>,
    compress_scratch: Vec<u8>,
    encoded_scratch: Vec<u8>,
    published: bool,
}

impl StreamingOverflowBulkWriter {
    pub(crate) fn create(
        directory: &Path,
        stage: Arc<PhysicalBulkImportStage>,
        generation: u64,
        source_commit_epoch: u64,
        config: RelationalOverflowPublicationConfig,
        overflow_config: RelationalOverflowConfig,
    ) -> Result<Self, RelationalOverflowPublicationError> {
        if generation == 0 {
            return Err(RelationalOverflowPublicationError::Admission(
                "overflow bulk generation must be non-zero".to_string(),
            ));
        }
        if overflow_config.max_value_bytes > config.max_value_bytes.get() {
            return Err(RelationalOverflowPublicationError::Admission(format!(
                "overflow config max_value_bytes {} exceeds publication limit {}",
                overflow_config.max_value_bytes, config.max_value_bytes
            )));
        }
        let max_by_descriptor_bytes =
            config.max_descriptor_bytes.get() / reader::DESCRIPTOR_BYTES as u64;
        let max_extents_effective = config.max_extents.get().min(max_by_descriptor_bytes);
        let extent_name = relational_overflow_extent_file(generation);
        let descriptor_name = relational_overflow_descriptor_file(generation);
        let manifest_name = relational_overflow_manifest_generation_file(generation);
        let extent_tmp_name = with_tmp_extension(&extent_name);
        let descriptor_tmp_name = with_tmp_extension(&descriptor_name);
        let manifest_tmp_name = with_tmp_extension(&manifest_name);

        let captured_dir = stage.captured_dir_arc();
        let encoder = FrameEncoder::new(overflow_config.compression_level)
            .map_err(durability("initialize overflow zstd encoder"))?;
        let context = captured_dir.operation_context();
        let extent_file = captured_dir
            .create_child_new(&context, &extent_tmp_name)
            .map_err(durability("create overflow extent candidate"))?;
        let extent_tmp_id = extent_file
            .with_native(crate::native_file_identity::of_file)
            .map_err(durability("capture overflow extent candidate identity"))?;

        Ok(Self {
            directory: directory.to_path_buf(),
            stage,
            captured_dir,
            generation,
            source_commit_epoch,
            config,
            overflow_config,
            max_extents_effective,
            extent_name,
            extent_tmp_name,
            extent_tmp_id: Some(extent_tmp_id),
            descriptor_name,
            descriptor_tmp_name,
            descriptor_tmp_id: None,
            manifest_name,
            manifest_tmp_name,
            manifest_tmp_id: None,
            extent_writer: Some(BufWriter::with_capacity(
                STREAMING_IO_BUFFER_BYTES,
                extent_file,
            )),
            extent_hasher: IntegrityHasher::new(),
            extent_bytes: 0,
            descriptors: BTreeMap::new(),
            encoder: Some(encoder),
            compress_scratch: Vec::new(),
            encoded_scratch: Vec::new(),
            published: false,
        })
    }

    pub(crate) fn write_value(
        &mut self,
        scalar_type: RelationalScalarType,
        raw: &[u8],
    ) -> Result<RelationalOverflowRef, RelationalOverflowPublicationError> {
        let encoder = self.encoder.as_mut().ok_or_else(|| {
            RelationalOverflowPublicationError::Admission(
                "overflow bulk encoder already closed".to_string(),
            )
        })?;
        let (reference, envelope_crc32c) = encode_overflow_envelope_into(
            scalar_type,
            raw,
            self.overflow_config,
            encoder,
            &mut self.compress_scratch,
            &mut self.encoded_scratch,
        )
        .map_err(|error| RelationalOverflowPublicationError::Admission(error.to_string()))?;

        if let Some(existing) = self.descriptors.get(&reference.digest) {
            if existing.reference != reference {
                return Err(RelationalOverflowPublicationError::Corrupt(format!(
                    "overflow digest collision for {}",
                    reference.digest
                )));
            }
            return Ok(reference);
        }
        if self.descriptors.len() as u64 >= self.max_extents_effective {
            return Err(RelationalOverflowPublicationError::Admission(format!(
                "overflow extent count exceeds limit {}",
                self.max_extents_effective
            )));
        }
        let encoded_len = u64::try_from(self.encoded_scratch.len()).map_err(|_| {
            RelationalOverflowPublicationError::Admission(
                "overflow envelope length does not fit u64".to_string(),
            )
        })?;
        let next_extent_bytes = self.extent_bytes.checked_add(encoded_len).ok_or_else(|| {
            RelationalOverflowPublicationError::Admission(
                "overflow extent artifact length overflow".to_string(),
            )
        })?;
        let extent_writer = self.extent_writer.as_mut().ok_or_else(|| {
            RelationalOverflowPublicationError::Admission(
                "overflow bulk extent writer already closed".to_string(),
            )
        })?;
        extent_writer
            .write_all(&self.encoded_scratch)
            .map_err(durability("write overflow extent candidate"))?;
        self.extent_hasher.update(&self.encoded_scratch);
        let descriptor = RelationalOverflowExtentDescriptor {
            reference,
            physical_generation: self.generation,
            physical_offset: self.extent_bytes,
            envelope_bytes: encoded_len,
            envelope_crc32c,
        };
        self.extent_bytes = next_extent_bytes;
        self.descriptors.insert(reference.digest, descriptor);
        Ok(reference)
    }

    pub(crate) fn finish(
        mut self,
    ) -> Result<RelationalOverflowPublicationReport, RelationalOverflowPublicationError> {
        if let Some(encoder) = self.encoder.take() {
            encoder
                .close()
                .map_err(durability("close overflow zstd encoder"))?;
        }
        let mut extent_writer = self.extent_writer.take().ok_or_else(|| {
            RelationalOverflowPublicationError::Admission(
                "overflow bulk extent writer already finished".to_string(),
            )
        })?;
        extent_writer
            .flush()
            .map_err(durability("flush overflow extent candidate"))?;
        extent_writer
            .get_ref()
            .sync_all()
            .map_err(durability("sync overflow extent candidate"))?;
        drop(extent_writer);

        let extent_digest = std::mem::take(&mut self.extent_hasher).finish();
        let extent_artifact = RelationalOverflowArtifactMetadata {
            encoded_len: self.extent_bytes,
            encoded_crc32c: extent_digest.crc32c.get(),
            encoded_sha256: extent_digest.sha256,
        };

        let context = self.captured_dir.operation_context();
        let descriptor_file = self
            .captured_dir
            .create_child_new(&context, &self.descriptor_tmp_name)
            .map_err(durability("create overflow descriptor candidate"))?;
        self.descriptor_tmp_id = Some(
            descriptor_file
                .with_native(crate::native_file_identity::of_file)
                .map_err(durability("capture overflow descriptor candidate identity"))?,
        );
        let mut descriptor_writer =
            BufWriter::with_capacity(STREAMING_IO_BUFFER_BYTES, descriptor_file);
        let mut descriptor_hasher = IntegrityHasher::new();
        let mut root_hasher = IntegrityHasher::new();
        let mut ordinal = 0u64;
        for descriptor in self.descriptors.values() {
            let encoded =
                reader::encode_descriptor(*descriptor, self.generation, ordinal, self.config)?;
            descriptor_writer
                .write_all(&encoded)
                .map_err(durability("write overflow descriptor candidate"))?;
            descriptor_hasher.update(&encoded);
            root_hasher.update(&encoded[..88]);
            ordinal = ordinal.checked_add(1).ok_or_else(|| {
                RelationalOverflowPublicationError::Admission(
                    "overflow descriptor count overflow".to_string(),
                )
            })?;
        }
        descriptor_writer
            .flush()
            .map_err(durability("flush overflow descriptor candidate"))?;
        descriptor_writer
            .get_ref()
            .sync_all()
            .map_err(durability("sync overflow descriptor candidate"))?;
        drop(descriptor_writer);

        let descriptor_bytes = ordinal
            .checked_mul(reader::DESCRIPTOR_BYTES as u64)
            .ok_or_else(|| {
                RelationalOverflowPublicationError::Admission(
                    "overflow descriptor artifact length overflow".to_string(),
                )
            })?;
        let descriptor_digest = descriptor_hasher.finish();
        let descriptor_artifact = RelationalOverflowArtifactMetadata {
            encoded_len: descriptor_bytes,
            encoded_crc32c: descriptor_digest.crc32c.get(),
            encoded_sha256: descriptor_digest.sha256,
        };
        let root_set_digest = root_hasher.finish().sha256;

        let manifest = RelationalOverflowRootManifest {
            generation: self.generation,
            source_commit_epoch: self.source_commit_epoch,
            previous_generation: None,
            extent_count: ordinal,
            new_extent_count: ordinal,
            extent_artifact,
            descriptor_artifact,
            root_set_digest,
        };
        // Bulk import streams the full initial database into generation 1, so
        // admit its actual extent bytes when encoding the generation manifest.
        let mut encode_config = self.config;
        if let Some(bytes) = NonZeroU64::new(self.extent_bytes)
            && bytes > encode_config.max_new_extent_bytes
        {
            encode_config.max_new_extent_bytes = bytes;
        }
        let encoded_manifest = manifest::encode_manifest(&manifest, encode_config)?;
        {
            let context = self.captured_dir.operation_context();
            let mut file = self
                .captured_dir
                .create_child_new(&context, &self.manifest_tmp_name)
                .map_err(durability("create overflow manifest candidate"))?;
            self.manifest_tmp_id = Some(
                file.with_native(crate::native_file_identity::of_file)
                    .map_err(durability("capture overflow manifest candidate identity"))?,
            );
            file.write_all(&encoded_manifest)
                .map_err(durability("write overflow manifest candidate"))?;
            file.sync_all()
                .map_err(durability("sync overflow manifest candidate"))?;
        }
        // Staging directory barrier runs once in `PhysicalBulkImportStage::publish_manifest`
        // before `manifest.hawdb` is installed. Each candidate's original creation
        // identity is verified before moving and transferred directly to stage custody.
        let extent_id = self.extent_tmp_id.ok_or_else(|| {
            RelationalOverflowPublicationError::Durability(
                "overflow extent candidate identity missing".to_string(),
            )
        })?;
        self.stage
            .publish_verified_candidate(&self.extent_tmp_name, extent_id, &self.extent_name, false)
            .map_err(|error| RelationalOverflowPublicationError::Durability(error.to_string()))?;
        self.extent_tmp_id = None;

        let descriptor_id = self.descriptor_tmp_id.ok_or_else(|| {
            RelationalOverflowPublicationError::Durability(
                "overflow descriptor candidate identity missing".to_string(),
            )
        })?;
        self.stage
            .publish_verified_candidate(
                &self.descriptor_tmp_name,
                descriptor_id,
                &self.descriptor_name,
                false,
            )
            .map_err(|error| RelationalOverflowPublicationError::Durability(error.to_string()))?;
        self.descriptor_tmp_id = None;

        let manifest_id = self.manifest_tmp_id.ok_or_else(|| {
            RelationalOverflowPublicationError::Durability(
                "overflow manifest candidate identity missing".to_string(),
            )
        })?;
        self.stage
            .publish_verified_candidate(
                &self.manifest_tmp_name,
                manifest_id,
                &self.manifest_name,
                false,
            )
            .map_err(|error| RelationalOverflowPublicationError::Durability(error.to_string()))?;
        self.manifest_tmp_id = None;
        self.published = true;

        let manifest_digest = integrity_digest(&encoded_manifest);
        Ok(RelationalOverflowPublicationReport {
            generation: self.generation,
            source_commit_epoch: self.source_commit_epoch,
            extent_count: manifest.extent_count,
            new_extent_count: manifest.new_extent_count,
            reused_extent_count: 0,
            extent_artifact_bytes: manifest.extent_artifact.encoded_len,
            descriptor_artifact_bytes: manifest.descriptor_artifact.encoded_len,
            manifest_bytes: encoded_manifest.len() as u64,
            generation_artifacts: RelationalOverflowGenerationArtifacts {
                generation: manifest.generation,
                source_commit_epoch: manifest.source_commit_epoch,
                root_set_digest: manifest.root_set_digest,
                manifest_artifact: RelationalOverflowArtifactMetadata {
                    encoded_len: encoded_manifest.len() as u64,
                    encoded_crc32c: manifest_digest.crc32c.get(),
                    encoded_sha256: manifest_digest.sha256,
                },
            },
            events: super::CANDIDATE_PUBLICATION_TRACE,
        })
    }
}

impl Drop for StreamingOverflowBulkWriter {
    fn drop(&mut self) {
        if !self.published {
            self.extent_writer.take();
            self.encoder.take();
            if let Some(id) = self.extent_tmp_id.take() {
                let _ = remove_verified_child_at(
                    &self.captured_dir,
                    &self.directory,
                    &self.extent_tmp_name,
                    id,
                );
            }
            if let Some(id) = self.descriptor_tmp_id.take() {
                let _ = remove_verified_child_at(
                    &self.captured_dir,
                    &self.directory,
                    &self.descriptor_tmp_name,
                    id,
                );
            }
            if let Some(id) = self.manifest_tmp_id.take() {
                let _ = remove_verified_child_at(
                    &self.captured_dir,
                    &self.directory,
                    &self.manifest_tmp_name,
                    id,
                );
            }
        }
    }
}
