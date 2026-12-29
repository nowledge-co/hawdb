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
//! Writes unique overflow extents sequentially to disk as rows stream in,
//! retaining only fixed-size descriptors in memory (never overflow payloads)
//! and emitting the sorted descriptor file and manifest once at seal.

use super::super::{encode_overflow_envelope, RelationalOverflowConfig, RelationalOverflowRef};
use super::{
    durability, manifest, reader, relational_overflow_descriptor_file,
    relational_overflow_extent_file, relational_overflow_manifest_generation_file,
    RelationalOverflowArtifactMetadata, RelationalOverflowExtentDescriptor,
    RelationalOverflowGenerationArtifacts, RelationalOverflowPublicationConfig,
    RelationalOverflowPublicationError, RelationalOverflowPublicationReport,
    RelationalOverflowRootManifest,
};
use crate::durability::durable_replace_file;
use crate::file_io::{self as fs, File, OpenOptions};
use crate::relational::RelationalScalarType;
use hawdb_integrity::{integrity_digest, IntegrityHasher, Sha256Digest};
use std::collections::BTreeMap;
use std::io::{BufWriter, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

const STREAMING_IO_BUFFER_BYTES: usize = 256 * 1024;

pub(crate) struct StreamingOverflowBulkWriter {
    directory: PathBuf,
    generation: u64,
    source_commit_epoch: u64,
    config: RelationalOverflowPublicationConfig,
    overflow_config: RelationalOverflowConfig,
    extent_tmp_path: PathBuf,
    extent_path: PathBuf,
    descriptor_tmp_path: PathBuf,
    descriptor_path: PathBuf,
    manifest_tmp_path: PathBuf,
    manifest_path: PathBuf,
    extent_writer: BufWriter<File>,
    extent_hasher: IntegrityHasher,
    extent_bytes: u64,
    descriptors: BTreeMap<Sha256Digest, RelationalOverflowExtentDescriptor>,
}

impl StreamingOverflowBulkWriter {
    pub(crate) fn create(
        directory: &Path,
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
        fs::create_dir_all(directory).map_err(durability("create overflow directory"))?;
        let extent_path = directory.join(relational_overflow_extent_file(generation));
        let descriptor_path = directory.join(relational_overflow_descriptor_file(generation));
        let manifest_path =
            directory.join(relational_overflow_manifest_generation_file(generation));
        let extent_tmp_path = extent_path.with_extension("hawdb.tmp");
        let descriptor_tmp_path = descriptor_path.with_extension("hawdb.tmp");
        let manifest_tmp_path = manifest_path.with_extension("hawdb.tmp");

        let extent_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&extent_tmp_path)
            .map_err(durability("create overflow extent candidate"))?;

        Ok(Self {
            directory: directory.to_path_buf(),
            generation,
            source_commit_epoch,
            config,
            overflow_config,
            extent_tmp_path,
            extent_path,
            descriptor_tmp_path,
            descriptor_path,
            manifest_tmp_path,
            manifest_path,
            extent_writer: BufWriter::with_capacity(STREAMING_IO_BUFFER_BYTES, extent_file),
            extent_hasher: IntegrityHasher::new(),
            extent_bytes: 0,
            descriptors: BTreeMap::new(),
        })
    }

    pub(crate) fn write_value(
        &mut self,
        scalar_type: RelationalScalarType,
        raw: &[u8],
    ) -> Result<RelationalOverflowRef, RelationalOverflowPublicationError> {
        let encoded = encode_overflow_envelope(scalar_type, raw, self.overflow_config)
            .map_err(|error| RelationalOverflowPublicationError::Admission(error.to_string()))?;
        let reference = encoded.reference;
        if let Some(existing) = self.descriptors.get(&reference.digest) {
            if existing.reference != reference {
                return Err(RelationalOverflowPublicationError::Corrupt(format!(
                    "overflow digest collision for {}",
                    reference.digest
                )));
            }
            return Ok(reference);
        }
        if self.descriptors.len() as u64 >= self.config.max_extents.get() {
            return Err(RelationalOverflowPublicationError::Admission(format!(
                "overflow extent count exceeds limit {}",
                self.config.max_extents
            )));
        }
        let encoded_len = u64::try_from(encoded.bytes.len()).map_err(|_| {
            RelationalOverflowPublicationError::Admission(
                "overflow envelope length does not fit u64".to_string(),
            )
        })?;
        let next_extent_bytes = self.extent_bytes.checked_add(encoded_len).ok_or_else(|| {
            RelationalOverflowPublicationError::Admission(
                "overflow extent artifact length overflow".to_string(),
            )
        })?;
        self.extent_writer
            .write_all(&encoded.bytes)
            .map_err(durability("write overflow extent candidate"))?;
        self.extent_hasher.update(&encoded.bytes);
        let envelope_digest = integrity_digest(&encoded.bytes);
        let descriptor = RelationalOverflowExtentDescriptor {
            reference,
            physical_generation: self.generation,
            physical_offset: self.extent_bytes,
            envelope_bytes: encoded_len,
            envelope_crc32c: envelope_digest.crc32c.get(),
        };
        self.extent_bytes = next_extent_bytes;
        self.descriptors.insert(reference.digest, descriptor);
        Ok(reference)
    }

    pub(crate) fn finish(
        mut self,
    ) -> Result<RelationalOverflowPublicationReport, RelationalOverflowPublicationError> {
        self.extent_writer
            .flush()
            .map_err(durability("flush overflow extent candidate"))?;
        self.extent_writer
            .get_ref()
            .sync_all()
            .map_err(durability("sync overflow extent candidate"))?;
        drop(self.extent_writer);

        let extent_digest = self.extent_hasher.finish();
        let extent_artifact = RelationalOverflowArtifactMetadata {
            encoded_len: self.extent_bytes,
            encoded_crc32c: extent_digest.crc32c.get(),
            encoded_sha256: extent_digest.sha256,
        };

        let descriptor_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&self.descriptor_tmp_path)
            .map_err(durability("create overflow descriptor candidate"))?;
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
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&self.manifest_tmp_path)
                .map_err(durability("create overflow manifest candidate"))?;
            file.write_all(&encoded_manifest)
                .map_err(durability("write overflow manifest candidate"))?;
            file.sync_all()
                .map_err(durability("sync overflow manifest candidate"))?;
        }
        durable_replace_file(&self.extent_tmp_path, &self.extent_path)
            .map_err(|error| RelationalOverflowPublicationError::Durability(error.to_string()))?;
        durable_replace_file(&self.descriptor_tmp_path, &self.descriptor_path)
            .map_err(|error| RelationalOverflowPublicationError::Durability(error.to_string()))?;
        durable_replace_file(&self.manifest_tmp_path, &self.manifest_path)
            .map_err(|error| RelationalOverflowPublicationError::Durability(error.to_string()))?;

        let manifest_digest = integrity_digest(&encoded_manifest);
        let _ = &self.directory;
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
