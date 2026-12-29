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

//! Streaming generation-1 row-page writer for offline physical bulk import.
//!
//! Appends packed immutable row pages sequentially to the page artifact as
//! tables stream in, enforcing root page/key budgets upfront, retaining only
//! compact descriptors in memory, and emitting the root descriptor/key files
//! and manifest once at seal.

use super::{
    durability, manifest, relational_row_page_artifact_file,
    relational_row_page_manifest_generation_file, relational_row_page_root_descriptor_file,
    relational_row_page_root_key_file, root, RelationalRowPageArtifactMetadata,
    RelationalRowPageGenerationArtifacts, RelationalRowPagePhysicalGeneration,
    RelationalRowPagePublicationConfig, RelationalRowPagePublicationError,
    RelationalRowPagePublicationReport, RelationalRowPageRootDescriptor,
    RelationalRowPageRootManifest, RelationalRowPageTableRoot,
};
use crate::durability::replace_file_without_dir_sync;
use crate::file_io::{self as fs, OpenOptions};
use crate::relational::{
    ImmutableRelationalRowPage, RelationalOverflowRootReader, RelationalTableSchema,
};
use hawdb_integrity::{integrity_digest, IntegrityHasher, Sha256Digest, SHA256_BYTES};
use std::collections::BTreeMap;
use std::io::{BufWriter, Write};
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};

const STREAMING_IO_BUFFER_BYTES: usize = 256 * 1024;

pub(crate) struct BulkTableRootInput {
    pub(crate) schema: RelationalTableSchema,
    pub(crate) schema_digest: Sha256Digest,
    pub(crate) column_count: NonZeroU32,
    pub(crate) last_row_id: i64,
    pub(crate) next_page_id: NonZeroU64,
    pub(crate) descriptors: Vec<RelationalRowPageRootDescriptor>,
}

pub(crate) struct StreamingRowPageBulkWriter {
    generation: u64,
    source_commit_epoch: u64,
    config: RelationalRowPagePublicationConfig,
    page_tmp_path: PathBuf,
    page_path: PathBuf,
    descriptor_tmp_path: PathBuf,
    descriptor_path: PathBuf,
    key_tmp_path: PathBuf,
    key_path: PathBuf,
    manifest_tmp_path: PathBuf,
    manifest_path: PathBuf,
    page_writer: Option<root::PageArtifactWriter>,
    written_root_pages: u64,
    written_root_key_bytes: u64,
    published: bool,
}

impl StreamingRowPageBulkWriter {
    pub(crate) fn create(
        directory: &Path,
        generation: u64,
        source_commit_epoch: u64,
        config: RelationalRowPagePublicationConfig,
    ) -> Result<Self, RelationalRowPagePublicationError> {
        if generation == 0 {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-page bulk generation must be non-zero".to_string(),
            ));
        }
        fs::create_dir_all(directory).map_err(durability("create row-page directory"))?;
        let page_path = directory.join(relational_row_page_artifact_file(generation));
        let descriptor_path = directory.join(relational_row_page_root_descriptor_file(generation));
        let key_path = directory.join(relational_row_page_root_key_file(generation));
        let manifest_path =
            directory.join(relational_row_page_manifest_generation_file(generation));
        let page_tmp_path = page_path.with_extension("hawdb.tmp");
        let descriptor_tmp_path = descriptor_path.with_extension("hawdb.tmp");
        let key_tmp_path = key_path.with_extension("hawdb.tmp");
        let manifest_tmp_path = manifest_path.with_extension("hawdb.tmp");

        let page_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&page_tmp_path)
            .map_err(durability("create row-page artifact candidate"))?;
        let page_writer = root::PageArtifactWriter::new(page_file, config.page_limits);

        Ok(Self {
            generation,
            source_commit_epoch,
            config,
            page_tmp_path,
            page_path,
            descriptor_tmp_path,
            descriptor_path,
            key_tmp_path,
            key_path,
            manifest_tmp_path,
            manifest_path,
            page_writer: Some(page_writer),
            written_root_pages: 0,
            written_root_key_bytes: 0,
            published: false,
        })
    }

    pub(crate) fn write_page(
        &mut self,
        page: ImmutableRelationalRowPage,
    ) -> Result<RelationalRowPageRootDescriptor, RelationalRowPagePublicationError> {
        if self.written_root_pages >= self.config.max_root_pages.get() {
            return Err(RelationalRowPagePublicationError::Admission(format!(
                "row-page root exceeds page limit {}",
                self.config.max_root_pages
            )));
        }
        let mut prepared = root::prepare_dirty_page(page, self.config.page_limits)?;
        let next_key_bytes = self
            .written_root_key_bytes
            .checked_add(prepared.descriptor.lower_bound.len() as u64)
            .and_then(|bytes| bytes.checked_add(prepared.descriptor.upper_bound.len() as u64))
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Admission(
                    "row-page root key byte count overflow".to_string(),
                )
            })?;
        if next_key_bytes > self.config.max_root_key_bytes.get() {
            return Err(RelationalRowPagePublicationError::Admission(format!(
                "row-page root keys contain {next_key_bytes} bytes, exceeding limit {}",
                self.config.max_root_key_bytes
            )));
        }
        let page_writer = self.page_writer.as_mut().ok_or_else(|| {
            RelationalRowPagePublicationError::Admission(
                "row-page bulk writer already finished".to_string(),
            )
        })?;
        page_writer.write(&mut prepared)?;
        self.written_root_pages += 1;
        self.written_root_key_bytes = next_key_bytes;
        Ok(prepared.descriptor)
    }

    pub(crate) fn finish(
        mut self,
        tables: BTreeMap<String, BulkTableRootInput>,
        overflow_root: &RelationalOverflowRootReader,
    ) -> Result<RelationalRowPagePublicationReport, RelationalRowPagePublicationError> {
        if tables.len() > self.config.max_tables.get() {
            return Err(RelationalRowPagePublicationError::Admission(format!(
                "row-page root contains {} tables, exceeding limit {}",
                tables.len(),
                self.config.max_tables
            )));
        }
        let page_writer = self.page_writer.take().ok_or_else(|| {
            RelationalRowPagePublicationError::Admission(
                "row-page bulk writer already finished".to_string(),
            )
        })?;
        let (page_artifact, written_pages) = page_writer.finish()?;

        let descriptor_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&self.descriptor_tmp_path)
            .map_err(durability("create row-page descriptor candidate"))?;
        let key_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&self.key_tmp_path)
            .map_err(durability("create row-page key candidate"))?;
        let mut descriptor_writer =
            BufWriter::with_capacity(STREAMING_IO_BUFFER_BYTES, descriptor_file);
        let mut key_writer = BufWriter::with_capacity(STREAMING_IO_BUFFER_BYTES, key_file);
        let mut descriptor_hasher = IntegrityHasher::new();
        let mut key_hasher = IntegrityHasher::new();
        let mut descriptor_count = 0u64;
        let mut key_bytes = 0u64;
        let mut live_pages = 0u64;
        let mut live_bytes = 0u64;
        let mut table_roots = Vec::with_capacity(tables.len());

        for (table_name, input) in tables {
            let first_descriptor = descriptor_count;
            let mut table_row_count = 0u64;
            let mut table_lower: Option<Vec<u8>> = None;
            let mut table_upper: Option<Vec<u8>> = None;
            for descriptor in &input.descriptors {
                if let Some(prev_upper) = table_upper.as_ref()
                    && prev_upper >= &descriptor.lower_bound
                {
                    return Err(RelationalRowPagePublicationError::Admission(format!(
                        "table {table_name} row-page bounds overlap or are unordered"
                    )));
                }
                if descriptor_count >= self.config.max_root_pages.get() {
                    return Err(RelationalRowPagePublicationError::Admission(format!(
                        "row-page root exceeds page limit {}",
                        self.config.max_root_pages
                    )));
                }
                let lower_len = u32::try_from(descriptor.lower_bound.len()).map_err(|_| {
                    RelationalRowPagePublicationError::Admission(
                        "row-page lower bound length exceeds u32".to_string(),
                    )
                })?;
                let upper_len = u32::try_from(descriptor.upper_bound.len()).map_err(|_| {
                    RelationalRowPagePublicationError::Admission(
                        "row-page upper bound length exceeds u32".to_string(),
                    )
                })?;
                let lower_offset = key_bytes;
                let next_key_bytes = key_bytes
                    .checked_add(u64::from(lower_len))
                    .and_then(|bytes| bytes.checked_add(u64::from(upper_len)))
                    .ok_or_else(|| {
                        RelationalRowPagePublicationError::Admission(
                            "row-page root key byte count overflow".to_string(),
                        )
                    })?;
                if next_key_bytes > self.config.max_root_key_bytes.get() {
                    return Err(RelationalRowPagePublicationError::Admission(format!(
                        "row-page root keys contain {next_key_bytes} bytes, exceeding limit {}",
                        self.config.max_root_key_bytes
                    )));
                }
                key_writer
                    .write_all(&descriptor.lower_bound)
                    .map_err(durability("write row-page root key"))?;
                key_hasher.update(&descriptor.lower_bound);
                let upper_offset = lower_offset + u64::from(lower_len);
                key_writer
                    .write_all(&descriptor.upper_bound)
                    .map_err(durability("write row-page root key"))?;
                key_hasher.update(&descriptor.upper_bound);
                key_bytes = next_key_bytes;

                let wire = root::WireDescriptor {
                    logical_page_id: descriptor.logical_page_id.get(),
                    physical_generation: descriptor.physical_generation,
                    physical_offset: descriptor.physical_offset,
                    source_commit_epoch: descriptor.source_commit_epoch,
                    row_count: descriptor.row_count,
                    encoded_len: descriptor.page_integrity.encoded_len,
                    lower_offset,
                    lower_len,
                    upper_offset,
                    upper_len,
                    page_crc32c: descriptor.page_integrity.page_crc32c,
                    page_sha256: descriptor.page_integrity.page_sha256,
                    binding_crc32c: 0,
                    binding_sha256: Sha256Digest::from_bytes([0; SHA256_BYTES]),
                };
                let mut encoded = wire.encode();
                let mut binding_hasher = IntegrityHasher::new();
                binding_hasher.update(&self.generation.to_le_bytes());
                binding_hasher.update(&descriptor_count.to_le_bytes());
                binding_hasher.update(&encoded[..root::ROOT_DESCRIPTOR_BINDING_OFFSET]);
                binding_hasher.update(&descriptor.lower_bound);
                binding_hasher.update(&descriptor.upper_bound);
                let binding = binding_hasher.finish();
                encoded[100..104].copy_from_slice(&binding.crc32c.get().to_le_bytes());
                encoded[104..136].copy_from_slice(binding.sha256.as_bytes());
                descriptor_writer
                    .write_all(&encoded)
                    .map_err(durability("write row-page root descriptor"))?;
                descriptor_hasher.update(&encoded);

                descriptor_count += 1;
                live_pages += 1;
                live_bytes = live_bytes
                    .checked_add(u64::from(descriptor.page_integrity.encoded_len))
                    .ok_or_else(|| {
                        RelationalRowPagePublicationError::Admission(
                            "row-page live bytes overflow".to_string(),
                        )
                    })?;
                table_row_count = table_row_count
                    .checked_add(u64::from(descriptor.row_count))
                    .ok_or_else(|| {
                        RelationalRowPagePublicationError::Admission(
                            "row-page table row count overflow".to_string(),
                        )
                    })?;
                if table_lower.is_none() {
                    table_lower = Some(descriptor.lower_bound.clone());
                }
                table_upper = Some(descriptor.upper_bound.clone());
            }
            let page_count = descriptor_count - first_descriptor;
            table_roots.push(RelationalRowPageTableRoot {
                last_row_id: input.last_row_id,
                table: table_name,
                schema: input.schema,
                schema_digest: input.schema_digest,
                column_count: input.column_count,
                row_count: table_row_count,
                next_page_id: input.next_page_id,
                first_descriptor,
                page_count,
                lower_bound: table_lower.unwrap_or_default(),
                upper_bound: table_upper.unwrap_or_default(),
            });
        }

        descriptor_writer
            .flush()
            .map_err(durability("flush row-page root descriptors"))?;
        descriptor_writer
            .get_ref()
            .sync_all()
            .map_err(durability("sync row-page root descriptors"))?;
        drop(descriptor_writer);

        key_writer
            .flush()
            .map_err(durability("flush row-page root keys"))?;
        key_writer
            .get_ref()
            .sync_all()
            .map_err(durability("sync row-page root keys"))?;
        drop(key_writer);

        let descriptor_len = descriptor_count
            .checked_mul(root::ROOT_DESCRIPTOR_BYTES as u64)
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Admission(
                    "row-page descriptor byte count overflow".to_string(),
                )
            })?;
        let descriptor_digest = descriptor_hasher.finish();
        let key_digest = key_hasher.finish();
        let root_descriptor_artifact = RelationalRowPageArtifactMetadata {
            encoded_len: descriptor_len,
            encoded_crc32c: descriptor_digest.crc32c.get(),
            encoded_sha256: descriptor_digest.sha256,
        };
        let root_key_artifact = RelationalRowPageArtifactMetadata {
            encoded_len: key_bytes,
            encoded_crc32c: key_digest.crc32c.get(),
            encoded_sha256: key_digest.sha256,
        };
        let root_set_digest = manifest::root_set_digest(&table_roots)?;
        let physical_generations = if written_pages > 0 {
            vec![RelationalRowPagePhysicalGeneration {
                generation: self.generation,
                allocated_pages: written_pages,
                allocated_bytes: page_artifact.encoded_len,
                live_pages,
                live_bytes,
            }]
        } else {
            Vec::new()
        };
        let manifest = RelationalRowPageRootManifest {
            generation: self.generation,
            source_commit_epoch: self.source_commit_epoch,
            previous_generation: None,
            target_page_bytes: self.config.target_page_bytes.get() as u64,
            max_page_bytes: self.config.page_limits.max_page_bytes.get() as u64,
            dirty_page_count: written_pages,
            root_page_count: descriptor_count,
            tables: table_roots,
            page_artifact,
            root_descriptor_artifact,
            root_key_artifact,
            root_set_digest,
            overflow_root: Some(overflow_root.manifest().binding()),
            relocated_page_count: 0,
            physical_generations,
        };
        let encoded_manifest = manifest::encode_manifest(&manifest, self.config)?;
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&self.manifest_tmp_path)
                .map_err(durability("create row-page manifest candidate"))?;
            file.write_all(&encoded_manifest)
                .map_err(durability("write row-page manifest candidate"))?;
            file.sync_all()
                .map_err(durability("sync row-page manifest candidate"))?;
        }

        // Staging directory barrier runs once in `PhysicalBulkImportStage::publish_manifest`
        // before `manifest.hawdb` is installed.
        replace_file_without_dir_sync(&self.page_tmp_path, &self.page_path)
            .map_err(|error| RelationalRowPagePublicationError::Durability(error.to_string()))?;
        replace_file_without_dir_sync(&self.descriptor_tmp_path, &self.descriptor_path)
            .map_err(|error| RelationalRowPagePublicationError::Durability(error.to_string()))?;
        replace_file_without_dir_sync(&self.key_tmp_path, &self.key_path)
            .map_err(|error| RelationalRowPagePublicationError::Durability(error.to_string()))?;
        replace_file_without_dir_sync(&self.manifest_tmp_path, &self.manifest_path)
            .map_err(|error| RelationalRowPagePublicationError::Durability(error.to_string()))?;
        self.published = true;

        let manifest_digest = integrity_digest(&encoded_manifest);
        Ok(RelationalRowPagePublicationReport {
            generation: manifest.generation,
            source_commit_epoch: manifest.source_commit_epoch,
            root_pages: manifest.root_page_count,
            dirty_pages_written: written_pages,
            relocated_pages_written: 0,
            reused_pages: 0,
            page_artifact_bytes: manifest.page_artifact.encoded_len,
            root_descriptor_bytes: manifest.root_descriptor_artifact.encoded_len,
            root_key_bytes: manifest.root_key_artifact.encoded_len,
            manifest_bytes: encoded_manifest.len() as u64,
            generation_artifacts: RelationalRowPageGenerationArtifacts {
                generation: manifest.generation,
                source_commit_epoch: manifest.source_commit_epoch,
                root_set_digest: manifest.root_set_digest,
                manifest_artifact: RelationalRowPageArtifactMetadata {
                    encoded_len: encoded_manifest.len() as u64,
                    encoded_crc32c: manifest_digest.crc32c.get(),
                    encoded_sha256: manifest_digest.sha256,
                },
            },
            events: super::CANDIDATE_PUBLICATION_TRACE,
        })
    }
}

impl Drop for StreamingRowPageBulkWriter {
    fn drop(&mut self) {
        if !self.published {
            self.page_writer.take();
            let _ = fs::remove_file(&self.page_tmp_path);
            let _ = fs::remove_file(&self.descriptor_tmp_path);
            let _ = fs::remove_file(&self.key_tmp_path);
            let _ = fs::remove_file(&self.manifest_tmp_path);
        }
    }
}
