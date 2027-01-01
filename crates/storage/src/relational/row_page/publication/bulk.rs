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
    durability, manifest, relational_row_page_artifact_file, relational_row_page_dir_blocks_file,
    relational_row_page_manifest_generation_file, root, RelationalRowPageArtifactMetadata,
    RelationalRowPageGenerationArtifacts, RelationalRowPagePhysicalGeneration,
    RelationalRowPagePublicationConfig, RelationalRowPagePublicationError,
    RelationalRowPagePublicationReport, RelationalRowPageRootDescriptor,
    RelationalRowPageRootManifest,
};
#[cfg(any(test, feature = "test-support"))]
use super::{
    relational_row_page_root_descriptor_file, relational_row_page_root_key_file,
    RelationalRowPageTableRoot,
};
use crate::file_io::SourceDirectory;
use crate::native_file_identity::NativeIdentity;
use crate::physical_bulk_import::{
    remove_verified_child_at, with_tmp_extension, PhysicalBulkImportStage,
};
use crate::relational::{
    ImmutableRelationalRowPage, RelationalOverflowRootReader, RelationalTableSchema,
};
use hawdb_integrity::{integrity_digest, Sha256Digest};
#[cfg(any(test, feature = "test-support"))]
use hawdb_integrity::{IntegrityHasher, SHA256_BYTES};
use std::collections::BTreeMap;
#[cfg(any(test, feature = "test-support"))]
use std::io::BufWriter;
use std::io::Write;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(any(test, feature = "test-support"))]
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
    directory: PathBuf,
    stage: Arc<PhysicalBulkImportStage>,
    captured_dir: Arc<SourceDirectory>,
    generation: u64,
    source_commit_epoch: u64,
    config: RelationalRowPagePublicationConfig,
    page_name: String,
    page_tmp_name: String,
    page_tmp_id: Option<NativeIdentity>,
    dir_blocks_name: String,
    dir_blocks_tmp_name: String,
    dir_blocks_tmp_id: Option<NativeIdentity>,
    #[cfg(any(test, feature = "test-support"))]
    legacy_flat_row_directory: bool,
    #[cfg(any(test, feature = "test-support"))]
    descriptor_name: String,
    #[cfg(any(test, feature = "test-support"))]
    descriptor_tmp_name: String,
    #[cfg(any(test, feature = "test-support"))]
    descriptor_tmp_id: Option<NativeIdentity>,
    #[cfg(any(test, feature = "test-support"))]
    key_name: String,
    #[cfg(any(test, feature = "test-support"))]
    key_tmp_name: String,
    #[cfg(any(test, feature = "test-support"))]
    key_tmp_id: Option<NativeIdentity>,
    manifest_name: String,
    manifest_tmp_name: String,
    manifest_tmp_id: Option<NativeIdentity>,
    page_writer: Option<root::PageArtifactWriter>,
    written_root_pages: u64,
    written_root_key_bytes: u64,
    published: bool,
}

impl StreamingRowPageBulkWriter {
    pub(crate) fn create(
        directory: &Path,
        stage: Arc<PhysicalBulkImportStage>,
        generation: u64,
        source_commit_epoch: u64,
        config: RelationalRowPagePublicationConfig,
    ) -> Result<Self, RelationalRowPagePublicationError> {
        if generation == 0 {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-page bulk generation must be non-zero".to_string(),
            ));
        }
        let page_name = relational_row_page_artifact_file(generation);
        let dir_blocks_name = relational_row_page_dir_blocks_file(generation);
        #[cfg(any(test, feature = "test-support"))]
        let descriptor_name = relational_row_page_root_descriptor_file(generation);
        #[cfg(any(test, feature = "test-support"))]
        let key_name = relational_row_page_root_key_file(generation);
        let manifest_name = relational_row_page_manifest_generation_file(generation);
        let page_tmp_name = with_tmp_extension(&page_name);
        let dir_blocks_tmp_name = with_tmp_extension(&dir_blocks_name);
        #[cfg(any(test, feature = "test-support"))]
        let descriptor_tmp_name = with_tmp_extension(&descriptor_name);
        #[cfg(any(test, feature = "test-support"))]
        let key_tmp_name = with_tmp_extension(&key_name);
        let manifest_tmp_name = with_tmp_extension(&manifest_name);

        let captured_dir = stage.captured_dir_arc();
        let context = captured_dir.operation_context();
        let page_file = captured_dir
            .create_child_new(&context, &page_tmp_name)
            .map_err(durability("create row-page artifact candidate"))?;
        let page_tmp_id = page_file
            .with_native(crate::native_file_identity::of_file)
            .map_err(durability("capture row-page artifact candidate identity"))?;
        let page_writer = root::PageArtifactWriter::new(page_file, config.page_limits);

        Ok(Self {
            directory: directory.to_path_buf(),
            stage,
            captured_dir,
            generation,
            source_commit_epoch,
            config,
            page_name,
            page_tmp_name,
            page_tmp_id: Some(page_tmp_id),
            dir_blocks_name,
            dir_blocks_tmp_name,
            dir_blocks_tmp_id: None,
            #[cfg(any(test, feature = "test-support"))]
            legacy_flat_row_directory: false,
            #[cfg(any(test, feature = "test-support"))]
            descriptor_name,
            #[cfg(any(test, feature = "test-support"))]
            descriptor_tmp_name,
            #[cfg(any(test, feature = "test-support"))]
            descriptor_tmp_id: None,
            #[cfg(any(test, feature = "test-support"))]
            key_name,
            #[cfg(any(test, feature = "test-support"))]
            key_tmp_name,
            #[cfg(any(test, feature = "test-support"))]
            key_tmp_id: None,
            manifest_name,
            manifest_tmp_name,
            manifest_tmp_id: None,
            page_writer: Some(page_writer),
            written_root_pages: 0,
            written_root_key_bytes: 0,
            published: false,
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn set_legacy_flat_row_directory(&mut self, enabled: bool) {
        self.legacy_flat_row_directory = enabled;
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

        #[cfg(any(test, feature = "test-support"))]
        if self.legacy_flat_row_directory {
            return self.finish_legacy_flat(tables, overflow_root, page_artifact, written_pages);
        }

        let context = self.captured_dir.operation_context();
        let dir_file = self
            .captured_dir
            .create_child_new(&context, &self.dir_blocks_tmp_name)
            .map_err(durability("create row-page directory blocks candidate"))?;
        self.dir_blocks_tmp_id = Some(
            dir_file
                .with_native(crate::native_file_identity::of_file)
                .map_err(durability(
                    "capture row-page directory blocks candidate identity",
                ))?,
        );
        let chunked = root::dir_tree::write_chunked_bulk_root(
            dir_file,
            self.generation,
            self.config,
            tables,
        )?;
        let has_dir_file = chunked.dir_artifact.encoded_len > 0;
        let root_set_digest = manifest::chunked_root_set_digest(&chunked.tables)?;
        let physical_generations = if written_pages > 0 {
            vec![RelationalRowPagePhysicalGeneration {
                generation: self.generation,
                allocated_pages: written_pages,
                allocated_bytes: page_artifact.encoded_len,
                live_pages: chunked.live_pages,
                live_bytes: chunked.live_bytes,
            }]
        } else {
            Vec::new()
        };
        let manifest = RelationalRowPageRootManifest {
            format_version: root::dir_tree::CHUNKED_DIR_FORMAT_VERSION,
            generation: self.generation,
            source_commit_epoch: self.source_commit_epoch,
            previous_generation: None,
            target_page_bytes: self
                .config
                .target_page_bytes
                .get()
                .min(self.config.page_limits.max_page_bytes.get())
                as u64,
            max_page_bytes: self.config.page_limits.max_page_bytes.get() as u64,
            dirty_page_count: written_pages,
            root_page_count: chunked.root_page_count,
            tables: chunked.tables,
            page_artifact,
            root_descriptor_artifact: chunked.dir_artifact,
            root_key_artifact: root::dir_tree::empty_artifact_metadata(),
            root_set_digest,
            overflow_root: Some(overflow_root.manifest().binding()),
            relocated_page_count: 0,
            physical_generations,
            dir_generations: chunked.dir_generations,
        };
        let encoded_manifest = manifest::encode_manifest(&manifest, self.config)?;
        {
            let context = self.captured_dir.operation_context();
            let mut file = self
                .captured_dir
                .create_child_new(&context, &self.manifest_tmp_name)
                .map_err(durability("create row-page manifest candidate"))?;
            self.manifest_tmp_id = Some(
                file.with_native(crate::native_file_identity::of_file)
                    .map_err(durability("capture row-page manifest candidate identity"))?,
            );
            file.write_all(&encoded_manifest)
                .map_err(durability("write row-page manifest candidate"))?;
            file.sync_all()
                .map_err(durability("sync row-page manifest candidate"))?;
        }

        // Staging directory barrier runs once in `PhysicalBulkImportStage::publish_manifest`
        // before `manifest.hawdb` is installed. Each candidate's original creation
        // identity is verified before moving and transferred directly to stage custody.
        let page_id = self.page_tmp_id.ok_or_else(|| {
            RelationalRowPagePublicationError::Durability(
                "row-page artifact candidate identity missing".to_string(),
            )
        })?;
        self.stage
            .publish_verified_candidate(&self.page_tmp_name, page_id, &self.page_name, false)
            .map_err(|error| RelationalRowPagePublicationError::Durability(error.to_string()))?;
        self.page_tmp_id = None;

        let dir_blocks_id = self.dir_blocks_tmp_id.ok_or_else(|| {
            RelationalRowPagePublicationError::Durability(
                "row-page directory blocks candidate identity missing".to_string(),
            )
        })?;
        if has_dir_file {
            self.stage
                .publish_verified_candidate(
                    &self.dir_blocks_tmp_name,
                    dir_blocks_id,
                    &self.dir_blocks_name,
                    false,
                )
                .map_err(|error| {
                    RelationalRowPagePublicationError::Durability(error.to_string())
                })?;
        } else {
            let _ = remove_verified_child_at(
                &self.captured_dir,
                &self.directory,
                &self.dir_blocks_tmp_name,
                dir_blocks_id,
            );
        }
        self.dir_blocks_tmp_id = None;

        let manifest_id = self.manifest_tmp_id.ok_or_else(|| {
            RelationalRowPagePublicationError::Durability(
                "row-page manifest candidate identity missing".to_string(),
            )
        })?;
        self.stage
            .publish_verified_candidate(
                &self.manifest_tmp_name,
                manifest_id,
                &self.manifest_name,
                false,
            )
            .map_err(|error| RelationalRowPagePublicationError::Durability(error.to_string()))?;
        self.manifest_tmp_id = None;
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

    #[cfg(any(test, feature = "test-support"))]
    fn finish_legacy_flat(
        mut self,
        tables: BTreeMap<String, BulkTableRootInput>,
        overflow_root: &RelationalOverflowRootReader,
        page_artifact: RelationalRowPageArtifactMetadata,
        written_pages: u64,
    ) -> Result<RelationalRowPagePublicationReport, RelationalRowPagePublicationError> {
        let context = self.captured_dir.operation_context();
        let descriptor_file = self
            .captured_dir
            .create_child_new(&context, &self.descriptor_tmp_name)
            .map_err(durability("create row-page descriptor candidate"))?;
        self.descriptor_tmp_id = Some(
            descriptor_file
                .with_native(crate::native_file_identity::of_file)
                .map_err(durability("capture row-page descriptor candidate identity"))?,
        );
        let key_file = self
            .captured_dir
            .create_child_new(&context, &self.key_tmp_name)
            .map_err(durability("create row-page key candidate"))?;
        self.key_tmp_id = Some(
            key_file
                .with_native(crate::native_file_identity::of_file)
                .map_err(durability("capture row-page key candidate identity"))?,
        );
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
                dir_root: None,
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
            format_version: manifest::flat_format_version_for_tables(&table_roots),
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
            dir_generations: Vec::new(),
        };
        let encoded_manifest = manifest::encode_manifest(&manifest, self.config)?;
        {
            let context = self.captured_dir.operation_context();
            let mut file = self
                .captured_dir
                .create_child_new(&context, &self.manifest_tmp_name)
                .map_err(durability("create row-page manifest candidate"))?;
            self.manifest_tmp_id = Some(
                file.with_native(crate::native_file_identity::of_file)
                    .map_err(durability("capture row-page manifest candidate identity"))?,
            );
            file.write_all(&encoded_manifest)
                .map_err(durability("write row-page manifest candidate"))?;
            file.sync_all()
                .map_err(durability("sync row-page manifest candidate"))?;
        }

        // Staging directory barrier runs once in `PhysicalBulkImportStage::publish_manifest`
        // before `manifest.hawdb` is installed. Each candidate's original creation
        // identity is verified before moving and transferred directly to stage custody.
        let page_id = self.page_tmp_id.ok_or_else(|| {
            RelationalRowPagePublicationError::Durability(
                "row-page artifact candidate identity missing".to_string(),
            )
        })?;
        self.stage
            .publish_verified_candidate(&self.page_tmp_name, page_id, &self.page_name, false)
            .map_err(|error| RelationalRowPagePublicationError::Durability(error.to_string()))?;
        self.page_tmp_id = None;

        let descriptor_id = self.descriptor_tmp_id.ok_or_else(|| {
            RelationalRowPagePublicationError::Durability(
                "row-page descriptor candidate identity missing".to_string(),
            )
        })?;
        self.stage
            .publish_verified_candidate(
                &self.descriptor_tmp_name,
                descriptor_id,
                &self.descriptor_name,
                false,
            )
            .map_err(|error| RelationalRowPagePublicationError::Durability(error.to_string()))?;
        self.descriptor_tmp_id = None;

        let key_id = self.key_tmp_id.ok_or_else(|| {
            RelationalRowPagePublicationError::Durability(
                "row-page key candidate identity missing".to_string(),
            )
        })?;
        self.stage
            .publish_verified_candidate(&self.key_tmp_name, key_id, &self.key_name, false)
            .map_err(|error| RelationalRowPagePublicationError::Durability(error.to_string()))?;
        self.key_tmp_id = None;

        let manifest_id = self.manifest_tmp_id.ok_or_else(|| {
            RelationalRowPagePublicationError::Durability(
                "row-page manifest candidate identity missing".to_string(),
            )
        })?;
        self.stage
            .publish_verified_candidate(
                &self.manifest_tmp_name,
                manifest_id,
                &self.manifest_name,
                false,
            )
            .map_err(|error| RelationalRowPagePublicationError::Durability(error.to_string()))?;
        self.manifest_tmp_id = None;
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
            if let Some(id) = self.page_tmp_id.take() {
                let _ = remove_verified_child_at(
                    &self.captured_dir,
                    &self.directory,
                    &self.page_tmp_name,
                    id,
                );
            }
            if let Some(id) = self.dir_blocks_tmp_id.take() {
                let _ = remove_verified_child_at(
                    &self.captured_dir,
                    &self.directory,
                    &self.dir_blocks_tmp_name,
                    id,
                );
            }
            #[cfg(any(test, feature = "test-support"))]
            if let Some(id) = self.descriptor_tmp_id.take() {
                let _ = remove_verified_child_at(
                    &self.captured_dir,
                    &self.directory,
                    &self.descriptor_tmp_name,
                    id,
                );
            }
            #[cfg(any(test, feature = "test-support"))]
            if let Some(id) = self.key_tmp_id.take() {
                let _ = remove_verified_child_at(
                    &self.captured_dir,
                    &self.directory,
                    &self.key_tmp_name,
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
