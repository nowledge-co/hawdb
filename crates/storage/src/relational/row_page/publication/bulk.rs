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
//! compact descriptors in memory, and emitting the chunked directory
//! and manifest once at seal.

use super::{
    durability, manifest, relational_row_page_artifact_file, relational_row_page_dir_blocks_file,
    relational_row_page_manifest_generation_file, root, RelationalRowPageArtifactMetadata,
    RelationalRowPageDirGeneration, RelationalRowPageGenerationArtifacts,
    RelationalRowPagePhysicalGeneration, RelationalRowPagePublicationConfig,
    RelationalRowPagePublicationError, RelationalRowPagePublicationReport,
    RelationalRowPageRootDescriptor, RelationalRowPageRootManifest, RelationalRowPageTableRoot,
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
use std::collections::BTreeMap;
use std::io::Write;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::sync::Arc;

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
    dir_name: String,
    dir_tmp_name: String,
    dir_tmp_id: Option<NativeIdentity>,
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
        let dir_name = relational_row_page_dir_blocks_file(generation);
        let manifest_name = relational_row_page_manifest_generation_file(generation);
        let page_tmp_name = with_tmp_extension(&page_name);
        let dir_tmp_name = with_tmp_extension(&dir_name);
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
            dir_name,
            dir_tmp_name,
            dir_tmp_id: None,
            manifest_name,
            manifest_tmp_name,
            manifest_tmp_id: None,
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

        let context = self.captured_dir.operation_context();
        let mut dir_writer = if written_pages == 0 {
            None
        } else {
            let file = self
                .captured_dir
                .create_child_new(&context, &self.dir_tmp_name)
                .map_err(durability("create row-page directory candidate"))?;
            self.dir_tmp_id = Some(
                file.with_native(crate::native_file_identity::of_file)
                    .map_err(durability("capture row-page directory candidate identity"))?,
            );
            Some(root::dir_tree::DirBlockWriter::new(
                file,
                self.generation,
                None,
            ))
        };
        let mut table_roots = Vec::with_capacity(tables.len());
        let mut page_count = 0u64;
        for (table, input) in tables {
            let count = input.descriptors.len() as u64;
            page_count = page_count.checked_add(count).ok_or_else(|| {
                RelationalRowPagePublicationError::Admission("row-page count overflow".to_string())
            })?;
            let tree = if input.descriptors.is_empty() {
                None
            } else {
                dir_writer
                    .as_mut()
                    .ok_or_else(|| {
                        RelationalRowPagePublicationError::Corrupt(
                            "bulk row-page descriptors without a page artifact".to_string(),
                        )
                    })?
                    .write_bulk_table(&input.descriptors)?
            };
            let (dir_root, lower_bound, upper_bound, row_count) = match tree {
                Some((root, lower, upper, _, rows)) => (Some(root), lower, upper, rows),
                None => (None, Vec::new(), Vec::new(), 0),
            };
            table_roots.push(RelationalRowPageTableRoot {
                last_row_id: input.last_row_id,
                table,
                schema: input.schema,
                schema_digest: input.schema_digest,
                column_count: input.column_count,
                row_count,
                next_page_id: input.next_page_id,
                first_descriptor: 0,
                page_count: count,
                lower_bound,
                upper_bound,
                dir_root,
            });
        }
        if page_count != written_pages {
            return Err(RelationalRowPagePublicationError::Corrupt(
                "bulk row-page directory lost its allocation accounting".to_string(),
            ));
        }
        let root_descriptor_artifact = match dir_writer {
            Some(writer) => writer.finish()?,
            None => root::dir_tree::empty_artifact_metadata(),
        };
        let root_set_digest = manifest::chunked_root_set_digest(&table_roots)?;
        let dir_generations = if written_pages > 0 {
            vec![RelationalRowPageDirGeneration {
                generation: self.generation,
                allocated_bytes: root_descriptor_artifact.encoded_len,
            }]
        } else {
            Vec::new()
        };
        let physical_generations = if written_pages > 0 {
            vec![RelationalRowPagePhysicalGeneration {
                generation: self.generation,
                allocated_pages: written_pages,
                allocated_bytes: page_artifact.encoded_len,
                live_pages: written_pages,
                live_bytes: page_artifact.encoded_len,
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
            root_page_count: page_count,
            tables: table_roots,
            page_artifact,
            root_descriptor_artifact,
            root_key_artifact: root::dir_tree::empty_artifact_metadata(),
            root_set_digest,
            overflow_root: Some(overflow_root.manifest().binding()),
            relocated_page_count: 0,
            physical_generations,
            dir_generations,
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

        if let Some(id) = self.dir_tmp_id {
            self.stage
                .publish_verified_candidate(&self.dir_tmp_name, id, &self.dir_name, false)
                .map_err(|error| {
                    RelationalRowPagePublicationError::Durability(error.to_string())
                })?;
            self.dir_tmp_id = None;
        }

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
            if let Some(id) = self.dir_tmp_id.take() {
                let _ = remove_verified_child_at(
                    &self.captured_dir,
                    &self.directory,
                    &self.dir_tmp_name,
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
