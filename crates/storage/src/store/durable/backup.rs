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

//! Checkpoint-bound backup closure and destination publication.

use super::DurableStore;
use crate::checkpoint_closure::{
    digest_closure_artifact, CheckpointArtifactFamily, CheckpointArtifactInput,
    CheckpointClosurePlan,
};
use crate::durable_manifest::DurableManifest;
use crate::error::{HawDBError, Result};
use crate::file_io as fs;
use crate::immutable_object::BlockWork;
use crate::immutable_object::ObjectKind;
use crate::store::immutable_root::checkpoint_artifact_relative_path;
use crate::store::{
    canonical_adjacency_artifact_generation_file, canonical_artifact_generation_file,
    canonical_manifest_generation_file, checkpoint_generation_file, copy_backup_file,
    property_projection_artifact_generation_file, property_projection_manifest_generation_file,
    property_spill_artifact_generation_file, property_spill_manifest_generation_file,
    relational_checkpoint_generation_file, sync_parent_dir, validate_backup_files,
    wal_generation_file, BackupManifest, BACKUP_MANIFEST_FILE, MANIFEST_FILE,
    STABLE_ID_MAPPING_FILE,
};
use hawdb_storage::backup::{backup_entry_path, logical_backup_name};
use hawdb_storage::{
    append_table::{
        append_generation_manifest_file, append_segment_file, AppendGenerationReader,
        AppendPublicationConfig,
    },
    backup::{BackupFileEntry, StorageBackupReport},
};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

impl DurableStore {
    /// Recheck authoritative files after a private candidate integrity failure.
    /// Candidate-only damage must not invalidate readers of the selected root.
    pub(in crate::store) fn verify_selected_checkpoint_bindings(
        &self,
        work: BlockWork<'_>,
    ) -> Result<()> {
        let Some(branch) = &self.branch_runtime else {
            return Ok(());
        };
        for binding in &branch.root().checkpoint_bindings {
            let digest = digest_closure_artifact(
                &self.root_path.join(&binding.relative_path),
                binding.reference.kind,
                "verify selected checkpoint artifact",
                work,
            )?;
            if digest.reference != binding.reference {
                return Err(HawDBError::StorageIntegrity(format!(
                    "previously published artifact {} changed its content reference",
                    binding.relative_path
                )));
            }
        }
        Ok(())
    }

    /// Builds the complete validated checkpoint closure through bound family
    /// readers; it never scans the storage directory.
    pub(in crate::store) fn checkpoint_closure_plan(
        &self,
        manifest: DurableManifest,
    ) -> Result<CheckpointClosurePlan> {
        self.checkpoint_closure_plan_with_work(manifest, BlockWork::default())
    }

    /// [`Self::checkpoint_closure_plan`] with one checkpoint work unit per
    /// digested block (#1527).
    pub(in crate::store) fn checkpoint_closure_plan_with_work(
        &self,
        manifest: DurableManifest,
        work: BlockWork<'_>,
    ) -> Result<CheckpointClosurePlan> {
        let generation = manifest.checkpoint_generation.ok_or_else(|| {
            HawDBError::Storage("checkpoint closure requires a checkpoint generation".into())
        })?;
        let graph_generation = manifest
            .graph_generation()
            .expect("checkpoint has graph identity");
        let checkpoint_block_manifest = manifest.checkpoint_block_manifest_reference();
        let input = |path: PathBuf| -> Result<CheckpointArtifactInput> {
            let digest = digest_closure_artifact(
                &path,
                ObjectKind::CheckpointArtifact,
                "read checkpoint closure artifact",
                work,
            )?;
            if let Some(branch) = &self.branch_runtime {
                let relative_path = checkpoint_artifact_relative_path(&self.root_path, &path)?;
                // A carried generation is already authenticated by the selected
                // sealed root. Rehashing changed bytes must not mint a new
                // identity for that same immutable artifact path.
                let bindings = &branch.root().checkpoint_bindings;
                if let Ok(index) = bindings
                    .binary_search_by(|binding| binding.relative_path.as_str().cmp(relative_path))
                    && bindings[index].reference != digest.reference
                {
                    return Err(HawDBError::StorageIntegrity(format!(
                        "previously published artifact {relative_path} changed its content reference"
                    )));
                }
            }
            Ok(CheckpointArtifactInput {
                path,
                reference: digest.reference,
            })
        };
        let mut manifest_inputs =
            manifest.manifest_artifact_inputs_with_work(&self.root_path, work)?;
        match (
            self.relational_checkpoint_encoded_len,
            self.relational_checkpoint_encoded_checksum,
            self.relational_checkpoint_encoded_sha256,
        ) {
            (None, None, None) => {}
            (Some(encoded_len), Some(encoded_checksum), Some(encoded_sha256)) => {
                let relational_checkpoint = self
                    .root_path
                    .join(relational_checkpoint_generation_file(generation));
                let digest = digest_closure_artifact(
                    &relational_checkpoint,
                    ObjectKind::CheckpointArtifact,
                    "read relational checkpoint closure artifact",
                    work,
                )?;
                if digest.byte_length != encoded_len
                    || u64::from(digest.content.crc32c.get()) != encoded_checksum
                    || digest.content.sha256 != encoded_sha256
                {
                    return Err(HawDBError::StorageIntegrity(format!(
                        "relational checkpoint closure artifact {} differs from its checkpoint binding",
                        relational_checkpoint.display()
                    )));
                }
                manifest_inputs.push(CheckpointArtifactInput {
                    path: relational_checkpoint,
                    reference: digest.reference,
                });
            }
            _ => {
                return Err(HawDBError::Storage(
                    "relational checkpoint closure metadata is incomplete".to_string(),
                ));
            }
        }
        let mut plan = CheckpointClosurePlan::new(manifest_inputs);
        let map_paths = |names: Vec<String>| {
            names
                .iter()
                .map(|name| input(self.root_path.join(name)))
                .collect::<Result<Vec<_>>>()
        };
        let add =
            |plan: &mut CheckpointClosurePlan, family, inputs: Vec<CheckpointArtifactInput>| {
                plan.add_family_artifacts(family, inputs)
                    .map_err(HawDBError::from_storage_error)
            };
        if manifest.canonical_manifest_encoded_len.is_some() {
            let mut names = vec![
                hawdb_storage::canonical::canonical_segment_descriptor_page_file(graph_generation),
                hawdb_storage::canonical::canonical_segment_descriptor_root_file(graph_generation),
            ];
            if checkpoint_block_manifest.is_none() {
                names.push(canonical_artifact_generation_file(graph_generation));
            }
            add(
                &mut plan,
                CheckpointArtifactFamily::Canonical,
                map_paths(names)?,
            )?;
        } else {
            plan.mark_family_empty(CheckpointArtifactFamily::Canonical)
                .map_err(HawDBError::from_storage_error)?;
        }
        if let Some(binding) = manifest.canonical_adjacency_generation_artifacts {
            let graph_generation = binding.generation;
            add(
                &mut plan,
                CheckpointArtifactFamily::Adjacency,
                map_paths(vec![
                    hawdb_storage::canonical_adjacency::canonical_adjacency_descriptor_page_file(
                        graph_generation,
                    ),
                ])?,
            )?;
        } else {
            plan.mark_family_empty(CheckpointArtifactFamily::Adjacency)
                .map_err(HawDBError::from_storage_error)?;
        }
        if manifest.property_spill_manifest_encoded_len.is_some() {
            add(
                &mut plan,
                CheckpointArtifactFamily::PropertySpill,
                map_paths(vec![
                    property_spill_artifact_generation_file(graph_generation),
                    hawdb_storage::property_spill::property_spill_descriptor_page_file(
                        graph_generation,
                    ),
                    hawdb_storage::property_spill::property_spill_descriptor_root_file(
                        graph_generation,
                    ),
                ])?,
            )?;
        } else {
            plan.mark_family_empty(CheckpointArtifactFamily::PropertySpill)
                .map_err(HawDBError::from_storage_error)?;
        }
        if manifest.property_projection_manifest_encoded_len.is_some() {
            let projection_generation = manifest
                .property_projection_generation()
                .unwrap_or(graph_generation);
            add(
                &mut plan,
                CheckpointArtifactFamily::PropertyProjection,
                map_paths(vec![
                    property_projection_artifact_generation_file(projection_generation),
                    hawdb_storage::property_projection::property_projection_descriptor_page_file(
                        projection_generation,
                    ),
                    hawdb_storage::property_projection::property_projection_descriptor_root_file(
                        projection_generation,
                    ),
                ])?,
            )?;
        } else {
            plan.mark_family_empty(CheckpointArtifactFamily::PropertyProjection)
                .map_err(HawDBError::from_storage_error)?;
        }
        if let Some(binding) = manifest.relational_overflow_generation_artifacts {
            let overflow = self.open_bound_relational_overflow()?;
            let mut generations = BTreeSet::from([overflow.manifest().generation]);
            overflow
                .visit_descriptors(|descriptor| {
                    generations.insert(descriptor.physical_generation);
                    Ok(())
                })
                .map_err(HawDBError::from_storage_error)?;
            let mut inputs = vec![input(self.root_path.join(
                hawdb_storage::relational::relational_overflow_descriptor_file(binding.generation),
            ))?];
            inputs.extend(
                generations
                    .into_iter()
                    .map(|generation| {
                        input(self.root_path.join(
                            hawdb_storage::relational::relational_overflow_extent_file(generation),
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
            add(
                &mut plan,
                CheckpointArtifactFamily::RelationalOverflow,
                inputs,
            )?;
        } else {
            plan.mark_family_empty(CheckpointArtifactFamily::RelationalOverflow)
                .map_err(HawDBError::from_storage_error)?;
        }
        if let Some(binding) = manifest.relational_row_generation_artifacts {
            let overflow = self.open_bound_relational_overflow()?;
            let rows = self.open_bound_relational_row_pages(&overflow)?;
            let mut generations = BTreeSet::from([rows.manifest().generation]);
            for table in rows
                .manifest()
                .tables
                .iter()
                .map(|table| table.table.clone())
            {
                rows.visit_table_pages(&table, |descriptor| {
                    generations.insert(descriptor.physical_generation);
                    Ok(())
                })
                .map_err(HawDBError::from_storage_error)?;
            }
            let mut inputs = Vec::new();
            if rows.manifest().format_version == 6 {
                for dir_gen in rows.dir_block_generations() {
                    inputs.push(input(self.root_path.join(
                        hawdb_storage::relational::relational_row_page_dir_blocks_file(dir_gen),
                    ))?);
                }
            } else {
                inputs.push(input(self.root_path.join(
                    hawdb_storage::relational::relational_row_page_root_descriptor_file(
                        binding.generation,
                    ),
                ))?);
                inputs.push(input(self.root_path.join(
                    hawdb_storage::relational::relational_row_page_root_key_file(
                        binding.generation,
                    ),
                ))?);
            }
            inputs.extend(
                generations
                    .into_iter()
                    .map(|generation| {
                        input(self.root_path.join(
                            hawdb_storage::relational::relational_row_page_artifact_file(
                                generation,
                            ),
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
            add(&mut plan, CheckpointArtifactFamily::RelationalRow, inputs)?;
        } else {
            plan.mark_family_empty(CheckpointArtifactFamily::RelationalRow)
                .map_err(HawDBError::from_storage_error)?;
        }
        if let Some(binding) = manifest.relational_index_generation_artifacts {
            add(
                &mut plan,
                CheckpointArtifactFamily::RelationalIndex,
                vec![input(self.root_path.join(
                    hawdb_storage::relational::relational_index_shadow_artifact_file(
                        binding.generation,
                    ),
                ))?],
            )?;
        } else {
            plan.mark_family_empty(CheckpointArtifactFamily::RelationalIndex)
                .map_err(HawDBError::from_storage_error)?;
        }
        if let Some(binding) = manifest.append_generation_artifacts {
            let reader = AppendGenerationReader::open_bound(
                &self.root_path,
                binding,
                AppendPublicationConfig::default(),
            )
            .map_err(HawDBError::from_storage_error)?;
            let inputs = reader
                .segment_bindings()
                .iter()
                .map(|segment| input(self.root_path.join(append_segment_file(segment.generation))))
                .collect::<Result<Vec<_>>>()?;
            add(&mut plan, CheckpointArtifactFamily::Append, inputs)?;
        } else {
            plan.mark_family_empty(CheckpointArtifactFamily::Append)
                .map_err(HawDBError::from_storage_error)?;
        }
        Ok(plan)
    }

    pub(in crate::store) fn backup_to(&self, destination: &Path) -> Result<StorageBackupReport> {
        let generation = self.checkpoint_epoch;
        let graph_generation = self.graph_generation();
        if self.checkpoint_encoded_len.is_none() {
            return Err(HawDBError::Storage(
                "storage must have a published checkpoint before backup".to_string(),
            ));
        }
        let parent = crate::backup::validated_backup_parent(&self.root_path, destination)?;
        if let Some(policy) = self.disk_capacity_policy() {
            // Backup volumes need not share the source WAL's hysteresis or observer.
            let probe = || crate::pressure::disk_capacity::probe(&parent);
            #[cfg(test)]
            let sample = self.backup_capacity_sample_override.unwrap_or_else(probe);
            #[cfg(not(test))]
            let sample = probe();
            let capacity = crate::pressure::disk_capacity::DiskCapacityMonitor::default()
                .observe(policy, sample);
            Self::check_disk_capacity("storage_backup", capacity)?;
        }
        fs::create_dir(destination)?;

        let result = (|| {
            let mut sources = BTreeMap::from([
                (MANIFEST_FILE.to_string(), self.manifest_path.clone()),
                (
                    checkpoint_generation_file(generation),
                    self.checkpoint_path.clone(),
                ),
            ]);
            if self.branch_runtime.is_none() {
                sources.insert(wal_generation_file(generation), self.wal_path.clone());
            }
            let relational_checkpoint_name = relational_checkpoint_generation_file(generation);
            let relational_checkpoint_path = self.root_path.join(&relational_checkpoint_name);
            if self.relational_checkpoint_encoded_len.is_some() {
                sources.insert(relational_checkpoint_name, relational_checkpoint_path);
            }
            if let Some(binding) = self.relational_index_generation_artifacts {
                let page_name = hawdb_storage::relational::relational_index_shadow_artifact_file(
                    binding.generation,
                );
                let manifest_name =
                    hawdb_storage::relational::relational_index_shadow_manifest_generation_file(
                        binding.generation,
                    );
                sources.insert(page_name.clone(), self.root_path.join(page_name));
                sources.insert(manifest_name.clone(), self.root_path.join(manifest_name));
            }
            if let Some(binding) = self.relational_row_generation_artifacts {
                let manifest_name =
                    hawdb_storage::relational::relational_row_page_manifest_generation_file(
                        binding.generation,
                    );
                let manifest_path = self.root_path.join(&manifest_name);
                let row_reader =
                    hawdb_storage::relational::RelationalRowPageRootReader::open_generation(
                        &self.root_path,
                        binding.generation,
                        hawdb_storage::relational::RelationalRowPagePublicationConfig::default(),
                    )
                    .ok();
                sources.insert(manifest_name, manifest_path);
                if let Some(row_reader) = row_reader
                    && row_reader.manifest().format_version == 6
                {
                    for dir_gen in row_reader.dir_block_generations() {
                        let name =
                            hawdb_storage::relational::relational_row_page_dir_blocks_file(dir_gen);
                        sources.insert(name.clone(), self.root_path.join(name));
                    }
                } else {
                    for name in [
                        hawdb_storage::relational::relational_row_page_root_descriptor_file(
                            binding.generation,
                        ),
                        hawdb_storage::relational::relational_row_page_root_key_file(
                            binding.generation,
                        ),
                    ] {
                        sources.insert(name.clone(), self.root_path.join(name));
                    }
                }
            }
            if let Some(binding) = self.relational_overflow_generation_artifacts {
                for name in [
                    hawdb_storage::relational::relational_overflow_descriptor_file(
                        binding.generation,
                    ),
                    hawdb_storage::relational::relational_overflow_manifest_generation_file(
                        binding.generation,
                    ),
                ] {
                    sources.insert(name.clone(), self.root_path.join(name));
                }
            }
            if let Some(binding) = self.append_generation_artifacts {
                let reader = AppendGenerationReader::open_bound(
                    &self.root_path,
                    binding,
                    AppendPublicationConfig::default(),
                )
                .map_err(HawDBError::from_storage_error)?;
                let manifest_name = append_generation_manifest_file(binding.generation);
                sources.insert(manifest_name.clone(), self.root_path.join(manifest_name));
                for segment in reader.segment_bindings() {
                    let name = append_segment_file(segment.generation);
                    sources.insert(name.clone(), self.root_path.join(name));
                }
            }
            let overflow_root = self.open_bound_relational_overflow()?;
            let mut overflow_extent_generations =
                BTreeSet::from([overflow_root.manifest().generation]);
            overflow_root
                .visit_descriptors(|descriptor| {
                    overflow_extent_generations.insert(descriptor.physical_generation);
                    Ok(())
                })
                .map_err(HawDBError::from_storage_error)?;
            for physical_generation in overflow_extent_generations {
                let name =
                    hawdb_storage::relational::relational_overflow_extent_file(physical_generation);
                sources.insert(name.clone(), self.root_path.join(name));
            }
            let row_root = self.open_bound_relational_row_pages(&overflow_root)?;
            let mut row_page_generations = BTreeSet::from([row_root.manifest().generation]);
            let tables = row_root
                .manifest()
                .tables
                .iter()
                .map(|table| table.table.clone())
                .collect::<Vec<_>>();
            for table in tables {
                row_root
                    .visit_table_pages(&table, |descriptor| {
                        row_page_generations.insert(descriptor.physical_generation);
                        Ok(())
                    })
                    .map_err(HawDBError::from_storage_error)?;
            }
            for physical_generation in row_page_generations {
                let name = hawdb_storage::relational::relational_row_page_artifact_file(
                    physical_generation,
                );
                sources.insert(name.clone(), self.root_path.join(name));
            }
            if self.canonical_manifest_encoded_len.is_some() {
                if self.checkpoint_block_manifest.is_none() {
                    sources.insert(
                        canonical_artifact_generation_file(graph_generation),
                        self.root_path
                            .join(canonical_artifact_generation_file(graph_generation)),
                    );
                }
                sources.insert(
                    canonical_manifest_generation_file(graph_generation),
                    self.root_path
                        .join(canonical_manifest_generation_file(graph_generation)),
                );
                for name in [
                    hawdb_storage::canonical::canonical_segment_descriptor_page_file(
                        graph_generation,
                    ),
                    hawdb_storage::canonical::canonical_segment_descriptor_root_file(
                        graph_generation,
                    ),
                ] {
                    sources.insert(name.clone(), self.root_path.join(name));
                }
                if let Some(block_manifest) = self.checkpoint_block_manifest {
                    let objects =
                        crate::immutable_object::ImmutableObjectStore::open(&self.root_path)
                            .map_err(HawDBError::from_storage_error)?;
                    let references =
                        crate::checkpoint_block_publication::checkpoint_block_generation_references(
                            &objects,
                            block_manifest,
                        )
                        .map_err(HawDBError::from_storage_error)?;
                    let mut add_reference = |reference| -> Result<()> {
                        let path = objects.object_path(reference);
                        let name = logical_backup_name(
                            path.strip_prefix(&self.root_path).map_err(|_| {
                                HawDBError::Storage(
                                    "checkpoint block object is outside its database root".into(),
                                )
                            })?,
                        )?;
                        sources.insert(name, path);
                        Ok(())
                    };
                    add_reference(block_manifest)?;
                    add_reference(references.table())?;
                    for descriptor in references.descriptors() {
                        add_reference(descriptor.reference())?;
                    }
                    for page in references.descriptor_pages() {
                        add_reference(*page)?;
                    }
                    for block in references.blocks() {
                        add_reference(*block)?;
                    }
                }
            }
            if let Some(binding) = self.canonical_adjacency_generation_artifacts {
                let graph_generation = binding.generation;
                sources.insert(
                    canonical_adjacency_artifact_generation_file(graph_generation),
                    self.root_path
                        .join(canonical_adjacency_artifact_generation_file(
                            graph_generation,
                        )),
                );
                for name in [
                    hawdb_storage::canonical_adjacency::canonical_adjacency_descriptor_page_file(
                        graph_generation,
                    ),
                    hawdb_storage::canonical_adjacency::canonical_adjacency_descriptor_root_file(
                        graph_generation,
                    ),
                ] {
                    sources.insert(name.clone(), self.root_path.join(name));
                }
            }
            if self.property_spill_manifest_encoded_len.is_some() {
                sources.insert(
                    property_spill_artifact_generation_file(graph_generation),
                    self.root_path
                        .join(property_spill_artifact_generation_file(graph_generation)),
                );
                sources.insert(
                    property_spill_manifest_generation_file(graph_generation),
                    self.root_path
                        .join(property_spill_manifest_generation_file(graph_generation)),
                );
                for name in [
                    hawdb_storage::property_spill::property_spill_descriptor_page_file(
                        graph_generation,
                    ),
                    hawdb_storage::property_spill::property_spill_descriptor_root_file(
                        graph_generation,
                    ),
                ] {
                    sources.insert(name.clone(), self.root_path.join(name));
                }
            }
            if self.property_projection_manifest_encoded_len.is_some() {
                let projection_generation = self.property_projection_generation();
                sources.insert(
                    property_projection_artifact_generation_file(projection_generation),
                    self.root_path
                        .join(property_projection_artifact_generation_file(
                            projection_generation,
                        )),
                );
                sources.insert(
                    property_projection_manifest_generation_file(projection_generation),
                    self.root_path
                        .join(property_projection_manifest_generation_file(
                            projection_generation,
                        )),
                );
                for name in [
                    hawdb_storage::property_projection::property_projection_descriptor_page_file(
                        projection_generation,
                    ),
                    hawdb_storage::property_projection::property_projection_descriptor_root_file(
                        projection_generation,
                    ),
                ] {
                    sources.insert(name.clone(), self.root_path.join(name));
                }
            }
            match (
                self.stable_id_mapping_path.exists(),
                self.stable_id_mapping_reader.as_ref(),
            ) {
                (true, Some(reader)) => {
                    let artifact_path = reader.artifact_path();
                    let artifact_name = artifact_path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .ok_or_else(|| {
                            HawDBError::Storage(
                                "stable identity generation artifact name is not UTF-8".to_string(),
                            )
                        })?
                        .to_string();
                    sources.insert(
                        STABLE_ID_MAPPING_FILE.to_string(),
                        self.stable_id_mapping_path.clone(),
                    );
                    sources.insert(artifact_name, artifact_path.to_path_buf());
                }
                (true, None) => {
                    return Err(HawDBError::Storage(
                        "stable identity selector exists without a pinned generation".to_string(),
                    ));
                }
                (false, Some(_)) => {
                    return Err(HawDBError::Storage(
                        "pinned stable identity generation has no selector".to_string(),
                    ));
                }
                (false, None) => {}
            }
            let mut files = Vec::with_capacity(sources.len());
            let mut nested_dirs = BTreeSet::new();
            for (name, source) in sources {
                let target = backup_entry_path(destination, &name)?;
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent)?;
                    let mut dir = parent;
                    while dir != destination {
                        if !nested_dirs.insert(dir.to_path_buf()) {
                            break;
                        }
                        let Some(ancestor) = dir.parent() else {
                            break;
                        };
                        dir = ancestor;
                    }
                }
                files.push(copy_backup_file(&source, &target, &name)?);
            }
            if self.branch_runtime.is_some() {
                files.push(self.write_checkpoint_backup_wal(destination)?);
            }
            // Persist nested backup subdirectories bottom-up before publishing
            // `backup.hawdb`, so power loss cannot retain the manifest while
            // dropping subdirectory entries (e.g. `objects/checkpoint-block/`).
            let mut ordered_dirs: Vec<PathBuf> = nested_dirs.into_iter().collect();
            ordered_dirs.sort_by(|left, right| {
                right
                    .components()
                    .count()
                    .cmp(&left.components().count())
                    .then_with(|| left.cmp(right))
            });
            for dir in &ordered_dirs {
                crate::durability::sync_directory(dir)?;
            }
            files.sort_by(|left, right| left.name.cmp(&right.name));
            validate_backup_files(destination, &files, generation)?;
            let backup_manifest = BackupManifest::write(
                &destination.join(BACKUP_MANIFEST_FILE),
                generation,
                self.checkpoint_commit_epoch,
                files,
            )?;
            sync_parent_dir(&destination.join(BACKUP_MANIFEST_FILE))?;
            // Persist the newly created backup directory entry in its parent.
            let destination_parent = match destination.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => parent,
                _ => Path::new("."),
            };
            crate::durability::sync_directory(destination_parent)?;
            let total_bytes = backup_manifest
                .files
                .iter()
                .try_fold(0u64, |total, file| total.checked_add(file.encoded_len))
                .ok_or_else(|| HawDBError::Storage("backup byte count overflow".to_string()))?;
            Ok(StorageBackupReport {
                generation,
                checkpoint_commit_epoch: self.checkpoint_commit_epoch,
                file_count: backup_manifest.files.len(),
                total_bytes,
                manifest_checksum: backup_manifest.checksum,
            })
        })();

        if result.is_err() {
            let _ = fs::remove_dir_all(destination);
        }
        result
    }

    fn write_checkpoint_backup_wal(&self, destination: &Path) -> Result<BackupFileEntry> {
        let current_header = crate::wal::frame::encode_binary_wal_header(
            self.wal_generation,
            self.wal_replay_start_lsn,
        );
        let mut current_bytes = Vec::with_capacity(current_header.len());
        fs::File::open(&self.wal_path)?
            .take(current_header.len() as u64 + 1)
            .read_to_end(&mut current_bytes)?;
        if self.wal_commit_epoch != self.checkpoint_commit_epoch
            || self.next_lsn != self.wal_replay_start_lsn
            || current_bytes != current_header
        {
            return Err(HawDBError::StorageIntegrity(
                "branch backup requires a checkpoint-covered empty private WAL".into(),
            ));
        }
        // Branch checkpoint publication installs a private successor WAL. A
        // standalone backup uses the checkpoint manifest's own generation;
        // copying the successor's header under that name breaks legacy reopen.
        let manifest = DurableManifest::load(&self.manifest_path)?;
        let bytes = crate::wal::frame::encode_binary_wal_header(
            manifest.wal_generation,
            manifest.wal_replay_start_lsn,
        );
        let name = wal_generation_file(manifest.wal_generation);
        let path = destination.join(&name);
        let mut wal = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)?;
        wal.write_all(&bytes)?;
        wal.sync_all()?;
        drop(wal);
        let (encoded_len, encoded_checksum, sha256) = crate::backup::file_checksum(&path)?;
        Ok(BackupFileEntry {
            name,
            encoded_len,
            encoded_checksum,
            sha256,
        })
    }
}
