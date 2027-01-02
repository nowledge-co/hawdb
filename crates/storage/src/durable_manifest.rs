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

//! The v1 durable manifest codec and publication binding validation.

use crate::artifact_files::{
    canonical_adjacency_artifact_generation_file, canonical_manifest_generation_file,
    checkpoint_generation_file, property_projection_manifest_generation_file,
    property_spill_manifest_generation_file, wal_generation_file,
};
use crate::checkpoint_block_manifest::{
    BLOCK_MANIFEST_DIGEST_BYTES, BLOCK_MANIFEST_FORMAT_VERSION, BLOCK_MANIFEST_HEADER_BYTES,
    MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES,
};
use crate::checkpoint_closure::{digest_closure_artifact, CheckpointArtifactInput};
use crate::file_io::{self as fs, File};
use crate::immutable_object::ObjectKind;
use crate::text::parse_u64;
use crate::{
    append_table::{AppendGenerationArtifacts, AppendSegmentArtifactMetadata},
    canonical_adjacency::{
        CanonicalAdjacencyArtifactMetadata, CanonicalAdjacencyGenerationArtifacts,
    },
    durability::durable_replace_file,
    graph_descriptor_tree::GraphDescriptorTreeArtifactMetadata,
    relational::{
        RelationalIndexArtifactMetadata, RelationalIndexGenerationArtifacts,
        RelationalOverflowArtifactMetadata, RelationalOverflowGenerationArtifacts,
        RelationalRowPageArtifactMetadata, RelationalRowPageGenerationArtifacts,
    },
};
use hawdb_core::{HawDBError, Result};
use hawdb_integrity::{checksum_u64 as checksum_bytes, Sha256Digest};
use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy)]
pub struct DurableManifest {
    /// Graph bundle identity, independent of the row/checkpoint generation.
    /// Absent on v1 input, where the graph belongs to the checkpoint itself.
    pub graph_artifact_generation: Option<u64>,
    pub graph_artifact_source_commit_epoch: Option<u64>,
    pub checkpoint_generation: Option<u64>,
    pub checkpoint_encoded_len: Option<u64>,
    pub checkpoint_encoded_checksum: Option<u64>,
    pub checkpoint_encoded_sha256: Option<Sha256Digest>,
    pub canonical_manifest_encoded_len: Option<u64>,
    pub canonical_manifest_encoded_checksum: Option<u64>,
    pub canonical_manifest_encoded_sha256: Option<Sha256Digest>,
    /// Optional block-generation manifest reference. All three fields are
    /// present or absent together and describe the immutable object identity
    /// (format version, byte length and identity digest), not the raw file
    /// hash; the object binds the table, descriptors and spill closure.
    pub checkpoint_block_manifest_format_version: Option<u16>,
    pub checkpoint_block_manifest_encoded_len: Option<u64>,
    pub checkpoint_block_manifest_encoded_sha256: Option<Sha256Digest>,
    pub canonical_adjacency_generation_artifacts: Option<CanonicalAdjacencyGenerationArtifacts>,
    pub property_spill_manifest_encoded_len: Option<u64>,
    pub property_spill_manifest_encoded_checksum: Option<u64>,
    pub property_spill_manifest_encoded_sha256: Option<Sha256Digest>,
    pub property_projection_generation: Option<u64>,
    pub property_projection_source_commit_epoch: Option<u64>,
    pub property_projection_manifest_encoded_len: Option<u64>,
    pub property_projection_manifest_encoded_checksum: Option<u64>,
    pub property_projection_manifest_encoded_sha256: Option<Sha256Digest>,
    pub relational_row_generation_artifacts: Option<RelationalRowPageGenerationArtifacts>,
    pub relational_overflow_generation_artifacts: Option<RelationalOverflowGenerationArtifacts>,
    pub relational_index_generation_artifacts: Option<RelationalIndexGenerationArtifacts>,
    pub append_generation_artifacts: Option<AppendGenerationArtifacts>,
    pub wal_generation: u64,
    pub checkpoint_epoch: u64,
    pub checkpoint_commit_epoch: u64,
    pub oldest_reader_commit_epoch: Option<u64>,
    pub safe_reclaim_commit_epoch: u64,
    pub wal_replay_start_lsn: u64,
    pub next_lsn: u64,
    pub source_scan_commit_epoch: Option<u64>,
    pub source_scan_descriptor_checksum: Option<u64>,
}

#[derive(Default)]
struct RelationalIndexManifestFields {
    generation: Option<u64>,
    source_commit_epoch: Option<u64>,
    catalog_schema_digest: Option<Sha256Digest>,
    root_set_digest: Option<Sha256Digest>,
    page_encoded_len: Option<u64>,
    page_encoded_checksum: Option<u64>,
    page_encoded_sha256: Option<Sha256Digest>,
    manifest_encoded_len: Option<u64>,
    manifest_encoded_checksum: Option<u64>,
    manifest_encoded_sha256: Option<Sha256Digest>,
}

#[derive(Default)]
struct RelationalRootManifestFields {
    generation: Option<u64>,
    source_commit_epoch: Option<u64>,
    root_set_digest: Option<Sha256Digest>,
    manifest_encoded_len: Option<u64>,
    manifest_encoded_checksum: Option<u64>,
    manifest_encoded_sha256: Option<Sha256Digest>,
}

#[derive(Default)]
struct CanonicalAdjacencyGenerationFields {
    generation: Option<u64>,
    source_commit_epoch: Option<u64>,
    relationship_count: Option<u64>,
    entry_count: Option<u64>,
    artifact_encoded_len: Option<u64>,
    artifact_encoded_crc32c: Option<u64>,
    artifact_encoded_sha256: Option<Sha256Digest>,
    descriptor_root_encoded_len: Option<u64>,
    descriptor_root_encoded_crc32c: Option<u64>,
    descriptor_root_encoded_sha256: Option<Sha256Digest>,
}

impl CanonicalAdjacencyGenerationFields {
    fn finish(self) -> Result<Option<CanonicalAdjacencyGenerationArtifacts>> {
        let presence = [
            self.generation.is_some(),
            self.source_commit_epoch.is_some(),
            self.relationship_count.is_some(),
            self.entry_count.is_some(),
            self.artifact_encoded_len.is_some(),
            self.artifact_encoded_crc32c.is_some(),
            self.artifact_encoded_sha256.is_some(),
            self.descriptor_root_encoded_len.is_some(),
            self.descriptor_root_encoded_crc32c.is_some(),
            self.descriptor_root_encoded_sha256.is_some(),
        ];
        if presence.iter().all(|present| !present) {
            return Ok(None);
        }
        if !presence.iter().all(|present| *present) {
            return Err(HawDBError::Storage(
                "manifest canonical adjacency generation binding is incomplete".to_string(),
            ));
        }
        Ok(Some(CanonicalAdjacencyGenerationArtifacts {
            generation: self.generation.expect("complete binding has generation"),
            source_commit_epoch: self
                .source_commit_epoch
                .expect("complete binding has source commit epoch"),
            relationship_count: self
                .relationship_count
                .expect("complete binding has relationship count"),
            entry_count: self.entry_count.expect("complete binding has entry count"),
            adjacency_artifact: CanonicalAdjacencyArtifactMetadata {
                encoded_len: self
                    .artifact_encoded_len
                    .expect("complete binding has adjacency artifact length"),
                encoded_crc32c: self
                    .artifact_encoded_crc32c
                    .expect("complete binding has adjacency artifact CRC32C"),
                encoded_sha256: self
                    .artifact_encoded_sha256
                    .expect("complete binding has adjacency artifact SHA-256"),
            },
            descriptor_root_artifact: GraphDescriptorTreeArtifactMetadata {
                encoded_len: self
                    .descriptor_root_encoded_len
                    .expect("complete binding has descriptor root length"),
                encoded_crc32c: u32::try_from(
                    self.descriptor_root_encoded_crc32c
                        .expect("complete binding has descriptor root CRC32C"),
                )
                .map_err(|_| {
                    HawDBError::Storage(
                        "canonical adjacency descriptor root checksum exceeds CRC32C range"
                            .to_string(),
                    )
                })?,
                encoded_sha256: self
                    .descriptor_root_encoded_sha256
                    .expect("complete binding has descriptor root SHA-256"),
            },
        }))
    }
}

impl RelationalRootManifestFields {
    fn presence(&self) -> [bool; 6] {
        [
            self.generation.is_some(),
            self.source_commit_epoch.is_some(),
            self.root_set_digest.is_some(),
            self.manifest_encoded_len.is_some(),
            self.manifest_encoded_checksum.is_some(),
            self.manifest_encoded_sha256.is_some(),
        ]
    }

    fn require_complete(&self, artifact: &str) -> Result<bool> {
        let presence = self.presence();
        if presence.iter().all(|present| !present) {
            return Ok(false);
        }
        if !presence.iter().all(|present| *present) {
            return Err(HawDBError::Storage(format!(
                "manifest {artifact} generation binding is incomplete"
            )));
        }
        Ok(true)
    }

    fn finish_row(self) -> Result<Option<RelationalRowPageGenerationArtifacts>> {
        if !self.require_complete("relational row-page")? {
            return Ok(None);
        }
        Ok(Some(RelationalRowPageGenerationArtifacts {
            generation: self.generation.expect("complete binding has generation"),
            source_commit_epoch: self
                .source_commit_epoch
                .expect("complete binding has source commit epoch"),
            root_set_digest: self
                .root_set_digest
                .expect("complete binding has root-set digest"),
            manifest_artifact: RelationalRowPageArtifactMetadata {
                encoded_len: self
                    .manifest_encoded_len
                    .expect("complete binding has manifest length"),
                encoded_crc32c: u32::try_from(
                    self.manifest_encoded_checksum
                        .expect("complete binding has manifest checksum"),
                )
                .map_err(|_| {
                    HawDBError::Storage(
                        "relational row-page manifest checksum exceeds CRC32C range".to_string(),
                    )
                })?,
                encoded_sha256: self
                    .manifest_encoded_sha256
                    .expect("complete binding has manifest SHA-256"),
            },
        }))
    }

    fn finish_append(self) -> Result<Option<AppendGenerationArtifacts>> {
        if !self.require_complete("append")? {
            return Ok(None);
        }
        Ok(Some(AppendGenerationArtifacts {
            generation: self.generation.expect("complete binding has generation"),
            source_commit_epoch: self
                .source_commit_epoch
                .expect("complete binding has source commit epoch"),
            root_set_digest: self
                .root_set_digest
                .expect("complete binding has root-set digest"),
            manifest_artifact: AppendSegmentArtifactMetadata {
                encoded_len: self
                    .manifest_encoded_len
                    .expect("complete binding has manifest length"),
                encoded_crc32c: u32::try_from(
                    self.manifest_encoded_checksum
                        .expect("complete binding has manifest checksum"),
                )
                .map_err(|_| {
                    HawDBError::Storage("append manifest checksum exceeds CRC32C range".to_string())
                })?,
                encoded_sha256: self
                    .manifest_encoded_sha256
                    .expect("complete binding has manifest SHA-256"),
            },
        }))
    }

    fn finish_overflow(self) -> Result<Option<RelationalOverflowGenerationArtifacts>> {
        if !self.require_complete("relational overflow")? {
            return Ok(None);
        }
        Ok(Some(RelationalOverflowGenerationArtifacts {
            generation: self.generation.expect("complete binding has generation"),
            source_commit_epoch: self
                .source_commit_epoch
                .expect("complete binding has source commit epoch"),
            root_set_digest: self
                .root_set_digest
                .expect("complete binding has root-set digest"),
            manifest_artifact: RelationalOverflowArtifactMetadata {
                encoded_len: self
                    .manifest_encoded_len
                    .expect("complete binding has manifest length"),
                encoded_crc32c: u32::try_from(
                    self.manifest_encoded_checksum
                        .expect("complete binding has manifest checksum"),
                )
                .map_err(|_| {
                    HawDBError::Storage(
                        "relational overflow manifest checksum exceeds CRC32C range".to_string(),
                    )
                })?,
                encoded_sha256: self
                    .manifest_encoded_sha256
                    .expect("complete binding has manifest SHA-256"),
            },
        }))
    }
}

impl RelationalIndexManifestFields {
    fn finish(self) -> Result<Option<RelationalIndexGenerationArtifacts>> {
        let presence = [
            self.generation.is_some(),
            self.source_commit_epoch.is_some(),
            self.catalog_schema_digest.is_some(),
            self.root_set_digest.is_some(),
            self.page_encoded_len.is_some(),
            self.page_encoded_checksum.is_some(),
            self.page_encoded_sha256.is_some(),
            self.manifest_encoded_len.is_some(),
            self.manifest_encoded_checksum.is_some(),
            self.manifest_encoded_sha256.is_some(),
        ];
        if presence.iter().all(|present| !present) {
            return Ok(None);
        }
        if !presence.iter().all(|present| *present) {
            return Err(HawDBError::Storage(
                "manifest relational index generation binding is incomplete".to_string(),
            ));
        }
        Ok(Some(RelationalIndexGenerationArtifacts {
            generation: self.generation.expect("complete binding has generation"),
            source_commit_epoch: self
                .source_commit_epoch
                .expect("complete binding has source commit epoch"),
            catalog_schema_digest: self
                .catalog_schema_digest
                .expect("complete binding has catalog schema digest"),
            root_set_digest: self
                .root_set_digest
                .expect("complete binding has root-set digest"),
            page_artifact: RelationalIndexArtifactMetadata {
                encoded_len: self
                    .page_encoded_len
                    .expect("complete binding has page length"),
                encoded_crc32c: self
                    .page_encoded_checksum
                    .expect("complete binding has page checksum"),
                encoded_sha256: self
                    .page_encoded_sha256
                    .expect("complete binding has page SHA-256"),
            },
            manifest_artifact: RelationalIndexArtifactMetadata {
                encoded_len: self
                    .manifest_encoded_len
                    .expect("complete binding has manifest length"),
                encoded_crc32c: self
                    .manifest_encoded_checksum
                    .expect("complete binding has manifest checksum"),
                encoded_sha256: self
                    .manifest_encoded_sha256
                    .expect("complete binding has manifest SHA-256"),
            },
        }))
    }
}

pub fn artifact_metadata_presence_consistent(
    encoded_len: Option<u64>,
    encoded_checksum: Option<u64>,
    encoded_sha256: Option<Sha256Digest>,
) -> bool {
    let present = encoded_len.is_some();
    encoded_checksum.is_some() == present && encoded_sha256.is_some() == present
}

impl Default for DurableManifest {
    fn default() -> Self {
        Self::initial_generation()
    }
}

impl DurableManifest {
    pub const fn initial_generation() -> Self {
        Self {
            graph_artifact_generation: None,
            graph_artifact_source_commit_epoch: None,
            checkpoint_generation: None,
            checkpoint_encoded_len: None,
            checkpoint_encoded_checksum: None,
            checkpoint_encoded_sha256: None,
            canonical_manifest_encoded_len: None,
            canonical_manifest_encoded_checksum: None,
            canonical_manifest_encoded_sha256: None,
            checkpoint_block_manifest_format_version: None,
            checkpoint_block_manifest_encoded_len: None,
            checkpoint_block_manifest_encoded_sha256: None,
            canonical_adjacency_generation_artifacts: None,
            property_spill_manifest_encoded_len: None,
            property_spill_manifest_encoded_checksum: None,
            property_spill_manifest_encoded_sha256: None,
            property_projection_generation: None,
            property_projection_source_commit_epoch: None,
            property_projection_manifest_encoded_len: None,
            property_projection_manifest_encoded_checksum: None,
            property_projection_manifest_encoded_sha256: None,
            relational_row_generation_artifacts: None,
            relational_overflow_generation_artifacts: None,
            relational_index_generation_artifacts: None,
            append_generation_artifacts: None,
            wal_generation: 0,
            checkpoint_epoch: 0,
            checkpoint_commit_epoch: 0,
            oldest_reader_commit_epoch: None,
            safe_reclaim_commit_epoch: 0,
            wal_replay_start_lsn: 1,
            next_lsn: 1,
            source_scan_commit_epoch: None,
            source_scan_descriptor_checksum: None,
        }
    }

    pub fn checkpoint_path(self, root: &Path) -> PathBuf {
        root.join(checkpoint_generation_file(
            self.checkpoint_generation.unwrap_or(self.checkpoint_epoch),
        ))
    }

    pub fn graph_generation(self) -> Option<u64> {
        self.graph_artifact_generation
            .or(self.checkpoint_generation)
    }

    pub fn graph_source_commit_epoch(self) -> u64 {
        self.graph_artifact_source_commit_epoch
            .unwrap_or(self.checkpoint_commit_epoch)
    }

    pub fn property_projection_generation(self) -> Option<u64> {
        self.property_projection_generation.or_else(|| {
            self.property_projection_manifest_encoded_len
                .is_some()
                .then(|| self.graph_generation())
                .flatten()
        })
    }

    pub fn property_projection_source_commit_epoch(self) -> u64 {
        self.property_projection_source_commit_epoch
            .unwrap_or_else(|| self.graph_source_commit_epoch())
    }

    pub fn wal_path(self, root: &Path) -> PathBuf {
        root.join(wal_generation_file(self.wal_generation))
    }

    /// Returns the manifest-bound files whose identities are known without
    /// scanning the storage directory.  Physical data pages and descriptor
    /// descendants are added by their validated family readers before a root
    /// is published.
    pub fn manifest_artifact_inputs(self, root: &Path) -> Result<Vec<CheckpointArtifactInput>> {
        self.manifest_artifact_inputs_with_work(root, crate::immutable_object::BlockWork::default())
    }

    pub(crate) fn manifest_artifact_inputs_with_work(
        self,
        root: &Path,
        work: crate::immutable_object::BlockWork<'_>,
    ) -> Result<Vec<CheckpointArtifactInput>> {
        self.validate()?;
        let generation = self.graph_generation().ok_or_else(|| {
            HawDBError::Storage("manifest artifact inputs require a checkpoint generation".into())
        })?;
        let mut inputs = Vec::new();
        let mut add = |path: PathBuf, kind: ObjectKind, len, sha| -> Result<()> {
            let (Some(byte_length), Some(content_sha256)) = (len, sha) else {
                return Err(HawDBError::Storage(format!(
                    "manifest binding is incomplete for {}",
                    path.display()
                )));
            };
            let digest =
                digest_closure_artifact(&path, kind, "read manifest-bound artifact", work)?;
            if digest.byte_length != byte_length {
                return Err(HawDBError::StorageIntegrity(format!(
                    "manifest-bound artifact {} length differs from its binding",
                    path.display()
                )));
            }
            if digest.content.sha256 != content_sha256 {
                return Err(HawDBError::StorageIntegrity(format!(
                    "manifest-bound artifact {} digest differs from its binding",
                    path.display()
                )));
            }
            inputs.push(CheckpointArtifactInput {
                path,
                reference: digest.reference,
            });
            Ok(())
        };
        add(
            self.checkpoint_path(root),
            crate::immutable_object::ObjectKind::Checkpoint,
            self.checkpoint_encoded_len,
            self.checkpoint_encoded_sha256,
        )?;
        if self.canonical_manifest_encoded_len.is_some() {
            add(
                root.join(canonical_manifest_generation_file(generation)),
                crate::immutable_object::ObjectKind::CheckpointArtifact,
                self.canonical_manifest_encoded_len,
                self.canonical_manifest_encoded_sha256,
            )?;
        }
        if let Some(binding) = self.canonical_adjacency_generation_artifacts {
            add(
                root.join(canonical_adjacency_artifact_generation_file(
                    binding.generation,
                )),
                crate::immutable_object::ObjectKind::CheckpointArtifact,
                Some(binding.adjacency_artifact.encoded_len),
                Some(binding.adjacency_artifact.encoded_sha256),
            )?;
            add(
                root.join(
                    crate::canonical_adjacency::canonical_adjacency_descriptor_root_file(
                        binding.generation,
                    ),
                ),
                crate::immutable_object::ObjectKind::CheckpointArtifact,
                Some(binding.descriptor_root_artifact.encoded_len),
                Some(binding.descriptor_root_artifact.encoded_sha256),
            )?;
        }
        if self.property_spill_manifest_encoded_len.is_some() {
            add(
                root.join(property_spill_manifest_generation_file(generation)),
                crate::immutable_object::ObjectKind::CheckpointArtifact,
                self.property_spill_manifest_encoded_len,
                self.property_spill_manifest_encoded_sha256,
            )?;
        }
        if self.property_projection_manifest_encoded_len.is_some() {
            let projection_generation = self.property_projection_generation().unwrap_or(generation);
            add(
                root.join(property_projection_manifest_generation_file(
                    projection_generation,
                )),
                crate::immutable_object::ObjectKind::CheckpointArtifact,
                self.property_projection_manifest_encoded_len,
                self.property_projection_manifest_encoded_sha256,
            )?;
        }
        if let Some(binding) = self.relational_row_generation_artifacts {
            add(
                root.join(
                    crate::relational::relational_row_page_manifest_generation_file(
                        binding.generation,
                    ),
                ),
                crate::immutable_object::ObjectKind::CheckpointArtifact,
                Some(binding.manifest_artifact.encoded_len),
                Some(binding.manifest_artifact.encoded_sha256),
            )?;
        }
        if let Some(binding) = self.relational_overflow_generation_artifacts {
            add(
                root.join(
                    crate::relational::relational_overflow_manifest_generation_file(
                        binding.generation,
                    ),
                ),
                crate::immutable_object::ObjectKind::CheckpointArtifact,
                Some(binding.manifest_artifact.encoded_len),
                Some(binding.manifest_artifact.encoded_sha256),
            )?;
        }
        if let Some(binding) = self.relational_index_generation_artifacts {
            add(
                root.join(
                    crate::relational::relational_index_shadow_manifest_generation_file(
                        binding.generation,
                    ),
                ),
                crate::immutable_object::ObjectKind::CheckpointArtifact,
                Some(binding.manifest_artifact.encoded_len),
                Some(binding.manifest_artifact.encoded_sha256),
            )?;
        }
        if let Some(binding) = self.append_generation_artifacts {
            add(
                root.join(crate::append_table::append_generation_manifest_file(
                    binding.generation,
                )),
                crate::immutable_object::ObjectKind::CheckpointArtifact,
                Some(binding.manifest_artifact.encoded_len),
                Some(binding.manifest_artifact.encoded_sha256),
            )?;
        }
        Ok(inputs)
    }

    /// The optional checkpoint block generation manifest identity. Presence
    /// is guaranteed by [`Self::validate`]; a partially bound manifest is
    /// rejected before this accessor is used.
    pub fn checkpoint_block_manifest_reference(
        &self,
    ) -> Option<crate::immutable_object::ObjectReference> {
        Some(crate::immutable_object::ObjectReference {
            kind: ObjectKind::CheckpointBlockManifest,
            format_version: self.checkpoint_block_manifest_format_version?,
            byte_length: self.checkpoint_block_manifest_encoded_len?,
            sha256: self.checkpoint_block_manifest_encoded_sha256?,
        })
    }

    pub fn validate(self) -> Result<()> {
        if self.graph_artifact_generation.is_some()
            != self.graph_artifact_source_commit_epoch.is_some()
        {
            return Err(HawDBError::Storage(
                "manifest graph bundle generation/epoch binding is incomplete".into(),
            ));
        }
        if let Some(graph_generation) = self.graph_artifact_generation {
            if graph_generation == 0
                || self.checkpoint_generation.is_none()
                || graph_generation > self.checkpoint_epoch
                || self.graph_source_commit_epoch() > self.checkpoint_commit_epoch
            {
                return Err(HawDBError::Storage(
                    "manifest graph bundle lies outside its checkpoint generation/epoch".into(),
                ));
            }
            if graph_generation < self.checkpoint_epoch
                && (self.canonical_manifest_encoded_len.is_none()
                    || self.property_spill_manifest_encoded_len.is_none()
                    || self.property_projection_manifest_encoded_len.is_none()
                    || self.canonical_adjacency_generation_artifacts.is_none())
            {
                return Err(HawDBError::Storage(
                    "manifest carried graph bundle is incomplete".into(),
                ));
            }
        }
        if self.wal_replay_start_lsn == 0 || self.next_lsn == 0 {
            return Err(HawDBError::Storage(
                "manifest WAL LSN values must be non-zero".to_string(),
            ));
        }
        if self.next_lsn < self.wal_replay_start_lsn {
            return Err(HawDBError::Storage(format!(
                "manifest next LSN {} precedes replay start LSN {}",
                self.next_lsn, self.wal_replay_start_lsn
            )));
        }
        if !artifact_metadata_presence_consistent(
            self.canonical_manifest_encoded_len,
            self.canonical_manifest_encoded_checksum,
            self.canonical_manifest_encoded_sha256,
        ) {
            return Err(HawDBError::Storage(
                "manifest canonical segment metadata is incomplete".to_string(),
            ));
        }
        let block_manifest_presence = [
            self.checkpoint_block_manifest_format_version.is_some(),
            self.checkpoint_block_manifest_encoded_len.is_some(),
            self.checkpoint_block_manifest_encoded_sha256.is_some(),
        ];
        if block_manifest_presence.iter().any(|present| *present)
            && !block_manifest_presence.iter().all(|present| *present)
        {
            return Err(HawDBError::Storage(
                "manifest checkpoint block manifest binding is incomplete".to_string(),
            ));
        }
        if let (Some(version), Some(len), Some(sha256)) = (
            self.checkpoint_block_manifest_format_version,
            self.checkpoint_block_manifest_encoded_len,
            self.checkpoint_block_manifest_encoded_sha256,
        ) {
            let minimum = (BLOCK_MANIFEST_HEADER_BYTES + BLOCK_MANIFEST_DIGEST_BYTES) as u64;
            if version != BLOCK_MANIFEST_FORMAT_VERSION
                || !(minimum..=MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES).contains(&len)
                || sha256.as_bytes() == &[0; 32]
            {
                return Err(HawDBError::Storage(
                    "manifest checkpoint block manifest binding is invalid".to_string(),
                ));
            }
        }
        if let Some(binding) = self.canonical_adjacency_generation_artifacts {
            if binding.generation == 0
                || binding.generation > self.graph_generation().unwrap_or(self.checkpoint_epoch)
                || binding.source_commit_epoch > self.graph_source_commit_epoch()
            {
                return Err(HawDBError::Storage(format!(
                    "manifest canonical adjacency generation/epoch {}/{} does not match checkpoint {}/{}",
                    binding.generation,
                    binding.source_commit_epoch,
                    self.checkpoint_epoch,
                    self.checkpoint_commit_epoch
                )));
            }
            if binding.adjacency_artifact.encoded_len == 0
                || binding.descriptor_root_artifact.encoded_len == 0
            {
                return Err(HawDBError::Storage(
                    "manifest canonical adjacency artifacts must not be empty".to_string(),
                ));
            }
            if binding.entry_count
                != binding.relationship_count.checked_mul(2).ok_or_else(|| {
                    HawDBError::Storage(
                        "manifest canonical adjacency relationship count overflow".to_string(),
                    )
                })?
            {
                return Err(HawDBError::Storage(
                    "manifest canonical adjacency entry count must be twice its relationship count"
                        .to_string(),
                ));
            }
        }
        if self.canonical_adjacency_generation_artifacts.is_some()
            && self.canonical_manifest_encoded_len.is_none()
        {
            return Err(HawDBError::Storage(
                "manifest canonical adjacency requires canonical segments".to_string(),
            ));
        }
        if self.canonical_manifest_encoded_len.is_some()
            && self.canonical_adjacency_generation_artifacts.is_none()
        {
            return Err(HawDBError::Storage(
                "manifest canonical segments require canonical adjacency".to_string(),
            ));
        }
        if !artifact_metadata_presence_consistent(
            self.property_spill_manifest_encoded_len,
            self.property_spill_manifest_encoded_checksum,
            self.property_spill_manifest_encoded_sha256,
        ) {
            return Err(HawDBError::Storage(
                "manifest property spill metadata is incomplete".to_string(),
            ));
        }
        if self.property_spill_manifest_encoded_len.is_some()
            && self.canonical_manifest_encoded_len.is_none()
        {
            return Err(HawDBError::Storage(
                "manifest property spills require canonical segments".to_string(),
            ));
        }
        if !artifact_metadata_presence_consistent(
            self.property_projection_manifest_encoded_len,
            self.property_projection_manifest_encoded_checksum,
            self.property_projection_manifest_encoded_sha256,
        ) {
            return Err(HawDBError::Storage(
                "manifest property projection metadata is incomplete".to_string(),
            ));
        }
        if self.property_projection_manifest_encoded_len.is_some()
            && self.canonical_manifest_encoded_len.is_none()
        {
            return Err(HawDBError::Storage(
                "manifest property projections require canonical segments".to_string(),
            ));
        }
        if self.property_projection_generation.is_some()
            != self.property_projection_source_commit_epoch.is_some()
        {
            return Err(HawDBError::Storage(
                "manifest property projection generation/epoch binding is incomplete".into(),
            ));
        }
        if let (Some(projection_generation), Some(projection_epoch)) = (
            self.property_projection_generation,
            self.property_projection_source_commit_epoch,
        ) {
            if self.property_projection_manifest_encoded_len.is_none() {
                return Err(HawDBError::Storage(
                    "manifest property projection generation/epoch requires projection metadata"
                        .into(),
                ));
            }
            let graph_generation = self.graph_generation().unwrap_or(self.checkpoint_epoch);
            let graph_epoch = self.graph_source_commit_epoch();
            if projection_generation == 0
                || projection_generation < graph_generation
                || projection_generation > self.checkpoint_epoch
                || projection_epoch < graph_epoch
                || projection_epoch > self.checkpoint_commit_epoch
            {
                return Err(HawDBError::Storage(
                    "manifest property projection generation/epoch lies outside its canonical graph and checkpoint bounds".into(),
                ));
            }
        }
        for (artifact, binding) in [
            (
                "relational row-page",
                self.relational_row_generation_artifacts.map(|binding| {
                    (
                        binding.generation,
                        binding.source_commit_epoch,
                        binding.manifest_artifact.encoded_len,
                    )
                }),
            ),
            (
                "relational overflow",
                self.relational_overflow_generation_artifacts
                    .map(|binding| {
                        (
                            binding.generation,
                            binding.source_commit_epoch,
                            binding.manifest_artifact.encoded_len,
                        )
                    }),
            ),
            (
                "append",
                self.append_generation_artifacts.map(|binding| {
                    (
                        binding.generation,
                        binding.source_commit_epoch,
                        binding.manifest_artifact.encoded_len,
                    )
                }),
            ),
        ] {
            if let Some((generation, source_commit_epoch, manifest_bytes)) = binding {
                if generation == 0 {
                    return Err(HawDBError::Storage(format!(
                        "manifest {artifact} generation must be non-zero"
                    )));
                }
                if generation != self.checkpoint_epoch
                    || source_commit_epoch != self.checkpoint_commit_epoch
                {
                    return Err(HawDBError::Storage(format!(
                        "manifest {artifact} generation/epoch {generation}/{source_commit_epoch} does not match checkpoint {}/{}",
                        self.checkpoint_epoch, self.checkpoint_commit_epoch
                    )));
                }
                if manifest_bytes == 0 {
                    return Err(HawDBError::Storage(format!(
                        "manifest {artifact} generation manifest must not be empty"
                    )));
                }
            }
        }
        if let Some(binding) = self.relational_index_generation_artifacts {
            if binding.generation == 0 {
                return Err(HawDBError::Storage(
                    "manifest relational index generation must be non-zero".to_string(),
                ));
            }
            if binding.generation != self.checkpoint_epoch
                || binding.source_commit_epoch != self.checkpoint_commit_epoch
            {
                return Err(HawDBError::Storage(format!(
                    "manifest relational index generation/epoch {}/{} does not match checkpoint {}/{}",
                    binding.generation,
                    binding.source_commit_epoch,
                    self.checkpoint_epoch,
                    self.checkpoint_commit_epoch,
                )));
            }
            if binding.manifest_artifact.encoded_len == 0 {
                return Err(HawDBError::Storage(
                    "manifest relational index generation manifest must not be empty".to_string(),
                ));
            }
        }
        if self.wal_generation != self.checkpoint_epoch {
            return Err(HawDBError::Storage(format!(
                "manifest WAL generation {} does not match checkpoint epoch {}",
                self.wal_generation, self.checkpoint_epoch
            )));
        }
        match self.checkpoint_generation {
            Some(generation) => {
                if generation != self.checkpoint_epoch {
                    return Err(HawDBError::Storage(format!(
                            "manifest checkpoint generation {generation} does not match checkpoint epoch {}",
                            self.checkpoint_epoch
                        )));
                }
                if self.checkpoint_encoded_len.is_none()
                    || self.checkpoint_encoded_checksum.is_none()
                    || self.checkpoint_encoded_sha256.is_none()
                {
                    return Err(HawDBError::Storage(
                        "manifest checkpoint artifact metadata is incomplete".to_string(),
                    ));
                }
                if self.relational_row_generation_artifacts.is_none()
                    || self.relational_overflow_generation_artifacts.is_none()
                {
                    return Err(HawDBError::Storage(
                        "published checkpoint must bind relational row-page and overflow generations"
                            .to_string(),
                    ));
                }
            }
            None => {
                if self.checkpoint_epoch != 0
                    || self.checkpoint_commit_epoch != 0
                    || self.checkpoint_encoded_len.is_some()
                    || self.checkpoint_encoded_checksum.is_some()
                    || self.checkpoint_encoded_sha256.is_some()
                    || self.canonical_manifest_encoded_len.is_some()
                    || self.canonical_manifest_encoded_checksum.is_some()
                    || self.canonical_manifest_encoded_sha256.is_some()
                    || self.canonical_adjacency_generation_artifacts.is_some()
                    || self.property_spill_manifest_encoded_len.is_some()
                    || self.property_spill_manifest_encoded_checksum.is_some()
                    || self.property_spill_manifest_encoded_sha256.is_some()
                    || self.property_projection_generation.is_some()
                    || self.property_projection_source_commit_epoch.is_some()
                    || self.property_projection_manifest_encoded_len.is_some()
                    || self.property_projection_manifest_encoded_checksum.is_some()
                    || self.property_projection_manifest_encoded_sha256.is_some()
                    || self.relational_row_generation_artifacts.is_some()
                    || self.relational_overflow_generation_artifacts.is_some()
                    || self.relational_index_generation_artifacts.is_some()
                    || self.append_generation_artifacts.is_some()
                {
                    return Err(HawDBError::Storage(
                        "manifest without a checkpoint must describe generation zero".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Self> {
        Self::decode(&fs::read_to_string(path)?)
    }

    pub(crate) fn decode(text: &str) -> Result<Self> {
        let (body, checksum) = split_manifest_checksum(text)?;
        let actual = checksum_bytes(body.as_bytes());
        if checksum != actual {
            return Err(HawDBError::Storage(format!(
                "manifest checksum mismatch: expected {checksum}, got {actual}"
            )));
        }
        let mut lines = body.lines();
        if lines.next() != Some(MANIFEST_HEADER_V1) {
            return Err(HawDBError::Storage(
                "manifest is missing the V1 format header".to_string(),
            ));
        }
        let mut manifest = Self::initial_generation();
        let mut manifest_revision = 1;
        let mut canonical_adjacency = CanonicalAdjacencyGenerationFields::default();
        let mut relational_row = RelationalRootManifestFields::default();
        let mut relational_overflow = RelationalRootManifestFields::default();
        let mut append = RelationalRootManifestFields::default();
        let mut relational_index = RelationalIndexManifestFields::default();
        let mut seen_fields = BTreeSet::new();
        for line in lines {
            let fields = line.split('\t').collect::<Vec<_>>();
            if fields == [""] {
                continue;
            }
            let field = fields[0];
            if !seen_fields.insert(field) {
                return Err(HawDBError::Storage(format!(
                    "manifest has duplicate field: {field}"
                )));
            }
            match fields.as_slice() {
                ["version", version] => {
                    manifest_revision = validate_manifest_storage_version(version)?;
                }
                ["graph_artifact_generation", raw] => {
                    manifest.graph_artifact_generation =
                        parse_optional_u64(raw, "graph artifact generation")?;
                }
                ["graph_artifact_source_commit_epoch", raw] => {
                    manifest.graph_artifact_source_commit_epoch =
                        parse_optional_u64(raw, "graph artifact source commit epoch")?;
                }
                ["checkpoint_generation", raw] => {
                    manifest.checkpoint_generation =
                        parse_optional_u64(raw, "checkpoint generation")?;
                }
                ["checkpoint_encoded_len", raw] => {
                    manifest.checkpoint_encoded_len =
                        parse_optional_u64(raw, "checkpoint encoded length")?;
                }
                ["checkpoint_encoded_checksum", raw] => {
                    manifest.checkpoint_encoded_checksum =
                        parse_optional_u64(raw, "checkpoint encoded checksum")?;
                }
                ["checkpoint_encoded_sha256", raw] => {
                    manifest.checkpoint_encoded_sha256 =
                        parse_optional_sha256(raw, "checkpoint encoded SHA-256")?;
                }
                ["canonical_manifest_encoded_len", raw] => {
                    manifest.canonical_manifest_encoded_len =
                        parse_optional_u64(raw, "canonical manifest encoded length")?;
                }
                ["canonical_manifest_encoded_checksum", raw] => {
                    manifest.canonical_manifest_encoded_checksum =
                        parse_optional_u64(raw, "canonical manifest encoded checksum")?;
                }
                ["canonical_manifest_encoded_sha256", raw] => {
                    manifest.canonical_manifest_encoded_sha256 =
                        parse_optional_sha256(raw, "canonical manifest encoded SHA-256")?;
                }
                ["checkpoint_block_manifest_format_version", raw] => {
                    manifest.checkpoint_block_manifest_format_version =
                        parse_optional_u64(raw, "checkpoint block manifest format version")?
                            .map(|value| {
                                u16::try_from(value).map_err(|_| {
                                    HawDBError::Storage(
                                        "checkpoint block manifest format version exceeds u16"
                                            .to_string(),
                                    )
                                })
                            })
                            .transpose()?;
                }
                ["checkpoint_block_manifest_encoded_len", raw] => {
                    manifest.checkpoint_block_manifest_encoded_len =
                        parse_optional_u64(raw, "checkpoint block manifest encoded length")?;
                }
                ["checkpoint_block_manifest_encoded_sha256", raw] => {
                    manifest.checkpoint_block_manifest_encoded_sha256 =
                        parse_optional_sha256(raw, "checkpoint block manifest SHA-256")?;
                }
                ["canonical_adjacency_generation", raw] => {
                    canonical_adjacency.generation =
                        parse_optional_u64(raw, "canonical adjacency generation")?;
                }
                ["canonical_adjacency_source_commit_epoch", raw] => {
                    canonical_adjacency.source_commit_epoch =
                        parse_optional_u64(raw, "canonical adjacency source commit epoch")?;
                }
                ["canonical_adjacency_relationship_count", raw] => {
                    canonical_adjacency.relationship_count =
                        parse_optional_u64(raw, "canonical adjacency relationship count")?;
                }
                ["canonical_adjacency_entry_count", raw] => {
                    canonical_adjacency.entry_count =
                        parse_optional_u64(raw, "canonical adjacency entry count")?;
                }
                ["canonical_adjacency_artifact_encoded_len", raw] => {
                    canonical_adjacency.artifact_encoded_len =
                        parse_optional_u64(raw, "canonical adjacency artifact encoded length")?;
                }
                ["canonical_adjacency_artifact_encoded_crc32c", raw] => {
                    canonical_adjacency.artifact_encoded_crc32c =
                        parse_optional_u64(raw, "canonical adjacency artifact CRC32C")?;
                }
                ["canonical_adjacency_artifact_encoded_sha256", raw] => {
                    canonical_adjacency.artifact_encoded_sha256 =
                        parse_optional_sha256(raw, "canonical adjacency artifact SHA-256")?;
                }
                ["canonical_adjacency_descriptor_root_encoded_len", raw] => {
                    canonical_adjacency.descriptor_root_encoded_len = parse_optional_u64(
                        raw,
                        "canonical adjacency descriptor root encoded length",
                    )?;
                }
                ["canonical_adjacency_descriptor_root_encoded_crc32c", raw] => {
                    canonical_adjacency.descriptor_root_encoded_crc32c =
                        parse_optional_u64(raw, "canonical adjacency descriptor root CRC32C")?;
                }
                ["canonical_adjacency_descriptor_root_encoded_sha256", raw] => {
                    canonical_adjacency.descriptor_root_encoded_sha256 =
                        parse_optional_sha256(raw, "canonical adjacency descriptor root SHA-256")?;
                }
                ["property_spill_manifest_encoded_len", raw] => {
                    manifest.property_spill_manifest_encoded_len =
                        parse_optional_u64(raw, "property spill manifest encoded length")?;
                }
                ["property_spill_manifest_encoded_checksum", raw] => {
                    manifest.property_spill_manifest_encoded_checksum =
                        parse_optional_u64(raw, "property spill manifest encoded checksum")?;
                }
                ["property_spill_manifest_encoded_sha256", raw] => {
                    manifest.property_spill_manifest_encoded_sha256 =
                        parse_optional_sha256(raw, "property spill manifest encoded SHA-256")?;
                }
                ["property_projection_generation", raw] => {
                    manifest.property_projection_generation =
                        parse_optional_u64(raw, "property projection generation")?;
                }
                ["property_projection_source_commit_epoch", raw] => {
                    manifest.property_projection_source_commit_epoch =
                        parse_optional_u64(raw, "property projection source commit epoch")?;
                }
                ["property_projection_manifest_encoded_len", raw] => {
                    manifest.property_projection_manifest_encoded_len =
                        parse_optional_u64(raw, "property projection manifest encoded length")?;
                }
                ["property_projection_manifest_encoded_checksum", raw] => {
                    manifest.property_projection_manifest_encoded_checksum =
                        parse_optional_u64(raw, "property projection manifest encoded checksum")?;
                }
                ["property_projection_manifest_encoded_sha256", raw] => {
                    manifest.property_projection_manifest_encoded_sha256 =
                        parse_optional_sha256(raw, "property projection manifest encoded SHA-256")?;
                }
                ["relational_row_generation", raw] => {
                    relational_row.generation =
                        parse_optional_u64(raw, "relational row-page generation")?;
                }
                ["relational_row_source_commit_epoch", raw] => {
                    relational_row.source_commit_epoch =
                        parse_optional_u64(raw, "relational row-page source commit epoch")?;
                }
                ["relational_row_root_set_sha256", raw] => {
                    relational_row.root_set_digest =
                        parse_optional_sha256(raw, "relational row-page root-set SHA-256")?;
                }
                ["relational_row_manifest_encoded_len", raw] => {
                    relational_row.manifest_encoded_len =
                        parse_optional_u64(raw, "relational row-page manifest encoded length")?;
                }
                ["relational_row_manifest_encoded_checksum", raw] => {
                    relational_row.manifest_encoded_checksum =
                        parse_optional_u64(raw, "relational row-page manifest encoded checksum")?;
                }
                ["relational_row_manifest_encoded_sha256", raw] => {
                    relational_row.manifest_encoded_sha256 =
                        parse_optional_sha256(raw, "relational row-page manifest encoded SHA-256")?;
                }
                ["relational_overflow_generation", raw] => {
                    relational_overflow.generation =
                        parse_optional_u64(raw, "relational overflow generation")?;
                }
                ["relational_overflow_source_commit_epoch", raw] => {
                    relational_overflow.source_commit_epoch =
                        parse_optional_u64(raw, "relational overflow source commit epoch")?;
                }
                ["relational_overflow_root_set_sha256", raw] => {
                    relational_overflow.root_set_digest =
                        parse_optional_sha256(raw, "relational overflow root-set SHA-256")?;
                }
                ["relational_overflow_manifest_encoded_len", raw] => {
                    relational_overflow.manifest_encoded_len =
                        parse_optional_u64(raw, "relational overflow manifest encoded length")?;
                }
                ["relational_overflow_manifest_encoded_checksum", raw] => {
                    relational_overflow.manifest_encoded_checksum =
                        parse_optional_u64(raw, "relational overflow manifest encoded checksum")?;
                }
                ["relational_overflow_manifest_encoded_sha256", raw] => {
                    relational_overflow.manifest_encoded_sha256 =
                        parse_optional_sha256(raw, "relational overflow manifest encoded SHA-256")?;
                }
                ["append_generation", raw] => {
                    append.generation = parse_optional_u64(raw, "append generation")?;
                }
                ["append_source_commit_epoch", raw] => {
                    append.source_commit_epoch =
                        parse_optional_u64(raw, "append source commit epoch")?;
                }
                ["append_root_set_sha256", raw] => {
                    append.root_set_digest = parse_optional_sha256(raw, "append root-set SHA-256")?;
                }
                ["append_manifest_encoded_len", raw] => {
                    append.manifest_encoded_len =
                        parse_optional_u64(raw, "append manifest encoded length")?;
                }
                ["append_manifest_encoded_checksum", raw] => {
                    append.manifest_encoded_checksum =
                        parse_optional_u64(raw, "append manifest encoded checksum")?;
                }
                ["append_manifest_encoded_sha256", raw] => {
                    append.manifest_encoded_sha256 =
                        parse_optional_sha256(raw, "append manifest encoded SHA-256")?;
                }
                ["relational_index_generation", raw] => {
                    relational_index.generation =
                        parse_optional_u64(raw, "relational index generation")?;
                }
                ["relational_index_source_commit_epoch", raw] => {
                    relational_index.source_commit_epoch =
                        parse_optional_u64(raw, "relational index source commit epoch")?;
                }
                ["relational_index_catalog_schema_sha256", raw] => {
                    relational_index.catalog_schema_digest =
                        parse_optional_sha256(raw, "relational index catalog schema SHA-256")?;
                }
                ["relational_index_root_set_sha256", raw] => {
                    relational_index.root_set_digest =
                        parse_optional_sha256(raw, "relational index root-set SHA-256")?;
                }
                ["relational_index_page_encoded_len", raw] => {
                    relational_index.page_encoded_len =
                        parse_optional_u64(raw, "relational index page encoded length")?;
                }
                ["relational_index_page_encoded_checksum", raw] => {
                    relational_index.page_encoded_checksum =
                        parse_optional_u64(raw, "relational index page encoded checksum")?;
                }
                ["relational_index_page_encoded_sha256", raw] => {
                    relational_index.page_encoded_sha256 =
                        parse_optional_sha256(raw, "relational index page encoded SHA-256")?;
                }
                ["relational_index_manifest_encoded_len", raw] => {
                    relational_index.manifest_encoded_len =
                        parse_optional_u64(raw, "relational index manifest encoded length")?;
                }
                ["relational_index_manifest_encoded_checksum", raw] => {
                    relational_index.manifest_encoded_checksum =
                        parse_optional_u64(raw, "relational index manifest encoded checksum")?;
                }
                ["relational_index_manifest_encoded_sha256", raw] => {
                    relational_index.manifest_encoded_sha256 =
                        parse_optional_sha256(raw, "relational index manifest encoded SHA-256")?;
                }
                ["wal_generation", raw] => {
                    manifest.wal_generation = parse_u64(raw, "WAL generation")?;
                }
                ["checkpoint_epoch", raw] => {
                    manifest.checkpoint_epoch = parse_u64(raw, "checkpoint epoch")?;
                }
                ["checkpoint_commit_epoch", raw] => {
                    manifest.checkpoint_commit_epoch = parse_u64(raw, "checkpoint commit epoch")?;
                }
                ["oldest_reader_commit_epoch", raw] => {
                    manifest.oldest_reader_commit_epoch =
                        parse_optional_u64(raw, "oldest reader commit epoch")?;
                }
                ["safe_reclaim_commit_epoch", raw] => {
                    manifest.safe_reclaim_commit_epoch =
                        parse_u64(raw, "safe reclaim commit epoch")?;
                }
                ["wal_replay_start_lsn", raw] => {
                    manifest.wal_replay_start_lsn = parse_u64(raw, "wal replay start lsn")?;
                }
                ["next_lsn", raw] => {
                    manifest.next_lsn = parse_u64(raw, "manifest next lsn")?;
                }
                ["source_scan_commit_epoch", raw] => {
                    manifest.source_scan_commit_epoch =
                        parse_optional_u64(raw, "source scan commit epoch")?;
                }
                ["source_scan_descriptor_checksum", raw] => {
                    manifest.source_scan_descriptor_checksum =
                        parse_optional_u64(raw, "source scan descriptor checksum")?;
                }
                _ => {
                    return Err(HawDBError::Storage(format!(
                        "invalid manifest line: {line}"
                    )));
                }
            }
        }
        for required in [
            "version",
            "checkpoint_generation",
            "checkpoint_encoded_len",
            "checkpoint_encoded_checksum",
            "checkpoint_encoded_sha256",
            "canonical_manifest_encoded_len",
            "canonical_manifest_encoded_checksum",
            "canonical_manifest_encoded_sha256",
            "canonical_adjacency_generation",
            "canonical_adjacency_source_commit_epoch",
            "canonical_adjacency_relationship_count",
            "canonical_adjacency_entry_count",
            "canonical_adjacency_artifact_encoded_len",
            "canonical_adjacency_artifact_encoded_crc32c",
            "canonical_adjacency_artifact_encoded_sha256",
            "canonical_adjacency_descriptor_root_encoded_len",
            "canonical_adjacency_descriptor_root_encoded_crc32c",
            "canonical_adjacency_descriptor_root_encoded_sha256",
            "property_spill_manifest_encoded_len",
            "property_spill_manifest_encoded_checksum",
            "property_spill_manifest_encoded_sha256",
            "property_projection_manifest_encoded_len",
            "property_projection_manifest_encoded_checksum",
            "property_projection_manifest_encoded_sha256",
            "relational_row_generation",
            "relational_row_source_commit_epoch",
            "relational_row_root_set_sha256",
            "relational_row_manifest_encoded_len",
            "relational_row_manifest_encoded_checksum",
            "relational_row_manifest_encoded_sha256",
            "relational_overflow_generation",
            "relational_overflow_source_commit_epoch",
            "relational_overflow_root_set_sha256",
            "relational_overflow_manifest_encoded_len",
            "relational_overflow_manifest_encoded_checksum",
            "relational_overflow_manifest_encoded_sha256",
            "relational_index_generation",
            "relational_index_source_commit_epoch",
            "relational_index_catalog_schema_sha256",
            "relational_index_root_set_sha256",
            "relational_index_page_encoded_len",
            "relational_index_page_encoded_checksum",
            "relational_index_page_encoded_sha256",
            "relational_index_manifest_encoded_len",
            "relational_index_manifest_encoded_checksum",
            "relational_index_manifest_encoded_sha256",
            "wal_generation",
            "checkpoint_epoch",
            "checkpoint_commit_epoch",
            "oldest_reader_commit_epoch",
            "safe_reclaim_commit_epoch",
            "wal_replay_start_lsn",
            "next_lsn",
            "source_scan_commit_epoch",
            "source_scan_descriptor_checksum",
        ] {
            if !seen_fields.contains(required) {
                return Err(HawDBError::Storage(format!(
                    "manifest is missing required field: {required}"
                )));
            }
        }
        for field in [
            "graph_artifact_generation",
            "graph_artifact_source_commit_epoch",
        ] {
            if (manifest_revision >= 2) != seen_fields.contains(field) {
                return Err(HawDBError::Storage(format!("manifest revision {manifest_revision} has an invalid graph bundle field set: {field}")));
            }
        }
        if manifest_revision >= 2
            && manifest.checkpoint_generation.is_some()
            && (manifest.graph_artifact_generation.is_none()
                || manifest.graph_artifact_source_commit_epoch.is_none())
        {
            return Err(HawDBError::Storage(
                "published v2/v3 manifest requires an explicit graph bundle generation/epoch binding"
                    .into(),
            ));
        }
        for field in [
            "property_projection_generation",
            "property_projection_source_commit_epoch",
        ] {
            if (manifest_revision >= 4) != seen_fields.contains(field) {
                return Err(HawDBError::Storage(format!(
                    "manifest revision {manifest_revision} has an invalid property projection field set: {field}"
                )));
            }
        }
        if manifest_revision >= 4
            && manifest.property_projection_manifest_encoded_len.is_some()
            && (manifest.property_projection_generation.is_none()
                || manifest.property_projection_source_commit_epoch.is_none())
        {
            return Err(HawDBError::Storage(
                "published v4 manifest requires an explicit property projection generation/epoch binding".into(),
            ));
        }
        manifest.relational_row_generation_artifacts = relational_row.finish_row()?;
        manifest.canonical_adjacency_generation_artifacts = canonical_adjacency.finish()?;
        if manifest_revision < 3
            && manifest
                .canonical_adjacency_generation_artifacts
                .is_some_and(|binding| {
                    Some(binding.generation) != manifest.graph_generation()
                        || binding.source_commit_epoch != manifest.graph_source_commit_epoch()
                })
        {
            return Err(HawDBError::Storage(
                "legacy manifest has independent adjacency origins".into(),
            ));
        }
        manifest.relational_overflow_generation_artifacts =
            relational_overflow.finish_overflow()?;
        manifest.relational_index_generation_artifacts = relational_index.finish()?;
        manifest.append_generation_artifacts = append.finish_append()?;
        if manifest.safe_reclaim_commit_epoch == 0 && manifest.checkpoint_commit_epoch > 0 {
            manifest.safe_reclaim_commit_epoch = safe_reclaim_commit_epoch(
                manifest.checkpoint_commit_epoch,
                manifest.oldest_reader_commit_epoch,
            );
        }
        manifest.validate()?;
        Ok(manifest)
    }

    pub(crate) fn encode(&self) -> String {
        let mut body = String::new();
        body.push_str(&format!("{MANIFEST_HEADER_V1}\n"));
        body.push_str(&format!("version\t{MANIFEST_STORAGE_VERSION}\n"));
        body.push_str(&format!(
            "graph_artifact_generation\t{}\n",
            encode_optional_u64(self.graph_generation())
        ));
        body.push_str(&format!(
            "graph_artifact_source_commit_epoch\t{}\n",
            encode_optional_u64(
                self.graph_generation()
                    .map(|_| self.graph_source_commit_epoch())
            )
        ));
        body.push_str(&format!(
            "checkpoint_generation\t{}\n",
            encode_optional_u64(self.checkpoint_generation)
        ));
        body.push_str(&format!(
            "checkpoint_encoded_len\t{}\n",
            encode_optional_u64(self.checkpoint_encoded_len)
        ));
        body.push_str(&format!(
            "checkpoint_encoded_checksum\t{}\n",
            encode_optional_u64(self.checkpoint_encoded_checksum)
        ));
        body.push_str(&format!(
            "checkpoint_encoded_sha256\t{}\n",
            encode_optional_sha256(self.checkpoint_encoded_sha256)
        ));
        body.push_str(&format!(
            "canonical_manifest_encoded_len\t{}\n",
            encode_optional_u64(self.canonical_manifest_encoded_len)
        ));
        body.push_str(&format!(
            "canonical_manifest_encoded_checksum\t{}\n",
            encode_optional_u64(self.canonical_manifest_encoded_checksum)
        ));
        body.push_str(&format!(
            "canonical_manifest_encoded_sha256\t{}\n",
            encode_optional_sha256(self.canonical_manifest_encoded_sha256)
        ));
        if self.checkpoint_block_manifest_format_version.is_some()
            || self.checkpoint_block_manifest_encoded_len.is_some()
            || self.checkpoint_block_manifest_encoded_sha256.is_some()
        {
            body.push_str(&format!(
                "checkpoint_block_manifest_format_version\t{}\n",
                encode_optional_u64(self.checkpoint_block_manifest_format_version.map(u64::from))
            ));
            body.push_str(&format!(
                "checkpoint_block_manifest_encoded_len\t{}\n",
                encode_optional_u64(self.checkpoint_block_manifest_encoded_len)
            ));
            body.push_str(&format!(
                "checkpoint_block_manifest_encoded_sha256\t{}\n",
                encode_optional_sha256(self.checkpoint_block_manifest_encoded_sha256)
            ));
        }
        let canonical_adjacency = self.canonical_adjacency_generation_artifacts;
        body.push_str(&format!(
            "canonical_adjacency_generation\t{}\n",
            encode_optional_u64(canonical_adjacency.map(|binding| binding.generation))
        ));
        body.push_str(&format!(
            "canonical_adjacency_source_commit_epoch\t{}\n",
            encode_optional_u64(canonical_adjacency.map(|binding| binding.source_commit_epoch))
        ));
        body.push_str(&format!(
            "canonical_adjacency_relationship_count\t{}\n",
            encode_optional_u64(canonical_adjacency.map(|binding| binding.relationship_count))
        ));
        body.push_str(&format!(
            "canonical_adjacency_entry_count\t{}\n",
            encode_optional_u64(canonical_adjacency.map(|binding| binding.entry_count))
        ));
        body.push_str(&format!(
            "canonical_adjacency_artifact_encoded_len\t{}\n",
            encode_optional_u64(
                canonical_adjacency.map(|binding| binding.adjacency_artifact.encoded_len)
            )
        ));
        body.push_str(&format!(
            "canonical_adjacency_artifact_encoded_crc32c\t{}\n",
            encode_optional_u64(
                canonical_adjacency.map(|binding| binding.adjacency_artifact.encoded_crc32c)
            )
        ));
        body.push_str(&format!(
            "canonical_adjacency_artifact_encoded_sha256\t{}\n",
            encode_optional_sha256(
                canonical_adjacency.map(|binding| binding.adjacency_artifact.encoded_sha256)
            )
        ));
        body.push_str(&format!(
            "canonical_adjacency_descriptor_root_encoded_len\t{}\n",
            encode_optional_u64(
                canonical_adjacency.map(|binding| binding.descriptor_root_artifact.encoded_len)
            )
        ));
        body.push_str(&format!(
            "canonical_adjacency_descriptor_root_encoded_crc32c\t{}\n",
            encode_optional_u64(
                canonical_adjacency
                    .map(|binding| { u64::from(binding.descriptor_root_artifact.encoded_crc32c) })
            )
        ));
        body.push_str(&format!(
            "canonical_adjacency_descriptor_root_encoded_sha256\t{}\n",
            encode_optional_sha256(
                canonical_adjacency.map(|binding| binding.descriptor_root_artifact.encoded_sha256)
            )
        ));
        body.push_str(&format!(
            "property_spill_manifest_encoded_len\t{}\n",
            encode_optional_u64(self.property_spill_manifest_encoded_len)
        ));
        body.push_str(&format!(
            "property_spill_manifest_encoded_checksum\t{}\n",
            encode_optional_u64(self.property_spill_manifest_encoded_checksum)
        ));
        body.push_str(&format!(
            "property_spill_manifest_encoded_sha256\t{}\n",
            encode_optional_sha256(self.property_spill_manifest_encoded_sha256)
        ));
        body.push_str(&format!(
            "property_projection_generation\t{}\n",
            encode_optional_u64(self.property_projection_generation())
        ));
        body.push_str(&format!(
            "property_projection_source_commit_epoch\t{}\n",
            encode_optional_u64(
                self.property_projection_generation()
                    .map(|_| self.property_projection_source_commit_epoch())
            )
        ));
        body.push_str(&format!(
            "property_projection_manifest_encoded_len\t{}\n",
            encode_optional_u64(self.property_projection_manifest_encoded_len)
        ));
        body.push_str(&format!(
            "property_projection_manifest_encoded_checksum\t{}\n",
            encode_optional_u64(self.property_projection_manifest_encoded_checksum)
        ));
        body.push_str(&format!(
            "property_projection_manifest_encoded_sha256\t{}\n",
            encode_optional_sha256(self.property_projection_manifest_encoded_sha256)
        ));
        let relational_row = self.relational_row_generation_artifacts;
        body.push_str(&format!(
            "relational_row_generation\t{}\n",
            encode_optional_u64(relational_row.map(|binding| binding.generation))
        ));
        body.push_str(&format!(
            "relational_row_source_commit_epoch\t{}\n",
            encode_optional_u64(relational_row.map(|binding| binding.source_commit_epoch))
        ));
        body.push_str(&format!(
            "relational_row_root_set_sha256\t{}\n",
            encode_optional_sha256(relational_row.map(|binding| binding.root_set_digest))
        ));
        body.push_str(&format!(
            "relational_row_manifest_encoded_len\t{}\n",
            encode_optional_u64(
                relational_row.map(|binding| binding.manifest_artifact.encoded_len)
            )
        ));
        body.push_str(&format!(
            "relational_row_manifest_encoded_checksum\t{}\n",
            encode_optional_u64(
                relational_row.map(|binding| u64::from(binding.manifest_artifact.encoded_crc32c))
            )
        ));
        body.push_str(&format!(
            "relational_row_manifest_encoded_sha256\t{}\n",
            encode_optional_sha256(
                relational_row.map(|binding| binding.manifest_artifact.encoded_sha256)
            )
        ));
        let relational_overflow = self.relational_overflow_generation_artifacts;
        body.push_str(&format!(
            "relational_overflow_generation\t{}\n",
            encode_optional_u64(relational_overflow.map(|binding| binding.generation))
        ));
        body.push_str(&format!(
            "relational_overflow_source_commit_epoch\t{}\n",
            encode_optional_u64(relational_overflow.map(|binding| binding.source_commit_epoch))
        ));
        body.push_str(&format!(
            "relational_overflow_root_set_sha256\t{}\n",
            encode_optional_sha256(relational_overflow.map(|binding| binding.root_set_digest))
        ));
        body.push_str(&format!(
            "relational_overflow_manifest_encoded_len\t{}\n",
            encode_optional_u64(
                relational_overflow.map(|binding| binding.manifest_artifact.encoded_len)
            )
        ));
        body.push_str(&format!(
            "relational_overflow_manifest_encoded_checksum\t{}\n",
            encode_optional_u64(
                relational_overflow
                    .map(|binding| u64::from(binding.manifest_artifact.encoded_crc32c))
            )
        ));
        body.push_str(&format!(
            "relational_overflow_manifest_encoded_sha256\t{}\n",
            encode_optional_sha256(
                relational_overflow.map(|binding| binding.manifest_artifact.encoded_sha256)
            )
        ));
        let append = self.append_generation_artifacts;
        body.push_str(&format!(
            "append_generation\t{}\n",
            encode_optional_u64(append.map(|binding| binding.generation))
        ));
        body.push_str(&format!(
            "append_source_commit_epoch\t{}\n",
            encode_optional_u64(append.map(|binding| binding.source_commit_epoch))
        ));
        body.push_str(&format!(
            "append_root_set_sha256\t{}\n",
            encode_optional_sha256(append.map(|binding| binding.root_set_digest))
        ));
        body.push_str(&format!(
            "append_manifest_encoded_len\t{}\n",
            encode_optional_u64(append.map(|binding| binding.manifest_artifact.encoded_len))
        ));
        body.push_str(&format!(
            "append_manifest_encoded_checksum\t{}\n",
            encode_optional_u64(
                append.map(|binding| u64::from(binding.manifest_artifact.encoded_crc32c))
            )
        ));
        body.push_str(&format!(
            "append_manifest_encoded_sha256\t{}\n",
            encode_optional_sha256(append.map(|binding| binding.manifest_artifact.encoded_sha256))
        ));
        let relational_index = self.relational_index_generation_artifacts;
        body.push_str(&format!(
            "relational_index_generation\t{}\n",
            encode_optional_u64(relational_index.map(|binding| binding.generation))
        ));
        body.push_str(&format!(
            "relational_index_source_commit_epoch\t{}\n",
            encode_optional_u64(relational_index.map(|binding| binding.source_commit_epoch))
        ));
        body.push_str(&format!(
            "relational_index_catalog_schema_sha256\t{}\n",
            encode_optional_sha256(relational_index.map(|binding| binding.catalog_schema_digest))
        ));
        body.push_str(&format!(
            "relational_index_root_set_sha256\t{}\n",
            encode_optional_sha256(relational_index.map(|binding| binding.root_set_digest))
        ));
        body.push_str(&format!(
            "relational_index_page_encoded_len\t{}\n",
            encode_optional_u64(relational_index.map(|binding| binding.page_artifact.encoded_len))
        ));
        body.push_str(&format!(
            "relational_index_page_encoded_checksum\t{}\n",
            encode_optional_u64(
                relational_index.map(|binding| binding.page_artifact.encoded_crc32c)
            )
        ));
        body.push_str(&format!(
            "relational_index_page_encoded_sha256\t{}\n",
            encode_optional_sha256(
                relational_index.map(|binding| binding.page_artifact.encoded_sha256)
            )
        ));
        body.push_str(&format!(
            "relational_index_manifest_encoded_len\t{}\n",
            encode_optional_u64(
                relational_index.map(|binding| binding.manifest_artifact.encoded_len)
            )
        ));
        body.push_str(&format!(
            "relational_index_manifest_encoded_checksum\t{}\n",
            encode_optional_u64(
                relational_index.map(|binding| binding.manifest_artifact.encoded_crc32c)
            )
        ));
        body.push_str(&format!(
            "relational_index_manifest_encoded_sha256\t{}\n",
            encode_optional_sha256(
                relational_index.map(|binding| binding.manifest_artifact.encoded_sha256)
            )
        ));
        body.push_str(&format!("wal_generation\t{}\n", self.wal_generation));
        body.push_str(&format!("checkpoint_epoch\t{}\n", self.checkpoint_epoch));
        body.push_str(&format!(
            "checkpoint_commit_epoch\t{}\n",
            self.checkpoint_commit_epoch
        ));
        body.push_str(&format!(
            "oldest_reader_commit_epoch\t{}\n",
            encode_optional_u64(self.oldest_reader_commit_epoch)
        ));
        body.push_str(&format!(
            "safe_reclaim_commit_epoch\t{}\n",
            self.safe_reclaim_commit_epoch
        ));
        body.push_str(&format!(
            "wal_replay_start_lsn\t{}\n",
            self.wal_replay_start_lsn
        ));
        body.push_str(&format!("next_lsn\t{}\n", self.next_lsn));
        body.push_str(&format!(
            "source_scan_commit_epoch\t{}\n",
            encode_optional_u64(self.source_scan_commit_epoch)
        ));
        body.push_str(&format!(
            "source_scan_descriptor_checksum\t{}\n",
            encode_optional_u64(self.source_scan_descriptor_checksum)
        ));
        let checksum = checksum_bytes(body.as_bytes());
        format!("{body}checksum\t{checksum}\n")
    }

    pub fn write(&self, path: &Path) -> Result<()> {
        struct TemporaryFileGuard<'a> {
            path: &'a Path,
            armed: bool,
        }
        impl Drop for TemporaryFileGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let _ = fs::remove_file(self.path);
                }
            }
        }

        let data = self.encode();
        let tmp_path = path.with_extension("hawdb.tmp");
        let mut cleanup = TemporaryFileGuard {
            path: &tmp_path,
            armed: false,
        };
        {
            let mut file = File::create(&tmp_path)?;
            cleanup.armed = true;
            file.write_all(data.as_bytes())?;
            file.sync_all()?;
        }
        #[cfg(any(test, feature = "test-support"))]
        if FAIL_SYNC_AFTER_RENAME.with(|armed| armed.replace(false)) {
            // The rename lands; the parent directory barrier then fails.
            fs::rename(&tmp_path, path)?;
            cleanup.armed = false;
            return Err(std::io::Error::other(
                "injected manifest directory sync failure after rename",
            )
            .into());
        }
        durable_replace_file(&tmp_path, path)?;
        cleanup.armed = false;
        Ok(())
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static FAIL_SYNC_AFTER_RENAME: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Test hook: the next manifest write on this thread renames the new
/// manifest into place and then fails as if its directory sync failed.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn fail_next_manifest_sync_after_rename() {
    FAIL_SYNC_AFTER_RENAME.with(|armed| armed.set(true));
}

pub const STORAGE_VERSION: &str = "hawdb-storage-v1";
/// Only the outer manifest advances; graph/checkpoint payload codecs remain v1.
pub const MANIFEST_STORAGE_VERSION: &str = "hawdb-storage-v4";
/// Oldest outer manifest revision readable by this binary.
pub(crate) const MIN_SUPPORTED_MANIFEST_REVISION: u32 = 1;
/// Outer manifest revision written by this binary (`MANIFEST_STORAGE_VERSION`).
pub(crate) const CURRENT_MANIFEST_REVISION: u32 = 4;

/// Validates a durable manifest's envelope (checksum, header, and `version`
/// line) and returns its numeric `hawdb-storage-v<N>` revision without mutating
/// any files.
///
/// Supported revisions (`1..=CURRENT_MANIFEST_REVISION`) are additionally
/// checked with [`DurableManifest::decode`] so damaged fields fail closed.
/// Intact manifests declaring an unsupported `hawdb-storage-v<N>` revision
/// (such as `v0` or a future `v4+` that may introduce unknown fields) return
/// `Ok(N)` so the caller can classify them as unsupported rather than corrupt.
pub(crate) fn probe_manifest_revision(text: &str) -> Result<u32> {
    let (body, checksum) = split_manifest_checksum(text).map_err(manifest_probe_integrity)?;
    let actual = checksum_bytes(body.as_bytes());
    if checksum != actual {
        return Err(HawDBError::StorageIntegrity(format!(
            "manifest checksum mismatch: expected {checksum}, got {actual}"
        )));
    }
    let mut lines = body.lines();
    if lines.next() != Some(MANIFEST_HEADER_V1) {
        return Err(HawDBError::StorageIntegrity(
            "manifest is missing the V1 format header".to_string(),
        ));
    }
    let mut version_value: Option<&str> = None;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((field, value)) = line.split_once('\t') else {
            return Err(HawDBError::StorageIntegrity(format!(
                "invalid manifest line: {line}"
            )));
        };
        if field == "version" {
            if version_value.is_some() {
                return Err(HawDBError::StorageIntegrity(
                    "manifest has duplicate field: version".to_string(),
                ));
            }
            if value.contains('\t') {
                return Err(HawDBError::StorageIntegrity(format!(
                    "invalid manifest version line: {line}"
                )));
            }
            version_value = Some(value);
        }
    }
    let version = version_value.ok_or_else(|| {
        HawDBError::StorageIntegrity("manifest is missing required field: version".to_string())
    })?;
    let revision = parse_manifest_storage_revision(version)?;
    if (MIN_SUPPORTED_MANIFEST_REVISION..=CURRENT_MANIFEST_REVISION).contains(&revision) {
        DurableManifest::decode(text).map_err(manifest_probe_integrity)?;
    }
    Ok(revision)
}

fn parse_manifest_storage_revision(version: &str) -> Result<u32> {
    let Some(digits) = version.strip_prefix(STORAGE_VERSION_PREFIX) else {
        return Err(HawDBError::StorageIntegrity(format!(
            "malformed storage manifest version: {version}"
        )));
    };
    if digits.is_empty()
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
    {
        return Err(HawDBError::StorageIntegrity(format!(
            "malformed storage manifest version: {version}"
        )));
    }
    digits.parse::<u32>().map_err(|_| {
        HawDBError::StorageIntegrity(format!("storage manifest version exceeds u32: {version}"))
    })
}

fn manifest_probe_integrity(error: HawDBError) -> HawDBError {
    match error {
        HawDBError::Storage(message) => HawDBError::StorageIntegrity(message),
        other => other,
    }
}

fn validate_manifest_storage_version(version: &str) -> Result<u16> {
    if version == MANIFEST_STORAGE_VERSION {
        return Ok(4);
    }
    if version == "hawdb-storage-v3" {
        return Ok(3);
    }
    if version == "hawdb-storage-v2" {
        return Ok(2);
    }
    if version == STORAGE_VERSION {
        return Ok(1);
    }
    match validate_storage_version(version) {
        Err(HawDBError::UnsupportedStorageFormat(
            hawdb_core::StorageFormatError::UnsupportedVersion { format, found, .. },
        )) => Err(HawDBError::UnsupportedStorageFormat(
            hawdb_core::StorageFormatError::UnsupportedVersion {
                format,
                found,
                supported: 4,
            },
        )),
        Err(error) => Err(error),
        Ok(()) => Ok(1),
    }
}
const MANIFEST_HEADER_V1: &str = "HAWDB_MANIFEST_V1";

pub fn safe_reclaim_commit_epoch(
    checkpoint_commit_epoch: u64,
    oldest_reader_commit_epoch: Option<u64>,
) -> u64 {
    oldest_reader_commit_epoch
        .map(|epoch| epoch.saturating_sub(1))
        .unwrap_or(checkpoint_commit_epoch)
}

fn split_manifest_checksum(text: &str) -> Result<(&str, u64)> {
    let Some((body, footer)) = text.rsplit_once("checksum\t") else {
        return Err(HawDBError::Storage(
            "manifest missing checksum footer".to_string(),
        ));
    };
    let checksum = parse_u64(footer.trim(), "manifest checksum")?;
    Ok((body, checksum))
}

fn encode_optional_u64(value: Option<u64>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "none".to_string())
}

fn encode_optional_sha256(value: Option<Sha256Digest>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "none".to_string())
}

fn parse_optional_u64(input: &str, name: &str) -> Result<Option<u64>> {
    if input == "none" {
        Ok(None)
    } else {
        parse_u64(input, name).map(Some)
    }
}

fn parse_optional_sha256(input: &str, name: &str) -> Result<Option<Sha256Digest>> {
    if input == "none" {
        Ok(None)
    } else {
        input.parse().map(Some).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("invalid {name}: {error}"))
            })
        })
    }
}

/// Numeric revision of [`STORAGE_VERSION`], reported by compatibility refusals.
pub const STORAGE_VERSION_REVISION: u16 = 1;
const STORAGE_VERSION_PREFIX: &str = "hawdb-storage-v";

/// Accepts exactly the supported storage version. An intact version string of
/// the `hawdb-storage-v<N>` family written by another release is a typed
/// compatibility refusal naming both revisions; anything else is malformed.
pub fn validate_storage_version(version: &str) -> Result<()> {
    if version == STORAGE_VERSION {
        return Ok(());
    }
    if let Some(found) = version
        .strip_prefix(STORAGE_VERSION_PREFIX)
        .filter(|digits| !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|digits| digits.parse::<u16>().ok())
    {
        return Err(HawDBError::UnsupportedStorageFormat(
            hawdb_core::StorageFormatError::UnsupportedVersion {
                format: hawdb_core::STORAGE_MANIFEST_FORMAT,
                found,
                supported: STORAGE_VERSION_REVISION,
            },
        ));
    }
    Err(HawDBError::Storage(format!(
        "unsupported storage version: {version}; expected {STORAGE_VERSION}"
    )))
}
