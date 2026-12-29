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

//! Atomic generation-1 manifest sealer for offline physical bulk import.

use super::graph::write_atomic_bytes;
use super::{
    GraphBulkOutput, PhysicalBulkImportReport, PhysicalBulkImportStage, RelationalBulkOutput,
    BULK_IMPORT_COMMIT_EPOCH, BULK_IMPORT_GENERATION,
};
use crate::append_table::{
    AppendCheckpointPublicationRequest, AppendPublicationConfig, AppendPublicationState,
    AppendPublisher,
};
use crate::artifact_binding::DurableArtifactMetadata;
use crate::artifact_files::{checkpoint_generation_file, wal_generation_file, MANIFEST_FILE};
use crate::background::CheckpointWorkContext;
use crate::backup::STABLE_ID_MAPPING_FILE;
use crate::checkpoint::{encode_checkpoint_body_with_work_context, CheckpointImage};
use crate::config::DurableCompression;
use crate::durable_manifest::DurableManifest;
use crate::stable_identity::{
    StableIdentityKey, StableIdentityMappingConfig, StableIdentityMappingWriter,
};
use crate::text::envelope::encode_durable_text_with_work_context;
use crate::wal::frame::encode_binary_wal_header;
use hawdb_core::{HawDBError, Result, Uuid};
use std::collections::BTreeMap;

/// Seals completed relational and graph physical outputs into an atomic,
/// power-loss-safe generation-1 HawDB database directory.
pub struct PhysicalBulkImportSealer {
    stage: PhysicalBulkImportStage,
    database_identity: Uuid,
    initial_import_source_fingerprint: Option<String>,
}

impl PhysicalBulkImportSealer {
    pub(crate) fn new(
        stage: PhysicalBulkImportStage,
        database_identity: Uuid,
        initial_import_source_fingerprint: Option<String>,
    ) -> Self {
        Self {
            stage,
            database_identity,
            initial_import_source_fingerprint,
        }
    }

    /// Writes empty generation-1 append and WAL artifacts, `checkpoint.1.hawdb`,
    /// optional `stable-id-mapping.hawdb`, and publishes `manifest.hawdb` last,
    /// followed by atomic directory publication.
    pub fn seal(
        self,
        relational: RelationalBulkOutput,
        graph: GraphBulkOutput,
    ) -> Result<PhysicalBulkImportReport> {
        let dir = self.stage.staging_dir();
        let work = CheckpointWorkContext::default();

        // 1. Empty generation-1 append-table binding.
        let empty_schemas = BTreeMap::new();
        let empty_watermarks = BTreeMap::new();
        let append_report = AppendPublisher::publish_checkpoint_with_work_context(
            AppendCheckpointPublicationRequest {
                directory: dir,
                generation: BULK_IMPORT_GENERATION,
                source_commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
                previous: None,
                state: AppendPublicationState::new(&empty_schemas, &empty_watermarks),
                rows: &[],
                config: AppendPublicationConfig::default(),
            },
            &work,
        )
        .map_err(HawDBError::from_storage_error)?;

        // 2. Checkpoint metadata (`checkpoint.1.hawdb`).
        let empty_projected = BTreeMap::new();
        let image = CheckpointImage {
            catalog: &graph.catalog,
            commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
            next_node_id: graph.next_node_id,
            next_rel_id: graph.next_rel_id,
            search_projection_change_log_start_epoch: BULK_IMPORT_COMMIT_EPOCH,
            search_projection_graph_changes: &[],
            capture_relationship_search_changes: false,
            search_projection_relationship_change_log_start_epoch: BULK_IMPORT_COMMIT_EPOCH,
            search_projection_relationship_changes: &[],
            statistics: &graph.statistics,
            projected_graphs: &empty_projected,
            initial_import_source_fingerprint: self.initial_import_source_fingerprint.as_deref(),
            search_projection_database_identity: Some(self.database_identity),
            relational_checkpoint: None,
        };
        let mut checkpoint_body = encode_checkpoint_body_with_work_context(
            &image,
            BULK_IMPORT_GENERATION,
            std::iter::empty(),
            &work,
        )?;
        let checksum = work
            .checksum(checkpoint_body.as_bytes())
            .map_err(HawDBError::from_storage_error)?;
        checkpoint_body.push_str(&format!("checksum\t{checksum}\n"));
        let checkpoint_encoded = encode_durable_text_with_work_context(
            &checkpoint_body,
            DurableCompression::default(),
            &work,
        )?;
        let checkpoint_meta = DurableArtifactMetadata::for_bytes(&checkpoint_encoded);
        write_atomic_bytes(
            &dir.join(checkpoint_generation_file(BULK_IMPORT_GENERATION)),
            &checkpoint_encoded,
        )?;

        // 3. Empty binary generation-1 WAL (`wal.1.hawdb`).
        let wal_header = encode_binary_wal_header(BULK_IMPORT_GENERATION, BULK_IMPORT_COMMIT_EPOCH);
        write_atomic_bytes(
            &dir.join(wal_generation_file(BULK_IMPORT_GENERATION)),
            &wal_header,
        )?;

        // 4. Optional stable-ID mapping (`stable-id-mapping.hawdb`).
        if !graph.stable_ids.node_stable_ids.is_empty()
            || !graph.stable_ids.relationship_stable_ids.is_empty()
        {
            let entries = graph
                .stable_ids
                .node_stable_ids
                .iter()
                .map(|(id, value)| (StableIdentityKey::node(id.0), value))
                .chain(
                    graph
                        .stable_ids
                        .relationship_stable_ids
                        .iter()
                        .map(|(id, value)| (StableIdentityKey::relationship(id.0), value)),
                );
            StableIdentityMappingWriter::publish(
                &dir.join(STABLE_ID_MAPPING_FILE),
                BULK_IMPORT_COMMIT_EPOCH,
                entries,
                StableIdentityMappingConfig::default(),
            )
            .map_err(HawDBError::from_storage_error)?;
        }

        // 5. Generation-1 DurableManifest (`manifest.hawdb`) — published LAST.
        let manifest = DurableManifest {
            graph_artifact_generation: Some(BULK_IMPORT_GENERATION),
            graph_artifact_source_commit_epoch: Some(BULK_IMPORT_COMMIT_EPOCH),
            checkpoint_generation: Some(BULK_IMPORT_GENERATION),
            checkpoint_encoded_len: Some(checkpoint_meta.encoded_len),
            checkpoint_encoded_checksum: Some(checkpoint_meta.encoded_checksum),
            checkpoint_encoded_sha256: Some(checkpoint_meta.encoded_sha256),
            canonical_manifest_encoded_len: Some(graph.canonical_manifest.encoded_len),
            canonical_manifest_encoded_checksum: Some(graph.canonical_manifest.encoded_checksum),
            canonical_manifest_encoded_sha256: Some(graph.canonical_manifest.encoded_sha256),
            checkpoint_block_manifest_format_version: None,
            checkpoint_block_manifest_encoded_len: None,
            checkpoint_block_manifest_encoded_sha256: None,
            canonical_adjacency_generation_artifacts: Some(graph.canonical_adjacency),
            property_spill_manifest_encoded_len: Some(graph.property_spill_manifest.encoded_len),
            property_spill_manifest_encoded_checksum: Some(
                graph.property_spill_manifest.encoded_checksum,
            ),
            property_spill_manifest_encoded_sha256: Some(
                graph.property_spill_manifest.encoded_sha256,
            ),
            property_projection_generation: Some(BULK_IMPORT_GENERATION),
            property_projection_source_commit_epoch: Some(BULK_IMPORT_COMMIT_EPOCH),
            property_projection_manifest_encoded_len: Some(
                graph.property_projection_manifest.encoded_len,
            ),
            property_projection_manifest_encoded_checksum: Some(
                graph.property_projection_manifest.encoded_checksum,
            ),
            property_projection_manifest_encoded_sha256: Some(
                graph.property_projection_manifest.encoded_sha256,
            ),
            relational_row_generation_artifacts: Some(relational.row_artifacts),
            relational_overflow_generation_artifacts: Some(relational.overflow_artifacts),
            relational_index_generation_artifacts: Some(relational.index_artifacts),
            append_generation_artifacts: Some(append_report.generation_artifacts),
            wal_generation: BULK_IMPORT_GENERATION,
            checkpoint_epoch: BULK_IMPORT_GENERATION,
            checkpoint_commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
            oldest_reader_commit_epoch: None,
            safe_reclaim_commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
            wal_replay_start_lsn: BULK_IMPORT_COMMIT_EPOCH,
            next_lsn: BULK_IMPORT_COMMIT_EPOCH,
            source_scan_commit_epoch: None,
            source_scan_descriptor_checksum: None,
        };
        manifest.validate()?;
        manifest.write(&dir.join(MANIFEST_FILE))?;

        // 6. Sync staging directory and publish atomically.
        self.stage.publish()?;

        Ok(PhysicalBulkImportReport {
            generation: BULK_IMPORT_GENERATION,
            commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
            database_identity: self.database_identity,
            relational_tables: relational.tables,
            graph: graph.summary,
            overflow_extent_count: relational.overflow_extent_count,
            overflow_extent_bytes: relational.overflow_extent_bytes,
            index_root_count: relational.index_root_count,
        })
    }
}
