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

use super::{
    with_tmp_extension, GraphBulkOutput, PhysicalBulkImportReport, PhysicalBulkImportStage,
    RelationalBulkOutput, BULK_IMPORT_COMMIT_EPOCH, BULK_IMPORT_GENERATION,
};
use crate::append_table::{
    append_generation_manifest_file, append_segment_file, AppendCheckpointPublicationRequest,
    AppendPublicationConfig, AppendPublicationState, AppendPublisher,
};
use crate::artifact_binding::DurableArtifactMetadata;
use crate::artifact_files::{checkpoint_generation_file, wal_generation_file};
use crate::background::CheckpointWorkContext;
use crate::checkpoint::{encode_checkpoint_body_with_work_context, CheckpointImage};
use crate::config::DurableCompression;
use crate::durable_manifest::DurableManifest;
use crate::text::envelope::encode_durable_text_with_work_context;
use crate::wal::frame::encode_binary_wal_header;
use hawdb_core::{HawDBError, Result, Uuid};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Seals completed relational and graph physical outputs into an atomic,
/// power-loss-safe generation-1 HawDB database directory.
pub struct PhysicalBulkImportSealer {
    stage: Arc<PhysicalBulkImportStage>,
    database_identity: Uuid,
    initial_import_source_fingerprint: Option<String>,
}

impl PhysicalBulkImportSealer {
    pub(crate) fn new(
        stage: Arc<PhysicalBulkImportStage>,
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
    /// optional `stable_ids.hawdb`, and publishes `manifest.hawdb` last,
    /// followed by atomic directory publication.
    pub fn seal(
        self,
        relational: RelationalBulkOutput,
        graph: GraphBulkOutput,
    ) -> Result<PhysicalBulkImportReport> {
        if !Arc::ptr_eq(&self.stage, &relational.stage) || !Arc::ptr_eq(&self.stage, &graph.stage) {
            return Err(HawDBError::Storage(
                "physical bulk import sealer received outputs from a different session".to_string(),
            ));
        }
        let RelationalBulkOutput {
            stage: rel_stage,
            overflow_artifacts,
            row_artifacts,
            index_artifacts,
            overflow_extent_count,
            overflow_extent_bytes,
            index_root_count,
            tables,
        } = relational;
        let GraphBulkOutput {
            stage: graph_stage,
            catalog,
            next_node_id,
            next_rel_id,
            statistics,
            canonical_manifest,
            property_spill_manifest,
            canonical_adjacency,
            property_projection_manifest,
            summary,
        } = graph;
        drop(rel_stage);
        drop(graph_stage);

        let dir = self.stage.staging_dir();
        let work = CheckpointWorkContext::default();

        // 1. Empty generation-1 append-table binding.
        let empty_schemas = BTreeMap::new();
        let empty_watermarks = BTreeMap::new();
        let append_file = append_segment_file(BULK_IMPORT_GENERATION);
        let append_manifest = append_generation_manifest_file(BULK_IMPORT_GENERATION);
        let append_tmp = with_tmp_extension(&append_file);
        let append_manifest_tmp = with_tmp_extension(&append_manifest);
        let append_report = self.stage.run_tracked_artifacts(
            &[
                &append_file,
                &append_manifest,
                &append_tmp,
                &append_manifest_tmp,
            ],
            || {
                AppendPublisher::publish_checkpoint_with_work_context(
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
                .map_err(HawDBError::from_storage_error)
            },
        )?;

        // 2. Checkpoint metadata (`checkpoint.1.hawdb`).
        let empty_projected = BTreeMap::new();
        let image = CheckpointImage {
            catalog: &catalog,
            commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
            next_node_id,
            next_rel_id,
            search_projection_change_log_start_epoch: BULK_IMPORT_COMMIT_EPOCH,
            search_projection_graph_changes: &[],
            capture_relationship_search_changes: false,
            search_projection_relationship_change_log_start_epoch: BULK_IMPORT_COMMIT_EPOCH,
            search_projection_relationship_changes: &[],
            statistics: &statistics,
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
        self.stage.write_atomic_artifact(
            &checkpoint_generation_file(BULK_IMPORT_GENERATION),
            &checkpoint_encoded,
        )?;

        // 3. Empty binary generation-1 WAL (`wal.1.hawdb`).
        let wal_header = encode_binary_wal_header(BULK_IMPORT_GENERATION, BULK_IMPORT_COMMIT_EPOCH);
        self.stage
            .write_atomic_artifact(&wal_generation_file(BULK_IMPORT_GENERATION), &wal_header)?;

        // 4. Generation-1 DurableManifest (`manifest.hawdb`) — published LAST
        //    after syncing all sibling artifacts (including any streamed
        //    `stable_ids.hawdb`) in the staging directory.
        let manifest = DurableManifest {
            graph_artifact_generation: Some(BULK_IMPORT_GENERATION),
            graph_artifact_source_commit_epoch: Some(BULK_IMPORT_COMMIT_EPOCH),
            checkpoint_generation: Some(BULK_IMPORT_GENERATION),
            checkpoint_encoded_len: Some(checkpoint_meta.encoded_len),
            checkpoint_encoded_checksum: Some(checkpoint_meta.encoded_checksum),
            checkpoint_encoded_sha256: Some(checkpoint_meta.encoded_sha256),
            canonical_manifest_encoded_len: Some(canonical_manifest.encoded_len),
            canonical_manifest_encoded_checksum: Some(canonical_manifest.encoded_checksum),
            canonical_manifest_encoded_sha256: Some(canonical_manifest.encoded_sha256),
            checkpoint_block_manifest_format_version: None,
            checkpoint_block_manifest_encoded_len: None,
            checkpoint_block_manifest_encoded_sha256: None,
            canonical_adjacency_generation_artifacts: Some(canonical_adjacency),
            property_spill_manifest_encoded_len: Some(property_spill_manifest.encoded_len),
            property_spill_manifest_encoded_checksum: Some(
                property_spill_manifest.encoded_checksum,
            ),
            property_spill_manifest_encoded_sha256: Some(property_spill_manifest.encoded_sha256),
            property_projection_generation: Some(BULK_IMPORT_GENERATION),
            property_projection_source_commit_epoch: Some(BULK_IMPORT_COMMIT_EPOCH),
            property_projection_manifest_encoded_len: Some(
                property_projection_manifest.encoded_len,
            ),
            property_projection_manifest_encoded_checksum: Some(
                property_projection_manifest.encoded_checksum,
            ),
            property_projection_manifest_encoded_sha256: Some(
                property_projection_manifest.encoded_sha256,
            ),
            relational_row_generation_artifacts: Some(row_artifacts),
            relational_overflow_generation_artifacts: Some(overflow_artifacts),
            relational_index_generation_artifacts: Some(index_artifacts),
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
        self.stage.publish_manifest(&manifest)?;

        Ok(PhysicalBulkImportReport {
            generation: BULK_IMPORT_GENERATION,
            commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
            database_identity: self.database_identity,
            relational_tables: tables,
            graph: summary,
            overflow_extent_count,
            overflow_extent_bytes,
            index_root_count,
        })
    }
}
