// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::{
    CanonicalAdjacencyCheckpointArtifacts, DerivedArtifactBuildConfig, DurableArtifactMetadata,
    DurableStore,
};
use crate::store::Catalog;

#[derive(Clone, Copy)]
pub(in crate::store) struct GraphDataCheckpointArtifacts {
    pub(in crate::store) canonical_manifest: DurableArtifactMetadata,
    pub(in crate::store) checkpoint_block_manifest:
        Option<hawdb_storage::immutable_object::ObjectReference>,
    pub(in crate::store) property_spill_manifest: DurableArtifactMetadata,
}

#[derive(Clone, Copy)]
pub(in crate::store) struct GraphBundleCheckpointArtifacts {
    pub(in crate::store) data: GraphDataCheckpointArtifacts,
    pub(in crate::store) adjacency: CanonicalAdjacencyCheckpointArtifacts,
    pub(in crate::store) property_projection_manifest: DurableArtifactMetadata,
}

impl DurableStore {
    pub(in crate::store) fn graph_generation(&self) -> u64 {
        self.graph_artifact_generation
    }

    pub(in crate::store) fn adjacency_generation(&self) -> u64 {
        self.canonical_adjacency_generation_artifacts
            .map_or(self.checkpoint_epoch, |binding| binding.generation)
    }

    pub(in crate::store) fn property_projection_generation(&self) -> u64 {
        self.property_projection_generation
            .unwrap_or(self.graph_artifact_generation)
    }

    pub(in crate::store) fn property_projection_source_commit_epoch(&self) -> u64 {
        self.property_projection_source_commit_epoch
            .unwrap_or(self.graph_artifact_source_commit_epoch)
    }

    /// Reuses canonical segments and property spill when neither graph data
    /// nor structural graph schema (labels, relationship types, tables,
    /// property descriptors) changed since the last checkpoint. Index-only and
    /// constraint-only DDL leave canonical records and property spill intact.
    pub(in crate::store) fn reusable_graph_data(
        &self,
        catalog: &Catalog,
        graph_data_change_commit_epoch: u64,
        config: DerivedArtifactBuildConfig,
    ) -> Option<GraphDataCheckpointArtifacts> {
        if self.checkpoint_epoch == 0
            || graph_data_change_commit_epoch > self.checkpoint_commit_epoch
            || !self
                .checkpoint_graph_catalog
                .as_ref()?
                .eq_excluding_indexes_and_constraints(catalog)
            || config.adjacency != Default::default()
            || self.canonical_segments.is_none()
        {
            return None;
        }
        Some(GraphDataCheckpointArtifacts {
            canonical_manifest: DurableArtifactMetadata {
                encoded_len: self.canonical_manifest_encoded_len?,
                encoded_checksum: self.canonical_manifest_encoded_checksum?,
                encoded_sha256: self.canonical_manifest_encoded_sha256?,
            },
            checkpoint_block_manifest: self.checkpoint_block_manifest,
            property_spill_manifest: DurableArtifactMetadata {
                encoded_len: self.property_spill_manifest_encoded_len?,
                encoded_checksum: self.property_spill_manifest_encoded_checksum?,
                encoded_sha256: self.property_spill_manifest_encoded_sha256?,
            },
        })
    }

    pub(in crate::store) fn reusable_adjacency(
        &self,
        catalog: &Catalog,
        adjacency_change_commit_epoch: u64,
        config: DerivedArtifactBuildConfig,
    ) -> Option<CanonicalAdjacencyCheckpointArtifacts> {
        if self.checkpoint_epoch == 0
            || adjacency_change_commit_epoch > self.checkpoint_commit_epoch
            || !self
                .checkpoint_graph_catalog
                .as_ref()?
                .eq_excluding_indexes_and_constraints(catalog)
            || config.adjacency != Default::default()
            || self.canonical_adjacency.is_none()
        {
            return None;
        }
        Some(CanonicalAdjacencyCheckpointArtifacts {
            generation: self.canonical_adjacency_generation_artifacts?,
        })
    }

    pub(in crate::store) fn reusable_graph_bundle(
        &self,
        catalog: &Catalog,
        property_projection_change_commit_epoch: u64,
        config: DerivedArtifactBuildConfig,
    ) -> Option<GraphBundleCheckpointArtifacts> {
        // Compare against the last checkpoint, not the bundle's older source
        // epoch: reopening conservatively advances the graph-change fence.
        // Comparing the catalog modulo constraints catches direct non-WAL
        // structural and index edits while allowing constraint-only DDL to
        // reuse the projection as well.
        if self.checkpoint_epoch == 0
            || property_projection_change_commit_epoch > self.checkpoint_commit_epoch
            || !self
                .checkpoint_graph_catalog
                .as_ref()?
                .eq_excluding_constraints(catalog)
            || config.adjacency != Default::default()
            || config.property_projection != Default::default()
            || self.canonical_segments.is_none()
            || self.canonical_adjacency.is_none()
            || self.persistent_property_projection.is_none()
        {
            return None;
        }
        Some(GraphBundleCheckpointArtifacts {
            data: GraphDataCheckpointArtifacts {
                canonical_manifest: DurableArtifactMetadata {
                    encoded_len: self.canonical_manifest_encoded_len?,
                    encoded_checksum: self.canonical_manifest_encoded_checksum?,
                    encoded_sha256: self.canonical_manifest_encoded_sha256?,
                },
                checkpoint_block_manifest: self.checkpoint_block_manifest,
                property_spill_manifest: DurableArtifactMetadata {
                    encoded_len: self.property_spill_manifest_encoded_len?,
                    encoded_checksum: self.property_spill_manifest_encoded_checksum?,
                    encoded_sha256: self.property_spill_manifest_encoded_sha256?,
                },
            },
            adjacency: CanonicalAdjacencyCheckpointArtifacts {
                generation: self.canonical_adjacency_generation_artifacts?,
            },
            property_projection_manifest: DurableArtifactMetadata {
                encoded_len: self.property_projection_manifest_encoded_len?,
                encoded_checksum: self.property_projection_manifest_encoded_checksum?,
                encoded_sha256: self.property_projection_manifest_encoded_sha256?,
            },
        })
    }
}
