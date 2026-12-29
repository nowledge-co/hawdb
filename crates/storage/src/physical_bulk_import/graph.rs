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

//! Streaming graph physical bulk writer: canonical segments, property spill,
//! canonical adjacency, persistent property projections, and basic statistics.

use super::{
    OrderIndependentDigest, PhysicalGraphImportSummary, BULK_IMPORT_COMMIT_EPOCH,
    BULK_IMPORT_GENERATION,
};
use crate::artifact_binding::DurableArtifactMetadata;
use crate::artifact_files::{
    canonical_adjacency_artifact_generation_file, canonical_artifact_generation_file,
    canonical_manifest_generation_file, property_projection_artifact_generation_file,
    property_projection_manifest_generation_file, property_spill_artifact_generation_file,
    property_spill_manifest_generation_file,
};
use crate::background::CheckpointWorkContext;
use crate::cache::{ManifestGeneration, SegmentCache, StoreId};
use crate::canonical::{
    CanonicalPreparation, CanonicalSegmentConfig, CanonicalSegmentManifest, CanonicalSegmentReader,
    CheckpointCanonicalIterator,
};
use crate::canonical_adjacency::{
    canonical_adjacency_descriptor_page_file, canonical_adjacency_descriptor_root_file,
    CanonicalAdjacencyError, CanonicalAdjacencyGenerationArtifacts, CanonicalAdjacencyWriter,
};
use crate::derived_repair::DerivedArtifactBuildConfig;
use crate::durability::durable_replace_file;
use crate::file_io::{self as fs, OpenOptions};
use crate::graph_descriptor_page::GraphDescriptorKind;
use crate::graph_descriptor_tree::{GraphDescriptorTreeBuildConfig, GraphDescriptorTreePaths};
use crate::graph_overlay::CheckpointRecordRef;
use crate::projection::StoreStableIdMapping;
use crate::property_projection::{
    persistent_composite_property_identity, property_projection_descriptor_page_file,
    property_projection_descriptor_root_file, CheckpointPropertyProjectionRecord,
    PersistentPropertyProjectionDefinition, PersistentPropertyProjectionDescriptorTree,
    PersistentPropertyProjectionError, PersistentPropertyProjectionKind,
    PersistentPropertyProjectionWriter,
};
use crate::property_spill::{
    property_spill_descriptor_page_file, property_spill_descriptor_root_file,
    PersistentPropertySpillDescriptorTree, PropertySpillConfig, PropertySpillReader,
    PropertySpillWriteOptions,
};
use crate::statistics::graph_statistics_from_basic;
use crate::{NodeId, NodeRecord, RelId, RelRecord};
use hawdb_core::{
    BasicGraphStatistics, Catalog, GraphStatistics, HawDBError, IndexKind, LabelId, RelTypeId,
    Result, Value,
};
use hawdb_integrity::IntegrityHasher;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Completed graph generation-1 physical artifacts ready for manifest sealing.
#[derive(Debug)]
pub struct GraphBulkOutput {
    pub(crate) catalog: Catalog,
    pub(crate) next_node_id: u64,
    pub(crate) next_rel_id: u64,
    pub(crate) statistics: GraphStatistics,
    pub(crate) canonical_manifest: DurableArtifactMetadata,
    pub(crate) property_spill_manifest: DurableArtifactMetadata,
    pub(crate) canonical_adjacency: CanonicalAdjacencyGenerationArtifacts,
    pub(crate) property_projection_manifest: DurableArtifactMetadata,
    pub(crate) stable_ids: StoreStableIdMapping,
    pub(crate) summary: PhysicalGraphImportSummary,
}

/// Streams nodes and relationships directly into generation-1 canonical
/// segments, adjacency lists, and persistent property projections without WAL
/// or Graph Delta accumulation.
pub struct GraphBulkWriter {
    directory: PathBuf,
    catalog: Catalog,
    canonical: CanonicalPreparation,
    work: CheckpointWorkContext,
    derived_config: DerivedArtifactBuildConfig,
    label_counts: BTreeMap<LabelId, u64>,
    rel_type_counts: BTreeMap<RelTypeId, u64>,
    next_node_id: u64,
    next_rel_id: u64,
    nodes_finished: bool,
    nodes_by_label: BTreeMap<String, u64>,
    rels_by_type: BTreeMap<String, u64>,
    node_digest: OrderIndependentDigest,
    rel_digest: OrderIndependentDigest,
    relationship_property_indexes: BTreeSet<(RelTypeId, String)>,
    stable_ids: StoreStableIdMapping,
}

impl GraphBulkWriter {
    pub(crate) fn create(
        directory: PathBuf,
        catalog: Catalog,
        derived_config: DerivedArtifactBuildConfig,
    ) -> Result<Self> {
        fs::create_dir_all(&directory)?;
        let canonical_path =
            directory.join(canonical_artifact_generation_file(BULK_IMPORT_GENERATION));
        let spill_path = directory.join(property_spill_artifact_generation_file(
            BULK_IMPORT_GENERATION,
        ));
        let spill_tree = PersistentPropertySpillDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                directory.join(property_spill_descriptor_page_file(BULK_IMPORT_GENERATION)),
                directory.join(property_spill_descriptor_root_file(BULK_IMPORT_GENERATION)),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let canonical = CanonicalPreparation::checkpoint(
            &canonical_path,
            ManifestGeneration(BULK_IMPORT_GENERATION),
            PropertySpillWriteOptions {
                artifact_path: &spill_path,
                source_commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
                config: PropertySpillConfig::default(),
                descriptor_tree: spill_tree,
            },
        );
        Ok(Self {
            directory,
            catalog,
            canonical,
            work: CheckpointWorkContext::default(),
            derived_config,
            label_counts: BTreeMap::new(),
            rel_type_counts: BTreeMap::new(),
            next_node_id: 1,
            next_rel_id: 1,
            nodes_finished: false,
            nodes_by_label: BTreeMap::new(),
            rels_by_type: BTreeMap::new(),
            node_digest: OrderIndependentDigest::default(),
            rel_digest: OrderIndependentDigest::default(),
            relationship_property_indexes: BTreeSet::new(),
            stable_ids: StoreStableIdMapping::default(),
        })
    }

    /// Registers an optional relationship property projection to be built into
    /// generation-1 persistent property indexes at seal.
    pub fn register_relationship_property_index(
        &mut self,
        rel_type: &str,
        property: &str,
    ) -> Result<()> {
        let rel_type_id = self.catalog.get_or_create_rel_type(rel_type);
        self.relationship_property_indexes
            .insert((rel_type_id, property.to_string()));
        Ok(())
    }

    /// Streams one node directly into canonical storage and returns its
    /// assigned `NodeId`. Must be called before any relationships are pushed.
    pub fn push_node(
        &mut self,
        labels: &[&str],
        properties: BTreeMap<String, Value>,
    ) -> Result<NodeId> {
        self.push_node_with_stable_id(labels, properties, None)
    }

    /// Streams one node with an optional stable-ID mapping entry.
    pub fn push_node_with_stable_id(
        &mut self,
        labels: &[&str],
        properties: BTreeMap<String, Value>,
        stable_id: Option<Value>,
    ) -> Result<NodeId> {
        if self.nodes_finished {
            return Err(HawDBError::Storage(
                "cannot push nodes after finish_nodes() or push_relationship()".to_string(),
            ));
        }
        let id = NodeId(self.next_node_id);
        self.next_node_id = self
            .next_node_id
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("node id overflow".to_string()))?;

        let mut label_ids = BTreeSet::new();
        let mut label_names = Vec::with_capacity(labels.len());
        for &label in labels {
            let lid = self.catalog.get_or_create_label(label);
            if label_ids.insert(lid) {
                label_names.push(label);
                *self.nodes_by_label.entry(label.to_string()).or_insert(0) += 1;
            }
        }
        label_names.sort_unstable();
        self.node_digest
            .add_digest(hash_graph_node(&label_names, &properties));

        let node = NodeRecord {
            id,
            labels: label_ids,
            properties,
        };
        for &lid in &node.labels {
            *self.label_counts.entry(lid).or_insert(0) += 1;
        }
        self.canonical
            .append_node(&node, &self.work)
            .map_err(HawDBError::from_storage_error)?;
        if let Some(stable) = stable_id {
            self.stable_ids.node_stable_ids.insert(id, stable);
        }
        Ok(id)
    }

    /// Marks the end of the node stream before pushing relationships.
    pub fn finish_nodes(&mut self) -> Result<()> {
        if !self.nodes_finished {
            self.canonical
                .finish_nodes(&self.work)
                .map_err(HawDBError::from_storage_error)?;
            self.nodes_finished = true;
        }
        Ok(())
    }

    /// Streams one relationship directly into canonical storage and returns its
    /// assigned `RelId`. Automatically finalizes the node stream on first call.
    pub fn push_relationship(
        &mut self,
        source: NodeId,
        target: NodeId,
        rel_type: &str,
        properties: BTreeMap<String, Value>,
    ) -> Result<RelId> {
        self.push_relationship_with_stable_id(source, target, rel_type, properties, None)
    }

    /// Streams one relationship with an optional stable-ID mapping entry.
    pub fn push_relationship_with_stable_id(
        &mut self,
        source: NodeId,
        target: NodeId,
        rel_type: &str,
        properties: BTreeMap<String, Value>,
        stable_id: Option<Value>,
    ) -> Result<RelId> {
        self.finish_nodes()?;
        if source.0 == 0 || source.0 >= self.next_node_id {
            return Err(HawDBError::Storage(format!(
                "relationship source node {} does not exist",
                source.0
            )));
        }
        if target.0 == 0 || target.0 >= self.next_node_id {
            return Err(HawDBError::Storage(format!(
                "relationship target node {} does not exist",
                target.0
            )));
        }
        let id = RelId(self.next_rel_id);
        self.next_rel_id = self
            .next_rel_id
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("relationship id overflow".to_string()))?;
        let rel_type_id = self.catalog.get_or_create_rel_type(rel_type);
        *self.rels_by_type.entry(rel_type.to_string()).or_insert(0) += 1;
        self.rel_digest.add_digest(hash_graph_relationship(
            source,
            target,
            rel_type,
            &properties,
        ));

        let relationship = RelRecord {
            id,
            source,
            target,
            rel_type: rel_type_id,
            properties,
        };
        *self.rel_type_counts.entry(rel_type_id).or_insert(0) += 1;
        self.canonical
            .append_relationship(&relationship, &self.work)
            .map_err(HawDBError::from_storage_error)?;
        if let Some(stable) = stable_id {
            self.stable_ids.relationship_stable_ids.insert(id, stable);
        }
        Ok(id)
    }

    /// Finishes canonical segments, builds canonical adjacency and persistent
    /// property projections in a single read pass over canonical segments.
    pub fn finish(mut self) -> Result<GraphBulkOutput> {
        self.finish_nodes()?;
        let (canonical_manifest, spill_output) = self
            .canonical
            .finish(&self.work)
            .map_err(HawDBError::from_storage_error)?;

        let canonical_encoded = canonical_manifest
            .encode_with_work_context(&self.work)
            .map_err(HawDBError::from_storage_error)?;
        let canonical_meta = DurableArtifactMetadata::for_bytes(canonical_encoded.as_bytes());
        write_atomic_bytes(
            &self
                .directory
                .join(canonical_manifest_generation_file(BULK_IMPORT_GENERATION)),
            canonical_encoded.as_bytes(),
        )?;

        let spill_manifest = spill_output.manifest;
        let spill_encoded = spill_manifest
            .encode()
            .map_err(HawDBError::from_storage_error)?;
        let spill_meta = DurableArtifactMetadata::for_bytes(spill_encoded.as_bytes());
        write_atomic_bytes(
            &self.directory.join(property_spill_manifest_generation_file(
                BULK_IMPORT_GENERATION,
            )),
            spill_encoded.as_bytes(),
        )?;

        // Open the freshly written canonical segments once to feed adjacency
        // and persistent property projection builders in bounded RAM.
        let decoded_canonical = CanonicalSegmentManifest::decode(&canonical_encoded)
            .map_err(HawDBError::from_storage_error)?;
        let cache = Arc::new(SegmentCache::new(64 * 1024 * 1024));
        let store_id = StoreId(1);
        let canonical_config = CanonicalSegmentConfig::default();
        let max_segment_bytes = NonZeroU64::new(
            canonical_config
                .target_segment_bytes
                .get()
                .max(canonical_config.max_record_bytes.get().saturating_add(64)),
        )
        .expect("canonical segment maximum is non-zero");
        let spill_config = PropertySpillConfig::default();
        let max_spill_block_bytes = NonZeroU64::new(
            spill_config
                .target_block_bytes
                .get()
                .max(spill_config.max_value_bytes.get().saturating_add(1024)),
        )
        .expect("property spill maximum block size is non-zero");
        let spill_descriptor_tree = PersistentPropertySpillDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                self.directory
                    .join(property_spill_descriptor_page_file(BULK_IMPORT_GENERATION)),
                self.directory
                    .join(property_spill_descriptor_root_file(BULK_IMPORT_GENERATION)),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let property_spills = PropertySpillReader::open(
            self.directory.join(property_spill_artifact_generation_file(
                BULK_IMPORT_GENERATION,
            )),
            spill_manifest,
            spill_descriptor_tree,
            Arc::clone(&cache),
            store_id,
            max_spill_block_bytes,
        )
        .map_err(HawDBError::from_storage_error)?;
        let reader = CanonicalSegmentReader::open_with_property_spills(
            self.directory
                .join(canonical_artifact_generation_file(BULK_IMPORT_GENERATION)),
            decoded_canonical,
            cache,
            store_id,
            max_segment_bytes,
            property_spills,
        )
        .map_err(HawDBError::from_storage_error)?;

        // 1. Canonical adjacency generation 1.
        let adj_config = self.derived_config.adjacency;
        let adj_artifact_path = self
            .directory
            .join(canonical_adjacency_artifact_generation_file(
                BULK_IMPORT_GENERATION,
            ));
        let adj_descriptor_paths = GraphDescriptorTreePaths::new(
            self.directory
                .join(canonical_adjacency_descriptor_page_file(
                    BULK_IMPORT_GENERATION,
                )),
            self.directory
                .join(canonical_adjacency_descriptor_root_file(
                    BULK_IMPORT_GENERATION,
                )),
        );
        let adj_descriptor_config = GraphDescriptorTreeBuildConfig {
            max_page_artifact_bytes: adj_config.max_spill_bytes,
            max_intermediate_bytes: adj_config.max_spill_bytes,
            ..GraphDescriptorTreeBuildConfig::default()
        };
        let rel_iter =
            CheckpointCanonicalIterator::<RelRecord>::new(&reader, &self.work).map(|record| {
                record
                    .map(Some)
                    .map_err(|error| CanonicalAdjacencyError::Source(error.to_string()))
            });
        let adj_output = CanonicalAdjacencyWriter::new(adj_config)
            .with_work_context(self.work.clone())
            .write_checkpoint_steps(
                &adj_artifact_path,
                adj_descriptor_paths,
                ManifestGeneration(BULK_IMPORT_GENERATION),
                BULK_IMPORT_COMMIT_EPOCH,
                adj_descriptor_config,
                rel_iter,
            )
            .map_err(HawDBError::from_storage_error)?;
        let canonical_adjacency = adj_output.generation_artifacts().ok_or_else(|| {
            HawDBError::Storage(
                "canonical adjacency bulk output omitted its generation binding".to_string(),
            )
        })?;

        // 2. Persistent property projections generation 1.
        let definitions = build_property_projection_definitions(
            &self.catalog,
            &self.relationship_property_indexes,
        )?;
        let prop_artifact_path = self
            .directory
            .join(property_projection_artifact_generation_file(
                BULK_IMPORT_GENERATION,
            ));
        let prop_descriptor_paths = GraphDescriptorTreePaths::new(
            self.directory
                .join(property_projection_descriptor_page_file(
                    BULK_IMPORT_GENERATION,
                )),
            self.directory
                .join(property_projection_descriptor_root_file(
                    BULK_IMPORT_GENERATION,
                )),
        );
        let nodes_iter =
            CheckpointCanonicalIterator::<NodeRecord>::new(&reader, &self.work).map(|record| {
                record
                    .map(|node| {
                        Some(CheckpointPropertyProjectionRecord::Node(
                            CheckpointRecordRef::Owned(node),
                        ))
                    })
                    .map_err(|error| PersistentPropertyProjectionError::Source(error.to_string()))
            });
        let rels_iter =
            CheckpointCanonicalIterator::<RelRecord>::new(&reader, &self.work).map(|record| {
                record
                    .map(|rel| {
                        Some(CheckpointPropertyProjectionRecord::Relationship(
                            CheckpointRecordRef::Owned(rel),
                        ))
                    })
                    .map_err(|error| PersistentPropertyProjectionError::Source(error.to_string()))
            });
        let prop_output =
            PersistentPropertyProjectionWriter::new(self.derived_config.property_projection)
                .with_work_context(self.work.clone())
                .write_checkpoint_steps_with_reuse(
                    &prop_artifact_path,
                    ManifestGeneration(BULK_IMPORT_GENERATION),
                    BULK_IMPORT_COMMIT_EPOCH,
                    definitions,
                    nodes_iter.chain(rels_iter),
                    PersistentPropertyProjectionDescriptorTree::new(
                        prop_descriptor_paths,
                        GraphDescriptorTreeBuildConfig::default(),
                    ),
                    None,
                )
                .map_err(HawDBError::from_storage_error)?;
        if prop_output.descriptor_tree.root.kind != GraphDescriptorKind::PropertyProjection
            || prop_output.descriptor_tree.root.generation != BULK_IMPORT_GENERATION
            || prop_output.descriptor_tree.root.source_commit_epoch != BULK_IMPORT_COMMIT_EPOCH
            || prop_output.descriptor_tree.root.descriptor_count != prop_output.report.block_count
        {
            return Err(HawDBError::Storage(
                "property projection descriptor root identity is inconsistent".to_string(),
            ));
        }
        let prop_encoded = prop_output
            .manifest
            .encode()
            .map_err(HawDBError::from_storage_error)?;
        let property_projection_manifest =
            DurableArtifactMetadata::for_bytes(prop_encoded.as_bytes());
        write_atomic_bytes(
            &self
                .directory
                .join(property_projection_manifest_generation_file(
                    BULK_IMPORT_GENERATION,
                )),
            prop_encoded.as_bytes(),
        )?;

        let basic = BasicGraphStatistics {
            computed_at_commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
            node_count: self.next_node_id - 1,
            relationship_count: self.next_rel_id - 1,
            label_counts: self.label_counts,
            rel_type_counts: self.rel_type_counts,
        };
        let statistics = graph_statistics_from_basic(basic, false);
        let summary = PhysicalGraphImportSummary {
            total_nodes: self.next_node_id - 1,
            total_relationships: self.next_rel_id - 1,
            nodes_by_label: self.nodes_by_label,
            relationships_by_type: self.rels_by_type,
            node_digest: self.node_digest.finish(),
            relationship_digest: self.rel_digest.finish(),
        };

        Ok(GraphBulkOutput {
            catalog: self.catalog,
            next_node_id: self.next_node_id,
            next_rel_id: self.next_rel_id,
            statistics,
            canonical_manifest: canonical_meta,
            property_spill_manifest: spill_meta,
            canonical_adjacency,
            property_projection_manifest,
            stable_ids: self.stable_ids,
            summary,
        })
    }
}

fn build_property_projection_definitions(
    catalog: &Catalog,
    relationship_property_indexes: &BTreeSet<(RelTypeId, String)>,
) -> Result<Vec<PersistentPropertyProjectionDefinition>> {
    let mut definitions = Vec::new();
    for index in catalog.property_indexes() {
        let kind = match index.kind {
            IndexKind::Equality => PersistentPropertyProjectionKind::Equality,
            IndexKind::Range => PersistentPropertyProjectionKind::Range,
            IndexKind::FullText => PersistentPropertyProjectionKind::FullText,
        };
        definitions.push(PersistentPropertyProjectionDefinition {
            label_id: index.label_id,
            property: index.property.clone(),
            kind,
            complete: false,
        });
    }
    for index in catalog.composite_property_indexes() {
        let property = persistent_composite_property_identity(&index.properties)
            .map_err(HawDBError::from_storage_error)?;
        definitions.push(PersistentPropertyProjectionDefinition {
            label_id: index.label_id,
            property,
            kind: PersistentPropertyProjectionKind::CompositeEquality,
            complete: false,
        });
    }
    for (rel_type, property) in relationship_property_indexes {
        for kind in [
            PersistentPropertyProjectionKind::RelationshipEquality,
            PersistentPropertyProjectionKind::RelationshipRange,
        ] {
            definitions.push(PersistentPropertyProjectionDefinition {
                label_id: LabelId(rel_type.0),
                property: property.clone(),
                kind,
                complete: false,
            });
        }
    }
    Ok(definitions)
}

pub(crate) fn write_atomic_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp_path = path.with_extension("hawdb.tmp");
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    durable_replace_file(&tmp_path, path)?;
    Ok(())
}

fn hash_graph_node(
    sorted_labels: &[&str],
    properties: &BTreeMap<String, Value>,
) -> hawdb_integrity::Sha256Digest {
    let mut hasher = IntegrityHasher::new();
    hasher.update(b"N");
    hasher.update(&(sorted_labels.len() as u64).to_le_bytes());
    for label in sorted_labels {
        hasher.update(&(label.len() as u64).to_le_bytes());
        hasher.update(label.as_bytes());
    }
    hash_properties(&mut hasher, properties);
    hasher.finish().sha256
}

fn hash_graph_relationship(
    source: NodeId,
    target: NodeId,
    rel_type: &str,
    properties: &BTreeMap<String, Value>,
) -> hawdb_integrity::Sha256Digest {
    let mut hasher = IntegrityHasher::new();
    hasher.update(b"R");
    hasher.update(&source.0.to_le_bytes());
    hasher.update(&target.0.to_le_bytes());
    hasher.update(&(rel_type.len() as u64).to_le_bytes());
    hasher.update(rel_type.as_bytes());
    hash_properties(&mut hasher, properties);
    hasher.finish().sha256
}

fn hash_properties(hasher: &mut IntegrityHasher, properties: &BTreeMap<String, Value>) {
    hasher.update(&(properties.len() as u64).to_le_bytes());
    for (key, value) in properties {
        hasher.update(&(key.len() as u64).to_le_bytes());
        hasher.update(key.as_bytes());
        hash_value(hasher, value);
    }
}

fn hash_value(hasher: &mut IntegrityHasher, value: &Value) {
    let encoded = format!("{value:?}");
    hasher.update(&(encoded.len() as u64).to_le_bytes());
    hasher.update(encoded.as_bytes());
}
