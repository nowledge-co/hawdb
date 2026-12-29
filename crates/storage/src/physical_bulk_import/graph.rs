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
//! streaming stable-ID pages, canonical adjacency, persistent property
//! projections, schema/constraint validation, and basic statistics.

use super::{
    OrderIndependentDigest, PhysicalBulkImportStage, PhysicalGraphImportSummary,
    BULK_IMPORT_COMMIT_EPOCH, BULK_IMPORT_GENERATION,
};
use crate::artifact_binding::DurableArtifactMetadata;
use crate::artifact_files::{
    canonical_adjacency_artifact_generation_file, canonical_artifact_generation_file,
    canonical_manifest_generation_file, property_projection_artifact_generation_file,
    property_projection_manifest_generation_file, property_spill_artifact_generation_file,
    property_spill_manifest_generation_file,
};
use crate::background::CheckpointWorkContext;
use crate::backup::STABLE_ID_MAPPING_FILE;
use crate::cache::{ManifestGeneration, SegmentCache, StoreId};
use crate::canonical::{
    CanonicalPreparation, CanonicalSegmentConfig, CanonicalSegmentReader,
    CheckpointCanonicalIterator,
};
use crate::canonical_adjacency::{
    canonical_adjacency_descriptor_page_file, canonical_adjacency_descriptor_root_file,
    CanonicalAdjacencyError, CanonicalAdjacencyGenerationArtifacts, CanonicalAdjacencyWriter,
};
use crate::derived_repair::DerivedArtifactBuildConfig;
use crate::durability::durable_replace_file_retrying;
use crate::file_io::{self as fs, OpenOptions};
use crate::graph_constraints::{
    validate_node_record_constraints, validate_relationship_record_constraints,
};
use crate::graph_descriptor_page::GraphDescriptorKind;
use crate::graph_descriptor_tree::{GraphDescriptorTreeBuildConfig, GraphDescriptorTreePaths};
use crate::graph_overlay::CheckpointRecordRef;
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
use crate::stable_identity::{
    StableIdentityBulkStreamWriter, StableIdentityKey, StableIdentityMappingConfig,
};
use crate::statistics::graph_statistics_from_basic;
use crate::{NodeId, NodeRecord, RelId, RelRecord};
use hawdb_core::{
    BasicGraphStatistics, Catalog, ConstraintSubject, GraphStatistics, HawDBError, IndexKind,
    LabelId, PropertyDefault, RelTypeId, Result, TableKind, Value,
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
    pub(crate) stage: Arc<PhysicalBulkImportStage>,
    pub(crate) catalog: Catalog,
    pub(crate) next_node_id: u64,
    pub(crate) next_rel_id: u64,
    pub(crate) statistics: GraphStatistics,
    pub(crate) canonical_manifest: DurableArtifactMetadata,
    pub(crate) property_spill_manifest: DurableArtifactMetadata,
    pub(crate) canonical_adjacency: CanonicalAdjacencyGenerationArtifacts,
    pub(crate) property_projection_manifest: DurableArtifactMetadata,
    pub(crate) summary: PhysicalGraphImportSummary,
}

/// Streams nodes and relationships directly into generation-1 canonical
/// segments, streaming stable-ID pages, adjacency lists, and persistent
/// property projections without WAL or Graph Delta accumulation.
pub struct GraphBulkWriter {
    stage: Arc<PhysicalBulkImportStage>,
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
    node_digest: OrderIndependentDigest,
    rel_digest: OrderIndependentDigest,
    relationship_property_indexes: BTreeSet<(RelTypeId, String)>,
    stable_id_writer: StableIdentityBulkStreamWriter,
    unique_node_values: BTreeMap<(LabelId, String), BTreeSet<Value>>,
    unique_rel_values: BTreeMap<(RelTypeId, String), BTreeSet<Value>>,
    poisoned: bool,
}

impl GraphBulkWriter {
    pub(crate) fn create(
        stage: Arc<PhysicalBulkImportStage>,
        catalog: Catalog,
        derived_config: DerivedArtifactBuildConfig,
    ) -> Result<Self> {
        let directory = stage.staging_dir().to_path_buf();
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
        let stable_id_writer = StableIdentityBulkStreamWriter::new(
            directory.join(STABLE_ID_MAPPING_FILE),
            BULK_IMPORT_COMMIT_EPOCH,
            StableIdentityMappingConfig::default(),
        )
        .map_err(HawDBError::from_storage_error)?;

        let mut unique_node_values = BTreeMap::new();
        for constraint in catalog.unique_constraints() {
            if let ConstraintSubject::Node(label_id) = constraint.subject {
                unique_node_values.insert((label_id, constraint.property.clone()), BTreeSet::new());
            }
        }
        let mut unique_rel_values = BTreeMap::new();
        for constraint in catalog.relationship_unique_constraints() {
            if let ConstraintSubject::Relationship(rel_type_id) = constraint.subject {
                unique_rel_values
                    .insert((rel_type_id, constraint.property.clone()), BTreeSet::new());
            }
        }

        Ok(Self {
            stage,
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
            node_digest: OrderIndependentDigest::default(),
            rel_digest: OrderIndependentDigest::default(),
            relationship_property_indexes: BTreeSet::new(),
            stable_id_writer,
            unique_node_values,
            unique_rel_values,
            poisoned: false,
        })
    }

    fn ensure_not_poisoned(&self) -> Result<()> {
        if self.poisoned {
            return Err(HawDBError::Storage(
                "graph bulk writer was poisoned by a prior error".to_string(),
            ));
        }
        Ok(())
    }

    /// Registers an optional relationship property projection to be built into
    /// generation-1 persistent property indexes at seal.
    pub fn register_relationship_property_index(
        &mut self,
        rel_type: &str,
        property: &str,
    ) -> Result<()> {
        self.ensure_not_poisoned()?;
        if rel_type.trim().is_empty() {
            return Err(HawDBError::Semantic(
                "relationship property index rel_type must not be empty".to_string(),
            ));
        }
        if property.trim().is_empty() {
            return Err(HawDBError::Semantic(
                "relationship property index property must not be empty".to_string(),
            ));
        }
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

    /// Streams one node with an optional stable-ID mapping entry (streamed
    /// directly to disk in O(1) memory).
    pub fn push_node_with_stable_id(
        &mut self,
        labels: &[&str],
        mut properties: BTreeMap<String, Value>,
        stable_id: Option<Value>,
    ) -> Result<NodeId> {
        self.ensure_not_poisoned()?;
        if self.nodes_finished {
            return Err(HawDBError::Storage(
                "cannot push nodes after finish_nodes() or push_relationship()".to_string(),
            ));
        }
        for &label in labels {
            if label.trim().is_empty() {
                return Err(HawDBError::Semantic(
                    "node label must not be empty".to_string(),
                ));
            }
        }
        let id = NodeId(self.next_node_id);
        let next_node_id = self
            .next_node_id
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("node id overflow".to_string()))?;

        let mut label_ids = BTreeSet::new();
        let mut label_names = Vec::with_capacity(labels.len());
        let mut clock_cache = None;
        let mut clock = || *clock_cache.get_or_insert_with(PropertyDefault::creation_clock);
        for &label in labels {
            let lid = self.catalog.get_or_create_label(label);
            if label_ids.insert(lid) {
                label_names.push(label);
                self.catalog.fill_creation_defaults(
                    TableKind::Node,
                    label,
                    &mut properties,
                    &mut clock,
                );
            }
        }
        label_names.sort_unstable();

        let node = NodeRecord {
            id,
            labels: label_ids,
            properties,
        };
        validate_node_record_constraints(&self.catalog, &node)?;

        // Check all declared unique constraints BEFORE appending to canonical storage.
        let mut unique_inserts: Vec<((LabelId, String), Value)> = Vec::new();
        if !self.unique_node_values.is_empty() {
            for &lid in &node.labels {
                for ((constraint_lid, prop), seen) in &self.unique_node_values {
                    if *constraint_lid != lid {
                        continue;
                    }
                    let Some(value) = node.properties.get(prop) else {
                        continue;
                    };
                    if value == &Value::Null {
                        continue;
                    }
                    if seen.contains(value) {
                        let label_name = self.catalog.label_name(lid).unwrap_or("<unknown>");
                        return Err(HawDBError::Storage(format!(
                            "unique constraint violation on :{label_name}({prop}) for node {}",
                            id.0
                        )));
                    }
                    unique_inserts.push(((lid, prop.clone()), value.clone()));
                }
            }
        }

        let digest = hash_graph_node(&label_names, &node.properties);
        if let Err(error) = self.canonical.append_node(&node, &self.work) {
            self.poisoned = true;
            return Err(HawDBError::from_storage_error(error));
        }
        if let Some(stable) = stable_id.as_ref()
            && let Err(error) = self
                .stable_id_writer
                .push(StableIdentityKey::node(id.0), stable)
        {
            self.poisoned = true;
            return Err(HawDBError::from_storage_error(error));
        }

        // Commit in-memory counters, uniqueness tracking, and digest ONLY after
        // physical appends succeed.
        self.next_node_id = next_node_id;
        for &lid in &node.labels {
            *self.label_counts.entry(lid).or_insert(0) += 1;
        }
        for (key, value) in unique_inserts {
            if let Some(seen) = self.unique_node_values.get_mut(&key) {
                seen.insert(value);
            }
        }
        self.node_digest.add_digest(digest);
        Ok(id)
    }

    /// Marks the end of the node stream before pushing relationships.
    pub fn finish_nodes(&mut self) -> Result<()> {
        self.ensure_not_poisoned()?;
        if !self.nodes_finished {
            if let Err(error) = self.canonical.finish_nodes(&self.work) {
                self.poisoned = true;
                return Err(HawDBError::from_storage_error(error));
            }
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

    /// Streams one relationship with an optional stable-ID mapping entry
    /// (streamed directly to disk in O(1) memory).
    pub fn push_relationship_with_stable_id(
        &mut self,
        source: NodeId,
        target: NodeId,
        rel_type: &str,
        mut properties: BTreeMap<String, Value>,
        stable_id: Option<Value>,
    ) -> Result<RelId> {
        self.ensure_not_poisoned()?;
        if rel_type.trim().is_empty() {
            return Err(HawDBError::Semantic(
                "relationship type must not be empty".to_string(),
            ));
        }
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
        let next_rel_id = self
            .next_rel_id
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("relationship id overflow".to_string()))?;
        let rel_type_id = self.catalog.get_or_create_rel_type(rel_type);
        let mut clock_cache = None;
        let mut clock = || *clock_cache.get_or_insert_with(PropertyDefault::creation_clock);
        self.catalog.fill_creation_defaults(
            TableKind::Relationship,
            rel_type,
            &mut properties,
            &mut clock,
        );

        let relationship = RelRecord {
            id,
            source,
            target,
            rel_type: rel_type_id,
            properties,
        };
        validate_relationship_record_constraints(&self.catalog, &relationship)?;

        let mut unique_inserts: Vec<((RelTypeId, String), Value)> = Vec::new();
        if !self.unique_rel_values.is_empty() {
            for ((constraint_tid, prop), seen) in &self.unique_rel_values {
                if *constraint_tid != rel_type_id {
                    continue;
                }
                let Some(value) = relationship.properties.get(prop) else {
                    continue;
                };
                if value == &Value::Null {
                    continue;
                }
                if seen.contains(value) {
                    return Err(HawDBError::Storage(format!(
                        "relationship unique constraint violation on :{rel_type}({prop}) for relationship {}",
                        id.0
                    )));
                }
                unique_inserts.push(((rel_type_id, prop.clone()), value.clone()));
            }
        }

        let digest = hash_graph_relationship(source, target, rel_type, &relationship.properties);
        if let Err(error) = self
            .canonical
            .append_relationship(&relationship, &self.work)
        {
            self.poisoned = true;
            return Err(HawDBError::from_storage_error(error));
        }
        if let Some(stable) = stable_id.as_ref()
            && let Err(error) = self
                .stable_id_writer
                .push(StableIdentityKey::relationship(id.0), stable)
        {
            self.poisoned = true;
            return Err(HawDBError::from_storage_error(error));
        }

        // Commit in-memory counters, uniqueness tracking, and digest ONLY after
        // physical appends succeed.
        self.next_rel_id = next_rel_id;
        *self.rel_type_counts.entry(rel_type_id).or_insert(0) += 1;
        for (key, value) in unique_inserts {
            if let Some(seen) = self.unique_rel_values.get_mut(&key) {
                seen.insert(value);
            }
        }
        self.rel_digest.add_digest(digest);
        Ok(id)
    }

    /// Finishes canonical segments, streamed stable-ID pages, canonical
    /// adjacency, and persistent property projections in bounded RAM.
    pub fn finish(mut self) -> Result<GraphBulkOutput> {
        self.ensure_not_poisoned()?;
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

        // Finalize streamed stable-ID mapping (no-op if no stable IDs pushed).
        self.stable_id_writer
            .finish()
            .map_err(HawDBError::from_storage_error)?;

        // Open the freshly written canonical segments directly from the in-memory
        // manifest to feed adjacency and required property projections.
        let definitions = build_property_projection_definitions(
            &self.catalog,
            &self.relationship_property_indexes,
        )?;
        let cache_bytes = if definitions.is_empty() {
            4 * 1024 * 1024
        } else {
            64 * 1024 * 1024
        };
        let cache = Arc::new(SegmentCache::new(cache_bytes));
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
            canonical_manifest.into_unadmitted(),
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
        let adj_descriptor_tree = adj_output.descriptor_tree.as_ref().ok_or_else(|| {
            HawDBError::Storage(
                "canonical adjacency bulk output omitted its descriptor root".to_string(),
            )
        })?;
        let expected_adj_descriptors = adj_output
            .report
            .sparse_block_count
            .checked_add(adj_output.report.dense_block_count)
            .ok_or_else(|| {
                HawDBError::Storage("canonical adjacency descriptor count overflow".to_string())
            })?;
        if adj_descriptor_tree.root.kind != GraphDescriptorKind::CanonicalAdjacency
            || adj_descriptor_tree.root.generation != BULK_IMPORT_GENERATION
            || adj_descriptor_tree.root.source_commit_epoch != BULK_IMPORT_COMMIT_EPOCH
            || adj_descriptor_tree.root.descriptor_count != expected_adj_descriptors
        {
            return Err(HawDBError::Storage(
                "canonical adjacency descriptor root identity is inconsistent".to_string(),
            ));
        }
        let canonical_adjacency = adj_output.generation_artifacts().ok_or_else(|| {
            HawDBError::Storage(
                "canonical adjacency bulk output omitted its generation binding".to_string(),
            )
        })?;

        // 2. Persistent property projections generation 1.
        //    Only scan canonical segments whose record kind actually has at
        //    least one projection definition.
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
        let has_node_defs = definitions.iter().any(|def| {
            !matches!(
                def.kind,
                PersistentPropertyProjectionKind::RelationshipEquality
                    | PersistentPropertyProjectionKind::RelationshipRange
            )
        });
        let has_rel_defs = definitions.iter().any(|def| {
            matches!(
                def.kind,
                PersistentPropertyProjectionKind::RelationshipEquality
                    | PersistentPropertyProjectionKind::RelationshipRange
            )
        });
        let prop_tree = PersistentPropertyProjectionDescriptorTree::new(
            prop_descriptor_paths,
            GraphDescriptorTreeBuildConfig::default(),
        );
        let prop_writer =
            PersistentPropertyProjectionWriter::new(self.derived_config.property_projection)
                .with_work_context(self.work.clone());
        let prop_output = if !has_node_defs && !has_rel_defs {
            prop_writer.write_checkpoint_steps_with_reuse(
                &prop_artifact_path,
                ManifestGeneration(BULK_IMPORT_GENERATION),
                BULK_IMPORT_COMMIT_EPOCH,
                definitions,
                std::iter::empty::<
                    std::result::Result<
                        Option<CheckpointPropertyProjectionRecord<'_>>,
                        PersistentPropertyProjectionError,
                    >,
                >(),
                prop_tree,
                None,
            )
        } else if has_node_defs && !has_rel_defs {
            let nodes_iter = CheckpointCanonicalIterator::<NodeRecord>::new(&reader, &self.work)
                .map(|record| {
                    record
                        .map(|node| {
                            Some(CheckpointPropertyProjectionRecord::Node(
                                CheckpointRecordRef::Owned(node),
                            ))
                        })
                        .map_err(|error| {
                            PersistentPropertyProjectionError::Source(error.to_string())
                        })
                });
            prop_writer.write_checkpoint_steps_with_reuse(
                &prop_artifact_path,
                ManifestGeneration(BULK_IMPORT_GENERATION),
                BULK_IMPORT_COMMIT_EPOCH,
                definitions,
                nodes_iter,
                prop_tree,
                None,
            )
        } else if !has_node_defs && has_rel_defs {
            let rels_iter =
                CheckpointCanonicalIterator::<RelRecord>::new(&reader, &self.work).map(|record| {
                    record
                        .map(|rel| {
                            Some(CheckpointPropertyProjectionRecord::Relationship(
                                CheckpointRecordRef::Owned(rel),
                            ))
                        })
                        .map_err(|error| {
                            PersistentPropertyProjectionError::Source(error.to_string())
                        })
                });
            prop_writer.write_checkpoint_steps_with_reuse(
                &prop_artifact_path,
                ManifestGeneration(BULK_IMPORT_GENERATION),
                BULK_IMPORT_COMMIT_EPOCH,
                definitions,
                rels_iter,
                prop_tree,
                None,
            )
        } else {
            let nodes_iter = CheckpointCanonicalIterator::<NodeRecord>::new(&reader, &self.work)
                .map(|record| {
                    record
                        .map(|node| {
                            Some(CheckpointPropertyProjectionRecord::Node(
                                CheckpointRecordRef::Owned(node),
                            ))
                        })
                        .map_err(|error| {
                            PersistentPropertyProjectionError::Source(error.to_string())
                        })
                });
            let rels_iter =
                CheckpointCanonicalIterator::<RelRecord>::new(&reader, &self.work).map(|record| {
                    record
                        .map(|rel| {
                            Some(CheckpointPropertyProjectionRecord::Relationship(
                                CheckpointRecordRef::Owned(rel),
                            ))
                        })
                        .map_err(|error| {
                            PersistentPropertyProjectionError::Source(error.to_string())
                        })
                });
            prop_writer.write_checkpoint_steps_with_reuse(
                &prop_artifact_path,
                ManifestGeneration(BULK_IMPORT_GENERATION),
                BULK_IMPORT_COMMIT_EPOCH,
                definitions,
                nodes_iter.chain(rels_iter),
                prop_tree,
                None,
            )
        }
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

        // Derive string-keyed label/rel-type counts once from ID maps + catalog.
        let nodes_by_label = self
            .label_counts
            .iter()
            .filter_map(|(&lid, &count)| {
                self.catalog
                    .label_name(lid)
                    .map(|name| (name.to_string(), count))
            })
            .collect();
        let relationships_by_type = self
            .rel_type_counts
            .iter()
            .filter_map(|(&tid, &count)| {
                self.catalog
                    .rel_type_name(tid)
                    .map(|name| (name.to_string(), count))
            })
            .collect();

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
            nodes_by_label,
            relationships_by_type,
            node_digest: self.node_digest.finish(),
            relationship_digest: self.rel_digest.finish(),
        };

        Ok(GraphBulkOutput {
            stage: self.stage,
            catalog: self.catalog,
            next_node_id: self.next_node_id,
            next_rel_id: self.next_rel_id,
            statistics,
            canonical_manifest: canonical_meta,
            property_spill_manifest: spill_meta,
            canonical_adjacency,
            property_projection_manifest,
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
    // Match `graph_checkpoint.rs`: emit only `RelationshipEquality` (range
    // reads fall back to kind 5, avoiding double sort/write work).
    for (rel_type, property) in relationship_property_indexes {
        definitions.push(PersistentPropertyProjectionDefinition {
            label_id: LabelId(rel_type.0),
            property: property.clone(),
            kind: PersistentPropertyProjectionKind::RelationshipEquality,
            complete: false,
        });
    }
    Ok(definitions)
}

struct TempFileGuard {
    path: PathBuf,
    armed: bool,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(crate) fn write_atomic_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp_path = path.with_extension("hawdb.tmp");
    let mut guard = TempFileGuard::new(tmp_path.clone());
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    durable_replace_file_retrying(&tmp_path, path)?;
    guard.disarm();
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
    match value {
        Value::Null => hasher.update(&[0]),
        Value::Bool(v) => hasher.update(&[1, u8::from(*v)]),
        Value::Int(v) => {
            hasher.update(&[2]);
            hasher.update(&v.to_le_bytes());
        }
        Value::Float(v) => {
            hasher.update(&[3]);
            let bits = if v.is_nan() {
                f64::NAN.to_bits()
            } else if *v == 0.0 {
                0.0f64.to_bits()
            } else {
                v.to_bits()
            };
            hasher.update(&bits.to_le_bytes());
        }
        Value::Decimal(v) => {
            hasher.update(&[4]);
            hasher.update(&v.to_ordered_bytes());
        }
        Value::String(s) => {
            hasher.update(&[5]);
            hasher.update(&(s.len() as u64).to_le_bytes());
            hasher.update(s.as_bytes());
        }
        Value::Binary(b) => {
            hasher.update(&[6]);
            hasher.update(&(b.len() as u64).to_le_bytes());
            hasher.update(b);
        }
        Value::Vector(v) => {
            let encoded = v.encoded();
            hasher.update(&[7]);
            hasher.update(&(encoded.len() as u64).to_le_bytes());
            hasher.update(encoded);
        }
        Value::Uuid(u) => {
            hasher.update(&[8]);
            hasher.update(u.as_bytes());
        }
        Value::List(items) => {
            hasher.update(&[9]);
            hasher.update(&(items.len() as u64).to_le_bytes());
            for item in items {
                hash_value(hasher, item);
            }
        }
        Value::Map(map) => {
            hasher.update(&[10]);
            hasher.update(&(map.len() as u64).to_le_bytes());
            for (k, v) in map {
                hasher.update(&(k.len() as u64).to_le_bytes());
                hasher.update(k.as_bytes());
                hash_value(hasher, v);
            }
        }
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => {
            let kind = hawdb_core::temporal::codec::TemporalValueKind::of(value)
                .expect("temporal values have a kind");
            let tag = match kind {
                hawdb_core::temporal::codec::TemporalValueKind::Date => 11u8,
                hawdb_core::temporal::codec::TemporalValueKind::LocalTime => 12u8,
                hawdb_core::temporal::codec::TemporalValueKind::LocalDateTime => 13u8,
                hawdb_core::temporal::codec::TemporalValueKind::DateTime => 14u8,
                hawdb_core::temporal::codec::TemporalValueKind::Duration => 15u8,
            };
            let mut buf = Vec::with_capacity(kind.payload_len());
            hawdb_core::temporal::codec::encode_payload(value, &mut buf)
                .expect("temporal values encode");
            hasher.update(&[tag]);
            hasher.update(&(buf.len() as u64).to_le_bytes());
            hasher.update(&buf);
        }
    }
}
