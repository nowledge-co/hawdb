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
//! streaming stable-ID pages, bounded-memory spill/merge unique-constraint
//! verification, canonical adjacency, persistent property projections,
//! schema/constraint validation, and basic statistics.

use super::{
    with_tmp_extension, OrderIndependentDigest, PhysicalBulkImportStage,
    PhysicalGraphImportSummary, ScratchFileCustody, BULK_IMPORT_COMMIT_EPOCH,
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
use crate::file_io::File;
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
    stable_identity_generation_artifact_path, StableIdentityBulkStreamWriter, StableIdentityKey,
    StableIdentityMappingConfig,
};
use crate::statistics::graph_statistics_from_basic;
use crate::{NodeId, NodeRecord, RelId, RelRecord};
use hawdb_core::{
    BasicGraphStatistics, Catalog, ConstraintSubject, GraphStatistics, HawDBError, IndexKind,
    LabelId, PropertyDefault, RelTypeId, Result, TableKind, Value,
};
use hawdb_integrity::IntegrityHasher;
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::io::{BufReader, BufWriter, Read, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const GRAPH_UNIQUE_SUBDIR_NAME: &str = ".bulk-graph-unique";
const GRAPH_UNIQUE_RUN_HEADER: &[u8; 8] = b"HWBGU001";
const GRAPH_UNIQUE_IO_BUFFER_BYTES: usize = 64 * 1024;
const MAX_GRAPH_UNIQUE_MERGE_FAN_IN: usize = 32;
const MAX_GRAPH_UNIQUE_KEY_BYTES: usize = 64 * 1024 * 1024;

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

struct NodeUniqueSlot {
    ordinal: u32,
    label_id: LabelId,
    property: String,
}

struct RelUniqueSlot {
    ordinal: u32,
    rel_type_id: RelTypeId,
    property: String,
}

/// Streams nodes and relationships directly into generation-1 canonical
/// segments, streaming stable-ID pages, bounded-memory unique-constraint runs,
/// adjacency lists, and persistent property projections without WAL or Graph
/// Delta accumulation.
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
    node_digest: OrderIndependentDigest,
    rel_digest: OrderIndependentDigest,
    relationship_property_indexes: BTreeSet<(RelTypeId, String)>,
    stable_id_writer: StableIdentityBulkStreamWriter,
    node_unique_slots: Vec<NodeUniqueSlot>,
    rel_unique_slots: Vec<RelUniqueSlot>,
    unique_checker: BoundedGraphUniqueChecker,
    canonical_prechecked: bool,
    poisoned: bool,
    // Declared last so `canonical`, `stable_id_writer`, and `unique_checker`
    // close handles and delete spill files before `PhysicalBulkImportStage::drop`.
    stage: Arc<PhysicalBulkImportStage>,
}

impl GraphBulkWriter {
    pub(crate) fn create(
        stage: Arc<PhysicalBulkImportStage>,
        catalog: Catalog,
        derived_config: DerivedArtifactBuildConfig,
        graph_unique_memory_bytes: usize,
    ) -> Result<Self> {
        let directory = stage.staging_dir().to_path_buf();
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
            directory.clone(),
            stage.captured_dir_arc(),
            directory.join(STABLE_ID_MAPPING_FILE),
            BULK_IMPORT_COMMIT_EPOCH,
            StableIdentityMappingConfig::default(),
        )
        .map_err(HawDBError::from_storage_error)?;

        let mut node_unique_slots = Vec::new();
        let mut rel_unique_slots = Vec::new();
        let mut unique_descriptions = Vec::new();
        for constraint in catalog.unique_constraints() {
            if let ConstraintSubject::Node(label_id) = constraint.subject {
                let ordinal = u32::try_from(unique_descriptions.len()).map_err(|_| {
                    HawDBError::Storage("unique constraint count exceeds u32".to_string())
                })?;
                let label_name = catalog.label_name(label_id).unwrap_or("<unknown>");
                unique_descriptions.push(format!(":{label_name}({})", constraint.property));
                node_unique_slots.push(NodeUniqueSlot {
                    ordinal,
                    label_id,
                    property: constraint.property.clone(),
                });
            }
        }
        for constraint in catalog.relationship_unique_constraints() {
            if let ConstraintSubject::Relationship(rel_type_id) = constraint.subject {
                let ordinal = u32::try_from(unique_descriptions.len()).map_err(|_| {
                    HawDBError::Storage("unique constraint count exceeds u32".to_string())
                })?;
                let rel_type_name = catalog.rel_type_name(rel_type_id).unwrap_or("<unknown>");
                unique_descriptions.push(format!(
                    "relationship :{rel_type_name}({})",
                    constraint.property
                ));
                rel_unique_slots.push(RelUniqueSlot {
                    ordinal,
                    rel_type_id,
                    property: constraint.property.clone(),
                });
            }
        }
        let unique_checker = BoundedGraphUniqueChecker::new(
            Arc::clone(&stage),
            graph_unique_memory_bytes,
            unique_descriptions,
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
            node_digest: OrderIndependentDigest::default(),
            rel_digest: OrderIndependentDigest::default(),
            relationship_property_indexes: BTreeSet::new(),
            stable_id_writer,
            node_unique_slots,
            rel_unique_slots,
            unique_checker,
            canonical_prechecked: false,
            poisoned: false,
            stage,
        })
    }

    fn canonical_artifact_names() -> [String; 4] {
        [
            canonical_artifact_generation_file(BULK_IMPORT_GENERATION),
            property_spill_artifact_generation_file(BULK_IMPORT_GENERATION),
            property_spill_descriptor_page_file(BULK_IMPORT_GENERATION),
            property_spill_descriptor_root_file(BULK_IMPORT_GENERATION),
        ]
    }

    fn ensure_canonical_absent_once(&mut self) -> Result<()> {
        if !self.canonical_prechecked {
            let names = Self::canonical_artifact_names();
            let refs: Vec<&str> = names.iter().map(String::as_str).collect();
            self.stage.ensure_absent_in_staging(&refs)?;
            self.canonical_prechecked = true;
        }
        Ok(())
    }

    fn record_canonical_artifacts(&self) {
        let names = Self::canonical_artifact_names();
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        self.stage.record_existing_stage_files(&refs);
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

        // Encode & pre-check active in-memory unique chunk BEFORE appending.
        let mut unique_keys = Vec::new();
        if !self.node_unique_slots.is_empty() {
            for slot in &self.node_unique_slots {
                if !node.labels.contains(&slot.label_id) {
                    continue;
                }
                let Some(value) = node.properties.get(&slot.property) else {
                    continue;
                };
                if value == &Value::Null {
                    continue;
                }
                let key = encode_unique_constraint_key(slot.ordinal, value)?;
                self.unique_checker.check_in_active_chunk(&key)?;
                unique_keys.push(key);
            }
        }

        let digest = hash_graph_node(&label_names, &node.properties);
        self.ensure_canonical_absent_once()?;
        if let Err(error) = self.canonical.append_node(&node, &self.work) {
            self.record_canonical_artifacts();
            self.poisoned = true;
            return Err(HawDBError::from_storage_error(error));
        }
        if self.next_node_id == 1 {
            self.record_canonical_artifacts();
        }
        if let Some(stable) = stable_id.as_ref()
            && let Err(error) = self
                .stable_id_writer
                .push(StableIdentityKey::node(id.0), stable)
        {
            self.poisoned = true;
            return Err(HawDBError::from_storage_error(error));
        }
        if !unique_keys.is_empty()
            && let Err(error) = self.unique_checker.insert_keys(unique_keys)
        {
            self.poisoned = true;
            return Err(error);
        }

        // Commit in-memory counters and digest ONLY after physical appends succeed.
        self.next_node_id = next_node_id;
        for &lid in &node.labels {
            *self.label_counts.entry(lid).or_insert(0) += 1;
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

        let mut unique_keys = Vec::new();
        if !self.rel_unique_slots.is_empty() {
            for slot in &self.rel_unique_slots {
                if slot.rel_type_id != rel_type_id {
                    continue;
                }
                let Some(value) = relationship.properties.get(&slot.property) else {
                    continue;
                };
                if value == &Value::Null {
                    continue;
                }
                let key = encode_unique_constraint_key(slot.ordinal, value)?;
                self.unique_checker.check_in_active_chunk(&key)?;
                unique_keys.push(key);
            }
        }

        let digest = hash_graph_relationship(source, target, rel_type, &relationship.properties);
        self.ensure_canonical_absent_once()?;
        if let Err(error) = self
            .canonical
            .append_relationship(&relationship, &self.work)
        {
            self.record_canonical_artifacts();
            self.poisoned = true;
            return Err(HawDBError::from_storage_error(error));
        }
        if self.next_rel_id == 1 {
            self.record_canonical_artifacts();
        }
        if let Some(stable) = stable_id.as_ref()
            && let Err(error) = self
                .stable_id_writer
                .push(StableIdentityKey::relationship(id.0), stable)
        {
            self.poisoned = true;
            return Err(HawDBError::from_storage_error(error));
        }
        if !unique_keys.is_empty()
            && let Err(error) = self.unique_checker.insert_keys(unique_keys)
        {
            self.poisoned = true;
            return Err(error);
        }

        // Commit in-memory counters and digest ONLY after physical appends succeed.
        self.next_rel_id = next_rel_id;
        *self.rel_type_counts.entry(rel_type_id).or_insert(0) += 1;
        self.rel_digest.add_digest(digest);
        Ok(id)
    }

    /// Finishes canonical segments, verifies bounded-memory unique constraints
    /// across spill runs, finalizes streamed stable-ID pages, and builds
    /// canonical adjacency and persistent property projections in bounded RAM.
    pub fn finish(mut self) -> Result<GraphBulkOutput> {
        self.ensure_not_poisoned()?;
        self.finish_nodes()?;

        // Verify all declared node and relationship UNIQUE constraints across
        // all spill runs before finalizing downstream derived artifacts.
        self.unique_checker.finish()?;

        self.ensure_canonical_absent_once()?;
        let canonical_finish = self
            .canonical
            .finish(&self.work)
            .map_err(HawDBError::from_storage_error);
        self.record_canonical_artifacts();
        let (canonical_manifest, spill_output) = canonical_finish?;

        let canonical_encoded = canonical_manifest
            .encode_with_work_context(&self.work)
            .map_err(HawDBError::from_storage_error)?;
        let canonical_meta = DurableArtifactMetadata::for_bytes(canonical_encoded.as_bytes());
        self.stage.write_atomic_artifact(
            &canonical_manifest_generation_file(BULK_IMPORT_GENERATION),
            canonical_encoded.as_bytes(),
        )?;

        let spill_manifest = spill_output.manifest;
        let spill_encoded = spill_manifest
            .encode()
            .map_err(HawDBError::from_storage_error)?;
        let spill_meta = DurableArtifactMetadata::for_bytes(spill_encoded.as_bytes());
        self.stage.write_atomic_artifact(
            &property_spill_manifest_generation_file(BULK_IMPORT_GENERATION),
            spill_encoded.as_bytes(),
        )?;

        // Finalize streamed stable-ID mapping (no-op if no stable IDs pushed).
        if self.stable_id_writer.has_entries() {
            let stable_gen_name = stable_identity_generation_artifact_path(
                Path::new(STABLE_ID_MAPPING_FILE),
                BULK_IMPORT_GENERATION,
            )
            .ok()
            .and_then(|path| {
                path.file_name()
                    .and_then(|n| n.to_str())
                    .map(str::to_string)
            });
            let mut tracked_names = vec![STABLE_ID_MAPPING_FILE.to_string()];
            if let Some(gen_name) = stable_gen_name {
                tracked_names.push(gen_name);
            }
            let tracked_refs: Vec<&str> = tracked_names.iter().map(String::as_str).collect();
            self.stage.run_tracked_artifacts(&tracked_refs, || {
                self.stable_id_writer
                    .finish()
                    .map_err(HawDBError::from_storage_error)
            })?;
        } else {
            self.stable_id_writer
                .finish()
                .map_err(HawDBError::from_storage_error)?;
        }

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
        let adj_artifact_name =
            canonical_adjacency_artifact_generation_file(BULK_IMPORT_GENERATION);
        let adj_desc_page_name = canonical_adjacency_descriptor_page_file(BULK_IMPORT_GENERATION);
        let adj_desc_root_name = canonical_adjacency_descriptor_root_file(BULK_IMPORT_GENERATION);
        let adj_artifact_tmp = with_tmp_extension(&adj_artifact_name);
        let adj_desc_page_tmp = with_tmp_extension(&adj_desc_page_name);
        let adj_desc_root_tmp = with_tmp_extension(&adj_desc_root_name);
        let adj_artifact_path = self.directory.join(&adj_artifact_name);
        let adj_descriptor_paths = GraphDescriptorTreePaths::new(
            self.directory.join(&adj_desc_page_name),
            self.directory.join(&adj_desc_root_name),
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
        let adj_output = self.stage.run_tracked_artifacts(
            &[
                &adj_artifact_name,
                &adj_desc_page_name,
                &adj_desc_root_name,
                &adj_artifact_tmp,
                &adj_desc_page_tmp,
                &adj_desc_root_tmp,
            ],
            || {
                CanonicalAdjacencyWriter::new(adj_config)
                    .with_work_context(self.work.clone())
                    .write_checkpoint_steps(
                        &adj_artifact_path,
                        adj_descriptor_paths,
                        ManifestGeneration(BULK_IMPORT_GENERATION),
                        BULK_IMPORT_COMMIT_EPOCH,
                        adj_descriptor_config,
                        rel_iter,
                    )
                    .map_err(HawDBError::from_storage_error)
            },
        )?;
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
        let prop_artifact_name =
            property_projection_artifact_generation_file(BULK_IMPORT_GENERATION);
        let prop_desc_page_name = property_projection_descriptor_page_file(BULK_IMPORT_GENERATION);
        let prop_desc_root_name = property_projection_descriptor_root_file(BULK_IMPORT_GENERATION);
        let prop_artifact_tmp = with_tmp_extension(&prop_artifact_name);
        let prop_desc_page_tmp = with_tmp_extension(&prop_desc_page_name);
        let prop_desc_root_tmp = with_tmp_extension(&prop_desc_root_name);
        let prop_artifact_path = self.directory.join(&prop_artifact_name);
        let prop_descriptor_paths = GraphDescriptorTreePaths::new(
            self.directory.join(&prop_desc_page_name),
            self.directory.join(&prop_desc_root_name),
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
        let prop_output = self.stage.run_tracked_artifacts(
            &[
                &prop_artifact_name,
                &prop_desc_page_name,
                &prop_desc_root_name,
                &prop_artifact_tmp,
                &prop_desc_page_tmp,
                &prop_desc_root_tmp,
            ],
            || {
                if !has_node_defs && !has_rel_defs {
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
                    let nodes_iter = CheckpointCanonicalIterator::<NodeRecord>::new(
                        &reader, &self.work,
                    )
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
                    let rels_iter = CheckpointCanonicalIterator::<RelRecord>::new(
                        &reader, &self.work,
                    )
                    .map(|record| {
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
                    let nodes_iter = CheckpointCanonicalIterator::<NodeRecord>::new(
                        &reader, &self.work,
                    )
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
                    let rels_iter = CheckpointCanonicalIterator::<RelRecord>::new(
                        &reader, &self.work,
                    )
                    .map(|record| {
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
                .map_err(HawDBError::from_storage_error)
            },
        )?;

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
        self.stage.write_atomic_artifact(
            &property_projection_manifest_generation_file(BULK_IMPORT_GENERATION),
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

/// Bounded-memory external spill/merge verifier for graph `UNIQUE` constraints
/// across nodes and relationships.
struct BoundedGraphUniqueChecker {
    stage: Arc<PhysicalBulkImportStage>,
    memory_budget_bytes: usize,
    descriptions: Vec<String>,
    chunk: BTreeSet<Vec<u8>>,
    chunk_bytes: usize,
    max_key_bytes: usize,
    spill_runs: Vec<ScratchFileCustody>,
    run_seq: usize,
    compact_seq: usize,
}

impl BoundedGraphUniqueChecker {
    fn new(
        stage: Arc<PhysicalBulkImportStage>,
        memory_budget_bytes: usize,
        descriptions: Vec<String>,
    ) -> Self {
        Self {
            stage,
            memory_budget_bytes,
            descriptions,
            chunk: BTreeSet::new(),
            chunk_bytes: 0,
            max_key_bytes: 0,
            spill_runs: Vec::new(),
            run_seq: 0,
            compact_seq: 0,
        }
    }

    fn duplicate_error(&self, key: &[u8]) -> HawDBError {
        let desc = key
            .get(..4)
            .and_then(|prefix| <[u8; 4]>::try_from(prefix).ok())
            .map(u32::from_be_bytes)
            .and_then(|ordinal| self.descriptions.get(ordinal as usize))
            .map(String::as_str)
            .unwrap_or("<unknown>");
        HawDBError::Storage(format!("unique constraint violation on {desc}"))
    }

    fn check_in_active_chunk(&self, key: &[u8]) -> Result<()> {
        if self.chunk.contains(key) {
            return Err(self.duplicate_error(key));
        }
        Ok(())
    }

    fn insert_keys(&mut self, keys: Vec<Vec<u8>>) -> Result<()> {
        for key in keys {
            if self.chunk.contains(&key) {
                return Err(self.duplicate_error(&key));
            }
            let entry_bytes = key
                .len()
                .saturating_add(std::mem::size_of::<Vec<u8>>())
                .saturating_add(64);
            if !self.chunk.is_empty()
                && self.chunk_bytes.saturating_add(entry_bytes) > self.memory_budget_bytes
            {
                self.spill_chunk()?;
            }
            self.max_key_bytes = self.max_key_bytes.max(key.len());
            self.chunk_bytes = self.chunk_bytes.saturating_add(entry_bytes);
            self.chunk.insert(key);
        }
        Ok(())
    }

    fn spill_chunk(&mut self) -> Result<()> {
        if self.chunk.is_empty() {
            return Ok(());
        }
        let run_name = format!("unique_run_{}.hawdb", self.run_seq);
        self.run_seq += 1;
        let mut writer = UniqueSpillRunWriter::create(&self.stage, &run_name)?;
        // `BTreeSet` yields keys in strictly ascending byte order.
        for key in std::mem::take(&mut self.chunk) {
            writer.push(&key)?;
        }
        let custody = writer.finish()?;
        self.spill_runs.push(custody);
        self.chunk_bytes = 0;

        // Keep the active run list strictly bounded even on multi-gigabyte
        // inputs by compacting the oldest `fan_in` runs once the run list
        // reaches 4 * fan_in (at least 16).
        let fan_in = unique_merge_fan_in_budget(self.memory_budget_bytes, self.max_key_bytes);
        let compact_threshold = fan_in.saturating_mul(4).max(16);
        if self.spill_runs.len() >= compact_threshold {
            let batch: Vec<ScratchFileCustody> = self.spill_runs.drain(..fan_in).collect();
            let merged_name = format!("unique_compact_{}.hawdb", self.compact_seq);
            self.compact_seq += 1;
            let merged = self.merge_runs_to_file(&batch, &merged_name)?;
            drop(batch);
            self.spill_runs.push(merged);
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        if self.spill_runs.is_empty() {
            self.chunk.clear();
            self.chunk_bytes = 0;
            return Ok(());
        }
        if !self.chunk.is_empty() {
            self.spill_chunk()?;
        }
        // Every `ScratchFileCustody` is an individual RAII guard bound to the
        // captured scratch directory and native file identity, so any error in
        // a later merge batch immediately unlinks earlier completed outputs of
        // the same pass as well as all remaining input runs.
        let mut runs: Vec<ScratchFileCustody> = std::mem::take(&mut self.spill_runs);
        let fan_in = unique_merge_fan_in_budget(self.memory_budget_bytes, self.max_key_bytes);
        let mut pass = 0usize;
        while runs.len() > fan_in {
            let mut next_pass_runs: Vec<ScratchFileCustody> =
                Vec::with_capacity(runs.len().div_ceil(fan_in));
            let mut chunk_idx = 0usize;
            while !runs.is_empty() {
                let take = runs.len().min(fan_in);
                let batch: Vec<ScratchFileCustody> = runs.drain(..take).collect();
                if batch.len() == 1 {
                    next_pass_runs.push(batch.into_iter().next().expect("single unique spill run"));
                    continue;
                }
                let merged_name = format!("unique_merge_{pass}_{chunk_idx}.hawdb");
                chunk_idx += 1;
                let merged = self.merge_runs_to_file(&batch, &merged_name)?;
                drop(batch);
                next_pass_runs.push(merged);
            }
            runs = next_pass_runs;
            pass += 1;
        }

        // Final k-way merge detecting any cross-run duplicates.
        let mut readers = Vec::with_capacity(runs.len());
        for run in &runs {
            readers.push(UniqueSpillRunReader::open(run)?);
        }
        let mut heap: BinaryHeap<Reverse<UniqueMergeHeapItem>> = BinaryHeap::new();
        for (run_idx, reader) in readers.iter_mut().enumerate() {
            if let Some(key) = reader.next_key()? {
                heap.push(Reverse(UniqueMergeHeapItem { key, run_idx }));
            }
        }
        let mut prev_key: Option<Vec<u8>> = None;
        while let Some(Reverse(item)) = heap.pop() {
            if prev_key.as_deref() == Some(item.key.as_slice()) {
                return Err(self.duplicate_error(&item.key));
            }
            if let Some(next_key) = readers[item.run_idx].next_key()? {
                heap.push(Reverse(UniqueMergeHeapItem {
                    key: next_key,
                    run_idx: item.run_idx,
                }));
            }
            prev_key = Some(item.key);
        }
        drop(readers);
        drop(runs);
        self.stage.remove_session_subdir(GRAPH_UNIQUE_SUBDIR_NAME)?;
        Ok(())
    }

    fn merge_runs_to_file(
        &self,
        inputs: &[ScratchFileCustody],
        output_name: &str,
    ) -> Result<ScratchFileCustody> {
        let mut readers = Vec::with_capacity(inputs.len());
        for run in inputs {
            readers.push(UniqueSpillRunReader::open(run)?);
        }
        let mut heap: BinaryHeap<Reverse<UniqueMergeHeapItem>> = BinaryHeap::new();
        for (run_idx, reader) in readers.iter_mut().enumerate() {
            if let Some(key) = reader.next_key()? {
                heap.push(Reverse(UniqueMergeHeapItem { key, run_idx }));
            }
        }
        let mut writer = UniqueSpillRunWriter::create(&self.stage, output_name)?;
        let mut prev_key: Option<Vec<u8>> = None;
        while let Some(Reverse(item)) = heap.pop() {
            if prev_key.as_deref() == Some(item.key.as_slice()) {
                return Err(self.duplicate_error(&item.key));
            }
            if let Some(next_key) = readers[item.run_idx].next_key()? {
                heap.push(Reverse(UniqueMergeHeapItem {
                    key: next_key,
                    run_idx: item.run_idx,
                }));
            }
            writer.push(&item.key)?;
            prev_key = Some(item.key);
        }
        writer.finish()
    }
}

fn unique_merge_fan_in_budget(memory_budget_bytes: usize, max_key_bytes: usize) -> usize {
    // Account for each open reader's BufReader plus one full wide key in the
    // merge heap, while reserving space for the output BufWriter and `prev_key`.
    let per_reader = GRAPH_UNIQUE_IO_BUFFER_BYTES
        .saturating_add(max_key_bytes)
        .saturating_add(64);
    let available = memory_budget_bytes
        .saturating_sub(GRAPH_UNIQUE_IO_BUFFER_BYTES.saturating_add(max_key_bytes));
    (available / per_reader.max(1)).clamp(2, MAX_GRAPH_UNIQUE_MERGE_FAN_IN)
}

struct UniqueMergeHeapItem {
    key: Vec<u8>,
    run_idx: usize,
}

impl PartialEq for UniqueMergeHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.run_idx == other.run_idx
    }
}

impl Eq for UniqueMergeHeapItem {}

impl PartialOrd for UniqueMergeHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for UniqueMergeHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.run_idx.cmp(&other.run_idx))
    }
}

struct UniqueSpillRunWriter {
    // Declared before `custody` so `out` closes its file handle BEFORE
    // `ScratchFileCustody::drop` unlinks the file on error (Windows safety).
    out: Option<BufWriter<File>>,
    custody: Option<ScratchFileCustody>,
    count: u64,
}

impl UniqueSpillRunWriter {
    fn create(stage: &Arc<PhysicalBulkImportStage>, file_name: &str) -> Result<Self> {
        let (file, custody) = stage.create_scratch_file(GRAPH_UNIQUE_SUBDIR_NAME, file_name)?;
        let mut out = BufWriter::with_capacity(GRAPH_UNIQUE_IO_BUFFER_BYTES, file);
        let mut writer = Self {
            out: None,
            custody: Some(custody),
            count: 0,
        };
        out.write_all(GRAPH_UNIQUE_RUN_HEADER)?;
        writer.out = Some(out);
        Ok(writer)
    }

    fn push(&mut self, key: &[u8]) -> Result<()> {
        let len = u32::try_from(key.len()).map_err(|_| {
            HawDBError::Storage("graph unique constraint key length exceeds u32".to_string())
        })?;
        if len == 0 || key.len() > MAX_GRAPH_UNIQUE_KEY_BYTES {
            return Err(HawDBError::Storage(format!(
                "graph unique constraint key length {} outside valid bounds",
                key.len()
            )));
        }
        let out = self.out.as_mut().expect("unique spill writer open");
        out.write_all(&len.to_le_bytes())?;
        out.write_all(key)?;
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("graph unique spill count overflow".to_string()))?;
        Ok(())
    }

    fn finish(mut self) -> Result<ScratchFileCustody> {
        let mut out = self.out.take().expect("unique spill writer open");
        out.write_all(&0u32.to_le_bytes())?;
        out.write_all(&self.count.to_le_bytes())?;
        out.flush()?;
        drop(out);
        Ok(self.custody.take().expect("unique spill custody present"))
    }
}

struct UniqueSpillRunReader {
    reader: BufReader<File>,
    keys_read: u64,
    eof: bool,
}

impl UniqueSpillRunReader {
    fn open(custody: &ScratchFileCustody) -> Result<Self> {
        let file = custody.open_read()?;
        let mut reader = BufReader::with_capacity(GRAPH_UNIQUE_IO_BUFFER_BYTES, file);
        let mut header = [0u8; 8];
        reader.read_exact(&mut header)?;
        if &header != GRAPH_UNIQUE_RUN_HEADER {
            return Err(HawDBError::Storage(
                "corrupt bulk graph unique spill run header".to_string(),
            ));
        }
        Ok(Self {
            reader,
            keys_read: 0,
            eof: false,
        })
    }

    fn next_key(&mut self) -> Result<Option<Vec<u8>>> {
        if self.eof {
            return Ok(None);
        }
        let mut len_bytes = [0u8; 4];
        self.reader.read_exact(&mut len_bytes).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "truncated bulk graph unique spill key length: {error}"
                ))
            })
        })?;
        let len = u32::from_le_bytes(len_bytes) as usize;
        if len == 0 {
            let mut count_bytes = [0u8; 8];
            self.reader.read_exact(&mut count_bytes).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "truncated bulk graph unique spill trailer: {error}"
                    ))
                })
            })?;
            let expected = u64::from_le_bytes(count_bytes);
            if expected != self.keys_read {
                return Err(HawDBError::Storage(format!(
                    "corrupt bulk graph unique spill count: expected {expected}, read {}",
                    self.keys_read
                )));
            }
            let mut trailing = [0u8; 1];
            if self.reader.read(&mut trailing)? != 0 {
                return Err(HawDBError::Storage(
                    "corrupt bulk graph unique spill has trailing bytes after EOF trailer"
                        .to_string(),
                ));
            }
            self.eof = true;
            return Ok(None);
        }
        if len > MAX_GRAPH_UNIQUE_KEY_BYTES {
            return Err(HawDBError::Storage(format!(
                "corrupt bulk graph unique spill key length {len} exceeds maximum {MAX_GRAPH_UNIQUE_KEY_BYTES}"
            )));
        }
        let mut key = vec![0u8; len];
        self.reader.read_exact(&mut key)?;
        self.keys_read = self.keys_read.checked_add(1).ok_or_else(|| {
            HawDBError::Storage("graph unique spill read count overflow".to_string())
        })?;
        Ok(Some(key))
    }
}

/// Lossless canonical key encoding whose byte equality matches `Value::PartialEq`
/// (`Value::Ord` / `f64::total_cmp` / `Decimal::cmp` / `temporal::datetime_cmp`).
fn encode_unique_constraint_key(ordinal: u32, value: &Value) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(32);
    out.extend_from_slice(&ordinal.to_be_bytes());
    encode_canonical_unique_value(&mut out, value);
    if out.len() > MAX_GRAPH_UNIQUE_KEY_BYTES {
        return Err(HawDBError::Storage(format!(
            "unique constraint value encodes to {} bytes, exceeding limit {MAX_GRAPH_UNIQUE_KEY_BYTES}",
            out.len()
        )));
    }
    Ok(out)
}

fn encode_canonical_unique_value(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => out.push(0),
        Value::Bool(v) => {
            out.push(1);
            out.push(u8::from(*v));
        }
        Value::Int(v) => {
            out.push(2);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::Float(v) => {
            // `Value::Ord` compares `Float` with `f64::total_cmp`, which
            // distinguishes `-0.0` from `+0.0` and distinct NaN bit patterns.
            out.push(3);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        Value::Decimal(v) => {
            out.push(4);
            out.extend_from_slice(&v.to_ordered_bytes());
        }
        Value::String(s) => {
            out.push(5);
            out.extend_from_slice(&(s.len() as u64).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        Value::Binary(b) => {
            out.push(6);
            out.extend_from_slice(&(b.len() as u64).to_le_bytes());
            out.extend_from_slice(b);
        }
        Value::Vector(v) => {
            let encoded = v.encoded();
            out.push(7);
            out.extend_from_slice(&(encoded.len() as u64).to_le_bytes());
            out.extend_from_slice(encoded);
        }
        Value::Uuid(u) => {
            out.push(8);
            out.extend_from_slice(u.as_bytes());
        }
        Value::List(items) => {
            out.push(9);
            out.extend_from_slice(&(items.len() as u64).to_le_bytes());
            for item in items {
                encode_canonical_unique_value(out, item);
            }
        }
        Value::Map(map) => {
            out.push(10);
            out.extend_from_slice(&(map.len() as u64).to_le_bytes());
            for (k, v) in map {
                out.extend_from_slice(&(k.len() as u64).to_le_bytes());
                out.extend_from_slice(k.as_bytes());
                encode_canonical_unique_value(out, v);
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
            out.push(tag);
            out.extend_from_slice(&(kind.payload_len() as u64).to_le_bytes());
            hawdb_core::temporal::codec::encode_payload(value, out)
                .expect("temporal values encode");
        }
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
