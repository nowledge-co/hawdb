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

use crate::{relational::RelationalPrimaryKeyChangeCapture, NodeId, NodeRecord, RelId, RelRecord};
use hawdb_core::{Catalog, SchemaObjectState, Value};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

#[doc(hidden)]
pub mod artifact;

pub(crate) mod predicate_checkpoint;
mod predicate_decode;

pub use hawdb_storage_contracts::projection::{
    ProjectedGraphDefinition, ProjectedRelationshipPredicate,
};

#[doc(hidden)]
pub fn predicate_matches_with_work_context(
    predicate: &ProjectedRelationshipPredicate,
    properties: &BTreeMap<String, Value>,
    work: &crate::background::CheckpointWorkContext,
) -> crate::Result<bool> {
    predicate_checkpoint::evaluate::matches(predicate, properties, work)
}

pub(crate) fn encode_projected_relationship_predicates(
    predicates: &BTreeMap<String, ProjectedRelationshipPredicate>,
) -> String {
    let value = Value::Map(
        predicates
            .iter()
            .map(|(rel_type, predicate)| {
                (
                    rel_type.clone(),
                    projected_relationship_predicate_to_value(predicate),
                )
            })
            .collect(),
    );
    crate::text::encode_value(&value)
}

pub(crate) fn decode_projected_relationship_predicates(
    encoded: &str,
) -> crate::Result<BTreeMap<String, ProjectedRelationshipPredicate>> {
    if encoded.is_empty() {
        return Ok(BTreeMap::new());
    }
    let Value::Map(predicates) = crate::text::decode_value(encoded)? else {
        return Err(crate::HawDBError::Storage(
            "projected relationship predicates must decode to a map".to_string(),
        ));
    };
    predicates
        .into_iter()
        .map(|(rel_type, predicate)| {
            projected_relationship_predicate_from_value(predicate)
                .map(|predicate| (rel_type, predicate))
        })
        .collect()
}

fn projected_relationship_predicate_to_value(predicate: &ProjectedRelationshipPredicate) -> Value {
    match predicate {
        ProjectedRelationshipPredicate::And(predicates) => Value::List(vec![
            Value::String("and".to_string()),
            Value::List(
                predicates
                    .iter()
                    .map(projected_relationship_predicate_to_value)
                    .collect(),
            ),
        ]),
        ProjectedRelationshipPredicate::Or(predicates) => Value::List(vec![
            Value::String("or".to_string()),
            Value::List(
                predicates
                    .iter()
                    .map(projected_relationship_predicate_to_value)
                    .collect(),
            ),
        ]),
        ProjectedRelationshipPredicate::Eq { property, value } => Value::List(vec![
            Value::String("eq".to_string()),
            Value::String(property.clone()),
            value.clone(),
        ]),
        ProjectedRelationshipPredicate::Ne { property, value } => Value::List(vec![
            Value::String("ne".to_string()),
            Value::String(property.clone()),
            value.clone(),
        ]),
        ProjectedRelationshipPredicate::Lt { property, value } => Value::List(vec![
            Value::String("lt".to_string()),
            Value::String(property.clone()),
            value.clone(),
        ]),
        ProjectedRelationshipPredicate::Lte { property, value } => Value::List(vec![
            Value::String("lte".to_string()),
            Value::String(property.clone()),
            value.clone(),
        ]),
        ProjectedRelationshipPredicate::Gt { property, value } => Value::List(vec![
            Value::String("gt".to_string()),
            Value::String(property.clone()),
            value.clone(),
        ]),
        ProjectedRelationshipPredicate::Gte { property, value } => Value::List(vec![
            Value::String("gte".to_string()),
            Value::String(property.clone()),
            value.clone(),
        ]),
        ProjectedRelationshipPredicate::IsNull { property } => Value::List(vec![
            Value::String("is_null".to_string()),
            Value::String(property.clone()),
        ]),
        ProjectedRelationshipPredicate::IsNotNull { property } => Value::List(vec![
            Value::String("is_not_null".to_string()),
            Value::String(property.clone()),
        ]),
    }
}

struct OrdinaryPredicateDecoder;

impl predicate_decode::Decoder for OrdinaryPredicateDecoder {
    fn visit(&self) -> crate::Result<()> {
        Ok(())
    }

    fn push(
        &self,
        values: &mut Vec<ProjectedRelationshipPredicate>,
        value: ProjectedRelationshipPredicate,
    ) -> crate::Result<()> {
        values.push(value);
        Ok(())
    }
}

fn projected_relationship_predicate_from_value(
    value: Value,
) -> crate::Result<ProjectedRelationshipPredicate> {
    predicate_decode::decode(value, &OrdinaryPredicateDecoder)
}

/// Control flow a projection scan visitor returns to the scan driver.
pub use hawdb_core::projection::{
    CommunityAssignment, GraphAlgorithmMemoryEstimate, HierarchicalCommunityAssignment,
    LouvainOptions, PageRankOptions, PageRankScore, ProjectionLayout,
    ProjectionMemoryAdmissionError, ProjectionMemoryBudget, ProjectionMemoryEstimate,
    ProjectionScanControl, ProjectionSource,
};

use crate::store::{GraphScanControl, GraphStore};

impl ProjectionSource for GraphStore {
    fn visit_projection_nodes(
        &self,
        visitor: &mut dyn FnMut(NodeRecord) -> ProjectionScanControl,
    ) -> std::result::Result<ProjectionScanControl, String> {
        self.visit_nodes_owned(None, |node| match visitor(node) {
            ProjectionScanControl::Continue => GraphScanControl::Continue,
            ProjectionScanControl::Stop => GraphScanControl::Stop,
        })
        .map(|control| match control {
            GraphScanControl::Continue => ProjectionScanControl::Continue,
            GraphScanControl::Stop => ProjectionScanControl::Stop,
        })
        .map_err(|error| error.to_string())
    }

    fn visit_projection_relationships(
        &self,
        visitor: &mut dyn FnMut(crate::RelRecord) -> ProjectionScanControl,
    ) -> std::result::Result<ProjectionScanControl, String> {
        for relationship in self.relationship_records_owned() {
            let relationship = relationship.map_err(|error| error.to_string())?;
            if visitor(relationship) == ProjectionScanControl::Stop {
                return Ok(ProjectionScanControl::Stop);
            }
        }
        Ok(ProjectionScanControl::Continue)
    }
}
/// Stable graph-to-search projection identity owned by the storage contract.
pub fn projection_document_id_for_node(catalog: &Catalog, node: &NodeRecord) -> Option<String> {
    let kind = node.labels.iter().find_map(|label_id| {
        catalog
            .label_name(*label_id)
            .and_then(projection_kind_for_label)
    })?;
    let external_id = node
        .properties
        .get("id")
        .map(projection_value_to_string)
        .filter(|id| !id.is_empty())
        .unwrap_or_else(|| node.id.0.to_string());
    Some(format!("{kind}:{external_id}"))
}

pub fn projection_document_id_for_label_and_properties(
    label: &str,
    properties: &BTreeMap<String, Value>,
    node_id: NodeId,
) -> Option<String> {
    let kind = projection_kind_for_label(label)?;
    let external_id = properties
        .get("id")
        .map(projection_value_to_string)
        .filter(|id| !id.is_empty())
        .unwrap_or_else(|| node_id.0.to_string());
    Some(format!("{kind}:{external_id}"))
}

/// Stable relationship-to-search projection identity owned by the storage
/// contract. Never falls back to ephemeral physical [`RelId`].
pub fn projection_document_id_for_relationship(
    catalog: &Catalog,
    relationship: &RelRecord,
    stable_id: Option<&Value>,
) -> Option<String> {
    let rel_type = catalog.rel_type_name(relationship.rel_type)?;
    projection_document_id_for_rel_type_and_properties(
        rel_type,
        &relationship.properties,
        stable_id,
    )
}

/// Use identical scalar validation for document creation, deletion and snapshot rebind.
#[doc(hidden)]
pub fn relationship_projection_scalar_id(value: &Value) -> Option<String> {
    match value {
        Value::Null | Value::List(_) | Value::Map(_) | Value::Vector(_) | Value::Binary(_) => None,
        _ => {
            let s = projection_value_to_string(value);
            (!s.trim().is_empty() && !s.chars().any(char::is_control)).then_some(s)
        }
    }
}

/// Builds `relationship:<rel_type>:<external_id>` from `properties["id"]` or
/// an explicit `stable_id` mapping. Rejects empty, whitespace-only, or
/// control-character segments and `:` inside `rel_type`. Returns `None` when
/// neither yields a valid non-empty scalar/temporal external identifier.
pub fn projection_document_id_for_rel_type_and_properties(
    rel_type: &str,
    properties: &BTreeMap<String, Value>,
    stable_id: Option<&Value>,
) -> Option<String> {
    if rel_type.trim().is_empty()
        || rel_type.contains(':')
        || rel_type.chars().any(char::is_control)
    {
        return None;
    }
    let external_id = properties
        .get("id")
        .and_then(relationship_projection_scalar_id)
        .or_else(|| stable_id.and_then(relationship_projection_scalar_id))?;
    Some(format!("relationship:{rel_type}:{external_id}"))
}

fn projection_kind_for_label(label: &str) -> Option<&'static str> {
    match label {
        "Memory" | "memory" => Some("memory"),
        "Message" | "message" => Some("message"),
        "Entity" | "entity" => Some("entity"),
        "Source" | "source" => Some("source"),
        "SourceChunk" | "source_chunk" | "chunk" => Some("source_chunk"),
        "Community" | "community" => Some("community"),
        _ => None,
    }
}

fn projection_value_to_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Bool(value) => value.to_string(),
        Value::Int(value) => value.to_string(),
        Value::Decimal(value) => value.to_string(),
        Value::Float(value) => value.to_string(),
        Value::String(value) => value.clone(),
        Value::Binary(value) => format!(
            "\\x{}",
            value
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        ),
        Value::Uuid(value) => value.to_string(),
        Value::Vector(_)
        | Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => value.to_string(),
        Value::List(values) => values
            .iter()
            .map(projection_value_to_string)
            .collect::<Vec<_>>()
            .join(","),
        Value::Map(values) => values
            .iter()
            .map(|(key, value)| format!("{key}:{}", projection_value_to_string(value)))
            .collect::<Vec<_>>()
            .join(","),
    }
}

/// Durable, storage-neutral representation of a materialized graph projection.
///
/// Analytics runtimes may construct their own execution view from these CSR and
/// CSC arrays, but storage never depends on a particular graph algorithm crate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedGraphArtifactData {
    pub nodes: Vec<NodeId>,
    pub csr_offsets: Vec<usize>,
    pub csr_targets: Vec<usize>,
    pub csc_offsets: Vec<usize>,
    pub csc_sources: Vec<usize>,
}

/// Checkpointed materialized projection metadata and its storage representation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedGraphArtifact {
    pub projection_epoch: u64,
    pub commit_epoch: u64,
    pub definition: ProjectedGraphDefinition,
    pub data: ProjectedGraphArtifactData,
}

impl ProjectedGraphArtifactData {
    pub fn new(
        nodes: Vec<NodeId>,
        csr_offsets: Vec<usize>,
        csr_targets: Vec<usize>,
        csc_offsets: Vec<usize>,
        csc_sources: Vec<usize>,
    ) -> std::result::Result<Self, String> {
        Self::new_with_work_context(
            nodes,
            csr_offsets,
            csr_targets,
            csc_offsets,
            csc_sources,
            &crate::background::CheckpointWorkContext::default(),
        )
        .map_err(|error| match error {
            hawdb_core::HawDBError::Storage(message) => message,
            error => error.to_string(),
        })
    }

    pub(crate) fn new_with_work_context(
        nodes: Vec<NodeId>,
        csr_offsets: Vec<usize>,
        csr_targets: Vec<usize>,
        csc_offsets: Vec<usize>,
        csc_sources: Vec<usize>,
        work: &crate::background::CheckpointWorkContext,
    ) -> hawdb_core::Result<Self> {
        validate_offsets(
            "csr_offsets",
            nodes.len(),
            &csr_offsets,
            csr_targets.len(),
            work,
        )?;
        validate_offsets(
            "csc_offsets",
            nodes.len(),
            &csc_offsets,
            csc_sources.len(),
            work,
        )?;
        validate_indexes("csr_targets", nodes.len(), &csr_targets, work)?;
        validate_indexes("csc_sources", nodes.len(), &csc_sources, work)?;
        if csr_targets.len() != csc_sources.len() {
            return Err(hawdb_core::HawDBError::Storage(
                "projected graph CSR and CSC edge counts differ".to_string(),
            ));
        }
        work.checkpoint()
            .map_err(hawdb_core::HawDBError::from_storage_error)?;
        Ok(Self {
            nodes,
            csr_offsets,
            csr_targets,
            csc_offsets,
            csc_sources,
        })
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }
    pub fn edge_count(&self) -> usize {
        self.csr_targets.len()
    }
}

fn validate_offsets(
    name: &str,
    node_count: usize,
    offsets: &[usize],
    edge_count: usize,
    work: &crate::background::CheckpointWorkContext,
) -> hawdb_core::Result<()> {
    let unit = work
        .start_unit()
        .map_err(hawdb_core::HawDBError::from_storage_error)?;
    if offsets.len() != node_count.saturating_add(1)
        || offsets.first() != Some(&0)
        || offsets.last() != Some(&edge_count)
    {
        return Err(hawdb_core::HawDBError::Storage(format!(
            "invalid projected graph {name}"
        )));
    }
    unit.finish();
    let mut previous = 0;
    for block in offsets.chunks(1024) {
        let unit = work
            .start_unit()
            .map_err(hawdb_core::HawDBError::from_storage_error)?;
        if block.first().is_some_and(|offset| previous > *offset)
            || block.windows(2).any(|pair| pair[0] > pair[1])
        {
            return Err(hawdb_core::HawDBError::Storage(format!(
                "invalid projected graph {name}"
            )));
        }
        previous = *block.last().expect("offset chunks are non-empty");
        unit.finish();
    }
    work.checkpoint()
        .map_err(hawdb_core::HawDBError::from_storage_error)?;
    Ok(())
}

fn validate_indexes(
    name: &str,
    node_count: usize,
    indexes: &[usize],
    work: &crate::background::CheckpointWorkContext,
) -> hawdb_core::Result<()> {
    for block in indexes.chunks(1024) {
        let unit = work
            .start_unit()
            .map_err(hawdb_core::HawDBError::from_storage_error)?;
        if block.iter().any(|index| *index >= node_count) {
            return Err(hawdb_core::HawDBError::Storage(format!(
                "projected graph {name} contains an out-of-range node index"
            )));
        }
        unit.finish();
    }
    work.checkpoint()
        .map_err(hawdb_core::HawDBError::from_storage_error)?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedGraphStatus {
    pub name: String,
    pub node_labels: Vec<String>,
    pub rel_types: Vec<String>,
    pub projection_epoch: Option<u64>,
    pub commit_epoch: Option<u64>,
    pub node_count: Option<usize>,
    pub edge_count: Option<usize>,
    pub reusable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageReclamationWatermark {
    pub current_commit_epoch: u64,
    pub checkpoint_epoch: Option<u64>,
    pub checkpoint_commit_epoch: Option<u64>,
    pub oldest_reader_commit_epoch: Option<u64>,
    pub safe_reclaim_commit_epoch: u64,
    pub durable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StorageRecoveryReport {
    pub open_timings: StorageOpenTimings,
    pub durable: bool,
    pub recovery_mode: crate::config::RecoveryMode,
    pub max_wal_replay_entries: Option<usize>,
    pub max_wal_replay_bytes: Option<u64>,
    pub max_wal_record_bytes: Option<usize>,
    pub checkpoint_epoch: Option<u64>,
    pub checkpoint_commit_epoch: Option<u64>,
    pub wal_present: bool,
    pub wal_generation: Option<u64>,
    pub wal_replay_start_lsn: Option<u64>,
    pub next_lsn_after_replay: Option<u64>,
    pub replayed_wal_entries: usize,
    pub replayed_wal_bytes: u64,
    pub torn_tail_ignored: bool,
    pub torn_tail_repaired: bool,
    pub discarded_wal_tail_bytes: u64,
    pub torn_tail_reason: Option<String>,
    pub wal_repair: Option<crate::doctor::WalTailRepairReport>,
    pub recovered_commit_epoch: u64,
}

/// Monotonic elapsed-time observations for one durable database open.
///
/// These measurements are deliberately separated from recovery correctness:
/// they make manifest/root work and WAL replay independently observable
/// without changing which durable state is accepted. The phase intervals are
/// sequential and therefore their saturated sum must not exceed the total.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StorageOpenTimings {
    pub durable_manifest_open_micros: u64,
    pub checkpoint_root_open_micros: u64,
    pub wal_replay_micros: u64,
    pub post_replay_open_micros: u64,
    pub total_open_micros: u64,
}

impl StorageOpenTimings {
    pub fn accounted_micros(self) -> u64 {
        self.durable_manifest_open_micros
            .saturating_add(self.checkpoint_root_open_micros)
            .saturating_add(self.wal_replay_micros)
            .saturating_add(self.post_replay_open_micros)
    }

    pub fn unaccounted_micros(self) -> u64 {
        self.total_open_micros
            .saturating_sub(self.accounted_micros())
    }

    pub fn is_consistent(self) -> bool {
        self.accounted_micros() <= self.total_open_micros
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StoreStableIdMapping {
    pub node_stable_ids: BTreeMap<NodeId, Value>,
    pub relationship_stable_ids: BTreeMap<RelId, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaMaintenanceAction {
    pub object_type: String,
    pub object: String,
    pub from_state: SchemaObjectState,
    pub to_state: Option<SchemaObjectState>,
    pub action: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaMaintenancePlanItem {
    pub object_type: String,
    pub object: String,
    pub from_state: SchemaObjectState,
    pub to_state: Option<SchemaObjectState>,
    pub action: String,
    pub estimated_operations: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropertyIndexProjectionRebuildAction {
    pub index_kind: String,
    pub label: String,
    pub properties: Vec<String>,
    pub estimated_operations: usize,
    pub indexed_entries: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchProjectionChange {
    pub commit_epoch: u64,
    /// Native changed-node candidates, including deleted nodes. A projector
    /// hydrates the pinned end epoch and retracts its own ID when absent.
    pub upsert_node_ids: Vec<u64>,
    pub delete_document_ids: Vec<String>,
    pub relational_primary_key_changes: RelationalPrimaryKeyChangeCapture,
}

impl SearchProjectionChange {
    pub const fn mutation_id(&self) -> SearchProjectionMutationId {
        SearchProjectionMutationId(self.commit_epoch)
    }

    pub fn operation_count(&self) -> usize {
        self.upsert_node_ids
            .len()
            .saturating_add(self.delete_document_ids.len())
            .saturating_add(self.relational_primary_key_changes.operation_count())
    }

    pub fn estimated_retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(
                self.upsert_node_ids
                    .capacity()
                    .saturating_mul(std::mem::size_of::<u64>()),
            )
            .saturating_add(
                self.delete_document_ids
                    .capacity()
                    .saturating_mul(std::mem::size_of::<String>()),
            )
            .saturating_add(
                self.delete_document_ids
                    .iter()
                    .map(String::capacity)
                    .sum::<usize>(),
            )
            .saturating_add(
                self.relational_primary_key_changes
                    .estimated_retained_bytes(),
            )
    }
}

pub type SearchProjectionGraphChange = SearchProjectionChange;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SearchProjectionMutationId(pub u64);

impl SearchProjectionMutationId {
    pub const fn commit_epoch(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchProjectionChangefeedStatus {
    pub graph_commit_epoch: u64,
    pub resume_floor_commit_epoch: u64,
    pub oldest_retained_mutation_id: Option<SearchProjectionMutationId>,
    pub newest_retained_mutation_id: Option<SearchProjectionMutationId>,
    pub first_rebuild_required_mutation_id: Option<SearchProjectionMutationId>,
    pub retained_mutation_count: usize,
    pub retained_bytes: usize,
    pub max_retained_bytes: Option<usize>,
    pub restart_recoverable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchProjectionChangefeedReadiness {
    pub ready: bool,
    pub incremental_ready: bool,
    pub graph_commit_epoch: u64,
    pub projection_source_graph_commit_epoch: Option<u64>,
    pub durable_projection_source_graph_commit_epoch: Option<u64>,
    pub resume_floor_commit_epoch: u64,
    pub restart_recoverable: bool,
    pub max_operations: Option<usize>,
    pub blocker_codes: Vec<String>,
}

impl SearchProjectionChangefeedStatus {
    pub const fn required_projection_commit_epoch(self) -> u64 {
        let newest_retained_epoch = match self.newest_retained_mutation_id {
            Some(mutation_id) => mutation_id.commit_epoch(),
            None => 0,
        };
        if newest_retained_epoch > self.resume_floor_commit_epoch {
            newest_retained_epoch
        } else {
            self.resume_floor_commit_epoch
        }
    }

    pub const fn projection_commit_lag_after(self, projection_commit_epoch: u64) -> u64 {
        self.required_projection_commit_epoch()
            .saturating_sub(projection_commit_epoch)
    }

    pub const fn can_resume_after(self, source_graph_commit_epoch: u64) -> bool {
        source_graph_commit_epoch >= self.resume_floor_commit_epoch
            && source_graph_commit_epoch <= self.graph_commit_epoch
    }

    pub const fn requires_rebuild_after(self, source_graph_commit_epoch: u64) -> bool {
        source_graph_commit_epoch < self.resume_floor_commit_epoch
    }

    pub fn readiness_after(
        self,
        projection_source_graph_commit_epoch: Option<u64>,
        durable_projection_source_graph_commit_epoch: Option<u64>,
        require_restart_recoverable: bool,
        max_operations: Option<usize>,
    ) -> SearchProjectionChangefeedReadiness {
        let resume_epoch = projection_source_graph_commit_epoch.unwrap_or(0);
        let mut blocker_codes = Vec::new();
        if self.requires_rebuild_after(resume_epoch) {
            blocker_codes.push("search_projection_changefeed_resume_floor_expired".to_string());
        }
        if self
            .first_rebuild_required_mutation_id
            .is_some_and(|mutation_id| mutation_id.commit_epoch() > resume_epoch)
        {
            blocker_codes.push("search_projection_changefeed_rebuild_barrier".to_string());
        }
        if resume_epoch > self.graph_commit_epoch {
            blocker_codes.push("search_projection_source_graph_epoch_ahead".to_string());
        }
        if require_restart_recoverable && !self.restart_recoverable {
            blocker_codes.push("search_projection_changefeed_not_restart_recoverable".to_string());
        }
        if let Some(durable_epoch) = durable_projection_source_graph_commit_epoch
            && durable_epoch > self.graph_commit_epoch
        {
            blocker_codes.push("search_projection_durable_source_graph_epoch_ahead".to_string());
        }
        if let Some(0) = max_operations {
            blocker_codes.push("search_projection_changefeed_batch_limit_zero".to_string());
        }
        let incremental_ready = blocker_codes.is_empty();
        SearchProjectionChangefeedReadiness {
            ready: incremental_ready,
            incremental_ready,
            graph_commit_epoch: self.graph_commit_epoch,
            projection_source_graph_commit_epoch,
            durable_projection_source_graph_commit_epoch,
            resume_floor_commit_epoch: self.resume_floor_commit_epoch,
            restart_recoverable: self.restart_recoverable,
            max_operations,
            blocker_codes,
        }
    }
}

pub const DEFAULT_MAX_RELATIONSHIP_SEARCH_CHANGES: usize = 4_096;
pub const DEFAULT_MAX_RELATIONSHIP_SEARCH_CHANGE_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationshipChangeCaptureLimits {
    pub max_entries: NonZeroUsize,
    pub max_bytes: NonZeroUsize,
}

impl Default for RelationshipChangeCaptureLimits {
    fn default() -> Self {
        Self {
            max_entries: NonZeroUsize::new(DEFAULT_MAX_RELATIONSHIP_SEARCH_CHANGES)
                .expect("default max relationship search changes is non-zero"),
            max_bytes: NonZeroUsize::new(DEFAULT_MAX_RELATIONSHIP_SEARCH_CHANGE_BYTES)
                .expect("default max relationship search change bytes is non-zero"),
        }
    }
}

impl RelationshipChangeCaptureLimits {
    pub const fn new(max_entries: NonZeroUsize, max_bytes: NonZeroUsize) -> Self {
        Self {
            max_entries,
            max_bytes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationshipChangeRebuildReason {
    SchemaRewrite,
    CaptureLimitExceeded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationshipChangeCapture {
    Captured {
        upsert_rel_ids: Vec<u64>,
        delete_rel_document_ids: Vec<String>,
        encoded_bytes: usize,
    },
    RequiresRebuild {
        reason: RelationshipChangeRebuildReason,
    },
}

impl RelationshipChangeCapture {
    pub fn operation_count(&self) -> usize {
        match self {
            Self::Captured {
                upsert_rel_ids,
                delete_rel_document_ids,
                ..
            } => upsert_rel_ids
                .len()
                .saturating_add(delete_rel_document_ids.len()),
            Self::RequiresRebuild { .. } => 0,
        }
    }

    pub const fn encoded_bytes(&self) -> usize {
        match self {
            Self::Captured { encoded_bytes, .. } => *encoded_bytes,
            Self::RequiresRebuild { .. } => 0,
        }
    }

    pub fn estimated_retained_bytes(&self) -> usize {
        match self {
            Self::Captured {
                upsert_rel_ids,
                delete_rel_document_ids,
                ..
            } => std::mem::size_of::<Self>()
                .saturating_add(
                    upsert_rel_ids
                        .capacity()
                        .saturating_mul(std::mem::size_of::<u64>()),
                )
                .saturating_add(
                    delete_rel_document_ids
                        .capacity()
                        .saturating_mul(std::mem::size_of::<String>()),
                )
                .saturating_add(
                    delete_rel_document_ids
                        .iter()
                        .map(String::capacity)
                        .sum::<usize>(),
                ),
            Self::RequiresRebuild { .. } => std::mem::size_of::<Self>(),
        }
    }

    pub const fn requires_rebuild(&self) -> bool {
        matches!(self, Self::RequiresRebuild { .. })
    }

    pub fn exceeds_limits(&self, limits: RelationshipChangeCaptureLimits) -> bool {
        match self {
            Self::Captured {
                upsert_rel_ids,
                delete_rel_document_ids,
                encoded_bytes,
            } => {
                upsert_rel_ids
                    .len()
                    .saturating_add(delete_rel_document_ids.len())
                    > limits.max_entries.get()
                    || *encoded_bytes > limits.max_bytes.get()
            }
            Self::RequiresRebuild { .. } => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchProjectionRelationshipChange {
    pub commit_epoch: u64,
    pub changes: RelationshipChangeCapture,
}

impl SearchProjectionRelationshipChange {
    pub const fn mutation_id(&self) -> SearchProjectionMutationId {
        SearchProjectionMutationId(self.commit_epoch)
    }

    pub fn operation_count(&self) -> usize {
        self.changes.operation_count()
    }

    pub fn estimated_retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(self.changes.estimated_retained_bytes())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchProjectionRelationshipChangefeedStatus {
    pub enabled: bool,
    pub graph_commit_epoch: u64,
    pub resume_floor_commit_epoch: u64,
    pub oldest_retained_mutation_id: Option<SearchProjectionMutationId>,
    pub newest_retained_mutation_id: Option<SearchProjectionMutationId>,
    pub first_rebuild_required_mutation_id: Option<SearchProjectionMutationId>,
    pub retained_mutation_count: usize,
    pub retained_bytes: usize,
    pub max_retained_bytes: Option<usize>,
    pub restart_recoverable: bool,
}

impl SearchProjectionRelationshipChangefeedStatus {
    pub const fn can_resume_after(self, source_graph_commit_epoch: u64) -> bool {
        self.enabled
            && source_graph_commit_epoch >= self.resume_floor_commit_epoch
            && source_graph_commit_epoch <= self.graph_commit_epoch
    }

    pub const fn is_cursor_ahead(self, source_graph_commit_epoch: u64) -> bool {
        source_graph_commit_epoch > self.graph_commit_epoch
    }

    pub const fn requires_rebuild_after(self, source_graph_commit_epoch: u64) -> bool {
        !self.enabled || source_graph_commit_epoch < self.resume_floor_commit_epoch
    }
}

#[cfg(test)]
mod tests {
    use super::{projection_document_id_for_node, ProjectedGraphArtifactData};
    use crate::{NodeId, NodeRecord, RelId, RelRecord};
    use hawdb_core::{Catalog, Value};
    use std::collections::{BTreeMap, BTreeSet};

    #[test]
    fn projected_graph_artifact_data_validates_both_adjacency_views() {
        let artifact = ProjectedGraphArtifactData::new(
            vec![NodeId(4), NodeId(9)],
            vec![0, 1, 2],
            vec![1, 0],
            vec![0, 1, 2],
            vec![1, 0],
        )
        .unwrap();
        assert_eq!(artifact.node_count(), 2);
        assert_eq!(artifact.edge_count(), 2);

        assert!(ProjectedGraphArtifactData::new(
            vec![NodeId(4)],
            vec![0, 2],
            vec![0],
            vec![0, 1],
            vec![0],
        )
        .is_err());
    }

    #[test]
    fn projection_document_identity_preserves_label_aliases_and_id_fallback() {
        let mut catalog = Catalog::default();
        let source_chunk = catalog.get_or_create_label("SourceChunk");
        let node = NodeRecord {
            id: NodeId(7),
            labels: BTreeSet::from([source_chunk]),
            properties: BTreeMap::from([("id".to_string(), Value::Int(42))]),
        };
        assert_eq!(
            projection_document_id_for_node(&catalog, &node),
            Some("source_chunk:42".to_string())
        );

        let fallback = NodeRecord {
            id: NodeId(9),
            labels: BTreeSet::from([source_chunk]),
            properties: BTreeMap::new(),
        };
        assert_eq!(
            projection_document_id_for_node(&catalog, &fallback),
            Some("source_chunk:9".to_string())
        );
    }

    #[test]
    fn projection_document_id_for_relationship_never_falls_back_to_physical_rel_id() {
        let mut catalog = Catalog::default();
        let rel_type = catalog.get_or_create_rel_type("RELATES_TO");
        let with_id = RelRecord {
            id: RelId(42),
            source: NodeId(1),
            target: NodeId(2),
            rel_type,
            properties: BTreeMap::from([("id".to_string(), Value::String("edge-1".to_string()))]),
        };
        assert_eq!(
            super::projection_document_id_for_relationship(&catalog, &with_id, None),
            Some("relationship:RELATES_TO:edge-1".to_string())
        );

        let without_id = RelRecord {
            id: RelId(99),
            source: NodeId(1),
            target: NodeId(2),
            rel_type,
            properties: BTreeMap::new(),
        };
        assert_eq!(
            super::projection_document_id_for_relationship(&catalog, &without_id, None),
            None
        );
        let mapped = Value::String("uuid-99".to_string());
        assert_eq!(
            super::projection_document_id_for_relationship(&catalog, &without_id, Some(&mapped)),
            Some("relationship:RELATES_TO:uuid-99".to_string())
        );
    }
}
