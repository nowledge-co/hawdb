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

//! Pre-WAL projection capture from canonical metadata and live overlays.

use super::*;
use crate::projection::{
    projection_document_id_for_label_and_properties, projection_document_id_for_relationship,
    RelationshipChangeCapture, RelationshipChangeRebuildReason, SearchProjectionRelationshipChange,
};

// Cancellation and local admission are checked between bounded groups, not
// for every metadata lookup in the replay hot loop. This is not a commit cap.
const CHECKPOINT_WORK_ITEMS: usize = 1024;
const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_PREIMAGE_BYTES: usize = 64 * 1024;
const MAX_DEPTH: usize = 64;

/// These effects cannot be reconstructed from the point graph/relational feed.
/// Keep the match exhaustive: a new WAL family must choose its capture contract.
/// The same decision is used before append, after successful direct append, and
/// during replay. Excessively nested batches conservatively require rebuild.
pub(super) fn projection_wal_requires_rebuild(ops: &[WalOp]) -> bool {
    fn requires(op: &WalOp, depth: usize) -> bool {
        if depth > MAX_DEPTH {
            return true;
        }
        match op {
            // Retiring a descriptor can hide or discard stored values without
            // a point record effect, so the feed cannot name what changed.
            WalOp::AlterTableState { state, .. } | WalOp::AlterPropertyState { state, .. } => {
                matches!(state, SchemaObjectState::DeleteOnly | SchemaObjectState::Gc)
            }
            WalOp::GcTableDescriptor { .. }
            | WalOp::GcPropertyDescriptor { .. }
            | WalOp::MarkInitialImportSource { .. } => true,
            // Additive catalog effects change no record. Descriptor state is
            // catalog metadata: graph reads, the search rebuild source and
            // delta hydration never filter by it (non-retiring states above
            // only gate planner proofs, constraints and write-time defaults).
            // A declared default reaches existing records only through
            // backfill, whose fills are point property writes the collector
            // captures. These commits are complete, usually empty, captures.
            WalOp::CreateNodeLabel { .. }
            | WalOp::CreateRelationshipType { .. }
            | WalOp::CreateNodeTable { .. }
            | WalOp::CreateRelationshipTable { .. }
            | WalOp::CreateProperty { .. }
            | WalOp::AdvancePropertyBackfillCursor { .. }
            | WalOp::SetPropertyDefault { .. }
            | WalOp::CreateIndex { .. }
            | WalOp::CreateCompositeIndex { .. }
            | WalOp::CreateRangeIndex { .. }
            | WalOp::CreateFullTextIndex { .. }
            | WalOp::CreateUniqueConstraint { .. }
            | WalOp::CreateNodePropertyExistsConstraint { .. }
            | WalOp::CreateRelationshipUniqueConstraint { .. }
            | WalOp::CreateRelationshipPropertyExistsConstraint { .. } => false,
            // Tracked projection reads cannot access append tables or named
            // projections. These writes leave the enumerated source unchanged.
            WalOp::Append { .. } | WalOp::ProjectGraph { .. } => false,
            // Relational records carry their existing typed key capture or a
            // RequiresRebuild event, including snapshot replacement. Graph
            // point effects use the collector below. Relationship properties
            // do not affect the built-in graph Search document mapping; host
            // mapping effects still require their additional complete contract.
            WalOp::Relational { .. }
            | WalOp::RelationalSnapshot { .. }
            | WalOp::CreateNode { .. }
            | WalOp::SetNodeProperty { .. }
            | WalOp::DeleteNode { .. }
            | WalOp::CreateRelationship { .. }
            | WalOp::SetRelationshipProperty { .. }
            | WalOp::DeleteRelationship { .. } => false,
            WalOp::Batch(ops) => ops.iter().any(|op| requires(op, depth + 1)),
        }
    }
    ops.iter().any(|op| requires(op, 0))
}

pub(super) enum PreparedSearchProjectionChange {
    Complete(Option<SearchProjectionGraphChange>),
    Gap(u64),
}

pub(super) enum PreparedRelationshipSearchChange {
    Disabled,
    Complete(Option<SearchProjectionRelationshipChange>),
    Gap(u64),
}

enum CaptureError {
    Limit,
    Storage(HawDBError),
}
type CaptureResult<T> = std::result::Result<T, CaptureError>;
impl From<HawDBError> for CaptureError {
    fn from(error: HawDBError) -> Self {
        Self::Storage(error)
    }
}

struct Budget {
    checkpoint: Option<crate::background::CheckpointWorkContext>,
    until_checkpoint: usize,
    bytes: usize,
}
impl Budget {
    fn work(&mut self) -> CaptureResult<()> {
        if let Some(work) = &self.checkpoint {
            if self.until_checkpoint == 0 {
                let unit = work.start_unit().map_err(HawDBError::from_storage_error)?;
                // Release local admission before a cold reader admits its I/O.
                unit.finish();
                self.until_checkpoint = CHECKPOINT_WORK_ITEMS;
            }
            self.until_checkpoint -= 1;
        }
        Ok(())
    }
    fn bytes(&mut self, bytes: usize) -> CaptureResult<()> {
        self.bytes = self.bytes.checked_sub(bytes).ok_or(CaptureError::Limit)?;
        Ok(())
    }
}
struct NodeMetadata {
    label: bool,
    projected: bool,
    document_id: Option<String>,
}
struct Collector<'a> {
    store: &'a GraphStore,
    catalog: &'a Catalog,
    budget: Budget,
    created_nodes: BTreeMap<NodeId, &'a str>,
    created_relationships: BTreeMap<RelId, (NodeId, NodeId, &'a str)>,
    upserts: BTreeSet<NodeId>,
    deletes: BTreeSet<String>,
}
#[derive(Clone, Copy, Default)]
struct NeededCreatedMaps {
    nodes: bool,
    relationships: bool,
}

impl NeededCreatedMaps {
    fn complete(self) -> bool {
        self.nodes && self.relationships
    }
}

/// Scans `ops` to determine whether `Collector::collect` can ever read
/// `created_nodes` or `created_relationships` (#2161). Returns `None` if
/// nesting exceeds `MAX_DEPTH` so `Collector::created` emits the usual
/// `CaptureError::Limit`.
fn needed_created_maps(ops: &[WalOp], depth: usize, needed: &mut NeededCreatedMaps) -> bool {
    if depth > MAX_DEPTH {
        return false;
    }
    for op in ops {
        if needed.complete() {
            return true;
        }
        match op {
            WalOp::CreateRelationship { rel_type, .. } if rel_type == "HAS_LABEL" => {
                needed.nodes = true;
            }
            WalOp::SetNodeProperty { property, .. }
                if matches!(property.as_str(), "id" | "name" | "canonical_name") =>
            {
                needed.nodes = true;
            }
            WalOp::DeleteNode { .. } => {
                needed.nodes = true;
            }
            WalOp::DeleteRelationship { .. } => {
                needed.nodes = true;
                needed.relationships = true;
                return true;
            }
            WalOp::Batch(inner) if !needed_created_maps(inner, depth + 1, needed) => {
                return false;
            }
            _ => {}
        }
    }
    true
}

impl<'a> Collector<'a> {
    fn created(
        &mut self,
        ops: &'a [WalOp],
        depth: usize,
        needed: NeededCreatedMaps,
    ) -> CaptureResult<()> {
        if depth > MAX_DEPTH {
            return Err(CaptureError::Limit);
        }
        for op in ops {
            self.budget.work()?;
            match op {
                WalOp::CreateNode { id, label, .. } => {
                    self.budget.bytes(96)?;
                    if needed.nodes {
                        self.created_nodes.insert(*id, label);
                    }
                }
                WalOp::CreateRelationship {
                    id,
                    source,
                    target,
                    rel_type,
                    ..
                } => {
                    self.budget.bytes(128)?;
                    if needed.relationships {
                        self.created_relationships
                            .insert(*id, (*source, *target, rel_type));
                    }
                }
                WalOp::Batch(ops) => self.created(ops, depth + 1, needed)?,
                _ => {}
            }
        }
        Ok(())
    }
    fn upsert(&mut self, id: NodeId) -> CaptureResult<()> {
        if !self.upserts.contains(&id) {
            self.budget.bytes(64)?;
            self.upserts.insert(id);
        }
        Ok(())
    }
    fn delete(&mut self, id: String) -> CaptureResult<()> {
        if !self.deletes.contains(&id) {
            self.budget.bytes(96usize.saturating_add(id.len()))?;
            self.deletes.insert(id);
        }
        Ok(())
    }
    fn node(&mut self, id: NodeId, with_id: bool) -> CaptureResult<Option<NodeMetadata>> {
        self.budget.work()?;
        let properties = if with_id {
            BTreeSet::from(["id".into()])
        } else {
            BTreeSet::new()
        };
        let mut refused = false;
        let result = self
            .store
            .projected_node_owned_admitted(id, &properties, &mut |bytes| {
                if bytes > MAX_PREIMAGE_BYTES || self.budget.bytes(bytes).is_err() {
                    refused = true;
                    return Err(HawDBError::Execution(
                        "projection capture preimage budget exceeded".into(),
                    ));
                }
                Ok(())
            });
        if refused {
            return Err(CaptureError::Limit);
        }
        let Some(node) = result? else {
            return Ok(None);
        };
        if node
            .labels
            .iter()
            .any(|label| self.catalog.label_name(*label).is_none())
        {
            return Err(HawDBError::StorageIntegrity(
                "projection preimage refers to an unknown label".into(),
            )
            .into());
        }
        let label = self
            .catalog
            .label_id("Label")
            .is_some_and(|label| node.labels.contains(&label));
        let node = NodeRecord {
            id: node.id,
            labels: node.labels,
            properties: node.properties,
        };
        let document_id = search_projection_document_id_for_node(self.catalog, &node);
        Ok(Some(NodeMetadata {
            label,
            projected: document_id.is_some(),
            document_id: if with_id { document_id } else { None },
        }))
    }
    fn endpoint(&mut self, id: NodeId) -> CaptureResult<Option<NodeMetadata>> {
        if let Some(label) = self.created_nodes.get(&id) {
            return Ok(Some(NodeMetadata {
                label: *label == "Label",
                projected: projection_document_id_for_label_and_properties(
                    label,
                    &BTreeMap::new(),
                    id,
                )
                .is_some(),
                document_id: None,
            }));
        }
        self.node(id, false)
    }
    fn endpoints(&mut self, source: NodeId, target: NodeId) -> CaptureResult<()> {
        let source_meta = self.endpoint(source)?;
        let target_meta = self.endpoint(target)?;
        if source_meta.as_ref().is_some_and(|node| node.label)
            && target_meta.as_ref().is_some_and(|node| node.projected)
        {
            self.upsert(target)?;
        }
        if target_meta.as_ref().is_some_and(|node| node.label)
            && source_meta.as_ref().is_some_and(|node| node.projected)
        {
            self.upsert(source)?;
        }
        Ok(())
    }
    fn neighbor(&mut self, id: NodeId) -> CaptureResult<()> {
        if self.endpoint(id)?.is_some_and(|node| node.projected) {
            self.upsert(id)?;
        }
        Ok(())
    }
    fn label_neighbors(&mut self, id: NodeId) -> CaptureResult<()> {
        if !self.endpoint(id)?.is_some_and(|node| node.label) {
            return Ok(());
        }
        let Some(kind) = self.catalog.rel_type_id("HAS_LABEL") else {
            return Ok(());
        };
        if self.store.canonical_base.is_some() && self.store.canonical_adjacency.is_none() {
            return Err(CaptureError::Limit);
        }
        for direction in [AdjacencyDirection::Outgoing, AdjacencyDirection::Incoming] {
            let map = match direction {
                AdjacencyDirection::Outgoing => &self.store.outgoing,
                AdjacencyDirection::Incoming => &self.store.incoming,
            };
            if let Some(entries) = map.get(&(id, kind)) {
                for entry in entries.iter() {
                    self.budget.work()?;
                    self.neighbor(entry.neighbor_id)?;
                }
            }
            if let Some(adjacency) = &self.store.canonical_adjacency {
                let mut callback_error = None;
                let result = adjacency
                    .scan_endpoint_inputs_control(id, direction, Some(kind), |entry| {
                        let result = self.budget.work().and_then(|()| {
                            if self
                                .store
                                .relationship_tombstones
                                .contains(&entry.relationship_id)
                                || self
                                    .store
                                    .relationships
                                    .contains_key(&entry.relationship_id)
                            {
                                return Ok(());
                            }
                            self.neighbor(entry.neighbor_id)
                        });
                        match result {
                            Ok(()) => Ok(CanonicalScanControl::Continue),
                            Err(error) => {
                                callback_error = Some(error);
                                Ok(CanonicalScanControl::Stop)
                            }
                        }
                    })
                    .map_err(HawDBError::from_storage_error);
                result?;
                if let Some(error) = callback_error {
                    return Err(error);
                }
            }
        }
        Ok(())
    }
    fn relationship(&mut self, id: RelId) -> CaptureResult<()> {
        self.budget.work()?;
        if let Some((source, target, kind)) = self.created_relationships.get(&id).copied() {
            if kind == "HAS_LABEL" {
                self.endpoints(source, target)?;
            }
            return Ok(());
        }
        if self.store.relationship_tombstones.contains(&id) {
            return Ok(());
        }
        let identity = if let Some(rel) = self.store.relationships.get(&id) {
            Some((rel.source, rel.target, rel.rel_type))
        } else if let Some(reader) = &self.store.canonical_base {
            reader
                .relationship_identity(id)
                .map_err(HawDBError::from_storage_error)?
        } else {
            None
        };
        if let Some((source, target, kind)) = identity
            && self.catalog.rel_type_name(kind) == Some("HAS_LABEL")
        {
            self.endpoints(source, target)?;
        }
        Ok(())
    }
    fn collect(&mut self, ops: &[WalOp], depth: usize) -> CaptureResult<()> {
        if depth > MAX_DEPTH {
            return Err(CaptureError::Limit);
        }
        for op in ops {
            self.budget.work()?;
            match op {
                WalOp::CreateNode { id, .. } => self.upsert(*id)?,
                WalOp::SetNodeProperty { id, property, .. } => {
                    self.upsert(*id)?;
                    if property == "id"
                        && let Some(meta) = self.node(*id, true)?
                        && let Some(old) = meta.document_id
                    {
                        self.delete(old)?;
                    }
                    if matches!(property.as_str(), "id" | "name" | "canonical_name") {
                        self.label_neighbors(*id)?;
                    }
                }
                WalOp::DeleteNode { id } => {
                    // Fixed projections need the native key even when this
                    // label has no built-in Search document identity. Hydration
                    // at the captured end epoch observes absence as a deletion.
                    self.upsert(*id)?;
                    if let Some(meta) = self.node(*id, true)?
                        && let Some(old) = meta.document_id
                    {
                        self.delete(old)?;
                    }
                    self.label_neighbors(*id)?;
                }
                WalOp::CreateRelationship {
                    source,
                    target,
                    rel_type,
                    ..
                } if rel_type == "HAS_LABEL" => self.endpoints(*source, *target)?,
                WalOp::DeleteRelationship { id } => self.relationship(*id)?,
                WalOp::Batch(ops) => self.collect(ops, depth + 1)?,
                _ => {}
            }
        }
        Ok(())
    }
}

impl GraphStore {
    pub(super) fn prepare_search_projection_changes_for_ops(
        &self,
        catalog: &Catalog,
        commit_epoch: u64,
        ops: &[WalOp],
        relational: Option<hawdb_storage::relational::RelationalPrimaryKeyChangeCapture>,
    ) -> Result<PreparedSearchProjectionChange> {
        self.prepare_search_projection_changes_for_ops_with_work_context(
            catalog,
            commit_epoch,
            ops,
            relational,
            None,
        )
    }

    pub(in crate::store) fn prepare_search_projection_changes_for_ops_with_work_context(
        &self,
        catalog: &Catalog,
        commit_epoch: u64,
        ops: &[WalOp],
        relational: Option<hawdb_storage::relational::RelationalPrimaryKeyChangeCapture>,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<PreparedSearchProjectionChange> {
        let _descriptor_operation = self.internal_descriptor_operation()?;
        if let Some(work) = work {
            work.checkpoint().map_err(HawDBError::from_storage_error)?;
        }
        if projection_wal_requires_rebuild(ops) {
            return Ok(PreparedSearchProjectionChange::Gap(commit_epoch));
        }
        let mut collector = Collector {
            store: self,
            catalog,
            budget: Budget {
                checkpoint: work.cloned(),
                until_checkpoint: 0,
                bytes: MAX_BYTES,
            },
            created_nodes: BTreeMap::new(),
            created_relationships: BTreeMap::new(),
            upserts: BTreeSet::new(),
            deletes: BTreeSet::new(),
        };
        let mut needed = NeededCreatedMaps::default();
        if !needed_created_maps(ops, 0, &mut needed) {
            return Ok(PreparedSearchProjectionChange::Gap(commit_epoch));
        }
        let result = collector
            .created(ops, 0, needed)
            .and_then(|()| collector.collect(ops, 0))
            .and_then(|()| {
                // Observe cancellation during the last, possibly partial group.
                if let Some(work) = work {
                    work.checkpoint().map_err(HawDBError::from_storage_error)?;
                }
                Ok(())
            });
        match result {
            Err(CaptureError::Limit) => {
                return Ok(PreparedSearchProjectionChange::Gap(commit_epoch))
            }
            Err(CaptureError::Storage(error)) => {
                let result = Err(error);
                self.poison_on_storage_error(&result);
                return result;
            }
            Ok(()) => {}
        }
        let relational = relational.unwrap_or_else(|| {
            use crate::relational::{
                RelationalPrimaryKeyChangeCapture as Capture,
                RelationalPrimaryKeyChangeRebuildReason as Reason,
            };
            let reason = if wal_ops_contain_relational_snapshot(ops) {
                Some(Reason::SnapshotReplacement)
            } else if wal_ops_contain_relational_transaction(ops) {
                Some(Reason::MissingWalCapture)
            } else {
                None
            };
            reason.map_or(
                Capture::Captured {
                    tables: Vec::new(),
                    encoded_bytes: 0,
                },
                |reason| Capture::RequiresRebuild { reason },
            )
        });
        let relational = omit_internal_search_projection_relational_changes(relational);
        if collector.upserts.is_empty()
            && collector.deletes.is_empty()
            && relational.operation_count() == 0
            && !relational.requires_rebuild()
        {
            return Ok(PreparedSearchProjectionChange::Complete(None));
        }
        Ok(PreparedSearchProjectionChange::Complete(Some(
            SearchProjectionGraphChange {
                commit_epoch,
                upsert_node_ids: collector.upserts.into_iter().map(|id| id.0).collect(),
                delete_document_ids: collector.deletes.into_iter().collect(),
                relational_primary_key_changes: relational,
            },
        )))
    }
    pub(super) fn install_search_projection_change(
        &mut self,
        change: PreparedSearchProjectionChange,
    ) {
        match change {
            PreparedSearchProjectionChange::Complete(Some(change)) => {
                self.search_projection_change_log_retained_bytes = self
                    .search_projection_change_log_retained_bytes
                    .saturating_add(change.estimated_retained_bytes());
                self.search_projection_graph_changes.push(Arc::new(change));
                self.trim_search_projection_graph_change_log();
            }
            PreparedSearchProjectionChange::Complete(None) => {}
            PreparedSearchProjectionChange::Gap(epoch) => {
                self.search_projection_change_log_start_epoch =
                    self.search_projection_change_log_start_epoch.max(epoch);
                self.search_projection_graph_changes = Default::default();
                self.search_projection_change_log_retained_bytes = 0;
            }
        }
    }
    pub(super) fn append_graph_wal_and_capture(
        &mut self,
        catalog: &Catalog,
        ops: &[WalOp],
        single: bool,
    ) -> Result<()> {
        let change = self.prepare_search_projection_changes_for_ops(
            catalog,
            self.commit_epoch + 1,
            ops,
            None,
        )?;
        let rel_change =
            self.prepare_relationship_search_changes_for_ops(catalog, self.commit_epoch + 1, ops)?;
        if single {
            self.append_durable_wal_single(&ops[0])?;
        } else {
            self.append_durable_wal_batch(ops)?;
        }
        self.install_search_projection_change(change);
        self.install_relationship_search_change(rel_change);
        Ok(())
    }
    pub(super) fn record_search_projection_changes_for_ops(
        &mut self,
        catalog: &Catalog,
        epoch: u64,
        ops: &[WalOp],
        relational: Option<hawdb_storage::relational::RelationalPrimaryKeyChangeCapture>,
    ) -> Result<()> {
        let change =
            self.prepare_search_projection_changes_for_ops(catalog, epoch, ops, relational)?;
        let rel_change = self.prepare_relationship_search_changes_for_ops(catalog, epoch, ops)?;
        self.install_search_projection_change(change);
        self.install_relationship_search_change(rel_change);
        Ok(())
    }
    pub(super) fn prepare_relationship_search_changes_for_ops(
        &self,
        catalog: &Catalog,
        commit_epoch: u64,
        ops: &[WalOp],
    ) -> Result<PreparedRelationshipSearchChange> {
        self.prepare_relationship_search_changes_for_ops_with_work_context(
            catalog,
            commit_epoch,
            ops,
            None,
        )
    }
    pub(in crate::store) fn prepare_relationship_search_changes_for_ops_with_work_context(
        &self,
        catalog: &Catalog,
        commit_epoch: u64,
        ops: &[WalOp],
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<PreparedRelationshipSearchChange> {
        if !self.capture_relationship_search_changes {
            return Ok(PreparedRelationshipSearchChange::Disabled);
        }
        let _descriptor_operation = self.internal_descriptor_operation()?;
        if let Some(work) = work {
            work.checkpoint().map_err(HawDBError::from_storage_error)?;
        }
        if projection_wal_requires_rebuild(ops) {
            return Ok(PreparedRelationshipSearchChange::Gap(commit_epoch));
        }
        let mut collector = RelationshipCollector {
            store: self,
            catalog,
            budget: Budget {
                checkpoint: work.cloned(),
                until_checkpoint: 0,
                bytes: MAX_BYTES,
            },
            created_node_ids: BTreeSet::new(),
            created_rel_ids: BTreeSet::new(),
            deleted_rel_ids: BTreeSet::new(),
            upserts: BTreeSet::new(),
            deletes: BTreeSet::new(),
            id_property: BTreeSet::from(["id".to_string()]),
        };
        let result = collector
            .scan_created(ops, 0)
            .and_then(|()| collector.collect(ops, 0))
            .and_then(|()| {
                if let Some(work) = work {
                    work.checkpoint().map_err(HawDBError::from_storage_error)?;
                }
                Ok(())
            });
        match result {
            Err(CaptureError::Limit) => {
                return Ok(PreparedRelationshipSearchChange::Complete(Some(
                    SearchProjectionRelationshipChange {
                        commit_epoch,
                        changes: RelationshipChangeCapture::RequiresRebuild {
                            reason: RelationshipChangeRebuildReason::CaptureLimitExceeded,
                        },
                    },
                )));
            }
            Err(CaptureError::Storage(error)) => {
                let result = Err(error);
                self.poison_on_storage_error(&result);
                return result;
            }
            Ok(()) => {}
        }
        if collector.upserts.is_empty() && collector.deletes.is_empty() {
            return Ok(PreparedRelationshipSearchChange::Complete(None));
        }
        let limits = self.relationship_change_capture_limits;
        let entry_count = collector
            .upserts
            .len()
            .saturating_add(collector.deletes.len());
        let encoded_bytes = collector
            .upserts
            .len()
            .saturating_mul(std::mem::size_of::<u64>())
            .saturating_add(collector.deletes.iter().map(String::len).sum::<usize>());
        let changes =
            if entry_count > limits.max_entries.get() || encoded_bytes > limits.max_bytes.get() {
                RelationshipChangeCapture::RequiresRebuild {
                    reason: RelationshipChangeRebuildReason::CaptureLimitExceeded,
                }
            } else {
                RelationshipChangeCapture::Captured {
                    upsert_rel_ids: collector.upserts.into_iter().map(|id| id.0).collect(),
                    delete_rel_document_ids: collector.deletes.into_iter().collect(),
                    encoded_bytes,
                }
            };
        Ok(PreparedRelationshipSearchChange::Complete(Some(
            SearchProjectionRelationshipChange {
                commit_epoch,
                changes,
            },
        )))
    }
    pub(super) fn install_relationship_search_change(
        &mut self,
        change: PreparedRelationshipSearchChange,
    ) {
        match change {
            PreparedRelationshipSearchChange::Disabled
            | PreparedRelationshipSearchChange::Complete(None) => {}
            PreparedRelationshipSearchChange::Complete(Some(change)) => {
                self.search_projection_relationship_change_log_retained_bytes = self
                    .search_projection_relationship_change_log_retained_bytes
                    .saturating_add(change.estimated_retained_bytes());
                self.search_projection_relationship_changes
                    .push(Arc::new(change));
                self.trim_search_projection_relationship_change_log();
            }
            PreparedRelationshipSearchChange::Gap(epoch) => {
                self.search_projection_relationship_change_log_start_epoch = self
                    .search_projection_relationship_change_log_start_epoch
                    .max(epoch);
                self.search_projection_relationship_changes = Default::default();
                self.search_projection_relationship_change_log_retained_bytes = 0;
            }
        }
    }
    pub(super) fn trim_search_projection_relationship_change_log(&mut self) {
        let mut retained_bytes = self.search_projection_relationship_change_log_retained_bytes;
        let mut remove_count = 0usize;
        let mut last_removed_epoch = None;
        for change in self.search_projection_relationship_changes.iter() {
            let exceeds_limit =
                self.max_search_projection_change_log_entries
                    .is_some_and(|limit| {
                        self.search_projection_relationship_changes
                            .len()
                            .saturating_sub(remove_count)
                            > limit
                    })
                    || self
                        .max_search_projection_change_log_bytes
                        .is_some_and(|limit| retained_bytes > limit);
            if !exceeds_limit {
                break;
            }
            retained_bytes = retained_bytes.saturating_sub(change.estimated_retained_bytes());
            remove_count = remove_count.saturating_add(1);
            last_removed_epoch = Some(change.commit_epoch);
        }
        if let Some(epoch) = last_removed_epoch {
            self.search_projection_relationship_change_log_start_epoch = self
                .search_projection_relationship_change_log_start_epoch
                .max(epoch);
            self.search_projection_relationship_changes
                .discard_prefix(remove_count);
        }
        self.search_projection_relationship_change_log_retained_bytes = retained_bytes;
    }
    pub(super) fn trim_search_projection_graph_change_log(&mut self) {
        let mut retained_bytes = self.search_projection_change_log_retained_bytes;
        let mut remove_count = 0usize;
        let mut last_removed_epoch = None;
        for change in self.search_projection_graph_changes.iter() {
            let exceeds_limit =
                self.max_search_projection_change_log_entries
                    .is_some_and(|limit| {
                        self.search_projection_graph_changes
                            .len()
                            .saturating_sub(remove_count)
                            > limit
                    })
                    || self
                        .max_search_projection_change_log_bytes
                        .is_some_and(|limit| retained_bytes > limit);
            if !exceeds_limit {
                break;
            }
            retained_bytes = retained_bytes.saturating_sub(change.estimated_retained_bytes());
            remove_count = remove_count.saturating_add(1);
            last_removed_epoch = Some(change.commit_epoch);
        }
        if let Some(epoch) = last_removed_epoch {
            self.search_projection_change_log_start_epoch =
                self.search_projection_change_log_start_epoch.max(epoch);
            self.search_projection_graph_changes
                .discard_prefix(remove_count);
        }
        self.search_projection_change_log_retained_bytes = retained_bytes;
    }
}
fn wal_ops_contain_relational_transaction(ops: &[WalOp]) -> bool {
    ops.iter().any(|op| match op {
        WalOp::Relational { .. } => true,
        WalOp::Batch(ops) => wal_ops_contain_relational_transaction(ops),
        _ => false,
    })
}

struct RelationshipCollector<'a> {
    store: &'a GraphStore,
    catalog: &'a Catalog,
    budget: Budget,
    created_node_ids: BTreeSet<NodeId>,
    created_rel_ids: BTreeSet<RelId>,
    deleted_rel_ids: BTreeSet<RelId>,
    upserts: BTreeSet<RelId>,
    deletes: BTreeSet<String>,
    id_property: BTreeSet<String>,
}

impl RelationshipCollector<'_> {
    fn scan_created(&mut self, ops: &[WalOp], depth: usize) -> CaptureResult<()> {
        if depth > MAX_DEPTH {
            return Err(CaptureError::Limit);
        }
        for op in ops {
            self.budget.work()?;
            match op {
                WalOp::CreateNode { id, .. } => {
                    self.budget.bytes(32)?;
                    self.created_node_ids.insert(*id);
                }
                WalOp::CreateRelationship { id, .. } => {
                    self.budget.bytes(32)?;
                    self.created_rel_ids.insert(*id);
                }
                WalOp::Batch(ops) => self.scan_created(ops, depth + 1)?,
                _ => {}
            }
        }
        Ok(())
    }

    fn record_old_document_id(&mut self, id: RelId) -> CaptureResult<bool> {
        struct CaptureReadAllocation(usize);

        impl hawdb_storage_contracts::read_view::GraphReadAllocation for CaptureReadAllocation {
            fn bytes(&self) -> usize {
                self.0
            }

            fn grow(&mut self, bytes: usize) -> Result<()> {
                let next = self
                    .0
                    .checked_add(bytes)
                    .filter(|total| *total <= MAX_PREIMAGE_BYTES)
                    .ok_or_else(|| {
                        HawDBError::Execution(
                            "relationship preimage allocation limit exceeded".into(),
                        )
                    })?;
                self.0 = next;
                Ok(())
            }
        }

        self.budget.work()?;
        let mut refused = false;
        let mut admit = |bytes: usize| -> Result<
            Option<Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>>,
        > {
            if bytes > MAX_PREIMAGE_BYTES || self.budget.bytes(bytes).is_err() {
                refused = true;
                return Ok(None);
            }
            Ok(Some(Box::new(CaptureReadAllocation(bytes))))
        };
        let mut allocator =
            hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(&mut admit, None);
        let read = self.store.projected_relationship_with_allocation(
            id,
            &self.id_property,
            &mut allocator,
        )?;
        if refused {
            return Err(CaptureError::Limit);
        }
        let hawdb_storage_contracts::read_view::AdmittedRelationshipRead::Relationship(record) =
            read
        else {
            return Ok(false);
        };
        let (record, _lease) = record.into_parts();
        let mut doc_id = projection_document_id_for_relationship(self.catalog, &record, None);
        if doc_id.is_none() {
            let stable_id = self.store.lookup_relationship_stable_id(id)?;
            doc_id =
                projection_document_id_for_relationship(self.catalog, &record, stable_id.as_ref());
        }
        if let Some(doc_id) = doc_id {
            if !self.deletes.contains(&doc_id) {
                self.budget.bytes(64usize.saturating_add(doc_id.len()))?;
                self.deletes.insert(doc_id);
            }
            return Ok(true);
        }
        Ok(false)
    }

    fn endpoint_relationships(&mut self, node_id: NodeId) -> CaptureResult<()> {
        if self.created_node_ids.contains(&node_id) {
            return Ok(());
        }
        if self.store.canonical_base.is_some() && self.store.canonical_adjacency.is_none() {
            return Err(CaptureError::Limit);
        }
        for direction in [AdjacencyDirection::Outgoing, AdjacencyDirection::Incoming] {
            let map = match direction {
                AdjacencyDirection::Outgoing => &self.store.outgoing,
                AdjacencyDirection::Incoming => &self.store.incoming,
            };
            for (_, entries) in map.range(&(node_id, RelTypeId(0)), &(node_id, RelTypeId(u32::MAX)))
            {
                for entry in entries.iter() {
                    self.budget.work()?;
                    let rel_id = entry.relationship_id;
                    if self.store.relationship_tombstones.contains(&rel_id)
                        || self.deleted_rel_ids.contains(&rel_id)
                    {
                        continue;
                    }
                    self.upsert(rel_id)?;
                }
            }
            if let Some(adjacency) = &self.store.canonical_adjacency {
                let mut callback_error = None;
                let result = adjacency
                    .scan_endpoint_inputs_control(node_id, direction, None, |entry| {
                        let result = self.budget.work().and_then(|()| {
                            let rel_id = entry.relationship_id;
                            if self.store.relationship_tombstones.contains(&rel_id)
                                || self.store.relationships.contains_key(&rel_id)
                                || self.deleted_rel_ids.contains(&rel_id)
                            {
                                return Ok(());
                            }
                            self.upsert(rel_id)
                        });
                        match result {
                            Ok(()) => Ok(CanonicalScanControl::Continue),
                            Err(error) => {
                                callback_error = Some(error);
                                Ok(CanonicalScanControl::Stop)
                            }
                        }
                    })
                    .map_err(HawDBError::from_storage_error);
                result?;
                if let Some(error) = callback_error {
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn upsert(&mut self, id: RelId) -> CaptureResult<()> {
        if !self.upserts.contains(&id) {
            self.budget.bytes(32)?;
            self.upserts.insert(id);
        }
        Ok(())
    }

    fn collect(&mut self, ops: &[WalOp], depth: usize) -> CaptureResult<()> {
        if depth > MAX_DEPTH {
            return Err(CaptureError::Limit);
        }
        for op in ops {
            self.budget.work()?;
            match op {
                WalOp::CreateRelationship { id, .. } => {
                    self.upsert(*id)?;
                }
                WalOp::SetRelationshipProperty { id, property, .. } => {
                    self.upsert(*id)?;
                    if property == "id" && !self.created_rel_ids.contains(id) {
                        let _ = self.record_old_document_id(*id)?;
                    }
                }
                WalOp::DeleteRelationship { id } => {
                    if !self.deleted_rel_ids.contains(id) {
                        self.budget.bytes(32)?;
                        self.deleted_rel_ids.insert(*id);
                    }
                    if self.created_rel_ids.contains(id) {
                        // Create followed by delete in the same commit elides cleanly.
                        self.upserts.remove(id);
                    } else if self.record_old_document_id(*id)? {
                        self.upserts.remove(id);
                    } else {
                        // Edge has neither `properties["id"]` nor a persisted
                        // scalar/UUID stable_id: emit the native rel_id so a
                        // registered projector observes absence at E and retracts.
                        self.upsert(*id)?;
                    }
                }
                WalOp::SetNodeProperty { id, property, .. }
                    if matches!(property.as_str(), "id" | "name" | "canonical_name") =>
                {
                    self.endpoint_relationships(*id)?;
                }
                WalOp::Batch(ops) => self.collect(ops, depth + 1)?,
                _ => {}
            }
        }
        Ok(())
    }
}

fn wal_ops_contain_relational_snapshot(ops: &[WalOp]) -> bool {
    ops.iter().any(|op| match op {
        WalOp::RelationalSnapshot { .. } => true,
        WalOp::Batch(ops) => wal_ops_contain_relational_snapshot(ops),
        _ => false,
    })
}

fn omit_internal_search_projection_relational_changes(
    capture: hawdb_storage::relational::RelationalPrimaryKeyChangeCapture,
) -> hawdb_storage::relational::RelationalPrimaryKeyChangeCapture {
    let hawdb_storage::relational::RelationalPrimaryKeyChangeCapture::Captured {
        mut tables, ..
    } = capture
    else {
        return capture;
    };
    tables.retain(|table| table.table != "hawdb_schema_migrations");
    let encoded_bytes = tables.iter().fold(0usize, |total, table| {
        let table_bytes = 4usize.saturating_add(table.table.len());
        table.primary_keys.iter().fold(
            total.saturating_add(table_bytes),
            |table_total, primary_key| {
                let key_bytes =
                    hawdb_storage::relational::encode_relational_primary_key(primary_key)
                        .map_or(0, |encoded| encoded.len());
                table_total.saturating_add(4).saturating_add(key_bytes)
            },
        )
    });
    hawdb_storage::relational::RelationalPrimaryKeyChangeCapture::Captured {
        tables,
        encoded_bytes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    pub(super) fn directory() -> std::path::PathBuf {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "hawdb-projection-capture-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[test]
    fn wal_errors_never_install_prepared_changes_or_resume_gaps() {
        for gap in [false, true] {
            for failure in [
                WalAppendFailure::PartialWrite,
                WalAppendFailure::Rollback,
                WalAppendFailure::Sync,
            ] {
                let path = directory();
                let mut catalog = Catalog::default();
                let mut store = GraphStore::open(&path, &mut catalog).unwrap();
                let id = store
                    .create_node(
                        &mut catalog,
                        "Memory",
                        BTreeMap::from([(
                            "id".into(),
                            Value::String(if gap {
                                "a".repeat(MAX_PREIMAGE_BYTES)
                            } else {
                                "a".into()
                            }),
                        )]),
                    )
                    .unwrap();
                let cursor = store.commit_epoch();
                let before = store.search_projection_changes_after(0);
                let floor = store.search_projection_change_log_start_epoch();
                let op = WalOp::SetNodeProperty {
                    id,
                    property: "id".into(),
                    value: Value::String("new".into()),
                };
                set_wal_append_failpoint(failure);
                assert!(store
                    .append_graph_wal_and_capture(&catalog, std::slice::from_ref(&op), false)
                    .is_err());
                assert_eq!(store.commit_epoch(), cursor);
                assert_eq!(store.search_projection_changes_after(0), before);
                assert_eq!(store.search_projection_change_log_start_epoch(), floor);
                drop(store);
                // An uncertain failure can recover a complete operation. It
                // must recover its capture or a gap, never a silent empty prefix.
                let mut catalog = Catalog::default();
                let recovered = match GraphStore::open(&path, &mut catalog) {
                    Ok(store) => store,
                    Err(error) => {
                        assert!(failure == WalAppendFailure::Rollback);
                        assert!(error
                            .to_string()
                            .contains("strict WAL recovery rejected torn tail"));
                        assert!(std::fs::read_dir(&path).unwrap().next().is_some());
                        std::fs::remove_dir_all(path).unwrap();
                        continue;
                    }
                };
                let changed = recovered.node_owned(id).unwrap().unwrap().properties["id"]
                    == Value::String("new".into());
                if changed {
                    assert!(recovered.commit_epoch() > cursor);
                    if gap {
                        assert!(recovered.search_projection_change_log_start_epoch() > cursor);
                    } else {
                        let changes = recovered.search_projection_changes_after(cursor);
                        assert_eq!(changes.len(), 1);
                        assert_eq!(changes[0].upsert_node_ids, [id.0]);
                        assert_eq!(changes[0].delete_document_ids, ["memory:a"]);
                    }
                } else {
                    assert_eq!(recovered.commit_epoch(), cursor);
                }
                drop(recovered);
                std::fs::remove_dir_all(path).unwrap();
            }
        }
    }

    #[test]
    fn uncertain_preimage_fails_before_wal_and_poison_is_shared() {
        let path = directory();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&path, &mut catalog).unwrap();
        let id = store
            .create_node(
                &mut catalog,
                "Memory",
                BTreeMap::from([("id".into(), Value::String("a".into()))]),
            )
            .unwrap();
        let snapshot = store.snapshot();
        let mut broken = store.nodes.get(&id).unwrap().clone();
        broken.labels.insert(LabelId(u32::MAX));
        store.nodes.insert(id, broken);
        let lsn = store.durable.as_ref().unwrap().next_lsn;
        let epoch = store.commit_epoch();
        let before = store.search_projection_changes_after(0);
        let op = WalOp::SetNodeProperty {
            id,
            property: "id".into(),
            value: Value::String("new".into()),
        };
        let error = store
            .append_graph_wal_and_capture(&catalog, &[op], false)
            .unwrap_err();
        assert!(matches!(error, HawDBError::StorageIntegrity(_)));
        assert_eq!(store.durable.as_ref().unwrap().next_lsn, lsn);
        assert_eq!(store.commit_epoch(), epoch);
        assert_eq!(store.search_projection_changes_after(0), before);
        assert!(store.ensure_usable().is_err());
        assert!(snapshot.ensure_usable().is_err());
        drop(snapshot);
        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn collector_skips_dead_created_maps_and_preserves_budget_gaps() {
        let path = directory();
        let mut catalog = Catalog::default();
        let store = GraphStore::open(&path, &mut catalog).unwrap();

        let pure_nodes = vec![WalOp::CreateNode {
            id: NodeId(1),
            label: "Person".into(),
            properties: BTreeMap::new(),
        }];
        let mut needed = NeededCreatedMaps::default();
        assert!(needed_created_maps(&pure_nodes, 0, &mut needed));
        assert!(!needed.nodes && !needed.relationships);
        let mut collector = Collector {
            store: &store,
            catalog: &catalog,
            budget: Budget {
                checkpoint: None,
                until_checkpoint: 0,
                bytes: MAX_BYTES,
            },
            created_nodes: BTreeMap::new(),
            created_relationships: BTreeMap::new(),
            upserts: BTreeSet::new(),
            deletes: BTreeSet::new(),
        };
        assert!(collector.created(&pure_nodes, 0, needed).is_ok());
        assert!(collector.collect(&pure_nodes, 0).is_ok());
        assert!(collector.created_nodes.is_empty());
        assert!(collector.created_relationships.is_empty());
        assert_eq!(
            collector.upserts.into_iter().collect::<Vec<_>>(),
            vec![NodeId(1)]
        );

        // Even with zero readers, byte budget accounting still triggers Gap.
        let pure_rels = vec![WalOp::CreateRelationship {
            id: RelId(1),
            source: NodeId(1),
            target: NodeId(2),
            rel_type: "KNOWS".into(),
            properties: BTreeMap::new(),
        }];
        let mut rel_needed = NeededCreatedMaps::default();
        assert!(needed_created_maps(&pure_rels, 0, &mut rel_needed));
        assert!(!rel_needed.nodes && !rel_needed.relationships);
        let mut tiny_budget_collector = Collector {
            store: &store,
            catalog: &catalog,
            budget: Budget {
                checkpoint: None,
                until_checkpoint: 0,
                bytes: 64,
            },
            created_nodes: BTreeMap::new(),
            created_relationships: BTreeMap::new(),
            upserts: BTreeSet::new(),
            deletes: BTreeSet::new(),
        };
        assert!(matches!(
            tiny_budget_collector.created(&pure_rels, 0, rel_needed),
            Err(CaptureError::Limit)
        ));

        // HAS_LABEL enables created_nodes (not created_relationships).
        let has_label = vec![
            WalOp::CreateNode {
                id: NodeId(10),
                label: "Label".into(),
                properties: BTreeMap::new(),
            },
            WalOp::CreateNode {
                id: NodeId(11),
                label: "Memory".into(),
                properties: BTreeMap::new(),
            },
            WalOp::CreateRelationship {
                id: RelId(20),
                source: NodeId(10),
                target: NodeId(11),
                rel_type: "HAS_LABEL".into(),
                properties: BTreeMap::new(),
            },
        ];
        let mut hl_needed = NeededCreatedMaps::default();
        assert!(needed_created_maps(&has_label, 0, &mut hl_needed));
        assert!(hl_needed.nodes && !hl_needed.relationships);
        let prepared = store
            .prepare_search_projection_changes_for_ops(&catalog, 1, &has_label, None)
            .unwrap();
        let PreparedSearchProjectionChange::Complete(Some(change)) = prepared else {
            panic!("expected Complete(Some(_)) for HAS_LABEL batch");
        };
        assert!(change.upsert_node_ids.contains(&11));

        // DeleteRelationship enables both maps so same-batch HAS_LABEL deletion resolves.
        let delete_rel = vec![WalOp::DeleteRelationship { id: RelId(20) }];
        let mut del_needed = NeededCreatedMaps::default();
        assert!(needed_created_maps(&delete_rel, 0, &mut del_needed));
        assert!(del_needed.nodes && del_needed.relationships);

        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[cfg(test)]
#[path = "search_projection_capture/closure_tests.rs"]
mod closure_tests;
