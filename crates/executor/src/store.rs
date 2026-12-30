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

//! Storage-neutral graph read contract used by execution operators.

use hawdb_core::{Catalog, LabelId, QueryCounters, RelTypeId, Result};
use hawdb_plan_cypher::{CompositeRangeSeek, NodeProjectionAccess};
use hawdb_storage_contracts::{
    adjacency::{AdjacencyDirection, OrderedAdjacencyEntry},
    mutation::{GraphMutation, MutationLimits, NodeSetAssignment, PropertyFilter},
    projection::ProjectedGraphDefinition,
    scan::{ScanPredicate, ScanPruningReport, ScanSegmentFallback, SegmentReadExecutionReport},
    NodeId, NodeRecord, ProjectedNodeRecord, RelRecord,
};
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::num::{NonZeroU64, NonZeroUsize};

use crate::QueryMemoryAccount;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanControl {
    Continue,
    Stop,
}

pub struct PrunedRelationshipScan<'a> {
    pub relationships: Box<dyn Iterator<Item = RelRecord> + 'a>,
    pub report: ScanPruningReport,
}

pub struct PrunedNodeScan<'a> {
    /// Resident storage lends records so consumers can admit the selected
    /// owned input before cloning. Hydrating sources retain their own read
    /// boundary and may supply owned records.
    pub nodes: Box<dyn Iterator<Item = Cow<'a, NodeRecord>> + 'a>,
    pub report: ScanPruningReport,
}

/// Resident scan yielding immutable snapshot-backed node handles so full-node
/// consumers avoid cloning `NodeRecord` payloads (#2341).
#[doc(hidden)]
pub struct SharedPrunedNodeScan<'a> {
    pub nodes: Box<dyn Iterator<Item = hawdb_core::ids::SharedNodeRecord> + 'a>,
    pub report: ScanPruningReport,
}

impl hawdb_storage_contracts::read_view::GraphReadAllocation for crate::QueryMemoryLease {
    fn bytes(&self) -> usize {
        self.bytes()
    }

    fn grow(&mut self, bytes: usize) -> hawdb_core::Result<()> {
        if bytes == 0 {
            Ok(())
        } else {
            crate::QueryMemoryLease::grow(self, bytes)
        }
    }
}

struct RetainedGraphReadAllocation {
    allocation: crate::QueryMemoryLease,
    retained_state: Option<std::sync::Arc<QueryMemoryAccount>>,
}

impl hawdb_storage_contracts::read_view::GraphReadAllocation for RetainedGraphReadAllocation {
    fn bytes(&self) -> usize {
        self.allocation.bytes()
    }

    fn grow(&mut self, bytes: usize) -> Result<()> {
        if bytes == 0 {
            Ok(())
        } else {
            self.allocation.grow(bytes)
        }
    }

    fn retain_state(&mut self) -> Result<()> {
        let Some(account) = self.retained_state.as_ref() else {
            return Ok(());
        };
        let bytes = self.allocation.bytes();
        let mut retained = account.reserve(0)?;
        self.allocation.transfer_to(bytes, &mut retained, bytes)?;
        self.allocation = retained;
        self.retained_state = None;
        Ok(())
    }
}

struct QueryGraphReadAllocation {
    allocation: crate::QueryMemoryLease,
    task_context: Option<hawdb_core::RuntimeTaskContext>,
    retained_state: Option<std::sync::Arc<QueryMemoryAccount>>,
}

impl hawdb_storage_contracts::read_view::GraphReadAllocation for QueryGraphReadAllocation {
    fn bytes(&self) -> usize {
        self.allocation.bytes()
    }

    fn grow(&mut self, bytes: usize) -> Result<()> {
        crate::pipeline::runtime_checkpoint(self.task_context.as_ref())?;
        if bytes == 0 {
            Ok(())
        } else {
            self.allocation.grow(bytes)
        }
    }

    fn retain_state(&mut self) -> Result<()> {
        crate::pipeline::runtime_checkpoint(self.task_context.as_ref())?;
        let Some(account) = self.retained_state.as_ref() else {
            return Ok(());
        };
        let bytes = self.allocation.bytes();
        let mut retained = account.reserve(0)?;
        self.allocation.transfer_to(bytes, &mut retained, bytes)?;
        self.allocation = retained;
        self.retained_state = None;
        Ok(())
    }
}

/// Reserve a query-ledger permit on the stack for scoped graph reads that drop
/// admission immediately upon return without boxing `QueryGraphReadAllocation`.
#[doc(hidden)]
pub fn admit_graph_read_lease(
    account: &QueryMemoryAccount,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    bytes: usize,
) -> Result<crate::QueryMemoryLease> {
    crate::pipeline::runtime_checkpoint(task_context)?;
    account.reserve(bytes)
}

/// Transfer a query-ledger permit with owned graph input.
#[doc(hidden)]
pub fn admit_graph_read(
    account: &QueryMemoryAccount,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    bytes: usize,
) -> Result<Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>> {
    crate::pipeline::runtime_checkpoint(task_context)?;
    let allocation = account.reserve(bytes)?;
    let retained_state = account.retained_state_shared();
    match (task_context, retained_state) {
        (None, None) => Ok(Box::new(allocation)),
        (None, Some(retained_state)) => Ok(Box::new(RetainedGraphReadAllocation {
            allocation,
            retained_state: Some(retained_state),
        })),
        (Some(task_context), retained_state) => Ok(Box::new(QueryGraphReadAllocation {
            allocation,
            task_context: Some(task_context.clone()),
            retained_state,
        })),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SourceScanCandidateRow {
    pub node_id: u64,
    pub properties: std::collections::BTreeMap<String, hawdb_core::Value>,
}

#[derive(Debug, Clone, Copy)]
pub struct SourceScanReadLimits {
    pub io_depth: NonZeroUsize,
    pub max_coalesced_bytes: NonZeroU64,
    pub max_wave_bytes: NonZeroU64,
    pub max_live_candidate_bytes: NonZeroUsize,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SourceScanCandidateVisit {
    Rows {
        graph_epoch: u64,
        skipped_segment_count: usize,
        report: SegmentReadExecutionReport,
        candidate_count: usize,
    },
    Fallback(ScanSegmentFallback),
}

/// Per-query memory boundary for ordered adjacency reads.
///
/// Storage implementations may need compact transient keys to preserve order
/// across relationship types. Such keys must satisfy both this local byte
/// limit and the optional query-root account before allocation.
#[derive(Clone, Copy)]
pub struct AdjacencyReadMemory<'a> {
    pub budget_bytes: usize,
    pub account: Option<&'a QueryMemoryAccount>,
}

struct LocalGraphReadAllocation {
    bytes: usize,
    limit: usize,
    task_context: Option<hawdb_core::RuntimeTaskContext>,
}

impl hawdb_storage_contracts::read_view::GraphReadAllocation for LocalGraphReadAllocation {
    fn bytes(&self) -> usize {
        self.bytes
    }

    fn grow(&mut self, bytes: usize) -> Result<()> {
        crate::pipeline::runtime_checkpoint(self.task_context.as_ref())?;
        let next = self
            .bytes
            .checked_add(bytes)
            .filter(|&next| next <= self.limit)
            .ok_or_else(|| {
                hawdb_core::HawDBError::Execution(
                    "graph read exceeds blocking_operator_bytes".into(),
                )
            })?;
        self.bytes = next;
        Ok(())
    }
}

/// Result of a scoped full node point read carrying the admission permit
/// alongside the owned node record so the full-node charge stays live through
/// consumption or transfer to retained accounting.
#[derive(Debug)]
pub enum ScopedNodeRead {
    Missing,
    Stopped,
    Node(NodeRecord, ScopedNodeLease),
}

enum ScopedNodeLeaseKind {
    Query(crate::QueryMemoryLease),
    Boxed(Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>),
}

/// Stack-owned node-read permit that avoids boxing `QueryGraphReadAllocation`
/// and cloning `RuntimeTaskContext` when a query account is attached, while
/// keeping local budget checks for standalone traversal and preserving boxed
/// fallback permits through consumption.
#[doc(hidden)]
pub struct ScopedNodeLease {
    inner: ScopedNodeLeaseKind,
}

impl std::fmt::Debug for ScopedNodeLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use hawdb_storage_contracts::read_view::GraphReadAllocation;
        f.debug_struct("ScopedNodeLease")
            .field("bytes", &self.bytes())
            .finish()
    }
}

impl ScopedNodeLease {
    fn from_boxed(
        allocation: Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>,
    ) -> Self {
        Self {
            inner: ScopedNodeLeaseKind::Boxed(allocation),
        }
    }
}

impl hawdb_storage_contracts::read_view::GraphReadAllocation for ScopedNodeLease {
    fn bytes(&self) -> usize {
        match &self.inner {
            ScopedNodeLeaseKind::Query(lease) => lease.bytes(),
            ScopedNodeLeaseKind::Boxed(allocation) => allocation.bytes(),
        }
    }

    fn grow(&mut self, bytes: usize) -> Result<()> {
        match &mut self.inner {
            ScopedNodeLeaseKind::Query(lease) => lease.grow(bytes),
            ScopedNodeLeaseKind::Boxed(allocation) => allocation.grow(bytes),
        }
    }

    fn retain_state(&mut self) -> Result<()> {
        match &mut self.inner {
            ScopedNodeLeaseKind::Query(_) => Err(hawdb_core::HawDBError::Execution(
                "scoped query node lease cannot retain state; route fallback through admit_node"
                    .into(),
            )),
            ScopedNodeLeaseKind::Boxed(allocation) => allocation.retain_state(),
        }
    }
}

impl AdjacencyReadMemory<'_> {
    /// Like [`Self::admit_scoped_node_lease`], reserving from the attached
    /// retained-state account when present so retained candidate sets keep
    /// their blocking-state charge without boxing a permit.
    #[doc(hidden)]
    pub fn admit_retained_scoped_node_lease(
        self,
        bytes: usize,
        related_bytes: usize,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<ScopedNodeLease> {
        let account = self
            .account
            .map(|account| account.retained_state().unwrap_or(account));
        Self {
            budget_bytes: self.budget_bytes,
            account,
        }
        .admit_scoped_node_lease(bytes, related_bytes, task_context)
    }

    /// Like [`Self::admit_node_lease`], returning a stack [`ScopedNodeLease`]
    /// so query-backed reads avoid boxing while standalone reads keep local
    /// budget checks and distinguish admission from Stop.
    #[doc(hidden)]
    pub fn admit_scoped_node_lease(
        self,
        bytes: usize,
        related_bytes: usize,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<ScopedNodeLease> {
        crate::pipeline::runtime_checkpoint(task_context)?;
        let limit = self
            .budget_bytes
            .checked_sub(related_bytes)
            .ok_or_else(|| {
                hawdb_core::HawDBError::Execution(
                    "graph read exceeds blocking_operator_bytes".into(),
                )
            })?;
        if bytes > limit {
            return Err(hawdb_core::HawDBError::Execution(format!(
                "graph read uses {} bytes, exceeding blocking_operator_bytes {}",
                bytes.saturating_add(related_bytes),
                self.budget_bytes,
            )));
        }
        let inner = match self.account {
            Some(account) => ScopedNodeLeaseKind::Query(account.reserve(bytes)?),
            None => ScopedNodeLeaseKind::Boxed(Box::new(LocalGraphReadAllocation {
                bytes,
                limit,
                task_context: task_context.cloned(),
            })),
        };
        Ok(ScopedNodeLease { inner })
    }

    /// Standalone traversal keeps its explicit local bound even without a
    /// Like [`Self::admit_node`], returning a stack `QueryMemoryLease` when a
    /// query account is attached so scoped reads avoid boxing
    /// `QueryGraphReadAllocation` and cloning `RuntimeTaskContext`.
    #[doc(hidden)]
    pub fn admit_node_lease(
        self,
        bytes: usize,
        related_bytes: usize,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Option<crate::QueryMemoryLease>> {
        crate::pipeline::runtime_checkpoint(task_context)?;
        let limit = self
            .budget_bytes
            .checked_sub(related_bytes)
            .ok_or_else(|| {
                hawdb_core::HawDBError::Execution(
                    "graph read exceeds blocking_operator_bytes".into(),
                )
            })?;
        if bytes > limit {
            return Err(hawdb_core::HawDBError::Execution(format!(
                "graph read uses {} bytes, exceeding blocking_operator_bytes {}",
                bytes.saturating_add(related_bytes),
                self.budget_bytes,
            )));
        }
        self.account
            .map(|account| account.reserve(bytes))
            .transpose()
    }

    /// query ledger. Query callers additionally own the admitted source lease.
    #[doc(hidden)]
    pub fn admit_node(
        self,
        bytes: usize,
        related_bytes: usize,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>> {
        crate::pipeline::runtime_checkpoint(task_context)?;
        let limit = self
            .budget_bytes
            .checked_sub(related_bytes)
            .ok_or_else(|| {
                hawdb_core::HawDBError::Execution(
                    "graph read exceeds blocking_operator_bytes".into(),
                )
            })?;
        if bytes > limit {
            return Err(hawdb_core::HawDBError::Execution(format!(
                "graph read uses {} bytes, exceeding blocking_operator_bytes {}",
                bytes.saturating_add(related_bytes),
                self.budget_bytes,
            )));
        }
        if let Some(account) = self.account {
            admit_graph_read(account, task_context, bytes)
        } else {
            Ok(Box::new(LocalGraphReadAllocation {
                bytes,
                limit,
                task_context: task_context.cloned(),
            }))
        }
    }
}

/// The graph reads required by storage-independent execution operators.
///
/// Parameters for [`GraphExecutionRead::visit_ordered_projected_relationships_filtered_with_lease`].
#[derive(Clone, Copy)]
pub struct OrderedProjectedRelationshipRead<'a> {
    pub adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
    pub required_properties: &'a BTreeSet<String>,
    pub memory: AdjacencyReadMemory<'a>,
}

/// Parameters for [`GraphExecutionRead::visit_filtered_ordered_relationships_with_lease`].
#[derive(Clone, Copy)]
pub struct FilteredOrderedRelationshipRead<'a> {
    pub adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
    pub filter: &'a PropertyFilter,
    pub required_properties: Option<&'a BTreeSet<String>>,
    pub memory: AdjacencyReadMemory<'a>,
}

/// Implementations own storage layout, residency, and pruning details. Owned
/// records keep executor state independent from storage guard lifetimes and
/// make memory accounting deterministic at the operator boundary.
pub trait GraphExecutionRead {
    /// Query-owned files outside the store directory use the same project cap.
    #[doc(hidden)]
    /// Optional project-wide spill file and descriptor-admission context.
    fn file_descriptor_context(&self) -> Option<hawdb_storage_contracts::spill_io::SpillIoContext> {
        None
    }

    /// Runs `body` within an optional per-execution read scope (e.g. embedded
    /// canonical point-read and descriptor-leaf cache pin scopes) without heap
    /// allocating the scope guard.
    fn with_batch_read_scope(&self, body: &mut dyn FnMut()) {
        body();
    }

    fn is_out_of_core(&self) -> bool;

    /// True when a range scan on `(label_id, property)` is guaranteed to emit
    /// matching nodes in ascending property order.
    fn supports_ordered_node_range(&self, _label_id: LabelId, _property: &str) -> bool {
        false
    }

    /// True when this reader implements the admitted projected node scan family
    /// (`visit_projected_nodes_admitted`, `visit_projected_nodes_by_access_admitted`,
    /// and `visit_projected_nodes_by_property_admitted`).
    fn supports_projected_node_scans(&self) -> bool {
        false
    }

    /// Fails closed when this store was opened without graph data (for example
    /// relational-only v9 recovery).
    fn ensure_graph_data_available(&self) -> Result<()> {
        Ok(())
    }

    fn node_owned(&self, id: NodeId) -> Result<Option<NodeRecord>>;

    /// One whole relationship by id, for projecting mutation `RETURN` rows.
    /// Readers without owned relationship point reads fail closed.
    fn relationship_owned(&self, _id: hawdb_storage_contracts::RelId) -> Result<Option<RelRecord>> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support owned relationship point reads".into(),
        ))
    }

    /// Full point ownership with optional label pruning and a transferable
    /// before-copy permit. Unsupported readers fail closed.
    fn node_with_allocation(
        &self,
        _id: NodeId,
        _label_ids: Option<&[LabelId]>,
        _admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
    ) -> Result<hawdb_storage_contracts::read_view::AdmittedNodeRead> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support admitted full node point reads".into(),
        ))
    }

    /// Scoped full node point read carrying its admission permit alongside the
    /// owned node record so callers keep the full-node charge live through
    /// consumption or transfer. Default fallback preserves the boxed permit in
    /// [`ScopedNodeLease`] with no shared `Rc<RefCell<_>>` slot.
    fn node_with_lease(
        &self,
        id: NodeId,
        label_ids: Option<&[LabelId]>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<ScopedNodeLease>>,
    ) -> Result<ScopedNodeRead> {
        let mut boxed = |bytes: usize| -> Result<
            Option<Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>>,
        > {
            match admit(bytes)? {
                Some(lease) => Ok(Some(Box::new(lease))),
                None => Ok(None),
            }
        };
        match self.node_with_allocation(
            id,
            label_ids,
            &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                &mut boxed,
                task_context,
            ),
        )? {
            hawdb_storage_contracts::read_view::AdmittedNodeRead::Node(node) => {
                let (node, allocation) = node.into_parts();
                Ok(ScopedNodeRead::Node(
                    node,
                    ScopedNodeLease::from_boxed(allocation),
                ))
            }
            hawdb_storage_contracts::read_view::AdmittedNodeRead::Missing => {
                Ok(ScopedNodeRead::Missing)
            }
            hawdb_storage_contracts::read_view::AdmittedNodeRead::Stopped => {
                Ok(ScopedNodeRead::Stopped)
            }
        }
    }

    /// Endpoint ids of `rel_type` relationships satisfying `constraints`
    /// (property equalities and an optional `IN` list), from a resident
    /// relationship property index or a persisted relationship equality
    /// projection (#1548). `None` keeps the
    /// caller's node-first path; readers without such an index use this
    /// default.
    fn relationship_property_endpoint_candidates(
        &self,
        _rel_type: RelTypeId,
        _constraints: hawdb_storage_contracts::scan::RelationshipSeedConstraints<'_>,
        _endpoints: hawdb_storage_contracts::scan::RelationshipEndpoints,
        _max_relationships: usize,
        _admit: &mut dyn FnMut(
            usize,
        ) -> Result<
            Option<Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>>,
        >,
    ) -> Result<Option<hawdb_storage_contracts::scan::EndpointCandidates>> {
        Ok(None)
    }

    /// Full relationship point ownership with a transferable before-copy permit.
    fn relationship_with_allocation(
        &self,
        _id: hawdb_storage_contracts::RelId,
        _admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
    ) -> Result<hawdb_storage_contracts::read_view::AdmittedRelationshipRead> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support admitted relationship point reads".into(),
        ))
    }

    /// [`Self::relationship_with_allocation`] whose record keeps only
    /// `required_properties` beside its endpoints and type. Readers that
    /// cannot skip properties read the whole record, under its full
    /// admission, and drop the rest.
    fn projected_relationship_with_allocation(
        &self,
        id: hawdb_storage_contracts::RelId,
        required_properties: &BTreeSet<String>,
        admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
    ) -> Result<hawdb_storage_contracts::read_view::AdmittedRelationshipRead> {
        let mut read = self.relationship_with_allocation(id, admit)?;
        if let hawdb_storage_contracts::read_view::AdmittedRelationshipRead::Relationship(
            relationship,
        ) = &mut read
        {
            relationship.retain_properties(|name| required_properties.contains(name));
        }
        Ok(read)
    }

    /// Selected-column point read with an optional union of labels. Check
    /// visibility and labels before admitting or decoding projected properties.
    fn projected_node_owned_admitted(
        &self,
        _id: NodeId,
        _label_ids: Option<&[LabelId]>,
        _required_properties: &BTreeSet<String>,
        _admit: &mut dyn FnMut(usize) -> Result<()>,
    ) -> Result<Option<ProjectedNodeRecord>> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support admitted projected node reads".into(),
        ))
    }

    /// Selected-column point read that streams admitted `(key, value)` pairs
    /// directly to `consumer` without constructing a temporary
    /// `ProjectedNodeRecord` (`labels` `BTreeSet` + intermediate `BTreeMap`).
    /// Callers requiring labels or batch-local caching use
    /// `projected_node_owned_admitted`. Returns `Ok(None)` when missing or
    /// filtered out; an `admit` error returns before invoking `consumer`.
    fn visit_projected_node_properties_admitted(
        &self,
        id: NodeId,
        label_ids: Option<&[LabelId]>,
        required_properties: &BTreeSet<String>,
        admit: &mut dyn FnMut(usize) -> Result<()>,
        consumer: &mut dyn FnMut(String, hawdb_core::Value),
    ) -> Result<Option<()>> {
        let Some(projected) =
            self.projected_node_owned_admitted(id, label_ids, required_properties, admit)?
        else {
            return Ok(None);
        };
        for (key, value) in projected.properties {
            consumer(key, value);
        }
        Ok(Some(()))
    }

    fn scan_nodes_borrowed<'a>(
        &'a self,
        label_id: Option<LabelId>,
    ) -> Box<dyn Iterator<Item = &'a NodeRecord> + 'a>;

    /// Optional borrowed index iteration paired with admitted projected reads.
    /// The caller must prove a complete scalar index in the same catalog
    /// snapshot and a materialized store. Unsupported readers return None.
    fn scan_indexed_nodes_borrowed<'a>(
        &'a self,
        _label_id: LabelId,
        _property: &str,
        _value: &hawdb_core::Value,
    ) -> Option<Box<dyn Iterator<Item = &'a NodeRecord> + 'a>> {
        None
    }

    /// Optional scalar-index projection with before-copy admission and bounded
    /// work. The caller proves complete index coverage in its catalog snapshot.
    /// None must not invoke the consumer or reserve ownership; use the ordinary
    /// admitted property scan for readers without this capability.
    fn visit_indexed_projected_nodes_by_property_admitted(
        &self,
        _label_id: LabelId,
        _property: &str,
        _values: &[hawdb_core::Value],
        _properties: &BTreeSet<String>,
        _admit: &mut hawdb_storage_contracts::read_view::GraphReadAllocator<'_>,
        _consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<Option<ScanControl>> {
        Ok(None)
    }

    fn node_count_for_label(&self, label_id: Option<LabelId>) -> usize;

    fn relationship_count_for_type(&self, rel_type: Option<RelTypeId>) -> usize;

    fn visit_nodes_owned(
        &self,
        label_id: Option<LabelId>,
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl>;

    /// Full-record admission before cloning/decoding with transferable
    /// ownership and pre-decode normal Stop. Unsupported readers fail closed.
    fn visit_nodes_with_allocation(
        &self,
        _label_id: Option<LabelId>,
        _admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
        _consumer: &mut dyn FnMut(
            hawdb_storage_contracts::read_view::AdmittedNodeRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support transferable full node scan allocations".into(),
        ))
    }

    /// Indexed full-record ownership must be admitted before payload copying.
    fn visit_nodes_by_access_with_allocation(
        &self,
        _label_id: LabelId,
        _access: &NodeProjectionAccess,
        _admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
        _consumer: &mut dyn FnMut(
            hawdb_storage_contracts::read_view::AdmittedNodeRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support admitted full node index reads".into(),
        ))
    }

    /// Visits every live relationship, including persisted base records and
    /// uncheckpointed changes, in either residency mode. Stop and callback
    /// errors terminate the scan without further consumer calls.
    fn visit_relationships_owned(
        &self,
        rel_type: Option<RelTypeId>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl>;

    /// Full relationship admission is transferable and precedes payload ownership.
    fn visit_relationships_with_allocation(
        &self,
        _rel_type: Option<RelTypeId>,
        _admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
        _consumer: &mut dyn FnMut(
            hawdb_storage_contracts::read_view::AdmittedRelationshipRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support admitted relationship scans".into(),
        ))
    }

    /// Like [`Self::visit_relationships_with_allocation`], projecting only
    /// `required_properties` and keeping each `QueryMemoryLease` on the stack
    /// when the reader supports unboxed permits. Fallback readers preserve full
    /// boxed admission and filter properties in memory.
    fn visit_projected_relationships_with_lease(
        &self,
        rel_type: Option<RelTypeId>,
        required_properties: &BTreeSet<String>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<crate::QueryMemoryLease>>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let mut box_admit = |bytes: usize| {
            let Some(lease) = admit(bytes)? else {
                return Ok(None);
            };
            Ok(Some(Box::new(QueryGraphReadAllocation {
                allocation: lease,
                task_context: task_context.cloned(),
                retained_state: None,
            })
                as Box<
                    dyn hawdb_storage_contracts::read_view::GraphReadAllocation,
                >))
        };
        let mut allocator = hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
            &mut box_admit,
            task_context,
        );
        self.visit_relationships_with_allocation(rel_type, &mut allocator, &mut |input| {
            let (mut relationship, _allocation) = input.into_parts();
            if required_properties.is_empty() {
                relationship.properties.clear();
            } else {
                relationship
                    .properties
                    .retain(|name, _| required_properties.contains(name));
            }
            consumer(relationship)
        })
    }

    /// Admit owned input before cloning/decoding; retain its allocation through
    /// the consumer call. An unsupported reader must refuse this contract.
    fn visit_projected_nodes_admitted(
        &self,
        _label_id: Option<LabelId>,
        _properties: &BTreeSet<String>,
        _admit: &mut hawdb_storage_contracts::read_view::GraphReadAllocator<'_>,
        _consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support admitted projected scans".into(),
        ))
    }

    /// Transfer the before-ownership permit to buffered consumers. Admission
    /// may request normal Stop before the next selected payload is owned.
    fn visit_projected_nodes_with_allocation(
        &self,
        _label_id: Option<LabelId>,
        _properties: &BTreeSet<String>,
        _admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
        _consumer: &mut dyn FnMut(
            hawdb_storage_contracts::read_view::AdmittedProjectedNode,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support transferable projected scan allocations".into(),
        ))
    }

    /// Like [`Self::visit_projected_nodes_with_allocation`], keeping each
    /// `QueryMemoryLease` on the stack without boxing
    /// `QueryGraphReadAllocation` when the implementation supports unboxed
    /// permits and the consumer only needs admission kept alive during the
    /// callback. Fallback readers preserve the original boxed per-record
    /// ownership contract.
    fn visit_projected_nodes_with_lease(
        &self,
        label_id: Option<LabelId>,
        properties: &BTreeSet<String>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<crate::QueryMemoryLease>>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let mut box_admit = |bytes: usize| {
            let Some(lease) = admit(bytes)? else {
                return Ok(None);
            };
            Ok(Some(Box::new(QueryGraphReadAllocation {
                allocation: lease,
                task_context: task_context.cloned(),
                retained_state: None,
            })
                as Box<
                    dyn hawdb_storage_contracts::read_view::GraphReadAllocation,
                >))
        };
        let mut allocator = hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
            &mut box_admit,
            task_context,
        );
        self.visit_projected_nodes_with_allocation(
            label_id,
            properties,
            &mut allocator,
            &mut |input| {
                let (node, _allocation) = input.into_parts();
                consumer(node)
            },
        )
    }

    /// Like [`Self::visit_projected_nodes_with_lease`], but allows resident
    /// readers to borrow labels and properties without cloning before consumer
    /// filtering while keeping the admission lease live across the entire
    /// callback. Fallback readers yield [`ProjectedNodeRef::Owned`] and
    /// preserve the boxed per-record ownership contract.
    fn visit_projected_node_refs_with_lease(
        &self,
        label_id: Option<LabelId>,
        properties: &BTreeSet<String>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<crate::QueryMemoryLease>>,
        consumer: &mut dyn FnMut(
            hawdb_storage_contracts::read_view::ProjectedNodeRef<'_>,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let mut box_admit = |bytes: usize| {
            let Some(lease) = admit(bytes)? else {
                return Ok(None);
            };
            Ok(Some(Box::new(QueryGraphReadAllocation {
                allocation: lease,
                task_context: task_context.cloned(),
                retained_state: None,
            })
                as Box<
                    dyn hawdb_storage_contracts::read_view::GraphReadAllocation,
                >))
        };
        let mut allocator = hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
            &mut box_admit,
            task_context,
        );
        self.visit_projected_nodes_with_allocation(
            label_id,
            properties,
            &mut allocator,
            &mut |input| {
                let (node, _allocation) = input.into_parts();
                consumer(hawdb_storage_contracts::read_view::ProjectedNodeRef::Owned(
                    node,
                ))
            },
        )
    }

    /// Admit owned input before cloning/decoding; retain its allocation through
    /// the consumer call. An unsupported reader must refuse this contract.
    fn visit_projected_nodes_by_access_admitted(
        &self,
        _label_id: LabelId,
        _access: &NodeProjectionAccess,
        _properties: &BTreeSet<String>,
        _admit: &mut hawdb_storage_contracts::read_view::GraphReadAllocator<'_>,
        _consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support admitted projected scans".into(),
        ))
    }

    /// Admit owned input before cloning/decoding; retain its allocation through
    /// the consumer call. An unsupported reader must refuse this contract.
    fn visit_projected_nodes_by_property_admitted(
        &self,
        _label_id: LabelId,
        _property: &str,
        _values: &[hawdb_core::Value],
        _properties: &BTreeSet<String>,
        _admit: &mut hawdb_storage_contracts::read_view::GraphReadAllocator<'_>,
        _consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support admitted projected scans".into(),
        ))
    }

    fn visit_projected_nodes_owned(
        &self,
        label_id: Option<LabelId>,
        required_properties: &BTreeSet<String>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        self.visit_nodes_owned(label_id, &mut |node| {
            let properties = required_properties
                .iter()
                .filter_map(|property| {
                    node.properties
                        .get(property)
                        .cloned()
                        .map(|value| (property.clone(), value))
                })
                .collect();
            consumer(ProjectedNodeRecord {
                id: node.id,
                labels: node.labels,
                properties,
            })
        })
    }

    fn visit_projected_nodes_by_access_owned(
        &self,
        label_id: LabelId,
        access: &NodeProjectionAccess,
        required_properties: &BTreeSet<String>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl>;

    fn visit_projected_nodes_by_property_owned(
        &self,
        label_id: LabelId,
        property: &str,
        values: &[hawdb_core::Value],
        required_properties: &BTreeSet<String>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        self.visit_projected_nodes_by_access_owned(
            label_id,
            &NodeProjectionAccess::PropertyValues {
                property: property.to_string(),
                values: values.to_vec(),
            },
            required_properties,
            consumer,
        )
    }

    fn visit_nodes_by_property_owned(
        &self,
        label_id: LabelId,
        property: &str,
        values: &[hawdb_core::Value],
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl>;

    fn visit_nodes_by_composite_property_owned(
        &self,
        label_id: LabelId,
        predicates: &[(String, hawdb_core::Value)],
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl>;

    fn visit_nodes_by_composite_range_owned(
        &self,
        label_id: LabelId,
        seek: &CompositeRangeSeek,
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl>;

    fn visit_nodes_by_property_range_owned(
        &self,
        label_id: LabelId,
        property: &str,
        lower: Option<&(hawdb_core::Value, bool)>,
        upper: Option<&(hawdb_core::Value, bool)>,
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl>;

    fn visit_nodes_by_full_text_property_owned(
        &self,
        label_id: LabelId,
        property: &str,
        query: &str,
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl>;

    fn projected_graph_definition(&self, name: &str) -> Option<ProjectedGraphDefinition>;

    fn visit_source_scan_candidates(
        &self,
        predicate: &ScanPredicate,
        limits: SourceScanReadLimits,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        consumer: &mut dyn FnMut(SourceScanCandidateRow) -> Result<ScanControl>,
    ) -> Result<SourceScanCandidateVisit>;

    fn visit_adjacent_relationships_owned(
        &self,
        node_id: NodeId,
        rel_type: Option<RelTypeId>,
        direction: AdjacencyDirection,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl>;

    fn visit_ordered_adjacent_relationships_owned(
        &self,
        node_id: NodeId,
        rel_type: Option<RelTypeId>,
        direction: AdjacencyDirection,
        memory: AdjacencyReadMemory<'_>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        // The transferable source fails closed for unsupported readers. Never
        // delegate a budgeted read to a legacy visitor that owns values first.
        self.visit_ordered_adjacent_relationships_with_allocation(
            node_id,
            rel_type,
            direction,
            memory,
            &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                &mut |bytes| memory.admit_node(bytes, 0, None).map(Some),
                None,
            ),
            &mut |input| {
                let (relationship, _allocation) = input.into_parts();
                consumer(relationship)
            },
        )
    }

    /// Ordered full relationship sources retain the permit with buffered rows.
    /// Unsupported readers must not fall back to copying unadmitted properties.
    fn visit_ordered_adjacent_relationships_with_allocation(
        &self,
        _node_id: NodeId,
        _rel_type: Option<RelTypeId>,
        _direction: AdjacencyDirection,
        _memory: AdjacencyReadMemory<'_>,
        _admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
        _consumer: &mut dyn FnMut(
            hawdb_storage_contracts::read_view::AdmittedRelationshipRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Err(hawdb_core::HawDBError::Execution(
            "storage reader does not support admitted ordered relationship reads".into(),
        ))
    }

    /// Like [`Self::visit_ordered_adjacent_relationships_with_allocation`],
    /// keeping each permit in a stack [`ScopedNodeLease`] across `consumer` so
    /// query-backed reads avoid boxing `QueryGraphReadAllocation` per
    /// relationship (#2341).
    fn visit_ordered_adjacent_relationships_with_lease(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        memory: AdjacencyReadMemory<'_>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        _admit: &mut dyn FnMut(usize) -> Result<Option<ScopedNodeLease>>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let mut fallback_admit = |bytes| memory.admit_node(bytes, 0, task_context).map(Some);
        let mut allocator = hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
            &mut fallback_admit,
            task_context,
        );
        self.visit_ordered_adjacent_relationships_with_allocation(
            adjacency.0,
            adjacency.1,
            adjacency.2,
            memory,
            &mut allocator,
            &mut |input| {
                let (relationship, _allocation) = input.into_parts();
                consumer(relationship)
            },
        )
    }

    /// Like [`Self::visit_filtered_ordered_relationships_with_allocation`] and
    /// [`Self::visit_filtered_ordered_relationships_projected_with_allocation`],
    /// keeping transient and retained permits in stack [`ScopedNodeLease`]s so
    /// query-backed reads avoid boxing `QueryGraphReadAllocation` per probe and
    /// per relationship (#2341).
    fn visit_filtered_ordered_relationships_with_lease(
        &self,
        read: FilteredOrderedRelationshipRead<'_>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        _admit: &mut dyn FnMut(usize) -> Result<Option<ScopedNodeLease>>,
        _admit_retained: &mut dyn FnMut(usize) -> Result<Option<ScopedNodeLease>>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<ScanPruningReport>)> {
        let mut fallback_admit = |bytes| read.memory.admit_node(bytes, 0, task_context).map(Some);
        let mut allocator = hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
            &mut fallback_admit,
            task_context,
        );
        let mut emit = |input: hawdb_storage_contracts::read_view::AdmittedRelationshipRecord| {
            let (relationship, _allocation) = input.into_parts();
            consumer(relationship)
        };
        if let Some(required_properties) = read.required_properties {
            self.visit_filtered_ordered_relationships_projected_with_allocation(
                read.adjacency,
                read.filter,
                required_properties,
                read.memory,
                &mut allocator,
                &mut emit,
            )
        } else {
            self.visit_filtered_ordered_relationships_with_allocation(
                read.adjacency,
                read.filter,
                read.memory,
                &mut allocator,
                &mut emit,
            )
        }
    }

    /// [`Self::visit_ordered_adjacent_relationships_with_allocation`] whose
    /// records keep only `required_properties` beside their endpoints and
    /// type. Readers that cannot skip properties read whole records, under
    /// their full admission, and drop the rest.
    fn visit_ordered_projected_relationships_with_allocation(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        required_properties: &BTreeSet<String>,
        memory: AdjacencyReadMemory<'_>,
        admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage_contracts::read_view::AdmittedRelationshipRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let (node_id, rel_type, direction) = adjacency;
        self.visit_ordered_adjacent_relationships_with_allocation(
            node_id,
            rel_type,
            direction,
            memory,
            admit,
            &mut |mut input| {
                input.retain_properties(|name| required_properties.contains(name));
                consumer(input)
            },
        )
    }

    /// Like [`Self::visit_ordered_projected_relationships_with_allocation`],
    /// keeping each permit in a stack [`ScopedNodeLease`] across `consumer` so
    /// query-backed reads avoid boxing `QueryGraphReadAllocation` per
    /// relationship (#2341).
    fn visit_ordered_projected_relationships_with_lease(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        required_properties: &BTreeSet<String>,
        memory: AdjacencyReadMemory<'_>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<ScopedNodeLease>>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let mut boxed = |bytes: usize| -> Result<
            Option<Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>>,
        > {
            Ok(admit(bytes)?.map(|lease| {
                Box::new(lease) as Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>
            }))
        };
        let mut allocator = hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
            &mut boxed,
            task_context,
        );
        self.visit_ordered_projected_relationships_with_allocation(
            adjacency,
            required_properties,
            memory,
            &mut allocator,
            &mut |input| {
                let (relationship, _allocation) = input.into_parts();
                consumer(relationship)
            },
        )
    }

    /// Like [`Self::visit_ordered_projected_relationships_with_lease`], but
    /// evaluates `filter` on the borrowed resident `&RelRecord` while the
    /// permit is live so rejected relationships skip owned projection clones
    /// (#2341).
    fn visit_ordered_projected_relationships_filtered_with_lease(
        &self,
        read: OrderedProjectedRelationshipRead<'_>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<ScopedNodeLease>>,
        filter: &mut dyn FnMut(&RelRecord) -> Result<bool>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        self.visit_ordered_projected_relationships_with_lease(
            read.adjacency,
            read.required_properties,
            read.memory,
            task_context,
            admit,
            &mut |relationship| {
                if !filter(&relationship)? {
                    return Ok(ScanControl::Continue);
                }
                consumer(relationship)
            },
        )
    }

    /// The `(neighbor, relationship)` entries of
    /// [`Self::visit_ordered_adjacent_relationships_with_allocation`], in the
    /// same order, for callers that need no relationship record. Readers that
    /// cannot skip the record derive the entries from it.
    fn visit_ordered_adjacency_entries_with_allocation(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        memory: AdjacencyReadMemory<'_>,
        admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(OrderedAdjacencyEntry) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let (node_id, rel_type, direction) = adjacency;
        self.visit_ordered_adjacent_relationships_with_allocation(
            node_id,
            rel_type,
            direction,
            memory,
            admit,
            &mut |input| {
                let relationship = input.relationship();
                consumer(OrderedAdjacencyEntry {
                    neighbor_id: match direction {
                        AdjacencyDirection::Outgoing => relationship.target,
                        AdjacencyDirection::Incoming => relationship.source,
                    },
                    relationship_id: relationship.id,
                })
            },
        )
    }

    /// Filtered ordered sources preserve the allocation and live task at the
    /// source boundary, including records rejected by the predicate.
    fn visit_filtered_ordered_relationships_with_allocation(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        filter: &PropertyFilter,
        memory: AdjacencyReadMemory<'_>,
        admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage_contracts::read_view::AdmittedRelationshipRecord,
        ) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<ScanPruningReport>)> {
        self.visit_ordered_adjacent_relationships_with_allocation(
            adjacency.0,
            adjacency.1,
            adjacency.2,
            memory,
            admit,
            &mut |input| {
                let relationship = input.relationship();
                if crate::predicate::property_filter_matches_values(
                    filter,
                    relationship.id.0,
                    &relationship.properties,
                ) {
                    consumer(input)
                } else {
                    Ok(ScanControl::Continue)
                }
            },
        )
        .map(|control| (control, None))
    }

    /// Like [`Self::visit_filtered_ordered_relationships_with_allocation`],
    /// projecting only `required_properties` when materializing matched
    /// relationships (#2341).
    fn visit_filtered_ordered_relationships_projected_with_allocation(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        filter: &PropertyFilter,
        required_properties: &BTreeSet<String>,
        memory: AdjacencyReadMemory<'_>,
        admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage_contracts::read_view::AdmittedRelationshipRecord,
        ) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<ScanPruningReport>)> {
        self.visit_filtered_ordered_relationships_with_allocation(
            adjacency,
            filter,
            memory,
            admit,
            &mut |mut input| {
                input.retain_properties(|name| required_properties.contains(name));
                consumer(input)
            },
        )
    }

    fn visit_adjacent_relationships_with_filter_owned(
        &self,
        node_id: NodeId,
        rel_type: Option<RelTypeId>,
        direction: AdjacencyDirection,
        filter: &PropertyFilter,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<ScanPruningReport>)>;

    fn visit_ordered_adjacent_relationships_with_filter_owned(
        &self,
        node_id: NodeId,
        rel_type: Option<RelTypeId>,
        direction: AdjacencyDirection,
        filter: &PropertyFilter,
        memory: AdjacencyReadMemory<'_>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<ScanPruningReport>)> {
        self.visit_ordered_adjacent_relationships_owned(
            node_id,
            rel_type,
            direction,
            memory,
            &mut |relationship| {
                if crate::predicate::property_filter_matches_values(
                    filter,
                    relationship.id.0,
                    &relationship.properties,
                ) {
                    consumer(relationship)
                } else {
                    Ok(ScanControl::Continue)
                }
            },
        )
        .map(|control| (control, None))
    }

    fn scan_relationships_with_filter_pruning<'a>(
        &'a self,
        rel_type: Option<RelTypeId>,
        filter: Option<&PropertyFilter>,
    ) -> Result<PrunedRelationshipScan<'a>>;

    fn scan_nodes_with_filter_pruning<'a>(
        &'a self,
        catalog: &Catalog,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
    ) -> Result<PrunedNodeScan<'a>>;

    /// Every candidate collection and the retained reference vector must be
    /// admitted before allocation. Unsupported stores fail closed.
    fn scan_nodes_with_filter_pruning_admitted<'a>(
        &'a self,
        _catalog: &Catalog,
        _label_id: Option<LabelId>,
        _filter: Option<&PropertyFilter>,
        _admit: &mut dyn FnMut(
            usize,
        ) -> Result<
            Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>,
        >,
    ) -> Result<PrunedNodeScan<'a>> {
        Err(hawdb_core::HawDBError::Execution(
            "graph store does not support admitted pruning reads".into(),
        ))
    }

    /// Optional zero-copy variant of [`Self::scan_nodes_with_filter_pruning_admitted`]
    /// returning immutable snapshot-backed node handles when supported (#2341).
    #[doc(hidden)]
    fn scan_shared_nodes_with_filter_pruning_admitted<'a>(
        &'a self,
        _catalog: &Catalog,
        _label_id: Option<LabelId>,
        _filter: Option<&PropertyFilter>,
        _admit: &mut dyn FnMut(
            usize,
        ) -> Result<
            Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>,
        >,
    ) -> Result<Option<SharedPrunedNodeScan<'a>>> {
        Ok(None)
    }
}

/// The statement states a mutation `RETURN` can read: the store before the
/// mutation and the working store after it.
#[derive(Clone, Copy)]
pub struct MutationReturnStores<'a> {
    pub before: &'a dyn GraphExecutionRead,
    pub after: &'a dyn GraphExecutionRead,
}

/// Projects a mutation's `RETURN` rows from the working catalog, the stores
/// before and after the mutation and the storage summary, before the
/// mutation is published.
/// Storage-neutral rows and counters returned by a committed graph mutation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GraphMutationOutcome {
    pub rows: Vec<crate::Row>,
    pub counters: QueryCounters,
}

pub type MutationOutputProjector<'a> = dyn FnMut(&Catalog, MutationReturnStores<'_>, &GraphMutationOutcome) -> Result<Vec<crate::Row>>
    + 'a;

/// The mutation operations required by storage-independent executor preflight.
///
/// Transaction ownership, WAL publication, and recovery remain implementation
/// concerns. The executor supplies only a validated mutation or a bounded set
/// of node IDs selected through [`GraphExecutionRead`].
pub trait GraphExecutionWrite: GraphExecutionRead {
    fn commit_mutation_with_limits(
        &mut self,
        catalog: &mut Catalog,
        mutation: GraphMutation,
        limits: MutationLimits,
    ) -> Result<GraphMutationOutcome>;

    fn commit_mutations_with_limits(
        &mut self,
        catalog: &mut Catalog,
        mutations: Vec<GraphMutation>,
        limits: MutationLimits,
    ) -> Result<GraphMutationOutcome>;

    /// Sets `assignments` on every node in `ids` and returns the counters of
    /// the writes executed.
    fn set_node_properties_by_ids_with_limits(
        &mut self,
        catalog: &mut Catalog,
        ids: &[NodeId],
        assignments: &[NodeSetAssignment],
        limits: MutationLimits,
    ) -> Result<QueryCounters>;

    /// Deletes every node in `ids` and returns the counters of the writes
    /// executed, including relationships a detach deletes.
    fn delete_node_ids_with_limits(
        &mut self,
        catalog: &mut Catalog,
        ids: &[NodeId],
        detach: bool,
        limits: MutationLimits,
    ) -> Result<QueryCounters>;

    /// Applies one atomic batch to a private working copy. Publication waits
    /// for output projection and validation, exactly as for a single mutation.
    fn commit_mutations_with_output(
        &mut self,
        catalog: &mut Catalog,
        mutations: Vec<GraphMutation>,
        limits: MutationLimits,
        project: &mut crate::store::MutationOutputProjector<'_>,
    ) -> Result<(Vec<crate::Row>, QueryCounters)>;

    /// Applies `mutation` to a private working copy and passes the working
    /// catalog, the unchanged and working stores and the storage summary to
    /// `project`. The mutation is
    /// published only when `project` succeeds, so a statement and its
    /// `RETURN` rows commit or fail together. Returns the projected rows and
    /// the counters of the writes the mutation executed.
    fn commit_mutation_with_output(
        &mut self,
        catalog: &mut Catalog,
        mutation: GraphMutation,
        limits: MutationLimits,
        project: &mut crate::store::MutationOutputProjector<'_>,
    ) -> Result<(Vec<crate::Row>, QueryCounters)>;
}

#[cfg(test)]
mod lease_tests {
    use super::*;

    #[test]
    fn admit_graph_read_lease_matches_error_and_releases_ledger_on_drop() {
        let budget = NonZeroUsize::new(64).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let account = ledger.account(crate::QueryMemoryClass::ExternalRead, "test-lease", budget);

        let lease = admit_graph_read_lease(&account, None, 40).unwrap();
        assert_eq!(lease.bytes(), 40);
        assert_eq!(ledger.snapshot().used_bytes, 40);
        drop(lease);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // Over-budget error variant and message match `admit_graph_read`.
        let err_lease = admit_graph_read_lease(&account, None, 65).unwrap_err();
        let err_boxed = admit_graph_read(&account, None, 65).err().unwrap();
        assert_eq!(
            std::mem::discriminant(&err_lease),
            std::mem::discriminant(&err_boxed)
        );
        assert_eq!(err_lease.to_string(), err_boxed.to_string());
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // `AdjacencyReadMemory::admit_node_lease` enforces `related_bytes` and releases on drop.
        let mem = AdjacencyReadMemory {
            budget_bytes: 64,
            account: Some(&account),
        };
        let node_lease = mem.admit_node_lease(32, 8, None).unwrap().unwrap();
        assert_eq!(ledger.snapshot().used_bytes, 32);
        drop(node_lease);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        let err_node = mem.admit_node_lease(60, 8, None).unwrap_err();
        let err_node_boxed = mem.admit_node(60, 8, None).err().unwrap();
        assert_eq!(
            std::mem::discriminant(&err_node),
            std::mem::discriminant(&err_node_boxed)
        );
        assert_eq!(err_node.to_string(), err_node_boxed.to_string());
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn admit_graph_read_uses_three_tier_slim_boxing_and_preserves_contracts() {
        assert!(
            std::mem::size_of::<crate::QueryMemoryLease>()
                < std::mem::size_of::<RetainedGraphReadAllocation>()
        );
        assert!(
            std::mem::size_of::<RetainedGraphReadAllocation>()
                < std::mem::size_of::<QueryGraphReadAllocation>()
        );
        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(std::mem::size_of::<crate::QueryMemoryLease>(), 32);
            assert_eq!(std::mem::size_of::<RetainedGraphReadAllocation>(), 40);
        }

        let budget = NonZeroUsize::new(128).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let source = ledger.account(crate::QueryMemoryClass::ExternalRead, "source", budget);

        // Tier 1: (None, None) -> Box<QueryMemoryLease>
        let mut plain = admit_graph_read(&source, None, 24).unwrap();
        assert_eq!(plain.bytes(), 24);
        assert_eq!(ledger.snapshot().used_bytes, 24);
        plain.grow(0).unwrap();
        assert_eq!(plain.bytes(), 24);
        plain.grow(16).unwrap();
        assert_eq!(plain.bytes(), 40);
        assert_eq!(ledger.snapshot().used_bytes, 40);
        assert!(plain.grow(100).is_err());
        assert_eq!(plain.bytes(), 40);
        plain.retain_state().unwrap();
        drop(plain);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // Tier 2: (None, Some(retained)) -> Box<RetainedGraphReadAllocation>
        let blocking_budget = NonZeroUsize::new(48).unwrap();
        let blocking = ledger.account(
            crate::QueryMemoryClass::BlockingState,
            "blocking",
            blocking_budget,
        );
        let retaining_source = source.clone().with_retained_state(blocking.clone());
        let mut retained = admit_graph_read(&retaining_source, None, 32).unwrap();
        assert_eq!(retained.bytes(), 32);
        retained.grow(0).unwrap();
        retained.grow(16).unwrap();
        assert_eq!(retained.bytes(), 48);
        assert_eq!(ledger.snapshot().used_bytes, 48);
        assert!(blocking.reserve(48).is_ok());
        retained.retain_state().unwrap();
        assert_eq!(ledger.snapshot().used_bytes, 48);
        assert!(blocking.reserve(1).is_err());
        // Second retain_state() is an idempotent no-op.
        retained.retain_state().unwrap();
        assert_eq!(ledger.snapshot().used_bytes, 48);
        drop(retained);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // Tier 3: (Some(task_context), retained) -> Box<QueryGraphReadAllocation>
        let token = hawdb_core::RuntimeCancellationToken::new();
        let task = hawdb_core::RuntimeTaskContext::new(token.clone(), None);
        let mut tracked = admit_graph_read(&retaining_source, Some(&task), 20).unwrap();
        assert_eq!(tracked.bytes(), 20);
        tracked.grow(0).unwrap();
        tracked.grow(10).unwrap();
        assert_eq!(tracked.bytes(), 30);
        token.cancel();
        assert!(admit_graph_read(&retaining_source, Some(&task), 1).is_err());
        assert!(tracked.grow(0).is_err());
        assert!(tracked.grow(1).is_err());
        assert!(tracked.retain_state().is_err());
        assert_eq!(ledger.snapshot().used_bytes, 30);
        assert!(blocking.reserve(48).is_ok());
        drop(tracked);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn visit_projected_nodes_with_lease_fallback_preserves_per_record_ownership_for_buffered_readers(
    ) {
        use hawdb_core::Value;
        use hawdb_storage_contracts::read_view::AdmittedProjectedNode;
        use std::cell::Cell;
        use std::collections::BTreeMap;

        struct BufferedFallbackReader<'a> {
            ledger: &'a crate::QueryMemoryLedger,
            budget_during_first_grow: Cell<usize>,
            budget_after_first_consumer: Cell<usize>,
            second_yielded: Cell<bool>,
        }

        impl GraphExecutionRead for BufferedFallbackReader<'_> {
            fn is_out_of_core(&self) -> bool {
                false
            }
            fn node_owned(&self, _: NodeId) -> Result<Option<NodeRecord>> {
                unreachable!()
            }
            fn scan_nodes_borrowed<'a>(
                &'a self,
                _: Option<LabelId>,
            ) -> Box<dyn Iterator<Item = &'a NodeRecord> + 'a> {
                unreachable!()
            }
            fn node_count_for_label(&self, _: Option<LabelId>) -> usize {
                2
            }
            fn relationship_count_for_type(&self, _: Option<RelTypeId>) -> usize {
                0
            }
            fn visit_nodes_owned(
                &self,
                _: Option<LabelId>,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_projected_nodes_with_allocation(
                &self,
                _: Option<LabelId>,
                _: &BTreeSet<String>,
                allocator: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<
                    '_,
                >,
                consumer: &mut dyn FnMut(AdmittedProjectedNode) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                // Pre-admit two differently sized rows before consuming either.
                let Some(mut alloc_a) = allocator.reserve(40)? else {
                    return Ok(ScanControl::Stop);
                };
                let Some(alloc_b) = allocator.reserve(96)? else {
                    return Ok(ScanControl::Stop);
                };
                assert_eq!(self.ledger.snapshot().used_bytes, 136);

                // Growing A must charge A's own lease without disturbing B.
                alloc_a.grow(24)?;
                assert_eq!(alloc_a.bytes(), 64);
                assert_eq!(alloc_b.bytes(), 96);
                let live_after_grow = self.ledger.snapshot().used_bytes;
                assert_eq!(live_after_grow, 160);
                self.budget_during_first_grow.set(live_after_grow);

                let node_a = ProjectedNodeRecord {
                    id: NodeId(1),
                    labels: BTreeSet::new(),
                    properties: BTreeMap::new(),
                };
                let node_b = ProjectedNodeRecord {
                    id: NodeId(2),
                    labels: BTreeSet::new(),
                    properties: BTreeMap::new(),
                };

                // Yield A while B's admission remains live.
                let control = consumer(AdmittedProjectedNode::new(node_a, alloc_a))?;
                // A's lease drops when consumer returns; B's 96-byte lease stays live.
                let live_after_a = self.ledger.snapshot().used_bytes;
                assert_eq!(live_after_a, 96);
                self.budget_after_first_consumer.set(live_after_a);
                if control == ScanControl::Stop {
                    drop(alloc_b);
                    return Ok(ScanControl::Stop);
                }

                self.second_yielded.set(true);
                consumer(AdmittedProjectedNode::new(node_b, alloc_b))
            }
            fn visit_projected_nodes_by_access_owned(
                &self,
                _: LabelId,
                _: &NodeProjectionAccess,
                _: &BTreeSet<String>,
                _: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_property_owned(
                &self,
                _: LabelId,
                _: &str,
                _: &[Value],
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_composite_property_owned(
                &self,
                _: LabelId,
                _: &[(String, Value)],
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_composite_range_owned(
                &self,
                _: LabelId,
                _: &CompositeRangeSeek,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_property_range_owned(
                &self,
                _: LabelId,
                _: &str,
                _: Option<&(Value, bool)>,
                _: Option<&(Value, bool)>,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_full_text_property_owned(
                &self,
                _: LabelId,
                _: &str,
                _: &str,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn projected_graph_definition(&self, _: &str) -> Option<ProjectedGraphDefinition> {
                unreachable!()
            }
            fn visit_source_scan_candidates(
                &self,
                _: &ScanPredicate,
                _: SourceScanReadLimits,
                _: Option<&hawdb_core::RuntimeTaskContext>,
                _: &mut dyn FnMut(SourceScanCandidateRow) -> Result<ScanControl>,
            ) -> Result<SourceScanCandidateVisit> {
                unreachable!()
            }
            fn visit_adjacent_relationships_owned(
                &self,
                _: NodeId,
                _: Option<RelTypeId>,
                _: AdjacencyDirection,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_adjacent_relationships_with_filter_owned(
                &self,
                _: NodeId,
                _: Option<RelTypeId>,
                _: AdjacencyDirection,
                _: &PropertyFilter,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<(ScanControl, Option<ScanPruningReport>)> {
                unreachable!()
            }
            fn visit_relationships_owned(
                &self,
                _: Option<RelTypeId>,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn scan_relationships_with_filter_pruning<'a>(
                &'a self,
                _: Option<RelTypeId>,
                _: Option<&PropertyFilter>,
            ) -> Result<PrunedRelationshipScan<'a>> {
                unreachable!()
            }
            fn scan_nodes_with_filter_pruning<'a>(
                &'a self,
                _: &Catalog,
                _: Option<LabelId>,
                _: Option<&PropertyFilter>,
            ) -> Result<PrunedNodeScan<'a>> {
                unreachable!()
            }
        }

        let budget = NonZeroUsize::new(256).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let account = ledger.account(
            crate::QueryMemoryClass::ExternalRead,
            "buffered-fallback",
            budget,
        );
        let props = BTreeSet::new();

        // 1. Early stop after row A keeps A alive during bind, drops A after bind,
        //    and releases buffered row B on cleanup.
        let reader_stop = BufferedFallbackReader {
            ledger: &ledger,
            budget_during_first_grow: Cell::new(0),
            budget_after_first_consumer: Cell::new(0),
            second_yielded: Cell::new(false),
        };
        let mut seen_stop = Vec::new();
        let control = reader_stop
            .visit_projected_nodes_with_lease(
                None,
                &props,
                None,
                &mut |bytes| admit_graph_read_lease(&account, None, bytes).map(Some),
                &mut |node| {
                    // Both A (64) and B (96) are live while consuming A.
                    assert_eq!(ledger.snapshot().used_bytes, 160);
                    seen_stop.push(node.id);
                    Ok(ScanControl::Stop)
                },
            )
            .unwrap();
        assert_eq!(control, ScanControl::Stop);
        assert_eq!(seen_stop, vec![NodeId(1)]);
        assert_eq!(reader_stop.budget_during_first_grow.get(), 160);
        assert_eq!(reader_stop.budget_after_first_consumer.get(), 96);
        assert!(!reader_stop.second_yielded.get());
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 2. Full scan consumes both A and B with accurate per-record live budget
        //    at every step and zero residual budget after return.
        let reader_all = BufferedFallbackReader {
            ledger: &ledger,
            budget_during_first_grow: Cell::new(0),
            budget_after_first_consumer: Cell::new(0),
            second_yielded: Cell::new(false),
        };
        let mut seen_all = Vec::new();
        let control = reader_all
            .visit_projected_nodes_with_lease(
                None,
                &props,
                None,
                &mut |bytes| admit_graph_read_lease(&account, None, bytes).map(Some),
                &mut |node| {
                    let expected_live = if node.id == NodeId(1) { 160 } else { 96 };
                    assert_eq!(ledger.snapshot().used_bytes, expected_live);
                    seen_all.push(node.id);
                    Ok(ScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(control, ScanControl::Continue);
        assert_eq!(seen_all, vec![NodeId(1), NodeId(2)]);
        assert!(reader_all.second_yielded.get());
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 3. Returning Ok(None) on the second pre-admission cleanly releases row A.
        let reader_none = BufferedFallbackReader {
            ledger: &ledger,
            budget_during_first_grow: Cell::new(0),
            budget_after_first_consumer: Cell::new(0),
            second_yielded: Cell::new(false),
        };
        let mut calls = 0usize;
        let control = reader_none
            .visit_projected_nodes_with_lease(
                None,
                &props,
                None,
                &mut |bytes| {
                    calls += 1;
                    if calls == 2 {
                        assert_eq!(ledger.snapshot().used_bytes, 40);
                        return Ok(None);
                    }
                    admit_graph_read_lease(&account, None, bytes).map(Some)
                },
                &mut |_| panic!("consumer must not run when second pre-admit stops"),
            )
            .unwrap();
        assert_eq!(control, ScanControl::Stop);
        assert_eq!(calls, 2);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn visit_projected_node_refs_with_lease_fallback_holds_permit_through_consumer() {
        use hawdb_storage_contracts::read_view::{AdmittedProjectedNode, ProjectedNodeRef};
        use std::collections::BTreeMap;

        struct SingleRowFallbackReader;

        impl GraphExecutionRead for SingleRowFallbackReader {
            fn is_out_of_core(&self) -> bool {
                false
            }
            fn node_owned(&self, _: NodeId) -> Result<Option<NodeRecord>> {
                unreachable!()
            }
            fn scan_nodes_borrowed<'a>(
                &'a self,
                _: Option<LabelId>,
            ) -> Box<dyn Iterator<Item = &'a NodeRecord> + 'a> {
                unreachable!()
            }
            fn node_count_for_label(&self, _: Option<LabelId>) -> usize {
                1
            }
            fn relationship_count_for_type(&self, _: Option<RelTypeId>) -> usize {
                0
            }
            fn visit_nodes_owned(
                &self,
                _: Option<LabelId>,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_projected_nodes_with_allocation(
                &self,
                _: Option<LabelId>,
                _: &BTreeSet<String>,
                allocator: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<
                    '_,
                >,
                consumer: &mut dyn FnMut(AdmittedProjectedNode) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                let Some(alloc) = allocator.reserve(48)? else {
                    return Ok(ScanControl::Stop);
                };
                let node = ProjectedNodeRecord {
                    id: NodeId(7),
                    labels: BTreeSet::new(),
                    properties: BTreeMap::new(),
                };
                consumer(AdmittedProjectedNode::new(node, alloc))
            }
            fn visit_projected_nodes_by_access_owned(
                &self,
                _: LabelId,
                _: &NodeProjectionAccess,
                _: &BTreeSet<String>,
                _: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_property_owned(
                &self,
                _: LabelId,
                _: &str,
                _: &[hawdb_core::Value],
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_composite_property_owned(
                &self,
                _: LabelId,
                _: &[(String, hawdb_core::Value)],
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_composite_range_owned(
                &self,
                _: LabelId,
                _: &CompositeRangeSeek,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_property_range_owned(
                &self,
                _: LabelId,
                _: &str,
                _: Option<&(hawdb_core::Value, bool)>,
                _: Option<&(hawdb_core::Value, bool)>,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_full_text_property_owned(
                &self,
                _: LabelId,
                _: &str,
                _: &str,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn projected_graph_definition(&self, _: &str) -> Option<ProjectedGraphDefinition> {
                unreachable!()
            }
            fn visit_source_scan_candidates(
                &self,
                _: &ScanPredicate,
                _: SourceScanReadLimits,
                _: Option<&hawdb_core::RuntimeTaskContext>,
                _: &mut dyn FnMut(SourceScanCandidateRow) -> Result<ScanControl>,
            ) -> Result<SourceScanCandidateVisit> {
                unreachable!()
            }
            fn visit_adjacent_relationships_owned(
                &self,
                _: NodeId,
                _: Option<RelTypeId>,
                _: AdjacencyDirection,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_adjacent_relationships_with_filter_owned(
                &self,
                _: NodeId,
                _: Option<RelTypeId>,
                _: AdjacencyDirection,
                _: &PropertyFilter,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<(ScanControl, Option<ScanPruningReport>)> {
                unreachable!()
            }
            fn visit_relationships_owned(
                &self,
                _: Option<RelTypeId>,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn scan_relationships_with_filter_pruning<'a>(
                &'a self,
                _: Option<RelTypeId>,
                _: Option<&PropertyFilter>,
            ) -> Result<PrunedRelationshipScan<'a>> {
                unreachable!()
            }
            fn scan_nodes_with_filter_pruning<'a>(
                &'a self,
                _: &Catalog,
                _: Option<LabelId>,
                _: Option<&PropertyFilter>,
            ) -> Result<PrunedNodeScan<'a>> {
                unreachable!()
            }
        }

        let budget = NonZeroUsize::new(256).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let account = ledger.account(
            crate::QueryMemoryClass::ExternalRead,
            "projected-node-refs-fallback",
            budget,
        );
        let props = BTreeSet::new();
        let mut seen = Vec::new();
        let control = SingleRowFallbackReader
            .visit_projected_node_refs_with_lease(
                None,
                &props,
                None,
                &mut |bytes| admit_graph_read_lease(&account, None, bytes).map(Some),
                &mut |node| {
                    assert!(matches!(node, ProjectedNodeRef::Owned(_)));
                    assert_eq!(ledger.snapshot().used_bytes, 48);
                    seen.push(node.into_projected(&props).id);
                    Ok(ScanControl::Stop)
                },
            )
            .unwrap();
        assert_eq!(control, ScanControl::Stop);
        assert_eq!(seen, vec![NodeId(7)]);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        let control = SingleRowFallbackReader
            .visit_projected_node_refs_with_lease(
                None,
                &props,
                None,
                &mut |_| Ok(None),
                &mut |_| panic!("consumer must not run when admit returns None"),
            )
            .unwrap();
        assert_eq!(control, ScanControl::Stop);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn admit_retained_scoped_node_lease_charges_retained_account_and_enforces_budget() {
        let budget = NonZeroUsize::new(64).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let retained = ledger.account(crate::QueryMemoryClass::BlockingState, "retained", budget);
        let primary = ledger
            .account(crate::QueryMemoryClass::ExternalRead, "primary", budget)
            .with_retained_state(retained.clone());
        let mem = AdjacencyReadMemory {
            budget_bytes: 64,
            account: Some(&primary),
        };
        let lease = mem.admit_retained_scoped_node_lease(24, 8, None).unwrap();
        assert_eq!(primary.used_bytes(), 0);
        assert_eq!(retained.used_bytes(), 24);
        assert_eq!(ledger.snapshot().used_bytes, 24);
        assert!(mem.admit_retained_scoped_node_lease(57, 8, None).is_err());
        drop(lease);
        assert_eq!(retained.used_bytes(), 0);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // Without an attached retained account, charges the primary account directly.
        let unretained = ledger.account(crate::QueryMemoryClass::ExternalRead, "direct", budget);
        let direct_mem = AdjacencyReadMemory {
            budget_bytes: 64,
            account: Some(&unretained),
        };
        let direct = direct_mem
            .admit_retained_scoped_node_lease(16, 0, None)
            .unwrap();
        assert_eq!(unretained.used_bytes(), 16);
        drop(direct);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn default_with_lease_fallback_preserves_retained_state_and_rejects_query_retain() {
        use hawdb_storage_contracts::read_view::{AdmittedRelationshipRecord, GraphReadAllocation};

        let budget = NonZeroUsize::new(1024).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let retained = ledger.account(crate::QueryMemoryClass::BlockingState, "retained", budget);
        let primary = ledger
            .account(crate::QueryMemoryClass::ExternalRead, "primary", budget)
            .with_retained_state(retained.clone());
        let mem = AdjacencyReadMemory {
            budget_bytes: 1024,
            account: Some(&primary),
        };

        // ScopedNodeLease for Query(_) must fail closed on retain_state().
        let mut lease = mem.admit_scoped_node_lease(16, 0, None).unwrap();
        assert!(lease.retain_state().is_err());
        drop(lease);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        struct RetainingFallbackReader;
        impl GraphExecutionRead for RetainingFallbackReader {
            fn is_out_of_core(&self) -> bool {
                false
            }
            fn node_owned(&self, _: NodeId) -> Result<Option<NodeRecord>> {
                unreachable!()
            }
            fn scan_nodes_borrowed<'a>(
                &'a self,
                _: Option<LabelId>,
            ) -> Box<dyn Iterator<Item = &'a NodeRecord> + 'a> {
                unreachable!()
            }
            fn node_count_for_label(&self, _: Option<LabelId>) -> usize {
                0
            }
            fn relationship_count_for_type(&self, _: Option<RelTypeId>) -> usize {
                1
            }
            fn visit_nodes_owned(
                &self,
                _: Option<LabelId>,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_projected_nodes_by_access_owned(
                &self,
                _: LabelId,
                _: &NodeProjectionAccess,
                _: &BTreeSet<String>,
                _: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_property_owned(
                &self,
                _: LabelId,
                _: &str,
                _: &[hawdb_core::Value],
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_composite_property_owned(
                &self,
                _: LabelId,
                _: &[(String, hawdb_core::Value)],
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_composite_range_owned(
                &self,
                _: LabelId,
                _: &CompositeRangeSeek,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_property_range_owned(
                &self,
                _: LabelId,
                _: &str,
                _: Option<&(hawdb_core::Value, bool)>,
                _: Option<&(hawdb_core::Value, bool)>,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_full_text_property_owned(
                &self,
                _: LabelId,
                _: &str,
                _: &str,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn projected_graph_definition(&self, _: &str) -> Option<ProjectedGraphDefinition> {
                unreachable!()
            }
            fn visit_source_scan_candidates(
                &self,
                _: &ScanPredicate,
                _: SourceScanReadLimits,
                _: Option<&hawdb_core::RuntimeTaskContext>,
                _: &mut dyn FnMut(SourceScanCandidateRow) -> Result<ScanControl>,
            ) -> Result<SourceScanCandidateVisit> {
                unreachable!()
            }
            fn visit_relationships_owned(
                &self,
                _: Option<RelTypeId>,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_adjacent_relationships_owned(
                &self,
                _: NodeId,
                _: Option<RelTypeId>,
                _: AdjacencyDirection,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_adjacent_relationships_with_filter_owned(
                &self,
                _: NodeId,
                _: Option<RelTypeId>,
                _: AdjacencyDirection,
                _: &PropertyFilter,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<(ScanControl, Option<ScanPruningReport>)> {
                unreachable!()
            }
            fn scan_relationships_with_filter_pruning<'a>(
                &'a self,
                _: Option<RelTypeId>,
                _: Option<&PropertyFilter>,
            ) -> Result<PrunedRelationshipScan<'a>> {
                unreachable!()
            }
            fn scan_nodes_with_filter_pruning<'a>(
                &'a self,
                _: &Catalog,
                _: Option<LabelId>,
                _: Option<&PropertyFilter>,
            ) -> Result<PrunedNodeScan<'a>> {
                unreachable!()
            }
            fn visit_ordered_adjacent_relationships_with_allocation(
                &self,
                _: NodeId,
                _: Option<RelTypeId>,
                _: AdjacencyDirection,
                _: AdjacencyReadMemory<'_>,
                admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
                consumer: &mut dyn FnMut(AdmittedRelationshipRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                let mut key_alloc = admit.reserve(0)?.expect("key allocation");
                key_alloc.retain_state()?;
                key_alloc.grow(48)?;
                let row_alloc = admit.reserve(32)?.expect("row allocation");
                let record = RelRecord {
                    id: hawdb_storage_contracts::RelId(1),
                    source: NodeId(1),
                    target: NodeId(2),
                    rel_type: RelTypeId(1),
                    properties: std::collections::BTreeMap::new(),
                };
                consumer(AdmittedRelationshipRecord::new(record, row_alloc))
            }
        }

        let reader = RetainingFallbackReader;
        let mut admit_unused =
            |_: usize| -> Result<Option<ScopedNodeLease>> { panic!("must use admit_node") };
        let mut admit_retained_unused =
            |_: usize| -> Result<Option<ScopedNodeLease>> { panic!("must use admit_node") };
        let mut retained_seen = 0usize;
        reader
            .visit_ordered_adjacent_relationships_with_lease(
                (NodeId(1), None, AdjacencyDirection::Outgoing),
                mem,
                None,
                &mut admit_unused,
                &mut |_| {
                    retained_seen = retained.used_bytes();
                    assert_eq!(primary.used_bytes(), 32);
                    Ok(ScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(retained_seen, 48);
        assert!(retained.peak_bytes() >= 48);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        let filter = PropertyFilter::IdEq {
            value: hawdb_core::Value::Int(1),
        };
        let mut filtered_retained_seen = 0usize;
        reader
            .visit_filtered_ordered_relationships_with_lease(
                FilteredOrderedRelationshipRead {
                    adjacency: (NodeId(1), None, AdjacencyDirection::Outgoing),
                    filter: &filter,
                    required_properties: None,
                    memory: mem,
                },
                None,
                &mut admit_unused,
                &mut admit_retained_unused,
                &mut |_| {
                    filtered_retained_seen = retained.used_bytes();
                    assert_eq!(primary.used_bytes(), 32);
                    Ok(ScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(filtered_retained_seen, 48);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn admit_scoped_node_lease_and_default_fallback_hold_charge_through_consumer() {
        use hawdb_storage_contracts::read_view::{
            AdmittedNodeRead, AdmittedNodeRecord, GraphReadAllocation,
        };
        use std::collections::BTreeMap;

        let budget = NonZeroUsize::new(64).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let account = ledger.account(crate::QueryMemoryClass::ExternalRead, "scoped-node", budget);

        // With query account: reserves on ledger, supports grow, refunds on drop.
        let mem = AdjacencyReadMemory {
            budget_bytes: 64,
            account: Some(&account),
        };
        let mut lease = mem.admit_scoped_node_lease(24, 8, None).unwrap();
        assert_eq!(lease.bytes(), 24);
        assert_eq!(ledger.snapshot().used_bytes, 24);
        lease.grow(16).unwrap();
        assert_eq!(lease.bytes(), 40);
        assert_eq!(ledger.snapshot().used_bytes, 40);
        assert!(lease.grow(30).is_err());
        drop(lease);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // Standalone (no query account): tracks local budget & limit on grow.
        let standalone = AdjacencyReadMemory {
            budget_bytes: 64,
            account: None,
        };
        let mut local = standalone.admit_scoped_node_lease(40, 8, None).unwrap();
        assert_eq!(local.bytes(), 40);
        local.grow(16).unwrap();
        assert_eq!(local.bytes(), 56);
        assert!(local.grow(1).is_err());
        assert!(standalone.admit_scoped_node_lease(57, 8, None).is_err());

        // Fallback reader charging 48 bytes against a 64-byte ledger budget.
        struct FallbackNodeReader(Option<NodeId>);
        impl GraphExecutionRead for FallbackNodeReader {
            fn is_out_of_core(&self) -> bool {
                false
            }
            fn node_owned(&self, _: NodeId) -> Result<Option<NodeRecord>> {
                unreachable!()
            }
            fn scan_nodes_borrowed<'a>(
                &'a self,
                _: Option<LabelId>,
            ) -> Box<dyn Iterator<Item = &'a NodeRecord> + 'a> {
                unreachable!()
            }
            fn node_count_for_label(&self, _: Option<LabelId>) -> usize {
                1
            }
            fn relationship_count_for_type(&self, _: Option<RelTypeId>) -> usize {
                0
            }
            fn visit_nodes_owned(
                &self,
                _: Option<LabelId>,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_projected_nodes_by_access_owned(
                &self,
                _: LabelId,
                _: &NodeProjectionAccess,
                _: &BTreeSet<String>,
                _: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_property_owned(
                &self,
                _: LabelId,
                _: &str,
                _: &[hawdb_core::Value],
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_composite_property_owned(
                &self,
                _: LabelId,
                _: &[(String, hawdb_core::Value)],
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_composite_range_owned(
                &self,
                _: LabelId,
                _: &CompositeRangeSeek,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_property_range_owned(
                &self,
                _: LabelId,
                _: &str,
                _: Option<&(hawdb_core::Value, bool)>,
                _: Option<&(hawdb_core::Value, bool)>,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_nodes_by_full_text_property_owned(
                &self,
                _: LabelId,
                _: &str,
                _: &str,
                _: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn projected_graph_definition(&self, _: &str) -> Option<ProjectedGraphDefinition> {
                unreachable!()
            }
            fn visit_source_scan_candidates(
                &self,
                _: &ScanPredicate,
                _: SourceScanReadLimits,
                _: Option<&hawdb_core::RuntimeTaskContext>,
                _: &mut dyn FnMut(SourceScanCandidateRow) -> Result<ScanControl>,
            ) -> Result<SourceScanCandidateVisit> {
                unreachable!()
            }
            fn visit_adjacent_relationships_owned(
                &self,
                _: NodeId,
                _: Option<RelTypeId>,
                _: AdjacencyDirection,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn visit_adjacent_relationships_with_filter_owned(
                &self,
                _: NodeId,
                _: Option<RelTypeId>,
                _: AdjacencyDirection,
                _: &PropertyFilter,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<(ScanControl, Option<ScanPruningReport>)> {
                unreachable!()
            }
            fn visit_relationships_owned(
                &self,
                _: Option<RelTypeId>,
                _: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
            ) -> Result<ScanControl> {
                unreachable!()
            }
            fn scan_relationships_with_filter_pruning<'a>(
                &'a self,
                _: Option<RelTypeId>,
                _: Option<&PropertyFilter>,
            ) -> Result<PrunedRelationshipScan<'a>> {
                unreachable!()
            }
            fn scan_nodes_with_filter_pruning<'a>(
                &'a self,
                _: &Catalog,
                _: Option<LabelId>,
                _: Option<&PropertyFilter>,
            ) -> Result<PrunedNodeScan<'a>> {
                unreachable!()
            }
            fn node_with_allocation(
                &self,
                id: NodeId,
                _label_ids: Option<&[LabelId]>,
                admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
            ) -> Result<AdmittedNodeRead> {
                if self.0 != Some(id) {
                    return Ok(AdmittedNodeRead::Missing);
                }
                let Some(allocation) = admit.reserve(48)? else {
                    return Ok(AdmittedNodeRead::Stopped);
                };
                Ok(AdmittedNodeRead::Node(AdmittedNodeRecord::new(
                    NodeRecord {
                        id,
                        labels: BTreeSet::new(),
                        properties: BTreeMap::new(),
                    },
                    allocation,
                )))
            }
        }

        let reader = FallbackNodeReader(Some(NodeId(7)));
        let consume_node =
            |consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>| match reader
                .node_with_lease(NodeId(7), None, None, &mut |bytes| {
                    mem.admit_scoped_node_lease(bytes, 0, None).map(Some)
                })? {
                ScopedNodeRead::Node(node, _lease) => consumer(node),
                ScopedNodeRead::Missing => Ok(ScanControl::Continue),
                ScopedNodeRead::Stopped => Ok(ScanControl::Stop),
            };

        // 1. Success: 48 bytes stay charged inside consumer (32-byte nested allocation
        // fails closed against the 64-byte budget) and release to 0 on return.
        let control = consume_node(&mut |node| {
            assert_eq!(node.id, NodeId(7));
            assert_eq!(ledger.snapshot().used_bytes, 48);
            assert!(account.reserve(32).is_err());
            let nested = account.reserve(16).unwrap();
            assert_eq!(ledger.snapshot().used_bytes, 64);
            drop(nested);
            assert_eq!(ledger.snapshot().used_bytes, 48);
            Ok(ScanControl::Continue)
        })
        .unwrap();
        assert_eq!(control, ScanControl::Continue);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 2. Early stop: 48 bytes stay charged inside consumer and release to 0 on Stop.
        let control = consume_node(&mut |node| {
            assert_eq!(node.id, NodeId(7));
            assert_eq!(ledger.snapshot().used_bytes, 48);
            assert!(account.reserve(32).is_err());
            Ok(ScanControl::Stop)
        })
        .unwrap();
        assert_eq!(control, ScanControl::Stop);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 3. Consumer error: 48 bytes stay charged inside consumer and release to 0 on Err.
        let err = consume_node(&mut |node| {
            assert_eq!(node.id, NodeId(7));
            assert_eq!(ledger.snapshot().used_bytes, 48);
            assert!(account.reserve(32).is_err());
            Err(hawdb_core::HawDBError::Execution("consumer failed".into()))
        });
        assert!(err.is_err());
        assert_eq!(ledger.snapshot().used_bytes, 0);

        let missing = reader
            .node_with_lease(NodeId(9), None, None, &mut |bytes| {
                mem.admit_scoped_node_lease(bytes, 0, None).map(Some)
            })
            .unwrap();
        assert!(matches!(missing, ScopedNodeRead::Missing));
        assert_eq!(ledger.snapshot().used_bytes, 0);

        let stopped = reader
            .node_with_lease(NodeId(7), None, None, &mut |_| Ok(None))
            .unwrap();
        assert!(matches!(stopped, ScopedNodeRead::Stopped));
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}
