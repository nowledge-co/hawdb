// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Bounded read-only branch delta diffing (`system.branch_changes`).
//!
//! Compares a pinned branch head snapshot against its fork baseline sealed root
//! across nodes, relationships, and relational rows without modifying either
//! snapshot or emitting values in the returned metadata rows.

use crate::relational::{RelationalKey, RelationalTableSchema, RelationalValue};
use crate::schema::Catalog;
use crate::store::GraphStore;
use hawdb_core::error::{HawDBError, Result};
use hawdb_core::ids::{NodeId, RelId};
use hawdb_core::value::Value;
use hawdb_core::{RuntimeTaskContext, Uuid};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

/// Default memory ceiling for working maps held while computing a branch diff.
pub const DEFAULT_BRANCH_CHANGES_MAX_WORKING_MEMORY_BYTES: usize = 64 * 1024 * 1024;

/// Internal table owned by the engine's migration registry; excluded from user
/// relational diffs.
const ENGINE_SYSTEM_SCHEMA_REGISTRY_TABLE: &str = "hawdb_schema_migrations";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum BranchChangeDomainKind {
    Node,
    Relationship,
    RelationalRow,
}

impl BranchChangeDomainKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Relationship => "relationship",
            Self::RelationalRow => "relational_row",
        }
    }

    const fn sort_rank(self) -> u8 {
        match self {
            Self::Node => 0,
            Self::Relationship => 1,
            Self::RelationalRow => 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum BranchChangeKind {
    Created,
    Updated,
    Deleted,
}

impl BranchChangeKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Updated => "updated",
            Self::Deleted => "deleted",
        }
    }

    const fn sort_rank(self) -> u8 {
        match self {
            // When a moved-endpoint relationship emits Deleted + Created under
            // the same logical key, emit Deleted before Created.
            Self::Deleted => 0,
            Self::Created => 1,
            Self::Updated => 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchChangeRow {
    pub branch_id: Uuid,
    pub branch_name: String,
    pub parent_branch_id: Option<Uuid>,
    pub source_revision: Option<u64>,
    pub head_revision: u64,
    pub domain_kind: BranchChangeDomainKind,
    pub schema_name: String,
    pub logical_key: String,
    pub change_kind: BranchChangeKind,
    pub changed_fields: Option<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BranchChangesLimits {
    pub max_working_memory_bytes: usize,
}

impl Default for BranchChangesLimits {
    fn default() -> Self {
        Self {
            max_working_memory_bytes: DEFAULT_BRANCH_CHANGES_MAX_WORKING_MEMORY_BYTES,
        }
    }
}

pub(crate) struct BranchChangeHeader {
    pub branch_id: Uuid,
    pub branch_name: String,
    pub parent_branch_id: Option<Uuid>,
    pub source_revision: Option<u64>,
    pub head_revision: u64,
}

struct DiffMemoryBudget {
    working_used: usize,
    output_used: usize,
    limit: usize,
}

impl DiffMemoryBudget {
    fn new(limit: usize) -> Self {
        Self {
            working_used: 0,
            output_used: 0,
            limit,
        }
    }

    fn remaining(&self) -> usize {
        self.limit
            .saturating_sub(self.working_used.saturating_add(self.output_used))
    }

    fn charge(&mut self, bytes: usize) -> Result<()> {
        let next_working = self.working_used.checked_add(bytes).ok_or_else(|| {
            HawDBError::Execution(
                "system.branch_changes working memory accounting overflowed".to_string(),
            )
        })?;
        let total = next_working.checked_add(self.output_used).ok_or_else(|| {
            HawDBError::Execution(
                "system.branch_changes working memory accounting overflowed".to_string(),
            )
        })?;
        if total > self.limit {
            return Err(HawDBError::Execution(format!(
                "system.branch_changes working memory exceeded limit ({total} > {} bytes)",
                self.limit
            )));
        }
        self.working_used = next_working;
        Ok(())
    }

    fn release_working(&mut self, bytes: usize) {
        self.working_used = self.working_used.saturating_sub(bytes);
    }

    fn charge_output(&mut self, row: &BranchChangeRow) -> Result<()> {
        let bytes = estimate_change_row_bytes(row);
        let next_output = self.output_used.checked_add(bytes).ok_or_else(|| {
            HawDBError::Execution(
                "system.branch_changes output memory accounting overflowed".to_string(),
            )
        })?;
        let total = self.working_used.checked_add(next_output).ok_or_else(|| {
            HawDBError::Execution(
                "system.branch_changes output memory accounting overflowed".to_string(),
            )
        })?;
        if total > self.limit {
            return Err(HawDBError::Execution(format!(
                "system.branch_changes working memory exceeded limit ({total} > {} bytes)",
                self.limit
            )));
        }
        self.output_used = next_output;
        Ok(())
    }
}

fn push_row(
    out: &mut Vec<BranchChangeRow>,
    budget: &mut DiffMemoryBudget,
    row: BranchChangeRow,
) -> Result<()> {
    budget.charge_output(&row)?;
    out.push(row);
    Ok(())
}

fn estimate_change_row_bytes(row: &BranchChangeRow) -> usize {
    let fields_bytes = row.changed_fields.as_ref().map_or(0, |fields| {
        fields.iter().fold(0usize, |acc, field| {
            acc.saturating_add(std::mem::size_of::<String>())
                .saturating_add(field.len())
        })
    });
    std::mem::size_of::<BranchChangeRow>()
        .saturating_add(row.branch_name.len())
        .saturating_add(row.schema_name.len())
        .saturating_add(row.logical_key.len())
        .saturating_add(fields_bytes)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum LogicalDiffKey {
    User { type_tag: u8, value: String },
    Physical(u64),
}

impl LogicalDiffKey {
    fn from_value(value: &Value) -> Option<Self> {
        let (type_tag, encoded) = match value {
            Value::Null => return None,
            Value::String(s) => (1, s.clone()),
            Value::Int(i) => (2, i.to_string()),
            Value::Uuid(u) => (3, u.to_string()),
            Value::Bool(b) => (4, b.to_string()),
            other => (5, format!("{other:?}")),
        };
        Some(Self::User {
            type_tag,
            value: encoded,
        })
    }

    fn display(&self, fallback_prefix: &str) -> String {
        match self {
            Self::User { value, .. } => value.clone(),
            Self::Physical(id) => format!("{fallback_prefix}{id}"),
        }
    }
}

fn checkpoint(task: Option<&RuntimeTaskContext>) -> Result<()> {
    if let Some(task) = task {
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
    }
    Ok(())
}

struct DiffInputs<'a> {
    header: &'a BranchChangeHeader,
    base_catalog: &'a Catalog,
    base: &'a GraphStore,
    head_catalog: &'a Catalog,
    head: &'a GraphStore,
}

/// Computes deterministic net deltas between `base` (fork baseline sealed root)
/// and `head` (pinned branch head) across nodes, relationships, and user
/// relational tables.
pub(crate) fn diff_stores(
    header: &BranchChangeHeader,
    base_catalog: &Catalog,
    base: &GraphStore,
    head_catalog: &Catalog,
    head: &GraphStore,
    limits: BranchChangesLimits,
    task: Option<&RuntimeTaskContext>,
) -> Result<Vec<BranchChangeRow>> {
    let mut budget = DiffMemoryBudget::new(limits.max_working_memory_bytes);
    let mut rows = Vec::new();
    let inputs = DiffInputs {
        header,
        base_catalog,
        base,
        head_catalog,
        head,
    };

    let endpoint_maps = diff_nodes(&inputs, &mut budget, task, &mut rows)?;

    diff_relationships(&inputs, &endpoint_maps, &mut budget, task, &mut rows)?;
    let endpoint_maps_bytes = endpoint_maps.charged_bytes;
    drop(endpoint_maps);
    budget.release_working(endpoint_maps_bytes);

    diff_relational_rows(header, base, head, &mut budget, task, &mut rows)?;

    rows.sort_by(|left, right| {
        left.domain_kind
            .sort_rank()
            .cmp(&right.domain_kind.sort_rank())
            .then_with(|| left.schema_name.cmp(&right.schema_name))
            .then_with(|| left.logical_key.cmp(&right.logical_key))
            .then_with(|| {
                left.change_kind
                    .sort_rank()
                    .cmp(&right.change_kind.sort_rank())
            })
    });

    Ok(rows)
}

struct RawNode {
    physical_id: NodeId,
    schema_name: String,
    id_key: Option<LogicalDiffKey>,
    properties: BTreeMap<String, Value>,
    charged_bytes: usize,
}

struct RawRel {
    physical_id: RelId,
    schema_name: String,
    id_key: Option<LogicalDiffKey>,
    source: NodeId,
    target: NodeId,
    properties: BTreeMap<String, Value>,
    charged_bytes: usize,
}

fn collect_nodes(
    catalog: &Catalog,
    store: &GraphStore,
    budget: &mut DiffMemoryBudget,
    task: Option<&RuntimeTaskContext>,
) -> Result<(Vec<RawNode>, usize)> {
    store.ensure_graph_data_available()?;
    let mut nodes = Vec::new();
    let mut total_bytes = 0usize;
    for record in store.node_records_owned() {
        checkpoint(task)?;
        let record = record?;
        let mut label_names = Vec::with_capacity(record.labels.len());
        for label_id in &record.labels {
            let name = catalog.label_name(*label_id).ok_or_else(|| {
                HawDBError::StorageIntegrity(format!(
                    "system.branch_changes: node {} references unknown label {label_id:?}",
                    record.id.0
                ))
            })?;
            label_names.push(name);
        }
        label_names.sort_unstable();
        let schema_name = label_names.join(",");
        let id_key = record
            .properties
            .get("id")
            .and_then(LogicalDiffKey::from_value);
        let id_bytes = match &id_key {
            Some(LogicalDiffKey::User { value, .. }) => value.len(),
            _ => 0,
        };
        let charged_bytes = std::mem::size_of::<RawNode>()
            .saturating_add(schema_name.len())
            .saturating_add(id_bytes)
            .saturating_add(estimate_props_bytes(&record.properties));
        budget.charge(charged_bytes)?;
        total_bytes = total_bytes.saturating_add(charged_bytes);
        nodes.push(RawNode {
            physical_id: record.id,
            schema_name,
            id_key,
            properties: record.properties,
            charged_bytes,
        });
    }
    Ok((nodes, total_bytes))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct EndpointId(u32);

/// Canonical relationship endpoint identity preserving both the node's sorted
/// label set (`schema_name`) and logical/physical node key without copying
/// endpoint strings per edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum EndpointRef {
    Interned(EndpointId),
    Missing(NodeId),
}

/// Conservative per-entry accounting for `BTreeMap<NodeId, EndpointId>`
/// including key, value, and B-tree node metadata overhead.
const ENDPOINT_MAP_ENTRY_BYTES: usize =
    std::mem::size_of::<NodeId>() + std::mem::size_of::<EndpointId>() + 32;

struct EndpointMaps {
    base_phys: BTreeMap<NodeId, EndpointId>,
    head_phys: BTreeMap<NodeId, EndpointId>,
    charged_bytes: usize,
}

impl EndpointMaps {
    fn base_endpoint(&self, id: NodeId) -> EndpointRef {
        self.base_phys
            .get(&id)
            .copied()
            .map_or(EndpointRef::Missing(id), EndpointRef::Interned)
    }

    fn head_endpoint(&self, id: NodeId) -> EndpointRef {
        self.head_phys
            .get(&id)
            .copied()
            .map_or(EndpointRef::Missing(id), EndpointRef::Interned)
    }
}

type NodeDiffMap = BTreeMap<(String, LogicalDiffKey), (NodeId, BTreeMap<String, Value>)>;

fn assign_node_keys(
    base_nodes: Vec<RawNode>,
    head_nodes: Vec<RawNode>,
    budget: &mut DiffMemoryBudget,
) -> Result<(NodeDiffMap, NodeDiffMap, EndpointMaps)> {
    let mut base_counts: BTreeMap<(&str, &LogicalDiffKey), usize> = BTreeMap::new();
    for node in &base_nodes {
        if let Some(key) = &node.id_key {
            *base_counts.entry((&node.schema_name, key)).or_default() += 1;
        }
    }
    let mut head_counts: BTreeMap<(&str, &LogicalDiffKey), usize> = BTreeMap::new();
    for node in &head_nodes {
        if let Some(key) = &node.id_key {
            *head_counts.entry((&node.schema_name, key)).or_default() += 1;
        }
    }

    let is_unique = |schema: &str, key: &LogicalDiffKey| {
        base_counts.get(&(schema, key)).copied().unwrap_or(0) <= 1
            && head_counts.get(&(schema, key)).copied().unwrap_or(0) <= 1
    };

    let base_unique: Vec<bool> = base_nodes
        .iter()
        .map(|node| {
            node.id_key
                .as_ref()
                .is_some_and(|key| is_unique(&node.schema_name, key))
        })
        .collect();
    let head_unique: Vec<bool> = head_nodes
        .iter()
        .map(|node| {
            node.id_key
                .as_ref()
                .is_some_and(|key| is_unique(&node.schema_name, key))
        })
        .collect();
    drop(base_counts);
    drop(head_counts);

    let endpoint_entries = base_nodes.len().saturating_add(head_nodes.len());
    let charged_bytes = endpoint_entries
        .checked_mul(ENDPOINT_MAP_ENTRY_BYTES)
        .ok_or_else(|| {
            HawDBError::Execution(
                "system.branch_changes endpoint map accounting overflowed".to_string(),
            )
        })?;
    budget.charge(charged_bytes)?;

    let mut base_map = BTreeMap::new();
    for (node, unique) in base_nodes.into_iter().zip(base_unique) {
        let _ = node.charged_bytes;
        let logical_key = match node.id_key {
            Some(key) if unique => key,
            _ => LogicalDiffKey::Physical(node.physical_id.0),
        };
        base_map.insert(
            (node.schema_name, logical_key),
            (node.physical_id, node.properties),
        );
    }

    let mut head_map = BTreeMap::new();
    for (node, unique) in head_nodes.into_iter().zip(head_unique) {
        let _ = node.charged_bytes;
        let logical_key = match node.id_key {
            Some(key) if unique => key,
            _ => LogicalDiffKey::Physical(node.physical_id.0),
        };
        head_map.insert(
            (node.schema_name, logical_key),
            (node.physical_id, node.properties),
        );
    }

    // Intern `(schema_name, logical_key)` across both snapshots by borrowing
    // directly from `base_map`/`head_map` so endpoint lookups preserve label
    // identity with zero string retention or per-edge copies.
    let mut base_phys = BTreeMap::new();
    let mut head_phys = BTreeMap::new();
    {
        fn intern_endpoint<'a>(
            interner: &mut BTreeMap<(&'a str, &'a LogicalDiffKey), EndpointId>,
            next_id: &mut u32,
            schema: &'a str,
            key: &'a LogicalDiffKey,
        ) -> Result<EndpointId> {
            if let Some(&id) = interner.get(&(schema, key)) {
                return Ok(id);
            }
            let id = EndpointId(*next_id);
            *next_id = next_id.checked_add(1).ok_or_else(|| {
                HawDBError::Execution(
                    "system.branch_changes endpoint interner capacity exceeded".to_string(),
                )
            })?;
            interner.insert((schema, key), id);
            Ok(id)
        }
        let mut interner: BTreeMap<(&str, &LogicalDiffKey), EndpointId> = BTreeMap::new();
        let mut next_id = 0u32;
        for ((schema_name, logical_key), (physical_id, _)) in &base_map {
            let endpoint_id =
                intern_endpoint(&mut interner, &mut next_id, schema_name, logical_key)?;
            base_phys.insert(*physical_id, endpoint_id);
        }
        for ((schema_name, logical_key), (physical_id, _)) in &head_map {
            let endpoint_id =
                intern_endpoint(&mut interner, &mut next_id, schema_name, logical_key)?;
            head_phys.insert(*physical_id, endpoint_id);
        }
    }

    Ok((
        base_map,
        head_map,
        EndpointMaps {
            base_phys,
            head_phys,
            charged_bytes,
        },
    ))
}

fn diff_nodes(
    inputs: &DiffInputs<'_>,
    budget: &mut DiffMemoryBudget,
    task: Option<&RuntimeTaskContext>,
    out: &mut Vec<BranchChangeRow>,
) -> Result<EndpointMaps> {
    let (base_nodes, base_bytes) = collect_nodes(inputs.base_catalog, inputs.base, budget, task)?;
    let (head_nodes, head_bytes) = collect_nodes(inputs.head_catalog, inputs.head, budget, task)?;
    let (base_map, mut head_map, endpoint_maps) = assign_node_keys(base_nodes, head_nodes, budget)?;

    for ((schema_name, logical_key), (_base_phys_id, base_props)) in base_map {
        checkpoint(task)?;
        match head_map.remove(&(schema_name.clone(), logical_key.clone())) {
            None => {
                push_row(
                    out,
                    budget,
                    make_row(
                        inputs.header,
                        BranchChangeDomainKind::Node,
                        schema_name,
                        logical_key.display("__node_id:"),
                        BranchChangeKind::Deleted,
                        None,
                    ),
                )?;
            }
            Some((_head_phys_id, head_props)) => {
                let changed = diff_property_maps(&base_props, &head_props);
                if !changed.is_empty() {
                    push_row(
                        out,
                        budget,
                        make_row(
                            inputs.header,
                            BranchChangeDomainKind::Node,
                            schema_name,
                            logical_key.display("__node_id:"),
                            BranchChangeKind::Updated,
                            Some(changed),
                        ),
                    )?;
                }
            }
        }
    }

    for ((schema_name, logical_key), (_head_phys_id, head_props)) in head_map {
        checkpoint(task)?;
        let changed = head_props.keys().cloned().collect::<Vec<_>>();
        push_row(
            out,
            budget,
            make_row(
                inputs.header,
                BranchChangeDomainKind::Node,
                schema_name,
                logical_key.display("__node_id:"),
                BranchChangeKind::Created,
                Some(changed),
            ),
        )?;
    }

    // Release consumed node payloads while keeping `endpoint_maps.charged_bytes`
    // reserved until `diff_relationships` drops `endpoint_maps`.
    budget.release_working(base_bytes.saturating_add(head_bytes));
    Ok(endpoint_maps)
}

fn collect_relationships(
    catalog: &Catalog,
    store: &GraphStore,
    budget: &mut DiffMemoryBudget,
    task: Option<&RuntimeTaskContext>,
) -> Result<(Vec<RawRel>, usize)> {
    store.ensure_graph_data_available()?;
    let mut rels = Vec::new();
    let mut total_bytes = 0usize;
    for record in store.relationship_records_owned() {
        checkpoint(task)?;
        let record = record?;
        let schema_name = catalog
            .rel_type_name(record.rel_type)
            .ok_or_else(|| {
                HawDBError::StorageIntegrity(format!(
                    "system.branch_changes: relationship {} references unknown type {:?}",
                    record.id.0, record.rel_type
                ))
            })?
            .to_string();
        let id_key = record
            .properties
            .get("id")
            .and_then(LogicalDiffKey::from_value);
        let id_bytes = match &id_key {
            Some(LogicalDiffKey::User { value, .. }) => value.len(),
            _ => 0,
        };
        let charged_bytes = std::mem::size_of::<RawRel>()
            .saturating_add(std::mem::size_of::<(EndpointRef, EndpointRef)>())
            .saturating_add(schema_name.len())
            .saturating_add(id_bytes)
            .saturating_add(estimate_props_bytes(&record.properties));
        budget.charge(charged_bytes)?;
        total_bytes = total_bytes.saturating_add(charged_bytes);
        rels.push(RawRel {
            physical_id: record.id,
            schema_name,
            id_key,
            source: record.source,
            target: record.target,
            properties: record.properties,
            charged_bytes,
        });
    }
    Ok((rels, total_bytes))
}

fn diff_relationships(
    inputs: &DiffInputs<'_>,
    endpoint_maps: &EndpointMaps,
    budget: &mut DiffMemoryBudget,
    task: Option<&RuntimeTaskContext>,
    out: &mut Vec<BranchChangeRow>,
) -> Result<()> {
    let (base_rels, base_bytes) =
        collect_relationships(inputs.base_catalog, inputs.base, budget, task)?;
    let (head_rels, head_bytes) =
        collect_relationships(inputs.head_catalog, inputs.head, budget, task)?;

    let mut base_counts: BTreeMap<(&str, &LogicalDiffKey), usize> = BTreeMap::new();
    for rel in &base_rels {
        if let Some(key) = &rel.id_key {
            *base_counts.entry((&rel.schema_name, key)).or_default() += 1;
        }
    }
    let mut head_counts: BTreeMap<(&str, &LogicalDiffKey), usize> = BTreeMap::new();
    for rel in &head_rels {
        if let Some(key) = &rel.id_key {
            *head_counts.entry((&rel.schema_name, key)).or_default() += 1;
        }
    }
    let is_unique = |schema: &str, key: &LogicalDiffKey| {
        base_counts.get(&(schema, key)).copied().unwrap_or(0) <= 1
            && head_counts.get(&(schema, key)).copied().unwrap_or(0) <= 1
    };

    let base_unique: Vec<bool> = base_rels
        .iter()
        .map(|rel| {
            rel.id_key
                .as_ref()
                .is_some_and(|key| is_unique(&rel.schema_name, key))
        })
        .collect();
    let head_unique: Vec<bool> = head_rels
        .iter()
        .map(|rel| {
            rel.id_key
                .as_ref()
                .is_some_and(|key| is_unique(&rel.schema_name, key))
        })
        .collect();
    drop(base_counts);
    drop(head_counts);

    let mut base_map = BTreeMap::new();
    for (rel, unique) in base_rels.into_iter().zip(base_unique) {
        let _ = rel.charged_bytes;
        let logical_key = match rel.id_key {
            Some(key) if unique => key,
            _ => LogicalDiffKey::Physical(rel.physical_id.0),
        };
        let endpoints = (
            endpoint_maps.base_endpoint(rel.source),
            endpoint_maps.base_endpoint(rel.target),
        );
        base_map.insert((rel.schema_name, logical_key), (endpoints, rel.properties));
    }

    let mut head_map = BTreeMap::new();
    for (rel, unique) in head_rels.into_iter().zip(head_unique) {
        let _ = rel.charged_bytes;
        let logical_key = match rel.id_key {
            Some(key) if unique => key,
            _ => LogicalDiffKey::Physical(rel.physical_id.0),
        };
        let endpoints = (
            endpoint_maps.head_endpoint(rel.source),
            endpoint_maps.head_endpoint(rel.target),
        );
        head_map.insert((rel.schema_name, logical_key), (endpoints, rel.properties));
    }

    for ((schema_name, logical_key), (base_endpoints, base_props)) in base_map {
        checkpoint(task)?;
        let display_key = logical_key.display("__rel_id:");
        match head_map.remove(&(schema_name.clone(), logical_key)) {
            None => {
                push_row(
                    out,
                    budget,
                    make_row(
                        inputs.header,
                        BranchChangeDomainKind::Relationship,
                        schema_name,
                        display_key,
                        BranchChangeKind::Deleted,
                        None,
                    ),
                )?;
            }
            Some((head_endpoints, head_props)) if base_endpoints != head_endpoints => {
                // Keep `Updated` endpoint-preserving: represent endpoint moves
                // under the same logical key as Deleted + Created.
                push_row(
                    out,
                    budget,
                    make_row(
                        inputs.header,
                        BranchChangeDomainKind::Relationship,
                        schema_name.clone(),
                        display_key.clone(),
                        BranchChangeKind::Deleted,
                        None,
                    ),
                )?;
                let changed = head_props.keys().cloned().collect::<Vec<_>>();
                push_row(
                    out,
                    budget,
                    make_row(
                        inputs.header,
                        BranchChangeDomainKind::Relationship,
                        schema_name,
                        display_key,
                        BranchChangeKind::Created,
                        Some(changed),
                    ),
                )?;
            }
            Some((_same_endpoints, head_props)) => {
                let changed = diff_property_maps(&base_props, &head_props);
                if !changed.is_empty() {
                    push_row(
                        out,
                        budget,
                        make_row(
                            inputs.header,
                            BranchChangeDomainKind::Relationship,
                            schema_name,
                            display_key,
                            BranchChangeKind::Updated,
                            Some(changed),
                        ),
                    )?;
                }
            }
        }
    }

    for ((schema_name, logical_key), (_endpoints, head_props)) in head_map {
        checkpoint(task)?;
        let changed = head_props.keys().cloned().collect::<Vec<_>>();
        push_row(
            out,
            budget,
            make_row(
                inputs.header,
                BranchChangeDomainKind::Relationship,
                schema_name,
                logical_key.display("__rel_id:"),
                BranchChangeKind::Created,
                Some(changed),
            ),
        )?;
    }

    budget.release_working(base_bytes.saturating_add(head_bytes));
    Ok(())
}

fn is_user_relational_table(schema: &RelationalTableSchema) -> bool {
    schema.search_index().is_none() && schema.name != ENGINE_SYSTEM_SCHEMA_REGISTRY_TABLE
}

type RelationalRowsMap = BTreeMap<RelationalKey, BTreeMap<String, RelationalValue>>;

fn collect_table_rows(
    store: &GraphStore,
    table: &str,
    budget: &mut DiffMemoryBudget,
    task: Option<&RuntimeTaskContext>,
) -> Result<(RelationalRowsMap, usize)> {
    let Some(schema) = store.relational_state().table_schema(table) else {
        return Ok((BTreeMap::new(), 0));
    };
    let mut result = BTreeMap::new();
    let mut total_bytes = 0usize;
    let column_names = schema
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();

    if store.relational_state().canonical_row_metadata_only() {
        let reader = store
            .open_relational_row_snapshot_reader()?
            .ok_or_else(|| {
                HawDBError::StorageIntegrity(format!(
                    "system.branch_changes: out-of-core table {table} has no canonical row reader"
                ))
            })?;
        let requested_fields = (0..schema.columns.len()).collect::<Vec<_>>();
        let default_task = RuntimeTaskContext::default();
        let active_task = task.unwrap_or(&default_task);
        let remaining = budget.remaining().max(1);
        let mut hydration = crate::relational::RelationalHydrationBudget {
            max_rows: 100_000,
            max_compressed_bytes: remaining,
            max_decompressed_bytes: remaining,
            max_memory_bytes: remaining,
            ..Default::default()
        };
        let mut snapshot_limits = crate::relational::RelationalRowPageSnapshotReadLimits::default();
        snapshot_limits.demand.max_rows =
            std::num::NonZeroUsize::new(100_000).expect("non-zero row limit");
        snapshot_limits.demand.max_bytes =
            std::num::NonZeroUsize::new(remaining).expect("remaining >= 1");
        snapshot_limits.demand.max_pages =
            std::num::NonZeroUsize::new((remaining / 4096).max(512)).expect("min 512 pages");
        let mut callback_err = None;
        reader
            .visit_projected_range(
                crate::relational::RelationalRowPageProjectedRange {
                    table,
                    lower: Bound::Unbounded,
                    upper: Bound::Unbounded,
                    requested_fields: &requested_fields,
                },
                snapshot_limits,
                &mut hydration,
                active_task,
                |row| {
                    if let Err(err) = checkpoint(task) {
                        callback_err = Some(err);
                        return false;
                    }
                    let mut cols = BTreeMap::new();
                    let mut row_bytes = row.primary_key.0.iter().fold(0usize, |acc, v| {
                        acc.saturating_add(estimate_relational_value_bytes(v))
                    });
                    for field in row.fields {
                        if let Some(name) = column_names.get(field.ordinal) {
                            row_bytes = row_bytes
                                .saturating_add(name.len())
                                .saturating_add(estimate_relational_value_bytes(&field.value));
                            cols.insert(name.clone(), field.value);
                        }
                    }
                    if let Err(err) = budget.charge(row_bytes) {
                        callback_err = Some(err);
                        return false;
                    }
                    total_bytes = total_bytes.saturating_add(row_bytes);
                    result.insert(row.primary_key, cols);
                    true
                },
            )
            .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
        if let Some(err) = callback_err {
            return Err(err);
        }
    } else {
        for (key, row) in store.relational_state().rows(table) {
            checkpoint(task)?;
            let mut cols = BTreeMap::new();
            let mut row_bytes = key.0.iter().fold(0usize, |acc, v| {
                acc.saturating_add(estimate_relational_value_bytes(v))
            });
            for (name, value) in column_names.iter().zip(row.values().iter()) {
                row_bytes = row_bytes
                    .saturating_add(name.len())
                    .saturating_add(estimate_relational_value_bytes(value));
                cols.insert(name.clone(), value.clone());
            }
            budget.charge(row_bytes)?;
            total_bytes = total_bytes.saturating_add(row_bytes);
            result.insert(key.clone(), cols);
        }
    }

    Ok((result, total_bytes))
}

fn diff_relational_rows(
    header: &BranchChangeHeader,
    base: &GraphStore,
    head: &GraphStore,
    budget: &mut DiffMemoryBudget,
    task: Option<&RuntimeTaskContext>,
    out: &mut Vec<BranchChangeRow>,
) -> Result<()> {
    let mut table_names = BTreeSet::new();
    for schema in base.relational_state().table_schemas() {
        if is_user_relational_table(schema) {
            table_names.insert(schema.name.clone());
        }
    }
    for schema in head.relational_state().table_schemas() {
        if is_user_relational_table(schema) {
            table_names.insert(schema.name.clone());
        }
    }

    for table in table_names {
        checkpoint(task)?;
        let (base_rows, base_bytes) = collect_table_rows(base, &table, budget, task)?;
        let (mut head_rows, head_bytes) = collect_table_rows(head, &table, budget, task)?;

        for (key, base_cols) in base_rows {
            checkpoint(task)?;
            match head_rows.remove(&key) {
                None => {
                    push_row(
                        out,
                        budget,
                        make_row(
                            header,
                            BranchChangeDomainKind::RelationalRow,
                            table.clone(),
                            canonical_relational_key(&key),
                            BranchChangeKind::Deleted,
                            None,
                        ),
                    )?;
                }
                Some(head_cols) => {
                    let changed = diff_relational_col_maps(&base_cols, &head_cols);
                    if !changed.is_empty() {
                        push_row(
                            out,
                            budget,
                            make_row(
                                header,
                                BranchChangeDomainKind::RelationalRow,
                                table.clone(),
                                canonical_relational_key(&key),
                                BranchChangeKind::Updated,
                                Some(changed),
                            ),
                        )?;
                    }
                }
            }
        }

        for (key, head_cols) in head_rows {
            checkpoint(task)?;
            let changed = head_cols.keys().cloned().collect::<Vec<_>>();
            push_row(
                out,
                budget,
                make_row(
                    header,
                    BranchChangeDomainKind::RelationalRow,
                    table.clone(),
                    canonical_relational_key(&key),
                    BranchChangeKind::Created,
                    Some(changed),
                ),
            )?;
        }

        budget.release_working(base_bytes.saturating_add(head_bytes));
    }

    Ok(())
}

fn make_row(
    header: &BranchChangeHeader,
    domain_kind: BranchChangeDomainKind,
    schema_name: String,
    logical_key: String,
    change_kind: BranchChangeKind,
    changed_fields: Option<Vec<String>>,
) -> BranchChangeRow {
    BranchChangeRow {
        branch_id: header.branch_id,
        branch_name: header.branch_name.clone(),
        parent_branch_id: header.parent_branch_id,
        source_revision: header.source_revision,
        head_revision: header.head_revision,
        domain_kind,
        schema_name,
        logical_key,
        change_kind,
        changed_fields,
    }
}

fn diff_property_maps(
    base: &BTreeMap<String, Value>,
    head: &BTreeMap<String, Value>,
) -> Vec<String> {
    let mut changed = Vec::new();
    for (key, base_val) in base {
        match head.get(key) {
            Some(head_val) if values_equal(base_val, head_val) => {}
            _ => changed.push(key.clone()),
        }
    }
    for key in head.keys() {
        if !base.contains_key(key) {
            changed.push(key.clone());
        }
    }
    changed.sort();
    changed
}

fn diff_relational_col_maps(
    base: &BTreeMap<String, RelationalValue>,
    head: &BTreeMap<String, RelationalValue>,
) -> Vec<String> {
    let mut changed = Vec::new();
    for (key, base_val) in base {
        match head.get(key) {
            Some(head_val) if relational_values_equal(base_val, head_val) => {}
            _ => changed.push(key.clone()),
        }
    }
    for key in head.keys() {
        if !base.contains_key(key) {
            changed.push(key.clone());
        }
    }
    changed.sort();
    changed
}

fn values_equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Int(a), Value::Int(b)) => a == b,
        (Value::Float(a), Value::Float(b)) => a.to_bits() == b.to_bits(),
        (Value::Decimal(a), Value::Decimal(b)) => a == b,
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Binary(a), Value::Binary(b)) => a == b,
        (Value::Vector(a), Value::Vector(b)) => a.encoded() == b.encoded(),
        (Value::Uuid(a), Value::Uuid(b)) => a == b,
        (Value::List(a), Value::List(b)) => {
            a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| values_equal(x, y))
        }
        (Value::Map(a), Value::Map(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b.iter())
                    .all(|((ka, va), (kb, vb))| ka == kb && values_equal(va, vb))
        }
        (Value::Date(a), Value::Date(b)) => a == b,
        (Value::LocalTime(a), Value::LocalTime(b)) => a == b,
        (Value::LocalDateTime(a), Value::LocalDateTime(b)) => a == b,
        (Value::DateTime(a), Value::DateTime(b)) => {
            hawdb_core::temporal::datetime_cmp(a, b).is_eq()
        }
        (Value::Duration(a), Value::Duration(b)) => a == b,
        _ => false,
    }
}

fn relational_values_equal(left: &RelationalValue, right: &RelationalValue) -> bool {
    match (left, right) {
        (RelationalValue::DoublePrecision(a), RelationalValue::DoublePrecision(b)) => {
            a.to_bits() == b.to_bits()
        }
        (RelationalValue::Vector(a), RelationalValue::Vector(b)) => a.encoded() == b.encoded(),
        _ => left == right,
    }
}

fn canonical_relational_scalar(value: &RelationalValue) -> String {
    match value {
        RelationalValue::Null => "null".to_string(),
        RelationalValue::Boolean(b) => b.to_string(),
        RelationalValue::BigInt(i) => i.to_string(),
        RelationalValue::DoublePrecision(f) => format!("{:016x}", f.to_bits()),
        RelationalValue::Decimal(d) => d.to_string(),
        RelationalValue::Text(s) => s.clone(),
        RelationalValue::Bytea(b) => {
            let mut hex = String::with_capacity(b.len().saturating_mul(2));
            for byte in b {
                use std::fmt::Write;
                let _ = write!(&mut hex, "{byte:02x}");
            }
            hex
        }
        RelationalValue::Uuid(u) => u.to_string(),
        RelationalValue::Timestamp(ts) => hawdb_core::sql_timestamp::format_timestamp(ts.get())
            .unwrap_or_else(|_| ts.get().to_string()),
        RelationalValue::TimestampTz(ts) => hawdb_core::sql_timestamp::format_timestamptz(ts.get())
            .unwrap_or_else(|_| ts.get().to_string()),
        RelationalValue::Vector(v) => {
            let bytes = v.encoded();
            let mut hex = String::with_capacity(bytes.len().saturating_mul(2));
            for byte in bytes {
                use std::fmt::Write;
                let _ = write!(&mut hex, "{byte:02x}");
            }
            hex
        }
        RelationalValue::Overflow(r) => r.digest.to_string(),
    }
}

fn canonical_relational_key(key: &RelationalKey) -> String {
    if key.0.len() == 1 {
        return canonical_relational_scalar(&key.0[0]);
    }
    let parts = key
        .0
        .iter()
        .map(canonical_relational_scalar)
        .collect::<Vec<_>>();
    serde_json::to_string(&parts).unwrap_or_else(|_| format!("{parts:?}"))
}

fn estimate_props_bytes(props: &BTreeMap<String, Value>) -> usize {
    props.iter().fold(0usize, |acc, (k, v)| {
        acc.saturating_add(k.len())
            .saturating_add(std::mem::size_of::<Value>())
            .saturating_add(estimate_value_bytes(v))
    })
}

fn estimate_value_bytes(value: &Value) -> usize {
    match value {
        Value::String(s) => s.len(),
        Value::Binary(b) => b.len(),
        Value::Vector(v) => v.encoded().len(),
        Value::List(items) => items.iter().fold(0usize, |acc, item| {
            acc.saturating_add(std::mem::size_of::<Value>())
                .saturating_add(estimate_value_bytes(item))
        }),
        Value::Map(map) => estimate_props_bytes(map),
        _ => 0,
    }
}

fn estimate_relational_value_bytes(value: &RelationalValue) -> usize {
    std::mem::size_of::<RelationalValue>().saturating_add(match value {
        RelationalValue::Text(s) => s.len(),
        RelationalValue::Bytea(b) => b.len(),
        RelationalValue::Vector(v) => v.encoded().len(),
        _ => 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diff_memory_budget_separates_working_and_output_charges() {
        let mut budget = DiffMemoryBudget::new(1024);
        budget.charge(700).unwrap();
        assert_eq!(budget.remaining(), 324);
        budget.release_working(700);
        assert_eq!(budget.remaining(), 1024);

        let row = BranchChangeRow {
            branch_id: Uuid::from_bytes([1; 16]),
            branch_name: "child".to_string(),
            parent_branch_id: Some(Uuid::from_bytes([2; 16])),
            source_revision: Some(1),
            head_revision: 2,
            domain_kind: BranchChangeDomainKind::Node,
            schema_name: "Item".to_string(),
            logical_key: "k1".to_string(),
            change_kind: BranchChangeKind::Created,
            changed_fields: Some(vec!["id".to_string()]),
        };
        let row_bytes = estimate_change_row_bytes(&row);
        budget.charge_output(&row).unwrap();
        assert_eq!(budget.remaining(), 1024 - row_bytes);
        // Releasing working memory never drops output charges.
        budget.release_working(512);
        assert_eq!(budget.remaining(), 1024 - row_bytes);
        assert!(budget.charge(1024).is_err());
    }

    #[test]
    fn logical_diff_key_avoids_type_and_physical_fallback_collisions() {
        let int_key = LogicalDiffKey::from_value(&Value::Int(1)).unwrap();
        let str_key = LogicalDiffKey::from_value(&Value::String("1".to_string())).unwrap();
        assert_ne!(int_key, str_key);

        let literal_fallback =
            LogicalDiffKey::from_value(&Value::String("__node_id:1".to_string())).unwrap();
        let physical_fallback = LogicalDiffKey::Physical(1);
        assert_ne!(literal_fallback, physical_fallback);
        assert_eq!(physical_fallback.display("__node_id:"), "__node_id:1");
        assert_eq!(literal_fallback.display("__node_id:"), "__node_id:1");
    }

    fn test_header() -> BranchChangeHeader {
        BranchChangeHeader {
            branch_id: Uuid::from_bytes([1; 16]),
            branch_name: "child".to_string(),
            parent_branch_id: Some(Uuid::from_bytes([2; 16])),
            source_revision: Some(1),
            head_revision: 2,
        }
    }

    fn props(entries: &[(&str, Value)]) -> BTreeMap<String, Value> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn diff_stores_reports_cross_label_relationship_endpoint_move() {
        let mut base_catalog = Catalog::default();
        let mut base = GraphStore::in_memory();
        let b_src = base
            .create_node(
                &mut base_catalog,
                "Src",
                props(&[("id", Value::String("s".into()))]),
            )
            .unwrap();
        let b_person = base
            .create_node(
                &mut base_catalog,
                "Person",
                props(&[("id", Value::String("x".into()))]),
            )
            .unwrap();
        let _b_team = base
            .create_node(
                &mut base_catalog,
                "Team",
                props(&[("id", Value::String("x".into()))]),
            )
            .unwrap();
        base.create_relationship(
            &mut base_catalog,
            b_src,
            b_person,
            "ASSIGNED",
            props(&[
                ("id", Value::String("e1".into())),
                ("role", Value::String("owner".into())),
            ]),
        )
        .unwrap();

        let mut head_catalog = Catalog::default();
        let mut head = GraphStore::in_memory();
        let h_src = head
            .create_node(
                &mut head_catalog,
                "Src",
                props(&[("id", Value::String("s".into()))]),
            )
            .unwrap();
        let _h_person = head
            .create_node(
                &mut head_catalog,
                "Person",
                props(&[("id", Value::String("x".into()))]),
            )
            .unwrap();
        let h_team = head
            .create_node(
                &mut head_catalog,
                "Team",
                props(&[("id", Value::String("x".into()))]),
            )
            .unwrap();
        head.create_relationship(
            &mut head_catalog,
            h_src,
            h_team,
            "ASSIGNED",
            props(&[
                ("id", Value::String("e1".into())),
                ("role", Value::String("owner".into())),
            ]),
        )
        .unwrap();

        let rows = diff_stores(
            &test_header(),
            &base_catalog,
            &base,
            &head_catalog,
            &head,
            BranchChangesLimits::default(),
            None,
        )
        .unwrap();
        assert_eq!(rows.len(), 2, "expected Deleted + Created, got {rows:?}");
        assert_eq!(rows[0].domain_kind, BranchChangeDomainKind::Relationship);
        assert_eq!(rows[0].schema_name, "ASSIGNED");
        assert_eq!(rows[0].logical_key, "e1");
        assert_eq!(rows[0].change_kind, BranchChangeKind::Deleted);
        assert_eq!(rows[0].changed_fields, None);

        assert_eq!(rows[1].domain_kind, BranchChangeDomainKind::Relationship);
        assert_eq!(rows[1].schema_name, "ASSIGNED");
        assert_eq!(rows[1].logical_key, "e1");
        assert_eq!(rows[1].change_kind, BranchChangeKind::Created);
        assert_eq!(
            rows[1].changed_fields,
            Some(vec!["id".to_string(), "role".to_string()])
        );
    }

    #[test]
    fn diff_stores_interns_long_id_hub_under_tight_budget_and_retains_endpoint_map_charge() {
        let long_hub_id = "h".repeat(16 * 1024);
        let spokes = 64usize;

        let build_store = |flip_first_edge: bool| {
            let mut catalog = Catalog::default();
            let mut store = GraphStore::in_memory();
            let hub = store
                .create_node(
                    &mut catalog,
                    "Hub",
                    props(&[("id", Value::String(long_hub_id.clone()))]),
                )
                .unwrap();
            for i in 0..spokes {
                let spoke = store
                    .create_node(
                        &mut catalog,
                        "Spoke",
                        props(&[("id", Value::String(format!("s{i}")))]),
                    )
                    .unwrap();
                let weight = if flip_first_edge && i == 0 { 2 } else { 1 };
                store
                    .create_relationship(
                        &mut catalog,
                        hub,
                        spoke,
                        "LINK",
                        props(&[
                            ("id", Value::String(format!("e{i}"))),
                            ("w", Value::Int(weight)),
                        ]),
                    )
                    .unwrap();
            }
            (catalog, store)
        };

        let (base_catalog, base) = build_store(false);
        let (head_catalog, head) = build_store(true);

        // Un-interned per-edge endpoint cloning would duplicate the 16 KiB hub
        // ID across 128 edges (> 2 MiB). With interning, 128 KiB suffices.
        let rows = diff_stores(
            &test_header(),
            &base_catalog,
            &base,
            &head_catalog,
            &head,
            BranchChangesLimits {
                max_working_memory_bytes: 128 * 1024,
            },
            None,
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].domain_kind, BranchChangeDomainKind::Relationship);
        assert_eq!(rows[0].logical_key, "e0");
        assert_eq!(rows[0].change_kind, BranchChangeKind::Updated);
        assert_eq!(rows[0].changed_fields, Some(vec!["w".to_string()]));

        // Verify that endpoint_maps stays charged during `diff_relationships`:
        // build a graph with many nodes and a few relationships so node_phase
        // fits, rels alone fit, but `endpoint_maps + rels` exceeds the limit.
        let mut b_cat = Catalog::default();
        let mut b_store = GraphStore::in_memory();
        let mut h_cat = Catalog::default();
        let mut h_store = GraphStore::in_memory();
        let node_count = 300usize;
        let mut b_first = None;
        let mut h_first = None;
        for i in 0..node_count {
            let bn = b_store
                .create_node(&mut b_cat, "N", props(&[("id", Value::Int(i as i64))]))
                .unwrap();
            let hn = h_store
                .create_node(&mut h_cat, "N", props(&[("id", Value::Int(i as i64))]))
                .unwrap();
            if i == 0 {
                b_first = Some(bn);
                h_first = Some(hn);
            }
        }
        let b_first = b_first.unwrap();
        let h_first = h_first.unwrap();
        // Add relationships whose payload alone is ~100 KiB.
        let rel_payload = "p".repeat(10 * 1024);
        for i in 0..5 {
            b_store
                .create_relationship(
                    &mut b_cat,
                    b_first,
                    b_first,
                    "R",
                    props(&[
                        ("id", Value::Int(i)),
                        ("blob", Value::String(rel_payload.clone())),
                    ]),
                )
                .unwrap();
            h_store
                .create_relationship(
                    &mut h_cat,
                    h_first,
                    h_first,
                    "R",
                    props(&[
                        ("id", Value::Int(i)),
                        ("blob", Value::String(rel_payload.clone())),
                    ]),
                )
                .unwrap();
        }
        // Measure exact rel-only charge and endpoint-map charge.
        let mut probe = DiffMemoryBudget::new(usize::MAX);
        let (_, b_rel_bytes) = collect_relationships(&b_cat, &b_store, &mut probe, None).unwrap();
        let (_, h_rel_bytes) = collect_relationships(&h_cat, &h_store, &mut probe, None).unwrap();
        let rel_total = b_rel_bytes + h_rel_bytes;
        let endpoint_map_bytes = (node_count * 2) * ENDPOINT_MAP_ENTRY_BYTES;

        // Limit admits node phase (which is smaller than rel_total) AND admits
        // rel_total alone, but rejects `endpoint_map_bytes + rel_total`.
        let tight_limit = rel_total + endpoint_map_bytes / 2;
        let err = diff_stores(
            &test_header(),
            &b_cat,
            &b_store,
            &h_cat,
            &h_store,
            BranchChangesLimits {
                max_working_memory_bytes: tight_limit,
            },
            None,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("working memory exceeded limit"),
            "expected working memory limit refusal when endpoint maps remain charged, got {err:?}"
        );

        // Raising the limit to cover `endpoint_map_bytes + rel_total` succeeds.
        let rows = diff_stores(
            &test_header(),
            &b_cat,
            &b_store,
            &h_cat,
            &h_store,
            BranchChangesLimits {
                max_working_memory_bytes: rel_total + endpoint_map_bytes + 4096,
            },
            None,
        )
        .unwrap();
        assert!(rows.is_empty());
    }
}
