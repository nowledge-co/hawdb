// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Scoped read-plan memory analysis for batch Cypher execution (#2341).
//!
//! Computes conservative, zero-ABI-impact annotations once per batch execution
//! root:
//! - Dead graph-slot liveness at `ProjectExec` so unreferenced `NodeRecord` /
//!   `RelRecord` slots are dropped before downstream blocking operators and
//!   spill files.
//! - Required property sets for `SeqNodeScan`, `IndexNode*`,
//!   `AdjacencyExpandExec`, and `NodeColumnLookupExec`.
//! - Late materialization split points at `TopNExec` and finite `LimitExec`,
//!   deferring `RETURN`-only wide properties until surviving rows are selected.
//! - Guaranteed input ordering for `O(1)`-memory streaming `DistinctExec` and
//!   `AggregateExec`.

use crate::memory_ledger::{QueryMemoryAccount, QueryMemoryLease};
use crate::pipeline::{runtime_checkpoint, BindingBatch};
use crate::store::GraphExecutionRead;
use hawdb_core::{Catalog, HawDBError, IndexKind, Result, RuntimeTaskContext};
use hawdb_plan_cypher::{
    AggregateFunction, AggregateTarget, GraphEntityKind, GraphGroupKeys, GraphMatchNode,
    GraphMatchProgram, GraphMatchStep, NodeProjectionAccess, PhysicalPlan, PlanChildren, Predicate,
    Projection, ProjectionExpression, SortItem, SortKey,
};
use hawdb_storage_contracts::read_view::{
    AdmittedNodeRead, AdmittedRelationshipRead, ControlledGraphReadAllocator,
};
use hawdb_storage_contracts::{NodeId, NodeRecord, ProjectedNodeRecord};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Need {
    /// Whole entity record (all properties).
    Whole,
    /// Identity/labels plus only these properties.
    Properties(BTreeSet<String>),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Demand(BTreeMap<String, Need>);

impl Demand {
    fn whole(&mut self, variable: &str) {
        if let Some(need) = self.0.get_mut(variable) {
            *need = Need::Whole;
        } else {
            self.0.insert(variable.to_string(), Need::Whole);
        }
    }

    fn identity(&mut self, variable: &str) {
        if !self.0.contains_key(variable) {
            self.0
                .insert(variable.to_string(), Need::Properties(BTreeSet::new()));
        }
    }

    fn property(&mut self, variable: &str, property: &str) {
        if let Some(need) = self.0.get_mut(variable) {
            if let Need::Properties(properties) = need
                && !properties.contains(property)
            {
                properties.insert(property.to_string());
            }
            return;
        }
        let mut properties = BTreeSet::new();
        properties.insert(property.to_string());
        self.0
            .insert(variable.to_string(), Need::Properties(properties));
    }

    fn merge_need(&mut self, variable: &str, need: &Need) {
        match need {
            Need::Whole => self.whole(variable),
            Need::Properties(properties) => {
                self.identity(variable);
                for property in properties {
                    self.property(variable, property);
                }
            }
        }
    }

    fn merge(&mut self, other: &Demand) {
        for (variable, need) in &other.0 {
            self.merge_need(variable, need);
        }
    }

    fn projection(&self, variable: &str) -> Option<BTreeSet<String>> {
        match self.0.get(variable) {
            None => Some(BTreeSet::new()),
            Some(Need::Properties(properties)) => Some(properties.clone()),
            Some(Need::Whole) => None,
        }
    }
}

/// Deferred properties to hydrate on surviving rows emitted by `TopNExec` or
/// finite `LimitExec`. `None` means the whole record must be hydrated.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DeferredHydration {
    pub(crate) nodes: BTreeMap<String, Option<BTreeSet<String>>>,
    pub(crate) relationships: BTreeMap<String, Option<BTreeSet<String>>>,
    /// Deferred `ProjectExec` items evaluated right after hydration when
    /// `TopNExec` / `LimitExec` wraps `ProjectExec -> Subplan`.
    pub(crate) post_project_items: Vec<Projection>,
    /// Optional live graph slots to retain after `post_project_items` are
    /// materialized; `Some(empty)` drops all graph slots.
    pub(crate) post_project_live_slots: Option<BTreeSet<String>>,
}

impl DeferredHydration {
    pub(crate) fn is_empty(&self) -> bool {
        self.nodes.is_empty() && self.relationships.is_empty() && self.post_project_items.is_empty()
    }
}

/// Tighter per-variable projections for `GraphMatchExec` when late
/// materialization splits demand across an enclosing `TopNExec` / `LimitExec`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct GraphMatchProjectionOverride {
    pub(crate) projected_nodes: BTreeMap<String, BTreeSet<String>>,
    pub(crate) projected_relationships: BTreeMap<String, BTreeSet<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SlotValueAnnotation {
    /// Pass-through `Variable { variable }` slots whose `binding.values[col]`
    /// materialization can be skipped at an inner `ProjectExec` while retaining
    /// `binding.nodes[col]` (#2341/#1615).
    Skip(BTreeSet<String>),
    /// Graph slots whose `Column(col)` / `ColumnProperty { column: col, .. }`
    /// references must be rewritten to `Variable(col)` / `Property { variable: col, .. }`
    /// at an outer `ProjectExec`, `SortExec`, or `TopNExec` (#2341/#1615).
    Rewrite(BTreeSet<String>),
    /// A node acting as both an outer consumer of one slot and an inner
    /// producer of another slot.
    Both(Box<(BTreeSet<String>, BTreeSet<String>)>),
}

impl SlotValueAnnotation {
    fn skip_set(&self) -> Option<&BTreeSet<String>> {
        match self {
            Self::Skip(skip) => (!skip.is_empty()).then_some(skip),
            Self::Rewrite(_) => None,
            Self::Both(pair) => (!pair.0.is_empty()).then_some(&pair.0),
        }
    }

    fn rewrite_set(&self) -> Option<&BTreeSet<String>> {
        match self {
            Self::Skip(_) => None,
            Self::Rewrite(rewrite) => (!rewrite.is_empty()).then_some(rewrite),
            Self::Both(pair) => (!pair.1.is_empty()).then_some(&pair.1),
        }
    }

    fn insert_skip(map: &mut HashMap<usize, Self>, key: usize, col: String) {
        match map.get_mut(&key) {
            Some(Self::Skip(skip)) => {
                skip.insert(col);
            }
            Some(Self::Both(pair)) => {
                pair.0.insert(col);
            }
            Some(Self::Rewrite(_)) => {
                let Some(Self::Rewrite(rewrite)) = map.remove(&key) else {
                    unreachable!();
                };
                map.insert(key, Self::Both(Box::new((BTreeSet::from([col]), rewrite))));
            }
            None => {
                map.insert(key, Self::Skip(BTreeSet::from([col])));
            }
        }
    }

    fn insert_rewrite(map: &mut HashMap<usize, Self>, key: usize, col: String) {
        match map.get_mut(&key) {
            Some(Self::Rewrite(rewrite)) => {
                rewrite.insert(col);
            }
            Some(Self::Both(pair)) => {
                pair.1.insert(col);
            }
            Some(Self::Skip(_)) => {
                let Some(Self::Skip(skip)) = map.remove(&key) else {
                    unreachable!();
                };
                map.insert(key, Self::Both(Box::new((skip, BTreeSet::from([col])))));
            }
            None => {
                map.insert(key, Self::Rewrite(BTreeSet::from([col])));
            }
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct PlanMemoryAnnotations {
    covered_nodes: HashSet<usize>,
    /// Live graph variable names that must survive out of `ProjectExec`.
    /// Empty set means both `nodes` and `relationships` can be cleared.
    project_live_slots: HashMap<usize, BTreeSet<String>>,
    /// Reduced projection list for a `ProjectExec` directly underneath
    /// `TopNExec` / finite `LimitExec` when non-sort-key wide graph items are
    /// deferred to post-TopN/Limit hydration.
    project_early_items: HashMap<usize, Vec<Projection>>,
    /// Per-node skip/rewrite slot-value policy (#2341/#1615). Sharing this
    /// existing map keeps `PlanMemoryAnnotations` zero-overhead on unaffected
    /// queries (no extra `HashMap` field).
    project_skip_slot_values: HashMap<usize, SlotValueAnnotation>,
    /// Required node properties for scan / lookup / expand target variables.
    node_property_projections: HashMap<usize, BTreeSet<String>>,
    /// Required relationship properties for `AdjacencyExpandExec`.
    rel_property_projections: HashMap<usize, BTreeSet<String>>,
    /// Tighter projections for `GraphMatchExec` under late materialization.
    graph_match_overrides: HashMap<usize, GraphMatchProjectionOverride>,
    /// `GraphMatchExec` hash joins whose imported map column is only needed to
    /// extract the join key and is never read as a value column by the join or
    /// any ancestor operator (#2341).
    graph_match_drop_import_columns: HashSet<usize>,
    /// Deferred hydration to apply on surviving rows emitted by `TopNExec`/`LimitExec`.
    deferred_hydration: HashMap<usize, DeferredHydration>,
    /// `DistinctExec` nodes whose input is guaranteed ordered on all output value columns.
    ordered_distinct: HashSet<usize>,
    /// `AggregateExec` nodes whose input is guaranteed ordered on all group keys.
    ordered_aggregate: HashSet<usize>,
}

fn plan_ptr(plan: &PhysicalPlan) -> usize {
    plan as *const PhysicalPlan as usize
}

fn record_covered(plan: &PhysicalPlan, covered: &mut HashSet<usize>) {
    covered.insert(plan_ptr(plan));
    match plan.children() {
        PlanChildren::None => {}
        PlanChildren::Unary(input) => record_covered(input, covered),
        PlanChildren::Binary(left, right) => {
            record_covered(left, covered);
            record_covered(right, covered);
        }
    }
}

impl PlanMemoryAnnotations {
    pub(crate) fn analyze(
        root: &PhysicalPlan,
        catalog: &Catalog,
        store: &dyn GraphExecutionRead,
        prune_root_project: bool,
    ) -> Self {
        let mut annotations = Self::default();
        record_covered(root, &mut annotations.covered_nodes);
        if returns_values(root) {
            analyze_demand(
                root,
                Demand::default(),
                false,
                prune_root_project,
                &mut annotations,
            );
            clear_drop_import_under_distinct(root, false, &mut annotations);
            mark_skip_dropped_import_node_values(root, &mut annotations);
            mark_skip_sort_project_node_values(root, &mut annotations);
        }
        analyze_ordering(root, catalog, store, &mut annotations);
        annotations
    }

    pub(crate) fn contains_node(&self, plan: &PhysicalPlan) -> bool {
        self.covered_nodes.contains(&plan_ptr(plan))
    }

    pub(crate) fn project_live_slots(&self, plan: &PhysicalPlan) -> Option<&BTreeSet<String>> {
        self.project_live_slots.get(&plan_ptr(plan))
    }

    pub(crate) fn project_early_items(&self, plan: &PhysicalPlan) -> Option<&[Projection]> {
        self.project_early_items
            .get(&plan_ptr(plan))
            .map(Vec::as_slice)
    }

    pub(crate) fn project_skip_slot_values(
        &self,
        plan: &PhysicalPlan,
    ) -> Option<&BTreeSet<String>> {
        self.project_skip_slot_values
            .get(&plan_ptr(plan))
            .and_then(SlotValueAnnotation::skip_set)
    }

    pub(crate) fn slot_value_rewrites(&self, plan: &PhysicalPlan) -> Option<&BTreeSet<String>> {
        self.project_skip_slot_values
            .get(&plan_ptr(plan))
            .and_then(SlotValueAnnotation::rewrite_set)
    }

    pub(crate) fn node_property_projection(
        &self,
        plan: &PhysicalPlan,
    ) -> Option<&BTreeSet<String>> {
        self.node_property_projections.get(&plan_ptr(plan))
    }

    pub(crate) fn rel_property_projection(&self, plan: &PhysicalPlan) -> Option<&BTreeSet<String>> {
        self.rel_property_projections.get(&plan_ptr(plan))
    }

    pub(crate) fn graph_match_override(
        &self,
        plan: &PhysicalPlan,
    ) -> Option<&GraphMatchProjectionOverride> {
        self.graph_match_overrides.get(&plan_ptr(plan))
    }

    pub(crate) fn graph_match_drop_import_column(&self, plan: &PhysicalPlan) -> bool {
        self.graph_match_drop_import_columns
            .contains(&plan_ptr(plan))
    }

    pub(crate) fn deferred_hydration(&self, plan: &PhysicalPlan) -> Option<&DeferredHydration> {
        self.deferred_hydration.get(&plan_ptr(plan))
    }

    pub(crate) fn is_ordered_distinct(&self, plan: &PhysicalPlan) -> bool {
        self.ordered_distinct.contains(&plan_ptr(plan))
    }

    pub(crate) fn is_ordered_aggregate(&self, plan: &PhysicalPlan) -> bool {
        self.ordered_aggregate.contains(&plan_ptr(plan))
    }
}

thread_local! {
    static ACTIVE_ANNOTATIONS: RefCell<Vec<Rc<PlanMemoryAnnotations>>> = const { RefCell::new(Vec::new()) };
}

pub struct ActivePlanAnnotationsGuard {
    pushed: bool,
}

impl Drop for ActivePlanAnnotationsGuard {
    fn drop(&mut self) {
        if self.pushed {
            ACTIVE_ANNOTATIONS.with(|stack| {
                stack.borrow_mut().pop();
            });
        }
    }
}

/// Installs `PlanMemoryAnnotations` for a values-only query stream (such as
/// `execute_with_request_stream`) where top-level `ProjectExec` graph slots are
/// never observed by the caller and can be pruned immediately (#2341).
pub fn enter_values_stream_plan_annotations(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
) -> ActivePlanAnnotationsGuard {
    enter_plan_annotations_with_mode(plan, catalog, store, true)
}

/// Installs `PlanMemoryAnnotations` for `plan` if no enclosing scope already
/// covers it. Recursive descendant executions inherit the root analysis in O(1).
pub(crate) fn enter_plan_annotations(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
) -> ActivePlanAnnotationsGuard {
    enter_plan_annotations_with_mode(plan, catalog, store, false)
}

fn enter_plan_annotations_with_mode(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    prune_root_project: bool,
) -> ActivePlanAnnotationsGuard {
    let already_covered = ACTIVE_ANNOTATIONS.with(|stack| {
        stack
            .borrow()
            .last()
            .is_some_and(|active| active.contains_node(plan))
    });
    if already_covered {
        return ActivePlanAnnotationsGuard { pushed: false };
    }
    let annotations = Rc::new(PlanMemoryAnnotations::analyze(
        plan,
        catalog,
        store,
        prune_root_project,
    ));
    ACTIVE_ANNOTATIONS.with(|stack| {
        stack.borrow_mut().push(annotations);
    });
    ActivePlanAnnotationsGuard { pushed: true }
}

pub(crate) fn with_active_annotations<R>(f: impl FnOnce(Option<&PlanMemoryAnnotations>) -> R) -> R {
    ACTIVE_ANNOTATIONS.with(|stack| {
        let borrowed = stack.borrow();
        f(borrowed.last().map(Rc::as_ref))
    })
}

pub(crate) fn active_project_live_slots(plan: &PhysicalPlan) -> Option<BTreeSet<String>> {
    with_active_annotations(|a| a.and_then(|a| a.project_live_slots(plan).cloned()))
}

pub(crate) fn active_project_skip_slot_values(plan: &PhysicalPlan) -> Option<BTreeSet<String>> {
    with_active_annotations(|a| a.and_then(|a| a.project_skip_slot_values(plan).cloned()))
}

pub(crate) fn active_rewrite_project_items(
    plan: &PhysicalPlan,
    items: &[Projection],
) -> Option<Vec<Projection>> {
    with_active_annotations(|a| {
        let sources = a?.slot_value_rewrites(plan)?;
        Some(
            items
                .iter()
                .map(|item| match &item.expression {
                    ProjectionExpression::Column(col) if sources.contains(col) => Projection {
                        name: item.name.clone(),
                        expression: ProjectionExpression::Variable {
                            variable: col.clone(),
                        },
                    },
                    ProjectionExpression::ColumnProperty { column, property }
                        if sources.contains(column) =>
                    {
                        Projection {
                            name: item.name.clone(),
                            expression: ProjectionExpression::Property {
                                variable: column.clone(),
                                property: property.clone(),
                            },
                        }
                    }
                    _ => item.clone(),
                })
                .collect(),
        )
    })
}

pub(crate) fn active_rewrite_sort_items(
    plan: &PhysicalPlan,
    items: &[SortItem],
) -> Option<Vec<SortItem>> {
    with_active_annotations(|a| {
        let sources = a?.slot_value_rewrites(plan)?;
        Some(
            items
                .iter()
                .map(|item| match &item.key {
                    SortKey::Expression(ProjectionExpression::ColumnProperty {
                        column,
                        property,
                    }) if sources.contains(column) => SortItem {
                        key: SortKey::Property {
                            variable: column.clone(),
                            property: property.clone(),
                        },
                        direction: item.direction,
                    },
                    _ => item.clone(),
                })
                .collect(),
        )
    })
}

pub(crate) fn active_project_early_items(plan: &PhysicalPlan) -> Option<Vec<Projection>> {
    with_active_annotations(|a| a.and_then(|a| a.project_early_items(plan).map(ToOwned::to_owned)))
}

pub(crate) fn active_node_property_projection(plan: &PhysicalPlan) -> Option<BTreeSet<String>> {
    with_active_annotations(|a| a.and_then(|a| a.node_property_projection(plan).cloned()))
}

pub(crate) fn active_rel_property_projection(plan: &PhysicalPlan) -> Option<BTreeSet<String>> {
    with_active_annotations(|a| a.and_then(|a| a.rel_property_projection(plan).cloned()))
}

pub(crate) fn active_graph_match_override(
    plan: &PhysicalPlan,
) -> Option<GraphMatchProjectionOverride> {
    with_active_annotations(|a| a.and_then(|a| a.graph_match_override(plan).cloned()))
}

pub(crate) fn active_graph_match_drop_import_column(plan: &PhysicalPlan) -> bool {
    with_active_annotations(|a| a.is_some_and(|a| a.graph_match_drop_import_column(plan)))
}

pub(crate) fn active_deferred_hydration(plan: &PhysicalPlan) -> Option<DeferredHydration> {
    with_active_annotations(|a| a.and_then(|a| a.deferred_hydration(plan).cloned()))
}

pub(crate) fn active_is_ordered_distinct(plan: &PhysicalPlan) -> bool {
    with_active_annotations(|a| a.is_some_and(|a| a.is_ordered_distinct(plan)))
}

pub(crate) fn active_is_ordered_aggregate(plan: &PhysicalPlan) -> bool {
    with_active_annotations(|a| a.is_some_and(|a| a.is_ordered_aggregate(plan)))
}

fn missing_properties<'a>(
    existing: &std::collections::BTreeMap<String, hawdb_core::Value>,
    requested: &'a BTreeSet<String>,
) -> std::borrow::Cow<'a, BTreeSet<String>> {
    if requested
        .iter()
        .all(|prop| !existing.contains_key(prop.as_str()))
    {
        return std::borrow::Cow::Borrowed(requested);
    }
    std::borrow::Cow::Owned(
        requested
            .iter()
            .filter(|prop| !existing.contains_key(prop.as_str()))
            .cloned()
            .collect(),
    )
}

fn merge_hydrated_properties(
    target: &mut std::collections::BTreeMap<String, hawdb_core::Value>,
    projected: std::collections::BTreeMap<String, hawdb_core::Value>,
) {
    if target.is_empty() {
        *target = projected;
        return;
    }
    for (k, v) in projected {
        target.insert(k, v);
    }
}

enum CachedRequest {
    /// Matches `hydration.nodes[var_idx]` verbatim (`Cow::Borrowed`).
    FullMissingProps,
    /// Matches a strict subset of `missing_props` when a row had preloaded keys.
    Subset(BTreeSet<String>),
}

impl CachedRequest {
    fn matches(
        &self,
        missing_props: &BTreeSet<String>,
        is_full_missing: bool,
        needed: &BTreeSet<String>,
    ) -> bool {
        match self {
            Self::FullMissingProps => is_full_missing || needed == missing_props,
            Self::Subset(req) => req == needed,
        }
    }

    fn from_needed(is_full_missing: bool, needed: &BTreeSet<String>) -> Self {
        if is_full_missing {
            Self::FullMissingProps
        } else {
            Self::Subset(needed.clone())
        }
    }
}

struct CachedNodeProjection {
    key: (usize, NodeId),
    requested: CachedRequest,
    node: Arc<NodeRecord>,
    entry_bytes: usize,
}

fn cached_node_projection_bytes(
    is_full_missing: bool,
    needed: &BTreeSet<String>,
    node: &NodeRecord,
    heap_entry: bool,
) -> usize {
    let req_bytes = if is_full_missing {
        0
    } else {
        std::mem::size_of::<BTreeSet<String>>().saturating_add(needed.iter().fold(
            0usize,
            |acc, prop| {
                acc.saturating_add(std::mem::size_of::<String>() * 2)
                    .saturating_add(prop.len())
            },
        ))
    };
    let table_overhead = if heap_entry {
        std::mem::size_of::<((usize, NodeId), CachedNodeProjection)>().saturating_mul(2)
    } else {
        0
    };
    table_overhead
        .saturating_add(req_bytes)
        .saturating_add(crate::binding::node_memory_bytes(node))
}

const INLINE_HYDRATION_CACHE_CAP: usize = 8;

struct DeferredNodeHydrationCache<'a> {
    account: &'a QueryMemoryAccount,
    inline: [Option<CachedNodeProjection>; INLINE_HYDRATION_CACHE_CAP],
    inline_len: usize,
    heap: Option<HashMap<(usize, NodeId), CachedNodeProjection>>,
    lease: Option<QueryMemoryLease>,
}

impl<'a> DeferredNodeHydrationCache<'a> {
    fn new(account: &'a QueryMemoryAccount) -> Self {
        Self {
            account,
            inline: std::array::from_fn(|_| None),
            inline_len: 0,
            heap: None,
            lease: None,
        }
    }

    fn get(
        &self,
        key: (usize, NodeId),
        missing_props: &BTreeSet<String>,
        is_full_missing: bool,
        needed: &BTreeSet<String>,
    ) -> Option<&Arc<NodeRecord>> {
        let entry = self.inline[..self.inline_len]
            .iter()
            .filter_map(Option::as_ref)
            .find(|entry| entry.key == key)
            .or_else(|| self.heap.as_ref().and_then(|map| map.get(&key)))?;
        entry
            .requested
            .matches(missing_props, is_full_missing, needed)
            .then_some(&entry.node)
    }

    fn absorb_lease(&mut self, extra: QueryMemoryLease) {
        if let Some(existing) = self.lease.as_mut() {
            debug_assert!(existing.absorb(extra).is_ok());
        } else {
            self.lease = Some(extra);
        }
    }

    fn try_insert(
        &mut self,
        key: (usize, NodeId),
        is_full_missing: bool,
        needed: &BTreeSet<String>,
        projected: ProjectedNodeRecord,
    ) -> std::result::Result<Arc<NodeRecord>, ProjectedNodeRecord> {
        let node = NodeRecord {
            id: projected.id,
            labels: projected.labels,
            properties: projected.properties,
        };
        let inline_idx = self.inline[..self.inline_len]
            .iter()
            .position(|slot| slot.as_ref().is_some_and(|e| e.key == key));
        let in_heap =
            inline_idx.is_none() && self.heap.as_ref().is_some_and(|map| map.contains_key(&key));
        let will_use_heap =
            in_heap || (inline_idx.is_none() && self.inline_len == INLINE_HYDRATION_CACHE_CAP);
        let entry_bytes =
            cached_node_projection_bytes(is_full_missing, needed, &node, will_use_heap);
        let old_bytes = if let Some(idx) = inline_idx {
            self.inline[idx].as_ref().map_or(0, |e| e.entry_bytes)
        } else {
            self.heap
                .as_ref()
                .and_then(|map| map.get(&key))
                .map_or(0, |e| e.entry_bytes)
        };
        let delta = entry_bytes.saturating_sub(old_bytes);
        if delta > 0 {
            let Ok(extra) = self.account.try_reserve_opportunistic(delta) else {
                return Err(ProjectedNodeRecord {
                    id: node.id,
                    labels: node.labels,
                    properties: node.properties,
                });
            };
            self.absorb_lease(extra);
        } else if entry_bytes < old_bytes
            && let Some(lease) = self.lease.as_mut()
        {
            lease.shrink(old_bytes - entry_bytes);
        }
        let shared = Arc::new(node);
        let entry = CachedNodeProjection {
            key,
            requested: CachedRequest::from_needed(is_full_missing, needed),
            node: Arc::clone(&shared),
            entry_bytes,
        };
        if let Some(idx) = inline_idx {
            self.inline[idx] = Some(entry);
        } else if self.inline_len < INLINE_HYDRATION_CACHE_CAP {
            self.inline[self.inline_len] = Some(entry);
            self.inline_len += 1;
        } else {
            self.heap
                .get_or_insert_with(HashMap::new)
                .insert(key, entry);
        }
        Ok(shared)
    }
}

/// Returns `true` when `variable` binds the same `NodeId` at least twice in
/// `batch`. Uses a stack buffer for batches up to 32 rows so unique-node
/// variables (e.g., expanded posts) skip batch-local caching with zero heap
/// allocations.
fn variable_has_duplicate_nodes(batch: &BindingBatch, variable: &str) -> bool {
    let mut seen_inline = [NodeId(0); 32];
    let mut seen_len = 0usize;
    let mut seen_heap: Option<HashSet<NodeId>> = None;
    for binding in batch.iter() {
        let Some(node) = binding.nodes.get(variable) else {
            continue;
        };
        if let Some(set) = seen_heap.as_mut() {
            if !set.insert(node.id) {
                return true;
            }
        } else if seen_inline[..seen_len].contains(&node.id) {
            return true;
        } else if seen_len < seen_inline.len() {
            seen_inline[seen_len] = node.id;
            seen_len += 1;
        } else {
            let mut set: HashSet<NodeId> = seen_inline.iter().copied().collect();
            if !set.insert(node.id) {
                return true;
            }
            seen_heap = Some(set);
        }
    }
    false
}

/// Tracks which `hydration.nodes` indices contain duplicate `NodeId`s in the
/// current batch. Holds up to 16 variable flags inline on the stack.
enum VarDupMask {
    Inline([bool; 16]),
    Heap(Vec<bool>),
}

impl VarDupMask {
    fn from_batch(batch: &BindingBatch, hydration: &DeferredHydration) -> (Self, bool) {
        let mut any = false;
        if hydration.nodes.len() <= 16 {
            let mut flags = [false; 16];
            for (idx, (var, props)) in hydration.nodes.iter().enumerate() {
                if props.is_some() && variable_has_duplicate_nodes(batch, var) {
                    flags[idx] = true;
                    any = true;
                }
            }
            (Self::Inline(flags), any)
        } else {
            let mut flags = Vec::with_capacity(hydration.nodes.len());
            for (var, props) in &hydration.nodes {
                let dup = props.is_some() && variable_has_duplicate_nodes(batch, var);
                any |= dup;
                flags.push(dup);
            }
            (Self::Heap(flags), any)
        }
    }

    fn is_enabled(&self, idx: usize) -> bool {
        match self {
            Self::Inline(flags) => flags.get(idx).copied().unwrap_or(false),
            Self::Heap(flags) => flags.get(idx).copied().unwrap_or(false),
        }
    }
}

/// Hydrates deferred properties (or full records) onto surviving rows emitted
/// by `TopNExec` or finite `LimitExec`, and materializes any deferred
/// projection items that were hoisted across the `TopNExec` / `LimitExec`.
pub(crate) fn hydrate_deferred_batch(
    batch: &mut BindingBatch,
    hydration: &DeferredHydration,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<()> {
    if hydration.is_empty() || batch.is_empty() {
        return Ok(());
    }
    let (dup_mask, any_dup) = if batch.len() > 1 && hydration.nodes.values().any(Option::is_some) {
        let (mask, any) = VarDupMask::from_batch(batch, hydration);
        (Some(mask), any)
    } else {
        (None, false)
    };
    let mut node_cache = any_dup.then(|| DeferredNodeHydrationCache::new(account));
    for binding in batch.iter_mut() {
        runtime_checkpoint(task_context)?;
        for (var_idx, (variable, props)) in hydration.nodes.iter().enumerate() {
            let cache_var = dup_mask
                .as_ref()
                .is_some_and(|mask| mask.is_enabled(var_idx));
            let (node_id, existing_empty, needed, cached_hit) = {
                let Some(existing) = binding.nodes.get(variable) else {
                    continue;
                };
                match props {
                    None => (existing.id, false, None, None),
                    Some(missing_props) => {
                        let needed = missing_properties(&existing.properties, missing_props);
                        if needed.is_empty() {
                            continue;
                        }
                        let is_full_missing = matches!(needed, std::borrow::Cow::Borrowed(_));
                        let hit = if cache_var {
                            node_cache.as_ref().and_then(|cache| {
                                cache
                                    .get(
                                        (var_idx, existing.id),
                                        missing_props,
                                        is_full_missing,
                                        needed.as_ref(),
                                    )
                                    .map(|cached| {
                                        let share_arc = existing.properties.is_empty()
                                            && existing.labels == cached.labels;
                                        (Arc::clone(cached), share_arc)
                                    })
                            })
                        } else {
                            None
                        };
                        (
                            existing.id,
                            existing.properties.is_empty(),
                            Some(needed),
                            hit,
                        )
                    }
                }
            };
            match needed {
                None => {
                    let mut admit = |bytes| {
                        crate::store::admit_graph_read(account, task_context, bytes).map(Some)
                    };
                    let mut allocator = ControlledGraphReadAllocator::new(&mut admit, task_context);
                    match store.node_with_allocation(node_id, None, &mut allocator)? {
                        AdmittedNodeRead::Node(admitted) => {
                            let (full, _alloc) = admitted.into_parts();
                            let replaced =
                                binding.nodes.replace_existing_arc(variable, Arc::new(full));
                            debug_assert!(replaced);
                        }
                        AdmittedNodeRead::Missing | AdmittedNodeRead::Stopped => {
                            return Err(HawDBError::Execution(format!(
                                "deferred node hydration failed: node {} unavailable",
                                node_id.0
                            )));
                        }
                    }
                }
                Some(needed) => {
                    if let Some((cached_node, share_arc)) = cached_hit {
                        if share_arc {
                            let replaced =
                                binding.nodes.replace_existing_arc(variable, cached_node);
                            debug_assert!(replaced);
                        } else if let Some(target) = binding.nodes.get_mut(variable) {
                            merge_hydrated_properties(
                                &mut target.properties,
                                cached_node.properties.clone(),
                            );
                        }
                        continue;
                    }
                    if !cache_var {
                        let mut lease = None;
                        let mut admit = |bytes| {
                            lease = Some(crate::store::admit_graph_read_lease(
                                account,
                                task_context,
                                bytes,
                            )?);
                            Ok(())
                        };
                        let found = store.visit_projected_node_properties_admitted(
                            node_id,
                            None,
                            &needed,
                            &mut admit,
                            &mut |key, value| {
                                if let Some(target) = binding.nodes.get_mut(variable) {
                                    target.properties.insert(key, value);
                                }
                            },
                        )?;
                        if found.is_none() {
                            return Err(HawDBError::Execution(format!(
                                "deferred node hydration failed: node {} unavailable",
                                node_id.0
                            )));
                        }
                        continue;
                    }
                    let mut lease = None;
                    let mut admit = |bytes| {
                        lease = Some(crate::store::admit_graph_read_lease(
                            account,
                            task_context,
                            bytes,
                        )?);
                        Ok(())
                    };
                    let Some(projected) =
                        store.projected_node_owned_admitted(node_id, None, &needed, &mut admit)?
                    else {
                        return Err(HawDBError::Execution(format!(
                            "deferred node hydration failed: node {} unavailable",
                            node_id.0
                        )));
                    };
                    // Release the transient read permit before opportunistically
                    // reserving batch-local cache memory so the two do not stack.
                    drop(lease);
                    if let Some(cache) = node_cache.as_mut() {
                        let is_full_missing = matches!(needed, std::borrow::Cow::Borrowed(_));
                        match cache.try_insert(
                            (var_idx, node_id),
                            is_full_missing,
                            needed.as_ref(),
                            projected,
                        ) {
                            Ok(shared_node) => {
                                let share_arc = existing_empty
                                    && binding
                                        .nodes
                                        .get(variable)
                                        .is_some_and(|n| n.labels == shared_node.labels);
                                if share_arc {
                                    let replaced =
                                        binding.nodes.replace_existing_arc(variable, shared_node);
                                    debug_assert!(replaced);
                                } else if let Some(target) = binding.nodes.get_mut(variable) {
                                    merge_hydrated_properties(
                                        &mut target.properties,
                                        shared_node.properties.clone(),
                                    );
                                }
                            }
                            Err(projected) => {
                                if let Some(target) = binding.nodes.get_mut(variable) {
                                    merge_hydrated_properties(
                                        &mut target.properties,
                                        projected.properties,
                                    );
                                }
                            }
                        }
                    } else if let Some(target) = binding.nodes.get_mut(variable) {
                        merge_hydrated_properties(&mut target.properties, projected.properties);
                    }
                }
            }
        }
        for (variable, props) in &hydration.relationships {
            let Some(existing) = binding.relationships.get(variable) else {
                continue;
            };
            let rel_id = existing.id;
            match props {
                None => {
                    let mut admit = |bytes| {
                        crate::store::admit_graph_read(account, task_context, bytes).map(Some)
                    };
                    let mut allocator = ControlledGraphReadAllocator::new(&mut admit, task_context);
                    match store.relationship_with_allocation(rel_id, &mut allocator)? {
                        AdmittedRelationshipRead::Relationship(admitted) => {
                            let (full, _alloc) = admitted.into_parts();
                            let replaced = binding
                                .relationships
                                .replace_existing_arc(variable, Arc::new(full));
                            debug_assert!(replaced);
                        }
                        AdmittedRelationshipRead::Missing | AdmittedRelationshipRead::Stopped => {
                            return Err(HawDBError::Execution(format!(
                                "deferred relationship hydration failed: relationship {} unavailable",
                                rel_id.0
                            )));
                        }
                    }
                }
                Some(missing_props) => {
                    let needed = missing_properties(&existing.properties, missing_props);
                    if needed.is_empty() {
                        continue;
                    }
                    let mut admit = |bytes| {
                        crate::store::admit_graph_read(account, task_context, bytes).map(Some)
                    };
                    let mut allocator = ControlledGraphReadAllocator::new(&mut admit, task_context);
                    match store.projected_relationship_with_allocation(
                        rel_id,
                        &needed,
                        &mut allocator,
                    )? {
                        AdmittedRelationshipRead::Relationship(admitted) => {
                            let (projected, _alloc) = admitted.into_parts();
                            if let Some(target) = binding.relationships.get_mut(variable) {
                                merge_hydrated_properties(
                                    &mut target.properties,
                                    projected.properties,
                                );
                            }
                        }
                        AdmittedRelationshipRead::Missing | AdmittedRelationshipRead::Stopped => {
                            return Err(HawDBError::Execution(format!(
                                "deferred relationship hydration failed: relationship {} unavailable",
                                rel_id.0
                            )));
                        }
                    }
                }
            }
        }
        if !hydration.post_project_items.is_empty() {
            for item in &hydration.post_project_items {
                let optional_null_var = deferred_entity(&item.expression).is_some_and(|variable| {
                    !binding.nodes.contains_key(variable)
                        && !binding.relationships.contains_key(variable)
                });
                let value = if optional_null_var {
                    hawdb_core::Value::Null
                } else {
                    crate::expression::evaluate_projection_expression(
                        &item.expression,
                        catalog,
                        binding,
                    )?
                };
                binding.values.insert(item.name.clone(), value);
            }
        }
        if let Some(keep) = &hydration.post_project_live_slots {
            binding.nodes.retain_keys(keep);
            binding.relationships.retain_keys(keep);
        }
    }
    Ok(())
}

/// True when the root query delivers only scalar `Binding.values` columns and
/// never returns native `GraphSlots` directly to an external caller.
fn returns_values(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::ProjectExec { .. } | PhysicalPlan::AggregateExec { .. } => true,
        PhysicalPlan::LimitExec { input, .. }
        | PhysicalPlan::DistinctExec { input }
        | PhysicalPlan::SortExec { input, .. }
        | PhysicalPlan::TopNExec { input, .. }
        | PhysicalPlan::FilterExec { input, .. } => returns_values(input),
        _ => false,
    }
}

/// Zero-allocation small borrowed string set used during plan analysis.
/// Holds up to 8 distinct variable/column names inline before promoting to a
/// `BTreeSet`.
enum SmallStrSet<'a> {
    Inline { items: [&'a str; 8], len: usize },
    Heap(BTreeSet<&'a str>),
}

impl<'a> SmallStrSet<'a> {
    fn new() -> Self {
        Self::Inline {
            items: [""; 8],
            len: 0,
        }
    }

    fn contains(&self, value: &str) -> bool {
        match self {
            Self::Inline { items, len } => items[..*len].contains(&value),
            Self::Heap(set) => set.contains(value),
        }
    }

    fn insert(&mut self, value: &'a str) -> bool {
        match self {
            Self::Inline { items, len } => {
                if items[..*len].contains(&value) {
                    return false;
                }
                if *len < items.len() {
                    items[*len] = value;
                    *len += 1;
                    return true;
                }
                let mut set: BTreeSet<&'a str> = items.iter().copied().collect();
                set.insert(value);
                *self = Self::Heap(set);
                true
            }
            Self::Heap(set) => set.insert(value),
        }
    }
}

/// Collects native node and relationship variables directly bound by `plan`
/// without crossing a value-only projection or aggregation boundary.
#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn collect_native_graph_vars<'a>(
    plan: &'a PhysicalPlan,
    nodes: &mut SmallStrSet<'a>,
    rels: &mut SmallStrSet<'a>,
) -> bool {
    match plan {
        PhysicalPlan::SeqNodeScan { variable, .. }
        | PhysicalPlan::RelationshipSeededNodeScan { variable, .. }
        | PhysicalPlan::IndexNodeSeek { variable, .. }
        | PhysicalPlan::IndexNodeMultiSeek { variable, .. }
        | PhysicalPlan::IndexNodeCompositeSeek { variable, .. }
        | PhysicalPlan::IndexNodeCompositeRangeSeek { variable, .. }
        | PhysicalPlan::IndexNodeRangeSeek { variable, .. }
        | PhysicalPlan::IndexNodeTextSeek { variable, .. }
        | PhysicalPlan::IndexNodeUnionSeek { variable, .. } => {
            nodes.insert(variable.as_str());
            true
        }
        PhysicalPlan::GraphSeedScan {
            variable,
            score_column,
            ..
        } => {
            if variable == score_column {
                return false;
            }
            nodes.insert(variable.as_str());
            true
        }
        PhysicalPlan::VectorIndexScan(scan) => {
            if scan.variable == scan.distance_column {
                return false;
            }
            nodes.insert(scan.variable.as_str());
            true
        }
        PhysicalPlan::AdjacencyExpandExec {
            rel_variable,
            target_variable,
            min_hops,
            max_hops,
            input,
            ..
        } => {
            nodes.insert(target_variable.as_str());
            if let Some(rel) = rel_variable
                && *min_hops == 1
                && *max_hops == 1
            {
                rels.insert(rel.as_str());
            }
            collect_native_graph_vars(input, nodes, rels)
        }
        PhysicalPlan::GraphMatchExec { program, input } => {
            for import in &program.imports {
                if import.kind == GraphEntityKind::Node {
                    nodes.insert(import.variable.as_str());
                }
            }
            for step in &program.steps {
                match step {
                    GraphMatchStep::Node(node) => {
                        nodes.insert(node.variable.as_str());
                    }
                    GraphMatchStep::Expand {
                        relationship,
                        target,
                        min_hops,
                        max_hops,
                        ..
                    } => {
                        nodes.insert(target.variable.as_str());
                        if let Some(rel) = relationship
                            && *min_hops == 1
                            && *max_hops == 1
                        {
                            rels.insert(rel.as_str());
                        }
                    }
                    GraphMatchStep::ShortestPath(_) => {}
                }
            }
            if let Some(input) = input {
                collect_native_graph_vars(input, nodes, rels)
            } else {
                true
            }
        }
        PhysicalPlan::FilterExec { input, .. }
        | PhysicalPlan::AdjacencyExistsExec { input, .. }
        | PhysicalPlan::OptionalDegreeExec { input, .. } => {
            collect_native_graph_vars(input, nodes, rels)
        }
        PhysicalPlan::NodeColumnLookupExec {
            variable, input, ..
        } => {
            nodes.insert(variable.as_str());
            collect_native_graph_vars(input, nodes, rels)
        }
        PhysicalPlan::HashJoinExec { left, right, .. }
        | PhysicalPlan::NodeCartesianProductExec { left, right } => {
            collect_native_graph_vars(left, nodes, rels)
                && collect_native_graph_vars(right, nodes, rels)
        }
        _ => false,
    }
}

fn split_late_materialization(
    input: &PhysicalPlan,
    upper_demand: &Demand,
    own_demand: &Demand,
    has_deferred_ancestor: bool,
) -> Option<(Demand, DeferredHydration)> {
    // Only split once per linear path to avoid stacked point-read hydrations.
    if has_deferred_ancestor || upper_demand.0.is_empty() {
        return None;
    }
    let mut native_nodes = SmallStrSet::new();
    let mut native_rels = SmallStrSet::new();
    if !collect_native_graph_vars(input, &mut native_nodes, &mut native_rels) {
        return None;
    }
    let mut early = own_demand.clone();
    let mut deferred = DeferredHydration::default();
    for (variable, upper_need) in &upper_demand.0 {
        let is_node = native_nodes.contains(variable.as_str());
        let is_rel = !is_node && native_rels.contains(variable.as_str());
        if !is_node && !is_rel {
            // Non-native variable (scalar column): keep its demand intact.
            match upper_need {
                Need::Whole => early.whole(variable),
                Need::Properties(props) => {
                    early.identity(variable);
                    for p in props {
                        early.property(variable, p);
                    }
                }
            }
            continue;
        }
        // Preserve slot identity below TopN/Limit so NodeId/RelId survives.
        early.identity(variable);
        let own_need = own_demand.0.get(variable);
        match (own_need, upper_need) {
            (Some(Need::Whole), _) => {
                // Already needed in full below TopN/Limit.
            }
            (_, Need::Whole) => {
                if is_node {
                    deferred.nodes.insert(variable.clone(), None);
                } else {
                    deferred.relationships.insert(variable.clone(), None);
                }
            }
            (Some(Need::Properties(own_props)), Need::Properties(upper_props)) => {
                let extra: BTreeSet<String> = upper_props.difference(own_props).cloned().collect();
                if !extra.is_empty() {
                    if is_node {
                        deferred.nodes.insert(variable.clone(), Some(extra));
                    } else {
                        deferred.relationships.insert(variable.clone(), Some(extra));
                    }
                }
            }
            (None, Need::Properties(upper_props)) => {
                if !upper_props.is_empty() {
                    if is_node {
                        deferred
                            .nodes
                            .insert(variable.clone(), Some(upper_props.clone()));
                    } else {
                        deferred
                            .relationships
                            .insert(variable.clone(), Some(upper_props.clone()));
                    }
                }
            }
        }
    }
    if deferred.is_empty() {
        None
    } else {
        Some((early, deferred))
    }
}

struct SplitProjectUnderLimit {
    early_items: Vec<Projection>,
    inner_live_slots: BTreeSet<String>,
    early_demand: Demand,
    deferred: DeferredHydration,
}

fn collect_sort_columns<'a>(
    items: &'a [SortItem],
    cols: &mut SmallStrSet<'a>,
) -> Option<BTreeSet<String>> {
    let mut expr_cols: Option<BTreeSet<String>> = None;
    for item in items {
        match &item.key {
            SortKey::Column(name) => {
                cols.insert(name.as_str());
            }
            SortKey::Expression(expr) => {
                let mut demand = Demand::default();
                expression_demand(expr, &mut demand);
                let set = expr_cols.get_or_insert_with(BTreeSet::new);
                for name in demand.0.into_keys() {
                    set.insert(name);
                }
            }
            SortKey::Property { .. } | SortKey::Id { .. } => {}
        }
    }
    expr_cols
}

// A missing optional slot also yields NULL for a coalesce of properties
// on that same entity. Other expressions may depend on a second slot,
// return a non-null default or raise errors even for discarded rows.
fn deferred_entity(expr: &ProjectionExpression) -> Option<&str> {
    match expr {
        ProjectionExpression::Property { variable, .. }
        | ProjectionExpression::Variable { variable } => Some(variable),
        ProjectionExpression::Coalesce(args) => {
            let ProjectionExpression::Property { variable, .. } = args.first()? else {
                return None;
            };
            args.iter().all(|arg| matches!(arg, ProjectionExpression::Property {variable: other,..} if other == variable)).then_some(variable)
        }
        _ => None,
    }
}

fn split_project_under_limit_or_topn(
    proj_items: &[Projection],
    subplan: &PhysicalPlan,
    upper_demand: &Demand,
    sort_items: &[SortItem],
    prune_project_slots: bool,
    has_deferred_ancestor: bool,
) -> Option<SplitProjectUnderLimit> {
    if has_deferred_ancestor {
        return None;
    }
    let mut native_nodes = SmallStrSet::new();
    let mut native_rels = SmallStrSet::new();
    if !collect_native_graph_vars(subplan, &mut native_nodes, &mut native_rels) {
        return None;
    }
    // Require unique output names so deferred insertion into `binding.values`
    // matches `ProjectExec` semantics identically.
    if !unique_projection_names(proj_items) {
        return None;
    }
    let mut sort_columns = SmallStrSet::new();
    let expr_sort_columns = collect_sort_columns(sort_items, &mut sort_columns);

    let mut early_items = Vec::with_capacity(proj_items.len());
    let mut deferred_items = Vec::with_capacity(proj_items.len());
    let mut deferred_demand = Demand::default();
    let mut early_demand = Demand::default();
    sort_items_demand(sort_items, &mut early_demand);

    // Preserve any native graph variables referenced directly above TopN/Limit.
    for (var, need) in &upper_demand.0 {
        if native_nodes.contains(var.as_str()) || native_rels.contains(var.as_str()) {
            match need {
                Need::Properties(props) => {
                    for p in props {
                        deferred_demand.property(var, p);
                    }
                    early_demand.identity(var);
                }
                Need::Whole => {
                    deferred_demand.whole(var);
                    early_demand.identity(var);
                }
            }
        }
    }

    for item in proj_items {
        let is_sort_col = sort_columns.contains(item.name.as_str())
            || expr_sort_columns
                .as_ref()
                .is_some_and(|cols| cols.contains(item.name.as_str()));
        if !is_sort_col
            && let Some(variable) = deferred_entity(&item.expression)
            && (native_nodes.contains(variable) || native_rels.contains(variable))
        {
            expression_demand(&item.expression, &mut deferred_demand);
            early_demand.identity(variable);
            deferred_items.push(item.clone());
        } else {
            expression_demand(&item.expression, &mut early_demand);
            early_items.push(item.clone());
        }
    }

    if deferred_items.is_empty() {
        return None;
    }
    // Decline splitting if any early projection writes a column alias with the
    // same name as a deferred graph variable.
    if early_items
        .iter()
        .any(|item| deferred_demand.0.contains_key(&item.name))
    {
        return None;
    }

    let mut deferred = DeferredHydration {
        post_project_items: deferred_items,
        post_project_live_slots: prune_project_slots.then(|| {
            upper_demand
                .0
                .keys()
                .filter(|v| native_nodes.contains(v.as_str()) || native_rels.contains(v.as_str()))
                .cloned()
                .collect()
        }),
        ..DeferredHydration::default()
    };

    for (variable, upper_need) in &deferred_demand.0 {
        let is_node = native_nodes.contains(variable.as_str());
        let is_rel = native_rels.contains(variable.as_str());
        if !is_node && !is_rel {
            continue;
        }
        let early_need = early_demand.0.get(variable);
        match upper_need {
            Need::Whole => {
                if !matches!(early_need, Some(Need::Whole)) {
                    if is_node {
                        deferred.nodes.insert(variable.clone(), None);
                    } else {
                        deferred.relationships.insert(variable.clone(), None);
                    }
                }
            }
            Need::Properties(upper_props) => {
                if upper_props.is_empty() {
                    continue;
                }
                match early_need {
                    Some(Need::Whole) => {}
                    Some(Need::Properties(early_props)) => {
                        let missing: BTreeSet<String> =
                            upper_props.difference(early_props).cloned().collect();
                        if !missing.is_empty() {
                            if is_node {
                                deferred.nodes.insert(variable.clone(), Some(missing));
                            } else {
                                deferred
                                    .relationships
                                    .insert(variable.clone(), Some(missing));
                            }
                        }
                    }
                    None => {
                        if is_node {
                            deferred
                                .nodes
                                .insert(variable.clone(), Some(upper_props.clone()));
                        } else {
                            deferred
                                .relationships
                                .insert(variable.clone(), Some(upper_props.clone()));
                        }
                    }
                }
            }
        }
    }

    if deferred.nodes.is_empty() && deferred.relationships.is_empty() {
        return None;
    }

    let mut inner_live_slots: BTreeSet<String> = early_demand
        .0
        .keys()
        .filter(|v| native_nodes.contains(v.as_str()) || native_rels.contains(v.as_str()))
        .cloned()
        .collect();
    for var in deferred.nodes.keys().chain(deferred.relationships.keys()) {
        inner_live_slots.insert(var.clone());
    }

    Some(SplitProjectUnderLimit {
        early_items,
        inner_live_slots,
        early_demand,
        deferred,
    })
}

#[derive(Clone, Copy)]
struct DemandWalk<'a> {
    has_deferred_ancestor: bool,
    prune_project_slots: bool,
    under_opaque_values: bool,
    skip_dropped_import: Option<&'a str>,
}

fn analyze_demand(
    plan: &PhysicalPlan,
    demand: Demand,
    has_deferred_ancestor: bool,
    prune_project_slots: bool,
    annotations: &mut PlanMemoryAnnotations,
) {
    analyze_demand_inner(
        plan,
        demand,
        DemandWalk {
            has_deferred_ancestor,
            prune_project_slots,
            under_opaque_values: false,
            skip_dropped_import: None,
        },
        annotations,
    );
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn analyze_demand_inner(
    plan: &PhysicalPlan,
    mut demand: Demand,
    walk: DemandWalk<'_>,
    annotations: &mut PlanMemoryAnnotations,
) {
    let DemandWalk {
        has_deferred_ancestor,
        prune_project_slots,
        under_opaque_values,
        skip_dropped_import,
    } = walk;
    let next_walk = |has_deferred_ancestor, prune_project_slots, under_opaque_values| DemandWalk {
        has_deferred_ancestor,
        prune_project_slots,
        under_opaque_values,
        skip_dropped_import: None,
    };
    match plan {
        PhysicalPlan::ProjectExec { items, input } => {
            // Any graph variable referenced above this ProjectExec must survive
            // out of it; everything else is dead and dropped immediately when an
            // ancestor operator (or values-only stream root) closes slot liveness.
            if prune_project_slots {
                let live_slots: BTreeSet<String> = demand.0.keys().cloned().collect();
                annotations
                    .project_live_slots
                    .insert(plan_ptr(plan), live_slots);
            }
            let skip_col = skip_dropped_import.filter(|col| {
                !prune_project_slots
                    || annotations
                        .project_live_slots
                        .get(&plan_ptr(plan))
                        .is_none_or(|live| live.contains(*col))
            });
            for item in items {
                // Skip only the single same-name pass-through `Variable(col)`
                // item whose `node_value` is dropped before `GraphMatchExec`;
                // every other projection expression still records its full
                // property / whole-node demand (#2341/#1615).
                if skip_col.is_some_and(|col| {
                    item.name == col
                        && matches!(
                            &item.expression,
                            ProjectionExpression::Variable { variable } if variable == col
                        )
                }) {
                    continue;
                }
                expression_demand(&item.expression, &mut demand);
            }
            analyze_demand_inner(
                input,
                demand,
                next_walk(has_deferred_ancestor, true, false),
                annotations,
            );
        }
        PhysicalPlan::AggregateExec {
            group_keys,
            items,
            graph_keys,
            input,
        } => {
            // Mirror optimizer-graph's `match_reads` forwarding: when
            // `graph_keys.retains_slots()`, `Variable` group keys group by
            // identity and leave in the graph slot named `key.name` (#1484).
            let input_demand = if graph_keys.retains_slots() {
                let mut input_demand = Demand::default();
                for key in group_keys {
                    if let ProjectionExpression::Variable { variable } = &key.expression {
                        input_demand.identity(variable);
                        if let Some(need) = demand.0.get(&key.name) {
                            input_demand.merge_need(variable, need);
                        }
                    } else {
                        expression_demand(&key.expression, &mut input_demand);
                    }
                }
                for item in items {
                    aggregate_demand(item.function, &item.target, &mut input_demand);
                }
                input_demand
            } else {
                for key in group_keys {
                    expression_demand(&key.expression, &mut demand);
                }
                for item in items {
                    aggregate_demand(item.function, &item.target, &mut demand);
                }
                demand
            };
            analyze_demand_inner(
                input,
                input_demand,
                next_walk(has_deferred_ancestor, true, false),
                annotations,
            );
        }
        PhysicalPlan::FilterExec { predicate, input } => {
            predicate_demand(predicate, &mut demand);
            analyze_demand_inner(
                input,
                demand,
                next_walk(
                    has_deferred_ancestor,
                    prune_project_slots,
                    under_opaque_values,
                ),
                annotations,
            );
        }
        PhysicalPlan::SortExec { items, input } => {
            sort_items_demand(items, &mut demand);
            analyze_demand_inner(
                input,
                demand,
                next_walk(has_deferred_ancestor, true, under_opaque_values),
                annotations,
            );
        }
        PhysicalPlan::TopNExec { items, input, .. } => {
            let mut own = Demand::default();
            sort_items_demand(items, &mut own);
            if let Some((early, deferred)) =
                split_late_materialization(input, &demand, &own, has_deferred_ancestor)
            {
                annotations
                    .deferred_hydration
                    .insert(plan_ptr(plan), deferred);
                analyze_demand_inner(
                    input,
                    early,
                    next_walk(true, true, under_opaque_values),
                    annotations,
                );
            } else if let PhysicalPlan::ProjectExec {
                items: proj_items,
                input: subplan,
            } = input.as_ref()
                && let Some(split) = split_project_under_limit_or_topn(
                    proj_items,
                    subplan,
                    &demand,
                    items,
                    prune_project_slots,
                    has_deferred_ancestor,
                )
            {
                annotations
                    .project_early_items
                    .insert(plan_ptr(input), split.early_items);
                annotations
                    .project_live_slots
                    .insert(plan_ptr(input), split.inner_live_slots);
                annotations
                    .deferred_hydration
                    .insert(plan_ptr(plan), split.deferred);
                analyze_demand_inner(
                    subplan,
                    split.early_demand,
                    next_walk(true, true, false),
                    annotations,
                );
            } else {
                demand.merge(&own);
                analyze_demand_inner(
                    input,
                    demand,
                    next_walk(has_deferred_ancestor, true, under_opaque_values),
                    annotations,
                );
            }
        }
        PhysicalPlan::LimitExec { limit, input, .. } => {
            if limit.is_some()
                && let Some((early, deferred)) = split_late_materialization(
                    input,
                    &demand,
                    &Demand::default(),
                    has_deferred_ancestor,
                )
            {
                annotations
                    .deferred_hydration
                    .insert(plan_ptr(plan), deferred);
                analyze_demand_inner(
                    input,
                    early,
                    next_walk(true, prune_project_slots, under_opaque_values),
                    annotations,
                );
            } else if limit.is_some()
                && let PhysicalPlan::ProjectExec {
                    items: proj_items,
                    input: subplan,
                } = input.as_ref()
                && let Some(split) = split_project_under_limit_or_topn(
                    proj_items,
                    subplan,
                    &demand,
                    &[],
                    prune_project_slots,
                    has_deferred_ancestor,
                )
            {
                annotations
                    .project_early_items
                    .insert(plan_ptr(input), split.early_items);
                annotations
                    .project_live_slots
                    .insert(plan_ptr(input), split.inner_live_slots);
                annotations
                    .deferred_hydration
                    .insert(plan_ptr(plan), split.deferred);
                analyze_demand_inner(
                    subplan,
                    split.early_demand,
                    next_walk(true, true, false),
                    annotations,
                );
            } else {
                analyze_demand_inner(
                    input,
                    demand,
                    next_walk(
                        has_deferred_ancestor,
                        prune_project_slots,
                        under_opaque_values,
                    ),
                    annotations,
                );
            }
        }
        PhysicalPlan::DistinctExec { input } => {
            analyze_demand_inner(
                input,
                demand,
                next_walk(has_deferred_ancestor, true, true),
                annotations,
            );
        }
        PhysicalPlan::UnwindRowsExec {
            expression,
            variable,
            input,
            ..
        } => {
            demand.0.remove(variable);
            expression_demand(expression, &mut demand);
            analyze_demand_inner(
                input,
                demand,
                next_walk(has_deferred_ancestor, true, under_opaque_values),
                annotations,
            );
        }
        PhysicalPlan::GraphMatchExec { program, input } => {
            let (override_proj, drop_import_column, input_demand) =
                compute_graph_match_override(program, &demand, has_deferred_ancestor);
            if let Some(ov) = override_proj {
                annotations.graph_match_overrides.insert(plan_ptr(plan), ov);
            }
            if drop_import_column {
                annotations
                    .graph_match_drop_import_columns
                    .insert(plan_ptr(plan));
            }
            if let Some(input) = input {
                let skip_dropped_import = if drop_import_column && !under_opaque_values {
                    dropped_import_project_column(program, input)
                } else {
                    None
                };
                analyze_demand_inner(
                    input,
                    input_demand,
                    DemandWalk {
                        has_deferred_ancestor,
                        prune_project_slots: true,
                        under_opaque_values,
                        skip_dropped_import,
                    },
                    annotations,
                );
            }
        }
        PhysicalPlan::AdjacencyExpandExec {
            source_variable,
            rel_variable,
            rel_properties,
            target_variable,
            min_hops,
            max_hops,
            input,
            ..
        } => {
            // Target node properties needed by upstream operators.
            if let Some(target_props) = demand.projection(target_variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), target_props);
            }
            // One-hop named relationship properties needed by upstream + own pattern.
            if let Some(rel_var) = rel_variable
                && *min_hops == 1
                && *max_hops == 1
            {
                let mut rel_demand = demand.clone();
                for prop in rel_properties.keys() {
                    rel_demand.property(rel_var, prop);
                }
                if let Some(rel_props) = rel_demand.projection(rel_var) {
                    annotations
                        .rel_property_projections
                        .insert(plan_ptr(plan), rel_props);
                }
                demand.0.remove(rel_var);
            }
            if target_variable != source_variable {
                demand.0.remove(target_variable);
            }
            demand.identity(source_variable);
            analyze_demand_inner(
                input,
                demand,
                next_walk(has_deferred_ancestor, true, under_opaque_values),
                annotations,
            );
        }
        PhysicalPlan::AdjacencyExistsExec {
            source_variable,
            target_variable,
            input,
            ..
        } => {
            demand.identity(source_variable);
            demand.identity(target_variable);
            analyze_demand_inner(
                input,
                demand,
                next_walk(has_deferred_ancestor, true, under_opaque_values),
                annotations,
            );
        }
        PhysicalPlan::OptionalDegreeExec {
            source_variable,
            alias,
            input,
            ..
        } => {
            demand.0.remove(alias);
            demand.identity(source_variable);
            analyze_demand_inner(
                input,
                demand,
                next_walk(has_deferred_ancestor, true, under_opaque_values),
                annotations,
            );
        }
        PhysicalPlan::NodeColumnLookupExec {
            column,
            variable,
            property,
            node_visibility_predicate,
            input,
            ..
        } => {
            let mut target_demand = demand.clone();
            target_demand.property(variable, property);
            if let Some(pred) = node_visibility_predicate {
                predicate_demand(pred, &mut target_demand);
            }
            if let Some(props) = target_demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
            if let Some(pred) = node_visibility_predicate {
                predicate_demand(pred, &mut demand);
            }
            demand.0.remove(variable);
            demand.whole(column);
            analyze_demand_inner(
                input,
                demand,
                next_walk(has_deferred_ancestor, true, under_opaque_values),
                annotations,
            );
        }
        PhysicalPlan::HashJoinExec {
            left_key,
            right_key,
            left,
            right,
        } => {
            let mut left_demand = demand.clone();
            left_demand.property(&left_key.variable, &left_key.property);
            let mut right_demand = demand;
            right_demand.property(&right_key.variable, &right_key.property);
            analyze_demand_inner(
                left,
                left_demand,
                next_walk(has_deferred_ancestor, true, under_opaque_values),
                annotations,
            );
            analyze_demand_inner(
                right,
                right_demand,
                next_walk(has_deferred_ancestor, true, under_opaque_values),
                annotations,
            );
        }
        PhysicalPlan::UnionAllExec { left, right } => {
            // Each branch has the same output contract as its parent.
            analyze_demand_inner(
                left,
                demand.clone(),
                next_walk(
                    has_deferred_ancestor,
                    prune_project_slots,
                    under_opaque_values,
                ),
                annotations,
            );
            analyze_demand_inner(
                right,
                demand,
                next_walk(
                    has_deferred_ancestor,
                    prune_project_slots,
                    under_opaque_values,
                ),
                annotations,
            );
        }
        PhysicalPlan::NodeCartesianProductExec { left, right } => {
            analyze_demand_inner(
                left,
                demand.clone(),
                next_walk(has_deferred_ancestor, true, under_opaque_values),
                annotations,
            );
            analyze_demand_inner(
                right,
                demand,
                next_walk(has_deferred_ancestor, true, under_opaque_values),
                annotations,
            );
        }
        PhysicalPlan::GraphSeedScan {
            variable,
            node_visibility_predicate,
            ..
        } => {
            if let Some(predicate) = node_visibility_predicate {
                predicate_demand(predicate, &mut demand);
            }
            if let Some(mut props) = demand.projection(variable) {
                props.extend(
                    crate::graph_seed::SCORED_PROPERTIES
                        .iter()
                        .map(|property| (*property).to_string()),
                );
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::VectorIndexScan(scan) => {
            if let Some(predicate) = &scan.node_visibility_predicate {
                predicate_demand(predicate, &mut demand);
            }
            if let Some(props) = demand.projection(&scan.variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::RelationshipSeededNodeScan { variable, .. } => {
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::SeqNodeScan { variable, .. } => {
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::IndexNodeSeek {
            variable, property, ..
        }
        | PhysicalPlan::IndexNodeMultiSeek {
            variable, property, ..
        }
        | PhysicalPlan::IndexNodeRangeSeek {
            variable, property, ..
        }
        | PhysicalPlan::IndexNodeTextSeek {
            variable, property, ..
        } => {
            demand.property(variable, property);
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::IndexNodeCompositeSeek {
            variable,
            predicates,
            ..
        } => {
            for (prop, _) in predicates {
                demand.property(variable, prop);
            }
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::IndexNodeCompositeRangeSeek { variable, seek, .. } => {
            for (prop, _) in &seek.equality_prefix {
                demand.property(variable, prop);
            }
            demand.property(variable, &seek.range_property);
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::IndexNodeUnionSeek {
            variable, branches, ..
        } => {
            for branch in branches {
                demand.property(variable, &branch.property);
            }
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        _ => {}
    }
}

fn compute_graph_match_override(
    program: &GraphMatchProgram,
    demand: &Demand,
    has_deferred_ancestor: bool,
) -> (Option<GraphMatchProjectionOverride>, bool, Demand) {
    let own = program_demand(program);
    let bound: BTreeSet<String> = program
        .introduced
        .iter()
        .chain(program.imports.iter().map(|import| &import.variable))
        .cloned()
        .collect();
    let mut nodes: BTreeSet<String> = program
        .imports
        .iter()
        .filter(|import| import.kind == GraphEntityKind::Node)
        .map(|import| import.variable.clone())
        .collect();
    let mut relationships = BTreeSet::new();
    for step in &program.steps {
        match step {
            GraphMatchStep::Node(node) => {
                nodes.insert(node.variable.clone());
            }
            GraphMatchStep::Expand {
                relationship,
                target,
                min_hops,
                max_hops,
                ..
            } => {
                if let Some(rel) = relationship
                    && *min_hops == 1
                    && *max_hops == 1
                {
                    relationships.insert(rel.clone());
                }
                nodes.insert(target.variable.clone());
            }
            GraphMatchStep::ShortestPath(_) => {}
        }
    }
    for import in &program.imports {
        relationships.remove(&import.variable);
    }
    let mut total = demand.clone();
    total.merge(&own);

    let override_proj = if has_deferred_ancestor {
        let mut projected_nodes = BTreeMap::new();
        for variable in nodes.iter().filter(|v| bound.contains(*v)) {
            if let Some(props) = total.projection(variable) {
                projected_nodes.insert(variable.clone(), props);
            }
        }
        let mut projected_relationships = BTreeMap::new();
        for variable in relationships.iter().filter(|v| bound.contains(*v)) {
            if let Some(props) = total.projection(variable) {
                projected_relationships.insert(variable.clone(), props);
            }
        }
        if projected_nodes != program.projected_nodes
            || projected_relationships != program.projected_relationships
        {
            Some(GraphMatchProjectionOverride {
                projected_nodes,
                projected_relationships,
            })
        } else {
            None
        }
    } else {
        None
    };

    let mut input_demand = Demand(
        total
            .0
            .iter()
            .filter(|(variable, _)| !bound.contains(*variable))
            .map(|(variable, need)| (variable.clone(), need.clone()))
            .collect(),
    );
    for import in &program.imports {
        match import.kind {
            GraphEntityKind::Node => match total.0.get(&import.variable) {
                Some(Need::Whole) => input_demand.whole(&import.column),
                Some(Need::Properties(props)) => {
                    input_demand.identity(&import.column);
                    for prop in props {
                        input_demand.property(&import.column, prop);
                    }
                }
                None => input_demand.identity(&import.column),
            },
            GraphEntityKind::Relationship => input_demand.whole(&import.column),
        }
    }
    let drop_import_column = !has_deferred_ancestor
        && program.hash_join.is_some()
        && matches!(
            program.imports.as_slice(),
            [import]
                if import.kind == GraphEntityKind::Node
                    && import.variable == import.column
                    && !matches!(total.0.get(&import.column), Some(Need::Whole))
        );
    (override_proj, drop_import_column, input_demand)
}

/// Clears `graph_match_drop_import_columns` beneath a `DistinctExec` that is
/// not separated by a `ProjectExec` / `AggregateExec`, because `DistinctExec`
/// compares every `Binding.values` entry implicitly.
fn clear_drop_import_under_distinct(
    plan: &PhysicalPlan,
    under_opaque_values: bool,
    annotations: &mut PlanMemoryAnnotations,
) {
    match plan {
        PhysicalPlan::DistinctExec { input } => {
            clear_drop_import_under_distinct(input, true, annotations);
        }
        PhysicalPlan::ProjectExec { input, .. } | PhysicalPlan::AggregateExec { input, .. } => {
            clear_drop_import_under_distinct(input, false, annotations);
        }
        PhysicalPlan::GraphMatchExec { input, .. } => {
            if under_opaque_values {
                annotations
                    .graph_match_drop_import_columns
                    .remove(&plan_ptr(plan));
            }
            if let Some(input) = input {
                clear_drop_import_under_distinct(input, under_opaque_values, annotations);
            }
        }
        _ => match plan.children() {
            PlanChildren::None => {}
            PlanChildren::Unary(input) => {
                clear_drop_import_under_distinct(input, under_opaque_values, annotations);
            }
            PlanChildren::Binary(left, right) => {
                clear_drop_import_under_distinct(left, under_opaque_values, annotations);
                clear_drop_import_under_distinct(right, under_opaque_values, annotations);
            }
        },
    }
}

/// Returns the single same-name node import column when `input` is a
/// `ProjectExec` with unique output names that passes `import.column` through
/// verbatim (`WITH f`). Shared between `analyze_demand_inner` and
/// `mark_skip_dropped_import_node_values` so demand narrowing and `node_value`
/// skipping never diverge (#2341/#1615).
fn dropped_import_project_column<'a>(
    program: &'a GraphMatchProgram,
    input: &PhysicalPlan,
) -> Option<&'a str> {
    let [import] = program.imports.as_slice() else {
        return None;
    };
    if import.kind != GraphEntityKind::Node || import.variable != import.column {
        return None;
    }
    let PhysicalPlan::ProjectExec { items, .. } = input else {
        return None;
    };
    let unique_names = !items.iter().enumerate().any(|(index, item)| {
        items[..index]
            .iter()
            .any(|previous| previous.name == item.name)
    });
    let passes_import = items.iter().any(|item| {
        item.name == import.column
            && matches!(
                &item.expression,
                ProjectionExpression::Variable { variable } if variable == &import.column
            )
    });
    (unique_names && passes_import).then_some(import.column.as_str())
}

/// Marks `ProjectExec` nodes directly feeding a `GraphMatchExec` in
/// `graph_match_drop_import_columns` so same-name pass-through
/// `Variable { variable }` items skip materializing `node_value` into
/// `Binding.values` when `Binding.nodes` already carries the node slot and no
/// value column shadows it (#2341/#1615).
fn mark_skip_dropped_import_node_values(
    plan: &PhysicalPlan,
    annotations: &mut PlanMemoryAnnotations,
) {
    if let PhysicalPlan::GraphMatchExec {
        program,
        input: Some(input),
    } = plan
        && annotations.graph_match_drop_import_column(plan)
        && let Some(column) = dropped_import_project_column(program, input)
    {
        let retains_slot = annotations
            .project_live_slots(input)
            .is_none_or(|live| live.contains(column));
        if retains_slot {
            SlotValueAnnotation::insert_skip(
                &mut annotations.project_skip_slot_values,
                plan_ptr(input),
                column.to_owned(),
            );
        }
    }
    match plan.children() {
        PlanChildren::None => {}
        PlanChildren::Unary(input) => mark_skip_dropped_import_node_values(input, annotations),
        PlanChildren::Binary(left, right) => {
            mark_skip_dropped_import_node_values(left, annotations);
            mark_skip_dropped_import_node_values(right, annotations);
        }
    }
}

/// Returns `true` when `property` is a plain graph-record property key stored
/// in `NodeRecord.properties` / `RelationshipRecord.properties`, excluding
/// synthetic keys injected by `node_value` / `relationship_value` (`_id`,
/// `labels`, `source_id`, `target_id`, `type`).
fn is_plain_slot_property(property: &str) -> bool {
    !matches!(
        property,
        "_id" | "labels" | "source_id" | "target_id" | "type"
    )
}

/// Extends `project_skip_slot_values` to the `WITH p -> {Sort/Filter/Limit/TopN}* -> Project`
/// pattern (#2341/#1615): when an inner `ProjectExec` passes a graph slot through as
/// `Variable(p) AS p` while retaining `binding.nodes[p]`, and an enclosing `ProjectExec`
/// separated only by `{SortExec, FilterExec, LimitExec, TopNExec}` (none reading `Column(p)`
/// in unrewritable form and none carrying late-materialization `deferred_hydration`) reads
/// `p` solely via `Column(p)` and/or plain `ColumnProperty(p, prop)`, skip materializing
/// `binding.values[p]` at the inner `ProjectExec` and mark the outer `ProjectExec` (plus any
/// intervening `SortExec` / `TopNExec` with plain `ColumnProperty(p, prop)` sort keys) to
/// rewrite them to `Variable(p)` / `Property(p, prop)`.
fn mark_skip_sort_project_node_values(
    plan: &PhysicalPlan,
    annotations: &mut PlanMemoryAnnotations,
) {
    if let PhysicalPlan::ProjectExec {
        items: outer_items,
        input: outer_input,
    } = plan
        && unique_projection_names(outer_items)
        && !annotations
            .project_early_items
            .contains_key(&plan_ptr(plan))
    {
        for item in outer_items {
            let col = match &item.expression {
                ProjectionExpression::Column(col) => col.as_str(),
                ProjectionExpression::ColumnProperty { column, property }
                    if is_plain_slot_property(property) =>
                {
                    column.as_str()
                }
                _ => continue,
            };
            if annotations
                .slot_value_rewrites(plan)
                .is_some_and(|s| s.contains(col))
            {
                continue;
            }
            // Ensure every reference to `col` in the outer projection is rewritable.
            if outer_items
                .iter()
                .any(|other| expr_reads_unrewritable_column(&other.expression, col))
            {
                continue;
            }
            let Some((inner, rewrite_sort_nodes)) =
                find_skippable_inner_project_for_col(outer_input, col, annotations)
            else {
                continue;
            };
            let PhysicalPlan::ProjectExec {
                items: inner_items,
                input: inner_input,
            } = inner
            else {
                continue;
            };
            if !unique_projection_names(inner_items)
                || annotations
                    .project_early_items
                    .contains_key(&plan_ptr(inner))
            {
                continue;
            }
            let passes_var = inner_items.iter().any(|inner_item| {
                inner_item.name == col
                    && matches!(
                        &inner_item.expression,
                        ProjectionExpression::Variable { variable } if variable == col
                    )
            });
            let retains_slot = annotations
                .project_live_slots(inner)
                .is_none_or(|live| live.contains(col));
            if passes_var && retains_slot && cannot_shadow_node_value_column(inner_input, col) {
                SlotValueAnnotation::insert_skip(
                    &mut annotations.project_skip_slot_values,
                    plan_ptr(inner),
                    col.to_owned(),
                );
                SlotValueAnnotation::insert_rewrite(
                    &mut annotations.project_skip_slot_values,
                    plan_ptr(plan),
                    col.to_owned(),
                );
                for sort_ptr in rewrite_sort_nodes {
                    SlotValueAnnotation::insert_rewrite(
                        &mut annotations.project_skip_slot_values,
                        sort_ptr,
                        col.to_owned(),
                    );
                }
            }
        }
    }
    match plan.children() {
        PlanChildren::None => {}
        PlanChildren::Unary(input) => mark_skip_sort_project_node_values(input, annotations),
        PlanChildren::Binary(left, right) => {
            mark_skip_sort_project_node_values(left, annotations);
            mark_skip_sort_project_node_values(right, annotations);
        }
    }
}

fn find_skippable_inner_project_for_col<'a>(
    mut plan: &'a PhysicalPlan,
    col: &str,
    annotations: &PlanMemoryAnnotations,
) -> Option<(&'a PhysicalPlan, Vec<usize>)> {
    let mut saw_order_or_limit = false;
    let mut rewrite_sort_nodes = Vec::new();
    loop {
        match plan {
            PhysicalPlan::SortExec { items, input } => {
                let (blocked, needs_rewrite) = sort_items_check_column(items, col);
                if blocked {
                    return None;
                }
                if needs_rewrite {
                    rewrite_sort_nodes.push(plan_ptr(plan));
                }
                saw_order_or_limit = true;
                plan = input;
            }
            PhysicalPlan::TopNExec { items, input, .. } => {
                if annotations.deferred_hydration.contains_key(&plan_ptr(plan)) {
                    return None;
                }
                let (blocked, needs_rewrite) = sort_items_check_column(items, col);
                if blocked {
                    return None;
                }
                if needs_rewrite {
                    rewrite_sort_nodes.push(plan_ptr(plan));
                }
                saw_order_or_limit = true;
                plan = input;
            }
            PhysicalPlan::LimitExec { input, .. } => {
                if annotations.deferred_hydration.contains_key(&plan_ptr(plan)) {
                    return None;
                }
                saw_order_or_limit = true;
                plan = input;
            }
            PhysicalPlan::FilterExec { predicate, input } => {
                if predicate_reads_column(predicate, col) {
                    return None;
                }
                plan = input;
            }
            PhysicalPlan::ProjectExec { .. } if saw_order_or_limit => {
                return Some((plan, rewrite_sort_nodes));
            }
            _ => return None,
        }
    }
}

fn sort_items_check_column(items: &[SortItem], col: &str) -> (bool, bool) {
    let mut needs_rewrite = false;
    for item in items {
        match &item.key {
            SortKey::Column(name) if name == col => return (true, false),
            SortKey::Expression(ProjectionExpression::ColumnProperty { column, property })
                if column == col && is_plain_slot_property(property) =>
            {
                needs_rewrite = true;
            }
            SortKey::Expression(expr) if expr_reads_column(expr, col) => return (true, false),
            _ => {}
        }
    }
    (false, needs_rewrite)
}

fn expr_reads_unrewritable_column(expr: &ProjectionExpression, col: &str) -> bool {
    match expr {
        ProjectionExpression::Column(c) if c == col => false,
        ProjectionExpression::ColumnProperty { column, property }
            if column == col && is_plain_slot_property(property) =>
        {
            false
        }
        _ => expr_reads_column(expr, col),
    }
}

fn predicate_reads_column(predicate: &Predicate, col: &str) -> bool {
    match predicate {
        Predicate::And(preds) | Predicate::Or(preds) => {
            preds.iter().any(|pred| predicate_reads_column(pred, col))
        }
        Predicate::Not(pred) => predicate_reads_column(pred, col),
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            expr_reads_column(expression, col) || expr_reads_column(value, col)
        }
        Predicate::ExpressionRegexMatch { expression, .. }
        | Predicate::ExpressionIn { expression, .. } => expr_reads_column(expression, col),
        Predicate::ConstantBool(_)
        | Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. }
        | Predicate::IdEq { .. }
        | Predicate::IdNotEq { .. }
        | Predicate::IdCompare { .. }
        | Predicate::IdIn { .. }
        | Predicate::PropertyEq { .. }
        | Predicate::PropertyNotEq { .. }
        | Predicate::PropertyCompare { .. }
        | Predicate::PropertyListContains { .. }
        | Predicate::PropertyListContainsLower { .. }
        | Predicate::PropertyContains { .. }
        | Predicate::PropertyStartsWith { .. }
        | Predicate::PropertyEndsWith { .. }
        | Predicate::PropertyRegexMatch { .. }
        | Predicate::PropertyIsNull { .. }
        | Predicate::PropertyIsNotNull { .. }
        | Predicate::PropertyIn { .. } => false,
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn expr_reads_column(expr: &ProjectionExpression, col: &str) -> bool {
    match expr {
        ProjectionExpression::Column(column)
        | ProjectionExpression::ColumnProperty { column, .. }
        | ProjectionExpression::ColumnDefaultIfNullOrEq { column, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { column, .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { column, .. }
        | ProjectionExpression::Path { column, .. } => column == col,
        ProjectionExpression::CaseColumnSearchRank(rank) => rank.column == col,
        ProjectionExpression::Pattern(pattern) => {
            pattern.columns.iter().any(|c| c == col)
                || pattern
                    .arguments
                    .iter()
                    .map(|(_, argument)| argument)
                    .chain(pattern.seeds.iter().flat_map(|seeds| &seeds.expressions))
                    .any(|child| expr_reads_column(child, col))
        }
        ProjectionExpression::Variable { .. }
        | ProjectionExpression::RelationshipType { .. }
        | ProjectionExpression::Id { .. }
        | ProjectionExpression::Label { .. }
        | ProjectionExpression::RelationshipEndpoint { .. }
        | ProjectionExpression::Property { .. }
        | ProjectionExpression::DatePart { .. }
        | ProjectionExpression::DefaultIfNullOrEq { .. }
        | ProjectionExpression::DefaultIfNull { .. }
        | ProjectionExpression::CasePropertyNotNullOrEq { .. }
        | ProjectionExpression::CasePropertyEqualsRank { .. }
        | ProjectionExpression::CaseLowerPropertyDefault { .. }
        | ProjectionExpression::CaseCoalesceDifferenceFloorZero { .. }
        | ProjectionExpression::CaseEntitySearchRank(_)
        | ProjectionExpression::Literal(_)
        | ProjectionExpression::LocalVariable { .. } => false,
        ProjectionExpression::IsNull { expression, .. } => expr_reads_column(expression, col),
        ProjectionExpression::Coalesce(_)
        | ProjectionExpression::VectorDistance { .. }
        | ProjectionExpression::JsonValue { .. }
        | ProjectionExpression::JsonString { .. }
        | ProjectionExpression::Left { .. }
        | ProjectionExpression::Lower(_)
        | ProjectionExpression::Case { .. }
        | ProjectionExpression::Binary { .. }
        | ProjectionExpression::Not(_)
        | ProjectionExpression::List(_)
        | ProjectionExpression::ListFunction { .. }
        | ProjectionExpression::StringFunction { .. }
        | ProjectionExpression::ListComprehension(_)
        | ProjectionExpression::ListQuantifier(_)
        | ProjectionExpression::ListIndex { .. }
        | ProjectionExpression::ListSlice { .. }
        | ProjectionExpression::Conversion { .. }
        | ProjectionExpression::NumericFunction { .. }
        | ProjectionExpression::Reduce(_)
        | ProjectionExpression::TemporalFunction { .. }
        | ProjectionExpression::PropertyAccess { .. }
        | ProjectionExpression::RelationshipValueEndpoint { .. }
        | ProjectionExpression::MapLiteral(_) => {
            let mut found = false;
            expr.all_children(|child| {
                if expr_reads_column(child, col) {
                    found = true;
                    return false;
                }
                true
            });
            found
        }
    }
}

fn cannot_shadow_node_value_column(plan: &PhysicalPlan, col: &str) -> bool {
    match plan {
        PhysicalPlan::SeqNodeScan { .. }
        | PhysicalPlan::IndexNodeSeek { .. }
        | PhysicalPlan::IndexNodeMultiSeek { .. }
        | PhysicalPlan::IndexNodeUnionSeek { .. }
        | PhysicalPlan::IndexNodeCompositeSeek { .. }
        | PhysicalPlan::IndexNodeCompositeRangeSeek { .. }
        | PhysicalPlan::IndexNodeRangeSeek { .. }
        | PhysicalPlan::IndexNodeTextSeek { .. }
        | PhysicalPlan::SourceSegmentScan { .. }
        | PhysicalPlan::RelationshipSeededNodeScan { .. }
        | PhysicalPlan::NodeCartesianProductExec { .. } => true,
        PhysicalPlan::FilterExec { input, .. }
        | PhysicalPlan::SortExec { input, .. }
        | PhysicalPlan::LimitExec { input, .. }
        | PhysicalPlan::TopNExec { input, .. }
        | PhysicalPlan::AdjacencyExpandExec { input, .. }
        | PhysicalPlan::AdjacencyExistsExec { input, .. } => {
            cannot_shadow_node_value_column(input, col)
        }
        PhysicalPlan::ProjectExec { items, .. } => items.iter().all(|item| item.name != col),
        PhysicalPlan::NodeProjectionScanExec { items, .. } => {
            items.iter().all(|item| item.name != col)
        }
        _ => false,
    }
}

fn program_demand(program: &GraphMatchProgram) -> Demand {
    fn node(node: &GraphMatchNode, demand: &mut Demand) {
        demand.identity(&node.variable);
        for property in node.properties.keys() {
            demand.property(&node.variable, property);
        }
    }
    let mut demand = Demand::default();
    for step in &program.steps {
        match step {
            GraphMatchStep::Node(pattern) => node(pattern, &mut demand),
            GraphMatchStep::Expand {
                source,
                relationship,
                properties,
                min_hops,
                max_hops,
                target,
                hop_predicate,
                ..
            } => {
                demand.identity(source);
                let bounded = *min_hops != 1 || *max_hops != 1;
                if bounded {
                    if let Some(hp) = hop_predicate {
                        let mut hop_demand = Demand::default();
                        predicate_demand(hp, &mut hop_demand);
                        if let Some(relationship) = relationship {
                            hop_demand.0.remove(relationship);
                        }
                        demand.merge(&hop_demand);
                    }
                } else {
                    if let Some(relationship) = relationship {
                        demand.identity(relationship);
                        for property in properties.keys() {
                            demand.property(relationship, property);
                        }
                    }
                    if let Some(hp) = hop_predicate {
                        predicate_demand(hp, &mut demand);
                    }
                }
                node(target, &mut demand);
            }
            GraphMatchStep::ShortestPath(step) => {
                demand.identity(&step.source);
                demand.identity(&step.target);
                demand.whole(&step.path);
            }
        }
    }
    if let Some(predicate) = &program.predicate {
        predicate_demand(predicate, &mut demand);
    }
    for branch in &program.seeded_union {
        demand.merge(&program_demand(branch));
    }
    demand
}

fn sort_items_demand(items: &[SortItem], demand: &mut Demand) {
    for item in items {
        match &item.key {
            SortKey::Property { variable, property } => demand.property(variable, property),
            SortKey::Id { variable } => demand.identity(variable),
            SortKey::Expression(expr) => expression_demand(expr, demand),
            SortKey::Column(column) => demand.whole(column),
        }
    }
}

fn aggregate_demand(function: AggregateFunction, target: &AggregateTarget, demand: &mut Demand) {
    match target {
        AggregateTarget::All => {}
        AggregateTarget::Variable(variable) if function == AggregateFunction::Count => {
            demand.identity(variable);
        }
        AggregateTarget::Variable(variable) | AggregateTarget::Column(variable) => {
            demand.whole(variable);
        }
        AggregateTarget::ColumnProperty { column, .. } => demand.whole(column),
        AggregateTarget::Property { variable, property } => demand.property(variable, property),
        AggregateTarget::Ranked {
            document_id, score, ..
        } => {
            demand.whole(document_id);
            demand.whole(score);
        }
        AggregateTarget::Expression(expr) => expression_demand(expr, demand),
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn predicate_demand(predicate: &Predicate, demand: &mut Demand) {
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => {
            for pred in predicates {
                predicate_demand(pred, demand);
            }
        }
        Predicate::Not(pred) => predicate_demand(pred, demand),
        Predicate::ConstantBool(_) => {}
        Predicate::RelationshipExists { variable, .. } => demand.identity(variable),
        Predicate::BoundRelationshipExists {
            source_variable,
            target_variable,
            ..
        } => {
            demand.identity(source_variable);
            demand.identity(target_variable);
        }
        Predicate::IdEq { variable, .. }
        | Predicate::IdNotEq { variable, .. }
        | Predicate::IdCompare { variable, .. }
        | Predicate::IdIn { variable, .. } => demand.identity(variable),
        Predicate::PropertyEq {
            variable, property, ..
        }
        | Predicate::PropertyNotEq {
            variable, property, ..
        }
        | Predicate::PropertyCompare {
            variable, property, ..
        }
        | Predicate::PropertyListContains {
            variable, property, ..
        }
        | Predicate::PropertyListContainsLower {
            variable, property, ..
        }
        | Predicate::PropertyContains {
            variable, property, ..
        }
        | Predicate::PropertyStartsWith {
            variable, property, ..
        }
        | Predicate::PropertyEndsWith {
            variable, property, ..
        }
        | Predicate::PropertyRegexMatch {
            variable, property, ..
        }
        | Predicate::PropertyIsNull { variable, property }
        | Predicate::PropertyIsNotNull { variable, property }
        | Predicate::PropertyIn {
            variable, property, ..
        } => demand.property(variable, property),
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value } => {
            if let (
                ProjectionExpression::Variable { variable: left },
                ProjectionExpression::Variable { variable: right },
            ) = (expression, value)
            {
                demand.identity(left);
                demand.identity(right);
            } else {
                expression_demand(expression, demand);
                expression_demand(value, demand);
            }
        }
        Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            expression_demand(expression, demand);
            expression_demand(value, demand);
        }
        Predicate::ExpressionRegexMatch { expression, .. }
        | Predicate::ExpressionIn { expression, .. } => expression_demand(expression, demand),
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn expression_demand(expression: &ProjectionExpression, demand: &mut Demand) {
    match expression {
        ProjectionExpression::Variable { variable }
        | ProjectionExpression::RelationshipType { variable } => demand.whole(variable),
        ProjectionExpression::Column(column)
        | ProjectionExpression::ColumnProperty { column, .. }
        | ProjectionExpression::ColumnDefaultIfNullOrEq { column, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { column, .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { column, .. }
        | ProjectionExpression::Path { column, .. } => demand.whole(column),
        ProjectionExpression::CaseColumnSearchRank(rank) => demand.whole(&rank.column),
        ProjectionExpression::Id { variable } | ProjectionExpression::Label { variable, .. } => {
            demand.identity(variable);
        }
        ProjectionExpression::RelationshipEndpoint {
            variable,
            endpoints,
            ..
        } => {
            demand.identity(variable);
            for node in endpoints.iter().flatten() {
                demand.whole(node);
            }
        }
        ProjectionExpression::Property { variable, property }
        | ProjectionExpression::DatePart {
            variable, property, ..
        }
        | ProjectionExpression::DefaultIfNullOrEq {
            variable, property, ..
        }
        | ProjectionExpression::DefaultIfNull {
            variable, property, ..
        }
        | ProjectionExpression::CasePropertyNotNullOrEq {
            variable, property, ..
        }
        | ProjectionExpression::CasePropertyEqualsRank {
            variable, property, ..
        }
        | ProjectionExpression::CaseLowerPropertyDefault {
            variable, property, ..
        } => demand.property(variable, property),
        ProjectionExpression::CaseCoalesceDifferenceFloorZero { variable, terms } => {
            demand.identity(variable);
            for term in terms {
                demand.property(variable, &term.property);
            }
        }
        ProjectionExpression::CaseEntitySearchRank(rank) => {
            demand.property(&rank.variable, &rank.name_property);
            demand.property(&rank.variable, &rank.aliases_property);
        }
        ProjectionExpression::Literal(_) | ProjectionExpression::LocalVariable { .. } => {}
        ProjectionExpression::Pattern(pattern) => {
            for name in pattern.graph_variables.iter().chain(&pattern.columns) {
                demand.whole(name);
            }
            for argument in pattern
                .arguments
                .iter()
                .map(|(_, argument)| argument)
                .chain(pattern.seeds.iter().flat_map(|seeds| &seeds.expressions))
            {
                expression_demand(argument, demand);
            }
        }
        ProjectionExpression::IsNull {
            expression: inner, ..
        } => match inner.as_ref() {
            ProjectionExpression::Variable { variable } => demand.identity(variable),
            other => expression_demand(other, demand),
        },
        ProjectionExpression::Binary {
            left,
            op: hawdb_plan_cypher::ScalarBinaryOp::Eq | hawdb_plan_cypher::ScalarBinaryOp::NotEq,
            right,
        } if let (
            ProjectionExpression::Variable { variable: left },
            ProjectionExpression::Variable { variable: right },
        ) = (left.as_ref(), right.as_ref()) =>
        {
            demand.identity(left);
            demand.identity(right);
        }
        ProjectionExpression::Binary {
            left,
            op: hawdb_plan_cypher::ScalarBinaryOp::In,
            right,
        } if let (
            ProjectionExpression::Variable { variable },
            ProjectionExpression::List(items),
        ) = (left.as_ref(), right.as_ref())
            && items.iter().all(|item| {
                matches!(
                    item,
                    ProjectionExpression::Variable { .. }
                        | ProjectionExpression::Literal(hawdb_core::Value::Null)
                )
            }) =>
        {
            demand.identity(variable);
            for item in items {
                if let ProjectionExpression::Variable { variable } = item {
                    demand.identity(variable);
                }
            }
        }
        ProjectionExpression::Coalesce(_)
        | ProjectionExpression::VectorDistance { .. }
        | ProjectionExpression::JsonValue { .. }
        | ProjectionExpression::JsonString { .. }
        | ProjectionExpression::Left { .. }
        | ProjectionExpression::Lower(_)
        | ProjectionExpression::Case { .. }
        | ProjectionExpression::Binary { .. }
        | ProjectionExpression::Not(_)
        | ProjectionExpression::List(_)
        | ProjectionExpression::ListFunction { .. }
        | ProjectionExpression::StringFunction { .. }
        | ProjectionExpression::ListComprehension(_)
        | ProjectionExpression::ListQuantifier(_)
        | ProjectionExpression::ListIndex { .. }
        | ProjectionExpression::ListSlice { .. }
        | ProjectionExpression::Conversion { .. }
        | ProjectionExpression::NumericFunction { .. }
        | ProjectionExpression::Reduce(_)
        | ProjectionExpression::TemporalFunction { .. }
        | ProjectionExpression::PropertyAccess { .. }
        | ProjectionExpression::RelationshipValueEndpoint { .. }
        | ProjectionExpression::MapLiteral(_) => {
            expression.all_children(|child| {
                expression_demand(child, demand);
                true
            });
        }
    }
}

// ---------------------------------------------------------------------------
// Guaranteed ordering analysis for streaming DistinctExec & AggregateExec
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum OrderedKey {
    Column(String),
    Property(String, String),
    Id(String),
}

fn canonical_ordered_key(key: &SortKey) -> Option<OrderedKey> {
    match key {
        SortKey::Column(col) => Some(OrderedKey::Column(col.clone())),
        SortKey::Property { variable, property } => {
            Some(OrderedKey::Property(variable.clone(), property.clone()))
        }
        SortKey::Id { variable } => Some(OrderedKey::Id(variable.clone())),
        SortKey::Expression(ProjectionExpression::Column(col)) => {
            Some(OrderedKey::Column(col.clone()))
        }
        SortKey::Expression(ProjectionExpression::Property { variable, property }) => {
            Some(OrderedKey::Property(variable.clone(), property.clone()))
        }
        SortKey::Expression(ProjectionExpression::Id { variable }) => {
            Some(OrderedKey::Id(variable.clone()))
        }
        SortKey::Expression(_) => None,
    }
}

fn projection_ordered_key(expr: &ProjectionExpression) -> Option<OrderedKey> {
    match expr {
        ProjectionExpression::Column(col) => Some(OrderedKey::Column(col.clone())),
        ProjectionExpression::Property { variable, property } => {
            Some(OrderedKey::Property(variable.clone(), property.clone()))
        }
        ProjectionExpression::Id { variable } => Some(OrderedKey::Id(variable.clone())),
        _ => None,
    }
}

fn unique_projection_names(items: &[Projection]) -> bool {
    if items.len() <= 16 {
        for (i, item) in items.iter().enumerate() {
            if items[..i].iter().any(|prev| prev.name == item.name) {
                return false;
            }
        }
        return true;
    }
    let mut names = HashSet::with_capacity(items.len());
    items.iter().all(|item| names.insert(item.name.as_str()))
}

/// Returns the prefix of keys on which `plan`'s output stream is guaranteed to
/// group identical `Value`s contiguously (either ascending or descending).
fn guaranteed_ordering(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
) -> Vec<OrderedKey> {
    match plan {
        PhysicalPlan::SortExec { items, .. } | PhysicalPlan::TopNExec { items, .. } => {
            let mut keys = Vec::new();
            for item in items {
                let Some(key) = canonical_ordered_key(&item.key) else {
                    break;
                };
                keys.push(key);
            }
            keys
        }
        PhysicalPlan::IndexNodeRangeSeek {
            variable,
            label,
            property,
            ..
        } => {
            if let Some(label_id) = catalog.label_id(label)
                && catalog
                    .property_index_id_with_kind(label_id, property, IndexKind::Range)
                    .is_some()
                && store.supports_ordered_node_range(label_id, property)
            {
                vec![OrderedKey::Property(variable.clone(), property.clone())]
            } else {
                Vec::new()
            }
        }
        PhysicalPlan::NodeProjectionScanExec {
            variable,
            label,
            access: NodeProjectionAccess::PropertyRange { property, .. },
            items,
            ..
        } => {
            let is_ordered = catalog.label_id(label).is_some_and(|label_id| {
                catalog
                    .property_index_id_with_kind(label_id, property, IndexKind::Range)
                    .is_some()
                    && store.supports_ordered_node_range(label_id, property)
            });
            if !is_ordered {
                return Vec::new();
            }
            if items.is_empty() {
                vec![OrderedKey::Property(variable.clone(), property.clone())]
            } else if unique_projection_names(items) {
                items
                    .iter()
                    .find(|item| {
                        matches!(
                            &item.expression,
                            ProjectionExpression::Property { variable: v, property: p }
                                if v == variable && p == property
                        )
                    })
                    .map(|item| vec![OrderedKey::Column(item.name.clone())])
                    .unwrap_or_default()
            } else {
                Vec::new()
            }
        }
        PhysicalPlan::NodeProjectionScanExec {
            variable,
            access: NodeProjectionAccess::CompositeOrdered { seek },
            items,
            ..
        } if seek.equality_prefix.len().checked_add(2) == Some(seek.index_properties.len())
            && unique_projection_names(items) =>
        {
            let mut ordering = Vec::new();
            for prop in &seek.index_properties[seek.equality_prefix.len()..] {
                let key = if items.is_empty() {
                    OrderedKey::Property(variable.clone(), prop.clone())
                } else if let Some(item) = items.iter().find(|item| {
                    matches!(
                        &item.expression,
                        ProjectionExpression::Property { variable: v, property: p }
                            if v == variable && p == prop
                    )
                }) {
                    OrderedKey::Column(item.name.clone())
                } else {
                    break;
                };
                ordering.push(key);
            }
            ordering
        }
        PhysicalPlan::FilterExec { input, .. }
        | PhysicalPlan::LimitExec { input, .. }
        | PhysicalPlan::DistinctExec { input } => guaranteed_ordering(input, catalog, store),
        PhysicalPlan::ProjectExec { items, input } => {
            if !unique_projection_names(items) {
                return Vec::new();
            }
            let input_order = guaranteed_ordering(input, catalog, store);
            let mut output_order = Vec::new();
            for key in input_order {
                // Map input ordering key to a projected column if present.
                if let Some(item) = items
                    .iter()
                    .find(|item| projection_ordered_key(&item.expression).as_ref() == Some(&key))
                {
                    output_order.push(OrderedKey::Column(item.name.clone()));
                } else if matches!(key, OrderedKey::Property(_, _) | OrderedKey::Id(_)) {
                    output_order.push(key);
                } else {
                    break;
                }
            }
            output_order
        }
        _ => Vec::new(),
    }
}

/// Output column names emitted by `plan` when known statically and uniquely.
fn known_output_columns(plan: &PhysicalPlan) -> Option<Vec<String>> {
    match plan {
        PhysicalPlan::ProjectExec { items, .. } if unique_projection_names(items) => {
            Some(items.iter().map(|i| i.name.clone()).collect())
        }
        PhysicalPlan::NodeProjectionScanExec { items, .. }
            if !items.is_empty() && unique_projection_names(items) =>
        {
            Some(items.iter().map(|i| i.name.clone()).collect())
        }
        PhysicalPlan::FilterExec { input, .. }
        | PhysicalPlan::SortExec { input, .. }
        | PhysicalPlan::TopNExec { input, .. }
        | PhysicalPlan::LimitExec { input, .. }
        | PhysicalPlan::DistinctExec { input } => known_output_columns(input),
        _ => None,
    }
}

fn ordering_covers_keys(ordering: &[OrderedKey], required: &[OrderedKey]) -> bool {
    if required.is_empty() || ordering.len() < required.len() {
        return false;
    }
    let req_set: BTreeSet<&OrderedKey> = required.iter().collect();
    if req_set.len() != required.len() {
        return false;
    }
    let prefix: BTreeSet<&OrderedKey> = ordering.iter().take(required.len()).collect();
    prefix == req_set
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn analyze_ordering(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    annotations: &mut PlanMemoryAnnotations,
) {
    match plan {
        PhysicalPlan::DistinctExec { input } => {
            if let Some(cols) = known_output_columns(input) {
                let required: Vec<OrderedKey> = cols.into_iter().map(OrderedKey::Column).collect();
                let ordering = guaranteed_ordering(input, catalog, store);
                if ordering_covers_keys(&ordering, &required) {
                    annotations.ordered_distinct.insert(plan_ptr(plan));
                }
            }
            analyze_ordering(input, catalog, store, annotations);
        }
        PhysicalPlan::AggregateExec {
            group_keys,
            items,
            graph_keys,
            input,
        } => {
            let bounded_per_group_state = items.iter().all(|item| {
                !item.distinct
                    && item.function != hawdb_plan_cypher::AggregateFunction::Collect
                    && !matches!(
                        item.target,
                        hawdb_plan_cypher::AggregateTarget::Ranked { .. }
                    )
            });
            if !group_keys.is_empty()
                && matches!(graph_keys, GraphGroupKeys::Values)
                && bounded_per_group_state
            {
                let required: Option<Vec<OrderedKey>> = group_keys
                    .iter()
                    .map(|k| projection_ordered_key(&k.expression))
                    .collect();
                if let Some(required) = required {
                    let ordering = guaranteed_ordering(input, catalog, store);
                    if ordering_covers_keys(&ordering, &required) {
                        annotations.ordered_aggregate.insert(plan_ptr(plan));
                    }
                }
            }
            analyze_ordering(input, catalog, store, annotations);
        }
        _ => match plan.children() {
            PlanChildren::None => {}
            PlanChildren::Unary(input) => analyze_ordering(input, catalog, store, annotations),
            PlanChildren::Binary(left, right) => {
                analyze_ordering(left, catalog, store, annotations);
                analyze_ordering(right, catalog, store, annotations);
            }
        },
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod stacksafe_tests {
    use super::*;

    #[test]
    fn deep_filter_analyze_demand_survives_256k_stack() {
        const DEPTH: usize = 500;
        let mut plan = PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Item".into(),
        };
        for _ in 0..DEPTH {
            plan = PhysicalPlan::FilterExec {
                predicate: Predicate::PropertyIsNotNull {
                    variable: "n".into(),
                    property: "id".into(),
                },
                input: Box::new(plan),
            };
        }
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let mut annotations = PlanMemoryAnnotations::default();
                analyze_demand(&plan, Demand::default(), false, false, &mut annotations);
                assert!(annotations
                    .node_property_projections
                    .contains_key(&plan_ptr(
                        std::iter::successors(Some(&plan), |node| match node {
                            PhysicalPlan::FilterExec { input, .. } => Some(input.as_ref()),
                            _ => None,
                        })
                        .last()
                        .unwrap()
                    )));
                let mut cur = Some(plan);
                while let Some(node) = cur.take() {
                    if let PhysicalPlan::FilterExec { input, .. } = node {
                        cur = Some(*input);
                    }
                }
            })
            .unwrap();
        handle.join().unwrap();
    }
}

#[cfg(test)]
mod slot_group_key_demand_tests {
    use super::*;

    #[test]
    fn aggregate_with_slot_group_keys_forwards_only_upper_demand_to_input_scan() {
        let scan = PhysicalPlan::SeqNodeScan {
            variable: "f".into(),
            label: "Person".into(),
        };
        let make_plan =
            |graph_keys, return_expr, group_keys: Vec<(&str, &str)>| PhysicalPlan::ProjectExec {
                items: vec![Projection {
                    expression: return_expr,
                    name: "out".into(),
                }],
                input: Box::new(PhysicalPlan::AggregateExec {
                    group_keys: group_keys
                        .into_iter()
                        .map(|(expr, name)| Projection {
                            expression: ProjectionExpression::Variable {
                                variable: expr.into(),
                            },
                            name: name.into(),
                        })
                        .collect(),
                    items: Vec::new(),
                    graph_keys,
                    input: Box::new(scan.clone()),
                }),
            };

        // Identity-only `WITH DISTINCT f` projects scan to `{}` (not Whole).
        let distinct_plan = make_plan(
            GraphGroupKeys::DistinctSlots,
            ProjectionExpression::Id {
                variable: "f".into(),
            },
            vec![("f", "f")],
        );
        let mut annotations = PlanMemoryAnnotations::default();
        analyze_demand(
            &distinct_plan,
            Demand::default(),
            false,
            false,
            &mut annotations,
        );
        let PhysicalPlan::ProjectExec { input: agg, .. } = &distinct_plan else {
            unreachable!();
        };
        let PhysicalPlan::AggregateExec { input: inner, .. } = agg.as_ref() else {
            unreachable!();
        };
        assert_eq!(
            annotations.node_property_projections.get(&plan_ptr(inner)),
            Some(&BTreeSet::new())
        );

        // Property read `WITH f AS g RETURN g.name` forwards `{name}` onto `f`.
        let renamed_plan = make_plan(
            GraphGroupKeys::Slots,
            ProjectionExpression::Property {
                variable: "g".into(),
                property: "name".into(),
            },
            vec![("f", "g")],
        );
        let mut annotations = PlanMemoryAnnotations::default();
        analyze_demand(
            &renamed_plan,
            Demand::default(),
            false,
            false,
            &mut annotations,
        );
        let PhysicalPlan::ProjectExec { input: agg, .. } = &renamed_plan else {
            unreachable!();
        };
        let PhysicalPlan::AggregateExec { input: inner, .. } = agg.as_ref() else {
            unreachable!();
        };
        assert_eq!(
            annotations.node_property_projections.get(&plan_ptr(inner)),
            Some(&BTreeSet::from(["name".to_string()]))
        );

        // `GraphGroupKeys::Values` outputs maps and must keep `Whole` (no projection).
        let values_plan = make_plan(
            GraphGroupKeys::Values,
            ProjectionExpression::Id {
                variable: "f".into(),
            },
            vec![("f", "f")],
        );
        let mut annotations = PlanMemoryAnnotations::default();
        analyze_demand(
            &values_plan,
            Demand::default(),
            false,
            false,
            &mut annotations,
        );
        let PhysicalPlan::ProjectExec { input: agg, .. } = &values_plan else {
            unreachable!();
        };
        let PhysicalPlan::AggregateExec { input: inner, .. } = agg.as_ref() else {
            unreachable!();
        };
        assert_eq!(
            annotations.node_property_projections.get(&plan_ptr(inner)),
            None
        );
    }

    #[test]
    fn deferred_hydration_borrows_all_missing_and_moves_empty_target_map() {
        use std::borrow::Cow;
        let requested = BTreeSet::from(["name".to_string(), "city".to_string()]);
        let empty = std::collections::BTreeMap::new();
        let all_missing = missing_properties(&empty, &requested);
        assert!(matches!(all_missing, Cow::Borrowed(_)));
        assert_eq!(all_missing.as_ref(), &requested);

        let partial = std::collections::BTreeMap::from([(
            "name".to_string(),
            hawdb_core::Value::String("alice".into()),
        )]);
        let subset = missing_properties(&partial, &requested);
        assert!(matches!(subset, Cow::Owned(_)));
        assert_eq!(subset.as_ref(), &BTreeSet::from(["city".to_string()]));

        let full = std::collections::BTreeMap::from([
            (
                "name".to_string(),
                hawdb_core::Value::String("alice".into()),
            ),
            ("city".to_string(), hawdb_core::Value::String("sf".into())),
        ]);
        assert!(missing_properties(&full, &requested).is_empty());

        let mut dst = std::collections::BTreeMap::new();
        let src = std::collections::BTreeMap::from([("a".to_string(), hawdb_core::Value::Int(1))]);
        let src_first_ptr = src.get("a").unwrap() as *const hawdb_core::Value;
        merge_hydrated_properties(&mut dst, src);
        assert_eq!(
            dst.get("a").unwrap() as *const hawdb_core::Value,
            src_first_ptr
        );

        merge_hydrated_properties(
            &mut dst,
            std::collections::BTreeMap::from([("b".to_string(), hawdb_core::Value::Int(2))]),
        );
        assert_eq!(dst.get("a"), Some(&hawdb_core::Value::Int(1)));
        assert_eq!(dst.get("b"), Some(&hawdb_core::Value::Int(2)));
    }
}

#[cfg(test)]
mod deferred_hydration_dedup_tests {
    use super::*;
    use crate::binding::Binding;
    use crate::memory_ledger::{QueryMemoryClass, QueryMemoryLedger};
    use crate::pipeline::BindingBatch;
    use crate::store::{
        PrunedNodeScan, PrunedRelationshipScan, ScanControl, SourceScanCandidateRow,
        SourceScanCandidateVisit, SourceScanReadLimits,
    };
    use hawdb_core::{LabelId, RelTypeId, Value};
    use hawdb_plan_cypher::CompositeRangeSeek;
    use hawdb_storage_contracts::adjacency::AdjacencyDirection;
    use hawdb_storage_contracts::mutation::PropertyFilter;
    use hawdb_storage_contracts::projection::ProjectedGraphDefinition;
    use hawdb_storage_contracts::scan::{ScanPredicate, ScanPruningReport};
    use hawdb_storage_contracts::RelRecord;
    use std::cell::Cell;
    use std::num::NonZeroUsize;

    struct CountingNodeStore {
        nodes: Vec<NodeRecord>,
        projected_reads: Cell<usize>,
        direct_calls: Cell<usize>,
        direct_fusion: bool,
        last_admitted_bytes: Cell<usize>,
    }

    impl CountingNodeStore {
        fn new(nodes: Vec<NodeRecord>) -> Self {
            Self {
                nodes,
                projected_reads: Cell::new(0),
                direct_calls: Cell::new(0),
                direct_fusion: false,
                last_admitted_bytes: Cell::new(0),
            }
        }
    }

    impl GraphExecutionRead for CountingNodeStore {
        fn is_out_of_core(&self) -> bool {
            false
        }
        fn node_owned(&self, id: NodeId) -> Result<Option<NodeRecord>> {
            Ok(self.nodes.iter().find(|n| n.id == id).cloned())
        }
        fn projected_node_owned_admitted(
            &self,
            id: NodeId,
            label_ids: Option<&[LabelId]>,
            required_properties: &BTreeSet<String>,
            admit: &mut dyn FnMut(usize) -> Result<()>,
        ) -> Result<Option<ProjectedNodeRecord>> {
            let Some(node) = self.nodes.iter().find(|n| n.id == id) else {
                return Ok(None);
            };
            if !crate::predicate::node_matches_label_pattern(node, label_ids) {
                return Ok(None);
            }
            self.projected_reads.set(self.projected_reads.get() + 1);
            let bytes = hawdb_core::ids::projected_node_allocation_bytes(node, required_properties);
            self.last_admitted_bytes.set(bytes);
            admit(bytes)?;
            Ok(Some(hawdb_core::ids::project_node_record_ref(
                node,
                required_properties,
            )))
        }
        fn visit_projected_node_properties_admitted(
            &self,
            id: NodeId,
            label_ids: Option<&[LabelId]>,
            required_properties: &BTreeSet<String>,
            admit: &mut dyn FnMut(usize) -> Result<()>,
            consumer: &mut dyn FnMut(String, hawdb_core::Value),
        ) -> Result<Option<()>> {
            if !self.direct_fusion {
                let Some(projected) =
                    self.projected_node_owned_admitted(id, label_ids, required_properties, admit)?
                else {
                    return Ok(None);
                };
                for (key, value) in projected.properties {
                    consumer(key, value);
                }
                return Ok(Some(()));
            }
            let Some(node) = self.nodes.iter().find(|n| n.id == id) else {
                return Ok(None);
            };
            if !crate::predicate::node_matches_label_pattern(node, label_ids) {
                return Ok(None);
            }
            self.direct_calls.set(self.direct_calls.get() + 1);
            let bytes = hawdb_core::ids::projected_node_allocation_bytes(node, required_properties);
            self.last_admitted_bytes.set(bytes);
            admit(bytes)?;
            for key in required_properties {
                if let Some(value) = node.properties.get(key) {
                    consumer(key.clone(), value.clone());
                }
            }
            Ok(Some(()))
        }
        fn scan_nodes_borrowed<'a>(
            &'a self,
            _: Option<LabelId>,
        ) -> Box<dyn Iterator<Item = &'a NodeRecord> + 'a> {
            unreachable!()
        }
        fn node_count_for_label(&self, _: Option<LabelId>) -> usize {
            self.nodes.len()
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
            _: Option<&RuntimeTaskContext>,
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

    fn person_node(id: u64, first: &str, last: &str) -> NodeRecord {
        NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([
                ("first".to_string(), Value::String(first.into())),
                ("last".to_string(), Value::String(last.into())),
            ]),
        }
    }

    fn stub_binding(entries: Vec<(&str, u64, BTreeMap<String, Value>)>) -> Binding {
        let mut binding = Binding::values(BTreeMap::new());
        for (var, id, props) in entries {
            binding.nodes.insert(
                var.to_string(),
                NodeRecord {
                    id: NodeId(id),
                    labels: BTreeSet::from([LabelId(1)]),
                    properties: props,
                },
            );
        }
        binding
    }

    fn make_batch(rows: Vec<Binding>) -> BindingBatch {
        let mut batch = BindingBatch::with_capacity(rows.len());
        for row in rows {
            batch.push(row);
        }
        batch
    }

    #[test]
    fn small_str_set_inline_boundary_dedup_and_heap_promotion() {
        let mut set = SmallStrSet::new();
        assert!(!set.contains("v0"));
        assert!(matches!(set, SmallStrSet::Inline { len: 0, .. }));

        let names = ["v0", "v1", "v2", "v3", "v4", "v5", "v6", "v7", "v8"];
        for (idx, name) in names[..8].iter().enumerate() {
            assert!(set.insert(name));
            assert!(!set.insert(name));
            assert!(set.contains(name));
            assert!(matches!(set, SmallStrSet::Inline { len, .. } if len == idx + 1));
        }
        assert!(set.insert(names[8]));
        assert!(matches!(set, SmallStrSet::Heap(_)));
        assert!(!set.insert(names[8]));
        for name in &names {
            assert!(set.contains(name));
        }
        assert!(!set.contains("missing"));
    }

    #[test]
    fn unique_projection_names_handles_inline_and_hash_paths() {
        let make = |n: usize, dup: Option<(usize, usize)>| {
            (0..n)
                .map(|i| {
                    let name_idx = dup
                        .and_then(|(from, to)| (i == to).then_some(from))
                        .unwrap_or(i);
                    Projection {
                        expression: ProjectionExpression::Column(format!("c{name_idx}")),
                        name: format!("c{name_idx}"),
                    }
                })
                .collect::<Vec<_>>()
        };
        assert!(unique_projection_names(&make(16, None)));
        assert!(!unique_projection_names(&make(16, Some((2, 15)))));
        assert!(unique_projection_names(&make(17, None)));
        assert!(!unique_projection_names(&make(17, Some((3, 16)))));
    }

    #[test]
    fn hydrate_deferred_batch_dedup_exact_key_missing_and_oom_safe() {
        let catalog = Catalog::default();
        let store = CountingNodeStore::new(vec![
            person_node(1, "Ada", "Lovelace"),
            person_node(2, "Grace", "Hopper"),
        ]);
        let props = BTreeSet::from(["first".to_string(), "last".to_string()]);
        let hydration = DeferredHydration {
            nodes: BTreeMap::from([("f".to_string(), Some(props.clone()))]),
            ..DeferredHydration::default()
        };

        // 1. Repeated node_id with identical missing_props hits cache (1 read for 4 rows).
        let budget = NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "test", budget);
        let mut batch = make_batch(vec![
            stub_binding(vec![("f", 1, BTreeMap::new())]),
            stub_binding(vec![("f", 1, BTreeMap::new())]),
            stub_binding(vec![("f", 1, BTreeMap::new())]),
            stub_binding(vec![("f", 1, BTreeMap::new())]),
        ]);
        hydrate_deferred_batch(&mut batch, &hydration, &catalog, &store, &account, None).unwrap();
        assert_eq!(store.projected_reads.get(), 1);
        assert_eq!(account.used_bytes(), 0);
        for row in batch.iter() {
            let f = row.nodes.get("f").unwrap();
            assert_eq!(
                f.properties.get("first"),
                Some(&Value::String("Ada".into()))
            );
            assert_eq!(
                f.properties.get("last"),
                Some(&Value::String("Lovelace".into()))
            );
        }

        // 2. Differing preloaded props for the same node_id must never under-hydrate;
        //    replacing the cache entry with the wider set serves the subsequent matching row.
        store.projected_reads.set(0);
        let mut mixed = make_batch(vec![
            stub_binding(vec![(
                "f",
                1,
                BTreeMap::from([("first".to_string(), Value::String("Ada".into()))]),
            )]),
            stub_binding(vec![("f", 1, BTreeMap::new())]),
            stub_binding(vec![("f", 1, BTreeMap::new())]),
        ]);
        hydrate_deferred_batch(&mut mixed, &hydration, &catalog, &store, &account, None).unwrap();
        assert_eq!(store.projected_reads.get(), 2);
        assert_eq!(account.used_bytes(), 0);
        for row in mixed.iter() {
            let f = row.nodes.get("f").unwrap();
            assert_eq!(
                f.properties.get("first"),
                Some(&Value::String("Ada".into()))
            );
            assert_eq!(
                f.properties.get("last"),
                Some(&Value::String("Lovelace".into()))
            );
        }

        // 3. Distinct variables referencing the same node_id have distinct var_idx keys.
        store.projected_reads.set(0);
        let two_vars = DeferredHydration {
            nodes: BTreeMap::from([
                ("a".to_string(), Some(props.clone())),
                ("b".to_string(), Some(props.clone())),
            ]),
            ..DeferredHydration::default()
        };
        let mut two_var_batch = make_batch(vec![
            stub_binding(vec![("a", 1, BTreeMap::new()), ("b", 1, BTreeMap::new())]),
            stub_binding(vec![("a", 1, BTreeMap::new()), ("b", 1, BTreeMap::new())]),
        ]);
        hydrate_deferred_batch(
            &mut two_var_batch,
            &two_vars,
            &catalog,
            &store,
            &account,
            None,
        )
        .unwrap();
        assert_eq!(store.projected_reads.get(), 2);
        assert_eq!(account.used_bytes(), 0);

        // 4. Empty missing_props skips store and cache entirely.
        store.projected_reads.set(0);
        let mut already_hydrated = make_batch(vec![
            stub_binding(vec![(
                "f",
                1,
                BTreeMap::from([
                    ("first".to_string(), Value::String("Ada".into())),
                    ("last".to_string(), Value::String("Lovelace".into())),
                ]),
            )]),
            stub_binding(vec![(
                "f",
                1,
                BTreeMap::from([
                    ("first".to_string(), Value::String("Ada".into())),
                    ("last".to_string(), Value::String("Lovelace".into())),
                ]),
            )]),
        ]);
        hydrate_deferred_batch(
            &mut already_hydrated,
            &hydration,
            &catalog,
            &store,
            &account,
            None,
        )
        .unwrap();
        assert_eq!(store.projected_reads.get(), 0);
        assert_eq!(account.used_bytes(), 0);

        // 5. Missing node after a cached hit returns the exact error and releases cache memory.
        store.projected_reads.set(0);
        let mut missing_batch = make_batch(vec![
            stub_binding(vec![("f", 1, BTreeMap::new())]),
            stub_binding(vec![("f", 999, BTreeMap::new())]),
        ]);
        let err = hydrate_deferred_batch(
            &mut missing_batch,
            &hydration,
            &catalog,
            &store,
            &account,
            None,
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("deferred node hydration failed: node 999 unavailable"),
            "unexpected error: {err}"
        );
        assert_eq!(account.used_bytes(), 0);

        // 6. Tight budget allows direct reads but rejects opportunistic cache reserve
        //    (when a row preloads a subset of properties, the owned subset key
        //    plus node bytes exceeds the projected read permit): caching is skipped
        //    harmlessly with zero semantic change and zero leaked bytes.
        let oom_props = BTreeSet::from([
            "first".to_string(),
            "last".to_string(),
            format!("absent_{}", "x".repeat(1024)),
        ]);
        let oom_hydration = DeferredHydration {
            nodes: BTreeMap::from([("f".to_string(), Some(oom_props.clone()))]),
            ..DeferredHydration::default()
        };
        let preloaded = BTreeMap::from([("first".to_string(), Value::String("Grace".into()))]);
        store.projected_reads.set(0);
        let mut probe_batch = make_batch(vec![stub_binding(vec![("f", 2, preloaded.clone())])]);
        hydrate_deferred_batch(
            &mut probe_batch,
            &oom_hydration,
            &catalog,
            &store,
            &account,
            None,
        )
        .unwrap();
        let read_bytes = store.last_admitted_bytes.get().max(1);
        let owned_needed: BTreeSet<String> = oom_props
            .iter()
            .filter(|p| !preloaded.contains_key(*p))
            .cloned()
            .collect();
        assert!(
            cached_node_projection_bytes(false, &owned_needed, &store.nodes[1], false) > read_bytes
        );
        let tight_budget = NonZeroUsize::new(read_bytes).unwrap();
        let tight_ledger = QueryMemoryLedger::new(tight_budget);
        let tight_account =
            tight_ledger.account(QueryMemoryClass::ExternalRead, "tight", tight_budget);
        store.projected_reads.set(0);
        let mut tight_batch = make_batch(vec![
            stub_binding(vec![("f", 2, preloaded.clone())]),
            stub_binding(vec![("f", 2, preloaded)]),
        ]);
        hydrate_deferred_batch(
            &mut tight_batch,
            &oom_hydration,
            &catalog,
            &store,
            &tight_account,
            None,
        )
        .unwrap();
        assert_eq!(store.projected_reads.get(), 2);
        assert_eq!(tight_account.used_bytes(), 0);
        for row in tight_batch.iter() {
            let f = row.nodes.get("f").unwrap();
            assert_eq!(
                f.properties.get("first"),
                Some(&Value::String("Grace".into()))
            );
            assert_eq!(
                f.properties.get("last"),
                Some(&Value::String("Hopper".into()))
            );
        }

        // 7. Inline-to-heap overflow (> 8 distinct repeated nodes) still hits cache
        //    and releases every byte of ledger memory on exit.
        let many_nodes: Vec<NodeRecord> = (1..=10)
            .map(|id| person_node(id, "First", "Last"))
            .collect();
        let many_store = CountingNodeStore::new(many_nodes);
        let mut many_rows = Vec::with_capacity(20);
        for id in 1..=10 {
            many_rows.push(stub_binding(vec![("f", id, BTreeMap::new())]));
            many_rows.push(stub_binding(vec![("f", id, BTreeMap::new())]));
        }
        let mut many_batch = make_batch(many_rows);
        hydrate_deferred_batch(
            &mut many_batch,
            &hydration,
            &catalog,
            &many_store,
            &account,
            None,
        )
        .unwrap();
        assert_eq!(many_store.projected_reads.get(), 10);
        assert_eq!(account.used_bytes(), 0);
    }

    #[test]
    fn demand_guards_repeat_keys_and_whole_overrides_properties() {
        let mut demand = Demand::default();
        demand.identity("f");
        demand.identity("f");
        demand.property("f", "name");
        demand.property("f", "name");
        demand.property("f", "pid");
        assert_eq!(
            demand.projection("f"),
            Some(BTreeSet::from(["name".to_string(), "pid".to_string()]))
        );
        demand.whole("f");
        assert_eq!(demand.projection("f"), None);
        demand.property("f", "city");
        assert_eq!(demand.projection("f"), None);
        demand.identity("f");
        assert_eq!(demand.projection("f"), None);
        demand.property("m", "ts");
        demand.property("m", "ts");
        assert_eq!(
            demand.projection("m"),
            Some(BTreeSet::from(["ts".to_string()]))
        );
    }

    #[test]
    fn hydrate_deferred_batch_streams_directly_and_keeps_oom_atomic() {
        let full = NodeRecord {
            id: NodeId(7),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([
                ("pid".to_string(), hawdb_core::Value::Int(7)),
                (
                    "name".to_string(),
                    hawdb_core::Value::String("Ada".to_string()),
                ),
            ]),
        };
        let mut store = CountingNodeStore::new(vec![full.clone()]);
        store.direct_fusion = true;
        let hydration = DeferredHydration {
            nodes: BTreeMap::from([("f".to_string(), Some(BTreeSet::from(["name".to_string()])))]),
            ..DeferredHydration::default()
        };
        let catalog = Catalog::default();

        // Direct fusion hits visit_projected_node_properties_admitted and preserves existing keys.
        let mut binding = Binding::values(BTreeMap::new());
        binding.nodes.insert(
            "f".to_string(),
            NodeRecord {
                id: NodeId(7),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("pid".to_string(), hawdb_core::Value::Int(7))]),
            },
        );
        let mut batch = vec![binding];
        let ledger = crate::QueryMemoryLedger::new(NonZeroUsize::new(64 * 1024).unwrap());
        let account = ledger.account(
            crate::QueryMemoryClass::ExternalRead,
            "direct-fusion",
            NonZeroUsize::new(64 * 1024).unwrap(),
        );
        hydrate_deferred_batch(&mut batch, &hydration, &catalog, &store, &account, None).unwrap();
        assert_eq!(store.direct_calls.get(), 1);
        assert_eq!(store.projected_reads.get(), 0);
        assert_eq!(account.used_bytes(), 0);
        assert_eq!(batch[0].nodes.get("f").unwrap().properties, full.properties);

        // Over-budget admit fails before mutating target.properties.
        let mut denied_binding = Binding::values(BTreeMap::new());
        let initial_props = BTreeMap::from([("pid".to_string(), hawdb_core::Value::Int(7))]);
        denied_binding.nodes.insert(
            "f".to_string(),
            NodeRecord {
                id: NodeId(7),
                labels: BTreeSet::from([LabelId(1)]),
                properties: initial_props.clone(),
            },
        );
        let mut denied_batch = vec![denied_binding];
        let tiny_ledger = crate::QueryMemoryLedger::new(NonZeroUsize::new(1).unwrap());
        let tiny_account = tiny_ledger.account(
            crate::QueryMemoryClass::ExternalRead,
            "direct-fusion-oom",
            NonZeroUsize::new(1).unwrap(),
        );
        assert!(hydrate_deferred_batch(
            &mut denied_batch,
            &hydration,
            &catalog,
            &store,
            &tiny_account,
            None,
        )
        .is_err());
        assert_eq!(
            denied_batch[0].nodes.get("f").unwrap().properties,
            initial_props
        );
        assert_eq!(tiny_account.used_bytes(), 0);
    }

    #[test]
    fn skip_sort_project_node_values_guards_whitelist_shadow_and_sort_memory() {
        use hawdb_core::{LabelId, Value};
        use hawdb_plan_cypher::SortDirection;
        use hawdb_storage_contracts::{NodeId, NodeRecord};

        let mut catalog = Catalog::default();
        catalog.import_label(LabelId(1), "Person".to_string());
        let store = CountingNodeStore::new(vec![]);
        let scan = || PhysicalPlan::SeqNodeScan {
            variable: "p".to_string(),
            label: "Person".to_string(),
        };
        let inner_with_p = |input: PhysicalPlan| PhysicalPlan::ProjectExec {
            items: vec![Projection {
                name: "p".to_string(),
                expression: ProjectionExpression::Variable {
                    variable: "p".to_string(),
                },
            }],
            input: Box::new(input),
        };
        let outer_return_p = |input: PhysicalPlan| PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    name: "g".to_string(),
                    expression: ProjectionExpression::Property {
                        variable: "p".to_string(),
                        property: "grp".to_string(),
                    },
                },
                Projection {
                    name: "p".to_string(),
                    expression: ProjectionExpression::Column("p".to_string()),
                },
            ],
            input: Box::new(input),
        };
        let prop_sort = |input: PhysicalPlan| PhysicalPlan::SortExec {
            items: vec![
                SortItem {
                    key: SortKey::Property {
                        variable: "p".to_string(),
                        property: "grp".to_string(),
                    },
                    direction: SortDirection::Asc,
                },
                SortItem {
                    key: SortKey::Id {
                        variable: "p".to_string(),
                    },
                    direction: SortDirection::Asc,
                },
            ],
            input: Box::new(input),
        };
        fn unwrap_inner_from_sort(root: &PhysicalPlan) -> &PhysicalPlan {
            let PhysicalPlan::ProjectExec { input, .. } = root else {
                panic!("expected outer ProjectExec");
            };
            match input.as_ref() {
                PhysicalPlan::SortExec { input, .. }
                | PhysicalPlan::TopNExec { input, .. }
                | PhysicalPlan::DistinctExec { input }
                | PhysicalPlan::FilterExec { input, .. } => input.as_ref(),
                other => panic!("unexpected middle node: {other:?}"),
            }
        }

        // 1. Positive: WITH p -> SortExec(Property, Id) -> Project(g, Column("p")).
        let plan = outer_return_p(prop_sort(inner_with_p(scan())));
        let ann = PlanMemoryAnnotations::analyze(&plan, &catalog, &store, true);
        let inner = unwrap_inner_from_sort(&plan);
        assert!(ann
            .project_skip_slot_values(inner)
            .is_some_and(|s| s.contains("p")));
        assert!(ann
            .slot_value_rewrites(&plan)
            .is_some_and(|s| s.contains("p")));

        // 1b. Positive (ordered_distinct_slots shape):
        //     WITH p -> SortExec(Expression(ColumnProperty("p", "grp")), Expression(ColumnProperty("p", "id")))
        //            -> Project(ColumnProperty("p", "grp"), Column("p")).
        let colprop_sort = |input: PhysicalPlan| PhysicalPlan::SortExec {
            items: vec![
                SortItem {
                    key: SortKey::Expression(ProjectionExpression::ColumnProperty {
                        column: "p".to_string(),
                        property: "grp".to_string(),
                    }),
                    direction: SortDirection::Asc,
                },
                SortItem {
                    key: SortKey::Expression(ProjectionExpression::ColumnProperty {
                        column: "p".to_string(),
                        property: "id".to_string(),
                    }),
                    direction: SortDirection::Asc,
                },
            ],
            input: Box::new(input),
        };
        let colprop_plan = PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    name: "g".to_string(),
                    expression: ProjectionExpression::ColumnProperty {
                        column: "p".to_string(),
                        property: "grp".to_string(),
                    },
                },
                Projection {
                    name: "p".to_string(),
                    expression: ProjectionExpression::Column("p".to_string()),
                },
            ],
            input: Box::new(colprop_sort(inner_with_p(scan()))),
        };
        let colprop_ann = PlanMemoryAnnotations::analyze(&colprop_plan, &catalog, &store, true);
        let colprop_sort_node = match &colprop_plan {
            PhysicalPlan::ProjectExec { input, .. } => input.as_ref(),
            _ => unreachable!(),
        };
        assert!(colprop_ann
            .project_skip_slot_values(unwrap_inner_from_sort(&colprop_plan))
            .is_some_and(|s| s.contains("p")));
        assert!(colprop_ann
            .slot_value_rewrites(&colprop_plan)
            .is_some_and(|s| s.contains("p")));
        assert!(colprop_ann
            .slot_value_rewrites(colprop_sort_node)
            .is_some_and(|s| s.contains("p")));

        // 2. Positive: WITH p -> TopNExec(Property) -> Project(g, Column("p")) (no deferred hydration).
        let topn_plan = outer_return_p(PhysicalPlan::TopNExec {
            items: vec![SortItem {
                key: SortKey::Property {
                    variable: "p".to_string(),
                    property: "grp".to_string(),
                },
                direction: SortDirection::Asc,
            }],
            offset: 0,
            limit: 5,
            input: Box::new(inner_with_p(scan())),
        });
        let topn_ann = PlanMemoryAnnotations::analyze(&topn_plan, &catalog, &store, true);
        let topn_inner = unwrap_inner_from_sort(&topn_plan);
        if !topn_ann
            .deferred_hydration
            .contains_key(&plan_ptr(match &topn_plan {
                PhysicalPlan::ProjectExec { input, .. } => input.as_ref(),
                _ => unreachable!(),
            }))
        {
            assert!(topn_ann
                .project_skip_slot_values(topn_inner)
                .is_some_and(|s| s.contains("p")));
            assert!(topn_ann
                .slot_value_rewrites(&topn_plan)
                .is_some_and(|s| s.contains("p")));
        }

        // 3a. Negative: SortKey::Column("p") blocks skip.
        let col_sort_plan = outer_return_p(PhysicalPlan::SortExec {
            items: vec![SortItem {
                key: SortKey::Column("p".to_string()),
                direction: SortDirection::Asc,
            }],
            input: Box::new(inner_with_p(scan())),
        });
        let ann = PlanMemoryAnnotations::analyze(&col_sort_plan, &catalog, &store, true);
        assert!(ann
            .project_skip_slot_values(unwrap_inner_from_sort(&col_sort_plan))
            .is_none());
        assert!(ann.slot_value_rewrites(&col_sort_plan).is_none());

        // 3b. Negative: FilterExec reading Column("p") blocks skip.
        let filter_plan = outer_return_p(PhysicalPlan::FilterExec {
            predicate: Predicate::ExpressionEq {
                expression: ProjectionExpression::Column("p".to_string()),
                value: ProjectionExpression::Literal(Value::Null),
            },
            input: Box::new(inner_with_p(scan())),
        });
        let ann = PlanMemoryAnnotations::analyze(&filter_plan, &catalog, &store, true);
        assert!(ann
            .project_skip_slot_values(unwrap_inner_from_sort(&filter_plan))
            .is_none());
        assert!(ann.slot_value_rewrites(&filter_plan).is_none());

        // 3c. Negative: intervening DistinctExec blocks skip.
        let distinct_plan = outer_return_p(PhysicalPlan::DistinctExec {
            input: Box::new(inner_with_p(scan())),
        });
        let ann = PlanMemoryAnnotations::analyze(&distinct_plan, &catalog, &store, true);
        assert!(ann
            .project_skip_slot_values(unwrap_inner_from_sort(&distinct_plan))
            .is_none());
        assert!(ann.slot_value_rewrites(&distinct_plan).is_none());

        // 3d. Negative: synthetic ColumnProperty("p", "_id") and nested ColumnProperty("p", _) block skip.
        let synthetic_col_plan = PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    name: "id".to_string(),
                    expression: ProjectionExpression::ColumnProperty {
                        column: "p".to_string(),
                        property: "_id".to_string(),
                    },
                },
                Projection {
                    name: "p".to_string(),
                    expression: ProjectionExpression::Column("p".to_string()),
                },
            ],
            input: Box::new(prop_sort(inner_with_p(scan()))),
        };
        let ann = PlanMemoryAnnotations::analyze(&synthetic_col_plan, &catalog, &store, true);
        assert!(ann
            .project_skip_slot_values(unwrap_inner_from_sort(&synthetic_col_plan))
            .is_none());
        assert!(ann.slot_value_rewrites(&synthetic_col_plan).is_none());

        let nested_col_plan = PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    name: "x".to_string(),
                    expression: ProjectionExpression::Lower(Box::new(
                        ProjectionExpression::ColumnProperty {
                            column: "p".to_string(),
                            property: "grp".to_string(),
                        },
                    )),
                },
                Projection {
                    name: "p".to_string(),
                    expression: ProjectionExpression::Column("p".to_string()),
                },
            ],
            input: Box::new(prop_sort(inner_with_p(scan()))),
        };
        let ann = PlanMemoryAnnotations::analyze(&nested_col_plan, &catalog, &store, true);
        assert!(ann
            .project_skip_slot_values(unwrap_inner_from_sort(&nested_col_plan))
            .is_none());
        assert!(ann.slot_value_rewrites(&nested_col_plan).is_none());

        // 3e. Negative: shadowable input (ProjectExec emitting value column "p") blocks skip.
        let shadow_inner = PhysicalPlan::ProjectExec {
            items: vec![Projection {
                name: "p".to_string(),
                expression: ProjectionExpression::Literal(Value::Int(42)),
            }],
            input: Box::new(scan()),
        };
        let shadow_plan = outer_return_p(prop_sort(inner_with_p(shadow_inner)));
        let ann = PlanMemoryAnnotations::analyze(&shadow_plan, &catalog, &store, true);
        assert!(ann
            .project_skip_slot_values(unwrap_inner_from_sort(&shadow_plan))
            .is_none());
        assert!(ann.slot_value_rewrites(&shadow_plan).is_none());

        // 4. Spill round-trip preserves full Binding.nodes without Binding.values["p"],
        //    and Variable("p") returns Value::Null on OPTIONAL MATCH null bindings.
        let mut node_only = Binding::values(BTreeMap::new());
        node_only.nodes.insert(
            "p".to_string(),
            NodeRecord {
                id: NodeId(7),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("grp".to_string(), Value::Int(3))]),
            },
        );
        let rt = crate::spill::round_trip_binding_for_tests(&node_only).unwrap();
        assert!(!rt.values.contains_key("p"));
        assert_eq!(
            rt.nodes.get("p").unwrap().properties.get("grp"),
            Some(&Value::Int(3))
        );
        let mut optional_null = Binding::values(BTreeMap::from([("p".to_string(), Value::Null)]));
        let eval_null = crate::expression::evaluate_projection_expression(
            &ProjectionExpression::Variable {
                variable: "p".to_string(),
            },
            &catalog,
            &optional_null,
        )
        .unwrap();
        assert_eq!(eval_null, Value::Null);
        optional_null.values.clear();
        assert!(crate::expression::evaluate_projection_expression(
            &ProjectionExpression::Variable {
                variable: "p".to_string(),
            },
            &catalog,
            &optional_null,
        )
        .is_err());
    }
}
