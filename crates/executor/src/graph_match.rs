// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Correlated MATCH execution with one optional boundary around the complete clause.

use crate::binding::{
    binding_memory_bytes, node_memory_bytes, relationship_memory_bytes, value_memory_bytes, Binding,
};
use crate::expression::{
    node_value, node_value_record_owned, path_length_value, path_nodes_value, path_value,
    relationship_value, relationship_value_owned,
};
use crate::kernel::OperatorMemoryTracker;
use crate::pipeline::{
    runtime_checkpoint, AccountedBindingBatch, BatchControl, BatchExecutionContext, BindingBatch,
    BindingBatchSource,
};
use crate::predicate::label_ids_for_pattern;
use crate::store::{
    admit_graph_read, admit_graph_read_lease, AdjacencyReadMemory, GraphExecutionRead, ScanControl,
};
use crate::traversal::shortest_path_bfs::{
    ShortestPathBfs, ShortestPathBfsOutcome, ShortestPathBfsSpec,
};
use crate::traversal::{
    projected_node_with_lease, visit_bounded_expand_filtered_trails, visit_bounded_expand_trails,
    visit_one_hop_adjacency_entries, visit_one_hop_relationship_records_filtered,
    visit_zero_hop_expand_target, BoundedTrailSpec, FilteredTrailHooks, FilteredTrailOptions,
    OneHopRecordSpec,
};
use crate::{ExecutionLimit, QueryMemoryAccount, QueryMemoryClass, QueryMemoryLease};
use hawdb_core::{HawDBError, RelTypeId, Result, Value};
use hawdb_plan_cypher::{
    GraphBindingImport, GraphEntityKind, GraphMatchNode, GraphMatchProgram, GraphMatchShortestPath,
    GraphMatchStep, PhysicalPlan, Predicate, ShortestPathProjectionMode, ShortestPathSelection,
};
use hawdb_storage_contracts::read_view::{
    AdmittedNodeRead, AdmittedRelationshipRead, AdmittedVec, GraphReadAdmission,
    GraphReadAllocation,
};
use hawdb_storage_contracts::{adjacency::AdjacencyDirection, NodeId, NodeRecord, RelId};
use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};

mod hash_join;
mod indexed_node;
mod membership;

const MAX_MATCH_STEPS: usize = 32;
const MAX_PATH_CACHE_ENTRIES: usize = 1024;
const MAX_PATH_CACHE_BYTES: usize = 1024 * 1024;

/// Output sink internal to `graph_match.rs` allowing final-step shortest-path
/// rows to move their newly built `Value::Path` into `AccountedBindingBatch`
/// without cloning it (#2341/#1615).
enum EmitSlot<'a> {
    Borrowed(&'a mut dyn FnMut(&Binding) -> Result<ScanControl>),
    Cow(&'a mut dyn FnMut(Cow<'_, Binding>) -> Result<ScanControl>),
}

impl EmitSlot<'_> {
    fn is_owned_capable(&self) -> bool {
        matches!(self, Self::Cow(_))
    }

    fn emit_borrowed(&mut self, row: &Binding) -> Result<ScanControl> {
        match self {
            Self::Borrowed(emit) => emit(row),
            Self::Cow(emit) => emit(Cow::Borrowed(row)),
        }
    }

    fn emit_cow(&mut self, row: Cow<'_, Binding>) -> Result<ScanControl> {
        match self {
            Self::Borrowed(emit) => emit(row.as_ref()),
            Self::Cow(emit) => emit(row),
        }
    }
}

struct PathVisit<'a> {
    step: &'a GraphMatchShortestPath,
    nodes: &'a [NodeId],
    relationships: &'a [RelId],
    cache: Option<&'a mut PathValueCache>,
}

/// Per-`visit_shortest_paths` memo cache for converted node and relationship
/// `Value`s across `allShortestPaths` results. Bounded and refusal-neutral:
/// entries are skipped when budget headroom is tight (#2341/#1615).
struct PathValueCache {
    nodes: BTreeMap<NodeId, Value>,
    relationships: BTreeMap<RelId, Value>,
    bytes: usize,
    cap_bytes: usize,
    lease: Option<QueryMemoryLease>,
}

impl PathValueCache {
    fn new(account: &QueryMemoryAccount) -> Self {
        Self {
            nodes: BTreeMap::new(),
            relationships: BTreeMap::new(),
            bytes: 0,
            cap_bytes: MAX_PATH_CACHE_BYTES.min(account.budget_bytes().get() / 8),
            lease: None,
        }
    }

    fn try_reserve(&mut self, entry_bytes: usize, account: &QueryMemoryAccount) -> bool {
        if self.bytes.saturating_add(entry_bytes) > self.cap_bytes {
            return false;
        }
        // Keep a generous safety margin so caching never flips a tight-budget
        // query from passing to refused.
        if account.available_bytes() < entry_bytes.saturating_mul(4) {
            return false;
        }
        let ok = match &mut self.lease {
            Some(lease) => lease.grow(entry_bytes).is_ok(),
            None => match account.reserve(entry_bytes) {
                Ok(lease) => {
                    self.lease = Some(lease);
                    true
                }
                Err(_) => false,
            },
        };
        if ok {
            self.bytes = self.bytes.saturating_add(entry_bytes);
        }
        ok
    }

    fn insert_node(&mut self, id: NodeId, value: &Value, account: &QueryMemoryAccount) {
        if self.nodes.len() >= MAX_PATH_CACHE_ENTRIES {
            return;
        }
        let entry_bytes = value_memory_bytes(value).saturating_add(64);
        if self.try_reserve(entry_bytes, account) {
            self.nodes.insert(id, value.clone());
        }
    }

    fn insert_relationship(&mut self, id: RelId, value: &Value, account: &QueryMemoryAccount) {
        if self.relationships.len() >= MAX_PATH_CACHE_ENTRIES {
            return;
        }
        let entry_bytes = value_memory_bytes(value).saturating_add(64);
        if self.try_reserve(entry_bytes, account) {
            self.relationships.insert(id, value.clone());
        }
    }
}

/// WHERE conjuncts grouped by the number of steps completed before they run.
struct PlacedPredicate<'a> {
    early: Vec<Vec<&'a Predicate>>,
    last: Vec<&'a Predicate>,
    /// Conjuncts on the relationship that step `i` binds, evaluated on each
    /// relationship it reads before the target node is read. They belong to
    /// the group after step `i` and are not repeated there.
    edge: Vec<Vec<&'a Predicate>>,
}

impl<'a> PlacedPredicate<'a> {
    fn new(program: &'a GraphMatchProgram) -> Result<Self> {
        let end = program.steps.len();
        let invalid = || {
            HawDBError::Execution(
                "MATCH predicate placement does not match its conjuncts and steps".to_string(),
            )
        };
        if program.predicate_steps.is_empty() {
            if !program.edge_predicates.is_empty() {
                return Err(invalid());
            }
            let last = program.predicate.iter().collect();
            return Ok(Self {
                early: Vec::new(),
                last,
                edge: Vec::new(),
            });
        }
        let mut early = vec![Vec::new(); end];
        let mut last = Vec::new();
        let mut edge = vec![Vec::new(); end];
        let conjuncts = program.predicate_conjuncts();
        if conjuncts.len() != program.predicate_steps.len()
            || program.predicate_steps.iter().any(|step| *step > end)
            || program
                .edge_predicates
                .windows(2)
                .any(|pair| pair[0] >= pair[1])
        {
            return Err(invalid());
        }
        let mut edge_conjuncts = program.edge_predicates.iter().copied().peekable();
        for (position, (conjunct, step)) in
            conjuncts.iter().zip(&program.predicate_steps).enumerate()
        {
            if edge_conjuncts.next_if_eq(&position).is_some() {
                // Only a one-hop step that binds a relationship reads one.
                let expand = step.checked_sub(1).filter(|index| {
                    matches!(
                        program.steps.get(*index),
                        Some(GraphMatchStep::Expand {
                            relationship: Some(_),
                            min_hops: 1,
                            max_hops: 1,
                            ..
                        })
                    )
                });
                let Some(expand) = expand else {
                    return Err(invalid());
                };
                edge[expand].push(conjunct);
                continue;
            }
            match early.get_mut(*step) {
                Some(group) => group.push(conjunct),
                None => last.push(conjunct),
            }
        }
        if edge_conjuncts.next().is_some() {
            return Err(invalid());
        }
        Ok(Self { early, last, edge })
    }
}

/// Runs `visit` once per relationship type a one-hop step reads: with `None`
/// for an untyped step, else with each of `rel_type_ids` until one stops.
/// Types are disjoint, so no relationship is visited twice.
fn visit_step_types(
    rel_type_ids: Option<&[RelTypeId]>,
    visit: &mut dyn FnMut(Option<RelTypeId>) -> Result<ScanControl>,
) -> Result<ScanControl> {
    let Some(rel_type_ids) = rel_type_ids else {
        return visit(None);
    };
    for &rel_type_id in rel_type_ids {
        if visit(Some(rel_type_id))? == ScanControl::Stop {
            return Ok(ScanControl::Stop);
        }
    }
    Ok(ScanControl::Continue)
}

/// Retained bytes of one relationship id in the trail-uniqueness set.
const USED_RELATIONSHIP_BYTES: usize = 48;

/// Bytes one more graph slot adds to a bound row: the slot pair, both `Arc`
/// headers, the name `String` and slot-vector growth, as charged by
/// `binding_memory_bytes`.
fn graph_slot_entry_bytes(name: &str) -> usize {
    name.len()
        .saturating_add(16 * std::mem::size_of::<usize>())
        .saturating_add(std::mem::size_of::<NodeRecord>())
}

pub(crate) struct GraphMatchExecutionSpec<'a> {
    pub(crate) program: &'a GraphMatchProgram,
    pub(crate) input: Option<&'a PhysicalPlan>,
    pub(crate) drop_import_column: bool,
}

pub(crate) fn stream_graph_match(
    program: &GraphMatchProgram,
    input: Option<&PhysicalPlan>,
    source: &mut dyn BindingBatchSource,
    store: &dyn GraphExecutionRead,
    context: BatchExecutionContext<'_>,
    limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_graph_match_spec(
        GraphMatchExecutionSpec {
            program,
            input,
            drop_import_column: false,
        },
        source,
        store,
        context,
        limit,
        emit,
    )
}

pub(crate) fn stream_graph_match_spec(
    spec: GraphMatchExecutionSpec<'_>,
    source: &mut dyn BindingBatchSource,
    store: &dyn GraphExecutionRead,
    context: BatchExecutionContext<'_>,
    limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let GraphMatchExecutionSpec {
        program,
        input,
        drop_import_column,
    } = spec;
    // Validate before reading input so empty streams cannot bypass shape checks.
    validate_program(program)?;
    let placed = PlacedPredicate::new(program)?;
    if limit.is_reached(0) {
        return Ok(BatchControl::Stop);
    }
    // A union of seeded branches produces exactly the program's rows (#1625).
    // Seed scoring keeps the program it annotates.
    if !program.seeded_union.is_empty()
        && input.is_none()
        && context.observer.seed_graph_scoring_input().is_none()
    {
        return stream_seeded_union(program, source, store, context, limit, emit);
    }
    // Seed scoring annotates every hop of a per-row match; it keeps the
    // per-row program, which the hash join's steps remain.
    if let (Some(join), Some(input)) = (&program.hash_join, input)
        && context.observer.seed_graph_scoring_input().is_none()
    {
        return hash_join::stream_graph_match_hash_join(
            hash_join::GraphMatchHashJoinSpec {
                program,
                join,
                input,
                drop_import_column,
            },
            source,
            store,
            context,
            limit,
            emit,
        );
    }
    let account = context.operator_account("GraphMatchExec state");
    let source_account = context.source_account_retaining("GraphMatchExec source", account.clone());
    let output_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "GraphMatchExec output",
        context.memory.batch_payload_bytes,
    );
    let mut output = AccountedBindingBatch::with_account(
        "GraphMatchExec",
        context.memory.batch_rows.get(),
        context.memory.batch_payload_bytes,
        output_account,
    );
    let prepared_predicate = program.predicate.as_ref().map(|predicate| {
        crate::expression::PreparedPredicate::with_memory_account(
            predicate,
            context.catalog,
            Some(&account),
        )
    });
    let resolved_labels = precompute_match_labels(context.catalog, program, &account);
    let runtime = MatchRuntime {
        program,
        placed,
        prepared_predicate,
        resolved_labels,
        variable_keys: RefCell::new(Vec::new()),
        deferred: Cell::new(false),
        store,
        context: context.into(),
        account: &account,
        source_account: &source_account,
        endpoint_keys: None,
        indexed: indexed_node::IndexedNodeStats::default(),
        // Seed scoring reads the candidate's properties and annotates each
        // hop, so it keeps whole records and per-step row copies.
        scoring: context.observer.seed_graph_scoring_input().is_some(),
        candidate: None,
        memberships: membership::MembershipSets::default(),
    };
    let mut emitted = 0;
    // A visited match is restored after `append`, so it is copied; an owned
    // row moves into the output.
    let mut append = |binding: Cow<'_, Binding>| {
        let control = match binding {
            Cow::Borrowed(binding) => output.push_cloned(binding, emit)?,
            Cow::Owned(binding) => output.push(binding, emit)?,
        };
        if control == BatchControl::Stop {
            return Ok(ScanControl::Stop);
        }
        emitted += 1;
        if output.is_full() && output.emit(emit)? == BatchControl::Stop {
            return Ok(ScanControl::Stop);
        }
        Ok(if limit.is_reached(emitted) {
            ScanControl::Stop
        } else {
            ScanControl::Continue
        })
    };
    // Each input row is consumed: its working row moves rather than copies.
    let mut visit_input = |input: Binding| -> Result<BatchControl> {
        runtime_checkpoint(context.task_context)?;
        let (mut binding, _leases) = runtime.prepare(Cow::Owned(input), &[])?;
        runtime.deferred.set(false);
        runtime.memberships.reset();
        let mut matched = false;
        // Steps extend this one row in place and restore it on return.
        let control = runtime.visit_with_slot(
            0,
            &mut binding,
            &mut UsedRelationships::Empty,
            &mut EmitSlot::Cow(&mut |row| {
                matched = true;
                append(row)
            }),
        )?;
        if control == ScanControl::Stop {
            return Ok(BatchControl::Stop);
        }
        if !matched && program.optional {
            // The working row is not visited again, so the NULL-extended row
            // takes it instead of a copy (#1615). The reservation is unchanged.
            let _lease = account.reserve(
                binding_memory_bytes(&binding).saturating_add(
                    program
                        .introduced
                        .iter()
                        .map(|name| name.len() + 64)
                        .sum::<usize>(),
                ),
            )?;
            let mut row = binding;
            for name in &program.introduced {
                row.nodes.discard(name);
                row.relationships.discard(name);
                row.values.insert(name.clone(), Value::Null);
            }
            if context.observer.seed_graph_scoring_input().is_some() {
                crate::scoring::advance_seed_hop(&mut row, 0, false)?;
            }
            if append(Cow::Owned(row))? == ScanControl::Stop {
                return Ok(BatchControl::Stop);
            }
        }
        Ok(BatchControl::Continue)
    };
    let control = if let Some(input) = input {
        source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
            for row in batch {
                if visit_input(row)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
            }
            Ok(BatchControl::Continue)
        })?
    } else {
        visit_input(Binding::values(BTreeMap::new()))?
    };
    runtime.indexed.report(context.observer);
    if output.emit(emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(control)
}

/// Runs each branch of `program.seeded_union` in turn. The branches
/// partition the program's rows, so their concatenation is its output; only
/// the row order differs.
fn stream_seeded_union(
    program: &GraphMatchProgram,
    source: &mut dyn BindingBatchSource,
    store: &dyn GraphExecutionRead,
    context: BatchExecutionContext<'_>,
    limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut emitted = 0usize;
    for branch in &program.seeded_union {
        let remaining = ExecutionLimit {
            output_rows: limit.output_rows.map(|cap| cap.saturating_sub(emitted)),
        };
        if remaining.is_reached(0) {
            return Ok(BatchControl::Stop);
        }
        let control = stream_graph_match(
            branch,
            None,
            source,
            store,
            context,
            remaining,
            &mut |batch| {
                emitted = emitted.saturating_add(batch.len());
                emit(batch)
            },
        )?;
        if control == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
    }
    Ok(BatchControl::Continue)
}

/// What a correlated match reads besides its store and memory accounts.
#[derive(Clone, Copy)]
pub(crate) struct MatchContext<'a> {
    pub(crate) spill: Option<(
        &'a crate::ExecutionMemoryConfig,
        &'a crate::QueryMemoryLedger,
    )>,
    pub(crate) catalog: &'a hawdb_core::Catalog,
    pub(crate) observer: &'a dyn crate::observer::ExecutionObserver,
    pub(crate) task_context: Option<&'a hawdb_core::RuntimeTaskContext>,
    /// The budget of adjacency and record reads.
    pub(crate) query_memory_bytes: std::num::NonZeroUsize,
    /// The budget of shortest-path search state.
    pub(crate) blocking_operator_bytes: std::num::NonZeroUsize,
}

impl<'a> From<BatchExecutionContext<'a>> for MatchContext<'a> {
    fn from(context: BatchExecutionContext<'a>) -> Self {
        Self {
            spill: Some((context.memory, context.memory_ledger)),
            catalog: context.catalog,
            observer: context.observer,
            task_context: context.task_context,
            query_memory_bytes: context.memory.query_memory_bytes,
            blocking_operator_bytes: context.memory.blocking_operator_bytes,
        }
    }
}

/// Runs `program` once over `input`, as one MATCH over one incoming row, and
/// calls `emit` with each complete match. The program must not be optional
/// and its predicate, if any, is evaluated without placement. State and the
/// records read are charged to `account`, and `candidate` is called for
/// every candidate node or partial match the program visits.
pub(crate) fn visit_correlated_matches(
    program: &GraphMatchProgram,
    store: &dyn GraphExecutionRead,
    context: MatchContext<'_>,
    account: &QueryMemoryAccount,
    input: CorrelatedInput<'_>,
    candidate: &dyn Fn() -> Result<()>,
    emit: &mut dyn FnMut(&Binding) -> Result<ScanControl>,
) -> Result<ScanControl> {
    validate_program(program)?;
    let prepared_predicate = program.predicate.as_ref().map(|predicate| {
        crate::expression::PreparedPredicate::with_memory_account(
            predicate,
            context.catalog,
            Some(account),
        )
    });
    let resolved_labels = precompute_correlated_labels(context.catalog, program, account);
    let runtime = MatchRuntime {
        program,
        placed: PlacedPredicate::new(program)?,
        prepared_predicate,
        resolved_labels,
        variable_keys: RefCell::new(Vec::new()),
        deferred: Cell::new(false),
        store,
        context,
        account,
        source_account: account,
        endpoint_keys: input.endpoint_keys,
        indexed: indexed_node::IndexedNodeStats::default(),
        scoring: false,
        candidate: Some(candidate),
        memberships: membership::MembershipSets::default(),
    };
    let (mut binding, _leases) = runtime.prepare(Cow::Borrowed(input.row), input.identities)?;
    let mut used = UsedRelationships::Empty;
    runtime.visit_with_slot(0, &mut binding, &mut used, &mut EmitSlot::Borrowed(emit))
}

#[derive(Default)]
enum UsedRelationships {
    #[default]
    Empty,
    One(RelId),
    Many(BTreeSet<RelId>),
}

impl UsedRelationships {
    #[cfg(test)]
    #[inline]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(set) => set.len(),
        }
    }

    #[inline]
    fn contains(&self, id: &RelId) -> bool {
        match self {
            Self::Empty => false,
            Self::One(first) => first == id,
            Self::Many(set) => set.contains(id),
        }
    }

    #[inline]
    fn insert(&mut self, id: RelId) -> bool {
        match self {
            Self::Empty => {
                *self = Self::One(id);
                true
            }
            Self::One(first) if *first == id => false,
            Self::One(first) => {
                let mut set = BTreeSet::new();
                set.insert(*first);
                set.insert(id);
                *self = Self::Many(set);
                true
            }
            Self::Many(set) => set.insert(id),
        }
    }

    #[inline]
    fn remove(&mut self, id: &RelId) -> bool {
        match self {
            Self::Empty => false,
            Self::One(first) if first == id => {
                *self = Self::Empty;
                true
            }
            Self::One(_) => false,
            Self::Many(set) => set.remove(id),
        }
    }

    fn extend<I: IntoIterator<Item = RelId>>(&mut self, iter: I) {
        for id in iter {
            self.insert(id);
        }
    }

    fn to_btree_set(&self) -> BTreeSet<RelId> {
        match self {
            Self::Empty => BTreeSet::new(),
            Self::One(first) => BTreeSet::from([*first]),
            Self::Many(set) => set.clone(),
        }
    }
}

type CachedLabelEntry<'a> = (&'a str, Option<Vec<hawdb_core::LabelId>>);
type InlineLabelEntry<'a> = (&'a str, Option<hawdb_core::LabelId>);

pub(super) struct MatchLabelCache<'a> {
    inline: [Option<InlineLabelEntry<'a>>; 2],
    entries: Vec<CachedLabelEntry<'a>>,
    _lease: Option<QueryMemoryLease>,
}

impl MatchLabelCache<'_> {
    fn get_or_resolve<'a>(
        &'a self,
        catalog: &hawdb_core::Catalog,
        label: &str,
    ) -> Option<Cow<'a, [hawdb_core::LabelId]>> {
        if label.is_empty() {
            return None;
        }
        for entry in self.inline.iter().flatten() {
            if entry.0 == label {
                return Some(match &entry.1 {
                    Some(id) => Cow::Borrowed(std::slice::from_ref(id)),
                    None => Cow::Borrowed(&[]),
                });
            }
        }
        if let Some((_, cached)) = self.entries.iter().find(|(cached, _)| *cached == label) {
            return cached.as_deref().map(Cow::Borrowed);
        }
        label_ids_for_pattern(catalog, label).map(Cow::Owned)
    }
}

/// Resolves up to 2 single-label patterns into stack-inline slots for
/// per-row correlated matches without heap allocation; falls back to
/// `precompute_match_labels` for multi-label (`:`) patterns or >2 labels.
fn precompute_correlated_labels<'a>(
    catalog: &hawdb_core::Catalog,
    program: &'a GraphMatchProgram,
    account: &QueryMemoryAccount,
) -> MatchLabelCache<'a> {
    let mut inline: [Option<InlineLabelEntry<'a>>; 2] = [None, None];
    let mut count = 0usize;
    for step in &program.steps {
        let label = match step {
            GraphMatchStep::Node(pattern) => pattern.label.as_str(),
            GraphMatchStep::Expand { target, .. } => target.label.as_str(),
            GraphMatchStep::ShortestPath(_) => continue,
        };
        if label.is_empty() || inline[..count].iter().flatten().any(|(c, _)| *c == label) {
            continue;
        }
        if label.contains(':') || count == inline.len() {
            return precompute_match_labels(catalog, program, account);
        }
        inline[count] = Some((label, catalog.label_id(label)));
        count += 1;
    }
    MatchLabelCache {
        inline,
        entries: Vec::new(),
        _lease: None,
    }
}

fn try_reserve_or_grow(
    account: &QueryMemoryAccount,
    lease: &mut Option<QueryMemoryLease>,
    bytes: usize,
) -> bool {
    if bytes == 0 {
        return true;
    }
    if account.available_bytes() < bytes {
        return false;
    }
    match lease {
        Some(active) => active.grow(bytes).is_ok(),
        None => match account.reserve(bytes) {
            Ok(new_lease) => {
                *lease = Some(new_lease);
                true
            }
            Err(_) => false,
        },
    }
}

fn shrink_lease(lease: &mut Option<QueryMemoryLease>, bytes: usize) {
    if bytes == 0 {
        return;
    }
    if let Some(active) = lease {
        active.shrink(bytes);
    }
}

pub(super) fn precompute_match_labels<'a>(
    catalog: &hawdb_core::Catalog,
    program: &'a GraphMatchProgram,
    account: &QueryMemoryAccount,
) -> MatchLabelCache<'a> {
    let retained_account = account.retained_state().unwrap_or(account);
    let slot_bytes = std::mem::size_of::<CachedLabelEntry<'a>>();
    let id_bytes = std::mem::size_of::<hawdb_core::LabelId>();
    let mut entries: Vec<CachedLabelEntry<'a>> = Vec::new();
    let mut lease: Option<QueryMemoryLease> = None;

    for step in &program.steps {
        let label = match step {
            GraphMatchStep::Node(pattern) => pattern.label.as_str(),
            GraphMatchStep::Expand { target, .. } => target.label.as_str(),
            GraphMatchStep::ShortestPath(_) => continue,
        };
        if label.is_empty() || entries.iter().any(|(cached, _)| *cached == label) {
            continue;
        }
        if entries.len() >= MAX_MATCH_STEPS {
            break;
        }
        let ids = label_ids_for_pattern(catalog, label);
        let Some(vec_bytes) = ids
            .as_ref()
            .map_or(0usize, Vec::capacity)
            .checked_mul(id_bytes)
        else {
            break;
        };

        let old_cap = entries.capacity();
        if entries.len() == old_cap {
            let doubled = old_cap.saturating_mul(2).clamp(1, MAX_MATCH_STEPS);
            let candidates = if doubled > old_cap + 1 {
                [Some(doubled), Some(old_cap + 1)]
            } else {
                [Some(old_cap + 1), None]
            };
            let mut grew = false;
            for target_cap in candidates.into_iter().flatten() {
                let added_slots = target_cap - old_cap;
                let Some(needed_bytes) = slot_bytes
                    .checked_mul(added_slots)
                    .and_then(|bytes| bytes.checked_add(vec_bytes))
                else {
                    continue;
                };
                if !try_reserve_or_grow(retained_account, &mut lease, needed_bytes) {
                    continue;
                }
                if entries
                    .try_reserve_exact(target_cap - entries.len())
                    .is_err()
                {
                    shrink_lease(&mut lease, needed_bytes);
                    break;
                }
                let extra_slots = entries.capacity().saturating_sub(target_cap);
                if extra_slots > 0 {
                    let Some(slack_bytes) = extra_slots.checked_mul(slot_bytes) else {
                        shrink_lease(&mut lease, vec_bytes);
                        break;
                    };
                    if !try_reserve_or_grow(retained_account, &mut lease, slack_bytes) {
                        entries.shrink_to_fit();
                        let reserved_slots = old_cap.saturating_add(added_slots);
                        let reclaimed_slots = reserved_slots.saturating_sub(entries.capacity());
                        shrink_lease(
                            &mut lease,
                            reclaimed_slots
                                .saturating_mul(slot_bytes)
                                .saturating_add(vec_bytes),
                        );
                        break;
                    }
                }
                grew = true;
                break;
            }
            if !grew {
                break;
            }
        } else if !try_reserve_or_grow(retained_account, &mut lease, vec_bytes) {
            break;
        }

        entries.push((label, ids));
    }

    MatchLabelCache {
        inline: [None, None],
        entries,
        _lease: lease,
    }
}

/// The incoming row of a correlated match. An import whose column has an
/// entry in `identities` reads that entity instead of the row's column.
#[derive(Clone, Copy)]
pub(crate) struct CorrelatedInput<'a> {
    pub(crate) endpoint_keys: Option<(&'a str, [i64; 2])>,
    pub(crate) row: &'a Binding,
    pub(crate) identities: &'a [ImportIdentity<'a>],
}

fn validate_program(program: &GraphMatchProgram) -> Result<()> {
    if program.steps.len() > MAX_MATCH_STEPS {
        return Err(HawDBError::Execution(
            "MATCH exceeds maximum pattern depth".to_string(),
        ));
    }
    for step in &program.steps {
        if let GraphMatchStep::Expand {
            relationship,
            rel_type,
            properties,
            min_hops,
            max_hops,
            hop_predicate,
            path_variable,
            ..
        } = step
            && (*min_hops != 1 || *max_hops != 1)
        {
            if rel_type.is_empty() {
                return Err(HawDBError::Execution(
                    "bounded MATCH expansion requires a typed pattern".to_string(),
                ));
            }
            if (relationship.is_some()
                || !properties.is_empty()
                || hop_predicate.is_some()
                || path_variable.is_some())
                && (*max_hops == crate::traversal::UNBOUNDED_EXPAND_MAX_HOPS
                    || *max_hops > hawdb_plan_cypher::MAX_SHORTEST_PATH_HOPS)
            {
                return Err(HawDBError::Execution(format!(
                    "bounded MATCH expansion with variables, properties, or inline WHERE requires a finite max_hops <= {}",
                    hawdb_plan_cypher::MAX_SHORTEST_PATH_HOPS
                )));
            }
        }
    }
    Ok(())
}

struct BoundNodeStep<'a> {
    index: usize,
    variable: &'a str,
    node: NodeRecord,
    hop: Option<usize>,
}

struct MatchRuntime<'a> {
    pub(crate) endpoint_keys: Option<(&'a str, [i64; 2])>,
    indexed: indexed_node::IndexedNodeStats<'a>,
    program: &'a GraphMatchProgram,
    placed: PlacedPredicate<'a>,
    prepared_predicate: Option<crate::expression::PreparedPredicate<'a>>,
    resolved_labels: MatchLabelCache<'a>,
    /// Bounded cache of unique variable-name keys (`<= program` variables)
    /// reused across fanout slots and relationship bindings (#2341).
    variable_keys: RefCell<Vec<std::sync::Arc<str>>>,
    /// Set while the current partial candidate carries an early conjunct
    /// whose evaluation failed. Its descendants then skip early filtering
    /// and evaluate the whole predicate after the last step, so a candidate
    /// that never completes, or that a text-earlier conjunct rejects, raises
    /// no error the end-of-match evaluation would not have raised.
    deferred: Cell<bool>,
    store: &'a dyn GraphExecutionRead,
    context: MatchContext<'a>,
    account: &'a QueryMemoryAccount,
    source_account: &'a QueryMemoryAccount,
    scoring: bool,
    /// Charged for each visited candidate when the program runs inside an
    /// expression, whose work is bounded per evaluation.
    candidate: Option<&'a dyn Fn() -> Result<()>>,
    /// List-column id sets of `node IN column` conjuncts for this input row.
    memberships: membership::MembershipSets,
}

/// The rest of a one-hop step after its relationship is bound.
struct EdgeTarget<'p, 'l> {
    /// Conjuncts on the relationship, run before the target is read.
    conjuncts: &'p [&'p Predicate],
    pattern: &'p GraphMatchNode,
    labels: Option<&'l [hawdb_core::LabelId]>,
    /// The target to read, or `None` when the step's target is bound.
    neighbor: Option<NodeId>,
    /// The bound relationship's size, which shares the target's read budget.
    edge_bytes: usize,
}

/// One candidate target of an expansion step.
enum Target {
    /// The step's target variable is already bound to this node id.
    Bound,
    /// A record read for an unbound target variable.
    Read(NodeRecord),
}

enum TargetReadLease {
    Scoped(#[allow(dead_code)] Option<QueryMemoryLease>),
    Boxed(#[allow(dead_code)] Box<dyn GraphReadAllocation>),
}

struct PreparedRowLeases {
    row: QueryMemoryLease,
    storage: Option<AdmittedVec<Box<dyn GraphReadAllocation>>>,
}

impl PreparedRowLeases {
    fn push_storage(
        &mut self,
        account: &QueryMemoryAccount,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        allocation: Box<dyn GraphReadAllocation>,
    ) -> Result<()> {
        if self.storage.is_none() {
            let mut admit = |bytes| admit_graph_read(account, task_context, bytes);
            let admission = GraphReadAdmission::new(&mut admit);
            self.storage = Some(AdmittedVec::new(&admission)?);
        }
        self.storage
            .as_mut()
            .expect("initialized storage lease vector")
            .try_push(allocation)
    }
}

impl MatchRuntime<'_> {
    fn cached_variable_key(&self, variable: &str) -> std::sync::Arc<str> {
        let mut keys = self.variable_keys.borrow_mut();
        if let Some(key) = keys.iter().find(|key| key.as_ref() == variable) {
            return std::sync::Arc::clone(key);
        }
        let key: std::sync::Arc<str> = std::sync::Arc::from(variable);
        keys.push(std::sync::Arc::clone(&key));
        key
    }

    fn labels_for(&self, label: &str) -> Option<Cow<'_, [hawdb_core::LabelId]>> {
        self.resolved_labels
            .get_or_resolve(self.context.catalog, label)
    }

    /// The properties a node variable's reads are limited to, if any.
    fn projection(&self, variable: &str) -> Option<&BTreeSet<String>> {
        if self.scoring {
            return None;
        }
        self.program.projected_nodes.get(variable)
    }

    /// The properties a relationship variable's reads are limited to, if any.
    fn relationship_projection(&self, variable: &str) -> Option<&BTreeSet<String>> {
        if self.scoring {
            return None;
        }
        self.program.projected_relationships.get(variable)
    }

    /// Reads an unbound target, limited to its projection, with an admitted
    /// lease retained by the caller while the record is bound.
    /// `related_bytes` is the size of the relationship read with it, which
    /// shares the read budget.
    fn read_target(
        &self,
        variable: &str,
        id: NodeId,
        label_ids: Option<&[hawdb_core::LabelId]>,
        related_bytes: usize,
    ) -> Result<Option<(NodeRecord, TargetReadLease)>> {
        let memory = self.adjacency_memory();
        let task_context = self.context.task_context;
        if let Some(properties) = self.projection(variable) {
            return projected_node_with_lease(
                self.store,
                id,
                label_ids,
                properties,
                &mut |bytes| memory.admit_node_lease(bytes, related_bytes, task_context),
                task_context,
            )
            .map(|node| node.map(|(node, lease)| (node, TargetReadLease::Scoped(lease))));
        }
        let mut admit = |bytes| {
            memory
                .admit_node(bytes, related_bytes, task_context)
                .map(Some)
        };
        match self.store.node_with_allocation(
            id,
            label_ids,
            &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                &mut admit,
                task_context,
            ),
        )? {
            AdmittedNodeRead::Node(node) => {
                let (node, allocation) = node.into_parts();
                Ok(Some((node, TargetReadLease::Boxed(allocation))))
            }
            // This admission never requests Stop; it fails instead.
            AdmittedNodeRead::Missing | AdmittedNodeRead::Stopped => Ok(None),
        }
    }

    fn adjacency_memory(&self) -> AdjacencyReadMemory<'_> {
        AdjacencyReadMemory {
            budget_bytes: self.context.query_memory_bytes.get(),
            account: Some(self.source_account),
        }
    }

    /// The working row for one input: moved from an owned input, copied from
    /// a borrowed one (#1615). Imports resolve from the unmodified input
    /// before the row is taken; an import's error surfaces at that import,
    /// after the reads of the imports before it.
    fn prepare(
        &self,
        input: Cow<'_, Binding>,
        identities: &[ImportIdentity<'_>],
    ) -> Result<(Binding, PreparedRowLeases)> {
        let mut leases = PreparedRowLeases {
            row: admit_graph_read_lease(
                self.source_account,
                self.context.task_context,
                binding_memory_bytes(&input),
            )?,
            storage: None,
        };
        let mut resolved = Vec::with_capacity(self.program.imports.len());
        for import in &self.program.imports {
            let resolution = match identities
                .iter()
                .find(|identity| identity.column == import.column)
            {
                Some(identity) => Ok(Some(identity.identity)),
                None => resolve_import(&input, import),
            };
            let failed = resolution.is_err();
            resolved.push(resolution);
            if failed {
                break;
            }
        }
        let mut row = input.into_owned();
        for name in &self.program.introduced {
            row.nodes.discard(name);
            row.relationships.discard(name);
            row.values.remove(name);
        }
        for (import, resolution) in self.program.imports.iter().zip(resolved) {
            row.nodes.discard(&import.variable);
            row.relationships.discard(&import.variable);
            let Some(ResolvedImport { id, source }) = resolution? else {
                row.values.insert(import.variable.clone(), Value::Null);
                continue;
            };
            match import.kind {
                GraphEntityKind::Node
                    if let Some(properties) = self.projection(&import.variable) =>
                {
                    let node = projected_node_with_lease(
                        self.store,
                        NodeId(id),
                        None,
                        properties,
                        &mut |bytes| {
                            admit_graph_read_lease(
                                self.source_account,
                                self.context.task_context,
                                bytes
                                    .saturating_add(import.variable.len())
                                    .saturating_add(1024),
                            )
                            .map(Some)
                        },
                        self.context.task_context,
                    )?;
                    let Some((node, lease)) = node else {
                        return Err(HawDBError::Execution(
                            "bound node disappeared during MATCH".to_string(),
                        ));
                    };
                    if let Some(lease) = lease
                        && let Err(unabsorbed) = leases.row.absorb(lease)
                    {
                        drop(unabsorbed);
                        return Err(HawDBError::Execution(
                            "query memory lease account mismatch".to_string(),
                        ));
                    }
                    let key = self.cached_variable_key(&import.variable);
                    row.nodes.insert_inline_shared(&key, node);
                }
                GraphEntityKind::Node => {
                    let mut admit_node = |bytes: usize| {
                        admit_graph_read(
                            self.source_account,
                            self.context.task_context,
                            bytes
                                .saturating_add(import.variable.len())
                                .saturating_add(1024),
                        )
                        .map(Some)
                    };
                    let AdmittedNodeRead::Node(node) = self.store.node_with_allocation(
                        NodeId(id),
                        None,
                        &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                            &mut admit_node,
                            self.context.task_context,
                        ),
                    )?
                    else {
                        return Err(HawDBError::Execution(
                            "bound node disappeared during MATCH".to_string(),
                        ));
                    };
                    let (node, allocation) = node.into_parts();
                    leases.push_storage(
                        self.source_account,
                        self.context.task_context,
                        allocation,
                    )?;
                    let key = self.cached_variable_key(&import.variable);
                    row.nodes.insert_inline_shared(&key, node);
                }
                GraphEntityKind::Relationship => {
                    let source = NodeId(
                        source.expect("relationships always import their source from the column"),
                    );
                    // A point read sees the record the source's outgoing
                    // adjacency would list under this id (#1644).
                    let read = self.store.relationship_with_allocation(
                        RelId(id),
                        &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                            &mut |bytes| {
                                admit_graph_read(
                                    self.source_account,
                                    self.context.task_context,
                                    bytes
                                        .saturating_add(import.variable.len())
                                        .saturating_add(1024),
                                )
                                .map(Some)
                            },
                            self.context.task_context,
                        ),
                    )?;
                    let disappeared = || {
                        HawDBError::Execution(
                            "bound relationship disappeared during MATCH".to_string(),
                        )
                    };
                    let AdmittedRelationshipRead::Relationship(relationship) = read else {
                        return Err(disappeared());
                    };
                    let (relationship, allocation) = relationship.into_parts();
                    if relationship.source != source {
                        return Err(disappeared());
                    }
                    leases.push_storage(
                        self.source_account,
                        self.context.task_context,
                        allocation,
                    )?;
                    let key = self.cached_variable_key(&import.variable);
                    row.relationships.insert_inline_shared(&key, relationship);
                }
            }
        }
        Ok((row, leases))
    }

    /// Runs the conjuncts placed before step `index`, then the step. A
    /// conjunct that is false or NULL drops the partial candidate: the final
    /// conjunction could not be true for any completion of it.
    fn visit(
        &self,
        index: usize,
        row: &mut Binding,
        used: &mut BTreeSet<RelId>,
        emit: &mut dyn FnMut(&Binding) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let mut tracked = if used.is_empty() {
            UsedRelationships::Empty
        } else {
            UsedRelationships::Many(std::mem::take(used))
        };
        let result = self.visit_with_slot(index, row, &mut tracked, &mut EmitSlot::Borrowed(emit));
        match tracked {
            UsedRelationships::Empty => {}
            UsedRelationships::One(id) => {
                used.insert(id);
            }
            UsedRelationships::Many(set) => {
                *used = set;
            }
        }
        result
    }

    fn visit_with_slot(
        &self,
        index: usize,
        row: &mut Binding,
        used: &mut UsedRelationships,
        emit: &mut EmitSlot<'_>,
    ) -> Result<ScanControl> {
        runtime_checkpoint(self.context.task_context)?;
        self.charge_candidate()?;
        let conjuncts = self
            .placed
            .early
            .get(index)
            .map(Vec::as_slice)
            .unwrap_or_default();
        if self.deferred.get() || conjuncts.is_empty() {
            return self.visit_step(index, row, used, emit);
        }
        for conjunct in conjuncts {
            match self.conjunct_holds(conjunct, row) {
                Ok(true) => {}
                Ok(false) => return Ok(ScanControl::Continue),
                Err(HawDBError::Execution(_)) => {
                    // Cancellation is sticky; report it now rather than defer.
                    runtime_checkpoint(self.context.task_context)?;
                    self.deferred.set(true);
                    let control = self.visit_step(index, row, used, emit);
                    self.deferred.set(false);
                    return control;
                }
                Err(error) => return Err(error),
            }
        }
        self.visit_step(index, row, used, emit)
    }

    fn charge_candidate(&self) -> Result<()> {
        self.candidate.map_or(Ok(()), |candidate| candidate())
    }

    fn predicate_context(&self) -> crate::expression::PredicateEvaluationContext<'_> {
        crate::expression::PredicateEvaluationContext {
            catalog: self.context.catalog,
            store: self.store,
            observer: self.context.observer,
            adjacency_memory: self.adjacency_memory(),
            task_context: self.context.task_context,
            prepared: self.prepared_predicate.as_ref(),
        }
    }

    fn conjunct_holds(&self, conjunct: &Predicate, row: &Binding) -> Result<bool> {
        let context = self.predicate_context();
        crate::expression::evaluate_predicate_with_prepared_context(conjunct, row, &context)
    }

    /// Accepts a complete match. Conjuncts that ran early were true, so the
    /// remaining ones decide, in their original order.
    fn complete_match_holds(&self, row: &Binding) -> Result<bool> {
        let full;
        let conjuncts: &[&Predicate] = match &self.program.predicate {
            Some(predicate) if self.deferred.get() => {
                full = [predicate];
                &full
            }
            _ => &self.placed.last,
        };
        if conjuncts.is_empty() {
            return Ok(true);
        }
        let context = self.predicate_context();
        crate::expression::evaluate_conjunction_with_prepared_context(conjuncts, row, &context)
    }

    fn visit_step(
        &self,
        index: usize,
        row: &mut Binding,
        used: &mut UsedRelationships,
        emit: &mut EmitSlot<'_>,
    ) -> Result<ScanControl> {
        let Some(step) = self.program.steps.get(index) else {
            if !self.complete_match_holds(row)? {
                return Ok(ScanControl::Continue);
            }
            return emit.emit_borrowed(row);
        };
        match step {
            GraphMatchStep::Node(pattern) => {
                if let Some(node) = row.nodes.get(&pattern.variable) {
                    return if self.node_matches(pattern, node) {
                        self.visit_with_slot(index + 1, row, used, emit)
                    } else {
                        Ok(ScanControl::Continue)
                    };
                }
                if row.values.get(&pattern.variable) == Some(&Value::Null) {
                    return Ok(ScanControl::Continue);
                }
                let labels = self.labels_for(&pattern.label);
                let label = labels.as_deref().and_then(|labels| {
                    if let [label] = labels {
                        Some(*label)
                    } else {
                        None
                    }
                });
                let lookup = self.indexed_node_access(pattern, label, row)?;
                // The node joins the row this visit already owns; admission
                // covers its record and slot, not another copy of the row.
                let mut admit = |bytes: usize| {
                    crate::store::admit_graph_read(
                        self.source_account,
                        self.context.task_context,
                        bytes.saturating_add(1024 + pattern.variable.len()),
                    )
                    .map(Some)
                };
                let mut allocator =
                    hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                        &mut admit,
                        self.context.task_context,
                    );
                let visited = Cell::new(0usize);
                let matched = Cell::new(0usize);
                let mut bind = |node: NodeRecord| {
                    runtime_checkpoint(self.context.task_context)?;
                    self.charge_candidate()?;
                    visited.set(visited.get().saturating_add(1));
                    if !self.node_matches(pattern, &node) {
                        return Ok(ScanControl::Continue);
                    }
                    if index == 0
                        && let Some((property, [a, b])) = self.endpoint_keys
                    {
                        match node.properties.get(property) {
                            Some(Value::Int(value)) if *value != a && *value != b => {
                                return Ok(ScanControl::Continue);
                            }
                            None | Some(Value::Null) => {
                                return Ok(ScanControl::Continue);
                            }
                            _ => {}
                        }
                    }
                    self.visit_bound(
                        BoundNodeStep {
                            index,
                            variable: &pattern.variable,
                            node,
                            hop: None,
                        },
                        row,
                        used,
                        &mut EmitSlot::Cow(&mut |row| {
                            matched.set(matched.get().saturating_add(1));
                            emit.emit_cow(row)
                        }),
                    )
                };
                let control = match (lookup.as_ref(), self.projection(&pattern.variable)) {
                    (Some(lookup), Some(properties)) => {
                        let mut admit = |bytes: usize| {
                            crate::store::admit_graph_read(
                                self.source_account,
                                self.context.task_context,
                                bytes.saturating_add(1024 + pattern.variable.len()),
                            )
                        };
                        let mut allocator =
                            hawdb_storage_contracts::read_view::GraphReadAllocator::new(
                                &mut admit,
                                self.context.task_context,
                            );
                        let mut visit = |node: hawdb_storage_contracts::ProjectedNodeRecord| {
                            bind(NodeRecord {
                                id: node.id,
                                labels: node.labels,
                                properties: node.properties,
                            })
                        };
                        let hawdb_plan_cypher::NodeProjectionAccess::PropertyValues {
                            property,
                            values,
                        } = &lookup.access
                        else {
                            unreachable!()
                        };
                        if !self.store.is_out_of_core()
                            && let Some(control) = self
                                .store
                                .visit_indexed_projected_nodes_by_property_admitted(
                                    lookup.label,
                                    property,
                                    values,
                                    properties,
                                    &mut allocator,
                                    &mut visit,
                                )?
                        {
                            Ok(control)
                        } else {
                            self.store.visit_projected_nodes_by_access_admitted(
                                lookup.label,
                                &lookup.access,
                                properties,
                                &mut allocator,
                                &mut visit,
                            )
                        }
                    }
                    (Some(lookup), None) => self.store.visit_nodes_by_access_with_allocation(
                        lookup.label,
                        &lookup.access,
                        &mut allocator,
                        &mut |input| {
                            let (node, _allocation) = input.into_parts();
                            bind(node)
                        },
                    ),
                    (None, Some(properties)) => self.store.visit_projected_node_refs_with_lease(
                        label,
                        properties,
                        self.context.task_context,
                        &mut |bytes: usize| {
                            admit_graph_read_lease(
                                self.source_account,
                                self.context.task_context,
                                bytes.saturating_add(1024 + pattern.variable.len()),
                            )
                            .map(Some)
                        },
                        &mut |node| {
                            runtime_checkpoint(self.context.task_context)?;
                            self.charge_candidate()?;
                            visited.set(visited.get().saturating_add(1));
                            if !self.node_matches_ref(pattern, &node) {
                                return Ok(ScanControl::Continue);
                            }
                            let node = node.into_projected(properties);
                            self.visit_bound(
                                BoundNodeStep {
                                    index,
                                    variable: &pattern.variable,
                                    node: NodeRecord {
                                        id: node.id,
                                        labels: node.labels,
                                        properties: node.properties,
                                    },
                                    hop: None,
                                },
                                row,
                                used,
                                &mut EmitSlot::Cow(&mut |row| {
                                    matched.set(matched.get().saturating_add(1));
                                    emit.emit_cow(row)
                                }),
                            )
                        },
                    ),
                    (None, None) => self.store.visit_nodes_with_allocation(
                        label,
                        &mut allocator,
                        &mut |input| {
                            let (node, _allocation) = input.into_parts();
                            bind(node)
                        },
                    ),
                }?;
                if let Some(lookup) = lookup.as_ref().filter(|lookup| lookup.reported) {
                    let total = self.store.node_count_for_label(Some(lookup.label));
                    self.indexed
                        .record(lookup, total, visited.get(), matched.get());
                }
                Ok(control)
            }
            GraphMatchStep::Expand {
                source,
                relationship,
                rel_type,
                rel_types,
                properties,
                direction,
                min_hops,
                max_hops,
                target,
                hop_predicate,
                materialize_relationships,
                path_variable,
            } => {
                let bounded = *min_hops != 1 || *max_hops != 1;
                let Some(source_id) = row.nodes.get(source).map(|node| node.id) else {
                    if row.values.get(source) == Some(&Value::Null) {
                        return Ok(ScanControl::Continue);
                    }
                    return Err(HawDBError::Execution(format!(
                        "missing MATCH source '{source}'"
                    )));
                };
                // `None` reads every type. Otherwise the step reads these
                // types: its one type, or the disjunction's types that exist.
                let single;
                let disjunction: Vec<RelTypeId>;
                let rel_type_ids = if !rel_types.is_empty() {
                    disjunction = rel_types
                        .iter()
                        .filter_map(|name| self.context.catalog.rel_type_id(name))
                        .collect();
                    Some(disjunction.as_slice())
                } else if rel_type.is_empty() {
                    None
                } else {
                    single = self.context.catalog.rel_type_id(rel_type);
                    Some(single.as_slice())
                };
                let rel_type_ids = match rel_type_ids {
                    Some([]) => {
                        // No named type exists, so only a zero-hop trail matches.
                        if *min_hops == 0 {
                            let labels = self.labels_for(&target.label);
                            return visit_zero_hop_expand_target(
                                self.store,
                                source_id,
                                labels.as_deref(),
                                *max_hops,
                                self.adjacency_memory(),
                                self.context.task_context,
                                &mut |node, hop| {
                                    let rel_lease = if bounded && *materialize_relationships {
                                        match relationship.as_ref() {
                                            Some(rel_var) => {
                                                let list = Value::List(Vec::new());
                                                let lease = self.source_account.reserve(
                                                    value_memory_bytes(&list)
                                                        .saturating_add(rel_var.len()),
                                                )?;
                                                row.values.insert(rel_var.clone(), list);
                                                Some((rel_var.as_str(), lease))
                                            }
                                            None => None,
                                        }
                                    } else {
                                        None
                                    };
                                    let path_lease = if bounded {
                                        match path_variable.as_ref() {
                                            Some(path_var) => {
                                                let path_val = path_value(
                                                    vec![node_value(&node, self.context.catalog)],
                                                    Vec::new(),
                                                );
                                                let lease = self.source_account.reserve(
                                                    value_memory_bytes(&path_val)
                                                        .saturating_add(path_var.len()),
                                                )?;
                                                row.values.insert(path_var.clone(), path_val);
                                                Some((path_var.as_str(), lease))
                                            }
                                            None => None,
                                        }
                                    } else {
                                        None
                                    };
                                    let control = self.visit_target(
                                        index,
                                        row,
                                        used,
                                        target,
                                        (Target::Read(node), hop),
                                        emit,
                                    );
                                    if let Some((path_var, _lease)) = path_lease {
                                        row.values.remove(path_var);
                                    }
                                    if let Some((rel_var, _lease)) = rel_lease {
                                        row.values.remove(rel_var);
                                    }
                                    control
                                },
                            );
                        }
                        return Ok(ScanControl::Continue);
                    }
                    rel_type_ids => rel_type_ids,
                };
                let labels = self.labels_for(&target.label);
                // A bound target is compared by id and matched against its
                // bound record; reading it again would return the same node.
                let bound_target = row.nodes.get(&target.variable).map(|node| node.id);
                let no_properties = BTreeSet::new();
                let target_properties = if bound_target.is_some() {
                    Some(&no_properties)
                } else {
                    self.projection(&target.variable)
                };
                let observed = |node: NodeRecord| match bound_target {
                    Some(_) => Target::Bound,
                    None => Target::Read(node),
                };
                if bounded {
                    // Trails exclude relationships bound earlier in the
                    // pattern, and later steps exclude the trail's own.
                    let _excluded = self
                        .account
                        .reserve(used.len().saturating_mul(USED_RELATIONSHIP_BYTES))?;
                    let excluded = used.to_btree_set();
                    // Validation rejects untyped bounded steps before any row.
                    let Some(rel_type_ids) = rel_type_ids else {
                        return Err(HawDBError::Execution(
                            "bounded MATCH expansion requires a typed pattern".to_string(),
                        ));
                    };
                    if hop_predicate.is_none()
                        && properties.is_empty()
                        && !*materialize_relationships
                        && path_variable.is_none()
                    {
                        return visit_bounded_expand_trails(
                            self.store,
                            BoundedTrailSpec {
                                source: source_id,
                                rel_type_ids,
                                direction: *direction,
                                target_label_ids: labels.as_deref(),
                                min_hops: *min_hops,
                                max_hops: *max_hops,
                            },
                            &excluded,
                            target_properties,
                            self.adjacency_memory(),
                            self.context.task_context,
                            &mut |node, hop, trail| {
                                if bound_target.is_some_and(|id| id != node.id) {
                                    return Ok(ScanControl::Continue);
                                }
                                let _used = self
                                    .account
                                    .reserve(trail.len().saturating_mul(USED_RELATIONSHIP_BYTES))?;
                                used.extend(trail.iter().copied());
                                let control = self.visit_target(
                                    index,
                                    row,
                                    used,
                                    target,
                                    (observed(node), hop),
                                    emit,
                                );
                                for id in trail {
                                    used.remove(id);
                                }
                                control
                            },
                        );
                    }
                    let rel_projection = relationship
                        .as_deref()
                        .filter(|_| !*materialize_relationships && path_variable.is_none())
                        .and_then(|name| self.relationship_projection(name));
                    let mut _source_node_lease = None;
                    let source_node = if path_variable.is_some()
                        && let Some(node) = row.nodes.get(source)
                    {
                        _source_node_lease = Some(self.account.reserve(node_memory_bytes(node))?);
                        Some(node.clone())
                    } else {
                        None
                    };
                    struct BoundedHopVisitor<'a, 'b, 'r, 'u, 'e, 's> {
                        runtime: &'a MatchRuntime<'b>,
                        row: &'r mut Binding,
                        used: &'u mut UsedRelationships,
                        index: usize,
                        relationship: Option<&'a str>,
                        relationship_key: Option<std::sync::Arc<str>>,
                        target: &'a GraphMatchNode,
                        bound_target: Option<NodeId>,
                        hop_predicate: Option<&'a Predicate>,
                        materialize_relationships: bool,
                        path_variable: Option<&'a str>,
                        emit: &'e mut EmitSlot<'s>,
                    }
                    impl FilteredTrailHooks for BoundedHopVisitor<'_, '_, '_, '_, '_, '_> {
                        fn accept_hop(
                            &mut self,
                            rel: hawdb_storage_contracts::RelRecord,
                        ) -> Result<Option<hawdb_storage_contracts::RelRecord>>
                        {
                            self.runtime.charge_candidate()?;
                            let Some(hp) = self.hop_predicate else {
                                return Ok(Some(rel));
                            };
                            let edge_bytes = relationship_memory_bytes(&rel);
                            let _edge =
                                self.runtime
                                    .source_account
                                    .reserve(edge_bytes.saturating_add(
                                        self.relationship.map_or(0, graph_slot_entry_bytes),
                                    ))?;
                            let hop_context = crate::expression::PredicateEvaluationContext {
                                catalog: self.runtime.context.catalog,
                                store: self.runtime.store,
                                observer: self.runtime.context.observer,
                                adjacency_memory: self.runtime.adjacency_memory(),
                                task_context: self.runtime.context.task_context,
                                prepared: None,
                            };
                            if let Some(rel_var) = self.relationship {
                                let key = self.relationship_key.get_or_insert_with(|| {
                                    self.runtime.cached_variable_key(rel_var)
                                });
                                self.row.relationships.insert_inline_shared(key, rel);
                                let eval =
                                    crate::expression::evaluate_predicate_with_prepared_context(
                                        hp,
                                        self.row,
                                        &hop_context,
                                    );
                                let rel = self
                                    .row
                                    .relationships
                                    .remove(rel_var)
                                    .expect("hop relationship was inserted");
                                Ok(eval?.then_some(rel))
                            } else {
                                let passed =
                                    crate::expression::evaluate_predicate_with_prepared_context(
                                        hp,
                                        self.row,
                                        &hop_context,
                                    )?;
                                Ok(passed.then_some(rel))
                            }
                        }

                        fn on_match(
                            &mut self,
                            node: Option<NodeRecord>,
                            hop: usize,
                            trail: &[RelId],
                            records: &[hawdb_storage_contracts::RelRecord],
                            path_nodes: &[NodeRecord],
                        ) -> Result<ScanControl> {
                            let target_id = match (&node, path_nodes.last()) {
                                (Some(node), _) => node.id,
                                (None, Some(node)) => node.id,
                                (None, None) => {
                                    return Err(HawDBError::Execution(
                                        "trail match callback omitted both target node and path nodes"
                                            .into(),
                                    ));
                                }
                            };
                            if self.bound_target.is_some_and(|id| id != target_id) {
                                return Ok(ScanControl::Continue);
                            }
                            let _target_copy_lease;
                            let observed = match self.bound_target {
                                Some(_) => {
                                    _target_copy_lease = None;
                                    Target::Bound
                                }
                                None => match node {
                                    Some(node) => {
                                        _target_copy_lease = None;
                                        Target::Read(node)
                                    }
                                    None => {
                                        let node = path_nodes.last().expect("checked above");
                                        _target_copy_lease = Some(
                                            self.runtime
                                                .account
                                                .reserve(node_memory_bytes(node))?,
                                        );
                                        Target::Read(node.clone())
                                    }
                                },
                            };
                            let _used = self
                                .runtime
                                .account
                                .reserve(trail.len().saturating_mul(USED_RELATIONSHIP_BYTES))?;
                            self.used.extend(trail.iter().copied());
                            let list_lease = if self.materialize_relationships
                                && let Some(rel_var) = self.relationship
                            {
                                let list = Value::List(
                                    records
                                        .iter()
                                        .map(|record| {
                                            relationship_value(record, self.runtime.context.catalog)
                                        })
                                        .collect(),
                                );
                                let lease = self.runtime.source_account.reserve(
                                    value_memory_bytes(&list).saturating_add(rel_var.len()),
                                )?;
                                self.row.values.insert(rel_var.to_string(), list);
                                Some((rel_var, lease))
                            } else {
                                None
                            };
                            let path_lease = if let Some(path_var) = self.path_variable {
                                let path_val = path_value(
                                    path_nodes
                                        .iter()
                                        .map(|n| node_value(n, self.runtime.context.catalog))
                                        .collect(),
                                    records
                                        .iter()
                                        .map(|r| {
                                            relationship_value(r, self.runtime.context.catalog)
                                        })
                                        .collect(),
                                );
                                let lease = self.runtime.source_account.reserve(
                                    value_memory_bytes(&path_val).saturating_add(path_var.len()),
                                )?;
                                self.row.values.insert(path_var.to_string(), path_val);
                                Some((path_var, lease))
                            } else {
                                None
                            };
                            let control = self.runtime.visit_target(
                                self.index,
                                self.row,
                                self.used,
                                self.target,
                                (observed, hop),
                                self.emit,
                            );
                            if let Some((path_var, _lease)) = path_lease {
                                self.row.values.remove(path_var);
                            }
                            if let Some((rel_var, _lease)) = list_lease {
                                self.row.values.remove(rel_var);
                            }
                            for id in trail {
                                self.used.remove(id);
                            }
                            control
                        }
                    }
                    let mut visitor = BoundedHopVisitor {
                        runtime: self,
                        row,
                        used,
                        index,
                        relationship: relationship.as_deref(),
                        relationship_key: None,
                        target,
                        bound_target,
                        hop_predicate: hop_predicate.as_deref(),
                        materialize_relationships: *materialize_relationships,
                        path_variable: path_variable.as_deref(),
                        emit,
                    };
                    return visit_bounded_expand_filtered_trails(
                        self.store,
                        BoundedTrailSpec {
                            source: source_id,
                            rel_type_ids,
                            direction: *direction,
                            target_label_ids: labels.as_deref(),
                            min_hops: *min_hops,
                            max_hops: *max_hops,
                        },
                        FilteredTrailOptions {
                            excluded: &excluded,
                            target_properties,
                            rel_properties: properties,
                            rel_projection,
                            materialize_relationships: *materialize_relationships,
                            materialize_path: path_variable.is_some(),
                            source_node: source_node.as_ref(),
                            observer: self.context.observer,
                        },
                        self.adjacency_memory(),
                        self.context.task_context,
                        &mut visitor,
                    );
                }
                let bound_relationship = relationship
                    .as_ref()
                    .and_then(|name| row.relationships.get(name))
                    .map(|record| record.id);
                if relationship
                    .as_ref()
                    .is_some_and(|name| row.values.get(name) == Some(&Value::Null))
                {
                    return Ok(ScanControl::Continue);
                }
                if relationship.is_none() && properties.is_empty() && hop_predicate.is_none() {
                    // Nothing reads an anonymous relationship without property
                    // constraints beyond its id and endpoint.
                    return visit_step_types(rel_type_ids, &mut |rel_type_id| {
                        visit_one_hop_adjacency_entries(
                            self.store,
                            source_id,
                            rel_type_id,
                            *direction,
                            self.adjacency_memory(),
                            self.context.task_context,
                            &mut |relationship_id, neighbor| {
                                if used.contains(&relationship_id)
                                    || bound_target.is_some_and(|id| id != neighbor)
                                {
                                    return Ok(ScanControl::Continue);
                                }
                                if bound_target.is_none()
                                    && self.membership_rejects(
                                        index,
                                        &target.variable,
                                        neighbor,
                                        row,
                                    )?
                                {
                                    return Ok(ScanControl::Continue);
                                }
                                let (observed, _allocation) = match bound_target {
                                    Some(_) => (Target::Bound, None),
                                    None => match self.read_target(
                                        &target.variable,
                                        neighbor,
                                        labels.as_deref(),
                                        0,
                                    )? {
                                        Some((node, allocation)) => {
                                            (Target::Read(node), Some(allocation))
                                        }
                                        None => return Ok(ScanControl::Continue),
                                    },
                                };
                                let _used = self.account.reserve(USED_RELATIONSHIP_BYTES)?;
                                used.insert(relationship_id);
                                let control = self.visit_target(
                                    index,
                                    row,
                                    used,
                                    target,
                                    (observed, 1),
                                    emit,
                                );
                                used.remove(&relationship_id);
                                control
                            },
                        )
                    });
                }
                // Conjuncts on this relationship run before its target is read.
                let edge_conjuncts = self
                    .placed
                    .edge
                    .get(index)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let projection = match relationship {
                    Some(variable) if bound_relationship.is_none() => {
                        self.relationship_projection(variable)
                    }
                    _ => None,
                };
                let relationship_key: Option<std::sync::Arc<str>> = match relationship {
                    Some(variable) if bound_relationship.is_none() => {
                        Some(self.cached_variable_key(variable.as_str()))
                    }
                    _ => None,
                };
                let edge_var = relationship.as_deref().filter(|var| {
                    hop_predicate.is_none()
                        && bound_relationship.is_none()
                        && !row.nodes.contains_key(var)
                });
                let deferred_before = self.deferred.get();
                visit_step_types(rel_type_ids, &mut |rel_type_id| {
                    visit_one_hop_relationship_records_filtered(
                        self.store,
                        OneHopRecordSpec {
                            source: source_id,
                            rel_type_id,
                            direction: *direction,
                            rel_properties: properties,
                            projection,
                        },
                        self.adjacency_memory(),
                        self.context.observer,
                        self.context.task_context,
                        &mut |edge, neighbor| {
                            if bound_relationship.is_some_and(|id| id != edge.id)
                                || bound_target.is_some_and(|id| id != neighbor)
                                || !properties_match(properties, &edge.properties)
                            {
                                return Ok(false);
                            }
                            if !deferred_before && let Some(var) = edge_var {
                                for conjunct in edge_conjuncts {
                                    let Predicate::PropertyCompare {
                                        variable: cmp_var,
                                        property,
                                        op,
                                        value,
                                    } = conjunct
                                    else {
                                        break;
                                    };
                                    if cmp_var != var
                                        || projection
                                            .is_some_and(|required| !required.contains(property))
                                    {
                                        break;
                                    }
                                    if !crate::expression::predicate_ordering_truth(
                                        edge.properties.get(property),
                                        *op,
                                        value,
                                    )
                                    .is_true()
                                    {
                                        return Ok(false);
                                    }
                                }
                            }
                            Ok(true)
                        },
                        &mut |edge, neighbor| {
                            if used.contains(&edge.id) {
                                return Ok(ScanControl::Continue);
                            }
                            let edge_bytes = relationship_memory_bytes(&edge);
                            let _used = self.account.reserve(USED_RELATIONSHIP_BYTES)?;
                            let _edge = self.source_account.reserve(
                                edge_bytes.saturating_add(
                                    relationship
                                        .as_ref()
                                        .map_or(0, |name| graph_slot_entry_bytes(name)),
                                ),
                            )?;
                            let edge_id = edge.id;
                            used.insert(edge_id);
                            // A bound relationship keeps its record: the ids match.
                            let inserted = match relationship_key.as_ref() {
                                Some(key) => {
                                    row.relationships.insert_inline_shared(key, edge);
                                    Some(key.as_ref())
                                }
                                None => None,
                            };
                            let hop_passed = match hop_predicate {
                                Some(hp) => {
                                    let hop_context =
                                        crate::expression::PredicateEvaluationContext {
                                            catalog: self.context.catalog,
                                            store: self.store,
                                            observer: self.context.observer,
                                            adjacency_memory: self.adjacency_memory(),
                                            task_context: self.context.task_context,
                                            prepared: None,
                                        };
                                    crate::expression::evaluate_predicate_with_prepared_context(
                                        hp,
                                        row,
                                        &hop_context,
                                    )
                                }
                                None => Ok(true),
                            };
                            let control = match hop_passed {
                                Ok(true) => self.visit_edge_target(
                                    index,
                                    row,
                                    used,
                                    EdgeTarget {
                                        conjuncts: edge_conjuncts,
                                        pattern: target,
                                        labels: labels.as_deref(),
                                        neighbor: bound_target.is_none().then_some(neighbor),
                                        edge_bytes,
                                    },
                                    emit,
                                ),
                                Ok(false) => Ok(ScanControl::Continue),
                                Err(error) => Err(error),
                            };
                            if let Some(variable) = inserted {
                                row.relationships.discard(variable);
                            }
                            used.remove(&edge_id);
                            control
                        },
                    )
                })
            }
            GraphMatchStep::ShortestPath(step) => {
                self.visit_shortest_paths(index, row, used, step, emit)
            }
        }
    }

    /// Runs `conjuncts` on the relationship step `index` has just bound in
    /// `row`, then reads the step's target, `neighbor` when it is unbound, and
    /// continues with it. A false or NULL conjunct drops the relationship
    /// before its target is read, as it would drop the candidate after the
    /// step. A failing one defers the whole predicate to the end of the match
    /// for this candidate, as [`Self::visit`] does.
    fn visit_edge_target(
        &self,
        index: usize,
        row: &mut Binding,
        used: &mut UsedRelationships,
        edge: EdgeTarget<'_, '_>,
        emit: &mut EmitSlot<'_>,
    ) -> Result<ScanControl> {
        let EdgeTarget {
            conjuncts,
            pattern,
            labels,
            neighbor,
            edge_bytes,
        } = edge;
        let mut defer = false;
        if !self.deferred.get() {
            for conjunct in conjuncts {
                match self.conjunct_holds(conjunct, row) {
                    Ok(true) => {}
                    Ok(false) => return Ok(ScanControl::Continue),
                    Err(HawDBError::Execution(_)) => {
                        // Cancellation is sticky; report it now rather than defer.
                        runtime_checkpoint(self.context.task_context)?;
                        defer = true;
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        if let Some(id) = neighbor
            && !defer
            && self.membership_rejects(index, &pattern.variable, id, row)?
        {
            return Ok(ScanControl::Continue);
        }
        let (observed, _allocation) = match neighbor {
            None => (Target::Bound, None),
            Some(id) => match self.read_target(&pattern.variable, id, labels, edge_bytes)? {
                Some((node, allocation)) => (Target::Read(node), Some(allocation)),
                None => return Ok(ScanControl::Continue),
            },
        };
        if !defer {
            return self.visit_target(index, row, used, pattern, (observed, 1), emit);
        }
        self.deferred.set(true);
        let control = self.visit_target(index, row, used, pattern, (observed, 1), emit);
        self.deferred.set(false);
        control
    }

    /// Binds `step.variable` to `step.node` in the row for the rest of the
    /// pattern, then restores the row. With seed scoring the extended row is a
    /// copy carrying the hop annotation `step.hop`.
    fn visit_bound(
        &self,
        step: BoundNodeStep<'_>,
        row: &mut Binding,
        used: &mut UsedRelationships,
        emit: &mut EmitSlot<'_>,
    ) -> Result<ScanControl> {
        let BoundNodeStep {
            index,
            variable,
            node,
            hop,
        } = step;
        if self.scoring {
            let _lease = self.source_account.reserve(
                binding_memory_bytes(row)
                    .saturating_add(node_memory_bytes(&node))
                    .saturating_add(variable.len()),
            )?;
            let mut key_cache = Some(self.cached_variable_key(variable));
            let nodes = row
                .nodes
                .with_replaced_shared(variable, Some(&mut key_cache), node);
            let mut next = Binding {
                values: row.values.clone(),
                nodes,
                relationships: row.relationships.clone(),
            };
            if let Some(hop) = hop {
                crate::scoring::advance_seed_hop(&mut next, hop, true)?;
            }
            return self.visit_with_slot(index + 1, &mut next, used, emit);
        }
        let _lease = self
            .source_account
            .reserve(node_memory_bytes(&node).saturating_add(graph_slot_entry_bytes(variable)))?;
        let mut key_cache = Some(self.cached_variable_key(variable));
        let next_nodes = row
            .nodes
            .with_replaced_shared(variable, Some(&mut key_cache), node);
        let previous_nodes = std::mem::replace(&mut row.nodes, next_nodes);
        // Evaluate placed conjuncts while this candidate's slot is bound.
        let control = self.visit_with_slot(index + 1, row, used, emit);
        row.nodes = previous_nodes;
        control
    }

    /// Binds the path variable to each selected shortest path between the two
    /// bound endpoints. Relationships bound earlier in the clause are not
    /// traversed, and the path's relationships are unavailable to later steps.
    fn visit_shortest_paths(
        &self,
        index: usize,
        row: &mut Binding,
        used: &mut UsedRelationships,
        step: &GraphMatchShortestPath,
        emit: &mut EmitSlot<'_>,
    ) -> Result<ScanControl> {
        let endpoint = |name: &str| match row.nodes.get(name) {
            Some(node) => Ok(Some(node.id)),
            None if row.values.get(name) == Some(&Value::Null) => Ok(None),
            None => Err(HawDBError::Execution(format!(
                "shortestPath endpoint '{name}' is not bound"
            ))),
        };
        let (Some(source), Some(target)) = (endpoint(&step.source)?, endpoint(&step.target)?)
        else {
            return Ok(ScanControl::Continue);
        };
        let rel_type_id = if step.rel_type.is_empty() {
            None
        } else {
            match self.context.catalog.rel_type_id(&step.rel_type) {
                Some(id) => Some(id),
                // An unknown type has no relationships; only a zero-length
                // path can match.
                None if source != target => return Ok(ScanControl::Continue),
                None => None,
            }
        };
        // The search excludes the relationships bound so far while each path
        // extends `used` in place.
        let _excluded = self
            .account
            .reserve(used.len().saturating_mul(USED_RELATIONSHIP_BYTES))?;
        let excluded = used.to_btree_set();
        let spec = ShortestPathBfsSpec {
            source,
            target,
            direction: step.direction,
            min_hops: step.min_hops,
            max_hops: step.max_hops,
            bounded: step.bounded,
            all: step.selection == ShortestPathSelection::All,
            excluded: &excluded,
        };
        let task_context = self.context.task_context;
        let memory = self.adjacency_memory();
        let mut tracker = OperatorMemoryTracker::with_account(
            self.context.blocking_operator_bytes,
            self.account.clone(),
        );
        let mut checkpoint = || runtime_checkpoint(task_context);
        let mut adjacency =
            |node: NodeId,
             direction: AdjacencyDirection,
             visit: &mut dyn FnMut(RelId, NodeId) -> Result<ScanControl>| {
                // The search needs only relationship ids and neighbors.
                self.store.visit_ordered_adjacency_entries_with_allocation(
                    (node, rel_type_id, direction),
                    memory,
                    &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                        &mut |bytes| memory.admit_node(bytes, 0, task_context).map(Some),
                        task_context,
                    ),
                    &mut |entry| {
                        // An undirected self-loop appears in both adjacency
                        // directions; traverse it once, as other patterns do.
                        if direction == AdjacencyDirection::Incoming
                            && step.direction == hawdb_core::RelationshipDirection::Undirected
                            && entry.neighbor_id == node
                        {
                            return Ok(ScanControl::Continue);
                        }
                        visit(entry.relationship_id, entry.neighbor_id)
                    },
                )
            };
        let adaptive = source != target
            && !spec.all
            && self.context.spill.is_some()
            && task_context.is_some_and(|task| task.external_graph_spill_enabled());
        let resident = adaptive
            && task_context.is_some_and(|task| {
                let hard = self.account.query_budget_bytes().get();
                let used = hard.saturating_sub(self.account.query_available_bytes());
                let target = task.working_memory_target(hard as u64) as usize;
                let available = self
                    .account
                    .available_bytes()
                    .min(target.saturating_sub(used));
                ShortestPathBfs::prefer_resident(self.store.node_count_for_label(None), available)
            });
        let spill = if adaptive && !resident {
            self.context
                .spill
                .map(|(memory, ledger)| {
                    let spill =
                        std::sync::Arc::new(crate::kernel::SpillBudgetTracker::with_ledger(
                            "shortestPath external state",
                            memory,
                            ledger,
                        ));
                    spill
                        .supports_random_read()
                        .map(|supported| supported.then_some(spill))
                })
                .transpose()?
                .flatten()
        } else {
            None
        };
        let _phase = if spill.is_some() {
            self.account.enter_phase(
                std::num::NonZeroUsize::new(ShortestPathBfs::external_startup_bytes())
                    .expect("external discovery state is nonempty"),
            )?
        } else {
            None
        };
        let outcome = ShortestPathBfs::search(
            &spec,
            &mut adjacency,
            &mut tracker,
            &mut checkpoint,
            spill.clone(),
        )?;
        if let Some(spill) = &spill {
            // These are raw graph-state records, not spilled binding rows.
            self.context.observer.record_blocking_memory_report(
                crate::blocking::spill_backed_report(
                    "ShortestPathExternalState",
                    &tracker,
                    tracker.peak_bytes,
                    1,
                    spill,
                    0,
                ),
            );
        } else if resident && let Some((memory, _)) = self.context.spill {
            self.context
                .observer
                .record_blocking_memory_report(crate::blocking::in_memory_report(
                    "ShortestPathResidentState",
                    &tracker,
                    tracker.peak_bytes,
                    1,
                    memory,
                ));
        }
        let search = match outcome {
            ShortestPathBfsOutcome::NotFound => return Ok(ScanControl::Continue),
            ShortestPathBfsOutcome::ZeroLength => {
                return self.visit_path(
                    index,
                    row,
                    used,
                    PathVisit {
                        step,
                        nodes: &[source],
                        relationships: &[],
                        cache: None,
                    },
                    emit,
                );
            }
            ShortestPathBfsOutcome::Found(search) => search,
        };
        let mut cache = if spec.all
            && !matches!(
                if self.scoring {
                    &ShortestPathProjectionMode::Full
                } else {
                    &step.projection
                },
                ShortestPathProjectionMode::LengthOnly
            ) {
            Some(PathValueCache::new(self.source_account))
        } else {
            None
        };
        let control = search.visit_paths(
            &mut tracker,
            &mut checkpoint,
            &mut |nodes, relationships| {
                self.visit_path(
                    index,
                    row,
                    used,
                    PathVisit {
                        step,
                        nodes,
                        relationships,
                        cache: cache.as_mut(),
                    },
                    emit,
                )
            },
        );
        drop(cache);
        (*search).release(&mut tracker);
        control
    }

    fn visit_path(
        &self,
        index: usize,
        row: &mut Binding,
        used: &mut UsedRelationships,
        visit: PathVisit<'_>,
        emit: &mut EmitSlot<'_>,
    ) -> Result<ScanControl> {
        let PathVisit {
            step,
            nodes: node_ids,
            relationships: relationship_ids,
            mut cache,
        } = visit;
        runtime_checkpoint(self.context.task_context)?;
        let catalog = self.context.catalog;
        let task_context = self.context.task_context;
        let projection = if self.scoring {
            &ShortestPathProjectionMode::Full
        } else {
            &step.projection
        };
        let mut admit =
            |bytes: usize| admit_graph_read(self.source_account, task_context, bytes).map(Some);
        // Owns the copied path payload until the bound row is released.
        let (value, _payload) = match projection {
            ShortestPathProjectionMode::LengthOnly => {
                let value = path_length_value(relationship_ids.len());
                let payload = self.source_account.reserve(value_memory_bytes(&value))?;
                (value, payload)
            }
            ShortestPathProjectionMode::NodeProperties(properties) => {
                let mut payload = self.source_account.reserve(
                    node_ids
                        .len()
                        .saturating_mul(std::mem::size_of::<Value>())
                        .saturating_add(128),
                )?;
                let mut nodes = Vec::with_capacity(node_ids.len());
                for &id in node_ids {
                    let value = if let Some(cached) =
                        cache.as_deref().and_then(|cache| cache.nodes.get(&id))
                    {
                        cached.clone()
                    } else {
                        let Some((node, _lease)) = projected_node_with_lease(
                            self.store,
                            id,
                            None,
                            properties,
                            &mut |bytes| {
                                admit_graph_read_lease(self.source_account, task_context, bytes)
                                    .map(Some)
                            },
                            task_context,
                        )?
                        else {
                            return Err(HawDBError::Execution(
                                "shortestPath node disappeared during MATCH".to_string(),
                            ));
                        };
                        let value = node_value_record_owned(node, catalog);
                        if let Some(cache) = cache.as_deref_mut() {
                            cache.insert_node(id, &value, self.source_account);
                        }
                        value
                    };
                    payload.grow(value_memory_bytes(&value))?;
                    nodes.push(value);
                }
                (path_nodes_value(relationship_ids.len(), nodes), payload)
            }
            ShortestPathProjectionMode::Full => {
                let mut payload = self.source_account.reserve(
                    node_ids
                        .len()
                        .saturating_add(relationship_ids.len())
                        .saturating_mul(std::mem::size_of::<Value>())
                        .saturating_add(256),
                )?;
                let mut nodes = Vec::with_capacity(node_ids.len());
                for &id in node_ids {
                    let value = if let Some(cached) =
                        cache.as_deref().and_then(|cache| cache.nodes.get(&id))
                    {
                        cached.clone()
                    } else {
                        let AdmittedNodeRead::Node(node) = self.store.node_with_allocation(
                            id,
                            None,
                            &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                                &mut admit,
                                task_context,
                            ),
                        )?
                        else {
                            return Err(HawDBError::Execution(
                                "shortestPath node disappeared during MATCH".to_string(),
                            ));
                        };
                        let (node, _allocation) = node.into_parts();
                        let value = node_value_record_owned(node, catalog);
                        if let Some(cache) = cache.as_deref_mut() {
                            cache.insert_node(id, &value, self.source_account);
                        }
                        value
                    };
                    payload.grow(value_memory_bytes(&value))?;
                    nodes.push(value);
                }
                let mut relationships = Vec::with_capacity(relationship_ids.len());
                for &id in relationship_ids {
                    let value = if let Some(cached) = cache
                        .as_deref()
                        .and_then(|cache| cache.relationships.get(&id))
                    {
                        cached.clone()
                    } else {
                        let AdmittedRelationshipRead::Relationship(relationship) = self
                            .store
                            .relationship_with_allocation(
                                id,
                                &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                                    &mut admit,
                                    task_context,
                                ),
                            )?
                        else {
                            return Err(HawDBError::Execution(
                                "shortestPath relationship disappeared during MATCH".to_string(),
                            ));
                        };
                        let (relationship, _allocation) = relationship.into_parts();
                        let value = relationship_value_owned(relationship, catalog);
                        if let Some(cache) = cache.as_deref_mut() {
                            cache.insert_relationship(id, &value, self.source_account);
                        }
                        value
                    };
                    payload.grow(value_memory_bytes(&value))?;
                    relationships.push(value);
                }
                (path_value(nodes, relationships), payload)
            }
        };
        let _lease = self.source_account.reserve(
            graph_slot_entry_bytes(&step.path).saturating_add(
                relationship_ids
                    .len()
                    .saturating_mul(USED_RELATIONSHIP_BYTES),
            ),
        )?;
        used.extend(relationship_ids.iter().copied());
        let can_move_final = emit.is_owned_capable()
            && index + 1 == self.program.steps.len()
            && self.placed.early.get(index + 1).is_none_or(Vec::is_empty);
        let control = if can_move_final {
            let needs_final_predicate = !self.placed.last.is_empty() || self.deferred.get();
            let result = (|| -> Result<ScanControl> {
                runtime_checkpoint(self.context.task_context)?;
                self.charge_candidate()?;
                let (path_key, path_val) = if needs_final_predicate {
                    row.values.insert(step.path.clone(), value);
                    if !self.complete_match_holds(row)? {
                        return Ok(ScanControl::Continue);
                    }
                    row.values
                        .remove_entry(&step.path)
                        .expect("inserted path entry")
                } else {
                    (step.path.clone(), value)
                };
                let mut values = row.values.clone();
                values.insert(path_key, path_val);
                let owned = Binding {
                    values,
                    nodes: row.nodes.clone(),
                    relationships: row.relationships.clone(),
                };
                emit.emit_cow(Cow::Owned(owned))
            })();
            if needs_final_predicate {
                row.values.remove(&step.path);
            }
            result
        } else {
            // The path variable is introduced by this clause, so the row has no
            // value under its name to restore.
            row.values.insert(step.path.clone(), value);
            let control = self.visit_with_slot(index + 1, row, used, emit);
            row.values.remove(&step.path);
            control
        };
        for id in relationship_ids {
            used.remove(id);
        }
        control
    }

    fn visit_target(
        &self,
        index: usize,
        row: &mut Binding,
        used: &mut UsedRelationships,
        pattern: &GraphMatchNode,
        observed_target: (Target, usize),
        emit: &mut EmitSlot<'_>,
    ) -> Result<ScanControl> {
        let (target, hop) = observed_target;
        self.charge_candidate()?;
        if row.values.get(&pattern.variable) == Some(&Value::Null) {
            return Ok(ScanControl::Continue);
        }
        let node = match target {
            Target::Bound => {
                let Some(bound) = row.nodes.get(&pattern.variable) else {
                    return Err(HawDBError::Execution(format!(
                        "missing MATCH target '{}'",
                        pattern.variable
                    )));
                };
                if !self.node_matches(pattern, bound) {
                    return Ok(ScanControl::Continue);
                }
                if !self.scoring {
                    return self.visit_with_slot(index + 1, row, used, emit);
                }
                bound.clone()
            }
            Target::Read(node) => {
                let bound = row.nodes.get(&pattern.variable);
                if !self.node_matches(pattern, &node)
                    || bound.is_some_and(|bound| bound.id != node.id)
                {
                    return Ok(ScanControl::Continue);
                }
                // The same node is already bound; keep its record.
                if bound.is_some() && !self.scoring {
                    return self.visit_with_slot(index + 1, row, used, emit);
                }
                node
            }
        };
        self.visit_bound(
            BoundNodeStep {
                index,
                variable: &pattern.variable,
                node,
                hop: Some(hop),
            },
            row,
            used,
            emit,
        )
    }

    fn node_matches(&self, pattern: &GraphMatchNode, node: &NodeRecord) -> bool {
        label_ids_match(&node.labels, self.labels_for(&pattern.label).as_deref())
            && properties_match(&pattern.properties, &node.properties)
    }

    fn node_matches_ref(
        &self,
        pattern: &GraphMatchNode,
        node: &hawdb_storage_contracts::read_view::ProjectedNodeRef<'_>,
    ) -> bool {
        label_ids_match(node.labels(), self.labels_for(&pattern.label).as_deref())
            && properties_match(&pattern.properties, node.properties())
    }
}

/// The identity of one graph import, read from the unmodified input row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResolvedImport {
    pub(crate) id: u64,
    /// The source node of an imported relationship.
    pub(crate) source: Option<u64>,
}

/// The identity a caller resolved for the import reading `column`, in
/// place of a value in the input row's column (#1615). The import reads
/// the entity from the snapshot by this identity, as it would by the id the
/// column's value holds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ImportIdentity<'a> {
    pub(crate) column: &'a str,
    pub(crate) identity: ResolvedImport,
}

/// `None` when the import's column is NULL. A node bound by an earlier
/// expansion of the same plan, rather than a projected column, imports by
/// its record (#1485); relationships always import from their column.
fn resolve_import(input: &Binding, import: &GraphBindingImport) -> Result<Option<ResolvedImport>> {
    let bound = (import.kind == GraphEntityKind::Node
        && !input.values.contains_key(&import.column))
    .then(|| input.nodes.get(&import.column).map(|node| node.id.0))
    .flatten();
    if let Some(id) = bound {
        return Ok(Some(ResolvedImport { id, source: None }));
    }
    let value = input.values.get(&import.column).ok_or_else(|| {
        HawDBError::Execution(format!(
            "missing graph column '{}' during MATCH",
            import.column
        ))
    })?;
    import_identity(value, import)
}

/// The identity of the entity `value` holds for `import`, `None` when it is
/// NULL. The value may come from an untyped source such as an UNWIND element
/// (#1486), so a value that is not an entity of the import's kind fails with
/// the variable named rather than being read as an identity.
pub(crate) fn import_identity(
    value: &Value,
    import: &GraphBindingImport,
) -> Result<Option<ResolvedImport>> {
    if value == &Value::Null {
        return Ok(None);
    }
    let values = imported_entity(value, import)?;
    let id = entity_id(values, "_id")?;
    let source = match import.kind {
        GraphEntityKind::Node => None,
        GraphEntityKind::Relationship => Some(entity_id(values, "source_id")?),
    };
    Ok(Some(ResolvedImport { id, source }))
}

fn imported_entity<'a>(
    value: &'a Value,
    import: &GraphBindingImport,
) -> Result<&'a BTreeMap<String, Value>> {
    let (expected, fields): (&str, &[&str]) = match import.kind {
        GraphEntityKind::Node => ("a node", &["_id", "labels"]),
        GraphEntityKind::Relationship => {
            ("a relationship", &["_id", "source_id", "target_id", "type"])
        }
    };
    let found = match value {
        Value::Map(values) if fields.iter().all(|field| values.contains_key(*field)) => {
            return Ok(values);
        }
        Value::Map(_) => "a map",
        Value::Bool(_) => "a boolean",
        Value::Int(_) => "an integer",
        Value::Float(_) => "a float",
        Value::Decimal(_) => "a decimal",
        Value::String(_) => "a string",
        Value::List(_) => "a list",
        _ => "a non-entity value",
    };
    Err(HawDBError::Execution(format!(
        "MATCH variable '{}' must be bound to {expected}, found {found}",
        import.variable
    )))
}

fn entity_id(values: &BTreeMap<String, Value>, field: &str) -> Result<u64> {
    match values.get(field) {
        Some(Value::Int(id)) => Ok(*id as u64),
        _ => Err(HawDBError::Execution(format!(
            "typed graph value lacks identity field '{field}'"
        ))),
    }
}

fn label_ids_match(
    labels: &BTreeSet<hawdb_core::LabelId>,
    expected: Option<&[hawdb_core::LabelId]>,
) -> bool {
    match expected {
        None => true,
        Some(expected) => expected.iter().any(|label_id| labels.contains(label_id)),
    }
}

fn properties_match(expected: &BTreeMap<String, Value>, actual: &BTreeMap<String, Value>) -> bool {
    expected
        .iter()
        .all(|(name, value)| value != &Value::Null && actual.get(name) == Some(value))
}

#[cfg(test)]
mod label_cache_tests {
    use super::*;
    use crate::QueryMemoryLedger;
    use std::num::NonZeroUsize;

    fn sample_program(catalog: &mut hawdb_core::Catalog) -> GraphMatchProgram {
        catalog.get_or_create_label("KnownA");
        catalog.get_or_create_label("KnownB");
        catalog.get_or_create_label("KnownC");

        let mut steps = vec![
            GraphMatchStep::Node(GraphMatchNode {
                variable: "n0".to_string(),
                label: String::new(),
                properties: BTreeMap::new(),
            }),
            GraphMatchStep::Node(GraphMatchNode {
                variable: "n1".to_string(),
                label: "MissingFirst".to_string(),
                properties: BTreeMap::new(),
            }),
        ];
        for i in 2..18 {
            let label = match i {
                5 => "KnownA:KnownB:KnownC".to_string(),
                17 => "KnownA".to_string(),
                _ => format!("Missing{i}"),
            };
            steps.push(GraphMatchStep::Node(GraphMatchNode {
                variable: format!("n{i}"),
                label,
                properties: BTreeMap::new(),
            }));
        }

        GraphMatchProgram {
            imports: Vec::new(),
            introduced: (0..steps.len()).map(|i| format!("n{i}")).collect(),
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps,
            predicate: None,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            optional: false,
            hash_join: None,
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        }
    }

    fn expected_retained_bytes(cache: &MatchLabelCache<'_>) -> usize {
        let slot_bytes = cache
            .entries
            .capacity()
            .saturating_mul(std::mem::size_of::<CachedLabelEntry<'_>>());
        let id_bytes: usize = cache
            .entries
            .iter()
            .map(|(_, ids)| {
                ids.as_ref()
                    .map_or(0, Vec::capacity)
                    .saturating_mul(std::mem::size_of::<hawdb_core::LabelId>())
            })
            .sum();
        slot_bytes.saturating_add(id_bytes)
    }

    #[test]
    fn match_label_cache_matches_actual_retained_bytes_across_growth_boundaries() {
        let mut catalog = hawdb_core::Catalog::default();
        let program = sample_program(&mut catalog);
        let slot_bytes = std::mem::size_of::<CachedLabelEntry<'_>>();
        let id_bytes = std::mem::size_of::<hawdb_core::LabelId>();

        let max_budget = slot_bytes * 32 + id_bytes * 16;
        let budgets = [
            1,
            slot_bytes - 1,
            slot_bytes,
            slot_bytes * 2,
            slot_bytes * 3,
            slot_bytes * 4,
            slot_bytes * 5,
            slot_bytes * 5 + id_bytes * 4,
            slot_bytes * 8 + id_bytes * 4,
            slot_bytes * 9 + id_bytes * 4,
            slot_bytes * 12 + id_bytes * 4,
            slot_bytes * 16 + id_bytes * 4,
            max_budget,
        ];

        for budget in budgets {
            let budget_nz = NonZeroUsize::new(budget).unwrap();
            let ledger = QueryMemoryLedger::new(budget_nz);
            let account = ledger.account(QueryMemoryClass::BlockingState, "test_match", budget_nz);
            // Warm one-time ledger account bookkeeping before measuring retained bytes.
            drop(account.reserve(1).unwrap());
            assert_eq!(ledger.snapshot().used_bytes, 0);

            #[cfg(not(target_arch = "wasm32"))]
            let guard = crate::test_allocator::ThreadAllocationGuard::start();

            let cache = precompute_match_labels(&catalog, &program, &account);
            let admitted = ledger.snapshot().used_bytes;
            let expected = expected_retained_bytes(&cache);

            assert!(admitted <= budget, "budget={budget} admitted={admitted}");
            assert!(
                expected <= admitted,
                "budget={budget} expected={expected} admitted={admitted}"
            );
            assert!(!cache.entries.iter().any(|(label, _)| label.is_empty()));
            if budget < slot_bytes {
                assert_eq!(cache.entries.len(), 0, "budget={budget}");
                assert_eq!(cache.entries.capacity(), 0, "budget={budget}");
            } else if budget == slot_bytes {
                assert_eq!(cache.entries.len(), 1, "budget={budget}");
                assert_eq!(admitted, slot_bytes, "budget={budget}");
                assert!(matches!(
                    cache.get_or_resolve(&catalog, "MissingFirst"),
                    Some(Cow::Borrowed([]))
                ));
                assert!(matches!(
                    cache.get_or_resolve(&catalog, "KnownA"),
                    Some(Cow::Owned(ref ids)) if ids.len() == 1
                ));
            } else if budget == max_budget {
                assert_eq!(cache.entries.len(), 17, "budget={budget}");
                assert!(admitted > 0, "budget={budget}");
                assert!(matches!(
                    cache.get_or_resolve(&catalog, "MissingFirst"),
                    Some(Cow::Borrowed([]))
                ));
                assert!(matches!(
                    cache.get_or_resolve(&catalog, "KnownA"),
                    Some(Cow::Borrowed(ids)) if ids.len() == 1
                ));
                assert!(matches!(
                    cache.get_or_resolve(&catalog, "KnownA:KnownB:KnownC"),
                    Some(Cow::Borrowed(ids)) if ids.len() == 3
                ));
            }

            #[cfg(not(target_arch = "wasm32"))]
            {
                let live = guard.live_bytes();
                assert!(
                    live >= 0 && (live as usize) <= admitted,
                    "budget={budget} live={live} admitted={admitted} expected={expected}"
                );
                assert_eq!(
                    live as usize, expected,
                    "budget={budget} live={live} expected={expected}"
                );
            }

            // Empty label stays None; unresolved nonempty label stays Some(&[]);
            // resolved single/multi labels match via cache or transient fallback.
            assert!(cache.get_or_resolve(&catalog, "").is_none());
            assert_eq!(
                cache.get_or_resolve(&catalog, "MissingFirst").as_deref(),
                Some(&[][..])
            );
            assert_eq!(
                cache.get_or_resolve(&catalog, "Missing16").as_deref(),
                Some(&[][..])
            );
            assert_eq!(
                cache
                    .get_or_resolve(&catalog, "KnownA")
                    .as_deref()
                    .map(<[_]>::len),
                Some(1)
            );
            assert_eq!(
                cache
                    .get_or_resolve(&catalog, "KnownA:KnownB:KnownC")
                    .as_deref()
                    .map(<[_]>::len),
                Some(3)
            );

            drop(cache);
            assert_eq!(ledger.snapshot().used_bytes, 0, "budget={budget}");
            #[cfg(not(target_arch = "wasm32"))]
            assert_eq!(guard.live_bytes(), 0, "budget={budget}");
        }
    }

    #[test]
    fn shortest_path_visit_path_respects_projection_mode() {
        use crate::batch::tests::store::ReadFixture;
        use crate::expression::{PATH_LENGTH_KEY, PATH_NODES_KEY, PATH_RELATIONSHIPS_KEY};
        use crate::observer::NoopExecutionObserver;
        use crate::ExecutionMemoryConfig;
        use hawdb_core::{Catalog, LabelId, RelTypeId, RelationshipDirection};
        use hawdb_plan_cypher::{GraphMatchShortestPath, ShortestPathSelection};
        use hawdb_storage_contracts::RelRecord;

        let mut catalog = Catalog::default();
        let label_id = LabelId(1);
        let rel_type_id = RelTypeId(1);
        catalog.import_label(label_id, "Person".to_string());
        catalog.import_rel_type(rel_type_id, "KNOWS".to_string());
        let wide = "w".repeat(4096);
        let mk_node = |id: u64| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([label_id]),
            properties: BTreeMap::from([
                ("id".to_string(), Value::Int(id as i64)),
                ("bio".to_string(), Value::String(wide.clone())),
            ]),
        };
        let mk_rel = |id: u64, source: u64, target: u64| RelRecord {
            id: RelId(id),
            source: NodeId(source),
            target: NodeId(target),
            rel_type: rel_type_id,
            properties: BTreeMap::from([("note".to_string(), Value::String(wide.clone()))]),
        };
        let fixture = ReadFixture {
            nodes: vec![mk_node(1), mk_node(2), mk_node(3), mk_node(4)],
            relationships: vec![mk_rel(10, 1, 2), mk_rel(11, 2, 3), mk_rel(12, 3, 4)],
            ..ReadFixture::default()
        };

        let run_mode = |projection: ShortestPathProjectionMode| {
            fixture.relationship_copies.set(0);
            let program = GraphMatchProgram {
                imports: Vec::new(),
                introduced: vec!["p".to_string()],
                projected_nodes: BTreeMap::new(),
                projected_relationships: BTreeMap::new(),
                steps: Vec::new(),
                predicate: None,
                predicate_steps: Vec::new(),
                edge_predicates: Vec::new(),
                optional: false,
                hash_join: None,
                id_set_conjuncts: Vec::new(),
                seeded_union: Vec::new(),
            };
            let placed = PlacedPredicate::new(&program).unwrap();
            let memory = ExecutionMemoryConfig::default();
            let ledger = crate::QueryMemoryLedger::new(memory.query_memory_bytes);
            let account = ledger.account(
                QueryMemoryClass::BlockingState,
                "test state",
                memory.blocking_operator_bytes,
            );
            let source_account = ledger.source_account_retaining(
                "test source",
                memory.query_memory_bytes,
                account.clone(),
            );
            let observer = NoopExecutionObserver;
            let context = MatchContext {
                spill: None,
                catalog: &catalog,
                observer: &observer,
                query_memory_bytes: memory.query_memory_bytes,
                blocking_operator_bytes: memory.blocking_operator_bytes,
                task_context: None,
            };
            let runtime = MatchRuntime {
                program: &program,
                placed,
                prepared_predicate: None,
                resolved_labels: precompute_match_labels(&catalog, &program, &account),
                variable_keys: RefCell::new(Vec::new()),
                deferred: Cell::new(false),
                store: &fixture,
                context,
                account: &account,
                source_account: &source_account,
                endpoint_keys: None,
                indexed: indexed_node::IndexedNodeStats::default(),
                scoring: false,
                candidate: None,
                memberships: membership::MembershipSets::default(),
            };
            let step = GraphMatchShortestPath {
                path: "p".to_string(),
                source: "a".to_string(),
                target: "b".to_string(),
                rel_type: "KNOWS".to_string(),
                direction: RelationshipDirection::Outgoing,
                min_hops: 1,
                max_hops: 4,
                bounded: true,
                selection: ShortestPathSelection::Any,
                projection,
            };
            let mut row = Binding::values(BTreeMap::new());
            let mut used = UsedRelationships::Empty;
            let mut captured = None;
            runtime
                .visit_path(
                    0,
                    &mut row,
                    &mut used,
                    PathVisit {
                        step: &step,
                        nodes: &[NodeId(1), NodeId(2), NodeId(3), NodeId(4)],
                        relationships: &[RelId(10), RelId(11), RelId(12)],
                        cache: None,
                    },
                    &mut EmitSlot::Borrowed(&mut |binding| {
                        captured = binding.values.get("p").cloned();
                        Ok(ScanControl::Continue)
                    }),
                )
                .unwrap();
            assert_eq!(ledger.snapshot().used_bytes, 0);
            (
                captured.unwrap(),
                fixture.relationship_copies.get(),
                ledger.snapshot().peak_bytes,
            )
        };

        let (full_val, full_rels, full_peak) = run_mode(ShortestPathProjectionMode::Full);
        let (props_val, props_rels, props_peak) = run_mode(
            ShortestPathProjectionMode::NodeProperties(BTreeSet::from(["id".to_string()])),
        );
        let (len_val, len_rels, len_peak) = run_mode(ShortestPathProjectionMode::LengthOnly);

        assert_eq!(full_rels, 3);
        let Value::Map(full_map) = full_val else {
            panic!("expected path map");
        };
        assert_eq!(full_map.get(PATH_LENGTH_KEY), Some(&Value::Int(3)));
        assert!(full_map.contains_key(PATH_NODES_KEY));
        assert!(full_map.contains_key(PATH_RELATIONSHIPS_KEY));

        assert_eq!(props_rels, 0);
        let Value::Map(props_map) = props_val else {
            panic!("expected path map");
        };
        assert_eq!(props_map.get(PATH_LENGTH_KEY), Some(&Value::Int(3)));
        assert!(!props_map.contains_key(PATH_RELATIONSHIPS_KEY));
        let Some(Value::List(props_nodes)) = props_map.get(PATH_NODES_KEY) else {
            panic!("expected nodes list");
        };
        assert_eq!(props_nodes.len(), 4);
        for (i, node) in props_nodes.iter().enumerate() {
            let Value::Map(node_map) = node else {
                panic!("expected node map");
            };
            assert_eq!(node_map.get("id"), Some(&Value::Int((i + 1) as i64)));
            assert!(!node_map.contains_key("bio"));
        }

        assert_eq!(len_rels, 0);
        let Value::Map(len_map) = len_val else {
            panic!("expected path map");
        };
        assert_eq!(len_map.get(PATH_LENGTH_KEY), Some(&Value::Int(3)));
        assert!(!len_map.contains_key(PATH_NODES_KEY));
        assert!(!len_map.contains_key(PATH_RELATIONSHIPS_KEY));
        assert!(len_peak < props_peak);
        assert!(props_peak < full_peak);
    }

    #[test]
    fn bounded_hop_reserves_excluded_and_source_node_before_cloning() {
        use crate::batch::tests::store::ReadFixture;
        use crate::observer::NoopExecutionObserver;
        use crate::ExecutionMemoryConfig;
        use hawdb_core::{Catalog, RelationshipDirection};
        use hawdb_plan_cypher::GraphMatchNode;
        use hawdb_storage_contracts::RelRecord;

        let mut catalog = Catalog::default();
        let label_id = catalog.get_or_create_label("Person");
        let rel_type_id = catalog.get_or_create_rel_type("KNOWS");
        let wide = "x".repeat(16 * 1024);
        let source_node = NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([label_id]),
            properties: BTreeMap::from([("bio".to_string(), Value::String(wide))]),
        };
        let target_node = NodeRecord {
            id: NodeId(2),
            labels: BTreeSet::from([label_id]),
            properties: BTreeMap::new(),
        };
        let edge = RelRecord {
            id: RelId(10),
            source: NodeId(1),
            target: NodeId(2),
            rel_type: rel_type_id,
            properties: BTreeMap::new(),
        };
        let fixture = ReadFixture {
            nodes: vec![source_node.clone(), target_node],
            relationships: vec![edge],
            ..ReadFixture::default()
        };

        let run_case = |blocking_bytes: usize,
                        path_variable: Option<String>,
                        used_count: usize|
         -> (Result<ScanControl>, usize, usize) {
            let program = GraphMatchProgram {
                imports: Vec::new(),
                introduced: vec!["b".to_string()],
                projected_nodes: BTreeMap::new(),
                projected_relationships: BTreeMap::new(),
                steps: vec![GraphMatchStep::Expand {
                    source: "a".to_string(),
                    relationship: None,
                    rel_type: "KNOWS".to_string(),
                    rel_types: Vec::new(),
                    properties: BTreeMap::new(),
                    direction: RelationshipDirection::Outgoing,
                    min_hops: 1,
                    max_hops: 2,
                    target: GraphMatchNode {
                        variable: "b".to_string(),
                        label: "Person".to_string(),
                        properties: BTreeMap::new(),
                    },
                    hop_predicate: None,
                    materialize_relationships: false,
                    path_variable,
                }],
                predicate: None,
                predicate_steps: Vec::new(),
                edge_predicates: Vec::new(),
                optional: false,
                hash_join: None,
                id_set_conjuncts: Vec::new(),
                seeded_union: Vec::new(),
            };
            let placed = PlacedPredicate::new(&program).unwrap();
            let blocking_budget = std::num::NonZeroUsize::new(blocking_bytes).unwrap();
            let memory = ExecutionMemoryConfig {
                blocking_operator_bytes: blocking_budget,
                ..ExecutionMemoryConfig::default()
            };
            let ledger = crate::QueryMemoryLedger::new(memory.query_memory_bytes);
            let account = ledger.account(
                QueryMemoryClass::BlockingState,
                "test state",
                blocking_budget,
            );
            let source_account = ledger.source_account_retaining(
                "test source",
                memory.query_memory_bytes,
                account.clone(),
            );
            let observer = NoopExecutionObserver;
            let context = MatchContext {
                spill: None,
                catalog: &catalog,
                observer: &observer,
                query_memory_bytes: memory.query_memory_bytes,
                blocking_operator_bytes: blocking_budget,
                task_context: None,
            };
            let runtime = MatchRuntime {
                program: &program,
                placed,
                prepared_predicate: None,
                resolved_labels: precompute_match_labels(&catalog, &program, &account),
                variable_keys: RefCell::new(Vec::new()),
                deferred: Cell::new(false),
                store: &fixture,
                context,
                account: &account,
                source_account: &source_account,
                endpoint_keys: None,
                indexed: indexed_node::IndexedNodeStats::default(),
                scoring: false,
                candidate: None,
                memberships: membership::MembershipSets::default(),
            };
            let mut row = Binding::values(BTreeMap::new());
            row.nodes.insert("a".to_string(), source_node.clone());
            let mut used: BTreeSet<RelId> = (100..100 + used_count as u64).map(RelId).collect();
            let result = runtime.visit(0, &mut row, &mut used, &mut |_| Ok(ScanControl::Continue));
            drop(runtime);
            drop(source_account);
            drop(account);
            let snap = ledger.snapshot();
            (result, snap.used_bytes, snap.peak_bytes)
        };

        // Tight budget refuses before cloning `excluded`.
        let (err_excluded, used_after, _) = run_case(32, None, 8);
        assert!(err_excluded.is_err());
        assert_eq!(used_after, 0);

        // Budget fits `excluded` but refuses before cloning wide `source_node`.
        let (err_source, used_after, peak_refused) = run_case(1024, Some("p".to_string()), 1);
        assert!(err_source.is_err());
        assert_eq!(used_after, 0);
        assert!(peak_refused < 1024);

        // Generous budget succeeds and releases every lease.
        let (ok, used_after, peak_ok) = run_case(128 * 1024, Some("p".to_string()), 1);
        assert!(matches!(ok, Ok(ScanControl::Continue)));
        assert_eq!(used_after, 0);
        assert!(peak_ok >= node_memory_bytes(&source_node));
    }

    #[test]
    fn prepare_holds_row_and_import_permits_in_single_lease_and_releases_on_error_or_drop() {
        use crate::batch::tests::store::ReadFixture;
        use crate::observer::NoopExecutionObserver;
        use hawdb_core::Catalog;
        use std::num::NonZeroUsize;

        let mut catalog = Catalog::default();
        let person_label = catalog.get_or_create_label("Person");
        let node = NodeRecord {
            id: NodeId(7),
            labels: [person_label].into_iter().collect(),
            properties: BTreeMap::from([("name".to_string(), Value::String("alice".into()))]),
        };
        let fixture = ReadFixture {
            nodes: vec![node.clone()],
            ..Default::default()
        };
        let base_program = GraphMatchProgram {
            imports: vec![GraphBindingImport {
                column: "p".to_string(),
                variable: "p".to_string(),
                kind: GraphEntityKind::Node,
            }],
            introduced: Vec::new(),
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps: Vec::new(),
            predicate: None,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            optional: false,
            hash_join: None,
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        };
        let observer = NoopExecutionObserver;
        let run = |budget: usize,
                   input: Binding,
                   project: bool,
                   task: Option<&hawdb_core::RuntimeTaskContext>| {
            let budget_nz = NonZeroUsize::new(budget).unwrap();
            let ledger = crate::QueryMemoryLedger::new(budget_nz);
            let account = ledger.account(QueryMemoryClass::BlockingState, "gm", budget_nz);
            let source_account =
                ledger.account(QueryMemoryClass::ExternalRead, "gm_src", budget_nz);
            let mut program = base_program.clone();
            if project {
                program
                    .projected_nodes
                    .insert("p".to_string(), BTreeSet::from(["name".to_string()]));
            }
            let placed = PlacedPredicate::new(&program).unwrap();
            let runtime = MatchRuntime {
                program: &program,
                placed,
                prepared_predicate: None,
                resolved_labels: precompute_match_labels(&catalog, &program, &account),
                variable_keys: RefCell::new(Vec::new()),
                deferred: Cell::new(false),
                store: &fixture,
                context: MatchContext {
                    spill: None,
                    catalog: &catalog,
                    observer: &observer,
                    query_memory_bytes: budget_nz,
                    blocking_operator_bytes: budget_nz,
                    task_context: task,
                },
                account: &account,
                source_account: &source_account,
                endpoint_keys: None,
                indexed: indexed_node::IndexedNodeStats::default(),
                scoring: false,
                candidate: None,
                memberships: membership::MembershipSets::default(),
            };
            let result = runtime.prepare(Cow::Owned(input), &[]);
            let (live_used, live_row_bytes, had_storage) = match &result {
                Ok((_, leases)) => (
                    ledger.snapshot().used_bytes,
                    leases.row.bytes(),
                    leases.storage.is_some(),
                ),
                Err(_) => (ledger.snapshot().used_bytes, 0, false),
            };
            drop(result);
            let after_used = ledger.snapshot().used_bytes;
            (live_used, live_row_bytes, had_storage, after_used)
        };

        let mut input = Binding::values(BTreeMap::new());
        input.nodes.insert("p".to_string(), node.clone());
        let expected_input_bytes = binding_memory_bytes(&input);

        // Projected node import absorbs directly into `leases.row` with no boxed storage Vec.
        let (live_used, live_row, had_storage, after_used) =
            run(128 * 1024, input.clone(), true, None);
        assert!(!had_storage);
        assert!(live_row > expected_input_bytes);
        assert_eq!(live_used, live_row);
        assert_eq!(after_used, 0);

        // Full (non-projected) node import keeps its boxed storage permit alive until drop.
        let (live_used, live_row, had_storage, after_used) =
            run(128 * 1024, input.clone(), false, None);
        assert!(had_storage);
        assert_eq!(live_row, expected_input_bytes);
        assert!(live_used > live_row);
        assert_eq!(after_used, 0);

        // Budget smaller than input row refuses cleanly and leaves ledger at 0.
        let (live_used, _, _, after_used) = run(
            expected_input_bytes.saturating_sub(1).max(1),
            input.clone(),
            true,
            None,
        );
        assert_eq!(live_used, 0);
        assert_eq!(after_used, 0);

        // Cancelled task refuses before reserving and leaves ledger at 0.
        let cancellation = hawdb_core::RuntimeCancellationToken::new();
        cancellation.cancel();
        let cancelled = hawdb_core::RuntimeTaskContext::without_deadline(cancellation);
        let (live_used, _, _, after_used) = run(128 * 1024, input, true, Some(&cancelled));
        assert_eq!(live_used, 0);
        assert_eq!(after_used, 0);
    }

    #[test]
    fn cached_variable_key_reuses_arc_str_across_visit_bound_slots() {
        use crate::batch::tests::store::ReadFixture;
        use crate::observer::NoopExecutionObserver;
        use hawdb_core::Catalog;
        use std::num::NonZeroUsize;

        let catalog = Catalog::default();
        let observer = NoopExecutionObserver;
        let budget_nz = NonZeroUsize::new(128 * 1024).expect("non-zero");
        let ledger = crate::QueryMemoryLedger::new(budget_nz);
        let account = ledger.account(QueryMemoryClass::BlockingState, "test", budget_nz);
        let source_account = account.clone();
        let fixture = ReadFixture::default();
        let program = GraphMatchProgram {
            imports: Vec::new(),
            introduced: vec!["target".to_string()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps: Vec::new(),
            predicate: None,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            id_set_conjuncts: Vec::new(),
            hash_join: None,
            optional: false,
            seeded_union: Vec::new(),
        };
        let placed = PlacedPredicate::new(&program).expect("placed");
        let runtime = MatchRuntime {
            program: &program,
            placed,
            prepared_predicate: None,
            resolved_labels: precompute_match_labels(&catalog, &program, &account),
            variable_keys: RefCell::new(Vec::new()),
            deferred: Cell::new(false),
            store: &fixture,
            context: MatchContext {
                spill: None,
                catalog: &catalog,
                observer: &observer,
                query_memory_bytes: budget_nz,
                blocking_operator_bytes: budget_nz,
                task_context: None,
            },
            account: &account,
            source_account: &source_account,
            endpoint_keys: None,
            indexed: indexed_node::IndexedNodeStats::default(),
            scoring: false,
            candidate: None,
            memberships: membership::MembershipSets::default(),
        };

        let k1 = runtime.cached_variable_key("target");
        let k2 = runtime.cached_variable_key("target");
        assert!(std::sync::Arc::ptr_eq(&k1, &k2));
        assert_eq!(runtime.variable_keys.borrow().len(), 1);

        let k_edge = runtime.cached_variable_key("edge");
        assert!(!std::sync::Arc::ptr_eq(&k1, &k_edge));
        assert_eq!(runtime.variable_keys.borrow().len(), 2);

        let mut row = Binding::values(BTreeMap::new());
        row.nodes.insert(
            "anchor".to_string(),
            NodeRecord {
                id: NodeId(1),
                labels: BTreeSet::new(),
                properties: BTreeMap::new(),
            },
        );
        let mut seen_keys: Vec<std::sync::Arc<str>> = Vec::new();
        for node_id in [2u64, 3u64] {
            let mut used = UsedRelationships::Empty;
            runtime
                .visit_bound(
                    BoundNodeStep {
                        index: 0,
                        variable: "target",
                        node: NodeRecord {
                            id: NodeId(node_id),
                            labels: BTreeSet::new(),
                            properties: BTreeMap::new(),
                        },
                        hop: None,
                    },
                    &mut row,
                    &mut used,
                    &mut EmitSlot::Borrowed(&mut |bound| {
                        let target_key = bound
                            .nodes
                            .iter_arc()
                            .find_map(|(name, _)| (name.as_ref() == "target").then_some(name))
                            .expect("target slot present");
                        seen_keys.push(target_key);
                        Ok(ScanControl::Continue)
                    }),
                )
                .expect("visit_bound succeeds");
        }
        assert_eq!(seen_keys.len(), 2);
        assert!(std::sync::Arc::ptr_eq(&k1, &seen_keys[0]));
        assert!(std::sync::Arc::ptr_eq(&seen_keys[0], &seen_keys[1]));
        assert_eq!(runtime.variable_keys.borrow().len(), 2);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn all_shortest_paths_reuses_path_value_cache_and_releases_ledger() {
        use crate::batch::tests::store::ReadFixture;
        use crate::observer::NoopExecutionObserver;
        use hawdb_core::{Catalog, RelationshipDirection};
        use hawdb_storage_contracts::RelRecord;
        use std::num::NonZeroUsize;

        let mut catalog = Catalog::default();
        let node_label = catalog.get_or_create_label("Node");
        let edge_type = catalog.get_or_create_rel_type("E");
        let make_node = |id: u64| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([node_label]),
            properties: BTreeMap::from([("name".to_string(), Value::String(format!("n{id}")))]),
        };
        let make_rel = |id: u64, src: u64, dst: u64| RelRecord {
            id: RelId(id),
            source: NodeId(src),
            target: NodeId(dst),
            rel_type: edge_type,
            properties: BTreeMap::from([("w".to_string(), Value::Int(id as i64))]),
        };
        let fixture = ReadFixture {
            nodes: vec![make_node(1), make_node(2), make_node(3), make_node(4)],
            relationships: vec![
                make_rel(10, 1, 2),
                make_rel(11, 2, 4),
                make_rel(12, 1, 3),
                make_rel(13, 3, 4),
            ],
            ..ReadFixture::default()
        };
        let program = GraphMatchProgram {
            imports: Vec::new(),
            introduced: vec!["p".to_string()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps: vec![GraphMatchStep::ShortestPath(Box::new(
                GraphMatchShortestPath {
                    path: "p".to_string(),
                    source: "a".to_string(),
                    target: "b".to_string(),
                    rel_type: "E".to_string(),
                    direction: RelationshipDirection::Outgoing,
                    min_hops: 1,
                    max_hops: 4,
                    bounded: true,
                    selection: ShortestPathSelection::All,
                    projection: ShortestPathProjectionMode::Full,
                },
            ))],
            predicate: None,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            id_set_conjuncts: Vec::new(),
            hash_join: None,
            optional: false,
            seeded_union: Vec::new(),
        };
        let budget = NonZeroUsize::new(1024 * 1024).expect("non-zero");
        let ledger = crate::QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::BlockingState, "test", budget);
        let source_account = account.clone();
        let observer = NoopExecutionObserver;
        let placed = PlacedPredicate::new(&program).expect("placed");
        let runtime = MatchRuntime {
            program: &program,
            placed,
            prepared_predicate: None,
            resolved_labels: precompute_match_labels(&catalog, &program, &account),
            variable_keys: RefCell::new(Vec::new()),
            deferred: Cell::new(false),
            store: &fixture,
            context: MatchContext {
                spill: None,
                catalog: &catalog,
                observer: &observer,
                query_memory_bytes: budget,
                blocking_operator_bytes: budget,
                task_context: None,
            },
            account: &account,
            source_account: &source_account,
            endpoint_keys: None,
            indexed: indexed_node::IndexedNodeStats::default(),
            scoring: false,
            candidate: None,
            memberships: membership::MembershipSets::default(),
        };
        let mut row = Binding::values(BTreeMap::from([("seed".to_string(), Value::Int(7))]));
        row.nodes.insert("a".to_string(), make_node(1));
        row.nodes.insert("b".to_string(), make_node(4));
        let mut used = UsedRelationships::Empty;
        let mut out = Vec::new();
        runtime
            .visit_with_slot(
                0,
                &mut row,
                &mut used,
                &mut EmitSlot::Cow(&mut |binding| {
                    out.push(binding.into_owned());
                    Ok(ScanControl::Continue)
                }),
            )
            .expect("allShortestPaths succeeds");
        assert_eq!(out.len(), 2);
        for binding in &out {
            assert_eq!(binding.values.get("seed"), Some(&Value::Int(7)));
            let Some(Value::Map(path_map)) = binding.values.get("p") else {
                panic!("expected path map");
            };
            assert_eq!(path_map.get("length"), Some(&Value::Int(2)));
        }
        // Only the 4 unique nodes were decoded across 2 paths (6 node slots total).
        assert_eq!(fixture.node_with_allocation_decodes.get(), 4);
        assert_eq!(fixture.relationship_copies.get(), 4);
        assert!(used.is_empty());
        assert!(!row.values.contains_key("p"));
        assert_eq!(row.values.get("seed"), Some(&Value::Int(7)));
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // Tight headroom skips caching without failing or leaking bytes.
        let tight = NonZeroUsize::new(64).expect("non-zero");
        let tight_ledger = crate::QueryMemoryLedger::new(tight);
        let tight_account = tight_ledger.account(QueryMemoryClass::BlockingState, "tight", tight);
        let mut cache = PathValueCache::new(&tight_account);
        cache.insert_node(
            NodeId(1),
            &Value::String("payload_exceeding_tight_budget".to_string()),
            &tight_account,
        );
        assert!(cache.nodes.is_empty());
        assert_eq!(tight_ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn visit_path_cow_emit_preserves_final_predicate_and_existing_values() {
        use crate::batch::tests::store::ReadFixture;
        use crate::observer::NoopExecutionObserver;
        use hawdb_core::{Catalog, RelationshipDirection};
        use hawdb_plan_cypher::ProjectionExpression;
        use hawdb_storage_contracts::RelRecord;
        use std::num::NonZeroUsize;

        let mut catalog = Catalog::default();
        let edge_type = catalog.get_or_create_rel_type("E");
        let make_node = |id: u64| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::new(),
            properties: BTreeMap::new(),
        };
        let fixture = ReadFixture {
            nodes: vec![make_node(1), make_node(2), make_node(3)],
            relationships: vec![
                RelRecord {
                    id: RelId(10),
                    source: NodeId(1),
                    target: NodeId(2),
                    rel_type: edge_type,
                    properties: BTreeMap::new(),
                },
                RelRecord {
                    id: RelId(11),
                    source: NodeId(2),
                    target: NodeId(3),
                    rel_type: edge_type,
                    properties: BTreeMap::new(),
                },
            ],
            ..ReadFixture::default()
        };
        let step = GraphMatchShortestPath {
            path: "p".to_string(),
            source: "a".to_string(),
            target: "b".to_string(),
            rel_type: "E".to_string(),
            direction: RelationshipDirection::Outgoing,
            min_hops: 1,
            max_hops: 4,
            bounded: true,
            selection: ShortestPathSelection::All,
            projection: ShortestPathProjectionMode::LengthOnly,
        };
        let predicate = Predicate::ExpressionEq {
            expression: ProjectionExpression::Path {
                function: hawdb_plan_cypher::PathFunction::Length,
                column: "p".to_string(),
            },
            value: ProjectionExpression::Literal(Value::Int(2)),
        };
        let program = GraphMatchProgram {
            imports: Vec::new(),
            introduced: vec!["p".to_string()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps: vec![GraphMatchStep::ShortestPath(Box::new(step.clone()))],
            predicate: Some(predicate),
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            id_set_conjuncts: Vec::new(),
            hash_join: None,
            optional: false,
            seeded_union: Vec::new(),
        };
        let budget = NonZeroUsize::new(128 * 1024).expect("non-zero");
        let ledger = crate::QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::BlockingState, "test", budget);
        let source_account = account.clone();
        let observer = NoopExecutionObserver;
        let placed = PlacedPredicate::new(&program).expect("placed");
        let runtime = MatchRuntime {
            program: &program,
            placed,
            prepared_predicate: None,
            resolved_labels: precompute_match_labels(&catalog, &program, &account),
            variable_keys: RefCell::new(Vec::new()),
            deferred: Cell::new(false),
            store: &fixture,
            context: MatchContext {
                spill: None,
                catalog: &catalog,
                observer: &observer,
                query_memory_bytes: budget,
                blocking_operator_bytes: budget,
                task_context: None,
            },
            account: &account,
            source_account: &source_account,
            endpoint_keys: None,
            indexed: indexed_node::IndexedNodeStats::default(),
            scoring: false,
            candidate: None,
            memberships: membership::MembershipSets::default(),
        };
        let mut row = Binding::values(BTreeMap::from([("seed".to_string(), Value::Int(42))]));
        let mut used = UsedRelationships::Empty;
        let mut out = Vec::new();
        // Length 1 path rejected by final predicate.
        runtime
            .visit_path(
                0,
                &mut row,
                &mut used,
                PathVisit {
                    step: &step,
                    nodes: &[NodeId(1), NodeId(2)],
                    relationships: &[RelId(10)],
                    cache: None,
                },
                &mut EmitSlot::Cow(&mut |binding| {
                    out.push(binding.into_owned());
                    Ok(ScanControl::Continue)
                }),
            )
            .expect("length-1 path");
        assert!(out.is_empty());
        assert!(!row.values.contains_key("p"));
        assert!(used.is_empty());
        // Length 2 path kept with existing `seed` column preserved.
        runtime
            .visit_path(
                0,
                &mut row,
                &mut used,
                PathVisit {
                    step: &step,
                    nodes: &[NodeId(1), NodeId(2), NodeId(3)],
                    relationships: &[RelId(10), RelId(11)],
                    cache: None,
                },
                &mut EmitSlot::Cow(&mut |binding| {
                    out.push(binding.into_owned());
                    Ok(ScanControl::Continue)
                }),
            )
            .expect("length-2 path");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].values.get("seed"), Some(&Value::Int(42)));
        let Some(Value::Map(path_map)) = out[0].values.get("p") else {
            panic!("expected path map");
        };
        assert_eq!(path_map.get("length"), Some(&Value::Int(2)));
        assert!(!row.values.contains_key("p"));
        assert_eq!(row.values.get("seed"), Some(&Value::Int(42)));
        assert!(used.is_empty());
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn import_and_visit_bound_reuse_arc_keys_and_slot_pool() {
        use crate::batch::tests::store::ReadFixture;
        use crate::observer::NoopExecutionObserver;
        use hawdb_core::Catalog;
        use std::num::NonZeroUsize;

        let mut catalog = Catalog::default();
        let label = catalog.get_or_create_label("N");
        let rel_type = catalog.get_or_create_rel_type("E");
        let n1 = NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([label]),
            properties: BTreeMap::from([
                ("k".to_string(), Value::Int(10)),
                ("secret".to_string(), Value::String("hide".to_string())),
            ]),
        };
        let n2 = NodeRecord {
            id: NodeId(2),
            labels: BTreeSet::from([label]),
            properties: BTreeMap::from([("k".to_string(), Value::Int(20))]),
        };
        let r1 = hawdb_storage_contracts::RelRecord {
            id: RelId(10),
            rel_type,
            source: NodeId(1),
            target: NodeId(2),
            properties: BTreeMap::from([("w".to_string(), Value::Int(7))]),
        };
        let fixture = ReadFixture {
            nodes: vec![n1.clone(), n2.clone()],
            relationships: vec![r1],
            supports_projected_node_scans: true,
            ..Default::default()
        };
        let observer = NoopExecutionObserver;
        let budget_nz = NonZeroUsize::new(256 * 1024).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget_nz);
        let account = ledger.account(QueryMemoryClass::BlockingState, "import-test", budget_nz);
        let source_account = account.clone();
        let program = GraphMatchProgram {
            imports: vec![
                GraphBindingImport {
                    variable: "p".to_string(),
                    column: "p_id".to_string(),
                    kind: GraphEntityKind::Node,
                },
                GraphBindingImport {
                    variable: "f".to_string(),
                    column: "f_id".to_string(),
                    kind: GraphEntityKind::Node,
                },
                GraphBindingImport {
                    variable: "r".to_string(),
                    column: "r_id".to_string(),
                    kind: GraphEntityKind::Relationship,
                },
                GraphBindingImport {
                    variable: "opt".to_string(),
                    column: "opt_id".to_string(),
                    kind: GraphEntityKind::Node,
                },
            ],
            introduced: vec!["p".to_string()],
            projected_nodes: BTreeMap::from([("p".to_string(), BTreeSet::from(["k".to_string()]))]),
            projected_relationships: BTreeMap::new(),
            steps: Vec::new(),
            predicate: None,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            id_set_conjuncts: Vec::new(),
            hash_join: None,
            optional: false,
            seeded_union: Vec::new(),
        };
        let placed = PlacedPredicate::new(&program).unwrap();
        let make_runtime = |scoring: bool| MatchRuntime {
            program: &program,
            placed: PlacedPredicate::new(&program).unwrap(),
            prepared_predicate: None,
            resolved_labels: precompute_match_labels(&catalog, &program, &account),
            variable_keys: RefCell::new(Vec::new()),
            deferred: Cell::new(false),
            store: &fixture,
            context: MatchContext {
                spill: None,
                catalog: &catalog,
                observer: &observer,
                query_memory_bytes: budget_nz,
                blocking_operator_bytes: budget_nz,
                task_context: None,
            },
            account: &account,
            source_account: &source_account,
            endpoint_keys: None,
            indexed: indexed_node::IndexedNodeStats::default(),
            scoring,
            candidate: None,
            memberships: membership::MembershipSets::default(),
        };
        let _ = placed;

        let make_input = || {
            let mut row = Binding::values(BTreeMap::from([("opt_id".to_string(), Value::Null)]));
            row.nodes.insert("p".to_string(), n2.clone());
            row
        };
        let ids = [
            ImportIdentity {
                column: "p_id",
                identity: ResolvedImport {
                    id: 1,
                    source: None,
                },
            },
            ImportIdentity {
                column: "f_id",
                identity: ResolvedImport {
                    id: 2,
                    source: None,
                },
            },
            ImportIdentity {
                column: "r_id",
                identity: ResolvedImport {
                    id: 10,
                    source: Some(1),
                },
            },
        ];

        let runtime = make_runtime(false);
        let (row_a, leases_a) = runtime.prepare(Cow::Owned(make_input()), &ids).unwrap();
        let (row_b, leases_b) = runtime.prepare(Cow::Owned(make_input()), &ids).unwrap();
        assert_eq!(row_a.nodes.len(), 2);
        assert_eq!(row_a.nodes.get("p").unwrap().id, NodeId(1));
        assert!(!row_a
            .nodes
            .get("p")
            .unwrap()
            .properties
            .contains_key("secret"));
        assert_eq!(row_a.nodes.get("f").unwrap().id, NodeId(2));
        assert_eq!(row_a.relationships.get("r").unwrap().id, RelId(10));
        assert_eq!(row_a.values.get("opt"), Some(&Value::Null));
        assert_eq!(row_a, row_b);
        assert_eq!(runtime.variable_keys.borrow().len(), 3);
        let p_key_a = row_a
            .nodes
            .iter_arc()
            .find_map(|(k, _)| (k.as_ref() == "p").then_some(k))
            .unwrap();
        let p_key_b = row_b
            .nodes
            .iter_arc()
            .find_map(|(k, _)| (k.as_ref() == "p").then_some(k))
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(&p_key_a, &p_key_b));
        let r_key_a = row_a
            .relationships
            .iter_arc()
            .find_map(|(k, _)| (k.as_ref() == "r").then_some(k))
            .unwrap();
        let r_key_b = row_b
            .relationships
            .iter_arc()
            .find_map(|(k, _)| (k.as_ref() == "r").then_some(k))
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(&r_key_a, &r_key_b));
        drop((row_a, leases_a, row_b, leases_b));
        drop(runtime);

        // `visit_bound` in both normal and scoring modes reuses cached key and slot pool.
        for scoring in [false, true] {
            let rt = make_runtime(scoring);
            let mut row = Binding::values(BTreeMap::new());
            row.nodes.insert("p".to_string(), n1.clone());
            let mut seen = Vec::new();
            let mut used = UsedRelationships::Empty;
            rt.visit_bound(
                BoundNodeStep {
                    index: 0,
                    variable: "target",
                    node: n2.clone(),
                    hop: None,
                },
                &mut row,
                &mut used,
                &mut EmitSlot::Cow(&mut |binding| {
                    seen.push(binding.into_owned());
                    Ok(ScanControl::Continue)
                }),
            )
            .unwrap();
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].nodes.len(), 2);
            assert_eq!(seen[0].nodes.get("p").unwrap().id, NodeId(1));
            assert_eq!(seen[0].nodes.get("target").unwrap().id, NodeId(2));
            // Same-name overwrite on `p`.
            let mut seen_overwrite = Vec::new();
            rt.visit_bound(
                BoundNodeStep {
                    index: 0,
                    variable: "p",
                    node: n2.clone(),
                    hop: None,
                },
                &mut row,
                &mut used,
                &mut EmitSlot::Cow(&mut |binding| {
                    seen_overwrite.push(binding.into_owned());
                    Ok(ScanControl::Continue)
                }),
            )
            .unwrap();
            assert_eq!(seen_overwrite[0].nodes.len(), 1);
            assert_eq!(seen_overwrite[0].nodes.get("p").unwrap().id, NodeId(2));
            assert_eq!(row.nodes.get("p").unwrap().id, NodeId(1));
        }
        drop(source_account);
        drop(account);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}
