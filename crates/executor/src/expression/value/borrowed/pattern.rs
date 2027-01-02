// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Expressions that read the graph snapshot: pattern predicates, pattern
//! comprehensions and `startNode`/`endNode` of relationships without a bound
//! pattern step.
//!
//! A pattern expression runs its correlated MATCH program once per
//! evaluation, through the same runtime as a MATCH clause over one row. The
//! subquery row holds only the enclosing graph variables and imported values
//! the pattern reads; enclosing columns its body reads are lent as locals, so
//! a large column such as a collected list is never copied per evaluation.
//! A value imported only to name the entity a pattern variable starts from,
//! such as a list element node, reaches the match as that entity's identity,
//! and a seed bound to a graph slot as its record's id, without copying the
//! value (#1615).
//! Records read, subquery rows and the produced list are charged to the
//! evaluation's memory account, every candidate the match visits is charged
//! as list-expression work, and the runtime checks cancellation between
//! candidates. A relationship value must name a stored relationship before
//! its endpoint is read, and that read honors the plan's node visibility.

use super::*;
use crate::graph_match::{
    import_identity, visit_correlated_matches, CorrelatedInput, ImportIdentity, MatchContext,
    ResolvedImport,
};
use crate::store::{GraphExecutionRead, ScanControl};
use hawdb_plan_cypher::Predicate;
use hawdb_plan_cypher::{
    GraphBindingImport, GraphEntityKind, GraphMatchProgram, GraphMatchStep, PatternProjection,
};
use hawdb_storage_contracts::read_view::{AdmittedNodeRead, AdmittedRelationshipRead};
use hawdb_storage_contracts::{NodeId, RelId, RelRecord};
use std::borrow::Cow;
use std::collections::BTreeSet;

/// Read access to the graph snapshot for one evaluation site.
#[derive(Clone, Copy)]
pub(crate) struct ExpressionGraph<'a> {
    pub(crate) store: &'a dyn GraphExecutionRead,
    pub(crate) context: MatchContext<'a>,
    /// Charged for graph reads and produced lists when the evaluation itself
    /// has no memory account.
    pub(crate) account: Option<&'a QueryMemoryAccount>,
}

impl<'a> ExpressionGraph<'a> {
    pub(crate) fn new(
        store: &'a dyn GraphExecutionRead,
        context: crate::pipeline::BatchExecutionContext<'a>,
    ) -> Self {
        Self {
            store,
            context: context.into(),
            account: None,
        }
    }

    /// The same access, charging `account` when an evaluation has none.
    pub(crate) fn with_account(self, account: &'a QueryMemoryAccount) -> Self {
        Self {
            account: Some(account),
            ..self
        }
    }
}

/// Stack-inline import identity list for the common 0..=2 argument cases,
/// avoiding a heap `Vec` allocation on every correlated pattern evaluation.
#[derive(Clone)]
enum SmallIdentities<'a> {
    Empty,
    One(ImportIdentity<'a>),
    Two([ImportIdentity<'a>; 2]),
    Heap(Vec<ImportIdentity<'a>>),
}

impl<'a> SmallIdentities<'a> {
    fn new() -> Self {
        Self::Empty
    }

    fn push(&mut self, item: ImportIdentity<'a>) {
        match self {
            Self::Empty => *self = Self::One(item),
            Self::One(first) => *self = Self::Two([*first, item]),
            Self::Two([first, second]) => *self = Self::Heap(vec![*first, *second, item]),
            Self::Heap(vec) => vec.push(item),
        }
    }

    fn as_slice(&self) -> &[ImportIdentity<'a>] {
        match self {
            Self::Empty => &[],
            Self::One(first) => std::slice::from_ref(first),
            Self::Two(pair) => pair.as_slice(),
            Self::Heap(vec) => vec.as_slice(),
        }
    }
}

/// Stack-inline single-run storage avoiding a `Vec` allocation for unseeded
/// and single-seed correlated pattern evaluations.
enum SmallRuns<'a, 'b> {
    Empty,
    Single((&'a GraphMatchProgram, Cow<'b, Binding>, SmallIdentities<'a>)),
    Many(Vec<(&'a GraphMatchProgram, Cow<'b, Binding>, SmallIdentities<'a>)>),
}

impl<'a, 'b> SmallRuns<'a, 'b> {
    fn as_slice(&self) -> &[(&'a GraphMatchProgram, Cow<'b, Binding>, SmallIdentities<'a>)] {
        match self {
            Self::Empty => &[],
            Self::Single(run) => std::slice::from_ref(run),
            Self::Many(runs) => runs.as_slice(),
        }
    }
}

enum SmallSeen {
    Empty,
    One(NodeId),
    Many(BTreeSet<NodeId>),
}

impl SmallSeen {
    fn insert(&mut self, id: NodeId) -> bool {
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
}

/// The enclosing scope of a pattern expression.
pub(super) struct Scope<'a, 'w> {
    pub(super) catalog: &'a Catalog,
    pub(super) binding: &'a Binding,
    pub(super) locals: Option<&'a ListLocals<'a>>,
    pub(super) account: Option<&'w QueryMemoryAccount>,
    pub(super) work: &'w ListWork,
}

fn graph_access<'g>(
    what: &str,
    graph: Option<&'g ExpressionGraph<'g>>,
) -> Result<&'g ExpressionGraph<'g>> {
    graph.ok_or_else(|| {
        HawDBError::Execution(format!(
            "{what} require graph access, which this expression position does not provide"
        ))
    })
}

/// The account graph reads and produced values are charged to: the
/// evaluation's, else the evaluation site's. A site without one, such as
/// mutation preflight, gets a private ledger bounded by its read budget.
enum Charged<'a> {
    Shared(&'a QueryMemoryAccount),
    Private(QueryMemoryAccount),
}

impl Charged<'_> {
    fn account(&self) -> &QueryMemoryAccount {
        match self {
            Self::Shared(account) => account,
            Self::Private(account) => account,
        }
    }
}

fn charged<'a>(
    account: Option<&'a QueryMemoryAccount>,
    graph: &'a ExpressionGraph<'a>,
) -> Charged<'a> {
    match account.or(graph.account) {
        Some(account) => Charged::Shared(account),
        None => {
            let budget = graph.context.query_memory_bytes;
            Charged::Private(crate::QueryMemoryLedger::new(budget).account(
                crate::QueryMemoryClass::BlockingState,
                "pattern expression",
                budget,
            ))
        }
    }
}

// Sort one imported row at a time. The heap root is the worst retained
// match. The visit ordinal breaks ties without collapsing duplicate edges.
struct RankedMatch {
    key: Value,
    value: Value,
    direction: hawdb_plan_cypher::SortDirection,
    ordinal: usize,
    _lease: QueryMemoryLease,
}

impl Ord for RankedMatch {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.direction as u8)
            .cmp(&(other.direction as u8))
            .then_with(|| self.direction.compare(&self.key, &other.key))
            .then_with(|| self.ordinal.cmp(&other.ordinal))
    }
}
impl PartialOrd for RankedMatch {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for RankedMatch {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for RankedMatch {}

#[derive(Default)]
struct InputTop {
    rows: std::collections::BinaryHeap<RankedMatch>,
    visited: usize,
}
impl InputTop {
    fn offer(
        &mut self,
        pair: ProjectedValue<'_>,
        direction: hawdb_plan_cypher::SortDirection,
        limit: usize,
        account: &QueryMemoryAccount,
    ) -> Result<()> {
        // The pair was evaluated on this account. Carry its lease with the
        // retained row instead of transferring between identical accounts.
        let ProjectedValue { value, _allocation } = pair;
        let mut lease = match _allocation {
            Some(lease) => lease,
            None => account.reserve(crate::binding::value_memory_bytes(value.as_ref()))?,
        };
        lease.grow(std::mem::size_of::<RankedMatch>())?;
        let Value::List(values) = value.into_owned() else {
            return Err(HawDBError::Execution("invalid CALL projection".into()));
        };
        let [key, value]: [Value; 2] = values
            .try_into()
            .map_err(|_| HawDBError::Execution("invalid CALL projection width".into()))?;
        let row = RankedMatch {
            key,
            value,
            direction,
            ordinal: self.visited,
            _lease: lease,
        };
        self.visited += 1;
        if self.rows.len() < limit {
            self.rows.push(row);
        } else if let Some(mut worst) = self.rows.peek_mut()
            && row < *worst
        {
            *worst = row;
        }
        Ok(())
    }
}

/// A pattern predicate's truth, or a pattern comprehension's list.
pub(super) fn evaluate<'a>(
    pattern: &'a PatternProjection,
    scope: Scope<'a, '_>,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<ProjectedValue<'a>> {
    let graph = graph_access("pattern expressions", graph)?;
    let charged = charged(scope.account, graph);
    let account = charged.account();
    crate::pipeline::runtime_checkpoint(graph.context.task_context)?;
    scope.work.charge(1)?;
    let mut row = Binding::values(BTreeMap::new());
    for name in &pattern.graph_variables {
        let copied = match graph_variable_kind(&pattern.program, name) {
            Some(GraphEntityKind::Node) => {
                kind_matches(scope.binding, name, GraphEntityKind::Node)?;
                row.nodes.insert_shared(&scope.binding.nodes, name)
            }
            Some(GraphEntityKind::Relationship) => {
                kind_matches(scope.binding, name, GraphEntityKind::Relationship)?;
                row.relationships
                    .insert_shared(&scope.binding.relationships, name)
            }
            // Read only by the body, which checks what it reads.
            None => {
                row.nodes.insert_shared(&scope.binding.nodes, name)
                    || row
                        .relationships
                        .insert_shared(&scope.binding.relationships, name)
            }
        };
        if copied {
            continue;
        }
        // A variable an unmatched OPTIONAL MATCH left NULL matches nothing.
        if scope.binding.values.get(name) != Some(&Value::Null) {
            return Err(HawDBError::Execution(format!(
                "missing variable '{name}' during pattern evaluation"
            )));
        }
        row.values.insert(name.clone(), Value::Null);
    }
    // An argument read only as an import reaches the match by the identity
    // of the entity it holds, without an owned copy of its value. A value
    // that is not such an entity is copied as before, so the import fails
    // on it where and as it always did.
    let mut identities = SmallIdentities::new();
    let mut _arguments = account.reserve(0)?;
    for (column, argument) in &pattern.arguments {
        let value = evaluate_scoped(
            argument,
            scope.catalog,
            scope.binding,
            scope.locals,
            Some(account),
            scope.work,
            Some(graph),
        )?;
        if let Some(import) = identity_import(pattern, &pattern.program, column)
            && let Ok(Some(identity)) = import_identity(value.as_ref(), import)
        {
            identities.push(ImportIdentity {
                column: column.as_str(),
                identity,
            });
            continue;
        }
        let value = value.into_owned_accounted(&mut _arguments)?;
        row.values.insert(column.clone(), value);
    }
    // A seeded pattern matches once from each distinct node among the seed
    // values, with its seeded program; the WHERE still decides every match
    // (#1607). Seed values that are NULL or not nodes cannot equal the node.
    let mut _seeds = account.reserve(0)?;
    let mut endpoint_keys = None;
    let mut hoisted_endpoint_filter: Option<(&str, &str, &str, [i64; 2])> = None;
    if pattern.seeds.is_none()
        && let Some(GraphMatchStep::Node(first)) = pattern.program.steps.first()
        && let Some(predicate) = pattern.predicate.as_ref()
        && let Some((second_var, property, keys)) = endpoint_pair(predicate, &first.variable)
    {
        // Invalid relationship values only raise errors if WHERE actually
        // runs. Never catch execution errors here: work limits, cancellation
        // and storage failures must propagate even during a probe.
        let read = |expr: &ProjectionExpression| -> Result<Option<i64>> {
            use ProjectionExpression as E;
            let E::PropertyAccess { expression, key } = expr else {
                return Ok(None);
            };
            let E::RelationshipValueEndpoint {
                endpoint,
                relationship,
                visibility: None,
            } = expression.as_ref()
            else {
                return Ok(None);
            };
            let E::LocalVariable {
                name,
                property: None,
            } = relationship.as_ref()
            else {
                return Ok(None);
            };
            let Some(rel) = scope.locals.and_then(|locals| locals.get(name)) else {
                return Ok(None);
            };
            let node = relationship_value_endpoint(
                *endpoint,
                rel,
                None,
                scope.catalog,
                Some(account),
                Some(graph),
                EndpointMode::Probe,
            )?;
            let value = temporal::property(node, key, Some(account))?;
            Ok(match value.as_ref() {
                Value::Int(v) => Some(*v),
                _ => None,
            })
        };
        if let Some(a) = read(keys[0])?
            && let Some(b) = read(keys[1])?
        {
            endpoint_keys = Some((property, [a, b]));
            hoisted_endpoint_filter = Some((first.variable.as_str(), second_var, property, [a, b]));
        }
    }
    let runs = match &pattern.seeds {
        None => SmallRuns::Single((&pattern.program, Cow::Borrowed(&row), identities)),
        Some(seeds) => {
            let by_identity = identity_import(pattern, &seeds.program, &seeds.column).is_some();
            let mut single: Option<(&GraphMatchProgram, Cow<'_, Binding>, SmallIdentities<'_>)> =
                None;
            let mut many: Option<Vec<(&GraphMatchProgram, Cow<'_, Binding>, SmallIdentities<'_>)>> =
                None;
            let mut push_run = |run| match &mut many {
                Some(runs) => runs.push(run),
                None => match single.take() {
                    None => single = Some(run),
                    Some(first) => {
                        let mut runs = Vec::with_capacity(seeds.expressions.len().max(2));
                        runs.push(first);
                        runs.push(run);
                        many = Some(runs);
                    }
                },
            };
            let mut seen = SmallSeen::Empty;
            for expression in &seeds.expressions {
                if by_identity {
                    let Some(id) = seed_identity(expression, &scope, graph, account)? else {
                        continue;
                    };
                    if !seen.insert(id) {
                        continue;
                    }
                    let mut seeded = identities.clone();
                    seeded.push(ImportIdentity {
                        column: seeds.column.as_str(),
                        identity: ResolvedImport {
                            id: id.0,
                            source: None,
                        },
                    });
                    push_run((&seeds.program, Cow::Borrowed(&row), seeded));
                    continue;
                }
                // A computed seed (such as `startNode(r)`) is charged to this
                // account while it is built; its owned copy is charged to the
                // seeds lease on the same account, so the charge moves rather
                // than transfers between accounts.
                let computed = evaluate_scoped(
                    expression,
                    scope.catalog,
                    scope.binding,
                    scope.locals,
                    Some(account),
                    scope.work,
                    Some(graph),
                )?;
                let payload = crate::binding::value_memory_bytes(computed.as_ref())
                    .saturating_sub(std::mem::size_of::<Value>());
                let value = computed.into_owned();
                _seeds.grow(payload)?;
                let Some(id) =
                    seed_node_id(graph.store, account, graph.context.task_context, &value)?
                else {
                    continue;
                };
                if !seen.insert(id) {
                    continue;
                }
                let mut seeded = row.clone();
                seeded.values.insert(seeds.column.clone(), value);
                push_run((&seeds.program, Cow::Owned(seeded), identities.clone()));
            }
            match (many, single) {
                (Some(runs), _) => SmallRuns::Many(runs),
                (None, Some(run)) => SmallRuns::Single(run),
                (None, None) => SmallRuns::Empty,
            }
        }
    };
    with_column_frames(
        &pattern.columns,
        scope.binding,
        scope.locals,
        &mut |locals| {
            let mut found = false;
            let mut output = pattern
                .projection
                .as_ref()
                .map(|_| list::ListBuilder::new(Some(account), scope.work, 0))
                .transpose()?;
            let mut top = InputTop::default();
            for (program, row, identities) in runs.as_slice() {
                if found || matches!(pattern.per_input_top, Some((_, 0))) {
                    break;
                }
                visit_correlated_matches(
                    program,
                    graph.store,
                    graph.context,
                    account,
                    CorrelatedInput {
                        endpoint_keys,
                        row,
                        identities: identities.as_slice(),
                    },
                    // Every candidate the match visits is list-expression work,
                    // so a pattern that scans is bounded like one that matches.
                    &|| scope.work.charge(1),
                    &mut |matched| {
                        let evaluate = |expression| {
                            evaluate_scoped(
                                expression,
                                scope.catalog,
                                matched,
                                locals,
                                Some(account),
                                scope.work,
                                Some(graph),
                            )
                        };
                        if let Some(predicate) = &pattern.predicate {
                            let fast_decision = hoisted_endpoint_filter.and_then(
                                |(first_var, second_var, property, [a, b])| {
                                    let first_node = matched.nodes.get(first_var)?;
                                    let second_node = matched.nodes.get(second_var)?;
                                    let first_val = first_node.properties.get(property);
                                    let second_val = second_node.properties.get(property);
                                    match (first_val, second_val) {
                                        (Some(Value::Int(xv)), Some(Value::Int(yv))) => {
                                            Some((*xv == a && *yv == b) || (*xv == b && *yv == a))
                                        }
                                        (None | Some(Value::Null), _)
                                        | (_, None | Some(Value::Null)) => Some(false),
                                        _ => None,
                                    }
                                },
                            );
                            match fast_decision {
                                Some(true) => {}
                                Some(false) => return Ok(ScanControl::Continue),
                                None => match evaluate(predicate)?.as_ref() {
                                    Value::Bool(true) => {}
                                    Value::Bool(false) | Value::Null => {
                                        return Ok(ScanControl::Continue)
                                    }
                                    value => {
                                        return Err(HawDBError::Execution(format!(
                                            "pattern WHERE requires a boolean value, got {:?}",
                                            description(value, Some(account))
                                        )))
                                    }
                                },
                            }
                        }
                        match (&pattern.projection, output.as_mut()) {
                            (Some(projection), Some(output)) => {
                                let value = evaluate(projection)?;
                                if let Some((direction, limit)) = pattern.per_input_top {
                                    top.offer(value, direction, limit, account)?;
                                } else {
                                    output.push_projected(value)?;
                                }
                                Ok(ScanControl::Continue)
                            }
                            // One match decides a pattern predicate.
                            _ => {
                                found = true;
                                Ok(ScanControl::Stop)
                            }
                        }
                    },
                )?;
            }
            Ok(match output {
                Some(mut output) => {
                    for row in top.rows.into_sorted_vec() {
                        crate::pipeline::runtime_checkpoint(graph.context.task_context)?;
                        // Move the retained payload into the result. The list charges
                        // its own slot and absorbs only the payload reservation.
                        let RankedMatch {
                            key,
                            value,
                            _lease: mut lease,
                            ..
                        } = row;
                        drop(key);
                        let payload = crate::binding::value_memory_bytes(&value)
                            .saturating_sub(std::mem::size_of::<Value>());
                        if lease.bytes() < payload {
                            lease.grow(payload - lease.bytes())?;
                        } else {
                            lease.shrink(lease.bytes() - payload);
                        }
                        output.push_projected(ProjectedValue {
                            value: std::borrow::Cow::Owned(value),
                            _allocation: Some(lease),
                        })?;
                    }
                    output.finish()
                }
                None => ProjectedValue::scalar(Value::Bool(found)),
            })
        },
    )
}

/// The import of `program` that reads `column`, when the pattern passes that
/// column by identity.
fn identity_import<'p>(
    pattern: &PatternProjection,
    program: &'p GraphMatchProgram,
    column: &str,
) -> Option<&'p GraphBindingImport> {
    if !pattern.identity_columns.iter().any(|name| name == column) {
        return None;
    }
    program
        .imports
        .iter()
        .find(|import| import.column == column)
}

/// The id of the node a seed expression can equal, as [`seed_node_id`] of
/// its value. A seed that names a node bound in the enclosing row's graph
/// slots is that node, already read from this snapshot, so neither its
/// value nor another read of it is needed.
fn seed_identity(
    expression: &ProjectionExpression,
    scope: &Scope<'_, '_>,
    graph: &ExpressionGraph<'_>,
    account: &QueryMemoryAccount,
) -> Result<Option<NodeId>> {
    if let Some(node) = slot_node(expression, scope.binding) {
        return Ok(Some(node.id));
    }
    let value = evaluate_scoped(
        expression,
        scope.catalog,
        scope.binding,
        scope.locals,
        Some(account),
        scope.work,
        Some(graph),
    )?;
    seed_node_id(
        graph.store,
        account,
        graph.context.task_context,
        value.as_ref(),
    )
}

/// The node bound in `binding`'s graph slots that `expression` evaluates to,
/// when it reads one directly: a node variable, or the endpoint of a
/// relationship that its MATCH step binds beside it. `None` for every other
/// expression, which is evaluated instead.
fn slot_node<'b>(
    expression: &ProjectionExpression,
    binding: &'b Binding,
) -> Option<&'b NodeRecord> {
    match expression {
        ProjectionExpression::Variable { variable } => binding.nodes.get(variable),
        ProjectionExpression::RelationshipEndpoint {
            endpoint,
            variable,
            endpoints: Some(endpoints),
        } => {
            let relationship = binding.relationships.get(variable)?;
            let id = match endpoint {
                hawdb_core::RelationshipEndpoint::Start => relationship.source,
                hawdb_core::RelationshipEndpoint::End => relationship.target,
            };
            endpoints
                .iter()
                .filter_map(|name| binding.nodes.get(name))
                .find(|node| node.id == id)
        }
        _ => None,
    }
}

/// The id of the node a seed value can equal, or `None` when it can equal no
/// node of the graph. A node value is a map holding `_id` and `labels`, the
/// shape a MATCH import accepts; NULL, scalars, lists and other maps never
/// equal one, and neither does a node-shaped map whose id names no node.
fn seed_node_id(
    store: &dyn GraphExecutionRead,
    account: &QueryMemoryAccount,
    work: Option<&RuntimeTaskContext>,
    value: &Value,
) -> Result<Option<NodeId>> {
    let Value::Map(entries) = value else {
        return Ok(None);
    };
    let (Some(Value::Int(id)), true) = (entries.get("_id"), entries.contains_key("labels")) else {
        return Ok(None);
    };
    let Ok(id) = u64::try_from(*id) else {
        return Ok(None);
    };
    let id = NodeId(id);
    if store.supports_projected_node_scans() {
        let empty = BTreeSet::new();
        let mut lease = None;
        let mut admit = |bytes| {
            lease = Some(crate::store::admit_graph_read_lease(account, work, bytes)?);
            Ok(())
        };
        return Ok(store
            .projected_node_owned_admitted(id, None, &empty, &mut admit)?
            .map(|_| id));
    }
    Ok(store.node_owned(id)?.map(|_| id))
}

/// Whether the pattern matches `name` as a node or a relationship, if at all.
fn graph_variable_kind(program: &GraphMatchProgram, name: &str) -> Option<GraphEntityKind> {
    program.steps.iter().find_map(|step| match step {
        GraphMatchStep::Node(node) if node.variable == name => Some(GraphEntityKind::Node),
        GraphMatchStep::Expand {
            source,
            relationship,
            target,
            ..
        } => {
            if source == name || target.variable == name {
                Some(GraphEntityKind::Node)
            } else if relationship.as_deref() == Some(name) {
                Some(GraphEntityKind::Relationship)
            } else {
                None
            }
        }
        _ => None,
    })
}

/// Fails when the enclosing row binds `name` to the other kind of entity.
fn kind_matches(binding: &Binding, name: &str, kind: GraphEntityKind) -> Result<()> {
    let other = match kind {
        GraphEntityKind::Node => binding.relationships.contains_key(name),
        GraphEntityKind::Relationship => binding.nodes.contains_key(name),
    };
    if other {
        let expected = match kind {
            GraphEntityKind::Node => "a node",
            GraphEntityKind::Relationship => "a relationship",
        };
        return Err(HawDBError::Execution(format!(
            "pattern variable '{name}' must be bound to {expected}"
        )));
    }
    Ok(())
}

/// Lends each enclosing row column in `columns` as a local, innermost last.
/// A name the row lacks is an enclosing comprehension's own local, which
/// `parent` already provides.
fn with_column_frames<'p, R>(
    columns: &'p [String],
    binding: &'p Binding,
    parent: Option<&'p ListLocals<'p>>,
    visit: &mut dyn FnMut(Option<&ListLocals<'_>>) -> Result<R>,
) -> Result<R> {
    let Some((column, rest)) = columns.split_first() else {
        return visit(parent);
    };
    match binding.values.get(column) {
        Some(value) => {
            let frame = ListLocals {
                name: column,
                value,
                parent,
            };
            with_column_frames(rest, binding, Some(&frame), visit)
        }
        None => with_column_frames(rest, binding, parent, visit),
    }
}

/// `startNode(r)`/`endNode(r)` of a relationship value. The value must name
/// a stored relationship with the same endpoints, so a map that merely has a
/// relationship's keys reads nothing; the node is the stored record's
/// source or target, NULL when `visibility` does not admit it. Under a
/// visibility policy a value naming no stored relationship is NULL as well;
/// without one it fails.
pub(super) fn relationship_value_endpoint<'a>(
    endpoint: hawdb_core::RelationshipEndpoint,
    relationship: &Value,
    visibility: Option<&Predicate>,
    catalog: &Catalog,
    account: Option<&QueryMemoryAccount>,
    graph: Option<&ExpressionGraph<'_>>,
    mode: EndpointMode,
) -> Result<ProjectedValue<'a>> {
    let name = endpoint.function_name();
    let fields = match relationship {
        Value::Null => return Ok(ProjectedValue::scalar(Value::Null)),
        Value::Map(fields) => fields,
        _ if mode == EndpointMode::Probe => return Ok(ProjectedValue::scalar(Value::Null)),
        value => {
            return Err(HawDBError::Execution(format!(
                "{name}() requires a relationship, got {:?}",
                description(value, account)
            )))
        }
    };
    let field = |key: &str| match fields.get(key) {
        Some(Value::Int(id)) if *id >= 0 => Some(*id as u64),
        _ => None,
    };
    let not_a_relationship = || {
        HawDBError::Execution(format!(
            "{name}() requires a relationship, got a map that names no stored relationship"
        ))
    };
    let (Some(id), Some(source), Some(target)) =
        (field("_id"), field("source_id"), field("target_id"))
    else {
        if mode == EndpointMode::Probe {
            return Ok(ProjectedValue::scalar(Value::Null));
        }
        return Err(not_a_relationship());
    };
    let what = format!("{name}() of a relationship value");
    let graph = graph_access(&what, graph)?;
    let charged = charged(account, graph);
    let account = charged.account();
    let Some(stored) = stored_relationship(graph, account, RelId(id), NodeId(source))?
        .filter(|stored| stored.target == NodeId(target))
    else {
        // Under a visibility policy an absent relationship reads like one
        // whose endpoint is hidden, so guessed ids cannot probe whether a
        // relationship exists.
        if visibility.is_some() || mode == EndpointMode::Probe {
            return Ok(ProjectedValue::scalar(Value::Null));
        }
        return Err(not_a_relationship());
    };
    let node = match endpoint {
        hawdb_core::RelationshipEndpoint::Start => stored.source,
        hawdb_core::RelationshipEndpoint::End => stored.target,
    };
    read_node(name, node, visibility, catalog, account, graph)
}

/// The stored relationship `id` when its source is `source`, by a point read
/// of its endpoints and type in the graph snapshot (#1644). The snapshot's
/// point read resolves transaction and uncheckpointed overlays and tombstones
/// exactly as its adjacency does, so this finds the record the source's
/// outgoing adjacency would list under `id`, without visiting the rest.
fn stored_relationship(
    graph: &ExpressionGraph<'_>,
    account: &QueryMemoryAccount,
    id: RelId,
    source: NodeId,
) -> Result<Option<RelRecord>> {
    let task_context = graph.context.task_context;
    let read = graph.store.projected_relationship_with_allocation(
        id,
        &BTreeSet::new(),
        &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
            &mut |bytes| crate::store::admit_graph_read(account, task_context, bytes).map(Some),
            task_context,
        ),
    )?;
    match read {
        AdmittedRelationshipRead::Relationship(relationship) => {
            let (relationship, _allocation) = relationship.into_parts();
            Ok((relationship.source == source).then_some(relationship))
        }
        AdmittedRelationshipRead::Missing => Ok(None),
        // Admission above never declines a read.
        AdmittedRelationshipRead::Stopped => Err(HawDBError::Execution(
            "relationship point read stopped before admission".into(),
        )),
    }
}

/// The node `id` of a relationship bound in the row, as a node value read
/// from the graph snapshot.
pub(super) fn stored_node<'a>(
    name: &str,
    id: NodeId,
    catalog: &Catalog,
    account: Option<&QueryMemoryAccount>,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<ProjectedValue<'a>> {
    let what = format!("{name}() of a relationship without its pattern endpoints");
    let graph = graph_access(&what, graph)?;
    let charged = charged(account, graph);
    read_node(name, id, None, catalog, charged.account(), graph)
}

/// Reads node `id`, NULL when `visibility` does not admit it. A node missing
/// from the snapshot fails, as a bound node that disappears during MATCH does.
fn read_node<'a>(
    name: &str,
    id: NodeId,
    visibility: Option<&Predicate>,
    catalog: &Catalog,
    account: &QueryMemoryAccount,
    graph: &ExpressionGraph<'_>,
) -> Result<ProjectedValue<'a>> {
    let task_context = graph.context.task_context;
    let mut admit =
        |bytes: usize| crate::store::admit_graph_read(account, task_context, bytes).map(Some);
    let read = graph.store.node_with_allocation(
        id,
        None,
        &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
            &mut admit,
            task_context,
        ),
    )?;
    let AdmittedNodeRead::Node(node) = read else {
        return Err(HawDBError::Execution(format!(
            "{name}() endpoint node {} disappeared during the query",
            id.0
        )));
    };
    let (node, _read) = node.into_parts();
    if let Some(visibility) = visibility {
        let mut binding = Binding::values(BTreeMap::new());
        binding.nodes.insert(
            hawdb_plan_cypher::ENDPOINT_VISIBILITY_VARIABLE.to_string(),
            node.clone(),
        );
        let visible = crate::expression::evaluate_predicate_with_context(
            visibility,
            catalog,
            graph.store,
            &binding,
            graph.context.observer,
            crate::store::AdjacencyReadMemory {
                budget_bytes: graph.context.query_memory_bytes.get(),
                account: Some(account),
            },
            task_context,
        )?;
        if !visible {
            return Ok(ProjectedValue::scalar(Value::Null));
        }
    }
    allocated(node_value_bytes(&node, catalog), Some(account), || {
        node_value(&node, catalog)
    })
}

#[derive(PartialEq, Eq)]
pub(super) enum EndpointMode {
    Evaluate,
    Probe,
}

// Restrict pruning to a symmetric pair of endpoint comparisons. No
// arithmetic, function calls or unrelated disjuncts may be skipped.
fn endpoint_pair<'a>(
    predicate: &'a ProjectionExpression,
    first: &str,
) -> Option<(&'a str, &'a str, [&'a ProjectionExpression; 2])> {
    use ProjectionExpression as E;
    fn arm(e: &E) -> Option<(&str, &str, &E, &str, &E)> {
        let E::Binary {
            left,
            op: ScalarBinaryOp::And,
            right,
        } = e
        else {
            return None;
        };
        let (a, key, x) = comparison(left)?;
        let (b, other, y) = comparison(right)?;
        (key == other).then_some((a, key, x, b, y))
    }
    fn comparison(e: &E) -> Option<(&str, &str, &E)> {
        let E::Binary {
            left,
            op: ScalarBinaryOp::Eq,
            right,
        } = e
        else {
            return None;
        };
        let E::Property { variable, property } = left.as_ref() else {
            return None;
        };
        let E::PropertyAccess { expression, key } = right.as_ref() else {
            return None;
        };
        let E::RelationshipValueEndpoint { relationship, .. } = expression.as_ref() else {
            return None;
        };
        (property == key
            && matches!(
                relationship.as_ref(),
                E::LocalVariable { property: None, .. }
            ))
        .then_some((variable, property, right))
    }
    let E::Binary {
        left,
        op: ScalarBinaryOp::Or,
        right,
    } = predicate
    else {
        return None;
    };
    let (a, key, x, b, y) = arm(left)?;
    (first == a && arm(right)? == (a, key, y, b, x)).then_some((b, key, [x, y]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::tests::store::ReadFixture;
    use crate::{QueryMemoryClass, QueryMemoryLedger};
    use std::num::NonZeroUsize;

    #[test]
    fn seed_node_id_uses_zero_property_projected_existence_check() {
        let store = ReadFixture {
            nodes: vec![NodeRecord {
                id: NodeId(7),
                labels: BTreeSet::new(),
                properties: BTreeMap::from([("blob".into(), Value::String("x".repeat(16 * 1024)))]),
            }],
            supports_projected_node_scans: true,
            ..Default::default()
        };
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(4096).unwrap());
        let account = ledger.account(
            QueryMemoryClass::ExternalRead,
            "seed_node_id test",
            NonZeroUsize::new(4096).unwrap(),
        );
        let value = Value::Map(BTreeMap::from([
            ("_id".into(), Value::Int(7)),
            ("labels".into(), Value::List(vec![])),
        ]));
        assert_eq!(
            seed_node_id(&store, &account, None, &value).unwrap(),
            Some(NodeId(7))
        );
        let missing = Value::Map(BTreeMap::from([
            ("_id".into(), Value::Int(99)),
            ("labels".into(), Value::List(vec![])),
        ]));
        assert_eq!(
            seed_node_id(&store, &account, None, &missing).unwrap(),
            None
        );
        assert_eq!(store.node_owned_reads.get(), 0);
        assert_eq!(store.projected_node_reads.get(), 1);
        assert_eq!(store.node_copies.get(), 0);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert!(ledger.snapshot().peak_bytes > 0 && ledger.snapshot().peak_bytes < 1024);
    }

    #[test]
    fn inline_pattern_buffers_preserve_small_and_heap_fallbacks() {
        let mut ids = SmallIdentities::new();
        assert!(ids.as_slice().is_empty());
        let mk = |c, id| ImportIdentity {
            column: c,
            identity: ResolvedImport { id, source: None },
        };
        ids.push(mk("a", 1));
        assert_eq!(ids.as_slice().len(), 1);
        ids.push(mk("b", 2));
        assert_eq!(ids.as_slice().len(), 2);
        let cloned = ids.clone();
        ids.push(mk("c", 3));
        assert_eq!(cloned.as_slice().len(), 2);
        assert_eq!(ids.as_slice().len(), 3);
        assert_eq!(ids.as_slice()[2].identity.id, 3);

        let mut seen = SmallSeen::Empty;
        assert!(seen.insert(NodeId(10)));
        assert!(!seen.insert(NodeId(10)));
        assert!(seen.insert(NodeId(20)));
        assert!(!seen.insert(NodeId(10)));
        assert!(!seen.insert(NodeId(20)));
        assert!(seen.insert(NodeId(30)));
    }
}
