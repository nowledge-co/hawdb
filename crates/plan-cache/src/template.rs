// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use hawdb_core::{HawDBError, Result, Value};
use hawdb_cypher as cypher;
use hawdb_plan_cypher::{
    self as planner, AggregateTarget, Aggregation, GraphMatchStep, LogicalPlan, PathFunction,
    PhysicalPlan, Predicate, Projection, ProjectionExpression, RelationshipCountFilter, SortItem,
    SortKey,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

const PARAMETER_SLOT_NAME_KEY: &str = "\0skein_parameter_slot";
const PARAMETER_SLOT_PATH_KEY: &str = "\0skein_parameter_path";

mod retained;

#[derive(Debug, Clone)]
enum ParameterCacheValue {
    Slot(ParameterValueShape),
    CaseSlot(ParameterValueShape),
    Exact(Value),
}

// Numeric equality intentionally ignores Decimal scale. A folded cached result
// must also preserve its representation, including decimals inside containers.
fn exact_value_cmp(left: &Value, right: &Value) -> std::cmp::Ordering {
    left.cmp(right).then_with(|| match (left, right) {
        (Value::Decimal(left), Value::Decimal(right)) => left.scale().cmp(&right.scale()),
        (Value::List(left), Value::List(right)) => left
            .iter()
            .zip(right)
            .map(|(left, right)| exact_value_cmp(left, right))
            .find(|order| !order.is_eq())
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::Map(left), Value::Map(right)) => left
            .values()
            .zip(right.values())
            .map(|(left, right)| exact_value_cmp(left, right))
            .find(|order| !order.is_eq())
            .unwrap_or(std::cmp::Ordering::Equal),
        _ => std::cmp::Ordering::Equal,
    })
}

fn exact_scale_hash(value: &Value, state: &mut impl Hasher) {
    match value {
        Value::Decimal(value) => value.scale().hash(state),
        Value::List(values) => values
            .iter()
            .for_each(|value| exact_scale_hash(value, state)),
        Value::Map(values) => values
            .values()
            .for_each(|value| exact_scale_hash(value, state)),
        _ => {}
    }
}

impl PartialEq for ParameterCacheValue {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for ParameterCacheValue {}
impl PartialOrd for ParameterCacheValue {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for ParameterCacheValue {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match (self, other) {
            (Self::Slot(left), Self::Slot(right))
            | (Self::CaseSlot(left), Self::CaseSlot(right)) => left.cmp(right),
            (Self::Exact(left), Self::Exact(right)) => exact_value_cmp(left, right),
            (Self::Slot(_), _) | (Self::CaseSlot(_), Self::Exact(_)) => Ordering::Less,
            _ => Ordering::Greater,
        }
    }
}
impl Hash for ParameterCacheValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Slot(value) => {
                0u8.hash(state);
                value.hash(state);
            }
            Self::CaseSlot(value) => {
                1u8.hash(state);
                value.hash(state);
            }
            Self::Exact(value) => {
                2u8.hash(state);
                value.hash(state);
                exact_scale_hash(value, state);
            }
        }
    }
}

impl ParameterCacheValue {
    fn validate_slot_use(&mut self, marker_use: MarkerUse) -> bool {
        if matches!(self, Self::Exact(_)) {
            return true;
        }
        if !marker_use.is_safe() {
            return false;
        }
        // Reclassify after all exact guards have been restored. A planner
        // rewrite may move a slot into or out of CASE without changing its
        // validity domain; its physical retention policy must follow that move.
        *self = match std::mem::replace(self, Self::Exact(Value::Null)) {
            Self::Slot(shape) | Self::CaseSlot(shape) => {
                if marker_use == MarkerUse::SafeCase {
                    Self::CaseSlot(shape)
                } else {
                    Self::Slot(shape)
                }
            }
            exact @ Self::Exact(_) => exact,
        };
        true
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum ParameterValueShape {
    Null,
    Bool,
    Int,
    Float,
    Decimal(hawdb_core::DecimalType),
    String,
    Binary,
    Vector(hawdb_core::VectorDimension),
    Uuid,
    Date,
    LocalTime,
    LocalDateTime,
    DateTime,
    Duration,
    List(Vec<ParameterValueShape>),
    Map(BTreeMap<String, ParameterValueShape>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParameterizedLogicalPlan {
    // Immutable proven state is shared by cache admission and readers.
    // Cloning a handle must not deep-copy the marker tree or exact guards.
    logical: Arc<LogicalPlan>,
    cache_key: Arc<PlanParameterCacheKey>,
    slot_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PlanParameterCacheKey {
    values: BTreeMap<String, ParameterCacheValue>,
}

/// A proven logical template and its complete parameter validity boundary.
/// Schema, statistics, access control and scoring remain physical-cache keys.
#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub struct ParameterBindingTemplate {
    plan: ParameterizedLogicalPlan,
}

impl ParameterBindingTemplate {
    /// Conservative requested heap retained by this template, including Arc
    /// allocations even when shared with another owner. Unknown plan shapes or
    /// arithmetic overflow decline admission instead of undercharging.
    pub fn retained_heap_bytes(&self) -> Option<usize> {
        retained::template_bytes(self)
    }

    pub fn new(
        plan: &ParameterizedLogicalPlan,
        parameters: &BTreeMap<String, Value>,
    ) -> Option<Self> {
        // An omitted binding may influence planning without leaving a marker.
        // Do not infer its validity domain or retain unused request payloads.
        (plan.cache_key.values.len() == parameters.len()).then(|| Self { plan: plan.clone() })
    }

    pub fn reuse(&self, parameters: &BTreeMap<String, Value>) -> Option<ParameterizedLogicalPlan> {
        if self.plan.cache_key.values.len() != parameters.len()
            || parameters.values().any(value_contains_any_marker)
            || self.plan.cache_key.values.iter().any(|(name, cached)| {
                parameters.get(name).is_none_or(|value| match cached {
                    ParameterCacheValue::Slot(shape) | ParameterCacheValue::CaseSlot(shape) => {
                        !shape.matches(value)
                    }
                    ParameterCacheValue::Exact(expected) => {
                        !exact_value_cmp(value, expected).is_eq()
                    }
                })
            })
        {
            return None;
        }
        Some(self.plan.clone())
    }
}

impl ParameterValueShape {
    fn matches(&self, value: &Value) -> bool {
        match (self, value) {
            (Self::Null, Value::Null)
            | (Self::Bool, Value::Bool(_))
            | (Self::Int, Value::Int(_))
            | (Self::Float, Value::Float(_))
            | (Self::String, Value::String(_))
            | (Self::Binary, Value::Binary(_))
            | (Self::Uuid, Value::Uuid(_))
            | (Self::Date, Value::Date(_))
            | (Self::LocalTime, Value::LocalTime(_))
            | (Self::LocalDateTime, Value::LocalDateTime(_))
            | (Self::DateTime, Value::DateTime(_))
            | (Self::Duration, Value::Duration(_)) => true,
            (Self::Vector(dimension), Value::Vector(value)) => *dimension == value.dimension(),
            (Self::Decimal(kind), Value::Decimal(value)) => *kind == value.decimal_type(),
            (Self::List(shapes), Value::List(values)) => {
                shapes.len() == values.len()
                    && shapes
                        .iter()
                        .zip(values)
                        .all(|(shape, value)| shape.matches(value))
            }
            (Self::Map(shapes), Value::Map(values)) => {
                shapes.len() == values.len()
                    && shapes
                        .iter()
                        .zip(values)
                        .all(|((key, shape), (name, value))| key == name && shape.matches(value))
            }
            _ => false,
        }
    }
}

/// Allocation-free cache bucket selector. A collision can only cause a miss:
/// the template must still validate every shape and exact folded dependency.
#[doc(hidden)]
pub fn parameter_binding_shape_fingerprint(parameters: &BTreeMap<String, Value>) -> u64 {
    fn visit(value: &Value, state: &mut impl Hasher) {
        std::mem::discriminant(value).hash(state);
        match value {
            Value::List(values) => {
                values.len().hash(state);
                for value in values {
                    visit(value, state);
                }
            }
            Value::Map(values) => {
                values.len().hash(state);
                for (key, value) in values {
                    key.hash(state);
                    visit(value, state);
                }
            }
            Value::Vector(value) => value.dimension().hash(state),
            Value::Decimal(value) => value.decimal_type().hash(state),
            _ => {}
        }
    }
    let mut state = std::collections::hash_map::DefaultHasher::new();
    parameters.len().hash(&mut state);
    for (name, value) in parameters {
        name.hash(&mut state);
        visit(value, &mut state);
    }
    state.finish()
}

impl ParameterizedLogicalPlan {
    /// CASE marker trees stay in the byte-budgeted logical cache. Physical
    /// copies remain request-owned until the physical cache has a byte budget.
    pub fn has_case_parameter_slots(&self) -> bool {
        self.cache_key
            .values
            .values()
            .any(|value| matches!(value, ParameterCacheValue::CaseSlot(_)))
    }

    pub fn logical(&self) -> &LogicalPlan {
        &self.logical
    }

    pub fn cache_key(&self) -> &PlanParameterCacheKey {
        &self.cache_key
    }

    pub fn slot_count(&self) -> usize {
        self.slot_count
    }

    pub fn exact_variant_count(&self) -> usize {
        self.cache_key.values.len() - self.slot_count
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MarkerUse {
    None,
    Safe,
    SafeCase,
    Unsafe,
}

#[cfg(test)]
thread_local! {
    static PARAMETER_PLANNING_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn plan_parameter_bindings(
    statement: &cypher::Statement,
    parameters: &BTreeMap<String, Value>,
) -> Result<LogicalPlan> {
    #[cfg(test)]
    PARAMETER_PLANNING_CALLS.with(|calls| calls.set(calls.get() + 1));
    planner::plan_with_params(statement, parameters)
}

impl MarkerUse {
    fn is_safe(self) -> bool {
        matches!(self, Self::Safe | Self::SafeCase)
    }

    fn cache_value(self, value: &Value) -> ParameterCacheValue {
        match self {
            Self::SafeCase => ParameterCacheValue::CaseSlot(parameter_value_shape(value)),
            Self::Safe => ParameterCacheValue::Slot(parameter_value_shape(value)),
            Self::None | Self::Unsafe => ParameterCacheValue::Exact(value.clone()),
        }
    }

    fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Unsafe, _) | (_, Self::Unsafe) => Self::Unsafe,
            (Self::SafeCase, _) | (_, Self::SafeCase) => Self::SafeCase,
            (Self::Safe, _) | (_, Self::Safe) => Self::Safe,
            (Self::None, Self::None) => Self::None,
        }
    }
}

pub fn parameterize_logical_plan(
    statement: &cypher::Statement,
    parameters: &BTreeMap<String, Value>,
) -> Result<ParameterizedLogicalPlan> {
    let actual = plan_parameter_bindings(statement, parameters)?;
    if parameters.values().any(value_contains_any_marker) {
        return Ok(ParameterizedLogicalPlan {
            logical: Arc::new(actual),
            cache_key: Arc::new(PlanParameterCacheKey {
                values: parameters
                    .iter()
                    .map(|(name, value)| (name.clone(), ParameterCacheValue::Exact(value.clone())))
                    .collect(),
            }),
            slot_count: 0,
        });
    }
    if parameters.is_empty() {
        return Ok(ParameterizedLogicalPlan {
            logical: Arc::new(actual),
            cache_key: Arc::new(PlanParameterCacheKey {
                values: BTreeMap::new(),
            }),
            slot_count: 0,
        });
    }
    let folded_parameters = folded_predicate_parameters(statement);
    if let Some(parameterized) =
        parameterize_together(statement, parameters, &actual, &folded_parameters)
    {
        return Ok(parameterized);
    }
    let mut template_parameters = parameters.clone();
    let mut cache_values = BTreeMap::new();
    let mut slot_count = 0;

    for (name, value) in parameters {
        if folded_parameters.contains(name) {
            cache_values.insert(name.clone(), ParameterCacheValue::Exact(value.clone()));
            continue;
        }
        let marker = parameter_marker(name, value, &[]);
        let mut candidate_parameters = parameters.clone();
        candidate_parameters.insert(name.clone(), marker.clone());
        let candidate = plan_parameter_bindings(statement, &candidate_parameters).ok();
        let candidate_use = candidate
            .as_ref()
            .map(|candidate| collect_marker_uses(candidate, 1).get(name.as_str()));
        if candidate
            .as_ref()
            .zip(candidate_use)
            .is_some_and(|(candidate, marker_use)| {
                marker_use == MarkerUse::None && candidate == &actual
            })
        {
            // Prove all omissions together below. Absence from one marked plan
            // alone does not establish that removing the binding is harmless.
            template_parameters.remove(name);
            continue;
        }
        let marker_use = candidate.zip(candidate_use).map_or(
            MarkerUse::Unsafe,
            |(mut candidate, marker_use)| {
                if marker_use.is_safe()
                    && bind_logical_plan(&mut candidate, BindingAction::Execute(parameters)).is_ok()
                    && candidate == actual
                {
                    marker_use
                } else {
                    MarkerUse::Unsafe
                }
            },
        );
        if marker_use.is_safe() {
            template_parameters.insert(name.clone(), marker);
            cache_values.insert(name.clone(), marker_use.cache_value(value));
            slot_count += 1;
        } else {
            cache_values.insert(name.clone(), ParameterCacheValue::Exact(value.clone()));
        }
    }

    let logical = if slot_count == 0 && template_parameters.len() == parameters.len() {
        actual
    } else {
        let candidate = plan_parameter_bindings(statement, &template_parameters)
            .ok()
            .filter(|candidate| {
                let candidate_uses = collect_marker_uses(candidate, slot_count);
                let all_slots_are_safe = cache_values.iter_mut().all(|(name, cached)| {
                    matches!(cached, ParameterCacheValue::Exact(_))
                        || cached.validate_slot_use(candidate_uses.get(name.as_str()))
                });
                drop(candidate_uses);
                if !all_slots_are_safe {
                    return false;
                }
                if slot_count == 0 {
                    // No markers remain and regexes are already validated at
                    // planning time, so comparing directly avoids cloning.
                    return candidate == &actual;
                }
                let mut rebound = candidate.clone();
                bind_logical_plan(&mut rebound, BindingAction::Execute(parameters)).is_ok()
                    && rebound == actual
            });
        if let Some(candidate) = candidate {
            candidate
        } else {
            cache_values = parameters
                .iter()
                .map(|(name, value)| (name.clone(), ParameterCacheValue::Exact(value.clone())))
                .collect();
            slot_count = 0;
            actual
        }
    };
    Ok(ParameterizedLogicalPlan {
        logical: Arc::new(logical),
        cache_key: Arc::new(PlanParameterCacheKey {
            values: cache_values,
        }),
        slot_count,
    })
}

/// Prove a complete binding wave before trying individual parameters. Some
/// syntactic positions (for example LIMIT) cannot accept markers; those retain
/// the conservative per-parameter path below. Exact values and omissions are
/// checked together by rebinding the completed template to the actual plan.
fn parameterize_together(
    statement: &cypher::Statement,
    parameters: &BTreeMap<String, Value>,
    actual: &LogicalPlan,
    folded_parameters: &BTreeSet<String>,
) -> Option<ParameterizedLogicalPlan> {
    let mut template_parameters = parameters
        .iter()
        .map(|(name, value)| {
            (
                name.clone(),
                if folded_parameters.contains(name) {
                    value.clone()
                } else {
                    parameter_marker(name, value, &[])
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    let marked = plan_parameter_bindings(statement, &template_parameters).ok()?;
    let expected_slots = parameters.len().saturating_sub(folded_parameters.len());
    let mut values = BTreeMap::new();
    let mut slot_count = 0;
    let mut changed = false;
    {
        let marked_uses = collect_marker_uses(&marked, expected_slots);
        // Iterate `parameters` (BTreeMap) in deterministic order so cache keys,
        // slot counts, and re-planning inputs stay bit-identical.
        for (name, value) in parameters {
            let marker_use = marked_uses.get(name.as_str());
            match marker_use {
                marker_use @ (MarkerUse::Safe | MarkerUse::SafeCase) => {
                    values.insert(name.clone(), marker_use.cache_value(value));
                    slot_count += 1;
                }
                MarkerUse::None if folded_parameters.contains(name) => {
                    // Predicate binding erased these markers. Preserve the exact
                    // inputs even when other occurrences could remain slots.
                    template_parameters.insert(name.clone(), value.clone());
                    values.insert(name.clone(), ParameterCacheValue::Exact(value.clone()));
                    changed = true;
                }
                MarkerUse::None => {
                    template_parameters.remove(name);
                    changed = true;
                }
                MarkerUse::Unsafe => {
                    template_parameters.insert(name.clone(), value.clone());
                    values.insert(name.clone(), ParameterCacheValue::Exact(value.clone()));
                    changed = true;
                }
            }
        }
    }
    let logical = if changed {
        let logical = plan_parameter_bindings(statement, &template_parameters).ok()?;
        let logical_uses = collect_marker_uses(&logical, slot_count);
        // Restoring exact inputs must not turn a previously safe marker into a
        // value-dependent specialized expression.
        if !values.iter_mut().all(|(name, value)| {
            matches!(value, ParameterCacheValue::Exact(_))
                || value.validate_slot_use(logical_uses.get(name.as_str()))
        }) {
            return None;
        }
        logical
    } else {
        // Every non-exact entry in `values` was already classified from
        // `marked_uses` on this exact plan tree.
        marked
    };
    if slot_count == 0 {
        // No markers remain and regexes are already validated at planning time,
        // so comparing directly avoids cloning the whole logical plan.
        if &logical != actual {
            return None;
        }
    } else {
        let mut rebound = logical.clone();
        bind_logical_plan(&mut rebound, BindingAction::Execute(parameters)).ok()?;
        if &rebound != actual {
            return None;
        }
    }
    Some(ParameterizedLogicalPlan {
        logical: Arc::new(logical),
        cache_key: Arc::new(PlanParameterCacheKey { values }),
        slot_count,
    })
}

/// Binding folds these predicate inputs before their markers can reach the
/// logical plan. Another use (notably simple CASE) may still retain a marker;
/// logical marker presence therefore cannot prove the input's whole domain.
fn folded_predicate_parameters(statement: &cypher::Statement) -> BTreeSet<String> {
    fn collect_value(value: &cypher::ValueExpression, exact: &mut BTreeSet<String>) {
        match &value.kind {
            cypher::ValueExpressionKind::Parameter(name) => {
                exact.insert(name.clone());
            }
            cypher::ValueExpressionKind::List(values) => {
                for item in values {
                    collect_value(item, exact);
                }
            }
            cypher::ValueExpressionKind::Timestamp(inner)
            | cypher::ValueExpressionKind::Conversion {
                argument: inner, ..
            } => collect_value(inner, exact),
            // Temporal calls are evaluated while binding: like `timestamp()`,
            // their inputs are folded and must be exact cache keys.
            cypher::ValueExpressionKind::Temporal { arguments, .. } => {
                for argument in arguments {
                    collect_value(argument, exact);
                }
            }
            cypher::ValueExpressionKind::Map(entries) => {
                for value in entries.values() {
                    collect_value(value, exact);
                }
            }
            cypher::ValueExpressionKind::Literal(_)
            | cypher::ValueExpressionKind::Binding(_)
            | cypher::ValueExpressionKind::BindingProperty { .. }
            | cypher::ValueExpressionKind::BindingIndex { .. }
            | cypher::ValueExpressionKind::CurrentTimestamp => {}
        }
    }
    fn collect_temporal_scalar(scalar: &cypher::ScalarExpression, exact: &mut BTreeSet<String>) {
        use cypher::ScalarExpressionKind as S;
        match &scalar.kind {
            S::TemporalFunction { arguments, .. } => {
                for argument in arguments {
                    collect_scalar_params(argument, exact);
                }
            }
            S::PropertyAccess { expression, .. } => collect_temporal_scalar(expression, exact),
            S::Binary { left, right, .. } => {
                collect_temporal_scalar(left, exact);
                collect_temporal_scalar(right, exact);
            }
            S::MapLiteral(entries) => {
                for (_, value) in entries {
                    collect_temporal_scalar(value, exact);
                }
            }
            _ => {}
        }
    }
    fn collect_scalar_params(scalar: &cypher::ScalarExpression, exact: &mut BTreeSet<String>) {
        use cypher::ScalarExpressionKind as S;
        match &scalar.kind {
            S::Value(value) => collect_value(value, exact),
            S::TemporalFunction { arguments, .. } => {
                for argument in arguments {
                    collect_scalar_params(argument, exact);
                }
            }
            S::PropertyAccess { expression, .. } => collect_scalar_params(expression, exact),
            S::Binary { left, right, .. } => {
                collect_scalar_params(left, exact);
                collect_scalar_params(right, exact);
            }
            S::MapLiteral(entries) => {
                for (_, value) in entries {
                    collect_scalar_params(value, exact);
                }
            }
            S::List(items) => {
                for item in items {
                    collect_scalar_params(item, exact);
                }
            }
            _ => {}
        }
    }
    fn collect_predicate(predicate: &cypher::PropertyPredicate, exact: &mut BTreeSet<String>) {
        use cypher::PropertyPredicate as P;
        match predicate {
            P::And(items) | P::Or(items) => {
                for item in items {
                    collect_predicate(item, exact);
                }
            }
            P::Not(inner) => collect_predicate(inner, exact),
            P::ParameterEq { left, right } | P::ParameterNotEq { left, right } => {
                exact.insert(left.clone());
                collect_value(right, exact);
            }
            P::ExpressionRegexMatch { pattern, .. } | P::RegexMatch { pattern, .. } => {
                collect_value(pattern, exact);
            }
            P::ExpressionEq { expression, value }
            | P::ExpressionCompare {
                expression, value, ..
            } => {
                collect_temporal_scalar(expression, exact);
                collect_temporal_scalar(value, exact);
            }
            P::RelationshipExists { .. }
            | P::BoundRelationshipExists { .. }
            | P::IdEq { .. }
            | P::IdNotEq { .. }
            | P::IdCompare { .. }
            | P::IdIn { .. }
            | P::Eq { .. }
            | P::NotEq { .. }
            | P::Compare { .. }
            | P::ExpressionNotEq { .. }
            | P::ExpressionContains { .. }
            | P::ExpressionIn { .. }
            | P::ListContains { .. }
            | P::ListContainsLower { .. }
            | P::Contains { .. }
            | P::StartsWith { .. }
            | P::EndsWith { .. }
            // Nullness is already fixed by the complete parameter shape.
            | P::ParameterIsNull { .. }
            | P::ParameterIsNotNull { .. }
            | P::IsNull { .. }
            | P::IsNotNull { .. }
            | P::In { .. } => {}
        }
    }
    fn pipeline(query: &cypher::QueryPipeline, exact: &mut BTreeSet<String>) {
        for clause in &query.clauses {
            if let cypher::ClauseKind::Match { patterns, .. } = &clause.kind {
                for pattern in patterns {
                    for step in &pattern.steps {
                        if let Some(hop_predicate) = &step.relationship.predicate {
                            collect_predicate(&hop_predicate.kind, exact);
                        }
                    }
                }
            }
            let condition = match &clause.kind {
                cypher::ClauseKind::Match { predicate, .. } => predicate.as_ref(),
                cypher::ClauseKind::With(projection) | cypher::ClauseKind::Return(projection) => {
                    projection.predicate.as_ref()
                }
                _ => None,
            };
            if let Some(condition) = condition {
                collect_predicate(&condition.kind, exact);
            }
        }
    }
    let mut exact = BTreeSet::new();
    match statement {
        cypher::Statement::UnionAll(branches) => {
            for branch in branches {
                pipeline(branch, &mut exact);
            }
        }
        cypher::Statement::Pipeline(query) | cypher::Statement::UnwindMutation(query) => {
            pipeline(query, &mut exact)
        }
        cypher::Statement::CypherQuery(query) => {
            return folded_predicate_parameters(&query.statement)
        }
        cypher::Statement::Explain(explain) => {
            return folded_predicate_parameters(&explain.statement)
        }
        cypher::Statement::ProjectGraph(query) => {
            for condition in query.relationship_predicates.values() {
                collect_predicate(condition, &mut exact);
            }
        }
        _ => {}
    }
    exact
}

/// Creates internal parameter markers for a list whose shape is part of a
/// cached plan while its values are bound for every execution.
///
/// The caller must include `Value::List(values.to_vec())` under `name` when
/// calling `bind_physical_plan_parameters`.
pub fn parameterize_value_list(name: &str, values: &[Value]) -> Vec<Value> {
    match parameter_marker(name, &Value::List(values.to_vec()), &[]) {
        Value::List(markers) => markers,
        _ => unreachable!("list parameterization always produces a list"),
    }
}

pub fn bind_physical_plan_parameters(
    template: &PhysicalPlan,
    parameters: &BTreeMap<String, Value>,
    has_slots: bool,
) -> Result<PhysicalPlan> {
    let mut plan = template.clone();
    if has_slots {
        bind_physical_plan(&mut plan, BindingAction::Execute(parameters))?;
    }
    Ok(plan)
}

/// Resolves a borrowed cost input from the same template as the physical plan.
/// Keep marker interpretation here so planning never reconstructs its encoding.
#[doc(hidden)]
pub fn resolve_plan_template_value<'a>(
    template: &'a Value,
    parameters: &'a BTreeMap<String, Value>,
    has_slots: bool,
) -> Result<&'a Value> {
    if has_slots && let Some((name, path)) = marker_name_and_path(template) {
        return resolve_parameter_marker(parameters, name, path);
    }
    Ok(template)
}

/// Returns scalar type proofs using the same private marker owner as binding.
/// The caller must use a parameterized plan whose cache key retains value shapes.
#[doc(hidden)]
pub fn parameter_scalar_types(
    plan: &ParameterizedLogicalPlan,
    parameters: &BTreeMap<String, Value>,
) -> BTreeMap<Value, hawdb_core::PropertyType> {
    fn visit(
        name: &str,
        value: &Value,
        path: &mut Vec<usize>,
        output: &mut BTreeMap<Value, hawdb_core::PropertyType>,
    ) {
        use hawdb_core::PropertyType;
        if let Value::List(values) = value {
            for (index, value) in values.iter().enumerate() {
                path.push(index);
                visit(name, value, path, output);
                path.pop();
            }
        } else {
            let kind = match value {
                Value::Int(_) => PropertyType::Int,
                Value::String(_) => PropertyType::String,
                Value::Bool(_) => PropertyType::Bool,
                _ => return,
            };
            output.insert(parameter_marker(name, value, path), kind);
        }
    }
    let mut output = BTreeMap::new();
    for name in plan.cache_key.values.keys() {
        if let Some(value) = parameters.get(name) {
            visit(name, value, &mut Vec::new(), &mut output);
        }
    }
    output
}

/// Bounded marker bindings used only for value-sensitive cost estimates.
/// The ordinary proven template still owns executable parameter rebinding.
#[doc(hidden)]
pub fn parameter_statistics_values(
    plan: &ParameterizedLogicalPlan,
    parameters: &BTreeMap<String, Value>,
) -> Option<BTreeMap<Value, Value>> {
    use hawdb_core::RetainedHeapBytes;
    const MAX_BYTES: usize = 64 * 1024;
    const MAX_VALUES: usize = 256;
    fn visit(
        name: &str,
        value: &Value,
        path: &mut Vec<usize>,
        output: &mut BTreeMap<Value, Value>,
        bytes: &mut usize,
    ) -> Option<()> {
        if let Value::List(values) = value {
            for (index, value) in values.iter().enumerate() {
                path.push(index);
                visit(name, value, path, output, bytes)?;
                path.pop();
            }
        } else if matches!(
            value,
            Value::Null
                | Value::Bool(_)
                | Value::Int(_)
                | Value::Float(_)
                | Value::String(_)
                | Value::Uuid(_)
                | Value::Date(_)
                | Value::LocalTime(_)
                | Value::LocalDateTime(_)
                | Value::DateTime(_)
        ) {
            if output.len() >= MAX_VALUES {
                return None;
            }
            let marker = parameter_marker(name, value, path);
            let charge = value
                .retained_heap_bytes()?
                .checked_add(marker.retained_heap_bytes()?)?
                .checked_add(192)?;
            *bytes = bytes.checked_add(charge)?;
            if *bytes > MAX_BYTES {
                return None;
            }
            output.insert(marker, value.clone());
        }
        Some(())
    }
    if plan.slot_count() == 0 {
        return Some(BTreeMap::new());
    }
    let mut output = BTreeMap::new();
    let mut bytes = 0;
    for name in plan.cache_key.values.keys() {
        if let Some(value) = parameters.get(name) {
            visit(name, value, &mut Vec::new(), &mut output, &mut bytes)?;
        }
    }
    Some(output)
}

fn parameter_value_shape(value: &Value) -> ParameterValueShape {
    match value {
        Value::Null => ParameterValueShape::Null,
        Value::Bool(_) => ParameterValueShape::Bool,
        Value::Int(_) => ParameterValueShape::Int,
        Value::Float(_) => ParameterValueShape::Float,
        Value::Decimal(value) => ParameterValueShape::Decimal(value.decimal_type()),
        Value::String(_) => ParameterValueShape::String,
        Value::Binary(_) => ParameterValueShape::Binary,
        Value::Vector(value) => ParameterValueShape::Vector(value.dimension()),
        Value::Uuid(_) => ParameterValueShape::Uuid,
        Value::Date(_) => ParameterValueShape::Date,
        Value::LocalTime(_) => ParameterValueShape::LocalTime,
        Value::LocalDateTime(_) => ParameterValueShape::LocalDateTime,
        Value::DateTime(_) => ParameterValueShape::DateTime,
        Value::Duration(_) => ParameterValueShape::Duration,
        Value::List(values) => {
            ParameterValueShape::List(values.iter().map(parameter_value_shape).collect())
        }
        Value::Map(values) => ParameterValueShape::Map(
            values
                .iter()
                .map(|(key, value)| (key.clone(), parameter_value_shape(value)))
                .collect(),
        ),
    }
}

fn parameter_marker(name: &str, value: &Value, path: &[usize]) -> Value {
    let mut scratch = path.to_vec();
    parameter_marker_inner(name, value, &mut scratch)
}

fn parameter_marker_inner(name: &str, value: &Value, path: &mut Vec<usize>) -> Value {
    match value {
        Value::List(values) => Value::List(
            values
                .iter()
                .enumerate()
                .map(|(index, value)| {
                    path.push(index);
                    let marker = parameter_marker_inner(name, value, path);
                    path.pop();
                    marker
                })
                .collect(),
        ),
        _ => Value::Map(BTreeMap::from([
            (
                PARAMETER_SLOT_NAME_KEY.to_string(),
                Value::String(name.to_string()),
            ),
            (
                PARAMETER_SLOT_PATH_KEY.to_string(),
                Value::List(path.iter().map(|index| Value::Int(*index as i64)).collect()),
            ),
        ])),
    }
}

fn marker_name_and_path(value: &Value) -> Option<(&str, &[Value])> {
    let Value::Map(values) = value else {
        return None;
    };
    if values.len() != 2 {
        return None;
    }
    let Value::String(name) = values.get(PARAMETER_SLOT_NAME_KEY)? else {
        return None;
    };
    let Value::List(path) = values.get(PARAMETER_SLOT_PATH_KEY)? else {
        return None;
    };
    if !path
        .iter()
        .all(|index| matches!(index, Value::Int(index) if *index >= 0 && usize::try_from(*index).is_ok()))
    {
        return None;
    }
    Some((name, path.as_slice()))
}

fn value_contains_any_marker(value: &Value) -> bool {
    if marker_name_and_path(value).is_some() {
        return true;
    }
    match value {
        Value::List(values) => values.iter().any(value_contains_any_marker),
        Value::Map(values) => values.values().any(value_contains_any_marker),
        _ => false,
    }
}

const INLINE_MARKER_USES: usize = 8;

/// Small-buffer map for single-pass marker classification. Queries with up to
/// [`INLINE_MARKER_USES`] distinct parameter markers stay allocation-free;
/// larger cohorts spill to a `HashMap` to preserve `O(P + |Plan|)` scaling.
enum MarkerUses<'a> {
    Inline {
        entries: [(&'a str, MarkerUse); INLINE_MARKER_USES],
        len: usize,
    },
    Map(HashMap<&'a str, MarkerUse>),
}

impl<'a> MarkerUses<'a> {
    fn new(capacity_hint: usize) -> Self {
        if capacity_hint > INLINE_MARKER_USES {
            Self::Map(HashMap::with_capacity(capacity_hint))
        } else {
            Self::Inline {
                entries: [("", MarkerUse::None); INLINE_MARKER_USES],
                len: 0,
            }
        }
    }

    fn record(&mut self, name: &'a str, marker_use: MarkerUse) {
        match self {
            Self::Inline { entries, len } => {
                for (existing_name, existing_use) in &mut entries[..*len] {
                    if *existing_name == name {
                        *existing_use = existing_use.combine(marker_use);
                        return;
                    }
                }
                if *len < INLINE_MARKER_USES {
                    entries[*len] = (name, marker_use);
                    *len += 1;
                    return;
                }
                let mut map = HashMap::with_capacity(INLINE_MARKER_USES * 2);
                for (existing_name, existing_use) in &entries[..*len] {
                    map.insert(*existing_name, *existing_use);
                }
                map.insert(name, marker_use);
                *self = Self::Map(map);
            }
            Self::Map(map) => {
                map.entry(name)
                    .and_modify(|existing| *existing = existing.combine(marker_use))
                    .or_insert(marker_use);
            }
        }
    }

    fn get(&self, name: &str) -> MarkerUse {
        match self {
            Self::Inline { entries, len } => entries[..*len]
                .iter()
                .find(|(existing_name, _)| *existing_name == name)
                .map_or(MarkerUse::None, |(_, marker_use)| *marker_use),
            Self::Map(map) => map.get(name).copied().unwrap_or(MarkerUse::None),
        }
    }
}

fn collect_value_markers<'a>(value: &'a Value, marker_use: MarkerUse, uses: &mut MarkerUses<'a>) {
    if let Some((name, _)) = marker_name_and_path(value) {
        uses.record(name, marker_use);
        return;
    }
    match value {
        Value::List(values) => {
            for value in values {
                collect_value_markers(value, marker_use, uses);
            }
        }
        Value::Map(values) => {
            for value in values.values() {
                collect_value_markers(value, marker_use, uses);
            }
        }
        _ => {}
    }
}

fn collect_values_markers<'a>(
    values: impl IntoIterator<Item = &'a Value>,
    marker_use: MarkerUse,
    uses: &mut MarkerUses<'a>,
) {
    for value in values {
        collect_value_markers(value, marker_use, uses);
    }
}

fn collect_program_markers<'a>(
    program: &'a hawdb_plan_cypher::GraphMatchProgram,
    force_unsafe: bool,
    uses: &mut MarkerUses<'a>,
) {
    let value_use = if force_unsafe {
        MarkerUse::Unsafe
    } else {
        MarkerUse::Safe
    };
    for step in &program.steps {
        let node = match step {
            GraphMatchStep::Node(node) => node,
            GraphMatchStep::Expand {
                target,
                properties,
                hop_predicate,
                ..
            } => {
                collect_values_markers(properties.values(), value_use, uses);
                if let Some(hop_predicate) = hop_predicate {
                    collect_predicate_markers(hop_predicate, force_unsafe, uses);
                }
                target
            }
            // Hop bounds and types are literals; endpoints are Node steps.
            GraphMatchStep::ShortestPath(_) => continue,
        };
        collect_values_markers(node.properties.values(), value_use, uses);
    }
    if let Some(predicate) = &program.predicate {
        collect_predicate_markers(predicate, force_unsafe, uses);
    }
    for branch in &program.seeded_union {
        collect_program_markers(branch, force_unsafe, uses);
    }
}

/// Single-pass marker classifier over a logical plan. Equivalent to calling
/// per-name classification for every parameter name and combining uses under
/// the commutative join-semilattice `None < Safe < SafeCase < Unsafe`.
fn collect_marker_uses(plan: &LogicalPlan, capacity_hint: usize) -> MarkerUses<'_> {
    let mut uses = MarkerUses::new(capacity_hint);
    collect_logical_plan_markers(plan, &mut uses);
    uses
}

fn collect_logical_plan_markers<'a>(plan: &'a LogicalPlan, uses: &mut MarkerUses<'a>) {
    match plan {
        LogicalPlan::Unwind { rows, .. } => {
            collect_values_markers(rows, MarkerUse::Safe, uses);
        }
        LogicalPlan::UnwindRows {
            expression, input, ..
        } => {
            collect_projection_expression_markers(expression, true, true, uses);
            collect_logical_plan_markers(input, uses);
        }
        LogicalPlan::NodeScan { .. } | LogicalPlan::ThreadRepairStats { .. } => {}
        LogicalPlan::UnionAll { left, right }
        | LogicalPlan::NodeCartesianProduct { left, right } => {
            collect_logical_plan_markers(left, uses);
            collect_logical_plan_markers(right, uses);
        }
        LogicalPlan::GraphMatch { program, input } => {
            if let Some(input) = input {
                collect_logical_plan_markers(input, uses);
            }
            collect_program_markers(program, false, uses);
        }
        LogicalPlan::NodeColumnLookup {
            input,
            node_visibility_predicate,
            ..
        } => {
            if let Some(predicate) = node_visibility_predicate {
                collect_predicate_markers(predicate, false, uses);
            }
            collect_logical_plan_markers(input, uses);
        }
        LogicalPlan::Distinct { input } | LogicalPlan::Limit { input, .. } => {
            collect_logical_plan_markers(input, uses);
        }
        LogicalPlan::Expand {
            rel_properties,
            input,
            ..
        } => {
            collect_values_markers(rel_properties.values(), MarkerUse::Safe, uses);
            collect_logical_plan_markers(input, uses);
        }
        LogicalPlan::OptionalDegree {
            rel_properties,
            target_properties,
            input,
            ..
        } => {
            collect_values_markers(rel_properties.values(), MarkerUse::Safe, uses);
            collect_values_markers(target_properties.values(), MarkerUse::Safe, uses);
            collect_logical_plan_markers(input, uses);
        }
        LogicalPlan::OptionalRelationshipCountSum {
            properties, legs, ..
        } => {
            collect_values_markers(properties.values(), MarkerUse::Safe, uses);
            for leg in legs {
                if let Some(RelationshipCountFilter::PropertyNotEqOrEmpty { value, .. }) =
                    &leg.filter
                {
                    collect_value_markers(value, MarkerUse::Safe, uses);
                }
            }
        }
        LogicalPlan::Filter {
            predicate, input, ..
        } => {
            collect_predicate_markers(predicate, false, uses);
            collect_logical_plan_markers(input, uses);
        }
        LogicalPlan::Project { items, input } => {
            collect_projections_markers(items, false, uses);
            collect_logical_plan_markers(input, uses);
        }
        LogicalPlan::Aggregate {
            group_keys,
            items,
            input,
            ..
        } => {
            collect_projections_markers(group_keys, false, uses);
            collect_aggregations_markers(items, uses);
            collect_logical_plan_markers(input, uses);
        }
        LogicalPlan::Sort { items, input } => {
            for item in items {
                collect_sort_item_markers(item, uses);
            }
            collect_logical_plan_markers(input, uses);
        }
        LogicalPlan::ShortestPath {
            source_id,
            source_visibility_predicate,
            target_id,
            target_visibility_predicate,
            ..
        } => {
            collect_values_markers([source_id, target_id], MarkerUse::Unsafe, uses);
            for predicate in [source_visibility_predicate, target_visibility_predicate]
                .into_iter()
                .flatten()
            {
                collect_predicate_markers(predicate, false, uses);
            }
        }
        LogicalPlan::VectorIndexSearch(scan) => {
            if let Some(predicate) = &scan.node_visibility_predicate {
                collect_predicate_markers(predicate, false, uses);
            }
            if let Some(input) = &scan.input {
                collect_logical_plan_markers(input, uses);
            }
        }
        LogicalPlan::GraphAlgorithmOutput(output) => {
            if let Some(predicate) = &output.node_visibility_predicate {
                collect_predicate_markers(predicate, false, uses);
            }
        }
        LogicalPlan::GraphAlgorithm {
            node_visibility_predicate,
            ..
        }
        | LogicalPlan::GraphSeed {
            node_visibility_predicate,
            ..
        } => {
            if let Some(predicate) = node_visibility_predicate {
                collect_predicate_markers(predicate, false, uses);
            }
        }
        _ => {}
    }
}

fn collect_predicate_markers<'a>(
    predicate: &'a Predicate,
    force_unsafe: bool,
    uses: &mut MarkerUses<'a>,
) {
    let safe_value_use = if force_unsafe {
        MarkerUse::Unsafe
    } else {
        MarkerUse::Safe
    };
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => {
            for predicate in predicates {
                collect_predicate_markers(predicate, force_unsafe, uses);
            }
        }
        Predicate::Not(predicate) => collect_predicate_markers(predicate, force_unsafe, uses),
        Predicate::PropertyEq { value, .. } | Predicate::PropertyNotEq { value, .. } => {
            collect_value_markers(value, safe_value_use, uses);
        }
        Predicate::PropertyIn { values, .. } => {
            collect_values_markers(values, safe_value_use, uses);
        }
        Predicate::IdEq { value, .. }
        | Predicate::IdNotEq { value, .. }
        | Predicate::IdCompare { value, .. }
        | Predicate::PropertyCompare { value, .. }
        | Predicate::PropertyListContains { value, .. } => {
            collect_value_markers(value, MarkerUse::Unsafe, uses);
        }
        Predicate::IdIn { values, .. } => {
            collect_values_markers(values, MarkerUse::Unsafe, uses);
        }
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionContains { expression, value } => {
            collect_projection_expression_markers(expression, false, !force_unsafe, uses);
            collect_projection_expression_markers(value, false, !force_unsafe, uses);
        }
        Predicate::ExpressionRegexMatch { expression, .. } => {
            collect_projection_expression_markers(expression, false, !force_unsafe, uses);
        }
        Predicate::ExpressionIn { expression, values } => {
            collect_projection_expression_markers(expression, false, !force_unsafe, uses);
            collect_values_markers(values, safe_value_use, uses);
        }
        Predicate::ExpressionCompare {
            expression, value, ..
        } => {
            collect_projection_expression_markers(expression, false, !force_unsafe, uses);
            collect_projection_expression_markers(value, false, !force_unsafe, uses);
        }
        _ => {}
    }
}

fn collect_projections_markers<'a>(
    projections: &'a [Projection],
    safe: bool,
    uses: &mut MarkerUses<'a>,
) {
    for projection in projections {
        collect_projection_expression_markers(&projection.expression, safe, true, uses);
    }
}

fn collect_aggregations_markers<'a>(items: &'a [Aggregation], uses: &mut MarkerUses<'a>) {
    for item in items {
        if let AggregateTarget::Expression(expression) = &item.target {
            collect_projection_expression_markers(expression, false, true, uses);
        }
    }
}

fn collect_sort_item_markers<'a>(item: &'a SortItem, uses: &mut MarkerUses<'a>) {
    if let SortKey::Expression(expression) = &item.key {
        collect_projection_expression_markers(expression, false, true, uses);
    }
}

fn collect_projection_expression_markers<'a>(
    expression: &'a ProjectionExpression,
    safe: bool,
    allow_safe_case: bool,
    uses: &mut MarkerUses<'a>,
) {
    let leaf_use = if safe {
        MarkerUse::Safe
    } else {
        MarkerUse::Unsafe
    };
    if let ProjectionExpression::Case {
        operand: Some(operand),
        branches,
        otherwise,
    } = expression
        && matches!(
            operand.as_ref(),
            ProjectionExpression::Property { .. } | ProjectionExpression::Column(_)
        )
        && branches.iter().all(|(condition, result)| {
            matches!(condition, ProjectionExpression::Literal(_))
                && matches!(result, ProjectionExpression::Literal(_))
        })
        && otherwise
            .as_deref()
            .is_none_or(|value| matches!(value, ProjectionExpression::Literal(_)))
    {
        // Simple CASE with literal branches has no value-driven planner
        // specialization. Binding changes values, never its branch structure.
        // Preserve parent `!safe` demotion when nested inside an unsafe parent.
        let case_use = if allow_safe_case {
            MarkerUse::SafeCase
        } else {
            MarkerUse::Unsafe
        };
        collect_values_markers(
            branches
                .iter()
                .flat_map(|(condition, result)| [condition, result])
                .chain(otherwise.iter().map(Box::as_ref))
                .filter_map(|value| match value {
                    ProjectionExpression::Literal(value) => Some(value),
                    _ => None,
                }),
            case_use,
            uses,
        );
        return;
    }
    match expression {
        ProjectionExpression::Case {
            operand,
            branches,
            otherwise,
        } => {
            if let Some(operand) = operand {
                collect_projection_expression_markers(operand, safe, safe, uses);
            }
            for (condition, result) in branches {
                collect_projection_expression_markers(condition, safe, safe, uses);
                collect_projection_expression_markers(result, safe, safe, uses);
            }
            if let Some(otherwise) = otherwise {
                collect_projection_expression_markers(otherwise, safe, safe, uses);
            }
        }
        ProjectionExpression::VectorDistance { left, right, .. }
        | ProjectionExpression::Binary { left, right, .. } => {
            collect_projection_expression_markers(left, safe, safe, uses);
            collect_projection_expression_markers(right, safe, safe, uses);
        }
        ProjectionExpression::Not(expression)
        | ProjectionExpression::IsNull { expression, .. }
        | ProjectionExpression::PropertyAccess { expression, .. }
        | ProjectionExpression::Conversion {
            argument: expression,
            ..
        }
        | ProjectionExpression::NumericFunction {
            argument: expression,
            ..
        } => collect_projection_expression_markers(expression, safe, safe, uses),
        ProjectionExpression::ListFunction { arguments, .. }
        | ProjectionExpression::StringFunction { arguments, .. }
        | ProjectionExpression::TemporalFunction { arguments, .. }
        | ProjectionExpression::List(arguments) => {
            for argument in arguments {
                collect_projection_expression_markers(argument, safe, safe, uses);
            }
        }
        ProjectionExpression::ListComprehension(comprehension) => {
            collect_projection_expression_markers(&comprehension.list, safe, safe, uses);
            if let Some(predicate) = &comprehension.predicate {
                collect_projection_expression_markers(predicate, safe, safe, uses);
            }
            if let Some(projection) = &comprehension.projection {
                collect_projection_expression_markers(projection, safe, safe, uses);
            }
        }
        ProjectionExpression::ListQuantifier(quantifier) => {
            collect_projection_expression_markers(&quantifier.list, safe, safe, uses);
            collect_projection_expression_markers(&quantifier.predicate, safe, safe, uses);
        }
        ProjectionExpression::ListIndex { list, index } => {
            collect_projection_expression_markers(list, safe, safe, uses);
            collect_projection_expression_markers(index, safe, safe, uses);
        }
        ProjectionExpression::Reduce(reduce) => {
            collect_projection_expression_markers(&reduce.initial, safe, safe, uses);
            collect_projection_expression_markers(&reduce.list, safe, safe, uses);
            collect_projection_expression_markers(&reduce.expression, safe, safe, uses);
        }
        ProjectionExpression::ListSlice { list, start, end } => {
            collect_projection_expression_markers(list, safe, safe, uses);
            if let Some(start) = start {
                collect_projection_expression_markers(start, safe, safe, uses);
            }
            if let Some(end) = end {
                collect_projection_expression_markers(end, safe, safe, uses);
            }
        }
        ProjectionExpression::MapLiteral(entries) => {
            for (_, value) in entries {
                collect_projection_expression_markers(value, safe, safe, uses);
            }
        }
        ProjectionExpression::RelationshipValueEndpoint {
            relationship,
            visibility,
            ..
        } => {
            if let Some(visibility) = visibility {
                collect_predicate_markers(visibility, !safe, uses);
            }
            collect_projection_expression_markers(relationship, safe, safe, uses);
        }
        ProjectionExpression::Pattern(pattern) => {
            for program in pattern.programs() {
                collect_program_markers(program, !safe, uses);
            }
            for child in pattern.expressions() {
                collect_projection_expression_markers(child, safe, safe, uses);
            }
        }

        ProjectionExpression::Literal(value) => collect_value_markers(value, leaf_use, uses),
        ProjectionExpression::Coalesce(expressions) => {
            for expression in expressions {
                collect_projection_expression_markers(expression, safe, safe, uses);
            }
        }
        ProjectionExpression::Left { expression, .. }
        | ProjectionExpression::Lower(expression)
        | ProjectionExpression::JsonValue { expression, .. }
        | ProjectionExpression::JsonString { expression, .. } => {
            collect_projection_expression_markers(expression, safe, safe, uses);
        }
        ProjectionExpression::DefaultIfNullOrEq { empty, default, .. }
        | ProjectionExpression::ColumnDefaultIfNullOrEq { empty, default, .. } => {
            collect_values_markers([empty, default], leaf_use, uses);
        }
        ProjectionExpression::DefaultIfNull { default, .. }
        | ProjectionExpression::CaseLowerPropertyDefault { default, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { default, .. } => {
            collect_value_markers(default, leaf_use, uses);
        }
        ProjectionExpression::CasePropertyNotNullOrEq {
            empty,
            non_empty,
            null_or_empty,
            ..
        }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq {
            empty,
            non_empty,
            null_or_empty,
            ..
        } => {
            collect_values_markers([empty, non_empty, null_or_empty], leaf_use, uses);
        }
        ProjectionExpression::CasePropertyEqualsRank {
            branches, default, ..
        } => {
            collect_values_markers(
                branches
                    .iter()
                    .flat_map(|(left, right)| [left, right])
                    .chain([default]),
                leaf_use,
                uses,
            );
        }
        ProjectionExpression::CaseCoalesceDifferenceFloorZero { terms, .. } => {
            collect_values_markers(terms.iter().map(|term| &term.default), leaf_use, uses);
        }
        ProjectionExpression::CaseEntitySearchRank(expression) => {
            collect_values_markers(
                [
                    &expression.raw_query,
                    &expression.normalized_query,
                    &expression.raw_input,
                    &expression.exact_rank,
                    &expression.alias_rank,
                    &expression.fallback_rank,
                ],
                leaf_use,
                uses,
            );
        }
        ProjectionExpression::CaseColumnSearchRank(expression) => {
            collect_values_markers(
                [
                    &expression.raw_query,
                    &expression.normalized_query,
                    &expression.exact_rank,
                    &expression.contains_rank,
                    &expression.fallback_rank,
                ],
                leaf_use,
                uses,
            );
        }
        _ => {}
    }
}

#[cfg(test)]
fn marker_use_in_logical_plan(plan: &LogicalPlan, name: &str) -> MarkerUse {
    collect_marker_uses(plan, 0).get(name)
}

#[derive(Clone, Copy)]
enum BindingAction<'a> {
    Execute(&'a BTreeMap<String, Value>),
    PrepareRegex,
    RetainRegex(&'a std::cell::Cell<bool>),
}

/// Retain validated pattern sources without compiled automata in a cache owner.
/// Returns whether execution binding must prepare regex state, even without slots.
#[doc(hidden)]
pub fn prepare_physical_plan_for_cache(plan: &mut PhysicalPlan) -> Result<bool> {
    let found = std::cell::Cell::new(false);
    bind_physical_plan(plan, BindingAction::RetainRegex(&found))?;
    Ok(found.get())
}

/// Prepare only source-backed regex state in an execution clone. Literal values
/// are left untouched when the template has no actual parameter slots.
#[doc(hidden)]
pub fn prepare_physical_regexes_for_execution(plan: &mut PhysicalPlan) -> Result<()> {
    bind_physical_plan(plan, BindingAction::PrepareRegex)
}

fn bind_physical_plan(plan: &mut PhysicalPlan, parameters: BindingAction<'_>) -> Result<()> {
    match plan {
        PhysicalPlan::VectorIndexScan(scan) => {
            bind_optional_predicate(&mut scan.node_visibility_predicate, parameters)?;
            if let Some(input) = &mut scan.input {
                bind_physical_plan(input, parameters)?;
            }
        }
        PhysicalPlan::GraphAlgorithmOutput(output) => {
            bind_optional_predicate(&mut output.node_visibility_predicate, parameters)?
        }
        PhysicalPlan::GraphAlgorithm {
            node_visibility_predicate,
            ..
        }
        | PhysicalPlan::GraphSeedScan {
            node_visibility_predicate,
            ..
        } => bind_optional_predicate(node_visibility_predicate, parameters)?,
        PhysicalPlan::SourceSegmentScan { predicate, .. } => {
            bind_predicate(predicate, parameters)?;
        }
        PhysicalPlan::FilterExec { predicate, input } => {
            bind_predicate(predicate, parameters)?;
            bind_physical_plan(input, parameters)?;
        }
        PhysicalPlan::UnwindRowsExec {
            expression, input, ..
        } => {
            bind_projection_expression(expression, parameters)?;
            bind_physical_plan(input, parameters)?;
        }
        PhysicalPlan::NodeProjectionScanExec {
            access,
            predicate,
            items,
            ..
        } => {
            bind_node_projection_access(access, parameters)?;
            bind_optional_predicate(predicate, parameters)?;
            bind_projections(items, parameters)?;
        }
        PhysicalPlan::UnionAllExec { left, right }
        | PhysicalPlan::NodeCartesianProductExec { left, right }
        | PhysicalPlan::HashJoinExec { left, right, .. } => {
            bind_physical_plan(left, parameters)?;
            bind_physical_plan(right, parameters)?;
        }
        PhysicalPlan::GraphMatchExec { program, input } => {
            bind_program(program, parameters)?;
            if let Some(input) = input {
                bind_physical_plan(input, parameters)?;
            }
        }
        PhysicalPlan::NodeColumnLookupExec {
            input,
            node_visibility_predicate,
            ..
        } => {
            bind_optional_predicate(node_visibility_predicate, parameters)?;
            bind_physical_plan(input, parameters)?;
        }
        PhysicalPlan::AdjacencyExistsExec { input, .. }
        | PhysicalPlan::DistinctExec { input }
        | PhysicalPlan::ScoringRerankExec { input, .. }
        | PhysicalPlan::ScoringProgramExec { input, .. }
        | PhysicalPlan::HostScoringExec { input, .. }
        | PhysicalPlan::LimitExec { input, .. } => bind_physical_plan(input, parameters)?,
        PhysicalPlan::IndexNodeSeek { value, .. } => bind_value(value, parameters)?,
        PhysicalPlan::UnwindExec { rows: values, .. } | PhysicalPlan::PositionedUnwindExec { rows: values, .. }
        | PhysicalPlan::IndexNodeMultiSeek { values, .. } => {
            bind_values(values, parameters)?;
        }
        PhysicalPlan::IndexNodeUnionSeek { branches, .. } => {
            for branch in branches {
                bind_values(&mut branch.values, parameters)?;
            }
        }
        PhysicalPlan::IndexNodeCompositeSeek { predicates, .. } => {
            for (_, value) in predicates {
                bind_value(value, parameters)?;
            }
        }
        PhysicalPlan::IndexNodeCompositeRangeSeek { seek, .. } => {
            bind_composite_range_seek(seek, parameters)?;
        }
        PhysicalPlan::IndexNodeRangeSeek { lower, upper, .. } => {
            for (value, _) in lower.iter_mut().chain(upper.iter_mut()) {
                bind_value(value, parameters)?;
            }
        }
        PhysicalPlan::AdjacencyExpandExec {
            rel_properties,
            input,
            ..
        } => {
            bind_value_map(rel_properties, parameters)?;
            bind_physical_plan(input, parameters)?;
        }
        PhysicalPlan::RelationshipSeededNodeScan {
            rel_properties,
            rel_property_in,
            ..
        } => {
            bind_value_map(rel_properties, parameters)?;
            if let Some((_, values)) = rel_property_in {
                bind_values(values, parameters)?;
            }
        }
        PhysicalPlan::OptionalDegreeExec {
            rel_properties,
            target_properties,
            input,
            ..
        } => {
            bind_value_map(rel_properties, parameters)?;
            bind_value_map(target_properties, parameters)?;
            bind_physical_plan(input, parameters)?;
        }
        PhysicalPlan::OptionalRelationshipCountSumExec {
            properties, legs, ..
        } => {
            bind_value_map(properties, parameters)?;
            for leg in legs {
                if let Some(RelationshipCountFilter::PropertyNotEqOrEmpty { value, .. }) =
                    &mut leg.filter
                {
                    bind_value(value, parameters)?;
                }
            }
        }
        PhysicalPlan::ShortestPathExec {
            source_id,
            source_visibility_predicate,
            target_id,
            target_visibility_predicate,
            ..
        } => {
            bind_value(source_id, parameters)?;
            bind_optional_predicate(source_visibility_predicate, parameters)?;
            bind_value(target_id, parameters)?;
            bind_optional_predicate(target_visibility_predicate, parameters)?;
        }
        PhysicalPlan::ProjectExec { items, input } => {
            bind_projections(items, parameters)?;
            bind_physical_plan(input, parameters)?;
        }
        PhysicalPlan::AggregateExec {
            group_keys,
            items,
            input,
            ..
        } => {
            bind_projections(group_keys, parameters)?;
            bind_aggregations(items, parameters)?;
            bind_physical_plan(input, parameters)?;
        }
        PhysicalPlan::SortExec { items, input } | PhysicalPlan::TopNExec { items, input, .. } => {
            bind_sort_items(items, parameters)?;
            bind_physical_plan(input, parameters)?;
        }
        PhysicalPlan::CreateNodeLabel { .. }
        | PhysicalPlan::CreateRelationshipType { .. }
        | PhysicalPlan::CreateNodeTable { .. }
        | PhysicalPlan::CreateNodeTableWithSchema { .. }
        | PhysicalPlan::CreateRelationshipTable { .. }
        | PhysicalPlan::CreateProperty { .. }
        | PhysicalPlan::AlterTableState { .. }
        | PhysicalPlan::AlterPropertyState { .. }
        | PhysicalPlan::AlterPropertyDefault { .. }
        | PhysicalPlan::CreateIndex { .. }
        | PhysicalPlan::CreateCompositeIndex { .. }
        | PhysicalPlan::CreateRangeIndex { .. }
        | PhysicalPlan::CreateFullTextIndex { .. }
        | PhysicalPlan::CreateUniqueConstraint { .. }
        | PhysicalPlan::CreateNodePropertyExistsConstraint { .. }
        | PhysicalPlan::CreateRelationshipUniqueConstraint { .. }
        | PhysicalPlan::CreateRelationshipPropertyExistsConstraint { .. }
        | PhysicalPlan::ProjectGraph { .. }
        | PhysicalPlan::VectorSeedScan { .. }
        | PhysicalPlan::TextSeedScan { .. }
        | PhysicalPlan::CreateNode { .. }
        | PhysicalPlan::CreateNodes { .. }
        | PhysicalPlan::UnwindMutation { .. }
        // LOAD CSV keeps its parameter name, resolved again at execution.
        | PhysicalPlan::LoadCsvMutation { .. }
        | PhysicalPlan::LoadCsvExec { .. }
        | PhysicalPlan::MergeNode { .. }
        | PhysicalPlan::MergeRelationship { .. }
        | PhysicalPlan::MergeMatchedRelationship { .. }
        | PhysicalPlan::MergeRelationshipFromMatchedRelationship { .. }
        | PhysicalPlan::MergeRelationshipToMatchedTarget { .. }
        | PhysicalPlan::MergeRelationshipFromMatchedTarget { .. }
        | PhysicalPlan::CreateMatchedRelationship { .. }
        | PhysicalPlan::SetNodeProperty { .. }
        | PhysicalPlan::SetNodeProperties { .. }
        | PhysicalPlan::SetNodePropertiesReturn { .. }
        // Mutation statements bypass the plan cache.
        | PhysicalPlan::MatchSetExec(_)
        | PhysicalPlan::MutationReturn { .. }
        | PhysicalPlan::SetRelationshipProperty { .. }
        | PhysicalPlan::SetRelationshipProperties { .. }
        | PhysicalPlan::DeleteNode { .. }
        | PhysicalPlan::DeleteRelationship { .. }
        | PhysicalPlan::DeleteRelationshipTargetNodes { .. }
        | PhysicalPlan::CreateRelationship { .. }
        | PhysicalPlan::EmptyExec
        | PhysicalPlan::SeqNodeScan { .. }
        | PhysicalPlan::IndexNodeTextSeek { .. }
        | PhysicalPlan::NodeCountExec { .. }
        | PhysicalPlan::RelationshipCountExec { .. }
        | PhysicalPlan::ThreadRepairStatsExec { .. } => {}
    }
    Ok(())
}

fn bind_node_projection_access(
    access: &mut hawdb_plan_cypher::NodeProjectionAccess,
    parameters: BindingAction<'_>,
) -> Result<()> {
    match access {
        hawdb_plan_cypher::NodeProjectionAccess::LabelScan
        | hawdb_plan_cypher::NodeProjectionAccess::IdSeek => Ok(()),
        hawdb_plan_cypher::NodeProjectionAccess::PropertyValues { values, .. } => {
            bind_values(values, parameters)
        }
        hawdb_plan_cypher::NodeProjectionAccess::PropertyUnion { branches } => {
            for branch in branches {
                bind_values(&mut branch.values, parameters)?;
            }
            Ok(())
        }
        hawdb_plan_cypher::NodeProjectionAccess::CompositeEquality { predicates } => {
            for (_, value) in predicates {
                bind_value(value, parameters)?;
            }
            Ok(())
        }
        hawdb_plan_cypher::NodeProjectionAccess::CompositeRange { seek } => {
            bind_composite_range_seek(seek, parameters)
        }
        hawdb_plan_cypher::NodeProjectionAccess::CompositeOrdered { seek } => {
            for (_, value) in &mut seek.equality_prefix {
                bind_value(value, parameters)?;
            }
            if let Some(after) = &mut seek.after {
                bind_values(after, parameters)?;
            }
            Ok(())
        }
        hawdb_plan_cypher::NodeProjectionAccess::PropertyRange { lower, upper, .. } => {
            for (value, _) in lower.iter_mut().chain(upper.iter_mut()) {
                bind_value(value, parameters)?;
            }
            Ok(())
        }
        hawdb_plan_cypher::NodeProjectionAccess::FullText { .. } => Ok(()),
    }
}

fn bind_composite_range_seek(
    seek: &mut hawdb_plan_cypher::CompositeRangeSeek,
    parameters: BindingAction<'_>,
) -> Result<()> {
    for (_, value) in &mut seek.equality_prefix {
        bind_value(value, parameters)?;
    }
    for (value, _) in seek.lower.iter_mut().chain(seek.upper.iter_mut()) {
        bind_value(value, parameters)?;
    }
    Ok(())
}

fn bind_logical_plan(plan: &mut LogicalPlan, parameters: BindingAction<'_>) -> Result<()> {
    match plan {
        LogicalPlan::Unwind { rows, .. } => bind_values(rows, parameters)?,
        LogicalPlan::UnwindRows {
            expression, input, ..
        } => {
            bind_projection_expression(expression, parameters)?;
            bind_logical_plan(input, parameters)?;
        }
        LogicalPlan::VectorIndexSearch(scan) => {
            bind_optional_predicate(&mut scan.node_visibility_predicate, parameters)?;
            if let Some(input) = &mut scan.input {
                bind_logical_plan(input, parameters)?;
            }
        }
        LogicalPlan::GraphAlgorithmOutput(output) => {
            bind_optional_predicate(&mut output.node_visibility_predicate, parameters)?
        }
        LogicalPlan::GraphAlgorithm {
            node_visibility_predicate,
            ..
        }
        | LogicalPlan::GraphSeed {
            node_visibility_predicate,
            ..
        } => bind_optional_predicate(node_visibility_predicate, parameters)?,
        LogicalPlan::UnionAll { left, right }
        | LogicalPlan::NodeCartesianProduct { left, right } => {
            bind_logical_plan(left, parameters)?;
            bind_logical_plan(right, parameters)?;
        }
        LogicalPlan::NodeColumnLookup {
            input,
            node_visibility_predicate,
            ..
        } => {
            bind_optional_predicate(node_visibility_predicate, parameters)?;
            bind_logical_plan(input, parameters)?;
        }
        LogicalPlan::Distinct { input } | LogicalPlan::Limit { input, .. } => {
            bind_logical_plan(input, parameters)?
        }
        LogicalPlan::Expand {
            rel_properties,
            input,
            ..
        } => {
            bind_value_map(rel_properties, parameters)?;
            bind_logical_plan(input, parameters)?;
        }
        LogicalPlan::OptionalDegree {
            rel_properties,
            target_properties,
            input,
            ..
        } => {
            bind_value_map(rel_properties, parameters)?;
            bind_value_map(target_properties, parameters)?;
            bind_logical_plan(input, parameters)?;
        }
        LogicalPlan::OptionalRelationshipCountSum {
            properties, legs, ..
        } => {
            bind_value_map(properties, parameters)?;
            for leg in legs {
                if let Some(RelationshipCountFilter::PropertyNotEqOrEmpty { value, .. }) =
                    &mut leg.filter
                {
                    bind_value(value, parameters)?;
                }
            }
        }
        LogicalPlan::ShortestPath {
            source_id,
            source_visibility_predicate,
            target_id,
            target_visibility_predicate,
            ..
        } => {
            bind_value(source_id, parameters)?;
            bind_optional_predicate(source_visibility_predicate, parameters)?;
            bind_value(target_id, parameters)?;
            bind_optional_predicate(target_visibility_predicate, parameters)?;
        }
        LogicalPlan::Filter {
            predicate, input, ..
        } => {
            bind_predicate(predicate, parameters)?;
            bind_logical_plan(input, parameters)?;
        }
        LogicalPlan::Project { items, input } => {
            bind_projections(items, parameters)?;
            bind_logical_plan(input, parameters)?;
        }
        LogicalPlan::Aggregate {
            group_keys,
            items,
            input,
            ..
        } => {
            bind_projections(group_keys, parameters)?;
            bind_aggregations(items, parameters)?;
            bind_logical_plan(input, parameters)?;
        }
        LogicalPlan::Sort { items, input } => {
            bind_sort_items(items, parameters)?;
            bind_logical_plan(input, parameters)?;
        }
        _ => {}
    }
    Ok(())
}

fn bind_optional_predicate(
    predicate: &mut Option<Predicate>,
    parameters: BindingAction<'_>,
) -> Result<()> {
    if let Some(predicate) = predicate {
        bind_predicate(predicate, parameters)?;
    }
    Ok(())
}

fn bind_predicate(predicate: &mut Predicate, parameters: BindingAction<'_>) -> Result<()> {
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => {
            for predicate in predicates {
                bind_predicate(predicate, parameters)?;
            }
        }
        Predicate::Not(predicate) => bind_predicate(predicate, parameters)?,
        Predicate::PropertyRegexMatch { pattern, .. } => match parameters {
            BindingAction::Execute(_) | BindingAction::PrepareRegex => {
                pattern.prepare_for_execution()?
            }
            BindingAction::RetainRegex(found) => {
                pattern.retain_source_only();
                found.set(true);
            }
        },
        Predicate::ExpressionRegexMatch {
            expression,
            pattern,
        } => {
            bind_projection_expression(expression, parameters)?;
            match parameters {
                BindingAction::Execute(_) | BindingAction::PrepareRegex => {
                    pattern.prepare_for_execution()?
                }
                BindingAction::RetainRegex(found) => {
                    pattern.retain_source_only();
                    found.set(true);
                }
            }
        }
        Predicate::IdEq { value, .. }
        | Predicate::IdNotEq { value, .. }
        | Predicate::IdCompare { value, .. }
        | Predicate::PropertyEq { value, .. }
        | Predicate::PropertyNotEq { value, .. }
        | Predicate::PropertyCompare { value, .. }
        | Predicate::PropertyListContains { value, .. } => bind_value(value, parameters)?,
        Predicate::IdIn { values, .. } | Predicate::PropertyIn { values, .. } => {
            bind_values(values, parameters)?;
        }
        Predicate::ExpressionIn { expression, values } => {
            bind_projection_expression(expression, parameters)?;
            bind_values(values, parameters)?;
        }
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionContains { expression, value } => {
            bind_projection_expression(expression, parameters)?;
            bind_projection_expression(value, parameters)?;
        }
        Predicate::ExpressionCompare {
            expression, value, ..
        } => {
            bind_projection_expression(expression, parameters)?;
            bind_projection_expression(value, parameters)?;
        }
        _ => {}
    }
    Ok(())
}

fn bind_projections(projections: &mut [Projection], parameters: BindingAction<'_>) -> Result<()> {
    for projection in projections {
        bind_projection_expression(&mut projection.expression, parameters)?;
    }
    Ok(())
}

fn bind_aggregations(items: &mut [Aggregation], parameters: BindingAction<'_>) -> Result<()> {
    for item in items {
        if let AggregateTarget::Expression(expression) = &mut item.target {
            bind_projection_expression(expression, parameters)?;
        }
    }
    Ok(())
}

fn bind_sort_items(items: &mut [SortItem], parameters: BindingAction<'_>) -> Result<()> {
    for item in items {
        if let SortKey::Expression(expression) = &mut item.key {
            bind_projection_expression(expression, parameters)?;
        }
    }
    Ok(())
}

fn bind_projection_expression(
    expression: &mut ProjectionExpression,
    parameters: BindingAction<'_>,
) -> Result<()> {
    match expression {
        ProjectionExpression::StringFunction {
            function,
            arguments,
            pattern,
        } => {
            for argument in arguments.iter_mut() {
                bind_projection_expression(argument, parameters)?;
            }
            match parameters {
                BindingAction::RetainRegex(found) => {
                    if let Some(pattern) = pattern {
                        pattern.retain_source_only();
                        found.set(true);
                    }
                }
                BindingAction::Execute(_) | BindingAction::PrepareRegex => {
                    match (function, arguments.get(1)) {
                        (
                            hawdb_core::StringFunction::RegexpReplace,
                            Some(ProjectionExpression::Literal(Value::String(source))),
                        ) => {
                            if pattern
                                .as_ref()
                                .is_none_or(|pattern| pattern.as_str() != source)
                            {
                                *pattern = Some(Box::new(hawdb_core::ValidatedRegex::new(
                                    source.clone(),
                                )?));
                            } else if let Some(pattern) = pattern {
                                pattern.prepare_for_execution()?;
                            }
                        }
                        _ => *pattern = None,
                    }
                }
            }
        }

        ProjectionExpression::Case { .. }
        | ProjectionExpression::VectorDistance { .. }
        | ProjectionExpression::Binary { .. }
        | ProjectionExpression::Not(_)
        | ProjectionExpression::IsNull { .. }
        | ProjectionExpression::ListFunction { .. }
        | ProjectionExpression::ListComprehension(_)
        | ProjectionExpression::ListQuantifier(_)
        | ProjectionExpression::List(_)
        | ProjectionExpression::ListIndex { .. }
        | ProjectionExpression::Conversion { .. }
        | ProjectionExpression::NumericFunction { .. }
        | ProjectionExpression::Reduce(_)
        | ProjectionExpression::ListSlice { .. }
        | ProjectionExpression::TemporalFunction { .. }
        | ProjectionExpression::PropertyAccess { .. }
        | ProjectionExpression::MapLiteral(_) => expression
            .try_for_each_child_mut(|child| bind_projection_expression(child, parameters))?,
        ProjectionExpression::RelationshipValueEndpoint {
            relationship,
            visibility,
            ..
        } => {
            if let Some(visibility) = visibility {
                bind_predicate(visibility, parameters)?;
            }
            bind_projection_expression(relationship, parameters)?;
        }
        ProjectionExpression::Pattern(pattern) => {
            for program in pattern.programs_mut() {
                bind_program(program, parameters)?;
            }
            expression
                .try_for_each_child_mut(|child| bind_projection_expression(child, parameters))?
        }

        ProjectionExpression::Literal(value) => bind_value(value, parameters)?,
        ProjectionExpression::Coalesce(expressions) => {
            for expression in expressions {
                bind_projection_expression(expression, parameters)?;
            }
        }
        ProjectionExpression::Left { expression, .. }
        | ProjectionExpression::Lower(expression)
        | ProjectionExpression::JsonValue { expression, .. }
        | ProjectionExpression::JsonString { expression, .. } => {
            bind_projection_expression(expression, parameters)?;
        }
        ProjectionExpression::DefaultIfNullOrEq { empty, default, .. }
        | ProjectionExpression::ColumnDefaultIfNullOrEq { empty, default, .. } => {
            bind_value(empty, parameters)?;
            bind_value(default, parameters)?;
        }
        ProjectionExpression::DefaultIfNull { default, .. }
        | ProjectionExpression::CaseLowerPropertyDefault { default, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { default, .. } => {
            bind_value(default, parameters)?;
        }
        ProjectionExpression::CasePropertyNotNullOrEq {
            empty,
            non_empty,
            null_or_empty,
            ..
        }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq {
            empty,
            non_empty,
            null_or_empty,
            ..
        } => {
            bind_value(empty, parameters)?;
            bind_value(non_empty, parameters)?;
            bind_value(null_or_empty, parameters)?;
        }
        ProjectionExpression::CasePropertyEqualsRank {
            branches, default, ..
        } => {
            for (left, right) in branches {
                bind_value(left, parameters)?;
                bind_value(right, parameters)?;
            }
            bind_value(default, parameters)?;
        }
        ProjectionExpression::CaseCoalesceDifferenceFloorZero { terms, .. } => {
            for term in terms {
                bind_value(&mut term.default, parameters)?;
            }
        }
        ProjectionExpression::CaseEntitySearchRank(expression) => {
            for value in [
                &mut expression.raw_query,
                &mut expression.normalized_query,
                &mut expression.raw_input,
                &mut expression.exact_rank,
                &mut expression.alias_rank,
                &mut expression.fallback_rank,
            ] {
                bind_value(value, parameters)?;
            }
        }
        ProjectionExpression::CaseColumnSearchRank(expression) => {
            for value in [
                &mut expression.raw_query,
                &mut expression.normalized_query,
                &mut expression.exact_rank,
                &mut expression.contains_rank,
                &mut expression.fallback_rank,
            ] {
                bind_value(value, parameters)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn bind_program(
    program: &mut hawdb_plan_cypher::GraphMatchProgram,
    parameters: BindingAction<'_>,
) -> Result<()> {
    for step in &mut program.steps {
        let node = match step {
            GraphMatchStep::Node(node) => node,
            GraphMatchStep::Expand {
                target,
                properties,
                hop_predicate,
                ..
            } => {
                bind_value_map(properties, parameters)?;
                if let Some(hop_predicate) = hop_predicate {
                    bind_predicate(hop_predicate, parameters)?;
                }
                target
            }
            GraphMatchStep::ShortestPath(_) => continue,
        };
        bind_value_map(&mut node.properties, parameters)?;
    }
    // Each seeded branch carries the parameter in its seek and its guards.
    for branch in &mut program.seeded_union {
        bind_program(branch, parameters)?;
    }
    bind_optional_predicate(&mut program.predicate, parameters)
}

fn bind_value_map(
    values: &mut BTreeMap<String, Value>,
    parameters: BindingAction<'_>,
) -> Result<()> {
    for value in values.values_mut() {
        bind_value(value, parameters)?;
    }
    Ok(())
}

fn bind_values(values: &mut [Value], parameters: BindingAction<'_>) -> Result<()> {
    for value in values {
        bind_value(value, parameters)?;
    }
    Ok(())
}

fn resolve_parameter_marker<'a>(
    parameters: &'a BTreeMap<String, Value>,
    name: &str,
    path: &[Value],
) -> Result<&'a Value> {
    let mut bound = parameters
        .get(name)
        .ok_or_else(|| HawDBError::Semantic(format!("missing parameter '${name}'")))?;
    for step in path {
        let Value::Int(index) = step else {
            return Err(HawDBError::Semantic(format!(
                "parameter '${name}' changed shape while binding a cached plan"
            )));
        };
        let index = usize::try_from(*index).map_err(|_| {
            HawDBError::Semantic(format!(
                "parameter '${name}' changed shape while binding a cached plan"
            ))
        })?;
        let Value::List(values) = bound else {
            return Err(HawDBError::Semantic(format!(
                "parameter '${name}' changed shape while binding a cached plan"
            )));
        };
        bound = values.get(index).ok_or_else(|| {
            HawDBError::Semantic(format!(
                "parameter '${name}' changed shape while binding a cached plan"
            ))
        })?;
    }
    Ok(bound)
}

fn bind_value(value: &mut Value, parameters: BindingAction<'_>) -> Result<()> {
    let BindingAction::Execute(values) = parameters else {
        return Ok(());
    };
    if let Some((name, path)) = marker_name_and_path(value) {
        *value = resolve_parameter_marker(values, name, path)?.clone();
        return Ok(());
    }
    match value {
        Value::List(values) => bind_values(values, parameters),
        Value::Map(values) => bind_value_map(values, parameters),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        bind_physical_plan_parameters, marker_use_in_logical_plan, parameter_marker,
        parameter_scalar_types, parameter_statistics_values, parameter_value_shape,
        parameterize_logical_plan, resolve_plan_template_value, MarkerUse, ParameterCacheValue,
        PARAMETER_SLOT_NAME_KEY, PARAMETER_SLOT_PATH_KEY,
    };
    use hawdb_core::Value;
    use hawdb_cypher as cypher;
    use hawdb_optimizer_graph::{CascadesOptimizer, OptimizerCatalog};
    use hawdb_plan_cypher::{
        CompositeRangeSeek, ExactPropertySeekBranch, LogicalPlanRoot, NodeProjectionAccess,
        PhysicalPlan,
    };
    use std::collections::BTreeMap;

    #[test]
    fn unwind_read_parameters_rebind_in_logical_and_physical_templates() {
        let statement = cypher::parse(
            "UNWIND $ids AS candidate_id OPTIONAL MATCH (n:Item {id: candidate_id}) RETURN n.id",
        )
        .unwrap();
        let parameters = BTreeMap::from([(
            "ids".into(),
            Value::List(vec![Value::Int(1), Value::Int(1), Value::Null]),
        )]);
        let template = parameterize_logical_plan(&statement, &parameters).unwrap();
        assert_eq!(template.slot_count(), 1);
        let changed = BTreeMap::from([(
            "ids".into(),
            Value::List(vec![Value::Int(2), Value::Int(3), Value::Null]),
        )]);
        let mut rebound = template.logical().clone();
        super::bind_logical_plan(&mut rebound, super::BindingAction::Execute(&changed)).unwrap();
        assert_eq!(
            rebound,
            hawdb_plan_cypher::plan_with_params(&statement, &changed).unwrap()
        );
        let physical = CascadesOptimizer::default().optimize(template.logical());
        let physical = bind_physical_plan_parameters(&physical, &changed, true).unwrap();
        let mut sources = 0;
        hawdb_plan_cypher::visit_plan(&physical, &mut |node| {
            if let PhysicalPlan::UnwindExec { rows, .. } = node {
                assert_eq!(rows, &[Value::Int(2), Value::Int(3), Value::Null]);
                sources += 1;
            }
        });
        assert_eq!(sources, 1);
    }

    #[test]
    fn row_unwind_parameters_rebind_in_logical_and_physical_templates() {
        let statement =
            cypher::parse("MATCH (n:Item) UNWIND [$candidate, n.id, null] AS item RETURN item")
                .unwrap();
        let parameters = BTreeMap::from([("candidate".into(), Value::String("first".into()))]);
        let changed = BTreeMap::from([("candidate".into(), Value::String("second".into()))]);
        let template = parameterize_logical_plan(&statement, &parameters).unwrap();
        assert_eq!(template.slot_count(), 1);
        let mut rebound = template.logical().clone();
        super::bind_logical_plan(&mut rebound, super::BindingAction::Execute(&changed)).unwrap();
        let expected = hawdb_plan_cypher::plan_with_params(&statement, &changed).unwrap();
        assert_eq!(rebound, expected);
        let physical = CascadesOptimizer::default().optimize(template.logical());
        let bound = bind_physical_plan_parameters(&physical, &changed, true).unwrap();
        assert_eq!(bound, CascadesOptimizer::default().optimize(&expected));
        let mut sources = 0;
        hawdb_plan_cypher::visit_plan(&bound, &mut |node| {
            if let PhysicalPlan::UnwindRowsExec { .. } = node {
                sources += 1;
            }
        });
        assert_eq!(sources, 1);
    }

    #[test]
    fn proven_binding_template_skips_planning_and_validates_complete_signature() {
        let statement =
            cypher::parse("MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id LIMIT $limit")
                .unwrap();
        let parameters = BTreeMap::from([
            ("id".into(), Value::String("a".into())),
            ("limit".into(), Value::Int(3)),
        ]);
        let first = parameterize_logical_plan(&statement, &parameters).unwrap();
        let template = super::ParameterBindingTemplate::new(&first, &parameters).unwrap();
        let mut changed = parameters.clone();
        changed.insert("id".into(), Value::String("b".into()));
        super::PARAMETER_PLANNING_CALLS.with(|calls| calls.set(0));
        let reused = template.reuse(&changed).unwrap();
        assert!(std::sync::Arc::ptr_eq(&first.logical, &reused.logical));
        assert!(std::sync::Arc::ptr_eq(&first.cache_key, &reused.cache_key));
        assert_eq!(
            super::PARAMETER_PLANNING_CALLS.with(std::cell::Cell::get),
            0
        );
        let mut rebound = reused.logical().clone();
        super::bind_logical_plan(&mut rebound, super::BindingAction::Execute(&changed)).unwrap();
        assert_eq!(
            rebound,
            hawdb_plan_cypher::plan_with_params(&statement, &changed).unwrap()
        );
        changed.insert("limit".into(), Value::Int(4));
        assert!(template.reuse(&changed).is_none());
        changed = parameters.clone();
        changed.insert("id".into(), Value::Int(1));
        assert!(template.reuse(&changed).is_none());
        changed = parameters.clone();
        changed.remove("id");
        assert!(template.reuse(&changed).is_none());
        changed = parameters.clone();
        changed.insert("extra".into(), Value::Int(1));
        assert!(template.reuse(&changed).is_none());
        let unused = parameterize_logical_plan(&statement, &changed).unwrap();
        assert!(super::ParameterBindingTemplate::new(&unused, &changed).is_none());
    }

    #[test]
    fn decimal_exact_cache_keys_keep_scale_inside_nested_values() {
        let value = |text: &str| {
            Value::List(vec![Value::Map(BTreeMap::from([(
                "amount".into(),
                Value::Decimal(text.parse().unwrap()),
            )]))])
        };
        let first = value("1.0");
        let second = value("1.00");
        assert_eq!(first, second);
        let keys = [
            ParameterCacheValue::Exact(first),
            ParameterCacheValue::Exact(second),
        ];
        assert_eq!(
            keys.iter()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            2
        );
        assert_eq!(
            keys.into_iter()
                .collect::<std::collections::HashSet<_>>()
                .len(),
            2
        );
    }

    #[test]
    fn folded_null_guards_keep_shape_valid_rebinding() {
        for predicate in ["$gate IS NULL", "$gate IS NOT NULL"] {
            let statement = cypher::parse(&format!(
                "MATCH (n:Item) WHERE ({predicate} OR n.id = $gate) \
                 RETURN CASE n.id WHEN 'a' THEN $gate ELSE $gate END AS gate"
            ))
            .unwrap();
            let parameters = BTreeMap::from([("gate".into(), Value::Int(1))]);
            let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
            let template = super::ParameterBindingTemplate::new(&plan, &parameters).unwrap();
            let changed = BTreeMap::from([("gate".into(), Value::Int(2))]);
            super::PARAMETER_PLANNING_CALLS.with(|calls| calls.set(0));
            let reused = template.reuse(&changed).unwrap();
            assert_eq!(
                super::PARAMETER_PLANNING_CALLS.with(std::cell::Cell::get),
                0
            );
            let mut rebound = reused.logical().clone();
            super::bind_logical_plan(&mut rebound, super::BindingAction::Execute(&changed))
                .unwrap();
            assert_eq!(
                rebound,
                hawdb_plan_cypher::plan_with_params(&statement, &changed).unwrap()
            );
            assert!(template
                .reuse(&BTreeMap::from([("gate".into(), Value::Null)]))
                .is_none());
        }
    }

    #[test]
    fn union_all_folds_both_branch_guards() {
        let stmt = cypher::parse("MATCH (n:Item) WHERE $a = 0 RETURN n.id AS id UNION ALL MATCH (m:Item) WHERE $b = 1 RETURN m.id AS id").unwrap();
        assert_eq!(
            super::folded_predicate_parameters(&stmt),
            ["a".to_owned(), "b".to_owned()].into_iter().collect()
        );
    }

    #[test]
    fn folded_predicate_parameters_are_exact_even_when_also_projected() {
        for (predicate, initial, changed) in [
            ("$gate = 0", Value::Int(1), Value::Int(0)),
            ("$gate <> 1", Value::Int(2), Value::Int(1)),
            ("$gate = true", Value::Bool(false), Value::Bool(true)),
            ("$gate <> false", Value::Bool(true), Value::Bool(false)),
            ("$other = $gate", Value::Int(1), Value::Int(0)),
            ("$other <> $gate", Value::Int(1), Value::Int(0)),
        ] {
            let statement = cypher::parse(&format!(
                "MATCH (n:Item) WHERE ({predicate} OR n.id = $gate) \
                 RETURN n.id AS id, CASE n.id WHEN 'a' THEN $gate ELSE $gate END AS gate, \
                 CASE n.id WHEN 'a' THEN $other ELSE $other END AS other, \
                 CASE n.id WHEN 'a' THEN $score ELSE $score END AS score"
            ))
            .unwrap();
            let parameters = BTreeMap::from([
                ("gate".into(), initial),
                ("other".into(), Value::Int(0)),
                ("score".into(), Value::Float(0.5)),
            ]);
            let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
            let template = super::ParameterBindingTemplate::new(&plan, &parameters).unwrap();
            let mut altered = parameters.clone();
            altered.insert("gate".into(), changed);
            assert!(
                template.reuse(&altered).is_none(),
                "folded guard {predicate}"
            );
            altered = parameters.clone();
            altered.insert("score".into(), Value::Float(0.75));
            let reused = template.reuse(&altered).unwrap();
            let mut rebound = reused.logical().clone();
            super::bind_logical_plan(&mut rebound, super::BindingAction::Execute(&altered))
                .unwrap();
            assert_eq!(
                rebound,
                hawdb_plan_cypher::plan_with_params(&statement, &altered).unwrap()
            );
        }
    }

    #[test]
    fn scoped_case_template_retains_folded_booleans_as_exact_guards() {
        let mut query = "MATCH (n:Item) WHERE n.id IN $ids AND ($cross_space = true OR \
            n.space_id IN $spaces OR ($default_requested = true AND \
            (n.space_id IS NULL OR n.space_id = ''))) RETURN CASE n.id"
            .to_owned();
        let mut parameters = BTreeMap::from([
            ("cross_space".into(), Value::Bool(false)),
            (
                "spaces".into(),
                Value::List(vec![Value::String("default".into())]),
            ),
            ("default_requested".into(), Value::Bool(true)),
        ]);
        let mut ids = Vec::new();
        for index in 0..20 {
            query.push_str(&format!(" WHEN $id_{index} THEN $score_{index}"));
            let id = Value::String(format!("a{index}"));
            ids.push(id.clone());
            parameters.insert(format!("id_{index}"), id);
            parameters.insert(format!("score_{index}"), Value::Float(0.5));
        }
        query.push_str(" ELSE null END AS score");
        parameters.insert("ids".into(), Value::List(ids));
        let statement = cypher::parse(&query).unwrap();
        let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
        let template = super::ParameterBindingTemplate::new(&plan, &parameters)
            .expect("folded boolean scope guards must permit safe template reuse");
        let mut changed = parameters.clone();
        changed.insert("score_0".into(), Value::Float(0.75));
        super::PARAMETER_PLANNING_CALLS.with(|calls| calls.set(0));
        let reused = template.reuse(&changed).unwrap();
        assert_eq!(
            super::PARAMETER_PLANNING_CALLS.with(std::cell::Cell::get),
            0
        );
        let mut rebound = reused.logical().clone();
        super::bind_logical_plan(&mut rebound, super::BindingAction::Execute(&changed)).unwrap();
        assert_eq!(
            rebound,
            hawdb_plan_cypher::plan_with_params(&statement, &changed).unwrap()
        );
        for name in ["cross_space", "default_requested"] {
            let mut altered = changed.clone();
            let Value::Bool(value) = altered[name] else {
                panic!("boolean fixture")
            };
            altered.insert(name.into(), Value::Bool(!value));
            assert!(template.reuse(&altered).is_none(), "changed scope {name}");
            altered.remove(name);
            assert!(template.reuse(&altered).is_none(), "missing scope {name}");
            altered.insert(name.into(), Value::Int(i64::from(value)));
            assert!(
                template.reuse(&altered).is_none(),
                "changed scope type {name}"
            );
        }
    }

    #[test]
    fn simple_case_cohorts_parameterize_without_per_value_replanning() {
        for count in [20, 100, 512] {
            let mut query = "MATCH (n:Item) WHERE n.id IN $ids RETURN CASE n.id".to_owned();
            let mut parameters = BTreeMap::new();
            let mut ids = Vec::new();
            for index in 0..count {
                query.push_str(&format!(" WHEN $id_{index} THEN $score_{index}"));
                let id = Value::String(format!("item-{index}"));
                ids.push(id.clone());
                parameters.insert(format!("id_{index}"), id);
                parameters.insert(format!("score_{index}"), Value::Float(index as f64));
            }
            query.push_str(" ELSE null END AS score");
            parameters.insert("ids".into(), Value::List(ids));
            let statement = cypher::parse(&query).unwrap();
            super::PARAMETER_PLANNING_CALLS.with(|calls| calls.set(0));
            let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
            let calls = super::PARAMETER_PLANNING_CALLS.with(std::cell::Cell::get);
            assert!(
                calls <= 3,
                "{count} candidates required {calls} logical plans"
            );
            assert_eq!(plan.slot_count(), parameters.len());
            assert!(plan.has_case_parameter_slots());
            let mut changed = parameters.clone();
            changed.insert("score_0".into(), Value::Float(-3.0));
            assert_eq!(
                plan.cache_key(),
                parameterize_logical_plan(&statement, &changed)
                    .unwrap()
                    .cache_key()
            );
            let mut rebound = plan.logical().clone();
            super::bind_logical_plan(&mut rebound, super::BindingAction::Execute(&changed))
                .unwrap();
            assert_eq!(
                rebound,
                hawdb_plan_cypher::plan_with_params(&statement, &changed).unwrap()
            );
        }
    }

    #[test]
    fn case_retention_classification_preserves_non_case_slots_and_fallback() {
        for (query, parameters, case_slots) in [
            (
                "MATCH (n:Item) WHERE n.id = $id RETURN CASE n.id WHEN 'a' THEN 1 ELSE 0 END AS rank",
                BTreeMap::from([("id".into(), Value::String("a".into()))]),
                false,
            ),
            (
                "MATCH (n:Item) RETURN CASE n.id WHEN 'a' THEN $score ELSE 0 END AS rank LIMIT $take",
                BTreeMap::from([("score".into(), Value::Int(1)), ("take".into(), Value::Int(2))]),
                true,
            ),
        ] {
            let statement = cypher::parse(query).unwrap();
            let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
            assert!(plan.slot_count() > 0);
            assert_eq!(plan.has_case_parameter_slots(), case_slots, "{query}");
            let mut rebound = plan.logical().clone();
            super::bind_logical_plan(&mut rebound, super::BindingAction::Execute(&parameters)).unwrap();
            assert_eq!(rebound, hawdb_plan_cypher::plan_with_params(&statement, &parameters).unwrap());
        }
    }

    #[test]
    fn parameter_type_proofs_share_binding_markers_and_distinguish_numeric_shapes() {
        use hawdb_core::PropertyType;
        let parameters = BTreeMap::from([
            ("rank".into(), Value::Int(12)),
            (
                "keys".into(),
                Value::List(vec![
                    Value::String("id".into()),
                    Value::List(vec![Value::Bool(true), Value::Float(12.5)]),
                ]),
            ),
        ]);
        let mut parameters = parameters;
        parameters.insert(
            "unused".into(),
            Value::List(vec![Value::String("omitted".into()); 64]),
        );
        let statement = cypher::parse(
            "MATCH (n:Item) WHERE n.rank > $rank AND n.id IN $keys RETURN n.id AS id",
        )
        .unwrap();
        let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
        let types = parameter_scalar_types(&plan, &parameters);
        assert_eq!(types.len(), 3);
        for (marker, kind) in &types {
            let value = resolve_plan_template_value(marker, &parameters, true).unwrap();
            assert!(matches!(
                (kind, value),
                (PropertyType::Int, Value::Int(_))
                    | (PropertyType::String, Value::String(_))
                    | (PropertyType::Bool, Value::Bool(_))
            ));
        }
        let int_marker = parameter_marker("rank", &Value::Int(12), &[]);
        assert_eq!(types.get(&int_marker), Some(&PropertyType::Int));
        let mut changed = parameters.clone();
        changed.insert("rank".into(), Value::Float(12.5));
        let changed_plan = parameterize_logical_plan(&statement, &changed).unwrap();
        assert!(!parameter_scalar_types(&changed_plan, &changed).contains_key(&int_marker));
        assert_ne!(plan.cache_key(), changed_plan.cache_key());
        assert_ne!(
            parameter_value_shape(&parameters["rank"]),
            parameter_value_shape(&changed["rank"])
        );
    }

    #[test]
    fn statistics_bindings_use_proven_markers_and_decline_large_payloads() {
        let statement =
            cypher::parse("MATCH (m:Memory) WHERE m.space = $space RETURN m.id").unwrap();
        let parameters = BTreeMap::from([("space".into(), Value::String("hot".into()))]);
        let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
        let bindings = parameter_statistics_values(&plan, &parameters).unwrap();
        assert_eq!(bindings.len(), 1);
        for (marker, value) in bindings {
            assert_eq!(
                resolve_plan_template_value(&marker, &parameters, true).unwrap(),
                &value
            );
        }
        let large = BTreeMap::from([("space".into(), Value::String("x".repeat(65_536)))]);
        let plan = parameterize_logical_plan(&statement, &large).unwrap();
        assert!(parameter_statistics_values(&plan, &large).is_none());
        let list_statement =
            cypher::parse("MATCH (m:Memory) WHERE m.space IN $spaces RETURN m.id").unwrap();
        let parameters = BTreeMap::from([("spaces".into(), Value::List(vec![Value::Int(1); 257]))]);
        let plan = parameterize_logical_plan(&list_statement, &parameters).unwrap();
        assert!(parameter_statistics_values(&plan, &parameters).is_none());
    }

    #[test]
    fn cost_operand_resolution_borrows_values_and_preserves_literal_markers() {
        let parameters = BTreeMap::from([("id".into(), Value::String("point".into()))]);
        let marker = parameter_marker("id", &parameters["id"], &[]);
        let resolved = resolve_plan_template_value(&marker, &parameters, true).unwrap();
        assert!(std::ptr::eq(resolved, &parameters["id"]));
        assert!(std::ptr::eq(
            resolve_plan_template_value(&marker, &BTreeMap::new(), false).unwrap(),
            &marker
        ));
        assert!(resolve_plan_template_value(&marker, &BTreeMap::new(), true).is_err());
        let parameters = BTreeMap::from([("ids".into(), Value::List(vec![Value::Int(7)]))]);
        let Value::List(markers) = parameter_marker("ids", &parameters["ids"], &[]) else {
            panic!("expected list markers")
        };
        let resolved = resolve_plan_template_value(&markers[0], &parameters, true).unwrap();
        let Value::List(values) = &parameters["ids"] else {
            panic!("expected list operand")
        };
        assert!(std::ptr::eq(resolved, &values[0]));
        assert!(resolve_plan_template_value(
            &markers[0],
            &BTreeMap::from([("ids".into(), Value::Int(7))]),
            true
        )
        .is_err());
    }

    #[test]
    fn unused_bindings_share_a_template_without_hiding_exact_parameters() {
        let statement =
            cypher::parse("MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id LIMIT $limit")
                .unwrap();
        let first = BTreeMap::from([
            ("id".into(), Value::Int(1)),
            ("limit".into(), Value::Int(3)),
            ("score".into(), Value::String("unused".into())),
        ]);
        let mut second = first.clone();
        second.insert("id".into(), Value::Int(2));
        second.insert("score".into(), Value::List(vec![Value::Int(9)]));
        let first_plan = parameterize_logical_plan(&statement, &first).unwrap();
        let second_plan = parameterize_logical_plan(&statement, &second).unwrap();
        assert_eq!(first_plan.cache_key(), second_plan.cache_key());
        assert!(!first_plan.cache_key.values.contains_key("score"));
        assert_eq!(first_plan.exact_variant_count(), 1);
        assert_eq!(first_plan.slot_count(), 1);
        second.remove("score");
        assert_eq!(
            first_plan.cache_key(),
            parameterize_logical_plan(&statement, &second)
                .unwrap()
                .cache_key()
        );
        second.insert("limit".into(), Value::Int(4));
        assert_ne!(
            first_plan.cache_key(),
            parameterize_logical_plan(&statement, &second)
                .unwrap()
                .cache_key()
        );
        second.remove("id");
        assert!(parameterize_logical_plan(&statement, &second).is_err());
    }

    #[test]
    fn unused_only_bindings_leave_no_slots_and_preserve_literal_values() {
        let statement = cypher::parse("MATCH (n:Item) WHERE n.id = 1 RETURN n.id").unwrap();
        let empty = parameterize_logical_plan(&statement, &BTreeMap::new()).unwrap();
        let extra = parameterize_logical_plan(
            &statement,
            &BTreeMap::from([("unused".into(), Value::String("payload".into()))]),
        )
        .unwrap();
        assert_eq!(empty, extra);
        assert_eq!(extra.slot_count(), 0);
        assert_eq!(extra.exact_variant_count(), 0);
    }

    #[test]
    fn general_case_preserves_exact_cache_keys_and_rebinds_explicit_template_slots() {
        let statement = cypher::parse("MATCH (n:Item) RETURN CASE WHEN n.id = $chosen THEN lower($label) ELSE $fallback END AS result").unwrap();
        let parameters = BTreeMap::from([
            ("chosen".into(), Value::Int(1)),
            ("label".into(), Value::String("FIRST".into())),
            ("fallback".into(), Value::String("old".into())),
        ]);
        let parameterized = parameterize_logical_plan(&statement, &parameters).unwrap();
        assert_eq!(parameterized.slot_count, 0);
        assert!(parameterized
            .cache_key
            .values
            .values()
            .all(|value| matches!(value, ParameterCacheValue::Exact(_))));
        // Projection parameters keep their existing conservative cache policy.
        // Explicit templates must nevertheless rebind all scalar descendants.
        let markers = parameters
            .iter()
            .map(|(name, value)| (name.clone(), parameter_marker(name, value, &[])))
            .collect();
        let logical = hawdb_plan_cypher::plan_with_params(&statement, &markers).unwrap();
        let root = CascadesOptimizer::default().optimize_root_with_catalog(
            &LogicalPlanRoot::new(logical),
            &OptimizerCatalog::default(),
        );
        let (template, _) = root.into_parts();
        let parameters = BTreeMap::from([
            ("chosen".into(), Value::Int(2)),
            ("label".into(), Value::String("SECOND".into())),
            ("fallback".into(), Value::String("new".into())),
        ]);
        let rebound = bind_physical_plan_parameters(&template, &parameters, true).unwrap();
        let text = format!("{rebound:?}");
        assert!(text.contains("SECOND") && text.contains("new"), "{text}");
        assert!(!text.contains("hawdb_parameter_slot"), "{text}");
    }

    #[test]
    fn list_expression_parameters_are_detected_keyed_and_rebound() {
        let statement = cypher::parse(
            "MATCH (n:Item) WITH n, n.tags AS tags WHERE size(tags) > $min_size AND $needle IN tags \
             RETURN [x IN range($start, $end) WHERE x > $floor | coalesce(tags[x], $missing)] AS picked, \
             n.tags[$index..] AS rest ORDER BY head(tags[..$prefix]) DESC",
        )
        .unwrap();
        let names = [
            "min_size", "needle", "start", "end", "floor", "missing", "index", "prefix",
        ];
        let parameters = names
            .iter()
            .enumerate()
            .map(|(index, name)| {
                let value = if *name == "needle" || *name == "missing" {
                    Value::String(format!("old-{index}"))
                } else {
                    Value::Int(index as i64)
                };
                (name.to_string(), value)
            })
            .collect::<BTreeMap<_, _>>();
        let parameterized = parameterize_logical_plan(&statement, &parameters).unwrap();
        // Every parameter is seen; list expressions keep the conservative
        // exact-key policy of other scalar expressions, so no value is dropped.
        assert_eq!(parameterized.slot_count, 0);
        for name in names {
            assert!(
                matches!(
                    parameterized.cache_key.values.get(name),
                    Some(ParameterCacheValue::Exact(_))
                ),
                "{name}: {:?}",
                parameterized.cache_key
            );
        }
        let markers = parameters
            .iter()
            .map(|(name, value)| (name.clone(), parameter_marker(name, value, &[])))
            .collect::<BTreeMap<_, _>>();
        let logical = hawdb_plan_cypher::plan_with_params(&statement, &markers).unwrap();
        for name in names {
            assert_ne!(
                marker_use_in_logical_plan(&logical, name),
                MarkerUse::None,
                "{name}"
            );
        }
        let root = CascadesOptimizer::default().optimize_root_with_catalog(
            &LogicalPlanRoot::new(logical),
            &OptimizerCatalog::default(),
        );
        let (template, _) = root.into_parts();
        let rebound_parameters = names
            .iter()
            .map(|name| (name.to_string(), Value::String(format!("rebound-{name}"))))
            .collect::<BTreeMap<_, _>>();
        let rebound = bind_physical_plan_parameters(&template, &rebound_parameters, true).unwrap();
        let text = format!("{rebound:?}");
        for name in names {
            assert!(text.contains(&format!("rebound-{name}")), "{name}: {text}");
        }
        assert!(!text.contains("hawdb_parameter_slot"), "{text}");
        assert!(!text.contains("skein_parameter_slot"), "{text}");
    }

    #[test]
    fn load_csv_plans_keep_parameter_sources_unbound_and_reusable() {
        let statement = cypher::parse(
            "LOAD CSV WITH HEADERS FROM $f AS row WITH row WHERE toInteger(row.id) > $min \
             RETURN row.name AS name",
        )
        .unwrap();
        let first = BTreeMap::from([
            ("f".to_string(), Value::String("/import/a.csv".into())),
            ("min".to_string(), Value::Int(1)),
        ]);
        let second = BTreeMap::from([
            ("f".to_string(), Value::String("/import/b.csv".into())),
            ("min".to_string(), Value::Int(1)),
        ]);
        let first = parameterize_logical_plan(&statement, &first).unwrap();
        let second = parameterize_logical_plan(&statement, &second).unwrap();
        // The file location is never part of the plan or its cache key, so one
        // cached plan serves every file; execution resolves `$f` again.
        assert_eq!(first.logical, second.logical);
        assert_eq!(first.cache_key, second.cache_key);
        assert!(
            !first.cache_key.values.contains_key("f"),
            "{:?}",
            first.cache_key
        );
        let text = format!("{:?}", first.logical);
        assert!(text.contains("Parameter(\"f\")"), "{text}");
        assert!(!text.contains("a.csv"), "{text}");

        let physical = CascadesOptimizer::default().optimize(&first.logical);
        let rebound = bind_physical_plan_parameters(
            &physical,
            &BTreeMap::from([("min".to_string(), Value::Int(5))]),
            first.slot_count > 0,
        )
        .unwrap();
        let mut sources = Vec::new();
        hawdb_plan_cypher::visit_plan(&rebound, &mut |node| {
            if let PhysicalPlan::LoadCsvExec { source } = node {
                sources.push(source.clone());
            }
        });
        assert_eq!(sources.len(), 1, "{rebound:?}");
        assert_eq!(
            sources[0].location,
            hawdb_plan_cypher::CsvLocation::Parameter("f".to_string())
        );
    }

    #[test]
    fn clause_match_rebinds_every_step_predicate_and_input() {
        let query = "MATCH (a:Item {id: $a}) OPTIONAL MATCH (a)-[r:LINK {code: $code}]->(b:Item {id: $b}) WHERE b.visible = $visible RETURN b";
        let slots = ["a", "b", "code", "visible"];
        let parameters = slots
            .into_iter()
            .map(|name| {
                (
                    name.to_string(),
                    parameter_marker(name, &Value::Int(0), &[]),
                )
            })
            .collect();
        let logical = hawdb_plan_cypher::plan_pipeline_query(query, &parameters).unwrap();
        for name in slots {
            assert_eq!(
                marker_use_in_logical_plan(&logical, name),
                MarkerUse::Safe,
                "{name}"
            );
        }
        let optimize = |logical| {
            CascadesOptimizer::default()
                .optimize_root_with_catalog(
                    &LogicalPlanRoot::new(logical),
                    &OptimizerCatalog::default(),
                )
                .into_parts()
                .0
        };
        let template = optimize(logical);
        let original = template.instance_fingerprint();
        for base in [10, 20] {
            let parameters = slots
                .into_iter()
                .enumerate()
                .map(|(index, name)| (name.to_string(), Value::Int(base + index as i64)))
                .collect();
            let rebound = bind_physical_plan_parameters(&template, &parameters, true).unwrap();
            let fresh =
                optimize(hawdb_plan_cypher::plan_pipeline_query(query, &parameters).unwrap());
            assert_eq!(rebound.instance_fingerprint(), fresh.instance_fingerprint());
            assert!(!rebound
                .instance_fingerprint()
                .contains("hawdb_parameter_slot"));
        }
        assert_eq!(template.instance_fingerprint(), original);
        assert!(bind_physical_plan_parameters(&template, &BTreeMap::new(), true).is_err());
    }

    #[test]
    fn equality_parameters_become_rebindable_slots() {
        let statement =
            cypher::parse("MATCH (m:Memory) WHERE m.id = $id RETURN m.title AS title").unwrap();
        let first_parameters =
            BTreeMap::from([("id".to_string(), Value::String("first".to_string()))]);
        let parameterized = parameterize_logical_plan(&statement, &first_parameters).unwrap();
        assert!(matches!(
            parameterized.cache_key.values.get("id"),
            Some(ParameterCacheValue::Slot(_))
        ));

        let root = CascadesOptimizer::default().optimize_root_with_catalog(
            &LogicalPlanRoot::new(parameterized.logical().clone()),
            &OptimizerCatalog::default(),
        );
        let (template, _) = root.into_parts();
        let rebound = bind_physical_plan_parameters(
            &template,
            &BTreeMap::from([("id".to_string(), Value::String("second".to_string()))]),
            true,
        )
        .unwrap();

        assert!(rebound.explain(0).contains("second"));
        assert!(!rebound.explain(0).contains("hawdb_parameter_slot"));
    }

    #[test]
    fn scoring_rerank_rebinds_its_input_and_rejects_missing_parameter_slots() {
        let spec = hawdb_core::graph_rag::ScoringSpec::weighted_scores(2.0, 1.0);
        let template = PhysicalPlan::ScoringRerankExec {
            score_column: "seed_score".into(),
            spec: spec.clone(),
            limit: 3,
            input: Box::new(PhysicalPlan::IndexNodeSeek {
                variable: "n".into(),
                label: "Item".into(),
                property: "scope".into(),
                value: parameter_marker("scope", &Value::String("template".into()), &[]),
            }),
        };
        for scope in ["first", "second"] {
            let rebound = bind_physical_plan_parameters(
                &template,
                &BTreeMap::from([("scope".into(), Value::String(scope.into()))]),
                true,
            )
            .unwrap();
            let PhysicalPlan::ScoringRerankExec {
                score_column,
                spec: rebound_spec,
                limit,
                input,
            } = rebound
            else {
                panic!("scoring operator must be preserved");
            };
            assert_eq!(score_column, "seed_score");
            assert_eq!(rebound_spec, spec);
            assert_eq!(limit, 3);
            let PhysicalPlan::IndexNodeSeek { value, .. } = *input else {
                panic!("scoring input seek must be preserved");
            };
            assert_eq!(
                value,
                Value::String(scope.into()),
                "scoring input must use current request values"
            );
        }
        assert!(bind_physical_plan_parameters(&template, &BTreeMap::new(), true).is_err());
        let PhysicalPlan::ScoringRerankExec { input, .. } = &template else {
            unreachable!()
        };
        let PhysicalPlan::IndexNodeSeek { value, .. } = input.as_ref() else {
            unreachable!()
        };
        assert_eq!(
            *value,
            parameter_marker("scope", &Value::String("template".into()), &[]),
            "binding must not mutate the retained template"
        );
    }

    #[test]
    fn adjacency_exists_rebinds_its_input_and_rejects_missing_parameter_slots() {
        let marker = parameter_marker("scope", &Value::String("template".into()), &[]);
        let template = PhysicalPlan::AdjacencyExistsExec {
            source_variable: "n".into(),
            rel_type: "REL".into(),
            direction: cypher::RelationshipDirection::Outgoing,
            target_variable: "s".into(),
            input: Box::new(PhysicalPlan::IndexNodeSeek {
                variable: "n".into(),
                label: "Item".into(),
                property: "scope".into(),
                value: marker.clone(),
            }),
        };
        let original = template.clone();
        for scope in ["first", "second"] {
            let rebound = bind_physical_plan_parameters(
                &template,
                &BTreeMap::from([("scope".into(), Value::String(scope.into()))]),
                true,
            )
            .unwrap();
            let PhysicalPlan::AdjacencyExistsExec {
                source_variable,
                rel_type,
                direction,
                target_variable,
                input,
            } = rebound
            else {
                panic!("EXISTS operator must be preserved");
            };
            assert_eq!(source_variable, "n");
            assert_eq!(rel_type, "REL");
            assert_eq!(direction, cypher::RelationshipDirection::Outgoing);
            assert_eq!(target_variable, "s");
            let PhysicalPlan::IndexNodeSeek { value, .. } = *input else {
                panic!("EXISTS input seek must be preserved");
            };
            assert_eq!(value, Value::String(scope.into()));
        }
        assert!(bind_physical_plan_parameters(&template, &BTreeMap::new(), true).is_err());
        assert_eq!(
            template, original,
            "binding must preserve the cached template"
        );
    }

    #[test]
    fn graph_hash_join_rebinds_both_inputs_without_changing_keys() {
        let seek = |variable: &str, parameter: &str| PhysicalPlan::IndexNodeSeek {
            variable: variable.into(),
            label: "Item".into(),
            property: "scope".into(),
            value: parameter_marker(parameter, &Value::Int(0), &[]),
        };
        let template = PhysicalPlan::HashJoinExec {
            left_key: hawdb_plan_cypher::HashJoinKey {
                variable: "a".into(),
                property: "key".into(),
            },
            right_key: hawdb_plan_cypher::HashJoinKey {
                variable: "b".into(),
                property: "key".into(),
            },
            left: Box::new(seek("a", "left_scope")),
            right: Box::new(seek("b", "right_scope")),
        };
        for (a, b) in [(1, 2), (3, 4)] {
            let bound = bind_physical_plan_parameters(
                &template,
                &BTreeMap::from([
                    ("left_scope".into(), Value::Int(a)),
                    ("right_scope".into(), Value::Int(b)),
                ]),
                true,
            )
            .unwrap();
            let PhysicalPlan::HashJoinExec {
                left_key,
                right_key,
                left,
                right,
            } = bound
            else {
                unreachable!()
            };
            assert_eq!(left_key.variable, "a");
            assert_eq!(right_key.variable, "b");
            assert!(
                matches!(*left, PhysicalPlan::IndexNodeSeek { value: Value::Int(value), .. } if value == a)
            );
            assert!(
                matches!(*right, PhysicalPlan::IndexNodeSeek { value: Value::Int(value), .. } if value == b)
            );
        }
    }

    #[test]
    fn projected_index_access_rebinds_parameter_slots() {
        let template = PhysicalPlan::NodeProjectionScanExec {
            variable: "m".to_string(),
            label: "Memory".to_string(),
            access: NodeProjectionAccess::PropertyValues {
                property: "stable_id".to_string(),
                values: vec![parameter_marker(
                    "id",
                    &Value::String("first".to_string()),
                    &[],
                )],
            },
            required_properties: vec!["stable_id".to_string()],
            predicate: None,
            items: Vec::new(),
        };

        let rebound = bind_physical_plan_parameters(
            &template,
            &BTreeMap::from([("id".to_string(), Value::String("second".to_string()))]),
            true,
        )
        .unwrap();

        assert!(matches!(
            rebound,
            PhysicalPlan::NodeProjectionScanExec {
                access: NodeProjectionAccess::PropertyValues { values, .. },
                ..
            } if values == vec![Value::String("second".to_string())]
        ));
    }

    #[test]
    fn projected_union_access_rebinds_every_branch() {
        let marker = || parameter_marker("id", &Value::String("first".to_string()), &[]);
        let template = PhysicalPlan::NodeProjectionScanExec {
            variable: "m".to_string(),
            label: "Memory".to_string(),
            access: NodeProjectionAccess::PropertyUnion {
                branches: vec![
                    ExactPropertySeekBranch {
                        property: "id".to_string(),
                        values: vec![marker()],
                    },
                    ExactPropertySeekBranch {
                        property: "external_id".to_string(),
                        values: vec![marker()],
                    },
                ],
            },
            required_properties: vec!["id".to_string(), "external_id".to_string()],
            predicate: None,
            items: Vec::new(),
        };

        let rebound = bind_physical_plan_parameters(
            &template,
            &BTreeMap::from([("id".to_string(), Value::String("second".to_string()))]),
            true,
        )
        .unwrap();

        let PhysicalPlan::NodeProjectionScanExec {
            access: NodeProjectionAccess::PropertyUnion { branches },
            ..
        } = rebound
        else {
            panic!("expected projected union access");
        };
        assert!(branches
            .iter()
            .all(|branch| { branch.values == vec![Value::String("second".to_string())] }));
    }

    #[test]
    fn projected_composite_range_rebinds_prefix_and_bounds() {
        let template = PhysicalPlan::NodeProjectionScanExec {
            variable: "m".to_string(),
            label: "Memory".to_string(),
            access: NodeProjectionAccess::CompositeRange {
                seek: CompositeRangeSeek {
                    index_properties: vec!["space_id".to_string(), "created_at".to_string()],
                    equality_prefix: vec![(
                        "space_id".to_string(),
                        parameter_marker(
                            "space_id",
                            &Value::String("space:first".to_string()),
                            &[],
                        ),
                    )],
                    range_property: "created_at".to_string(),
                    lower: Some((parameter_marker("lower", &Value::Int(10), &[]), true)),
                    upper: Some((parameter_marker("upper", &Value::Int(20), &[]), false)),
                },
            },
            required_properties: vec!["space_id".to_string(), "created_at".to_string()],
            predicate: None,
            items: Vec::new(),
        };

        let rebound = bind_physical_plan_parameters(
            &template,
            &BTreeMap::from([
                (
                    "space_id".to_string(),
                    Value::String("space:second".to_string()),
                ),
                ("lower".to_string(), Value::Int(30)),
                ("upper".to_string(), Value::Int(40)),
            ]),
            true,
        )
        .unwrap();

        assert!(matches!(
            rebound,
            PhysicalPlan::NodeProjectionScanExec {
                access: NodeProjectionAccess::CompositeRange { seek },
                ..
            } if seek.equality_prefix
                == vec![(
                    "space_id".to_string(),
                    Value::String("space:second".to_string()),
                )]
                && seek.lower == Some((Value::Int(30), true))
                && seek.upper == Some((Value::Int(40), false))
        ));
    }

    #[test]
    fn pagination_parameters_remain_exact_variants() {
        let statement =
            cypher::parse("MATCH (m:Memory) RETURN m.id AS id ORDER BY m.id LIMIT $limit").unwrap();
        let parameterized = parameterize_logical_plan(
            &statement,
            &BTreeMap::from([("limit".to_string(), Value::Int(10))]),
        )
        .unwrap();

        assert_eq!(
            parameterized.cache_key.values.get("limit"),
            Some(&ParameterCacheValue::Exact(Value::Int(10)))
        );
    }

    #[test]
    fn parameters_that_change_logical_simplification_remain_exact_variants() {
        let statement = cypher::parse(
            "MATCH (t:Thread) WHERE $source IS NULL OR t.source = $source RETURN t.id AS id",
        )
        .unwrap();
        let parameterized = parameterize_logical_plan(
            &statement,
            &BTreeMap::from([("source".to_string(), Value::Null)]),
        )
        .unwrap();

        assert_eq!(
            parameterized.cache_key.values.get("source"),
            Some(&ParameterCacheValue::Exact(Value::Null))
        );
    }

    #[test]
    fn multiple_equality_parameters_share_one_rebindable_template() {
        let statement =
            cypher::parse("MATCH (m:Memory) WHERE m.id = $id AND m.kind = $kind RETURN m.id AS id")
                .unwrap();
        let parameterized = parameterize_logical_plan(
            &statement,
            &BTreeMap::from([
                ("id".to_string(), Value::String("memory-1".to_string())),
                ("kind".to_string(), Value::String("note".to_string())),
            ]),
        )
        .unwrap();

        assert_eq!(parameterized.slot_count, 2);
        assert!(parameterized
            .cache_key
            .values
            .values()
            .all(|cached| matches!(cached, ParameterCacheValue::Slot(_))));
    }

    #[test]
    fn marker_shaped_parameter_values_disable_slots() {
        let statement =
            cypher::parse("MATCH (m:Memory) WHERE m.metadata = $metadata RETURN m.id AS id")
                .unwrap();
        let marker_shaped = Value::Map(BTreeMap::from([
            (
                PARAMETER_SLOT_NAME_KEY.to_string(),
                Value::String("other".to_string()),
            ),
            (PARAMETER_SLOT_PATH_KEY.to_string(), Value::List(Vec::new())),
        ]));
        let parameterized = parameterize_logical_plan(
            &statement,
            &BTreeMap::from([("metadata".to_string(), marker_shaped.clone())]),
        )
        .unwrap();

        assert_eq!(parameterized.slot_count, 0);
        assert_eq!(
            parameterized.cache_key.values.get("metadata"),
            Some(&ParameterCacheValue::Exact(marker_shaped))
        );
    }

    #[test]
    fn single_pass_marker_collection_preserves_conflicts_variants_and_nested_paths() {
        use hawdb_plan_cypher::{LogicalPlan, Predicate, Projection, ProjectionExpression};
        let marker = |name: &str| parameter_marker(name, &Value::Int(0), &[]);

        // Multi-level nested list marker paths must match the recursive format.
        let nested = Value::List(vec![
            Value::Int(1),
            Value::List(vec![Value::String("x".into()), Value::Bool(true)]),
        ]);
        let nested_markers = parameter_marker("nested", &nested, &[]);
        let Value::List(outer) = &nested_markers else {
            panic!("expected outer list")
        };
        let Value::List(inner) = &outer[1] else {
            panic!("expected inner list")
        };
        assert_eq!(
            super::marker_name_and_path(&inner[1]),
            Some(("nested", [Value::Int(1), Value::Int(1)].as_slice()))
        );

        // Build a plan exercising conflicting uses across the lattice
        // (`None < Safe < SafeCase < Unsafe`) and expression/predicate variants.
        let scan = LogicalPlan::NodeScan {
            variable: "n".into(),
            label: "Item".into(),
        };
        let simple_case = ProjectionExpression::Case {
            operand: Some(Box::new(ProjectionExpression::Property {
                variable: "n".into(),
                property: "id".into(),
            })),
            branches: vec![(
                ProjectionExpression::Literal(marker("safe_and_case")),
                ProjectionExpression::Literal(marker("only_case")),
            )],
            otherwise: Some(Box::new(ProjectionExpression::Literal(marker(
                "case_and_unsafe",
            )))),
        };
        let unwind_rows = LogicalPlan::UnwindRows {
            expression: simple_case,
            variable: "score".into(),
            input: Box::new(scan),
        };
        let filtered = LogicalPlan::Filter {
            predicate: Predicate::And(vec![
                Predicate::PropertyEq {
                    variable: "n".into(),
                    property: "a".into(),
                    value: marker("safe_and_case"),
                },
                Predicate::PropertyEq {
                    variable: "n".into(),
                    property: "b".into(),
                    value: marker("safe_and_unsafe"),
                },
                Predicate::ExpressionIn {
                    expression: ProjectionExpression::Literal(marker("expr_in_unsafe")),
                    values: vec![marker("expr_in_safe")],
                },
                Predicate::IdEq {
                    variable: "n".into(),
                    value: marker("safe_and_unsafe"),
                },
            ]),
            input: Box::new(unwind_rows),
        };
        let rel_vis = LogicalPlan::Project {
            items: vec![Projection {
                name: "ep".into(),
                expression: ProjectionExpression::RelationshipValueEndpoint {
                    relationship: Box::new(ProjectionExpression::Literal(marker(
                        "case_and_unsafe",
                    ))),
                    endpoint: hawdb_core::RelationshipEndpoint::Start,
                    visibility: Some(Box::new(Predicate::PropertyEq {
                        variable: "n".into(),
                        property: "vis".into(),
                        value: marker("vis_demoted_unsafe"),
                    })),
                },
            }],
            input: Box::new(filtered),
        };
        let uses = super::collect_marker_uses(&rel_vis, 0);
        for (name, expected) in [
            ("only_case", MarkerUse::SafeCase),
            ("safe_and_case", MarkerUse::SafeCase),
            ("case_and_unsafe", MarkerUse::Unsafe),
            ("safe_and_unsafe", MarkerUse::Unsafe),
            ("expr_in_unsafe", MarkerUse::Unsafe),
            ("expr_in_safe", MarkerUse::Safe),
            ("vis_demoted_unsafe", MarkerUse::Unsafe),
            ("absent", MarkerUse::None),
        ] {
            assert_eq!(uses.get(name), expected, "{name}");
            assert_eq!(
                marker_use_in_logical_plan(&rel_vis, name),
                expected,
                "{name}"
            );
        }

        // ShortestPath: endpoints are Unsafe even when visibility predicate is Safe.
        let sp = LogicalPlan::ShortestPath {
            source_variable: "a".into(),
            source_label: "Item".into(),
            source_id: marker("sp_endpoint"),
            source_visibility_predicate: Some(Predicate::PropertyEq {
                variable: "a".into(),
                property: "visible".into(),
                value: marker("sp_vis"),
            }),
            rel_type: "LINK".into(),
            direction: hawdb_core::RelationshipDirection::Outgoing,
            target_variable: "b".into(),
            target_label: "Item".into(),
            target_id: marker("sp_vis"),
            target_visibility_predicate: Some(Predicate::PropertyEq {
                variable: "b".into(),
                property: "visible".into(),
                value: marker("sp_target_vis"),
            }),
            min_hops: 1,
            max_hops: 3,
            returns: Vec::new(),
        };
        let sp_uses = super::collect_marker_uses(&sp, 0);
        assert_eq!(sp_uses.get("sp_endpoint"), MarkerUse::Unsafe);
        assert_eq!(sp_uses.get("sp_vis"), MarkerUse::Unsafe);
        assert_eq!(sp_uses.get("sp_target_vis"), MarkerUse::Safe);

        // Explicit child-arm traversal (Binary / ListComprehension / MapLiteral)
        // must match the prior all_children walk identically.
        let nested_expr = LogicalPlan::UnwindRows {
            expression: ProjectionExpression::MapLiteral(vec![(
                "k".into(),
                ProjectionExpression::ListComprehension(Box::new(
                    hawdb_plan_cypher::ListComprehensionProjection {
                        variable: "x".into(),
                        list: ProjectionExpression::Binary {
                            left: Box::new(ProjectionExpression::Literal(marker("bin_l"))),
                            op: hawdb_plan_cypher::ScalarBinaryOp::Add,
                            right: Box::new(ProjectionExpression::Literal(marker("bin_r"))),
                        },
                        predicate: Some(ProjectionExpression::Literal(marker("comp_pred"))),
                        projection: Some(ProjectionExpression::Literal(marker("comp_proj"))),
                    },
                )),
            )]),
            variable: "row".into(),
            input: Box::new(LogicalPlan::NodeScan {
                variable: "n".into(),
                label: "Item".into(),
            }),
        };
        let nested_uses = super::collect_marker_uses(&nested_expr, 0);
        for name in ["bin_l", "bin_r", "comp_pred", "comp_proj"] {
            assert_eq!(nested_uses.get(name), MarkerUse::Safe, "{name}");
        }

        // Inline-to-HashMap spill must preserve conflicts past INLINE_MARKER_USES.
        let mut spill = super::MarkerUses::new(0);
        let names: Vec<String> = (0..12).map(|i| format!("p{i}")).collect();
        for name in &names {
            spill.record(name, MarkerUse::Safe);
        }
        spill.record(&names[0], MarkerUse::SafeCase);
        spill.record(&names[10], MarkerUse::Unsafe);
        assert_eq!(spill.get(&names[0]), MarkerUse::SafeCase);
        assert_eq!(spill.get(&names[5]), MarkerUse::Safe);
        assert_eq!(spill.get(&names[10]), MarkerUse::Unsafe);
        assert_eq!(spill.get("missing"), MarkerUse::None);

        // Nested simple CASE inside an unsafe Project parent must demote to Unsafe,
        // while a top-level simple CASE in Project stays SafeCase.
        let make_simple_case = |param: &str| ProjectionExpression::Case {
            operand: Some(Box::new(ProjectionExpression::Property {
                variable: "n".into(),
                property: "id".into(),
            })),
            branches: vec![(
                ProjectionExpression::Literal(marker(param)),
                ProjectionExpression::Literal(Value::Int(1)),
            )],
            otherwise: None,
        };
        let nested_case_project = LogicalPlan::Project {
            items: vec![
                Projection {
                    name: "top_case".into(),
                    expression: make_simple_case("top_case_param"),
                },
                Projection {
                    name: "nested_case".into(),
                    expression: ProjectionExpression::Binary {
                        left: Box::new(make_simple_case("nested_case_param")),
                        op: hawdb_plan_cypher::ScalarBinaryOp::Add,
                        right: Box::new(ProjectionExpression::Literal(Value::Int(1))),
                    },
                },
            ],
            input: Box::new(LogicalPlan::NodeScan {
                variable: "n".into(),
                label: "Item".into(),
            }),
        };
        let nested_case_uses = super::collect_marker_uses(&nested_case_project, 0);
        assert_eq!(nested_case_uses.get("top_case_param"), MarkerUse::SafeCase);
        assert_eq!(nested_case_uses.get("nested_case_param"), MarkerUse::Unsafe);

        // slot_count == 0 with an omitted unused parameter must match direct planning.
        let statement =
            cypher::parse("MATCH (n:Item) RETURN CASE WHEN n.id = $x THEN 1 ELSE 0 END AS r")
                .unwrap();
        let params = BTreeMap::from([
            ("x".into(), Value::Int(7)),
            ("unused".into(), Value::String("ignored".into())),
        ]);
        let plan = parameterize_logical_plan(&statement, &params).unwrap();
        assert_eq!(plan.slot_count(), 0);
        assert!(!plan.cache_key().values.contains_key("unused"));
        assert_eq!(
            plan.logical(),
            &hawdb_plan_cypher::plan_with_params(&statement, &params).unwrap()
        );
    }
}

// Retained query ownership: ParameterCacheValue.
impl hawdb_core::RetainedHeapBytes for ParameterCacheValue {
    fn retained_heap_bytes(&self) -> Option<usize> {
        match self {
            Self::Slot(value0) => hawdb_core::checked_retained_heap_sum([
                hawdb_core::RetainedHeapBytes::retained_heap_bytes(value0),
            ]),
            Self::CaseSlot(value0) => hawdb_core::checked_retained_heap_sum([
                hawdb_core::RetainedHeapBytes::retained_heap_bytes(value0),
            ]),
            Self::Exact(value0) => hawdb_core::checked_retained_heap_sum([
                hawdb_core::RetainedHeapBytes::retained_heap_bytes(value0),
            ]),
        }
    }
}

// Retained query ownership: ParameterValueShape.
impl hawdb_core::RetainedHeapBytes for ParameterValueShape {
    fn retained_heap_bytes(&self) -> Option<usize> {
        match self {
            Self::Null => hawdb_core::checked_retained_heap_sum([]),
            Self::Bool => hawdb_core::checked_retained_heap_sum([]),
            Self::Int => hawdb_core::checked_retained_heap_sum([]),
            Self::Float => hawdb_core::checked_retained_heap_sum([]),
            Self::String => hawdb_core::checked_retained_heap_sum([]),
            Self::Binary => hawdb_core::checked_retained_heap_sum([]),
            Self::Decimal(kind) => hawdb_core::RetainedHeapBytes::retained_heap_bytes(kind),
            Self::Vector(value0) => hawdb_core::checked_retained_heap_sum([
                hawdb_core::RetainedHeapBytes::retained_heap_bytes(value0),
            ]),
            Self::Uuid => hawdb_core::checked_retained_heap_sum([]),
            Self::Date
            | Self::LocalTime
            | Self::LocalDateTime
            | Self::DateTime
            | Self::Duration => hawdb_core::checked_retained_heap_sum([]),
            Self::List(value0) => hawdb_core::checked_retained_heap_sum([
                hawdb_core::RetainedHeapBytes::retained_heap_bytes(value0),
            ]),
            Self::Map(value0) => hawdb_core::checked_retained_heap_sum([
                hawdb_core::RetainedHeapBytes::retained_heap_bytes(value0),
            ]),
        }
    }
}

// Retained query ownership: PlanParameterCacheKey.
hawdb_core::impl_retained_heap_for_struct!(PlanParameterCacheKey { values });
