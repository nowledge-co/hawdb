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

use super::*;
use hawdb_cypher::{
    ArithmeticOp, Clause, ClauseKind, NodePattern, PathSearch, PredicateExpression,
    ProjectionClause, QueryPipeline, RelationshipPattern,
};

mod correlated;
mod endpoints;
mod graph_slots;
mod imports;
mod mutation;
mod normalize;
mod path;
mod pattern_properties;
mod procedure;
#[cfg(test)]
mod tests;

pub use graph_slots::with_legacy_graph_group_keys;

/// Migration entrypoint for the ordered-clause binder.
#[doc(hidden)]
pub fn plan_pipeline_query(
    query: &str,
    parameters: &BTreeMap<String, Value>,
) -> Result<LogicalPlan> {
    plan_pipeline(&hawdb_cypher::parse_pipeline(query)?, parameters)
}

#[doc(hidden)]
pub fn plan_pipeline(
    query: &QueryPipeline,
    parameters: &BTreeMap<String, Value>,
) -> Result<LogicalPlan> {
    bind_pipeline(query, parameters)
}

/// Plans a pipeline already parsed through a supported statement entrypoint.
#[doc(hidden)]
pub fn plan_parsed_pipeline_query(
    query: &QueryPipeline,
    parameters: &BTreeMap<String, Value>,
) -> Result<LogicalPlan> {
    let plan = bind_pipeline(query, parameters)?;
    // Every read shape, including statements with several WITH clauses, uses
    // the same structural normalization; parameters it moves into seeks and
    // expands remain template slots or exact cache guards (#1425). Ranked
    // evidence normalizes its input at the aggregate boundary; retain its outer
    // aliases so final ORDER BY/LIMIT can select bounded TopN.
    let ranked_evidence = query.clauses.iter().any(|clause| match &clause.kind {
        ClauseKind::With(projection) | ClauseKind::Return(projection) => projection
            .items
            .iter()
            .any(|item| contains_ranked_evidence(&item.expression)),
        _ => false,
    });
    if ranked_evidence {
        Ok(plan)
    } else {
        Ok(normalize::normalize(plan))
    }
}

pub(super) fn normalize_ranked_input(plan: LogicalPlan) -> LogicalPlan {
    normalize::normalize(plan)
}

fn contains_ranked_evidence(expression: &ReturnExpression) -> bool {
    match &expression.kind {
        ReturnExpressionKind::Aggregate(AggregateExpression::CollectTop { .. }) => true,
        kind => {
            let mut found = false;
            kind.all_children(|child| {
                found = contains_ranked_evidence(child);
                !found
            });
            found
        }
    }
}

/// Migration entrypoint with structural read-plan normalization enabled.
#[doc(hidden)]
pub fn plan_normalized_pipeline_query(
    query: &str,
    parameters: &BTreeMap<String, Value>,
) -> Result<LogicalPlan> {
    plan_pipeline_query(query, parameters).map(normalize::normalize)
}

struct GraphScope<'a>(&'a Scope);

impl NameLookup for GraphScope<'_> {
    fn contains_name(&self, name: &str) -> bool {
        matches!(self.0 .0.get(name), Some(BindingType::Graph { .. }))
    }

    fn insert_names_into(&self, out: &mut BTreeSet<String>) {
        out.extend(self.0 .0.iter().filter_map(|(name, kind)| {
            matches!(kind, BindingType::Graph { .. }).then_some(name.clone())
        }));
    }
}

struct ColumnScope<'a>(&'a Scope);

impl NameLookup for ColumnScope<'_> {
    fn contains_name(&self, name: &str) -> bool {
        matches!(
            self.0 .0.get(name),
            Some(
                BindingType::Scalar
                    | BindingType::Unwound
                    | BindingType::Path
                    | BindingType::RelationshipList
                    | BindingType::Graph {
                        column: Some(_),
                        ..
                    }
            )
        )
    }

    fn insert_names_into(&self, out: &mut BTreeSet<String>) {
        out.extend(self.0 .0.iter().filter_map(|(name, kind)| {
            matches!(
                kind,
                BindingType::Scalar
                    | BindingType::Unwound
                    | BindingType::Path
                    | BindingType::RelationshipList
                    | BindingType::Graph {
                        column: Some(_),
                        ..
                    }
            )
            .then_some(name.clone())
        }));
    }
}

struct ProjectedColumns<'a> {
    names: &'a [String],
    slots: &'a BTreeMap<String, GraphEntityKind>,
}

impl NameLookup for ProjectedColumns<'_> {
    fn contains_name(&self, name: &str) -> bool {
        !self.slots.contains_key(name) && self.names.iter().any(|candidate| candidate == name)
    }

    fn insert_names_into(&self, out: &mut BTreeSet<String>) {
        out.extend(
            self.names
                .iter()
                .filter(|name| !self.slots.contains_key(*name))
                .cloned(),
        );
    }
}

#[derive(Clone)]
enum BindingType {
    Graph {
        kind: GraphEntityKind,
        column: Option<String>,
    },
    Scalar,
    /// A value column bound by UNWIND. It reads as a scalar column, but a
    /// later MATCH may use it as a bound node: list element types are not
    /// tracked statically, so the MATCH import checks at runtime that each
    /// value is a node (NULL matches nothing).
    Unwound,
    UnmaterializedPath,
    /// A path value column bound by a shortest-path pattern.
    Path,
    /// A list of relationship values bound by a bounded variable-length pattern.
    RelationshipList,
}

#[derive(Clone, Default)]
struct Scope(BTreeMap<String, BindingType>);

impl Scope {
    fn graph_view(&self) -> GraphScope<'_> {
        GraphScope(self)
    }

    fn column_view(&self) -> ColumnScope<'_> {
        ColumnScope(self)
    }

    fn graph_names(&self) -> BTreeSet<String> {
        self.0
            .iter()
            .filter_map(|(name, kind)| {
                matches!(kind, BindingType::Graph { .. }).then_some(name.clone())
            })
            .collect()
    }

    #[cfg(test)]
    fn all_names(&self) -> BTreeSet<String> {
        self.0
            .iter()
            .filter_map(|(name, kind)| {
                (!matches!(kind, BindingType::UnmaterializedPath)).then_some(name.clone())
            })
            .collect()
    }

    fn contains_predicate_name(&self, name: &str) -> bool {
        self.0
            .get(name)
            .is_some_and(|kind| !matches!(kind, BindingType::UnmaterializedPath))
    }

    fn has_graph_imports(&self) -> bool {
        self.0.values().any(|binding| {
            matches!(
                binding,
                BindingType::Graph {
                    column: Some(_),
                    ..
                }
            )
        })
    }

    fn imports(&self) -> Vec<GraphBindingImport> {
        self.0
            .iter()
            .filter_map(|(variable, binding)| match binding {
                BindingType::Graph {
                    kind,
                    column: Some(column),
                } => Some(GraphBindingImport {
                    variable: variable.clone(),
                    column: column.clone(),
                    kind: *kind,
                }),
                _ => None,
            })
            .collect()
    }

    fn bind_graph(
        &mut self,
        name: &str,
        kind: GraphEntityKind,
        introduced: &mut Vec<String>,
    ) -> Result<()> {
        match self.0.get(name) {
            Some(BindingType::Graph { kind: previous, .. }) if *previous == kind => Ok(()),
            Some(_) => Err(HawDBError::Semantic(format!(
                "variable '{name}' has an incompatible MATCH type"
            ))),
            None => {
                self.0
                    .insert(name.to_string(), BindingType::Graph { kind, column: None });
                introduced.push(name.to_string());
                Ok(())
            }
        }
    }

    /// Turns UNWIND variables that `patterns` use as nodes into imported
    /// node bindings read from their value column. Call before `imports`.
    fn adopt_unwound_nodes(&mut self, patterns: &[hawdb_cypher::MatchPattern]) {
        let nodes = patterns.iter().flat_map(|pattern| {
            std::iter::once(&pattern.first).chain(pattern.steps.iter().map(|step| &step.target))
        });
        for node in nodes {
            if let Some(binding @ BindingType::Unwound) = self.0.get_mut(&node.variable) {
                *binding = BindingType::Graph {
                    kind: GraphEntityKind::Node,
                    column: Some(node.variable.clone()),
                };
            }
        }
    }

    fn materialized(&mut self) {
        for binding in self.0.values_mut() {
            if let BindingType::Graph { column, .. } = binding {
                *column = None;
            }
        }
    }
}

fn bind_pipeline(
    query: &QueryPipeline,
    parameters: &BTreeMap<String, Value>,
) -> Result<LogicalPlan> {
    let mut plan = bind_pipeline_clauses(query, parameters)?;
    endpoints::resolve(&mut plan)?;
    Ok(plan)
}

fn bind_pipeline_clauses(
    query: &QueryPipeline,
    parameters: &BTreeMap<String, Value>,
) -> Result<LogicalPlan> {
    if query.clauses.len() > 32 {
        return Err(HawDBError::Semantic(
            "query exceeds maximum clause depth".to_string(),
        ));
    }
    let has_mutation = query.clauses.iter().any(|clause| {
        matches!(
            clause.kind,
            ClauseKind::Create(_)
                | ClauseKind::Merge { .. }
                | ClauseKind::Set(_)
                | ClauseKind::Delete { .. }
        )
    });
    if has_mutation {
        reject_mutation_rel_type_disjunction(query)?;
    }
    if has_mutation
        && matches!(
            query.clauses.first().map(|clause| &clause.kind),
            Some(ClauseKind::Unwind { .. })
        )
    {
        return mutation::bind_unwind_mutation_pipeline(query, parameters);
    }
    if query
        .clauses
        .iter()
        .skip(1)
        .any(|clause| matches!(clause.kind, ClauseKind::LoadCsv(_)))
    {
        return Err(HawDBError::Semantic(
            "LOAD CSV is supported only as the first clause of a query".to_string(),
        ));
    }
    if matches!(
        query.clauses.first().map(|clause| &clause.kind),
        Some(ClauseKind::LoadCsv(_))
    ) && query.clauses.iter().any(|clause| {
        matches!(
            clause.kind,
            ClauseKind::Create(_)
                | ClauseKind::Merge { .. }
                | ClauseKind::Set(_)
                | ClauseKind::Delete { .. }
        )
    }) {
        return mutation::bind_load_csv_mutation_pipeline(query, parameters);
    }
    let lowered;
    let query = if !has_mutation && pattern_properties::needs_lowering(query) {
        lowered = pattern_properties::lower(query)?;
        &lowered
    } else {
        query
    };
    if let Some(plan) = bind_optional_relationship_count_sum(query, parameters) {
        return plan;
    }
    if let Some(plan) = bind_thread_repair_stats(query, parameters) {
        return plan;
    }
    if let Some(plan) = bind_optional_degree_pipeline(query, parameters) {
        return plan;
    }
    if has_mutation {
        return mutation::bind_mutation_pipeline(query, parameters);
    }
    if matches!(
        query.clauses.first().map(|clause| &clause.kind),
        Some(ClauseKind::Call { .. })
    ) {
        return procedure::bind_procedure_pipeline(query, parameters);
    }
    path::reject_shortest_path_predicates(&query.clauses)?;
    // The original endpoint-id `ALL SHORTEST` MATCH ... RETURN shape keeps its
    // dedicated operator and results. Every other shortest-path pattern is
    // bound as a correlated MATCH step. When neither binder accepts the query,
    // report the original binder's error so existing refusals are unchanged.
    if query.clauses.iter().any(|clause| {
        matches!(&clause.kind,
        ClauseKind::Match { patterns, .. } if patterns.iter().any(|pattern|
            pattern.steps.iter().any(|step| step.relationship.search == PathSearch::AllShortest)))
    }) {
        return match path::bind_shortest_path_pipeline(query, parameters) {
            Ok(plan) => Ok(plan),
            Err(legacy) => bind_read_clauses(&query.clauses, None, Scope::default(), parameters)
                .map_err(|_| legacy),
        };
    }
    bind_read_clauses(&query.clauses, None, Scope::default(), parameters)
}

fn bind_optional_relationship_count_sum(
    query: &QueryPipeline,
    parameters: &BTreeMap<String, Value>,
) -> Option<Result<LogicalPlan>> {
    let [initial, first_optional, second_optional, final_return] = query.clauses.as_slice() else {
        return None;
    };
    let ClauseKind::Match {
        optional: false,
        patterns,
        predicate: None,
    } = &initial.kind
    else {
        return None;
    };
    let [initial_pattern] = patterns.as_slice() else {
        return None;
    };
    if initial_pattern.variable.is_some() || !initial_pattern.steps.is_empty() {
        return None;
    }
    let source = &initial_pattern.first;
    if source.anonymous {
        return None;
    }
    let source_properties = match bind_properties(&source.properties, parameters) {
        Ok(properties) => properties,
        Err(error) => return Some(Err(error)),
    };
    let first_leg = bind_optional_count_leg(first_optional, source, parameters)?;
    let (first_variable, mut first_leg) = match first_leg {
        Ok(leg) => leg,
        Err(error) => return Some(Err(error)),
    };
    let second_leg = bind_optional_count_leg(second_optional, source, parameters)?;
    let (second_variable, mut second_leg) = match second_leg {
        Ok(leg) => leg,
        Err(error) => return Some(Err(error)),
    };
    let (first_distinct, second_distinct) =
        count_sum_return(final_return, &first_variable, &second_variable)?;
    first_leg.distinct = first_distinct;
    second_leg.distinct = second_distinct;
    Some(Ok(LogicalPlan::OptionalRelationshipCountSum {
        variable: source.variable.clone(),
        label: source.label.clone(),
        properties: source_properties,
        legs: vec![first_leg, second_leg],
        output: format!(
            "(count({}) + count({}))",
            display_count_variable(&first_variable, first_distinct),
            display_count_variable(&second_variable, second_distinct)
        ),
    }))
}

fn bind_optional_count_leg(
    clause: &Clause,
    source: &NodePattern,
    parameters: &BTreeMap<String, Value>,
) -> Option<Result<(String, RelationshipCountLeg)>> {
    let ClauseKind::Match {
        optional: true,
        patterns,
        predicate,
    } = &clause.kind
    else {
        return None;
    };
    let [pattern] = patterns.as_slice() else {
        return None;
    };
    if pattern.variable.is_some() {
        return None;
    }
    let [step] = pattern.steps.as_slice() else {
        return None;
    };
    let relationship = &step.relationship;
    let Some(variable) = &relationship.variable else {
        return None;
    };
    // A count leg reads one type; a disjunction keeps the general MATCH.
    if relationship.search != PathSearch::All
        || relationship.min_hops != 1
        || relationship.max_hops != 1
        || !relationship.properties.is_empty()
        || !relationship.rel_type_disjunction.is_empty()
        || relationship.predicate.is_some()
    {
        return None;
    }
    let direction = if pattern.first.variable == source.variable
        && pattern.first.label.is_empty()
        && pattern.first.properties.is_empty()
        && step.target.anonymous
        && step.target.properties.is_empty()
    {
        relationship.direction
    } else if step.target.variable == source.variable
        && step.target.label.is_empty()
        && step.target.properties.is_empty()
        && pattern.first.anonymous
        && pattern.first.properties.is_empty()
    {
        reverse_relationship_direction(relationship.direction)
    } else {
        return None;
    };
    let filter = match bind_optional_count_filter(predicate.as_ref(), variable, parameters) {
        Some(Ok(filter)) => filter,
        Some(Err(error)) => return Some(Err(error)),
        None => return None,
    };
    Some(Ok((
        variable.clone(),
        RelationshipCountLeg {
            rel_type: relationship.rel_type.clone(),
            direction,
            distinct: false,
            filter,
        },
    )))
}

fn bind_optional_count_filter(
    predicate: Option<&PredicateExpression>,
    relationship_variable: &str,
    parameters: &BTreeMap<String, Value>,
) -> Option<Result<Option<RelationshipCountFilter>>> {
    let Some(predicate) = predicate else {
        return Some(Ok(None));
    };
    let mut terms = Vec::new();
    collect_or_terms(&predicate.kind, &mut terms);
    if terms.len() != 3 {
        return None;
    }
    let mut property = None;
    let mut non_empty = None;
    let mut saw_null = false;
    let mut saw_empty = false;
    for term in &terms {
        match term {
            PropertyPredicate::NotEq {
                variable,
                property: candidate,
                value,
            } if variable == relationship_variable => {
                if property.is_some_and(|property| property != candidate)
                    || non_empty.replace(value).is_some()
                {
                    return None;
                }
                property = Some(candidate);
            }
            PropertyPredicate::IsNull {
                variable,
                property: candidate,
            } if variable == relationship_variable => {
                if property.is_some_and(|property| property != candidate) || saw_null {
                    return None;
                }
                property = Some(candidate);
                saw_null = true;
            }
            PropertyPredicate::Eq {
                variable,
                property: candidate,
                value,
            } if variable == relationship_variable
                && matches!(value.kind, ValueExpressionKind::Literal(Value::String(ref value)) if value.is_empty()) =>
            {
                if property.is_some_and(|property| property != candidate) || saw_empty {
                    return None;
                }
                property = Some(candidate);
                saw_empty = true;
            }
            _ => return None,
        }
    }
    let (Some(property), Some(value)) = (property, non_empty) else {
        return None;
    };
    if !saw_null || !saw_empty {
        return None;
    }
    Some(bind_value(value, parameters).map(|value| {
        Some(RelationshipCountFilter::PropertyNotEqOrEmpty {
            property: property.clone(),
            value,
        })
    }))
}

fn collect_or_terms<'a>(predicate: &'a PropertyPredicate, terms: &mut Vec<&'a PropertyPredicate>) {
    match predicate {
        PropertyPredicate::Or(children) => {
            for child in children {
                collect_or_terms(child, terms);
            }
        }
        predicate => terms.push(predicate),
    }
}

fn count_sum_return(
    clause: &Clause,
    first_variable: &str,
    second_variable: &str,
) -> Option<(bool, bool)> {
    let ClauseKind::Return(projection) = &clause.kind else {
        return None;
    };
    if projection.distinct
        || projection.predicate.is_some()
        || !projection.order_by.is_empty()
        || projection.offset.is_some()
        || projection.limit.is_some()
    {
        return None;
    }
    let [item] = projection.items.as_slice() else {
        return None;
    };
    if item.alias.is_some() {
        return None;
    }
    let ReturnExpressionKind::Arithmetic { first, rest } = &item.expression.kind else {
        return None;
    };
    let [(ArithmeticOp::Add, second)] = rest.as_slice() else {
        return None;
    };
    Some((
        count_variable(first, first_variable)?,
        count_variable(second, second_variable)?,
    ))
}

fn count_variable(expression: &ReturnExpression, variable: &str) -> Option<bool> {
    let ReturnExpressionKind::Aggregate(AggregateExpression::CountVariable {
        variable: candidate,
        distinct,
    }) = &expression.kind
    else {
        return None;
    };
    (candidate == variable).then_some(*distinct)
}

fn display_count_variable(variable: &str, distinct: bool) -> String {
    if distinct {
        format!("DISTINCT {variable}")
    } else {
        variable.to_string()
    }
}

/// Derives the fixed-schema thread repair summary only after validating every
/// clause that contributes to the specialized executor's output. Similar
/// optional-match pipelines keep their general logical representation.
fn bind_thread_repair_stats(
    query: &QueryPipeline,
    parameters: &BTreeMap<String, Value>,
) -> Option<Result<LogicalPlan>> {
    let [initial, identity_match, first_with, message_match, second_with, memory_match, final_return] =
        query.clauses.as_slice()
    else {
        return None;
    };
    let source = required_single_node(initial)?;
    let (identity, identity_ref_property) = thread_repair_identity_match(identity_match, source)?;
    if !thread_repair_projection(
        first_with,
        source.variable.as_str(),
        &identity.variable,
        "identity_refs",
    ) {
        return None;
    }
    let (message_rel_type, message) = thread_repair_optional_expand(message_match, source)?;
    if !thread_repair_second_projection(
        second_with,
        source.variable.as_str(),
        "identity_refs",
        &message.variable,
        "legacy_messages",
    ) {
        return None;
    }
    let (memory_rel_type, memory) = thread_repair_optional_expand(memory_match, source)?;
    let (offset_expr, limit_expr) = thread_repair_return(
        final_return,
        source.variable.as_str(),
        "identity_refs",
        "legacy_messages",
        &memory.variable,
    )?;

    let offset = match offset_expr
        .map(|value| bind_pagination_value(value, parameters, "offset"))
        .transpose()
    {
        Ok(value) => value.unwrap_or(0),
        Err(error) => return Some(Err(error)),
    };
    let limit = match limit_expr
        .map(|value| bind_pagination_value(value, parameters, "limit"))
        .transpose()
    {
        Ok(value) => value,
        Err(error) => return Some(Err(error)),
    };
    let plan = LogicalPlan::ThreadRepairStats {
        label: source.label.clone(),
        identity_label: identity.label.clone(),
        identity_ref_property,
        thread_id_property: "id".to_string(),
        message_rel_type,
        message_label: message.label.clone(),
        memory_rel_type,
        memory_label: memory.label.clone(),
    };
    if offset != 0 || limit.is_some() {
        Some(Ok(LogicalPlan::Limit {
            offset,
            limit,
            input: Box::new(plan),
        }))
    } else {
        Some(Ok(plan))
    }
}

fn required_single_node(clause: &Clause) -> Option<&NodePattern> {
    let ClauseKind::Match {
        optional: false,
        patterns,
        predicate: None,
    } = &clause.kind
    else {
        return None;
    };
    let [pattern] = patterns.as_slice() else {
        return None;
    };
    (!pattern.variable.is_some()
        && pattern.steps.is_empty()
        && !pattern.first.anonymous
        && !pattern.first.variable.is_empty()
        && pattern.first.properties.is_empty())
    .then_some(&pattern.first)
}

fn thread_repair_identity_match<'a>(
    clause: &'a Clause,
    source: &NodePattern,
) -> Option<(&'a NodePattern, String)> {
    let ClauseKind::Match {
        optional: true,
        patterns,
        predicate: Some(predicate),
    } = &clause.kind
    else {
        return None;
    };
    let [pattern] = patterns.as_slice() else {
        return None;
    };
    let identity = &pattern.first;
    if pattern.variable.is_some()
        || !pattern.steps.is_empty()
        || identity.anonymous
        || identity.variable.is_empty()
        || !identity.properties.is_empty()
    {
        return None;
    }
    let PropertyPredicate::ExpressionEq { expression, value } = &predicate.kind else {
        return None;
    };
    let (identity_variable, identity_property) = scalar_property(expression)?;
    (identity_variable == identity.variable
        && scalar_property(value) == Some((source.variable.as_str(), "id")))
    .then_some((identity, identity_property.to_string()))
}

fn thread_repair_optional_expand<'a>(
    clause: &'a Clause,
    source: &NodePattern,
) -> Option<(String, &'a NodePattern)> {
    let ClauseKind::Match {
        optional: true,
        patterns,
        predicate: None,
    } = &clause.kind
    else {
        return None;
    };
    let [pattern] = patterns.as_slice() else {
        return None;
    };
    let [step] = pattern.steps.as_slice() else {
        return None;
    };
    let relationship = &step.relationship;
    if pattern.variable.is_some()
        || pattern.first.variable != source.variable
        || pattern.first.anonymous
        || !pattern.first.label.is_empty()
        || !pattern.first.properties.is_empty()
        || relationship.variable.is_some()
        || relationship.rel_type.is_empty()
        || !relationship.rel_type_disjunction.is_empty()
        || !relationship.properties.is_empty()
        || relationship.predicate.is_some()
        || relationship.direction != RelationshipDirection::Outgoing
        || relationship.search != PathSearch::All
        || relationship.min_hops != 1
        || relationship.max_hops != 1
        || step.target.anonymous
        || step.target.variable.is_empty()
        || !step.target.properties.is_empty()
    {
        return None;
    }
    Some((relationship.rel_type.clone(), &step.target))
}

fn thread_repair_projection(clause: &Clause, source: &str, counted: &str, alias: &str) -> bool {
    let Some(projection) = plain_with_projection(clause) else {
        return false;
    };
    let [source_item, count] = projection.items.as_slice() else {
        return false;
    };
    is_unaliased_variable(source_item, source) && is_count_alias(count, counted, alias)
}

fn thread_repair_second_projection(
    clause: &Clause,
    source: &str,
    retained: &str,
    counted: &str,
    alias: &str,
) -> bool {
    let Some(projection) = plain_with_projection(clause) else {
        return false;
    };
    let [source_item, retained_item, count] = projection.items.as_slice() else {
        return false;
    };
    is_unaliased_variable(source_item, source)
        && is_unaliased_variable(retained_item, retained)
        && is_count_alias(count, counted, alias)
}

fn plain_with_projection(clause: &Clause) -> Option<&ProjectionClause> {
    let ClauseKind::With(projection) = &clause.kind else {
        return None;
    };
    (!projection.distinct
        && projection.predicate.is_none()
        && projection.order_by.is_empty()
        && projection.offset.is_none()
        && projection.limit.is_none())
    .then_some(projection)
}

fn is_count_alias(item: &ReturnItem, variable: &str, alias: &str) -> bool {
    item.alias.as_deref() == Some(alias)
        && matches!(
            &item.expression.kind,
            ReturnExpressionKind::Aggregate(AggregateExpression::CountVariable {
                variable: candidate,
                distinct: false,
            }) if candidate == variable
        )
}

fn thread_repair_return<'a>(
    clause: &'a Clause,
    source: &str,
    identity_refs: &str,
    legacy_messages: &str,
    memory: &str,
) -> Option<(Option<&'a ValueExpression>, Option<&'a ValueExpression>)> {
    let ClauseKind::Return(projection) = &clause.kind else {
        return None;
    };
    if projection.distinct || projection.predicate.is_some() {
        return None;
    }
    let [id, thread_id, space_id, message_count, identity, messages, memories] =
        projection.items.as_slice()
    else {
        return None;
    };
    if !is_unaliased_property(id, source, "id")
        || !is_unaliased_property(thread_id, source, "thread_id")
        || !is_thread_repair_space_id(space_id, source)
        || !is_thread_repair_message_count(message_count, source)
        || !is_unaliased_variable(identity, identity_refs)
        || !is_unaliased_variable(messages, legacy_messages)
        || !is_count_variable(memories, memory)
    {
        return None;
    }
    let [order] = projection.order_by.as_slice() else {
        return None;
    };
    matches!(
        (&order.expression, order.direction),
        (OrderExpression::Property { variable, property }, hawdb_cypher::OrderDirection::Asc)
            if variable == source && property == "id"
    )
    .then_some((projection.offset.as_ref(), projection.limit.as_ref()))
}

fn is_unaliased_property(item: &ReturnItem, variable: &str, property: &str) -> bool {
    item.alias.is_none()
        && matches!(
            &item.expression.kind,
            ReturnExpressionKind::Value(expression)
                if scalar_property(expression) == Some((variable, property))
        )
}

fn is_thread_repair_space_id(item: &ReturnItem, source: &str) -> bool {
    if item.alias.is_some() {
        return false;
    }
    let ReturnExpressionKind::Value(expression) = &item.expression.kind else {
        return false;
    };
    matches!(
        &expression.kind,
        ScalarExpressionKind::DefaultIfNullOrEq {
            variable,
            property,
            empty,
            default,
        } if variable == source
            && property == "space_id"
            && is_string_literal(empty, "")
            && is_string_literal(default, "default")
    )
}

fn is_thread_repair_message_count(item: &ReturnItem, source: &str) -> bool {
    if item.alias.is_some() {
        return false;
    }
    let ReturnExpressionKind::Value(expression) = &item.expression.kind else {
        return false;
    };
    let ScalarExpressionKind::Coalesce(expressions) = &expression.kind else {
        return false;
    };
    let [property, default] = expressions.as_slice() else {
        return false;
    };
    scalar_property(property) == Some((source, "message_count")) && is_int_scalar(default, 0)
}

fn is_count_variable(item: &ReturnItem, variable: &str) -> bool {
    item.alias.is_none()
        && matches!(
            &item.expression.kind,
            ReturnExpressionKind::Aggregate(AggregateExpression::CountVariable {
                variable: candidate,
                distinct: false,
            }) if candidate == variable
        )
}

fn scalar_property(expression: &ScalarExpression) -> Option<(&str, &str)> {
    let ScalarExpressionKind::Property { variable, property } = &expression.kind else {
        return None;
    };
    Some((variable, property))
}

fn is_string_literal(expression: &ValueExpression, expected: &str) -> bool {
    matches!(
        &expression.kind,
        ValueExpressionKind::Literal(Value::String(value)) if value == expected
    )
}

fn is_int_scalar(expression: &ScalarExpression, expected: i64) -> bool {
    matches!(
        &expression.kind,
        ScalarExpressionKind::Value(value)
            if matches!(&value.kind, ValueExpressionKind::Literal(Value::Int(value)) if *value == expected)
    )
}

fn reverse_relationship_direction(direction: RelationshipDirection) -> RelationshipDirection {
    match direction {
        RelationshipDirection::Outgoing => RelationshipDirection::Incoming,
        RelationshipDirection::Incoming => RelationshipDirection::Outgoing,
        RelationshipDirection::Undirected => RelationshipDirection::Undirected,
    }
}

fn bind_optional_degree_pipeline(
    query: &QueryPipeline,
    parameters: &BTreeMap<String, Value>,
) -> Option<Result<LogicalPlan>> {
    if let Some(plan) = bind_direct_optional_degree_pipeline(query, parameters) {
        return Some(plan);
    }
    let [initial, optional, with, final_return] = query.clauses.as_slice() else {
        return None;
    };
    let ClauseKind::Match {
        optional: false,
        patterns: initial_patterns,
        ..
    } = &initial.kind
    else {
        return None;
    };
    let [initial_pattern] = initial_patterns.as_slice() else {
        return None;
    };
    if initial_pattern.variable.is_some() || !initial_pattern.steps.is_empty() {
        return None;
    }
    let source = &initial_pattern.first;
    if source.anonymous {
        return None;
    }

    let optional_match = optional_degree_match(optional, source)?;

    let ClauseKind::With(with_projection) = &with.kind else {
        return None;
    };
    if with_projection.distinct
        || !with_projection.order_by.is_empty()
        || with_projection.offset.is_some()
        || with_projection.limit.is_some()
    {
        return None;
    }
    let [group, count] = with_projection.items.as_slice() else {
        return None;
    };
    if !is_unaliased_variable(group, &source.variable) {
        return None;
    }
    let ReturnExpressionKind::Aggregate(AggregateExpression::CountVariable {
        variable,
        distinct: false,
    }) = &count.expression.kind
    else {
        return None;
    };
    let counts_relationship = optional_match.relationship.variable.as_deref() == Some(variable);
    let counts_target = optional_match.target.variable == *variable;
    if !counts_relationship && !counts_target {
        return None;
    }
    let Some(alias) = &count.alias else {
        return None;
    };

    let ClauseKind::Return(final_projection) = &final_return.kind else {
        return None;
    };
    let initial = match bind_read_clauses(
        std::slice::from_ref(initial),
        None,
        Scope::default(),
        parameters,
    ) {
        Ok(plan) => normalize::normalize(plan),
        Err(error) => return Some(Err(error)),
    };
    let mut degree = match build_optional_degree(initial, source, optional_match, alias, parameters)
    {
        Ok(plan) => plan,
        Err(error) => return Some(Err(error)),
    };
    let mut scope = Scope::default();
    scope.0.insert(
        source.variable.clone(),
        BindingType::Graph {
            kind: GraphEntityKind::Node,
            column: None,
        },
    );
    scope.0.insert(alias.clone(), BindingType::Scalar);
    if let Some(predicate) = &with_projection.predicate {
        let predicate = match bind_predicate(&predicate.kind, &scope, parameters) {
            Ok(predicate) => predicate,
            Err(error) => return Some(Err(error)),
        };
        degree = LogicalPlan::Filter {
            predicate,
            input: Box::new(degree),
        };
    }
    Some(bind_projection(degree, &scope, final_projection, parameters, false).map(|(plan, _)| plan))
}

fn bind_direct_optional_degree_pipeline(
    query: &QueryPipeline,
    parameters: &BTreeMap<String, Value>,
) -> Option<Result<LogicalPlan>> {
    let [initial, optional, final_return] = query.clauses.as_slice() else {
        return None;
    };
    let ClauseKind::Match {
        optional: false,
        patterns: initial_patterns,
        ..
    } = &initial.kind
    else {
        return None;
    };
    let [initial_pattern] = initial_patterns.as_slice() else {
        return None;
    };
    if initial_pattern.variable.is_some() || !initial_pattern.steps.is_empty() {
        return None;
    }
    let source = &initial_pattern.first;
    if source.anonymous {
        return None;
    }
    let optional_match = optional_degree_match(optional, source)?;
    let ClauseKind::Return(final_projection) = &final_return.kind else {
        return None;
    };
    if final_projection.distinct {
        return None;
    }
    let [(count_index, counted, alias)] = final_projection
        .items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| match &item.expression.kind {
            ReturnExpressionKind::Aggregate(AggregateExpression::CountVariable {
                variable,
                distinct: false,
            }) => item
                .alias
                .as_ref()
                .map(|alias| (index, variable.as_str(), alias.as_str())),
            _ => None,
        })
        .collect::<Vec<_>>()[..]
    else {
        return None;
    };
    let counts_relationship = optional_match.relationship.variable.as_deref() == Some(counted);
    let counts_target = optional_match.target.variable == counted;
    if !counts_relationship && !counts_target {
        return None;
    }
    let initial = match bind_read_clauses(
        std::slice::from_ref(initial),
        None,
        Scope::default(),
        parameters,
    ) {
        Ok(plan) => normalize::normalize(plan),
        Err(error) => return Some(Err(error)),
    };
    let degree = match build_optional_degree(initial, source, optional_match, alias, parameters) {
        Ok(plan) => plan,
        Err(error) => return Some(Err(error)),
    };
    let mut projection = final_projection.clone();
    projection.items[count_index].expression = AstNode::synthetic(ReturnExpressionKind::Value(
        AstNode::synthetic(ScalarExpressionKind::Variable(alias.to_string())),
    ));
    let mut scope = Scope::default();
    scope.0.insert(
        source.variable.clone(),
        BindingType::Graph {
            kind: GraphEntityKind::Node,
            column: None,
        },
    );
    scope.0.insert(alias.to_string(), BindingType::Scalar);
    Some(bind_projection(degree, &scope, &projection, parameters, false).map(|(plan, _)| plan))
}

struct OptionalDegreeMatch<'a> {
    relationship: &'a RelationshipPattern,
    direction: RelationshipDirection,
    target: &'a NodePattern,
}

fn optional_degree_match<'a>(
    clause: &'a Clause,
    source: &NodePattern,
) -> Option<OptionalDegreeMatch<'a>> {
    let ClauseKind::Match {
        optional: true,
        patterns,
        predicate: None,
    } = &clause.kind
    else {
        return None;
    };
    let [pattern] = patterns.as_slice() else {
        return None;
    };
    let [step] = pattern.steps.as_slice() else {
        return None;
    };
    let relationship = &step.relationship;
    // OptionalDegree counts one type; a disjunction keeps the general MATCH.
    if pattern.variable.is_some()
        || relationship.search != PathSearch::All
        || relationship.min_hops != 1
        || relationship.max_hops != 1
        || !relationship.rel_type_disjunction.is_empty()
        || relationship.predicate.is_some()
    {
        return None;
    }
    if pattern.first.variable == source.variable
        && !pattern.first.anonymous
        && pattern.first.label.is_empty()
        && pattern.first.properties.is_empty()
    {
        return Some(OptionalDegreeMatch {
            relationship,
            direction: relationship.direction,
            target: &step.target,
        });
    }
    if step.target.variable == source.variable
        && !step.target.anonymous
        && step.target.label.is_empty()
        && step.target.properties.is_empty()
    {
        return Some(OptionalDegreeMatch {
            relationship,
            direction: reverse_relationship_direction(relationship.direction),
            target: &pattern.first,
        });
    }
    None
}

fn build_optional_degree(
    input: LogicalPlan,
    source: &NodePattern,
    optional_match: OptionalDegreeMatch<'_>,
    alias: &str,
    parameters: &BTreeMap<String, Value>,
) -> Result<LogicalPlan> {
    Ok(LogicalPlan::OptionalDegree {
        source_variable: source.variable.clone(),
        rel_type: optional_match.relationship.rel_type.clone(),
        rel_properties: bind_properties(&optional_match.relationship.properties, parameters)?,
        direction: optional_match.direction,
        target_label: optional_match.target.label.clone(),
        target_properties: bind_properties(&optional_match.target.properties, parameters)?,
        alias: alias.to_string(),
        input: Box::new(input),
    })
}

fn is_unaliased_variable(item: &ReturnItem, variable: &str) -> bool {
    item.alias.is_none()
        && matches!(
            &item.expression.kind,
            ReturnExpressionKind::Value(expression)
                if matches!(&expression.kind, ScalarExpressionKind::Variable(name) if name == variable)
        )
}

/// Fails when `relationship` names a type disjunction `[:A|B]` in a `context`
/// that reads or writes one type only, rather than silently using its first.
pub(crate) fn reject_rel_type_disjunction(
    relationship: &RelationshipPattern,
    context: &str,
) -> Result<()> {
    if relationship.rel_type_disjunction.is_empty() {
        return Ok(());
    }
    Err(HawDBError::Semantic(format!(
        "relationship type disjunction :{} is not supported in {context}",
        relationship.rel_type_disjunction.join("|")
    )))
}

/// Mutation pipelines bind their patterns with single-type operators, and
/// openCypher creates or merges a relationship with exactly one type, so a
/// type disjunction anywhere in a writing query is rejected.
fn reject_mutation_rel_type_disjunction(query: &QueryPipeline) -> Result<()> {
    for clause in &query.clauses {
        let patterns = match &clause.kind {
            ClauseKind::Match { patterns, .. } | ClauseKind::Create(patterns) => {
                patterns.as_slice()
            }
            ClauseKind::Merge { pattern, .. } => std::slice::from_ref(pattern),
            _ => continue,
        };
        for step in patterns.iter().flat_map(|pattern| &pattern.steps) {
            let relationship = &step.relationship;
            reject_rel_type_disjunction(relationship, "queries that write data")?;
            if relationship.predicate.is_some() {
                return Err(HawDBError::Semantic(
                    "inline relationship WHERE predicates are not supported in queries that write data"
                        .to_string(),
                ));
            }
            if (relationship.min_hops != 1 || relationship.max_hops != 1)
                && (relationship.variable.is_some() || !relationship.properties.is_empty())
            {
                return Err(HawDBError::Semantic(
                    "bounded variable-length relationship variables and property maps are not supported in queries that write data"
                        .to_string(),
                ));
            }
        }
    }
    Ok(())
}

// GraphMatch's bounded traversal represents endpoints and, for finite bounded
// steps (max_hops <= 256), per-hop filters and relationship lists. Validate
// before either GraphMatch execution or normalization to Expand, so empty
// inputs and lowering cannot bypass it.
pub(super) fn validate_bounded_relationship(relationship: &RelationshipPattern) -> Result<()> {
    if relationship.min_hops == 1 && relationship.max_hops == 1 {
        return Ok(());
    }
    if relationship.rel_type.is_empty() {
        return Err(HawDBError::Semantic(
            "untyped relationship patterns are supported only for one-hop patterns".to_string(),
        ));
    }
    let has_hop_features = relationship.predicate.is_some()
        || relationship.variable.is_some()
        || !relationship.properties.is_empty();
    if has_hop_features {
        if relationship.max_hops == hawdb_cypher::UNBOUNDED_MAX_HOPS {
            return Err(HawDBError::Semantic(
                "bounded variable-length relationship patterns with variables, properties, or inline WHERE require a finite upper bound <= 256"
                    .to_string(),
            ));
        }
        if relationship.max_hops > MAX_SHORTEST_PATH_HOPS {
            return Err(HawDBError::Semantic(format!(
                "bounded variable-length relationship pattern max_hops {} exceeds maximum {MAX_SHORTEST_PATH_HOPS}",
                relationship.max_hops
            )));
        }
    }
    Ok(())
}

fn collect_referenced_variables(
    predicate: Option<&PredicateExpression>,
    tail: &[hawdb_cypher::Clause],
) -> BTreeSet<String> {
    let mut vars = BTreeSet::new();
    if let Some(predicate) = predicate {
        collect_predicate_variables(&predicate.kind, &mut vars);
    }
    for clause in tail {
        match &clause.kind {
            ClauseKind::Match {
                patterns,
                predicate,
                ..
            } => {
                if let Some(predicate) = predicate {
                    collect_predicate_variables(&predicate.kind, &mut vars);
                }
                for pattern in patterns {
                    for step in &pattern.steps {
                        if let Some(hop_pred) = &step.relationship.predicate {
                            collect_predicate_variables(&hop_pred.kind, &mut vars);
                        }
                    }
                }
            }
            ClauseKind::With(proj) | ClauseKind::Return(proj) => {
                for item in &proj.items {
                    collect_return_expression_variables(&item.expression.kind, &mut vars);
                }
                if let Some(predicate) = &proj.predicate {
                    collect_predicate_variables(&predicate.kind, &mut vars);
                }
                for order in &proj.order_by {
                    match &order.expression {
                        hawdb_cypher::OrderExpression::Value(expr) => {
                            collect_scalar_expression_variables(expr, &mut vars);
                        }
                        hawdb_cypher::OrderExpression::Projection(expr) => {
                            collect_return_expression_variables(expr, &mut vars);
                        }
                        hawdb_cypher::OrderExpression::Property { variable, .. }
                        | hawdb_cypher::OrderExpression::Id { variable }
                        | hawdb_cypher::OrderExpression::Column(variable) => {
                            insert_unique_variable(&mut vars, variable);
                        }
                    }
                }
            }
            ClauseKind::UnwindExpression { source, .. } => {
                collect_scalar_expression_variables(source, &mut vars);
            }
            ClauseKind::Create(patterns) => {
                for pattern in patterns {
                    collect_pattern_value_variables(pattern, &mut vars);
                }
            }
            ClauseKind::Merge {
                pattern,
                on_create,
                on_match,
            } => {
                collect_pattern_value_variables(pattern, &mut vars);
                for assignment in on_create.iter().chain(on_match.iter()) {
                    collect_set_property_variables(assignment, &mut vars);
                }
            }
            ClauseKind::Set(assignments) => {
                for assignment in assignments {
                    collect_set_property_variables(assignment, &mut vars);
                }
            }
            ClauseKind::Delete { variables, .. } => {
                vars.extend(variables.iter().cloned());
            }
            _ => {}
        }
    }
    vars
}

fn collect_pattern_value_variables(
    pattern: &hawdb_cypher::MatchPattern,
    vars: &mut BTreeSet<String>,
) {
    for value in pattern.first.properties.values() {
        collect_value_variables(value, vars);
    }
    for step in &pattern.steps {
        for value in step.relationship.properties.values() {
            collect_value_variables(value, vars);
        }
        for value in step.target.properties.values() {
            collect_value_variables(value, vars);
        }
    }
}

fn collect_set_property_variables(
    assignment: &hawdb_cypher::SetProperty,
    vars: &mut BTreeSet<String>,
) {
    use hawdb_cypher::SetValueExpression;
    match &assignment.value {
        SetValueExpression::Value(value) => collect_value_variables(value, vars),
        SetValueExpression::Property { variable, .. } => {
            vars.insert(variable.clone());
        }
        SetValueExpression::CoalesceProperty {
            variable, default, ..
        } => {
            vars.insert(variable.clone());
            collect_value_variables(default, vars);
        }
        SetValueExpression::PropertyAdd {
            variable, value, ..
        } => {
            vars.insert(variable.clone());
            collect_value_variables(value, vars);
        }
        SetValueExpression::DecrementFloorZero { variable, .. } => {
            vars.insert(variable.clone());
        }
        SetValueExpression::PreserveNewerExisting {
            variable,
            incoming,
            preserve,
            ..
        }
        | SetValueExpression::PreserveOlderExisting {
            variable,
            incoming,
            preserve,
            ..
        } => {
            vars.insert(variable.clone());
            collect_value_variables(incoming, vars);
            collect_value_variables(preserve, vars);
        }
        SetValueExpression::CoalescePropertyAdd {
            variable,
            default,
            value,
            ..
        } => {
            vars.insert(variable.clone());
            collect_value_variables(default, vars);
            collect_value_variables(value, vars);
        }
        SetValueExpression::Expression(scalar) => {
            collect_scalar_expression_variables(scalar, vars);
        }
    }
}

fn collect_return_expression_variables(expr: &ReturnExpressionKind, vars: &mut BTreeSet<String>) {
    match expr {
        ReturnExpressionKind::Value(scalar) => collect_scalar_expression_variables(scalar, vars),
        ReturnExpressionKind::Aggregate(aggregate) => match aggregate {
            hawdb_cypher::AggregateExpression::CountAll => {}
            hawdb_cypher::AggregateExpression::MaxVariable { variable }
            | hawdb_cypher::AggregateExpression::CountVariable { variable, .. }
            | hawdb_cypher::AggregateExpression::CountProperty { variable, .. }
            | hawdb_cypher::AggregateExpression::CollectProperty { variable, .. }
            | hawdb_cypher::AggregateExpression::CollectVariable { variable, .. }
            | hawdb_cypher::AggregateExpression::MinProperty { variable, .. }
            | hawdb_cypher::AggregateExpression::MaxProperty { variable, .. }
            | hawdb_cypher::AggregateExpression::AvgProperty { variable, .. } => {
                vars.insert(variable.clone());
            }
            hawdb_cypher::AggregateExpression::CollectTop {
                document_id,
                score,
                limit,
            } => {
                vars.insert(document_id.clone());
                vars.insert(score.clone());
                collect_value_variables(limit, vars);
            }
            hawdb_cypher::AggregateExpression::Expression { argument, .. } => {
                collect_return_expression_variables(&argument.kind, vars);
            }
        },
        ReturnExpressionKind::Arithmetic { first, rest } => {
            collect_return_expression_variables(&first.kind, vars);
            for (_, item) in rest {
                collect_return_expression_variables(&item.kind, vars);
            }
        }
        ReturnExpressionKind::Path(path) => {
            vars.insert(path.path_variable().to_string());
        }
        other => {
            other.all_children(|child| {
                collect_return_expression_variables(&child.kind, vars);
                true
            });
        }
    }
}

fn materializable_bounded_path<'a>(
    pattern: &'a hawdb_cypher::MatchPattern,
    referenced: &BTreeSet<String>,
) -> Option<&'a str> {
    let path_var = pattern.variable.as_deref()?;
    if !referenced.contains(path_var) {
        return None;
    }
    let [step] = pattern.steps.as_slice() else {
        return None;
    };
    let rel = &step.relationship;
    let bounded = rel.min_hops != 1 || rel.max_hops != 1;
    let finite_typed = !rel.rel_type.is_empty()
        && rel.max_hops != hawdb_cypher::UNBOUNDED_MAX_HOPS
        && rel.max_hops <= MAX_SHORTEST_PATH_HOPS;
    (bounded && finite_typed).then_some(path_var)
}

fn bind_expand_step(
    source: String,
    step: &hawdb_cypher::PatternStep,
    path_variable: Option<String>,
    scope: &mut Scope,
    introduced: &mut Vec<String>,
    parameters: &BTreeMap<String, Value>,
) -> Result<GraphMatchStep> {
    let relationship = &step.relationship;
    validate_bounded_relationship(relationship)?;
    let bounded = relationship.min_hops != 1 || relationship.max_hops != 1;
    let (hop_predicate, materialize_relationships) = if bounded {
        if let Some(variable) = &relationship.variable
            && scope.0.contains_key(variable)
        {
            return Err(HawDBError::Semantic(format!(
                "variable '{variable}' is already bound"
            )));
        }
        let hop_predicate = if let Some(predicate) = &relationship.predicate {
            let mut hop_scope = scope.clone();
            hop_scope.materialized();
            if let Some(variable) = &relationship.variable {
                hop_scope.0.insert(
                    variable.clone(),
                    BindingType::Graph {
                        kind: GraphEntityKind::Relationship,
                        column: None,
                    },
                );
            }
            Some(Box::new(bind_predicate(
                &predicate.kind,
                &hop_scope,
                parameters,
            )?))
        } else {
            None
        };
        if let Some(variable) = &relationship.variable {
            scope
                .0
                .insert(variable.clone(), BindingType::RelationshipList);
            introduced.push(variable.clone());
        }
        (hop_predicate, relationship.variable.is_some())
    } else {
        if let Some(variable) = &relationship.variable {
            scope.bind_graph(variable, GraphEntityKind::Relationship, introduced)?;
        }
        let hop_predicate = if let Some(predicate) = &relationship.predicate {
            let mut hop_scope = scope.clone();
            hop_scope.materialized();
            Some(Box::new(bind_predicate(
                &predicate.kind,
                &hop_scope,
                parameters,
            )?))
        } else {
            None
        };
        (hop_predicate, false)
    };
    scope.bind_graph(&step.target.variable, GraphEntityKind::Node, introduced)?;
    Ok(GraphMatchStep::Expand {
        source,
        relationship: relationship.variable.clone(),
        rel_type: relationship.rel_type.clone(),
        rel_types: relationship.rel_type_disjunction.clone(),
        properties: bind_properties(&relationship.properties, parameters)?,
        direction: relationship.direction,
        min_hops: relationship.min_hops,
        max_hops: relationship.max_hops,
        target: bind_node(&step.target, parameters)?,
        hop_predicate,
        materialize_relationships,
        path_variable,
    })
}

fn bind_read_clauses(
    clauses: &[hawdb_cypher::Clause],
    input: Option<LogicalPlan>,
    scope: Scope,
    parameters: &BTreeMap<String, Value>,
) -> Result<LogicalPlan> {
    bind_read_clauses_scoped(clauses, input, scope, parameters).map(|(plan, _)| plan)
}

/// Binds read clauses and returns the variables in scope after the last one.
fn bind_read_clauses_scoped(
    clauses: &[hawdb_cypher::Clause],
    mut input: Option<LogicalPlan>,
    mut scope: Scope,
    parameters: &BTreeMap<String, Value>,
) -> Result<(LogicalPlan, Scope)> {
    for (clause_index, clause) in clauses.iter().enumerate() {
        match &clause.kind {
            ClauseKind::CorrelatedCall {
                import,
                pattern,
                projection,
            } => {
                let (mut expression, variable) =
                    correlated::bind(&scope, import, pattern, projection, parameters)?;
                let needed = imports::for_expression(&mut expression, &scope)?;
                let incoming = input
                    .take()
                    .ok_or_else(|| HawDBError::Semantic("CALL needs an input row".into()))?;
                let input_plan = imports::restore(incoming, &scope, &needed);
                scope.0.insert(variable.clone(), BindingType::Scalar);
                input = Some(LogicalPlan::UnwindRows {
                    expression,
                    variable,
                    input: Box::new(input_plan),
                });
            }
            ClauseKind::UnwindExpression { source, variable } => {
                if scope.0.contains_key(variable) {
                    return Err(HawDBError::Semantic(format!(
                        "UNWIND variable '{variable}' is already bound"
                    )));
                }
                let mut expression = plan_scalar_expression_with_columns(
                    &scope.graph_view(),
                    &scope.column_view(),
                    source,
                    parameters,
                )?;
                let needed = imports::for_expression(&mut expression, &scope)?;
                let input_plan = input.take().unwrap_or_else(|| LogicalPlan::Unwind {
                    position: None,
                    rows: vec![Value::Null],
                    variable: String::new(),
                });
                let input_plan = imports::restore(input_plan, &scope, &needed);
                scope.0.insert(variable.clone(), BindingType::Unwound);
                input = Some(LogicalPlan::UnwindRows {
                    expression,
                    variable: variable.clone(),
                    input: Box::new(input_plan),
                });
            }
            ClauseKind::Unwind { source, variable }
            | ClauseKind::For {
                source, variable, ..
            } if input.is_none() && scope.0.is_empty() && !source.reads_row_binding() => {
                let position = match &clause.kind {
                    ClauseKind::For { position, .. } => Some(position),
                    _ => None,
                };
                let rows = match bind_value(source, parameters)? {
                    Value::List(rows) => rows,
                    Value::Null => Vec::new(),
                    _ => {
                        return Err(HawDBError::Semantic(format!(
                            "{} source must resolve to a list value or NULL",
                            if position.is_some() { "FOR" } else { "UNWIND" }
                        )))
                    }
                };
                scope.0.insert(variable.clone(), BindingType::Unwound);
                if let Some(index) = position {
                    scope.0.insert(index.variable.clone(), BindingType::Scalar);
                }
                input = Some(LogicalPlan::Unwind {
                    position: position.cloned(),
                    rows,
                    variable: variable.clone(),
                });
            }
            ClauseKind::For { .. } => {
                return Err(HawDBError::Semantic(
                    "FOR requires an independent input list".into(),
                ))
            }
            ClauseKind::Unwind { source, variable } => {
                if scope.0.contains_key(variable) {
                    return Err(HawDBError::Semantic(format!(
                        "UNWIND variable '{variable}' is already bound"
                    )));
                }
                let mut expression = plan_scalar_expression_with_columns(
                    &scope.graph_view(),
                    &scope.column_view(),
                    &row_value_expression(source.clone())?,
                    parameters,
                )?;
                let input_plan = input.take().ok_or_else(|| {
                    HawDBError::Semantic("row-dependent UNWIND requires upstream rows".into())
                })?;
                let needed = imports::for_expression(&mut expression, &scope)?;
                let input_plan = imports::restore(input_plan, &scope, &needed);
                scope.0.insert(variable.clone(), BindingType::Unwound);
                input = Some(LogicalPlan::UnwindRows {
                    expression,
                    variable: variable.clone(),
                    input: Box::new(input_plan),
                });
            }
            ClauseKind::LoadCsv(load) => {
                if input.is_some() || scope.0.contains_key(&load.variable) {
                    return Err(HawDBError::Semantic(
                        "LOAD CSV is supported only as the first clause of a query".to_string(),
                    ));
                }
                scope.0.insert(load.variable.clone(), BindingType::Scalar);
                input = Some(LogicalPlan::LoadCsv {
                    source: mutation::bind_load_csv_source(load)?,
                });
            }
            ClauseKind::Call { procedure, yields } => {
                let hawdb_cypher::ProcedureCallKind::VectorIndexSearch(search) = &procedure.kind
                else {
                    return Err(HawDBError::Semantic(
                        "only eligible vector search accepts upstream query rows".into(),
                    ));
                };
                let (next, next_scope) =
                    procedure::bind_vector_index(search, yields, input.take(), scope, parameters)?;
                input = Some(next);
                scope = next_scope;
            }
            ClauseKind::Match {
                optional,
                patterns,
                predicate,
            } if patterns.iter().any(path::is_shortest_path_pattern) => {
                let referenced =
                    collect_referenced_variables(predicate.as_ref(), &clauses[clause_index + 1..]);
                input = Some(path::bind_shortest_path_match(
                    path::ShortestPathMatch {
                        optional: *optional,
                        patterns,
                        predicate: predicate.as_ref(),
                        referenced: &referenced,
                    },
                    input.take(),
                    &mut scope,
                    parameters,
                )?);
            }
            ClauseKind::Match {
                optional,
                patterns,
                predicate,
            } => {
                scope.adopt_unwound_nodes(patterns);
                let imports = scope.imports();
                let referenced =
                    collect_referenced_variables(predicate.as_ref(), &clauses[clause_index + 1..]);
                let mut introduced = Vec::new();
                let mut steps = Vec::new();
                for pattern in patterns {
                    let materialized_path =
                        materializable_bounded_path(pattern, &referenced).map(str::to_string);
                    if let Some(variable) = &pattern.variable {
                        if scope.0.contains_key(variable) {
                            return Err(HawDBError::Semantic(format!(
                                "path variable '{variable}' is already bound"
                            )));
                        }
                        if materialized_path.is_some() {
                            scope.0.insert(variable.clone(), BindingType::Path);
                            introduced.push(variable.clone());
                        } else {
                            // Bounded expands may have an unused path alias, but it must not
                            // accidentally become a node binding in a later MATCH.
                            scope
                                .0
                                .insert(variable.clone(), BindingType::UnmaterializedPath);
                        }
                    }
                    if pattern
                        .steps
                        .iter()
                        .any(|step| step.relationship.search.is_shortest())
                    {
                        return Err(HawDBError::Semantic(
                            "path binding requires shortest-path lowering".to_string(),
                        ));
                    }
                    scope.bind_graph(
                        &pattern.first.variable,
                        GraphEntityKind::Node,
                        &mut introduced,
                    )?;
                    steps.push(GraphMatchStep::Node(bind_node(&pattern.first, parameters)?));
                    let mut source = pattern.first.variable.clone();
                    for step in &pattern.steps {
                        steps.push(bind_expand_step(
                            source,
                            step,
                            materialized_path.clone(),
                            &mut scope,
                            &mut introduced,
                            parameters,
                        )?);
                        source = step.target.variable.clone();
                    }
                }
                if steps.len() > 32 {
                    return Err(HawDBError::Semantic(
                        "MATCH exceeds maximum pattern depth".to_string(),
                    ));
                }
                scope.materialized();
                let predicate = predicate
                    .as_ref()
                    .map(|predicate| bind_predicate(&predicate.kind, &scope, parameters))
                    .transpose()?;
                input = Some(LogicalPlan::GraphMatch {
                    program: GraphMatchProgram {
                        imports,
                        introduced,
                        projected_nodes: BTreeMap::new(),
                        projected_relationships: BTreeMap::new(),
                        steps,
                        predicate,
                        predicate_steps: Vec::new(),
                        edge_predicates: Vec::new(),
                        optional: *optional,
                        hash_join: None,
                        id_set_conjuncts: Vec::new(),
                        seeded_union: Vec::new(),
                    },
                    input: input.map(Box::new),
                });
            }
            ClauseKind::With(projection) | ClauseKind::Return(projection) => {
                let with_clause = matches!(clause.kind, ClauseKind::With(_));
                let current = input.take().unwrap_or_else(|| {
                    if !with_clause && scope.0.is_empty() {
                        // Standalone RETURN produces exactly one row (#2151).
                        LogicalPlan::Unwind {
                            position: None,
                            rows: vec![Value::Null],
                            variable: String::new(),
                        }
                    } else {
                        restore_bindings(None, &mut Scope::default())
                    }
                });
                let (next, next_scope) =
                    bind_projection(current, &scope, projection, parameters, with_clause)?;
                input = Some(next);
                scope = next_scope;
            }
            _ => {
                return Err(HawDBError::Semantic(
                    "clause requires mutation or procedure pipeline lowering".to_string(),
                ))
            }
        }
    }
    input
        .map(|plan| (plan, scope))
        .ok_or_else(|| HawDBError::Semantic("empty query pipeline".to_string()))
}

fn bind_node(
    node: &hawdb_cypher::NodePattern,
    parameters: &BTreeMap<String, Value>,
) -> Result<GraphMatchNode> {
    Ok(GraphMatchNode {
        variable: node.variable.clone(),
        label: node.label.clone(),
        properties: bind_properties(&node.properties, parameters)?,
    })
}

fn restore_bindings(input: Option<LogicalPlan>, scope: &mut Scope) -> LogicalPlan {
    let imports = scope.imports();
    if imports.is_empty()
        && let Some(input) = input
    {
        return input;
    }
    scope.materialized();
    LogicalPlan::GraphMatch {
        program: GraphMatchProgram {
            imports,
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
        },
        input: input.map(Box::new),
    }
}

fn bind_projection(
    mut input: LogicalPlan,
    scope: &Scope,
    projection: &ProjectionClause,
    parameters: &BTreeMap<String, Value>,
    with_clause: bool,
) -> Result<(LogicalPlan, Scope)> {
    let graph = scope.graph_view();
    let columns = scope.column_view();
    let mut planned = if projection
        .items
        .iter()
        .any(|item| super::arithmetic::contains_aggregate(&item.expression))
    {
        super::arithmetic::plan_composed_returns(&graph, &columns, &projection.items, parameters)?
    } else {
        plan_return_items_with_columns(&graph, &columns, &projection.items, parameters)?
    };
    planned.try_for_each_expression(|expression| {
        reject_relationship_list_ops_in_expression(expression, scope)
    })?;
    let names = unique_projection_names(planned.names());
    let slots = graph_slots::slot_names(&planned, scope, projection, &names, with_clause);
    let mut output_scope = Scope::default();
    for (item, name) in projection.items.iter().zip(&names) {
        if let Some(kind) = slots.get(name) {
            output_scope.0.insert(
                name.clone(),
                BindingType::Graph {
                    kind: *kind,
                    column: None,
                },
            );
            continue;
        }
        let kind = match &item.expression.kind {
            ReturnExpressionKind::Value(AstNode {
                kind: ScalarExpressionKind::Variable(variable),
                ..
            }) => match scope.0.get(variable) {
                Some(BindingType::Graph { kind, .. }) => BindingType::Graph {
                    kind: *kind,
                    column: Some(name.clone()),
                },
                Some(BindingType::Path) => BindingType::Path,
                Some(BindingType::RelationshipList) => BindingType::RelationshipList,
                Some(BindingType::Unwound) => BindingType::Unwound,
                _ => BindingType::Scalar,
            },
            _ => BindingType::Scalar,
        };
        output_scope.0.insert(name.clone(), kind);
    }
    // A slotted name reads as a bound graph variable, not as a column.
    let projected_names = ProjectedColumns {
        names: &names,
        slots: &slots,
    };
    let projected_graph = output_scope.graph_view();
    let mut sort_items = Vec::new();
    let mut hidden_order_keys = false;
    let mut hidden_names = Vec::new();
    for (index, item) in projection.order_by.iter().enumerate() {
        if let OrderExpression::Projection(expression) = &item.expression
            && super::arithmetic::contains_aggregate(expression)
        {
            sort_items.push(plan_aggregate_sort_item(
                &graph,
                &columns,
                (&projection.items, &names, &projected_names),
                item,
                expression,
                parameters,
            )?);
            continue;
        }
        // The projected scope wins when it can plan the key, so an alias
        // shadows the input variable of the same name. A graph-reading key
        // is then computed after the projection, over the projected names.
        match plan_sort_items(
            &projected_graph,
            &projected_names,
            std::slice::from_ref(item),
            parameters,
        ) {
            Ok(mut items) => {
                for sort_item in &items {
                    match &sort_item.key {
                        SortKey::Expression(expr) => {
                            reject_relationship_list_ops_in_expression(expr, &output_scope)?;
                        }
                        SortKey::Property { variable, property }
                            if is_relationship_list(&output_scope, variable) =>
                        {
                            return Err(HawDBError::Semantic(format!(
                                "property access '{variable}.{property}' is not supported on relationship list '{variable}'; use an inline WHERE predicate or a list comprehension"
                            )));
                        }
                        _ => {}
                    }
                }
                sort_items.append(&mut items);
            }
            Err(error) if projection.distinct => return Err(error),
            Err(error) => {
                let mut items =
                    plan_sort_items(&graph, &columns, std::slice::from_ref(item), parameters)?;
                let item = items.pop().expect("one ORDER BY expression");
                let expression = match item.key {
                    SortKey::Column(column) => ProjectionExpression::Column(column),
                    SortKey::Property { variable, property } => {
                        ProjectionExpression::Property { variable, property }
                    }
                    SortKey::Id { variable } => ProjectionExpression::Id { variable },
                    SortKey::Expression(expression) => expression,
                };
                reject_relationship_list_ops_in_expression(&expression, scope)?;
                // After an aggregating projection only projected names are in
                // scope. A key that reads anything other than a grouped value
                // would become a hidden grouping key and silently split the
                // groups, so any key form fails instead (#1408). Keys equal
                // to a projected grouping expression, such as `n.lastName`
                // for `n.lastName AS last`, remain valid.
                if planned
                    .group_keys()
                    .is_some_and(|keys| !reads_only_group_keys(&expression, keys))
                {
                    return Err(unprojected_aggregate_order_key(
                        &projection.order_by[index].expression,
                        &error,
                    ));
                }
                let name = format!("\0order.{index}");
                hidden_names.push(name.clone());
                append_order_projection(
                    &mut planned,
                    Projection {
                        expression,
                        name: name.clone(),
                    },
                );
                sort_items.push(SortItem {
                    key: SortKey::Column(name),
                    direction: item.direction,
                });
                hidden_order_keys = true;
            }
        }
    }
    let needed = imports::for_returns(&mut planned, scope)?;
    input = imports::restore(input, scope, &needed);
    let distinct_folded = projection.distinct
        && !slots.is_empty()
        && matches!(planned, PlannedReturns::Projections(_));
    let materialize_slots = !with_clause && !slots.is_empty();
    let mut output = if slots.is_empty() {
        planned.into_logical(input)
    } else {
        graph_slots::into_logical(planned, &slots, input)
    };
    // A non-aggregating slotted `DISTINCT` is already deduplicated by its
    // `DistinctSlots` grouping; aggregating `DISTINCT` still runs `Distinct`,
    // which keys graph slots by entity identity.
    if projection.distinct && !distinct_folded {
        output = LogicalPlan::Distinct {
            input: Box::new(output),
        };
    }
    if let Some(predicate) = &projection.predicate {
        let mut predicate_scope = output_scope.clone();
        predicate_scope.materialized();
        let predicate = bind_predicate(&predicate.kind, &predicate_scope, parameters)?;
        if output_scope.has_graph_imports() {
            output = imports::restore(output, &output_scope, &imports::for_predicate(&predicate));
        }
        output = LogicalPlan::Filter {
            predicate,
            input: Box::new(output),
        };
    }
    // Sorting evaluates its keys again when it merges spilled runs, where it
    // has no graph access. A key that reads the graph is projected to a
    // column after the projection instead.
    let mut graph_keys = Vec::new();
    for (index, item) in sort_items.iter_mut().enumerate() {
        if matches!(&item.key, SortKey::Expression(expression) if reads_graph(expression)) {
            let name = format!("\0order.graph.{index}");
            let SortKey::Expression(expression) =
                std::mem::replace(&mut item.key, SortKey::Column(name.clone()))
            else {
                unreachable!("matched an expression key");
            };
            graph_keys.push(Projection { expression, name });
        }
    }
    if !graph_keys.is_empty() {
        if output_scope.has_graph_imports() {
            let mut needed = BTreeSet::new();
            for key in &mut graph_keys {
                needed.extend(imports::for_expression(&mut key.expression, &output_scope)?);
            }
            output = imports::restore(output, &output_scope, &needed);
        }
        output = LogicalPlan::Project {
            items: names
                .iter()
                .filter(|name| !slots.contains_key(*name))
                .chain(&hidden_names)
                .map(|name| Projection {
                    expression: ProjectionExpression::Column(name.clone()),
                    name: name.clone(),
                })
                .chain(graph_keys)
                .collect(),
            input: Box::new(output),
        };
        hidden_order_keys = true;
    }
    if !sort_items.is_empty() {
        let needed = imports::for_sort(&mut sort_items, &output_scope)?;
        output = imports::restore(output, &output_scope, &needed);
        output = LogicalPlan::Sort {
            items: sort_items,
            input: Box::new(output),
        };
    }
    let offset = projection
        .offset
        .as_ref()
        .map(|value| bind_pagination_value(value, parameters, "offset"))
        .transpose()?
        .unwrap_or(0);
    let limit = projection
        .limit
        .as_ref()
        .map(|value| bind_pagination_value(value, parameters, "limit"))
        .transpose()?;
    if offset != 0 || limit.is_some() {
        output = LogicalPlan::Limit {
            offset,
            limit,
            input: Box::new(output),
        };
    }
    if hidden_order_keys || materialize_slots {
        output = LogicalPlan::Project {
            items: names
                .into_iter()
                .filter_map(|name| {
                    let expression = if slots.contains_key(&name) {
                        if !materialize_slots {
                            return None;
                        }
                        ProjectionExpression::Variable {
                            variable: name.clone(),
                        }
                    } else {
                        ProjectionExpression::Column(name.clone())
                    };
                    Some(Projection { expression, name })
                })
                .collect(),
            input: Box::new(output),
        };
        if materialize_slots {
            for name in slots.keys() {
                if let Some(BindingType::Graph { column, .. }) = output_scope.0.get_mut(name) {
                    *column = Some(name.clone());
                }
            }
        }
    }
    Ok((output, output_scope))
}

/// Apply the projection collision suffixes shared by planning and result schemas.
pub fn unique_projection_names(names: Vec<String>) -> Vec<String> {
    if names.len() <= 16 {
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            if !out.iter().any(|existing: &String| existing == &name) {
                out.push(name);
                continue;
            }
            let mut suffix = 2usize;
            loop {
                let candidate = format!("{name}#{suffix}");
                if !out.iter().any(|existing: &String| existing == &candidate) {
                    out.push(candidate);
                    break;
                }
                suffix += 1;
            }
        }
        return out;
    }
    let mut used = BTreeSet::new();
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        if used.insert(name.clone()) {
            out.push(name);
            continue;
        }
        let mut suffix = 2usize;
        loop {
            let candidate = format!("{name}#{suffix}");
            if !used.contains(&candidate) {
                used.insert(candidate.clone());
                out.push(candidate);
                break;
            }
            suffix += 1;
        }
    }
    out
}

/// The semantic error for an `ORDER BY` key that reads values an aggregating
/// `RETURN` or `WITH` does not project.
fn unprojected_aggregate_order_key(key: &OrderExpression, cause: &HawDBError) -> HawDBError {
    let key = match key {
        OrderExpression::Property { variable, property } => format!("'{variable}.{property}'"),
        OrderExpression::Id { variable } => format!("'id({variable})'"),
        OrderExpression::Column(name) => format!("'{name}'"),
        OrderExpression::Value(_) | OrderExpression::Projection(_) => "expression".to_string(),
    };
    let cause = match cause {
        HawDBError::Semantic(message) => message.clone(),
        other => other.to_string(),
    };
    HawDBError::Semantic(format!(
        "ORDER BY key {key} is not in scope after an aggregating RETURN or WITH ({cause}); \
         order by a projected name, an aggregate or a projected grouping expression instead"
    ))
}

/// Whether `expression` reads only values an aggregating projection groups
/// by: a grouping key itself, a grouped property or column, any property or
/// id of a grouped variable, or expressions composed of those and literals.
fn reads_only_group_keys(expression: &ProjectionExpression, keys: &[Projection]) -> bool {
    let grouped_variable = |variable: &str| {
        keys.iter().any(|key| {
            matches!(&key.expression, ProjectionExpression::Variable { variable: grouped }
                if grouped == variable)
        })
    };
    let grouped_property = |variable: &str, property: &str| {
        grouped_variable(variable)
            || keys.iter().any(|key| {
                matches!(&key.expression, ProjectionExpression::Property {
                    variable: grouped_variable,
                    property: grouped_property,
                } if grouped_variable == variable && grouped_property == property)
            })
    };
    let grouped_column = |column: &str| {
        keys.iter().any(|key| match &key.expression {
            ProjectionExpression::Column(grouped)
            | ProjectionExpression::Variable { variable: grouped } => grouped == column,
            _ => false,
        })
    };
    if keys.iter().any(|key| &key.expression == expression) {
        return true;
    }
    match expression {
        ProjectionExpression::Literal(_) | ProjectionExpression::LocalVariable { .. } => true,
        ProjectionExpression::Property { variable, .. }
        | ProjectionExpression::Id { variable }
        | ProjectionExpression::RelationshipType { variable }
        | ProjectionExpression::Label { variable, .. }
        | ProjectionExpression::CaseCoalesceDifferenceFloorZero { variable, .. } => {
            grouped_variable(variable)
        }
        // Specialised single-property forms, such as a lowered
        // `CASE WHEN n.p = … THEN … END`.
        ProjectionExpression::DatePart {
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
        } => grouped_property(variable, property),
        ProjectionExpression::Column(column)
        | ProjectionExpression::ColumnProperty { column, .. }
        | ProjectionExpression::ColumnDefaultIfNullOrEq { column, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { column, .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { column, .. } => {
            grouped_column(column)
        }
        ProjectionExpression::Case { .. }
        | ProjectionExpression::Binary { .. }
        | ProjectionExpression::VectorDistance { .. }
        | ProjectionExpression::Not(_)
        | ProjectionExpression::IsNull { .. }
        | ProjectionExpression::Lower(_)
        | ProjectionExpression::Left { .. }
        | ProjectionExpression::JsonValue { .. }
        | ProjectionExpression::JsonString { .. }
        | ProjectionExpression::Coalesce(_)
        | ProjectionExpression::List(_)
        | ProjectionExpression::ListFunction { .. }
        | ProjectionExpression::StringFunction { .. }
        | ProjectionExpression::ListComprehension(_)
        | ProjectionExpression::ListQuantifier(_)
        | ProjectionExpression::NumericFunction { .. }
        | ProjectionExpression::Reduce(_)
        | ProjectionExpression::ListIndex { .. }
        | ProjectionExpression::ListSlice { .. } => {
            expression.all_children(|child| reads_only_group_keys(child, keys))
        }
        _ => false,
    }
}

/// Whether evaluating `expression` reads the graph snapshot.
fn reads_graph(expression: &ProjectionExpression) -> bool {
    matches!(
        expression,
        ProjectionExpression::Pattern(_) | ProjectionExpression::RelationshipValueEndpoint { .. }
    ) || !expression.all_children(|child| !reads_graph(child))
}

fn is_relationship_list(scope: &Scope, name: &str) -> bool {
    matches!(scope.0.get(name), Some(BindingType::RelationshipList))
}

fn reject_relationship_list_ops_in_expression(
    expression: &ProjectionExpression,
    scope: &Scope,
) -> Result<()> {
    match expression {
        ProjectionExpression::RelationshipValueEndpoint {
            endpoint,
            relationship,
            ..
        } => {
            if let ProjectionExpression::Column(variable) = relationship.as_ref()
                && is_relationship_list(scope, variable)
            {
                return Err(HawDBError::Semantic(format!(
                    "{}({variable}) requires '{variable}' to be bound by a one-hop relationship pattern, not a relationship list",
                    endpoint.function_name()
                )));
            }
        }
        ProjectionExpression::ColumnProperty { column, property }
            if is_relationship_list(scope, column) =>
        {
            return Err(HawDBError::Semantic(format!(
                "property access '{column}.{property}' is not supported on relationship list '{column}'; use an inline WHERE predicate or a list comprehension"
            )));
        }
        ProjectionExpression::Property { variable, property }
            if is_relationship_list(scope, variable) =>
        {
            return Err(HawDBError::Semantic(format!(
                "property access '{variable}.{property}' is not supported on relationship list '{variable}'; use an inline WHERE predicate or a list comprehension"
            )));
        }
        _ => {}
    }
    let mut error = None;
    expression.all_children(|child| {
        if let Err(err) = reject_relationship_list_ops_in_expression(child, scope) {
            error = Some(err);
            false
        } else {
            true
        }
    });
    match error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

fn reject_relationship_list_ops_in_predicate(predicate: &Predicate, scope: &Scope) -> Result<()> {
    match predicate {
        Predicate::And(children) | Predicate::Or(children) => {
            for child in children {
                reject_relationship_list_ops_in_predicate(child, scope)?;
            }
            Ok(())
        }
        Predicate::Not(child) => reject_relationship_list_ops_in_predicate(child, scope),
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
        } if is_relationship_list(scope, variable) => Err(HawDBError::Semantic(format!(
            "property access '{variable}.{property}' is not supported on relationship list '{variable}'; use an inline WHERE predicate or a list comprehension"
        ))),
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            reject_relationship_list_ops_in_expression(expression, scope)?;
            reject_relationship_list_ops_in_expression(value, scope)
        }
        Predicate::ExpressionRegexMatch { expression, .. }
        | Predicate::ExpressionIn { expression, .. } => {
            reject_relationship_list_ops_in_expression(expression, scope)
        }
        _ => Ok(()),
    }
}

fn append_order_projection(planned: &mut PlannedReturns, projection: Projection) {
    match planned {
        PlannedReturns::Projections(items) => items.push(projection),
        PlannedReturns::Aggregations { group_keys, .. } => group_keys.push(projection),
        PlannedReturns::AggregateProjection {
            group_keys,
            projections,
            ..
        } => {
            projections.push(Projection {
                expression: ProjectionExpression::Column(projection.name.clone()),
                name: projection.name.clone(),
            });
            group_keys.push(projection);
        }
    }
}

/// `(variable)-[:rel_type]->(:target_label)` with an anonymous target.
fn one_hop_pattern(
    variable: &str,
    rel_type: &str,
    direction: RelationshipDirection,
    target_label: &str,
) -> hawdb_cypher::MatchPattern {
    let node = |variable: &str, anonymous: bool, label: &str| {
        AstNode::synthetic(hawdb_cypher::NodePatternKind {
            variable: variable.to_string(),
            anonymous,
            label: label.to_string(),
            properties: BTreeMap::new(),
        })
    };
    AstNode::synthetic(hawdb_cypher::MatchPatternKind {
        variable: None,
        first: node(variable, false, ""),
        steps: vec![AstNode::synthetic(hawdb_cypher::PatternStepKind {
            relationship: AstNode::synthetic(hawdb_cypher::RelationshipPatternKind {
                variable: None,
                rel_type: rel_type.to_string(),
                rel_type_disjunction: Vec::new(),
                properties: BTreeMap::new(),
                direction,
                min_hops: 1,
                max_hops: 1,
                search: hawdb_cypher::PathSearch::All,
                predicate: None,
            }),
            // The planner names anonymous nodes itself.
            target: node("", true, target_label),
        })],
    })
}

fn validate_predicate_in_scope(scope: &Scope, predicate: &PropertyPredicate) -> Result<()> {
    #[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
    fn collect_unknown(
        predicate: &PropertyPredicate,
        scope: &Scope,
        min_unknown: &mut Option<String>,
    ) {
        let mut record = |name: &str| {
            if !scope.contains_predicate_name(name)
                && min_unknown.as_deref().is_none_or(|current| name < current)
            {
                *min_unknown = Some(name.to_string());
            }
        };
        match predicate {
            PropertyPredicate::And(children) | PropertyPredicate::Or(children) => {
                for child in children {
                    collect_unknown(child, scope, min_unknown);
                }
            }
            PropertyPredicate::Not(child) => collect_unknown(child, scope, min_unknown),
            PropertyPredicate::BoundRelationshipExists {
                source_variable,
                target_variable,
                ..
            } => {
                record(source_variable);
                record(target_variable);
            }
            PropertyPredicate::ExpressionEq { .. }
            | PropertyPredicate::ExpressionNotEq { .. }
            | PropertyPredicate::ExpressionCompare { .. }
            | PropertyPredicate::ExpressionContains { .. }
            | PropertyPredicate::ExpressionRegexMatch { .. }
            | PropertyPredicate::ExpressionIn { .. } => {
                let mut variables = BTreeSet::new();
                collect_predicate_variables(predicate, &mut variables);
                for variable in variables {
                    record(&variable);
                }
            }
            _ => {
                if let Some(variable) = predicate_variable(predicate) {
                    record(variable);
                }
            }
        }
    }

    let mut min_unknown = None;
    collect_unknown(predicate, scope, &mut min_unknown);
    if let Some(variable) = min_unknown {
        return Err(HawDBError::Semantic(format!(
            "unknown variable '{variable}' in predicate"
        )));
    }
    Ok(())
}

fn predicate_has_column_variable(predicate: &PropertyPredicate, columns: &ColumnScope<'_>) -> bool {
    match predicate {
        PropertyPredicate::BoundRelationshipExists {
            source_variable,
            target_variable,
            ..
        } => columns.contains_name(source_variable) || columns.contains_name(target_variable),
        PropertyPredicate::And(_)
        | PropertyPredicate::Or(_)
        | PropertyPredicate::Not(_)
        | PropertyPredicate::ExpressionEq { .. }
        | PropertyPredicate::ExpressionNotEq { .. }
        | PropertyPredicate::ExpressionCompare { .. }
        | PropertyPredicate::ExpressionContains { .. }
        | PropertyPredicate::ExpressionRegexMatch { .. }
        | PropertyPredicate::ExpressionIn { .. } => {
            debug_assert!(
                false,
                "compound and expression predicates are handled before fallback"
            );
            let mut variables = BTreeSet::new();
            collect_predicate_variables(predicate, &mut variables);
            variables
                .iter()
                .any(|variable| columns.contains_name(variable))
        }
        _ => predicate_variable(predicate).is_some_and(|variable| columns.contains_name(variable)),
    }
}

fn bind_predicate(
    predicate: &PropertyPredicate,
    scope: &Scope,
    parameters: &BTreeMap<String, Value>,
) -> Result<Predicate> {
    validate_predicate_in_scope(scope, predicate)?;
    let graph = scope.graph_view();
    let columns = scope.column_view();
    let bound = bind_predicate_unchecked(predicate, scope, &graph, &columns, parameters)?;
    reject_relationship_list_ops_in_predicate(&bound, scope)?;
    Ok(bound)
}

fn bind_predicate_unchecked(
    predicate: &PropertyPredicate,
    scope: &Scope,
    graph: &GraphScope<'_>,
    columns: &ColumnScope<'_>,
    parameters: &BTreeMap<String, Value>,
) -> Result<Predicate> {
    let bind =
        |expression| plan_scalar_expression_with_columns(graph, columns, expression, parameters);
    Ok(match predicate {
        // The one-hop existence predicate reads a native node binding. Over
        // any other binding, such as an UNWIND element carried by WITH, it
        // is the pattern expression it abbreviates, which imports the value.
        PropertyPredicate::RelationshipExists {
            variable,
            rel_type,
            direction,
            target_label,
        } if !matches!(
            scope.0.get(variable),
            Some(BindingType::Graph {
                kind: GraphEntityKind::Node,
                column: None,
            })
        ) =>
        {
            let pattern = one_hop_pattern(variable, rel_type, *direction, target_label);
            super::temporal::eq_predicate(
                bind(&AstNode::synthetic(ScalarExpressionKind::PatternPredicate(
                    Box::new(pattern),
                )))?,
                ProjectionExpression::Literal(Value::Bool(true)),
            )
        }
        PropertyPredicate::And(children) => Predicate::And(
            children
                .iter()
                .map(|child| bind_predicate_unchecked(child, scope, graph, columns, parameters))
                .collect::<Result<_>>()?,
        ),
        PropertyPredicate::Or(children) => Predicate::Or(
            children
                .iter()
                .map(|child| bind_predicate_unchecked(child, scope, graph, columns, parameters))
                .collect::<Result<_>>()?,
        ),
        PropertyPredicate::Not(child) => Predicate::Not(Box::new(bind_predicate_unchecked(
            child, scope, graph, columns, parameters,
        )?)),
        PropertyPredicate::ExpressionEq { expression, value } => {
            super::temporal::eq_predicate(bind(expression)?, bind(value)?)
        }
        PropertyPredicate::ExpressionNotEq { expression, value } => Predicate::ExpressionNotEq {
            expression: bind(expression)?,
            value: bind(value)?,
        },
        PropertyPredicate::ExpressionCompare {
            expression,
            op,
            value,
        } => super::temporal::compare_predicate(
            bind(expression)?,
            plan_comparison_op(*op),
            bind(value)?,
        ),
        PropertyPredicate::ExpressionContains { expression, value } => {
            Predicate::ExpressionContains {
                expression: bind(expression)?,
                value: bind(value)?,
            }
        }
        PropertyPredicate::ExpressionRegexMatch {
            expression,
            pattern,
        } => match bind_value(pattern, parameters)? {
            Value::String(pattern) => Predicate::ExpressionRegexMatch {
                expression: bind(expression)?,
                pattern: ValidatedRegex::new(pattern)?,
            },
            value => {
                return Err(HawDBError::Semantic(format!(
                    "regex match predicate requires a string pattern, got {value:?}"
                )));
            }
        },
        PropertyPredicate::ExpressionIn { expression, values } => {
            match bind_value(values, parameters)? {
                Value::List(values) => Predicate::ExpressionIn {
                    expression: bind(expression)?,
                    values,
                },
                Value::Null => {
                    let _ = bind(expression)?;
                    super::binding::null_in_predicate()
                }
                value => {
                    return Err(HawDBError::Semantic(format!(
                        "IN predicate requires a list value, got {value:?}"
                    )));
                }
            }
        }
        PropertyPredicate::Eq {
            variable,
            property,
            value,
        } if columns.contains_name(variable) => Predicate::ExpressionEq {
            expression: column_property(variable, property),
            value: ProjectionExpression::Literal(bind_value(value, parameters)?),
        },
        PropertyPredicate::NotEq {
            variable,
            property,
            value,
        } if columns.contains_name(variable) => Predicate::ExpressionNotEq {
            expression: column_property(variable, property),
            value: ProjectionExpression::Literal(bind_value(value, parameters)?),
        },
        PropertyPredicate::Compare {
            variable,
            property,
            op,
            value,
        } if columns.contains_name(variable) => Predicate::ExpressionCompare {
            expression: column_property(variable, property),
            op: plan_comparison_op(*op),
            value: ProjectionExpression::Literal(bind_value(value, parameters)?),
        },
        PropertyPredicate::Contains {
            variable,
            property,
            value,
        } if columns.contains_name(variable) => Predicate::ExpressionContains {
            expression: column_property(variable, property),
            value: ProjectionExpression::Literal(bind_value(value, parameters)?),
        },
        PropertyPredicate::IsNull { variable, property }
        | PropertyPredicate::IsNotNull { variable, property }
            if columns.contains_name(variable) =>
        {
            Predicate::ExpressionEq {
                expression: ProjectionExpression::IsNull {
                    expression: Box::new(column_property(variable, property)),
                    negated: matches!(predicate, PropertyPredicate::IsNotNull { .. }),
                },
                value: ProjectionExpression::Literal(Value::Bool(true)),
            }
        }
        _ => {
            if predicate_has_column_variable(predicate, columns) {
                return Err(HawDBError::Semantic(
                    "predicate requires a graph binding for this operation".to_string(),
                ));
            }
            // All compound (`And`/`Or`/`Not`) and `Expression*` variants are
            // handled above; `plan_predicate` never reads `scope` for the
            // remaining leaf variants.
            let empty_scope = BTreeSet::new();
            plan_predicate(predicate, &empty_scope, parameters)?
        }
    })
}

fn column_property(column: &str, property: &str) -> ProjectionExpression {
    ProjectionExpression::ColumnProperty {
        column: column.to_string(),
        property: property.to_string(),
    }
}

#[cfg(test)]
mod unique_projection_names_tests {
    use super::unique_projection_names;

    #[test]
    fn unique_projection_names_handles_empty_inline_heap_and_suffix_collisions() {
        assert!(unique_projection_names(Vec::new()).is_empty());

        // Inline (<= 16) path preserves exact #2/#3 collision resolution.
        assert_eq!(
            unique_projection_names(vec!["a".into(), "a#2".into(), "a".into(), "a".into()]),
            vec!["a", "a#2", "a#3", "a#4"]
        );
        assert_eq!(
            unique_projection_names(vec!["a".into(), "a".into(), "a#2".into()]),
            vec!["a", "a#2", "a#2#2"]
        );

        let sixteen: Vec<String> = (0..16).map(|i| format!("c{i}")).collect();
        assert_eq!(unique_projection_names(sixteen.clone()), sixteen);

        // Heap (> 16) path matches the same collision semantics.
        let mut seventeen: Vec<String> = (0..17).map(|i| format!("c{i}")).collect();
        seventeen[15] = "c1".into();
        seventeen[16] = "c1#2".into();
        seventeen.push("c1".into());
        let resolved = unique_projection_names(seventeen);
        assert_eq!(resolved[15], "c1#2");
        assert_eq!(resolved[16], "c1#2#2");
        assert_eq!(resolved[17], "c1#3");
    }

    #[test]
    fn scope_and_projected_views_match_btreeset_equivalence() {
        use super::*;

        let mut scope = Scope::default();
        scope.0.insert(
            "n".to_string(),
            BindingType::Graph {
                kind: GraphEntityKind::Node,
                column: None,
            },
        );
        scope.0.insert(
            "g_col".to_string(),
            BindingType::Graph {
                kind: GraphEntityKind::Relationship,
                column: Some("g_col".to_string()),
            },
        );
        scope.0.insert("s".to_string(), BindingType::Scalar);
        scope.0.insert("u".to_string(), BindingType::Unwound);
        scope.0.insert("p".to_string(), BindingType::Path);
        scope
            .0
            .insert("rs".to_string(), BindingType::RelationshipList);
        scope
            .0
            .insert("up".to_string(), BindingType::UnmaterializedPath);

        let graph_view = scope.graph_view();
        let column_view = scope.column_view();
        let expected_graph = scope.graph_names();
        let expected_columns = BTreeSet::from([
            "g_col".to_string(),
            "s".to_string(),
            "u".to_string(),
            "p".to_string(),
            "rs".to_string(),
        ]);
        let expected_all: BTreeSet<String> =
            expected_graph.union(&expected_columns).cloned().collect();

        assert_eq!(graph_view.to_name_set(), expected_graph);
        assert_eq!(column_view.to_name_set(), expected_columns);
        assert_eq!(scope.all_names(), expected_all);
        for probe in ["n", "g_col", "s", "u", "p", "rs", "up", "missing"] {
            assert_eq!(
                graph_view.contains_name(probe),
                expected_graph.contains(probe)
            );
            assert_eq!(
                column_view.contains_name(probe),
                expected_columns.contains(probe)
            );
        }

        let names = vec!["n".to_string(), "s".to_string(), "x".to_string()];
        let slots = BTreeMap::from([("n".to_string(), GraphEntityKind::Node)]);
        let projected = ProjectedColumns {
            names: &names,
            slots: &slots,
        };
        let expected_projected = BTreeSet::from(["s".to_string(), "x".to_string()]);
        assert_eq!(projected.to_name_set(), expected_projected);
        for probe in ["n", "s", "x", "missing"] {
            assert_eq!(
                projected.contains_name(probe),
                expected_projected.contains(probe)
            );
        }
    }

    #[test]
    fn bind_predicate_hoist_preserves_nested_semantics_and_error_ordering() {
        use super::*;

        let mut scope = Scope::default();
        scope.0.insert(
            "n".to_string(),
            BindingType::Graph {
                kind: GraphEntityKind::Node,
                column: None,
            },
        );
        scope.0.insert(
            "m".to_string(),
            BindingType::Graph {
                kind: GraphEntityKind::Node,
                column: None,
            },
        );
        scope.0.insert("c".to_string(), BindingType::Unwound);
        scope
            .0
            .insert("up".to_string(), BindingType::UnmaterializedPath);
        let all = scope.all_names();
        for probe in ["n", "m", "c", "up", "missing"] {
            assert_eq!(scope.contains_predicate_name(probe), all.contains(probe));
        }

        let params = BTreeMap::new();
        let eq = |var: &str, prop: &str, v: i64| PropertyPredicate::Eq {
            variable: var.to_string(),
            property: prop.to_string(),
            value: AstNode::synthetic(ValueExpressionKind::Literal(Value::Int(v))),
        };

        // 1. Nested And / Or / Not over mixed graph nodes and column bindings succeeds.
        let nested_ok = PropertyPredicate::And(vec![
            eq("n", "a", 1),
            PropertyPredicate::Or(vec![
                PropertyPredicate::Not(Box::new(eq("m", "b", 2))),
                eq("c", "x", 3),
            ]),
        ]);
        let bound = bind_predicate(&nested_ok, &scope, &params).unwrap();
        assert!(matches!(bound, Predicate::And(_)));

        // 2. Error ordering matches validate_predicate(&scope.all_names(), ...):
        //    lexicographically smallest unknown variable across the whole tree.
        let nested_unknown = PropertyPredicate::And(vec![
            eq("z", "a", 1),
            PropertyPredicate::Or(vec![
                PropertyPredicate::Not(Box::new(eq("a", "b", 2))),
                eq("k", "c", 3),
            ]),
        ]);
        let expected_err = validate_predicate(&all, &nested_unknown).unwrap_err();
        let actual_err = bind_predicate(&nested_unknown, &scope, &params).unwrap_err();
        assert_eq!(actual_err.to_string(), expected_err.to_string());
        assert_eq!(
            actual_err.to_string(),
            "semantic error: unknown variable 'a' in predicate"
        );

        // 3. Expression* unknown variable participates in lexicographic min selection.
        let expr_unknown = PropertyPredicate::And(vec![
            eq("z", "a", 1),
            PropertyPredicate::ExpressionEq {
                expression: AstNode::synthetic(ScalarExpressionKind::Property {
                    variable: "b".to_string(),
                    property: "p".to_string(),
                }),
                value: AstNode::synthetic(ScalarExpressionKind::Value(AstNode::synthetic(
                    ValueExpressionKind::Literal(Value::Int(1)),
                ))),
            },
        ]);
        let expected_expr_err = validate_predicate(&all, &expr_unknown).unwrap_err();
        let actual_expr_err = bind_predicate(&expr_unknown, &scope, &params).unwrap_err();
        assert_eq!(actual_expr_err.to_string(), expected_expr_err.to_string());
        assert_eq!(
            actual_expr_err.to_string(),
            "semantic error: unknown variable 'b' in predicate"
        );

        // 4. UnmaterializedPath is rejected identically to all_names().
        let unmat_err = bind_predicate(&eq("up", "p", 1), &scope, &params).unwrap_err();
        assert_eq!(
            unmat_err.to_string(),
            "semantic error: unknown variable 'up' in predicate"
        );

        // 5. Column variables on graph-only leaves (IdEq and BoundRelationshipExists)
        //    keep the exact graph-binding error message.
        let id_col_err = bind_predicate(
            &PropertyPredicate::IdEq {
                variable: "c".to_string(),
                value: AstNode::synthetic(ValueExpressionKind::Literal(Value::Int(1))),
            },
            &scope,
            &params,
        )
        .unwrap_err();
        assert_eq!(
            id_col_err.to_string(),
            "semantic error: predicate requires a graph binding for this operation"
        );
        let rel_col_err = bind_predicate(
            &PropertyPredicate::BoundRelationshipExists {
                source_variable: "n".to_string(),
                rel_type: "KNOWS".to_string(),
                direction: RelationshipDirection::Outgoing,
                target_variable: "c".to_string(),
            },
            &scope,
            &params,
        )
        .unwrap_err();
        assert_eq!(
            rel_col_err.to_string(),
            "semantic error: predicate requires a graph binding for this operation"
        );
    }
}
