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

use super::stages::LOGICAL_REWRITE_STAGE;
use crate::{RuleEvent, StageStats, StageTrace};
use hawdb_core::Value;
use hawdb_plan_cypher::{LogicalPlan, Predicate, Projection, ProjectionExpression};
use std::collections::{BTreeMap, BTreeSet};

mod constant_list_lookup;

const MAX_FIXED_POINT_PASSES: usize = 16;

pub(super) struct LogicalRewriteOutput {
    plan: LogicalPlan,
    events: Vec<RuleEvent>,
    trace: StageTrace,
    warning: Option<String>,
}

impl LogicalRewriteOutput {
    pub(super) fn plan(&self) -> &LogicalPlan {
        &self.plan
    }

    pub(super) fn events(&self) -> &[RuleEvent] {
        &self.events
    }

    pub(super) fn trace(&self) -> &StageTrace {
        &self.trace
    }

    pub(super) fn warning(&self) -> Option<&str> {
        self.warning.as_deref()
    }
}

#[cfg(test)]
pub(super) fn rewrite_logical_plan(plan: &LogicalPlan) -> LogicalRewriteOutput {
    rewrite_logical_plan_with_pass_limit(plan, MAX_FIXED_POINT_PASSES)
}

pub(super) fn rewrite_logical_plan_with_catalog(
    plan: &LogicalPlan,
    catalog: &super::OptimizerCatalog,
    options: crate::OptimizerQualificationOptions,
) -> LogicalRewriteOutput {
    // Choose chain starts first; the fixed-point rewrite then pushes each
    // lifted conjunct down to the expansion that binds it.
    let mut start_events = Vec::new();
    let started = super::chain_start::rewrite(plan.clone(), catalog, options, &mut start_events);
    let mut quantifier_events = Vec::new();
    let pushed = super::path_quantifier::rewrite(started, options, &mut quantifier_events);
    let mut output = rewrite_logical_plan_owned(pushed);
    output.events.splice(0..0, quantifier_events);
    output.events.splice(0..0, start_events);
    output.plan = super::proofs::rewrite(output.plan, catalog, options, &mut output.events);
    let applied = output
        .events
        .iter()
        .filter(|event| event.outcome() == crate::RuleOutcome::Applied)
        .count();
    let skipped = output
        .events
        .iter()
        .filter(|event| event.outcome() == crate::RuleOutcome::Skipped)
        .count();
    output.trace = LOGICAL_REWRITE_STAGE.trace(
        StageStats::new(logical_node_count(plan), logical_node_count(&output.plan))
            .with_rule_counts(applied, skipped),
    );
    output
}

fn rewrite_logical_plan_owned(plan: LogicalPlan) -> LogicalRewriteOutput {
    rewrite_logical_plan_owned_with_pass_limit(plan, MAX_FIXED_POINT_PASSES)
}

#[cfg(test)]
fn rewrite_logical_plan_with_pass_limit(
    plan: &LogicalPlan,
    max_passes: usize,
) -> LogicalRewriteOutput {
    rewrite_logical_plan_owned_with_pass_limit(plan.clone(), max_passes)
}

fn rewrite_logical_plan_owned_with_pass_limit(
    mut current: LogicalPlan,
    max_passes: usize,
) -> LogicalRewriteOutput {
    assert!(
        max_passes > 0,
        "logical rewrite pass limit must be non-zero"
    );
    let input_count = logical_node_count(&current);
    let mut events = Vec::new();

    for pass in 1..=max_passes {
        let mut pass_events = Vec::new();
        let next = rewrite_bottom_up(current, &mut pass_events);
        if pass_events.is_empty() {
            let applied_rules = events.len();
            return LogicalRewriteOutput {
                trace: LOGICAL_REWRITE_STAGE.trace(
                    StageStats::new(input_count, logical_node_count(&next))
                        .with_rule_counts(applied_rules, 0),
                ),
                plan: next,
                events,
                warning: None,
            };
        }
        events.extend(pass_events);
        current = next;

        if pass == max_passes {
            let warning = format!(
                "fixed_point_not_reached: logical rewrite still changed after {max_passes} passes; retained the last-pass logical plan"
            );
            let applied_rules = events.len();
            events.push(RuleEvent::skipped(
                "transformation:logical_rewrite_fixed_point",
                warning.clone(),
            ));
            return LogicalRewriteOutput {
                trace: LOGICAL_REWRITE_STAGE.trace(
                    StageStats::new(input_count, logical_node_count(&current))
                        .with_rule_counts(applied_rules, 1),
                ),
                plan: current,
                events,
                warning: Some(warning),
            };
        }
    }

    unreachable!("fixed-point loop always returns")
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn rewrite_bottom_up(plan: LogicalPlan, events: &mut Vec<RuleEvent>) -> LogicalPlan {
    let plan = match plan {
        LogicalPlan::VectorIndexSearch(scan) => LogicalPlan::VectorIndexSearch(Box::new(
            (*scan).map_input(|input| rewrite_bottom_up(input, events)),
        )),
        LogicalPlan::GraphMatch { program, input } => LogicalPlan::GraphMatch {
            program,
            input: input.map(|input| Box::new(rewrite_bottom_up(*input, events))),
        },
        LogicalPlan::UnionAll { left, right } => LogicalPlan::UnionAll {
            left: Box::new(rewrite_bottom_up(*left, events)),
            right: Box::new(rewrite_bottom_up(*right, events)),
        },
        LogicalPlan::NodeCartesianProduct { left, right } => LogicalPlan::NodeCartesianProduct {
            left: Box::new(rewrite_bottom_up(*left, events)),
            right: Box::new(rewrite_bottom_up(*right, events)),
        },
        LogicalPlan::NodeColumnLookup {
            variable,
            label,
            property,
            column,
            optional,
            node_visibility_predicate,
            input,
        } => LogicalPlan::NodeColumnLookup {
            variable,
            label,
            property,
            column,
            optional,
            node_visibility_predicate,
            input: Box::new(rewrite_bottom_up(*input, events)),
        },
        LogicalPlan::Expand {
            source_variable,
            source_label,
            rel_variable,
            rel_type,
            rel_properties,
            direction,
            target_variable,
            target_label,
            min_hops,
            max_hops,
            optional,
            input,
        } => LogicalPlan::Expand {
            source_variable,
            source_label,
            rel_variable,
            rel_type,
            rel_properties,
            direction,
            target_variable,
            target_label,
            min_hops,
            max_hops,
            optional,
            input: Box::new(rewrite_bottom_up(*input, events)),
        },
        LogicalPlan::OptionalDegree {
            source_variable,
            rel_type,
            rel_properties,
            direction,
            target_label,
            target_properties,
            alias,
            input,
        } => LogicalPlan::OptionalDegree {
            source_variable,
            rel_type,
            rel_properties,
            direction,
            target_label,
            target_properties,
            alias,
            input: Box::new(rewrite_bottom_up(*input, events)),
        },
        LogicalPlan::Filter { predicate, input } => LogicalPlan::Filter {
            predicate,
            input: Box::new(rewrite_bottom_up(*input, events)),
        },
        LogicalPlan::Project { items, input } => LogicalPlan::Project {
            items,
            input: Box::new(rewrite_bottom_up(*input, events)),
        },
        LogicalPlan::Aggregate {
            group_keys,
            items,
            graph_keys,
            input,
        } => LogicalPlan::Aggregate {
            group_keys,
            items,
            graph_keys,
            input: Box::new(rewrite_bottom_up(*input, events)),
        },
        LogicalPlan::Distinct { input } => LogicalPlan::Distinct {
            input: Box::new(rewrite_bottom_up(*input, events)),
        },
        LogicalPlan::Sort { items, input } => LogicalPlan::Sort {
            items,
            input: Box::new(rewrite_bottom_up(*input, events)),
        },
        LogicalPlan::Limit {
            offset,
            limit,
            input,
        } => LogicalPlan::Limit {
            offset,
            limit,
            input: Box::new(rewrite_bottom_up(*input, events)),
        },
        // UNWIND of a row expression consumes its input unchanged; rewrites
        // below it (filter pushdown into the source scan, for example) must
        // still run, or `WITH collect(..) AS xs UNWIND xs AS x` hides an
        // indexable start from the rest of the optimizer.
        LogicalPlan::UnwindRows {
            expression,
            variable,
            input,
        } => LogicalPlan::UnwindRows {
            expression,
            variable,
            input: Box::new(rewrite_bottom_up(*input, events)),
        },
        leaf => leaf,
    };

    rewrite_local(plan, events)
}

fn rewrite_local(plan: LogicalPlan, events: &mut Vec<RuleEvent>) -> LogicalPlan {
    if let Some(empty) = propagate_empty_input(&plan) {
        record(events, "propagate_empty_input");
        return empty;
    }
    match plan {
        LogicalPlan::Filter { predicate, input } => rewrite_filter(predicate, *input, events),
        LogicalPlan::Project { items, input } => rewrite_project(items, *input, events),
        LogicalPlan::Distinct { input } => match *input {
            LogicalPlan::Distinct { input } => {
                record(events, "remove_redundant_distinct");
                LogicalPlan::Distinct { input }
            }
            input => LogicalPlan::Distinct {
                input: Box::new(input),
            },
        },
        LogicalPlan::Sort { items, input } => match *input {
            LogicalPlan::Sort {
                items: inner_items,
                input,
            } if items == inner_items => {
                record(events, "remove_redundant_sort");
                LogicalPlan::Sort { items, input }
            }
            input => LogicalPlan::Sort {
                items,
                input: Box::new(input),
            },
        },
        LogicalPlan::Limit {
            offset,
            limit,
            input,
        } => rewrite_limit(offset, limit, *input, events),
        plan => plan,
    }
}

fn propagate_empty_input(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let empty = match plan {
        LogicalPlan::NodeCartesianProduct { left, right } => [left.as_ref(), right.as_ref()]
            .into_iter()
            .find(|plan| is_empty_limit(plan))?,
        LogicalPlan::NodeColumnLookup { input, .. }
        | LogicalPlan::Expand { input, .. }
        | LogicalPlan::OptionalDegree { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
            if is_empty_limit(input) =>
        {
            input
        }
        LogicalPlan::Aggregate {
            group_keys, input, ..
        } if !group_keys.is_empty() && is_empty_limit(input) => input,
        _ => return None,
    };
    Some(empty.clone())
}

fn is_empty_limit(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Limit { limit: Some(0), .. })
}

fn rewrite_project(
    mut items: Vec<Projection>,
    input: LogicalPlan,
    events: &mut Vec<RuleEvent>,
) -> LogicalPlan {
    for item in &mut items {
        if constant_list_lookup::rewrite(&mut item.expression) {
            record(events, "constant_list_lookup_to_case");
        }
    }
    match input {
        LogicalPlan::Project {
            items: inner_items,
            input,
        } => {
            let Some(composed_items) = compose_projection_items(&items, &inner_items) else {
                return LogicalPlan::Project {
                    items,
                    input: Box::new(LogicalPlan::Project {
                        items: inner_items,
                        input,
                    }),
                };
            };
            record(events, "collapse_adjacent_projects");
            LogicalPlan::Project {
                items: composed_items,
                input,
            }
        }
        LogicalPlan::Aggregate {
            group_keys,
            items: aggregate_items,
            graph_keys,
            input,
        } => {
            let Some(required_columns) = projection_column_dependencies(&items) else {
                return LogicalPlan::Project {
                    items,
                    input: Box::new(LogicalPlan::Aggregate {
                        group_keys,
                        items: aggregate_items,
                        graph_keys,
                        input,
                    }),
                };
            };
            let output_names = group_keys
                .iter()
                .map(|item| item.name.as_str())
                .chain(aggregate_items.iter().map(|item| item.name.as_str()))
                .collect::<Vec<_>>();
            if output_names.iter().copied().collect::<BTreeSet<_>>().len() != output_names.len() {
                return LogicalPlan::Project {
                    items,
                    input: Box::new(LogicalPlan::Aggregate {
                        group_keys,
                        items: aggregate_items,
                        graph_keys,
                        input,
                    }),
                };
            }
            let original_len = aggregate_items.len();
            let aggregate_items = aggregate_items
                .into_iter()
                .filter(|item| required_columns.contains(&item.name))
                .collect::<Vec<_>>();
            if aggregate_items.len() != original_len {
                record(events, "prune_unused_aggregates");
            }
            LogicalPlan::Project {
                items,
                input: Box::new(LogicalPlan::Aggregate {
                    group_keys,
                    items: aggregate_items,
                    graph_keys,
                    input,
                }),
            }
        }
        input => LogicalPlan::Project {
            items,
            input: Box::new(input),
        },
    }
}

fn compose_projection_items(
    outer_items: &[Projection],
    inner_items: &[Projection],
) -> Option<Vec<Projection>> {
    let mut inner_by_name = BTreeMap::new();
    for item in inner_items {
        if inner_by_name
            .insert(item.name.as_str(), &item.expression)
            .is_some()
        {
            return None;
        }
    }
    outer_items
        .iter()
        .cloned()
        .map(|mut item| {
            item.expression = match item.expression {
                ProjectionExpression::Column(column) => {
                    inner_by_name.get(column.as_str()).copied()?.clone()
                }
                expression if !projection_expression_references_column(&expression) => expression,
                _ => return None,
            };
            Some(item)
        })
        .collect()
}

fn projection_column_dependencies(items: &[Projection]) -> Option<BTreeSet<String>> {
    let mut columns = BTreeSet::new();
    for item in items {
        if !collect_projection_columns(&item.expression, &mut columns) {
            return None;
        }
    }
    Some(columns)
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn collect_projection_columns(
    expression: &ProjectionExpression,
    columns: &mut BTreeSet<String>,
) -> bool {
    match expression {
        ProjectionExpression::Case { .. }
        | ProjectionExpression::VectorDistance { .. }
        | ProjectionExpression::Binary { .. }
        | ProjectionExpression::Not(_)
        | ProjectionExpression::IsNull { .. }
        | ProjectionExpression::ListFunction { .. }
        | ProjectionExpression::StringFunction { .. }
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
        | ProjectionExpression::RelationshipValueEndpoint { .. }
        | ProjectionExpression::MapLiteral(_) => {
            expression.all_children(|child| collect_projection_columns(child, columns))
        }
        // Comprehension elements are bound by the enclosing expression.
        ProjectionExpression::LocalVariable { .. } => true,
        ProjectionExpression::Column(column) => {
            columns.insert(column.clone());
            true
        }
        ProjectionExpression::Literal(_) => true,
        ProjectionExpression::Coalesce(expressions) => expressions
            .iter()
            .all(|expression| collect_projection_columns(expression, columns)),
        ProjectionExpression::Left { expression, .. }
        | ProjectionExpression::Lower(expression)
        | ProjectionExpression::JsonValue { expression, .. }
        | ProjectionExpression::JsonString { expression, .. } => {
            collect_projection_columns(expression, columns)
        }
        ProjectionExpression::ColumnDefaultIfNullOrEq { column, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { column, .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { column, .. }
        | ProjectionExpression::ColumnProperty { column, .. }
        | ProjectionExpression::Path { column, .. } => {
            columns.insert(column.clone());
            true
        }
        ProjectionExpression::CaseColumnSearchRank(rank) => {
            columns.insert(rank.column.clone());
            true
        }
        ProjectionExpression::Variable { .. }
        | ProjectionExpression::Property { .. }
        | ProjectionExpression::Id { .. }
        | ProjectionExpression::RelationshipType { .. }
        | ProjectionExpression::Label { .. }
        | ProjectionExpression::RelationshipEndpoint { .. }
        | ProjectionExpression::DatePart { .. }
        | ProjectionExpression::DefaultIfNullOrEq { .. }
        | ProjectionExpression::DefaultIfNull { .. }
        | ProjectionExpression::CasePropertyNotNullOrEq { .. }
        | ProjectionExpression::CasePropertyEqualsRank { .. }
        | ProjectionExpression::CaseLowerPropertyDefault { .. }
        | ProjectionExpression::CaseCoalesceDifferenceFloorZero { .. }
        | ProjectionExpression::CaseEntitySearchRank(_)
        // A pattern reads the graph and variables it introduces.
        | ProjectionExpression::Pattern(_) => false,
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn projection_expression_references_column(expression: &ProjectionExpression) -> bool {
    match expression {
        ProjectionExpression::Case { .. }
        | ProjectionExpression::VectorDistance { .. }
        | ProjectionExpression::Binary { .. }
        | ProjectionExpression::Not(_)
        | ProjectionExpression::IsNull { .. }
        | ProjectionExpression::ListFunction { .. }
        | ProjectionExpression::StringFunction { .. }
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
        | ProjectionExpression::RelationshipValueEndpoint { .. }
        | ProjectionExpression::MapLiteral(_) => {
            !expression.all_children(|child| !projection_expression_references_column(child))
        }
        // Its body reads enclosing columns as locals.
        ProjectionExpression::Pattern(_) => true,
        ProjectionExpression::LocalVariable { .. } => false,
        ProjectionExpression::Column(_)
        | ProjectionExpression::ColumnDefaultIfNullOrEq { .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { .. }
        | ProjectionExpression::ColumnProperty { .. }
        | ProjectionExpression::Path { .. }
        | ProjectionExpression::CaseColumnSearchRank(_) => true,
        ProjectionExpression::Coalesce(expressions) => expressions
            .iter()
            .any(projection_expression_references_column),
        ProjectionExpression::Left { expression, .. }
        | ProjectionExpression::Lower(expression)
        | ProjectionExpression::JsonValue { expression, .. }
        | ProjectionExpression::JsonString { expression, .. } => {
            projection_expression_references_column(expression)
        }
        ProjectionExpression::Variable { .. }
        | ProjectionExpression::Property { .. }
        | ProjectionExpression::Id { .. }
        | ProjectionExpression::RelationshipType { .. }
        | ProjectionExpression::Label { .. }
        | ProjectionExpression::RelationshipEndpoint { .. }
        | ProjectionExpression::Literal(_)
        | ProjectionExpression::DatePart { .. }
        | ProjectionExpression::DefaultIfNullOrEq { .. }
        | ProjectionExpression::DefaultIfNull { .. }
        | ProjectionExpression::CasePropertyNotNullOrEq { .. }
        | ProjectionExpression::CasePropertyEqualsRank { .. }
        | ProjectionExpression::CaseLowerPropertyDefault { .. }
        | ProjectionExpression::CaseCoalesceDifferenceFloorZero { .. }
        | ProjectionExpression::CaseEntitySearchRank(_) => false,
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn rewrite_filter(
    predicate: Predicate,
    input: LogicalPlan,
    events: &mut Vec<RuleEvent>,
) -> LogicalPlan {
    let simplified = simplify_predicate(predicate.clone());
    if simplified != predicate {
        record(events, "simplify_filter_predicate");
    }
    let predicate = simplified;
    match predicate {
        Predicate::ConstantBool(true) => {
            record(events, "remove_true_filter");
            input
        }
        Predicate::ConstantBool(false) => {
            record(events, "replace_false_filter_with_empty_limit");
            canonical_empty_limit(input)
        }
        predicate if matches!(input, LogicalPlan::Expand { .. }) => {
            rewrite_filter_into_expand(predicate, input, events)
        }
        outer => match input {
            LogicalPlan::Filter {
                predicate: inner,
                input,
            } => {
                record(events, "fuse_adjacent_filters");
                rewrite_filter(Predicate::And(vec![inner, outer]), *input, events)
            }
            input => LogicalPlan::Filter {
                predicate: outer,
                input: Box::new(input),
            },
        },
    }
}

fn rewrite_filter_into_expand(
    predicate: Predicate,
    input: LogicalPlan,
    events: &mut Vec<RuleEvent>,
) -> LogicalPlan {
    let LogicalPlan::Expand {
        source_variable,
        source_label,
        rel_variable,
        rel_type,
        mut rel_properties,
        direction,
        target_variable,
        target_label,
        min_hops,
        max_hops,
        optional,
        input,
    } = input
    else {
        unreachable!("filter-into-expand requires an expand input")
    };
    let predicates = match predicate {
        Predicate::And(predicates) => predicates,
        predicate => vec![predicate],
    };
    let mut source_predicates = Vec::new();
    let mut residual_predicates = Vec::new();
    let mut embedded_relationship_predicate = false;

    for predicate in predicates {
        if !optional
            && min_hops == 1
            && max_hops == 1
            && let Some(rel_variable) = &rel_variable
            && let Predicate::PropertyEq {
                variable,
                property,
                value,
            } = &predicate
            && variable == rel_variable
        {
            if rel_properties
                .get(property)
                .is_some_and(|existing| existing != value)
            {
                record(events, "detect_conflicting_relationship_filter");
                return canonical_empty_limit(*input);
            }
            rel_properties
                .entry(property.clone())
                .or_insert_with(|| value.clone());
            embedded_relationship_predicate = true;
            continue;
        }
        // Expand binds only its target and relationship. A conjunct over
        // other variables reads input bindings that every output row repeats,
        // so it commutes with the expansion (including an optional one) and can
        // keep moving toward the scan that introduced it.
        if predicate_references_only_input_variables(
            &predicate,
            &target_variable,
            rel_variable.as_deref(),
        ) {
            source_predicates.push(predicate);
        } else {
            residual_predicates.push(predicate);
        }
    }

    if source_predicates.is_empty() && !embedded_relationship_predicate {
        return LogicalPlan::Filter {
            predicate: predicates_from_terms(residual_predicates),
            input: Box::new(LogicalPlan::Expand {
                source_variable,
                source_label,
                rel_variable,
                rel_type,
                rel_properties,
                direction,
                target_variable,
                target_label,
                min_hops,
                max_hops,
                optional,
                input,
            }),
        };
    }

    let input = if source_predicates.is_empty() {
        *input
    } else {
        record(events, "push_source_filter_below_expand");
        rewrite_filter(predicates_from_terms(source_predicates), *input, events)
    };
    if embedded_relationship_predicate {
        record(events, "embed_relationship_filter_into_expand");
    }
    let expand = LogicalPlan::Expand {
        source_variable,
        source_label,
        rel_variable,
        rel_type,
        rel_properties,
        direction,
        target_variable,
        target_label,
        min_hops,
        max_hops,
        optional,
        input: Box::new(input),
    };
    if residual_predicates.is_empty() {
        expand
    } else {
        LogicalPlan::Filter {
            predicate: predicates_from_terms(residual_predicates),
            input: Box::new(expand),
        }
    }
}

fn predicates_from_terms(predicates: Vec<Predicate>) -> Predicate {
    simplify_predicate(Predicate::And(predicates))
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn predicate_references_only_input_variables(
    predicate: &Predicate,
    target: &str,
    relationship: Option<&str>,
) -> bool {
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => {
            predicates.iter().all(|predicate| {
                predicate_references_only_input_variables(predicate, target, relationship)
            })
        }
        Predicate::Not(predicate) => {
            predicate_references_only_input_variables(predicate, target, relationship)
        }
        Predicate::IdEq {
            variable: current, ..
        }
        | Predicate::IdNotEq {
            variable: current, ..
        }
        | Predicate::IdCompare {
            variable: current, ..
        }
        | Predicate::IdIn {
            variable: current, ..
        }
        | Predicate::PropertyEq {
            variable: current, ..
        }
        | Predicate::PropertyNotEq {
            variable: current, ..
        }
        | Predicate::PropertyCompare {
            variable: current, ..
        }
        | Predicate::PropertyListContains {
            variable: current, ..
        }
        | Predicate::PropertyListContainsLower {
            variable: current, ..
        }
        | Predicate::PropertyContains {
            variable: current, ..
        }
        | Predicate::PropertyStartsWith {
            variable: current, ..
        }
        | Predicate::PropertyEndsWith {
            variable: current, ..
        }
        | Predicate::PropertyRegexMatch {
            variable: current, ..
        }
        | Predicate::PropertyIsNull {
            variable: current, ..
        }
        | Predicate::PropertyIsNotNull {
            variable: current, ..
        }
        | Predicate::PropertyIn {
            variable: current, ..
        } => current != target && Some(current.as_str()) != relationship,
        Predicate::ConstantBool(_)
        | Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. }
        | Predicate::ExpressionEq { .. }
        | Predicate::ExpressionNotEq { .. }
        | Predicate::ExpressionCompare { .. }
        | Predicate::ExpressionContains { .. }
        | Predicate::ExpressionRegexMatch { .. } => false,
        Predicate::ExpressionIn { .. } => false,
    }
}

fn rewrite_limit(
    offset: usize,
    limit: Option<usize>,
    input: LogicalPlan,
    events: &mut Vec<RuleEvent>,
) -> LogicalPlan {
    if limit == Some(0) {
        if offset != 0 {
            record(events, "canonicalize_empty_limit");
        }
        return canonical_empty_limit(input);
    }
    if offset == 0 && limit.is_none() {
        record(events, "remove_unbounded_limit");
        return input;
    }

    let LogicalPlan::Limit {
        offset: inner_offset,
        limit: inner_limit,
        input,
    } = input
    else {
        return LogicalPlan::Limit {
            offset,
            limit,
            input: Box::new(input),
        };
    };

    record(events, "compose_adjacent_limits");
    if inner_limit.is_some_and(|inner_limit| offset >= inner_limit) {
        return canonical_empty_limit(*input);
    }

    let remaining_inner = inner_limit.map(|inner_limit| inner_limit - offset);
    let combined_limit = match (limit, remaining_inner) {
        (Some(outer), Some(inner)) => Some(outer.min(inner)),
        (Some(outer), None) => Some(outer),
        (None, Some(inner)) => Some(inner),
        (None, None) => None,
    };
    if combined_limit == Some(0) {
        return canonical_empty_limit(*input);
    }

    LogicalPlan::Limit {
        offset: inner_offset.saturating_add(offset),
        limit: combined_limit,
        input,
    }
}

fn canonical_empty_limit(input: LogicalPlan) -> LogicalPlan {
    let input = match input {
        LogicalPlan::Limit { input, .. } => input,
        input => Box::new(input),
    };
    LogicalPlan::Limit {
        offset: 0,
        limit: Some(0),
        input,
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn simplify_predicate(predicate: Predicate) -> Predicate {
    match predicate {
        Predicate::And(predicates) => simplify_conjunction(predicates),
        Predicate::Or(predicates) => simplify_disjunction(predicates),
        Predicate::Not(predicate) => match simplify_predicate(*predicate) {
            Predicate::ConstantBool(value) => Predicate::ConstantBool(!value),
            Predicate::Not(predicate) => *predicate,
            predicate => Predicate::Not(Box::new(predicate)),
        },
        Predicate::IdIn { variable, values } => {
            let values = deduplicate_values(values);
            match values.as_slice() {
                [] => Predicate::ConstantBool(false),
                [value] => Predicate::IdEq {
                    variable,
                    value: value.clone(),
                },
                _ => Predicate::IdIn { variable, values },
            }
        }
        Predicate::PropertyIn {
            variable,
            property,
            values,
        } => {
            let values = deduplicate_values(values);
            match values.as_slice() {
                [] => Predicate::ConstantBool(false),
                [value] => Predicate::PropertyEq {
                    variable,
                    property,
                    value: value.clone(),
                },
                _ => Predicate::PropertyIn {
                    variable,
                    property,
                    values,
                },
            }
        }
        predicate => predicate,
    }
}

fn simplify_conjunction(predicates: Vec<Predicate>) -> Predicate {
    let mut simplified = Vec::new();
    for predicate in predicates {
        match simplify_predicate(predicate) {
            Predicate::ConstantBool(false) => return Predicate::ConstantBool(false),
            Predicate::ConstantBool(true) => {}
            Predicate::And(nested) => append_unique(&mut simplified, nested),
            predicate => append_unique(&mut simplified, [predicate]),
        }
    }
    if has_conflicting_exact_conjunction(&simplified) {
        return Predicate::ConstantBool(false);
    }
    match simplified.len() {
        0 => Predicate::ConstantBool(true),
        1 => simplified.pop().expect("single predicate should exist"),
        _ => Predicate::And(simplified),
    }
}

fn has_conflicting_exact_conjunction(predicates: &[Predicate]) -> bool {
    predicates.iter().enumerate().any(|(index, predicate)| {
        predicates[index + 1..]
            .iter()
            .any(|other| exact_predicates_conflict(predicate, other))
    })
}

fn exact_predicates_conflict(left: &Predicate, right: &Predicate) -> bool {
    match (left, right) {
        (
            Predicate::IdEq {
                variable: left_variable,
                value: left_value,
            },
            Predicate::IdEq {
                variable: right_variable,
                value: right_value,
            },
        ) => left_variable == right_variable && left_value != right_value,
        (
            Predicate::PropertyEq {
                variable: left_variable,
                property: left_property,
                value: left_value,
            },
            Predicate::PropertyEq {
                variable: right_variable,
                property: right_property,
                value: right_value,
            },
        ) => {
            left_variable == right_variable
                && left_property == right_property
                && left_value != right_value
        }
        _ => false,
    }
}

fn simplify_disjunction(predicates: Vec<Predicate>) -> Predicate {
    let mut simplified = Vec::new();
    for predicate in predicates {
        match simplify_predicate(predicate) {
            Predicate::ConstantBool(true) => return Predicate::ConstantBool(true),
            Predicate::ConstantBool(false) => {}
            Predicate::Or(nested) => append_unique(&mut simplified, nested),
            predicate => append_unique(&mut simplified, [predicate]),
        }
    }
    if let Some(predicate) = collapse_exact_disjunction(&simplified) {
        return predicate;
    }
    match simplified.len() {
        0 => Predicate::ConstantBool(false),
        1 => simplified.pop().expect("single predicate should exist"),
        _ => Predicate::Or(simplified),
    }
}

fn collapse_exact_disjunction(predicates: &[Predicate]) -> Option<Predicate> {
    let mut id_variable: Option<&str> = None;
    let mut id_values = Vec::new();
    let mut property_key: Option<(&str, &str)> = None;
    let mut property_values = Vec::new();

    for predicate in predicates {
        match predicate {
            Predicate::IdEq { variable, value } if property_key.is_none() => {
                if id_variable.is_some_and(|current| current != variable.as_str()) {
                    return None;
                }
                id_variable.get_or_insert(variable.as_str());
                id_values.push(value.clone());
            }
            Predicate::IdIn { variable, values } if property_key.is_none() => {
                if id_variable.is_some_and(|current| current != variable.as_str()) {
                    return None;
                }
                id_variable.get_or_insert(variable.as_str());
                id_values.extend(values.iter().cloned());
            }
            Predicate::PropertyEq {
                variable,
                property,
                value,
            } if id_variable.is_none() => {
                if property_key.is_some_and(|(cur_var, cur_prop)| {
                    cur_var != variable.as_str() || cur_prop != property.as_str()
                }) {
                    return None;
                }
                property_key.get_or_insert((variable.as_str(), property.as_str()));
                property_values.push(value.clone());
            }
            Predicate::PropertyIn {
                variable,
                property,
                values,
            } if id_variable.is_none() => {
                if property_key.is_some_and(|(cur_var, cur_prop)| {
                    cur_var != variable.as_str() || cur_prop != property.as_str()
                }) {
                    return None;
                }
                property_key.get_or_insert((variable.as_str(), property.as_str()));
                property_values.extend(values.iter().cloned());
            }
            _ => return None,
        }
    }

    if let Some(variable) = id_variable {
        let mut id_values = deduplicate_values(id_values);
        let variable = variable.to_string();
        return if id_values.len() == 1 {
            Some(Predicate::IdEq {
                variable,
                value: id_values.pop().expect("single value checked"),
            })
        } else {
            Some(Predicate::IdIn {
                variable,
                values: id_values,
            })
        };
    }
    property_key.map(|(variable, property)| {
        let mut property_values = deduplicate_values(property_values);
        let variable = variable.to_string();
        let property = property.to_string();
        if property_values.len() == 1 {
            Predicate::PropertyEq {
                variable,
                property,
                value: property_values.pop().expect("single value checked"),
            }
        } else {
            Predicate::PropertyIn {
                variable,
                property,
                values: property_values,
            }
        }
    })
}

fn push_unique_value(values: &mut Vec<Value>, value: Value) {
    if !values.contains(&value) {
        values.push(value);
    }
}

fn append_unique(output: &mut Vec<Predicate>, predicates: impl IntoIterator<Item = Predicate>) {
    for predicate in predicates {
        if !output.contains(&predicate) {
            output.push(predicate);
        }
    }
}

fn deduplicate_values(values: Vec<Value>) -> Vec<Value> {
    if values.len() <= 16 {
        let mut output = Vec::with_capacity(values.len());
        for value in values {
            push_unique_value(&mut output, value);
        }
        return output;
    }
    // `hawdb_core::Value` implements `Eq + Hash` consistently with `Ord`
    // (`total_cmp` / `to_bits`), so borrowing from `values` preserves
    // first-occurrence order in O(N) with zero `Value::clone()`.
    let mut seen = std::collections::HashSet::with_capacity(values.len());
    let keep: Vec<bool> = values.iter().map(|value| seen.insert(value)).collect();
    if seen.len() == values.len() {
        drop(seen);
        return values;
    }
    drop(seen);
    values
        .into_iter()
        .zip(keep)
        .filter_map(|(value, keep)| keep.then_some(value))
        .collect()
}

fn record(events: &mut Vec<RuleEvent>, rule: &'static str) {
    events.push(RuleEvent::applied(
        format!("transformation:{rule}"),
        "logical expression was simplified",
    ));
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn logical_node_count(plan: &LogicalPlan) -> usize {
    match plan {
        LogicalPlan::VectorIndexSearch(scan) => {
            1 + scan.input.as_deref().map(logical_node_count).unwrap_or(0)
        }
        LogicalPlan::GraphMatch { input, .. } => {
            1 + input.as_deref().map(logical_node_count).unwrap_or(0)
        }
        LogicalPlan::UnionAll { left, right }
        | LogicalPlan::NodeCartesianProduct { left, right } => {
            1 + logical_node_count(left) + logical_node_count(right)
        }
        LogicalPlan::NodeColumnLookup { input, .. }
        | LogicalPlan::Expand { input, .. }
        | LogicalPlan::OptionalDegree { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => 1 + logical_node_count(input),
        _ => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OptimizationSearchReport, RuleOutcome};
    use hawdb_cypher::RelationshipDirection;
    use hawdb_plan_cypher::{
        AggregateFunction, AggregateTarget, Aggregation, SortDirection, SortItem, SortKey,
    };

    fn scan() -> LogicalPlan {
        LogicalPlan::NodeScan {
            variable: "m".to_string(),
            label: "Memory".to_string(),
        }
    }

    fn property_eq(value: i64) -> Predicate {
        Predicate::PropertyEq {
            variable: "m".to_string(),
            property: "kind".to_string(),
            value: Value::Int(value),
        }
    }

    fn expand(optional: bool) -> LogicalPlan {
        LogicalPlan::Expand {
            source_variable: "m".to_string(),
            source_label: "Memory".to_string(),
            rel_variable: Some("r".to_string()),
            rel_type: "MENTIONS".to_string(),
            rel_properties: Default::default(),
            direction: RelationshipDirection::Outgoing,
            target_variable: "e".to_string(),
            target_label: "Entity".to_string(),
            min_hops: 1,
            max_hops: 1,
            optional,
            input: Box::new(scan()),
        }
    }

    #[test]
    fn rewrite_is_idempotent_and_fuses_filters() {
        let outer = Predicate::PropertyEq {
            variable: "m".to_string(),
            property: "space_id".to_string(),
            value: Value::Int(1),
        };
        let plan = LogicalPlan::Filter {
            predicate: Predicate::And(vec![Predicate::ConstantBool(true), outer.clone()]),
            input: Box::new(LogicalPlan::Filter {
                predicate: property_eq(2),
                input: Box::new(scan()),
            }),
        };

        let first = rewrite_logical_plan(&plan);
        let second = rewrite_logical_plan(first.plan());

        assert_eq!(first.plan(), second.plan());
        assert!(matches!(
            first.plan(),
            LogicalPlan::Filter {
                predicate: Predicate::And(predicates),
                input,
            } if predicates == &vec![property_eq(2), outer]
                && matches!(input.as_ref(), LogicalPlan::NodeScan { .. })
        ));
        assert!(first
            .events()
            .iter()
            .any(|event| { event.rule() == "transformation:fuse_adjacent_filters" }));
    }

    #[test]
    fn rewrite_logical_plan_owned_matches_borrowed_rewrite() {
        let outer = Predicate::PropertyEq {
            variable: "n".to_string(),
            property: "active".to_string(),
            value: Value::Bool(true),
        };
        let plan = LogicalPlan::Filter {
            predicate: Predicate::And(vec![Predicate::ConstantBool(true), outer]),
            input: Box::new(LogicalPlan::Filter {
                predicate: property_eq(2),
                input: Box::new(scan()),
            }),
        };

        let borrowed = rewrite_logical_plan(&plan);
        let owned = rewrite_logical_plan_owned(plan);

        assert_eq!(owned.plan(), borrowed.plan());
        assert_eq!(owned.events(), borrowed.events());
        assert_eq!(owned.warning(), borrowed.warning());
        assert_eq!(owned.trace(), borrowed.trace());
    }

    #[test]
    fn fixed_point_limit_retains_last_rewrite_and_reports_non_convergence() {
        let plan = LogicalPlan::Filter {
            predicate: Predicate::ConstantBool(true),
            input: Box::new(scan()),
        };

        let output = rewrite_logical_plan_with_pass_limit(&plan, 1);

        assert_eq!(output.plan(), &scan());
        assert!(output.events().iter().any(|event| {
            event.rule() == "transformation:remove_true_filter"
                && event.outcome() == RuleOutcome::Applied
        }));
        assert!(output.events().iter().any(|event| {
            event.rule() == "transformation:logical_rewrite_fixed_point"
                && event.outcome() == RuleOutcome::Skipped
                && event.detail().contains("fixed_point_not_reached")
        }));
        assert!(output
            .warning()
            .is_some_and(|warning| warning.contains("fixed_point_not_reached")));
        assert_eq!(output.trace().stats().input_count, 2);
        assert_eq!(output.trace().stats().output_count, 1);
        assert_eq!(output.trace().stats().applied_rules, 1);
        assert_eq!(output.trace().stats().skipped_rules, 1);

        let mut report = OptimizationSearchReport::memo(1);
        super::super::lowering::record_logical_rewrite(&mut report, &output);
        assert!(report
            .warnings()
            .iter()
            .any(|warning| warning.contains("fixed_point_not_reached")));
    }

    #[test]
    fn false_filter_becomes_canonical_empty_limit() {
        let plan = LogicalPlan::Filter {
            predicate: Predicate::PropertyIn {
                variable: "m".to_string(),
                property: "kind".to_string(),
                values: Vec::new(),
            },
            input: Box::new(scan()),
        };

        assert!(matches!(
            rewrite_logical_plan(&plan).plan(),
            LogicalPlan::Limit {
                offset: 0,
                limit: Some(0),
                input,
            } if matches!(input.as_ref(), LogicalPlan::NodeScan { .. })
        ));
    }

    #[test]
    fn adjacent_limits_compose_without_changing_offset_semantics() {
        let plan = LogicalPlan::Limit {
            offset: 3,
            limit: Some(10),
            input: Box::new(LogicalPlan::Limit {
                offset: 5,
                limit: Some(20),
                input: Box::new(scan()),
            }),
        };

        assert!(matches!(
            rewrite_logical_plan(&plan).plan(),
            LogicalPlan::Limit {
                offset: 8,
                limit: Some(10),
                input,
            } if matches!(input.as_ref(), LogicalPlan::NodeScan { .. })
        ));
    }

    #[test]
    fn redundant_order_and_distinct_operators_are_removed() {
        let items = vec![SortItem {
            key: SortKey::Id {
                variable: "m".to_string(),
            },
            direction: SortDirection::Asc,
        }];
        let plan = LogicalPlan::Distinct {
            input: Box::new(LogicalPlan::Distinct {
                input: Box::new(LogicalPlan::Sort {
                    items: items.clone(),
                    input: Box::new(LogicalPlan::Sort {
                        items: items.clone(),
                        input: Box::new(scan()),
                    }),
                }),
            }),
        };

        assert_eq!(
            rewrite_logical_plan(&plan).plan(),
            &LogicalPlan::Distinct {
                input: Box::new(LogicalPlan::Sort {
                    items,
                    input: Box::new(scan()),
                }),
            }
        );
    }

    /// `WITH collect(..) AS xs UNWIND xs AS x` must not hide the plan below
    /// the UNWIND from the rewrites: the source filter still moves below the
    /// expansion, where lowering can turn it into an index seek (#1606).
    #[test]
    fn rewrites_run_below_unwind_rows() {
        let source = property_eq(1);
        let plan = LogicalPlan::UnwindRows {
            expression: ProjectionExpression::Column("xs".to_string()),
            variable: "x".to_string(),
            input: Box::new(LogicalPlan::Filter {
                predicate: source.clone(),
                input: Box::new(expand(false)),
            }),
        };

        let output = rewrite_logical_plan(&plan);
        assert!(matches!(
            output.plan(),
            LogicalPlan::UnwindRows { input, variable, .. }
                if variable == "x"
                    && matches!(
                        input.as_ref(),
                        LogicalPlan::Expand { input, .. }
                            if matches!(
                                input.as_ref(),
                                LogicalPlan::Filter { predicate, input }
                                    if predicate == &source
                                        && matches!(input.as_ref(), LogicalPlan::NodeScan { .. })
                            )
                    )
        ));
        assert!(output
            .events()
            .iter()
            .any(|event| { event.rule() == "transformation:push_source_filter_below_expand" }));
    }

    #[test]
    fn source_filter_moves_before_expand_and_leaves_target_filter_pushable() {
        let source = property_eq(1);
        let target = Predicate::PropertyEq {
            variable: "e".to_string(),
            property: "kind".to_string(),
            value: Value::String("person".to_string()),
        };
        let plan = LogicalPlan::Filter {
            predicate: Predicate::And(vec![source.clone(), target.clone()]),
            input: Box::new(expand(false)),
        };

        let output = rewrite_logical_plan(&plan);
        assert!(matches!(
            output.plan(),
            LogicalPlan::Filter {
                predicate,
                input,
            } if predicate == &target
                && matches!(
                    input.as_ref(),
                    LogicalPlan::Expand { input, .. }
                        if matches!(
                            input.as_ref(),
                            LogicalPlan::Filter { predicate, input }
                                if predicate == &source
                                    && matches!(input.as_ref(), LogicalPlan::NodeScan { .. })
                        )
                )
        ));
        assert!(output
            .events()
            .iter()
            .any(|event| { event.rule() == "transformation:push_source_filter_below_expand" }));
    }

    #[test]
    fn input_filters_move_through_expansion_chains_to_their_binding() {
        // Filter(m, e, f) over Expand(e->f, optional) over Expand(m->e) over
        // scan(m): each conjunct lands directly above the operator binding it.
        let property = |variable: &str| Predicate::PropertyEq {
            variable: variable.to_string(),
            property: "kind".to_string(),
            value: Value::Int(1),
        };
        let second = |optional| LogicalPlan::Expand {
            source_variable: "e".to_string(),
            source_label: "Entity".to_string(),
            rel_variable: Some("s".to_string()),
            rel_type: "LINKS".to_string(),
            rel_properties: BTreeMap::new(),
            direction: RelationshipDirection::Outgoing,
            target_variable: "f".to_string(),
            target_label: "Entity".to_string(),
            min_hops: 1,
            max_hops: 1,
            optional,
            input: Box::new(expand(false)),
        };
        for optional in [false, true] {
            let plan = LogicalPlan::Filter {
                predicate: Predicate::And(vec![property("f"), property("e"), property("m")]),
                input: Box::new(second(optional)),
            };
            let output = rewrite_logical_plan(&plan);
            let LogicalPlan::Filter { predicate, input } = output.plan() else {
                panic!("{:?}", output.plan());
            };
            assert_eq!(predicate, &property("f"));
            let LogicalPlan::Expand { input, .. } = input.as_ref() else {
                panic!("{input:?}");
            };
            let LogicalPlan::Filter { predicate, input } = input.as_ref() else {
                panic!("{input:?}");
            };
            assert_eq!(predicate, &property("e"));
            let LogicalPlan::Expand { input, .. } = input.as_ref() else {
                panic!("{input:?}");
            };
            assert!(
                matches!(
                    input.as_ref(),
                    LogicalPlan::Filter { predicate, input }
                        if predicate == &property("m")
                            && matches!(input.as_ref(), LogicalPlan::NodeScan { .. })
                ),
                "{input:?}"
            );
        }
    }

    #[test]
    fn exact_relationship_filter_is_embedded_for_required_one_hop_expand() {
        let plan = LogicalPlan::Filter {
            predicate: Predicate::PropertyEq {
                variable: "r".to_string(),
                property: "role".to_string(),
                value: Value::String("subject".to_string()),
            },
            input: Box::new(expand(false)),
        };

        assert!(matches!(
            rewrite_logical_plan(&plan).plan(),
            LogicalPlan::Expand { rel_properties, .. }
                if rel_properties.get("role") == Some(&Value::String("subject".to_string()))
        ));
    }

    #[test]
    fn optional_expand_keeps_post_expand_relationship_filter() {
        let predicate = Predicate::PropertyEq {
            variable: "r".to_string(),
            property: "role".to_string(),
            value: Value::String("subject".to_string()),
        };
        let plan = LogicalPlan::Filter {
            predicate: predicate.clone(),
            input: Box::new(expand(true)),
        };

        assert!(matches!(
            rewrite_logical_plan(&plan).plan(),
            LogicalPlan::Filter { predicate: actual, input }
                if actual == &predicate
                    && matches!(
                        input.as_ref(),
                        LogicalPlan::Expand { rel_properties, optional: true, .. }
                            if rel_properties.is_empty()
                    )
        ));
    }

    #[test]
    fn exact_or_predicates_collapse_to_one_multiseek_predicate() {
        let plan = LogicalPlan::Filter {
            predicate: Predicate::Or(vec![property_eq(2), property_eq(1), property_eq(2)]),
            input: Box::new(scan()),
        };

        assert!(matches!(
            rewrite_logical_plan(&plan).plan(),
            LogicalPlan::Filter {
                predicate: Predicate::PropertyIn { values, .. },
                ..
            } if values == &vec![Value::Int(2), Value::Int(1)]
        ));
    }

    #[test]
    fn conflicting_exact_predicates_become_empty() {
        let plan = LogicalPlan::Filter {
            predicate: Predicate::And(vec![property_eq(1), property_eq(2)]),
            input: Box::new(scan()),
        };

        assert!(matches!(
            rewrite_logical_plan(&plan).plan(),
            LogicalPlan::Limit { limit: Some(0), .. }
        ));
    }

    #[test]
    fn empty_input_propagates_through_row_preserving_operators() {
        let plan = LogicalPlan::Project {
            items: vec![Projection {
                expression: ProjectionExpression::Property {
                    variable: "m".to_string(),
                    property: "title".to_string(),
                },
                name: "title".to_string(),
            }],
            input: Box::new(LogicalPlan::Distinct {
                input: Box::new(LogicalPlan::Sort {
                    items: vec![SortItem {
                        key: SortKey::Id {
                            variable: "m".to_string(),
                        },
                        direction: SortDirection::Asc,
                    }],
                    input: Box::new(LogicalPlan::Filter {
                        predicate: Predicate::ConstantBool(false),
                        input: Box::new(scan()),
                    }),
                }),
            }),
        };

        let output = rewrite_logical_plan(&plan);

        assert!(matches!(
            output.plan(),
            LogicalPlan::Limit {
                offset: 0,
                limit: Some(0),
                ..
            }
        ));
        assert!(output
            .events()
            .iter()
            .any(|event| event.rule() == "transformation:propagate_empty_input"));
    }

    #[test]
    fn empty_input_preserves_global_aggregate_but_eliminates_grouped_aggregate() {
        let empty = LogicalPlan::Filter {
            predicate: Predicate::ConstantBool(false),
            input: Box::new(scan()),
        };
        let count = Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::All,
            distinct: false,
            name: "memory_count".to_string(),
        };
        let global = LogicalPlan::Aggregate {
            graph_keys: Default::default(),
            group_keys: Vec::new(),
            items: vec![count.clone()],
            input: Box::new(empty.clone()),
        };
        let grouped = LogicalPlan::Aggregate {
            graph_keys: Default::default(),
            group_keys: vec![Projection {
                expression: ProjectionExpression::Property {
                    variable: "m".to_string(),
                    property: "kind".to_string(),
                },
                name: "kind".to_string(),
            }],
            items: vec![count],
            input: Box::new(empty),
        };

        assert!(matches!(
            rewrite_logical_plan(&global).plan(),
            LogicalPlan::Aggregate { input, .. }
                if matches!(input.as_ref(), LogicalPlan::Limit { limit: Some(0), .. })
        ));
        assert!(matches!(
            rewrite_logical_plan(&grouped).plan(),
            LogicalPlan::Limit { limit: Some(0), .. }
        ));
    }

    #[test]
    fn adjacent_projects_compose_direct_column_aliases() {
        let plan = LogicalPlan::Project {
            items: vec![Projection {
                expression: ProjectionExpression::Column("projected_title".to_string()),
                name: "title".to_string(),
            }],
            input: Box::new(LogicalPlan::Project {
                items: vec![Projection {
                    expression: ProjectionExpression::Property {
                        variable: "m".to_string(),
                        property: "title".to_string(),
                    },
                    name: "projected_title".to_string(),
                }],
                input: Box::new(scan()),
            }),
        };

        let output = rewrite_logical_plan(&plan);

        assert!(matches!(
            output.plan(),
            LogicalPlan::Project { items, input }
                if items
                    == &vec![Projection {
                        expression: ProjectionExpression::Property {
                            variable: "m".to_string(),
                            property: "title".to_string(),
                        },
                        name: "title".to_string(),
                    }]
                    && matches!(input.as_ref(), LogicalPlan::NodeScan { .. })
        ));
        assert!(output
            .events()
            .iter()
            .any(|event| { event.rule() == "transformation:collapse_adjacent_projects" }));
    }

    #[test]
    fn outer_projection_prunes_unreferenced_aggregate_computation() {
        let plan = LogicalPlan::Project {
            items: vec![Projection {
                expression: ProjectionExpression::Column("memory_count".to_string()),
                name: "memory_count".to_string(),
            }],
            input: Box::new(LogicalPlan::Aggregate {
                graph_keys: Default::default(),
                group_keys: vec![Projection {
                    expression: ProjectionExpression::Property {
                        variable: "m".to_string(),
                        property: "kind".to_string(),
                    },
                    name: "kind".to_string(),
                }],
                items: vec![
                    Aggregation {
                        function: AggregateFunction::Count,
                        target: AggregateTarget::All,
                        distinct: false,
                        name: "memory_count".to_string(),
                    },
                    Aggregation {
                        function: AggregateFunction::Collect,
                        target: AggregateTarget::Property {
                            variable: "m".to_string(),
                            property: "content".to_string(),
                        },
                        distinct: false,
                        name: "unused_contents".to_string(),
                    },
                ],
                input: Box::new(scan()),
            }),
        };

        let output = rewrite_logical_plan(&plan);

        assert!(matches!(
            output.plan(),
            LogicalPlan::Project { input, .. }
                if matches!(
                    input.as_ref(),
                    LogicalPlan::Aggregate { items, .. }
                        if items.len() == 1 && items[0].name == "memory_count"
                )
        ));
        assert!(output
            .events()
            .iter()
            .any(|event| event.rule() == "transformation:prune_unused_aggregates"));
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn deep_filter_rewrite_and_node_count_survive_256k_stack() {
        const DEPTH: usize = 500;
        let mut plan = LogicalPlan::NodeScan {
            variable: "n".into(),
            label: "Item".into(),
        };
        for _ in 0..DEPTH {
            plan = LogicalPlan::Filter {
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
                let mut events = Vec::new();
                let count = logical_node_count(&plan);
                assert_eq!(count, DEPTH + 1);
                let rewritten = rewrite_bottom_up(plan, &mut events);
                let mut cur = Some(rewritten);
                while let Some(node) = cur.take() {
                    if let LogicalPlan::Filter { input, .. } = node {
                        cur = Some(*input);
                    }
                }
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn deduplicate_values_and_collapse_exact_disjunction_preserve_order_and_floats() {
        let input: Vec<Value> = (0..128_i64).map(|i| Value::Int(i % 64)).collect();
        let actual = deduplicate_values(input);
        let expected: Vec<Value> = (0..64_i64).map(Value::Int).collect();
        assert_eq!(actual, expected);

        // Small-slice fast path preserves first-occurrence order.
        let small = vec![Value::Int(3), Value::Int(1), Value::Int(3), Value::Int(2)];
        assert_eq!(
            deduplicate_values(small),
            vec![Value::Int(3), Value::Int(1), Value::Int(2)]
        );

        // All-unique fast path returns identical sequence.
        let unique: Vec<Value> = (0..64_i64).map(Value::Int).collect();
        assert_eq!(deduplicate_values(unique.clone()), unique);

        // Float NaN / -0.0 / +0.0 consistency with Value::cmp/total_cmp.
        let mut floats = vec![
            Value::Float(-0.0),
            Value::Float(0.0),
            Value::Float(-0.0),
            Value::Float(f64::NAN),
            Value::Float(f64::NAN),
        ];
        floats.extend((0..20_i64).map(Value::Int));
        let deduped = deduplicate_values(floats);
        assert_eq!(deduped.len(), 23);
        assert_eq!(deduped[0], Value::Float(-0.0));
        assert_eq!(deduped[1], Value::Float(0.0));
        assert!(matches!(deduped[2], Value::Float(v) if v.is_nan()));

        // Disjunction collapse with duplicate PropertyEq disjuncts and single-value case.
        let disjuncts: Vec<Predicate> = (0..64_i64)
            .map(|i| Predicate::PropertyEq {
                variable: "n".into(),
                property: "code".into(),
                value: Value::Int(i % 32),
            })
            .collect();
        assert_eq!(
            collapse_exact_disjunction(&disjuncts),
            Some(Predicate::PropertyIn {
                variable: "n".into(),
                property: "code".into(),
                values: (0..32_i64).map(Value::Int).collect(),
            })
        );
        let single_dup = vec![
            Predicate::PropertyEq {
                variable: "n".into(),
                property: "code".into(),
                value: Value::Int(7),
            },
            Predicate::PropertyEq {
                variable: "n".into(),
                property: "code".into(),
                value: Value::Int(7),
            },
        ];
        assert_eq!(
            collapse_exact_disjunction(&single_dup),
            Some(Predicate::PropertyEq {
                variable: "n".into(),
                property: "code".into(),
                value: Value::Int(7),
            })
        );
    }
}
