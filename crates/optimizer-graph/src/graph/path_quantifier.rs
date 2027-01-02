// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Pushes `WHERE all(r IN relationships(p) WHERE P(r))` into a bounded
//! `GraphMatchStep::Expand`'s inline `hop_predicate` so traversal prunes per
//! hop and `match_reads` can demote `p` to an `O(depth)` trail when nothing
//! else reads `p`.

use crate::{OptimizerQualificationOptions, OptionalOptimizerRule, RuleEvent};
use hawdb_core::{ListQuantifier, Value};
use hawdb_plan_cypher::{
    GraphMatchProgram, GraphMatchStep, ListQuantifierProjection, LogicalPlan, PathFunction,
    Predicate, ProjectionExpression, ScalarBinaryOp, MAX_SHORTEST_PATH_HOPS,
};
use std::collections::BTreeSet;

/// Rewrites eligible `all(r IN relationships(p) WHERE P(r))` conjuncts into
/// inline per-hop predicates across `plan`.
pub(super) fn rewrite(
    plan: LogicalPlan,
    options: OptimizerQualificationOptions,
    events: &mut Vec<RuleEvent>,
) -> LogicalPlan {
    rewrite_plan(plan, options, events)
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn rewrite_plan(
    plan: LogicalPlan,
    options: OptimizerQualificationOptions,
    events: &mut Vec<RuleEvent>,
) -> LogicalPlan {
    match plan {
        LogicalPlan::Filter { predicate, input } => {
            let input = rewrite_plan(*input, options, events);
            match input {
                LogicalPlan::GraphMatch {
                    mut program,
                    input: gm_input,
                } if !program.optional => {
                    let residual = push_from_predicate(predicate, &mut program, options, events);
                    let gm = LogicalPlan::GraphMatch {
                        program,
                        input: gm_input,
                    };
                    match residual {
                        Some(predicate) => LogicalPlan::Filter {
                            predicate,
                            input: Box::new(gm),
                        },
                        None => gm,
                    }
                }
                other => LogicalPlan::Filter {
                    predicate,
                    input: Box::new(other),
                },
            }
        }
        LogicalPlan::GraphMatch { mut program, input } => {
            let input = input.map(|input| Box::new(rewrite_plan(*input, options, events)));
            if let Some(predicate) = program.predicate.take() {
                program.predicate = push_from_predicate(predicate, &mut program, options, events);
            }
            LogicalPlan::GraphMatch { program, input }
        }
        LogicalPlan::Project { items, input } => LogicalPlan::Project {
            items,
            input: Box::new(rewrite_plan(*input, options, events)),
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
            input: Box::new(rewrite_plan(*input, options, events)),
        },
        LogicalPlan::Sort { items, input } => LogicalPlan::Sort {
            items,
            input: Box::new(rewrite_plan(*input, options, events)),
        },
        LogicalPlan::Distinct { input } => LogicalPlan::Distinct {
            input: Box::new(rewrite_plan(*input, options, events)),
        },
        LogicalPlan::Limit {
            offset,
            limit,
            input,
        } => LogicalPlan::Limit {
            offset,
            limit,
            input: Box::new(rewrite_plan(*input, options, events)),
        },
        LogicalPlan::UnwindRows {
            expression,
            variable,
            input,
        } => LogicalPlan::UnwindRows {
            expression,
            variable,
            input: Box::new(rewrite_plan(*input, options, events)),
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
            input: Box::new(rewrite_plan(*input, options, events)),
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
            input: Box::new(rewrite_plan(*input, options, events)),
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
            input: Box::new(rewrite_plan(*input, options, events)),
        },
        LogicalPlan::UnionAll { left, right } => LogicalPlan::UnionAll {
            left: Box::new(rewrite_plan(*left, options, events)),
            right: Box::new(rewrite_plan(*right, options, events)),
        },
        LogicalPlan::NodeCartesianProduct { left, right } => LogicalPlan::NodeCartesianProduct {
            left: Box::new(rewrite_plan(*left, options, events)),
            right: Box::new(rewrite_plan(*right, options, events)),
        },
        other => other,
    }
}

fn flatten_and(predicate: Predicate, out: &mut Vec<Predicate>) {
    match predicate {
        Predicate::And(children) => {
            for child in children {
                flatten_and(child, out);
            }
        }
        other => out.push(other),
    }
}

fn combine_and(mut conjuncts: Vec<Predicate>) -> Option<Predicate> {
    match conjuncts.len() {
        0 => None,
        1 => conjuncts.pop(),
        _ => Some(Predicate::And(conjuncts)),
    }
}

fn push_from_predicate(
    predicate: Predicate,
    program: &mut GraphMatchProgram,
    options: OptimizerQualificationOptions,
    events: &mut Vec<RuleEvent>,
) -> Option<Predicate> {
    let mut conjuncts = Vec::new();
    flatten_and(predicate, &mut conjuncts);
    let mut kept = Vec::new();
    let rule = OptionalOptimizerRule::PushPathQuantifierIntoExpand;

    for conjunct in conjuncts {
        let Some(candidate) = match_all_relationships_quantifier(&conjunct) else {
            kept.push(conjunct);
            continue;
        };
        let Some(step_index) = find_target_expand(program, candidate.path_var) else {
            kept.push(conjunct);
            continue;
        };
        let disallowed = disallowed_variables(program, step_index, candidate.path_var);
        let mut locals = BTreeSet::from([candidate.local_var.to_string()]);
        if !is_boolean_or_null(candidate.predicate)
            || !is_pure_hop_expression(candidate.predicate, &disallowed, &mut locals)
        {
            kept.push(conjunct);
            continue;
        }
        let detail = format!(
            "push all({} IN relationships({}) WHERE ...) into bounded Expand step {step_index}",
            candidate.local_var, candidate.path_var
        );
        if !options.rule_enabled(rule) {
            events.push(RuleEvent::skipped(
                rule.as_str(),
                format!("disabled by statement qualification: {detail}"),
            ));
            kept.push(conjunct);
            continue;
        }
        let edge_var = choose_edge_variable(program, step_index, candidate.local_var);
        let mut rewritten = candidate.predicate.clone();
        rewrite_local_to_edge(&mut rewritten, candidate.local_var, &edge_var);
        let pushed = Predicate::ExpressionEq {
            expression: rewritten,
            value: ProjectionExpression::Literal(Value::Bool(true)),
        };
        if let Some(GraphMatchStep::Expand {
            relationship,
            hop_predicate,
            ..
        }) = program.steps.get_mut(step_index)
        {
            if relationship.is_none() {
                *relationship = Some(edge_var);
            }
            *hop_predicate = Some(Box::new(match hop_predicate.take() {
                Some(existing) => Predicate::And(vec![*existing, pushed]),
                None => pushed,
            }));
        }
        program.predicate_steps.clear();
        program.edge_predicates.clear();
        events.push(RuleEvent::applied(rule.as_str(), detail));
    }
    combine_and(kept)
}

struct QuantifierCandidate<'a> {
    path_var: &'a str,
    local_var: &'a str,
    predicate: &'a ProjectionExpression,
}

fn match_all_relationships_quantifier(predicate: &Predicate) -> Option<QuantifierCandidate<'_>> {
    let Predicate::ExpressionEq { expression, value } = predicate else {
        return None;
    };
    let quantifier = match (expression, value) {
        (
            ProjectionExpression::ListQuantifier(q),
            ProjectionExpression::Literal(Value::Bool(true)),
        )
        | (
            ProjectionExpression::Literal(Value::Bool(true)),
            ProjectionExpression::ListQuantifier(q),
        ) => q,
        _ => return None,
    };
    let ListQuantifierProjection {
        quantifier: ListQuantifier::All,
        variable,
        list:
            ProjectionExpression::Path {
                function: PathFunction::Relationships,
                column,
            },
        predicate,
    } = quantifier.as_ref()
    else {
        return None;
    };
    Some(QuantifierCandidate {
        path_var: column.as_str(),
        local_var: variable.as_str(),
        predicate,
    })
}

fn find_target_expand(program: &GraphMatchProgram, path_var: &str) -> Option<usize> {
    let mut found = None;
    for (index, step) in program.steps.iter().enumerate() {
        if let GraphMatchStep::Expand {
            path_variable: Some(p),
            min_hops,
            max_hops,
            rel_type,
            ..
        } = step
            && p == path_var
            && (*min_hops != 1 || *max_hops != 1)
            && !rel_type.is_empty()
            && *max_hops != usize::MAX
            && *max_hops <= MAX_SHORTEST_PATH_HOPS
        {
            if found.is_some() {
                return None;
            }
            found = Some(index);
        }
    }
    found
}

fn disallowed_variables<'a>(
    program: &'a GraphMatchProgram,
    step_index: usize,
    path_var: &'a str,
) -> BTreeSet<&'a str> {
    let mut disallowed = BTreeSet::from([path_var]);
    let introduced: BTreeSet<&str> = program.introduced.iter().map(String::as_str).collect();
    if let Some(GraphMatchStep::Expand {
        relationship,
        target,
        ..
    }) = program.steps.get(step_index)
    {
        if introduced.contains(target.variable.as_str()) {
            disallowed.insert(target.variable.as_str());
        }
        if let Some(rel) = relationship
            && introduced.contains(rel.as_str())
        {
            disallowed.insert(rel.as_str());
        }
    }
    for step in program.steps.iter().skip(step_index + 1) {
        match step {
            GraphMatchStep::Node(node) if introduced.contains(node.variable.as_str()) => {
                disallowed.insert(node.variable.as_str());
            }
            GraphMatchStep::Expand {
                relationship,
                target,
                path_variable,
                ..
            } => {
                if introduced.contains(target.variable.as_str()) {
                    disallowed.insert(target.variable.as_str());
                }
                if let Some(rel) = relationship
                    && introduced.contains(rel.as_str())
                {
                    disallowed.insert(rel.as_str());
                }
                if let Some(p) = path_variable
                    && introduced.contains(p.as_str())
                {
                    disallowed.insert(p.as_str());
                }
            }
            GraphMatchStep::ShortestPath(sp) => {
                disallowed.insert(sp.path.as_str());
            }
            _ => {}
        }
    }
    disallowed
}

fn is_boolean_or_null(expression: &ProjectionExpression) -> bool {
    match expression {
        ProjectionExpression::Binary { op, .. } => matches!(
            op,
            ScalarBinaryOp::Eq
                | ScalarBinaryOp::NotEq
                | ScalarBinaryOp::Lt
                | ScalarBinaryOp::Lte
                | ScalarBinaryOp::Gt
                | ScalarBinaryOp::Gte
                | ScalarBinaryOp::Contains
                | ScalarBinaryOp::StartsWith
                | ScalarBinaryOp::EndsWith
                | ScalarBinaryOp::ListContains
                | ScalarBinaryOp::In
                | ScalarBinaryOp::And
                | ScalarBinaryOp::Or
        ),
        ProjectionExpression::Not(_)
        | ProjectionExpression::IsNull { .. }
        | ProjectionExpression::ListQuantifier(_)
        | ProjectionExpression::Literal(Value::Bool(_) | Value::Null) => true,
        _ => false,
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn is_pure_hop_expression(
    expression: &ProjectionExpression,
    disallowed: &BTreeSet<&str>,
    locals: &mut BTreeSet<String>,
) -> bool {
    match expression {
        ProjectionExpression::Pattern(_) => false,
        ProjectionExpression::RelationshipValueEndpoint {
            visibility: Some(_),
            ..
        } => false,
        ProjectionExpression::Path { column, .. } => !disallowed.contains(column.as_str()),
        ProjectionExpression::Column(col)
        | ProjectionExpression::ColumnProperty { column: col, .. }
        | ProjectionExpression::ColumnDefaultIfNullOrEq { column: col, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { column: col, .. } => {
            !disallowed.contains(col.as_str())
        }
        ProjectionExpression::CaseColumnSearchRank(rank) => {
            !disallowed.contains(rank.column.as_str())
        }
        ProjectionExpression::Variable { variable }
        | ProjectionExpression::Property { variable, .. }
        | ProjectionExpression::Id { variable }
        | ProjectionExpression::Label { variable, .. }
        | ProjectionExpression::DatePart { variable, .. }
        | ProjectionExpression::RelationshipType { variable }
        | ProjectionExpression::RelationshipEndpoint { variable, .. }
        | ProjectionExpression::DefaultIfNullOrEq { variable, .. }
        | ProjectionExpression::DefaultIfNull { variable, .. }
        | ProjectionExpression::CasePropertyNotNullOrEq { variable, .. }
        | ProjectionExpression::CasePropertyEqualsRank { variable, .. }
        | ProjectionExpression::CaseLowerPropertyDefault { variable, .. }
        | ProjectionExpression::CaseCoalesceDifferenceFloorZero { variable, .. } => {
            !disallowed.contains(variable.as_str())
        }
        ProjectionExpression::CaseEntitySearchRank(rank) => {
            !disallowed.contains(rank.variable.as_str())
        }
        ProjectionExpression::LocalVariable { name, .. } => locals.contains(name.as_str()),
        ProjectionExpression::ListQuantifier(q) => {
            if !is_pure_hop_expression(&q.list, disallowed, locals) {
                return false;
            }
            let inserted = locals.insert(q.variable.clone());
            let ok = is_pure_hop_expression(&q.predicate, disallowed, locals);
            if inserted {
                locals.remove(q.variable.as_str());
            }
            ok
        }
        ProjectionExpression::ListComprehension(c) => {
            if !is_pure_hop_expression(&c.list, disallowed, locals) {
                return false;
            }
            let inserted = locals.insert(c.variable.clone());
            let ok = c
                .predicate
                .iter()
                .chain(c.projection.iter())
                .all(|child| is_pure_hop_expression(child, disallowed, locals));
            if inserted {
                locals.remove(c.variable.as_str());
            }
            ok
        }
        ProjectionExpression::Reduce(r) => {
            if !is_pure_hop_expression(&r.initial, disallowed, locals)
                || !is_pure_hop_expression(&r.list, disallowed, locals)
            {
                return false;
            }
            let ins_acc = locals.insert(r.accumulator.clone());
            let ins_var = locals.insert(r.variable.clone());
            let ok = is_pure_hop_expression(&r.expression, disallowed, locals);
            if ins_var {
                locals.remove(r.variable.as_str());
            }
            if ins_acc {
                locals.remove(r.accumulator.as_str());
            }
            ok
        }
        _ => expression.all_children(|child| is_pure_hop_expression(child, disallowed, locals)),
    }
}

fn choose_edge_variable(program: &GraphMatchProgram, step_index: usize, local_var: &str) -> String {
    if let Some(GraphMatchStep::Expand {
        relationship: Some(existing),
        ..
    }) = program.steps.get(step_index)
    {
        return existing.clone();
    }
    let mut used = BTreeSet::new();
    for import in &program.imports {
        used.insert(import.variable.as_str());
    }
    for name in &program.introduced {
        used.insert(name.as_str());
    }
    for step in &program.steps {
        match step {
            GraphMatchStep::Node(node) => {
                used.insert(node.variable.as_str());
            }
            GraphMatchStep::Expand {
                source,
                relationship,
                target,
                path_variable,
                ..
            } => {
                used.insert(source.as_str());
                used.insert(target.variable.as_str());
                if let Some(rel) = relationship {
                    used.insert(rel.as_str());
                }
                if let Some(p) = path_variable {
                    used.insert(p.as_str());
                }
            }
            GraphMatchStep::ShortestPath(sp) => {
                used.insert(sp.path.as_str());
            }
        }
    }
    if !used.contains(local_var) {
        local_var.to_string()
    } else {
        let mut candidate = format!("\0hop_{local_var}");
        let mut suffix = 0usize;
        while used.contains(candidate.as_str()) {
            candidate = format!("\0hop_{local_var}_{suffix}");
            suffix += 1;
        }
        candidate
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn rewrite_local_to_edge(expression: &mut ProjectionExpression, local_var: &str, edge_var: &str) {
    match expression {
        ProjectionExpression::LocalVariable { name, property } if name == local_var => {
            *expression = match property.take() {
                Some(property) => ProjectionExpression::Property {
                    variable: edge_var.to_string(),
                    property,
                },
                None => ProjectionExpression::Variable {
                    variable: edge_var.to_string(),
                },
            };
            return;
        }
        ProjectionExpression::RelationshipValueEndpoint {
            endpoint,
            relationship,
            visibility: None,
        } if matches!(
            relationship.as_ref(),
            ProjectionExpression::LocalVariable {
                name,
                property: None
            } if name == local_var
        ) =>
        {
            *expression = ProjectionExpression::RelationshipEndpoint {
                endpoint: *endpoint,
                variable: edge_var.to_string(),
                endpoints: None,
            };
            return;
        }
        _ => {}
    }
    let _ = expression.try_for_each_child_mut(|child| {
        rewrite_local_to_edge(child, local_var, edge_var);
        Ok::<(), std::convert::Infallible>(())
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RuleOutcome;
    use hawdb_core::RelationshipDirection;
    use hawdb_plan_cypher::{GraphMatchNode, PhysicalPlan, Projection};
    use std::collections::BTreeMap;

    fn make_bounded_path_plan(
        quantifier: ListQuantifier,
        list_function: PathFunction,
        pred_expr: ProjectionExpression,
    ) -> LogicalPlan {
        let q = ProjectionExpression::ListQuantifier(Box::new(ListQuantifierProjection {
            quantifier,
            variable: "r".into(),
            list: ProjectionExpression::Path {
                function: list_function,
                column: "p".into(),
            },
            predicate: pred_expr,
        }));
        LogicalPlan::GraphMatch {
            program: GraphMatchProgram {
                imports: Vec::new(),
                introduced: vec!["p".into(), "a".into(), "b".into()],
                projected_nodes: BTreeMap::new(),
                projected_relationships: BTreeMap::new(),
                steps: vec![
                    GraphMatchStep::Node(GraphMatchNode {
                        variable: "a".into(),
                        label: "Entity".into(),
                        properties: BTreeMap::new(),
                    }),
                    GraphMatchStep::Expand {
                        source: "a".into(),
                        relationship: None,
                        rel_type: "RELATES_TO".into(),
                        rel_types: Vec::new(),
                        properties: BTreeMap::new(),
                        direction: RelationshipDirection::Outgoing,
                        min_hops: 1,
                        max_hops: 3,
                        target: GraphMatchNode {
                            variable: "b".into(),
                            label: "Entity".into(),
                            properties: BTreeMap::new(),
                        },
                        hop_predicate: None,
                        materialize_relationships: false,
                        path_variable: Some("p".into()),
                    },
                ],
                predicate: Some(Predicate::ExpressionEq {
                    expression: q,
                    value: ProjectionExpression::Literal(Value::Bool(true)),
                }),
                predicate_steps: Vec::new(),
                edge_predicates: Vec::new(),
                optional: false,
                hash_join: None,
                id_set_conjuncts: Vec::new(),
                seeded_union: Vec::new(),
            },
            input: None,
        }
    }

    fn edge_prop_gt_zero() -> ProjectionExpression {
        ProjectionExpression::Binary {
            op: ScalarBinaryOp::Gt,
            left: Box::new(ProjectionExpression::LocalVariable {
                name: "r".into(),
                property: Some("w".into()),
            }),
            right: Box::new(ProjectionExpression::Literal(Value::Int(0))),
        }
    }

    fn project_with_match_reads(
        plan: LogicalPlan,
        return_exprs: Vec<ProjectionExpression>,
    ) -> PhysicalPlan {
        let LogicalPlan::GraphMatch { program, .. } = plan else {
            panic!("expected GraphMatch");
        };
        let physical = PhysicalPlan::ProjectExec {
            items: return_exprs
                .into_iter()
                .enumerate()
                .map(|(i, expression)| Projection {
                    expression,
                    name: format!("c{i}"),
                })
                .collect(),
            input: Box::new(PhysicalPlan::GraphMatchExec {
                program,
                input: None,
            }),
        };
        super::super::match_reads::project_graph_match_reads(physical, &mut Vec::new())
    }

    #[test]
    fn pushes_all_relationships_and_demotes_dead_path_while_keeping_live_path() {
        let plan = make_bounded_path_plan(
            ListQuantifier::All,
            PathFunction::Relationships,
            edge_prop_gt_zero(),
        );
        let mut events = Vec::new();
        let rewritten = rewrite(
            plan.clone(),
            OptimizerQualificationOptions::default(),
            &mut events,
        );
        assert!(events.iter().any(|e| e.rule()
            == OptionalOptimizerRule::PushPathQuantifierIntoExpand.as_str()
            && e.outcome() == RuleOutcome::Applied));

        // Dead `p` (`RETURN b.id`): path_variable demoted to None, hop_predicate pushed.
        let dead = project_with_match_reads(
            rewritten.clone(),
            vec![ProjectionExpression::Property {
                variable: "b".into(),
                property: "id".into(),
            }],
        );
        let PhysicalPlan::ProjectExec { input, .. } = dead else {
            panic!("expected ProjectExec");
        };
        let PhysicalPlan::GraphMatchExec { program, .. } = *input else {
            panic!("expected GraphMatchExec");
        };
        let GraphMatchStep::Expand {
            hop_predicate,
            path_variable,
            ..
        } = &program.steps[1]
        else {
            panic!("expected Expand");
        };
        assert!(hop_predicate.is_some());
        assert_eq!(*path_variable, None);
        assert!(program.predicate.is_none());

        // Live `p` (`RETURN b.id, length(p)`): hop_predicate still pushed AND path_variable kept.
        let live = project_with_match_reads(
            rewritten,
            vec![
                ProjectionExpression::Property {
                    variable: "b".into(),
                    property: "id".into(),
                },
                ProjectionExpression::Path {
                    function: PathFunction::Length,
                    column: "p".into(),
                },
            ],
        );
        let PhysicalPlan::ProjectExec { input, .. } = live else {
            panic!("expected ProjectExec");
        };
        let PhysicalPlan::GraphMatchExec { program, .. } = *input else {
            panic!("expected GraphMatchExec");
        };
        let GraphMatchStep::Expand {
            hop_predicate,
            path_variable,
            ..
        } = &program.steps[1]
        else {
            panic!("expected Expand");
        };
        assert!(hop_predicate.is_some());
        assert_eq!(path_variable.as_deref(), Some("p"));
    }

    #[test]
    fn respects_disabled_rule_and_skips_ineligible_quantifiers_and_references() {
        let eligible = make_bounded_path_plan(
            ListQuantifier::All,
            PathFunction::Relationships,
            edge_prop_gt_zero(),
        );
        let disabled = OptimizerQualificationOptions::default()
            .without_rule(OptionalOptimizerRule::PushPathQuantifierIntoExpand);
        let mut events = Vec::new();
        let skipped = rewrite(eligible, disabled, &mut events);
        assert!(events.iter().any(|e| e.rule()
            == OptionalOptimizerRule::PushPathQuantifierIntoExpand.as_str()
            && e.outcome() == RuleOutcome::Skipped));
        let LogicalPlan::GraphMatch { program, .. } = skipped else {
            panic!("expected GraphMatch");
        };
        let GraphMatchStep::Expand { hop_predicate, .. } = &program.steps[1] else {
            panic!("expected Expand");
        };
        assert!(hop_predicate.is_none());
        assert!(program.predicate.is_some());

        // Disallow referencing step_index's own relationship-list binding (`rs`).
        let mut own_rel_plan = make_bounded_path_plan(
            ListQuantifier::All,
            PathFunction::Relationships,
            ProjectionExpression::Binary {
                op: ScalarBinaryOp::Gt,
                left: Box::new(ProjectionExpression::LocalVariable {
                    name: "r".into(),
                    property: Some("w".into()),
                }),
                right: Box::new(ProjectionExpression::ListFunction {
                    function: hawdb_core::ListFunction::Size,
                    arguments: vec![ProjectionExpression::Column("rs".into())],
                }),
            },
        );
        if let LogicalPlan::GraphMatch { program, .. } = &mut own_rel_plan {
            program.introduced.push("rs".into());
            if let Some(GraphMatchStep::Expand { relationship, .. }) = program.steps.get_mut(1) {
                *relationship = Some("rs".into());
            }
        }
        let mut own_rel_events = Vec::new();
        let own_rel_out = rewrite(
            own_rel_plan,
            OptimizerQualificationOptions::default(),
            &mut own_rel_events,
        );
        assert!(
            own_rel_events.is_empty(),
            "unexpected events for own rel list: {own_rel_events:?}"
        );
        let LogicalPlan::GraphMatch { program, .. } = own_rel_out else {
            panic!("expected GraphMatch");
        };
        let GraphMatchStep::Expand { hop_predicate, .. } = &program.steps[1] else {
            panic!("expected Expand");
        };
        assert!(hop_predicate.is_none());
        assert!(program.predicate.is_some());

        // Ineligible shapes: any/none/single, nodes(p), length(p), and target node `b.id`.
        let ineligible = [
            make_bounded_path_plan(
                ListQuantifier::Any,
                PathFunction::Relationships,
                edge_prop_gt_zero(),
            ),
            make_bounded_path_plan(
                ListQuantifier::None,
                PathFunction::Relationships,
                edge_prop_gt_zero(),
            ),
            make_bounded_path_plan(
                ListQuantifier::Single,
                PathFunction::Relationships,
                edge_prop_gt_zero(),
            ),
            make_bounded_path_plan(
                ListQuantifier::All,
                PathFunction::Nodes,
                edge_prop_gt_zero(),
            ),
            make_bounded_path_plan(
                ListQuantifier::All,
                PathFunction::Length,
                edge_prop_gt_zero(),
            ),
            make_bounded_path_plan(
                ListQuantifier::All,
                PathFunction::Relationships,
                ProjectionExpression::Binary {
                    op: ScalarBinaryOp::Eq,
                    left: Box::new(ProjectionExpression::LocalVariable {
                        name: "r".into(),
                        property: Some("owner".into()),
                    }),
                    right: Box::new(ProjectionExpression::Property {
                        variable: "b".into(),
                        property: "id".into(),
                    }),
                },
            ),
        ];
        for plan in ineligible {
            let mut events = Vec::new();
            let out = rewrite(plan, OptimizerQualificationOptions::default(), &mut events);
            assert!(events.is_empty(), "unexpected events: {events:?}");
            let LogicalPlan::GraphMatch { program, .. } = out else {
                panic!("expected GraphMatch");
            };
            let GraphMatchStep::Expand { hop_predicate, .. } = &program.steps[1] else {
                panic!("expected Expand");
            };
            assert!(hop_predicate.is_none());
            assert!(program.predicate.is_some());
        }
    }
}
