// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Preserve conventional read operators when a generic MATCH has the same semantics.

use super::*;

mod aggregate_projection;
mod order;

// Transient return value consumed immediately by `normalize`; keeping `Lowered`
// unboxed avoids an extra heap allocation when rewriting a `GraphMatch`.
#[allow(clippy::large_enum_variant)]
enum NormalizeResult {
    Lowered(LogicalPlan),
    Unchanged(Box<LogicalPlan>),
}

/// Normalizes a boxed child plan in place so the existing heap allocation is
/// reused instead of unboxed and re-allocated at every recursion level.
fn normalize_boxed(mut input: Box<LogicalPlan>) -> Box<LogicalPlan> {
    let placeholder = LogicalPlan::NodeScan {
        variable: String::new(),
        label: String::new(),
    };
    let inner = std::mem::replace(&mut *input, placeholder);
    *input = normalize(inner);
    input
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
pub(super) fn normalize(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::VectorIndexSearch(scan) => {
            LogicalPlan::VectorIndexSearch(Box::new((*scan).map_input(normalize)))
        }
        LogicalPlan::GraphMatch {
            mut program,
            input: None,
        } => {
            if independent_nodes(&program, None) && program.steps.len() > 1 {
                node_product(program, None)
            } else if let Some(plan) = initial_match(&mut program) {
                plan
            } else {
                LogicalPlan::GraphMatch {
                    program,
                    input: None,
                }
            }
        }
        LogicalPlan::GraphMatch {
            mut program,
            input: Some(input),
        } => {
            let input = normalize_boxed(input);
            let input = match chained_match(&mut program, input) {
                NormalizeResult::Lowered(plan) => return plan,
                NormalizeResult::Unchanged(input) => input,
            };
            let input = match chained_optional_match(&mut program, input) {
                NormalizeResult::Lowered(plan) => return plan,
                NormalizeResult::Unchanged(input) => input,
            };
            let input = match column_node_lookup(&mut program, input) {
                NormalizeResult::Lowered(plan) => return plan,
                NormalizeResult::Unchanged(input) => input,
            };
            if independent_nodes(&program, Some(&input)) {
                node_product(program, Some(input))
            } else {
                LogicalPlan::GraphMatch {
                    program,
                    input: Some(input),
                }
            }
        }
        LogicalPlan::Project { items, input } => project_boxed(items, normalize_boxed(input)),
        LogicalPlan::UnwindRows {
            expression,
            variable,
            input,
        } => LogicalPlan::UnwindRows {
            expression,
            variable,
            input: normalize_boxed(input),
        },
        LogicalPlan::Filter { predicate, input } => LogicalPlan::Filter {
            predicate,
            input: normalize_boxed(input),
        },
        LogicalPlan::Sort { items, input } => aggregate_projection::sort(items, normalize(*input)),
        LogicalPlan::Aggregate {
            group_keys,
            items,
            graph_keys,
            input,
        } => {
            let mut input = normalize_boxed(input);
            if group_keys.is_empty() {
                lower_optional_count_match(&items, &mut input);
            }
            LogicalPlan::Aggregate {
                group_keys,
                items,
                graph_keys,
                input,
            }
        }
        LogicalPlan::Distinct { input } => LogicalPlan::Distinct {
            input: normalize_boxed(input),
        },
        LogicalPlan::Limit {
            offset,
            limit,
            input,
        } => LogicalPlan::Limit {
            offset,
            limit,
            input: normalize_boxed(input),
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
            input: normalize_boxed(input),
        },
        plan => plan,
    }
}

/// A predicate-free optional one-hop MATCH over an existing source binding has
/// the same null-extending behavior as one optional Expand.
fn chained_optional_match(
    program: &mut GraphMatchProgram,
    input: Box<LogicalPlan>,
) -> NormalizeResult {
    if !program.optional
        || !program.imports.is_empty()
        || program.predicate.is_some()
        || !introduced_bindings_are_disjoint(program, &input)
    {
        return NormalizeResult::Unchanged(input);
    }
    let [GraphMatchStep::Node(source), GraphMatchStep::Expand {
        source: expand_source,
        relationship,
        rel_type: _,
        rel_types,
        properties,
        direction: _,
        min_hops,
        max_hops,
        target,
        hop_predicate,
        materialize_relationships,
        path_variable,
    }] = program.steps.as_slice()
    else {
        return NormalizeResult::Unchanged(input);
    };
    // Expand reads one relationship type and has no per-hop predicate,
    // materialized relationship list, or path binding; those stay a GraphMatch.
    if !rel_types.is_empty()
        || hop_predicate.is_some()
        || *materialize_relationships
        || path_variable.is_some()
        || ((*min_hops != 1 || *max_hops != 1)
            && (relationship.is_some() || !properties.is_empty()))
    {
        return NormalizeResult::Unchanged(input);
    }
    // Expand cannot encode target-node properties. A filter above an optional
    // Expand would remove the required NULL row when all endpoints are rejected.
    if expand_source != &source.variable
        || !source.properties.is_empty()
        || !target.properties.is_empty()
    {
        return NormalizeResult::Unchanged(input);
    }
    if !introduces_expand_bindings(program, &target.variable, relationship.as_deref()) {
        return NormalizeResult::Unchanged(input);
    }
    let mut steps = std::mem::take(&mut program.steps).into_iter();
    let (
        Some(GraphMatchStep::Node(source)),
        Some(GraphMatchStep::Expand {
            relationship,
            rel_type,
            properties,
            direction,
            target,
            min_hops,
            max_hops,
            ..
        }),
    ) = (steps.next(), steps.next())
    else {
        unreachable!("validated two-step optional match")
    };
    NormalizeResult::Lowered(LogicalPlan::Expand {
        source_variable: source.variable,
        source_label: source.label,
        rel_variable: relationship,
        rel_type,
        rel_properties: properties,
        direction,
        target_variable: target.variable,
        target_label: target.label,
        min_hops,
        max_hops,
        optional: true,
        input,
    })
}

fn introduces_expand_bindings(
    program: &GraphMatchProgram,
    target: &str,
    relationship: Option<&str>,
) -> bool {
    match (relationship, program.introduced.as_slice()) {
        (None, [only]) => only == target,
        (Some(rel), [only]) => rel == target && only == target,
        (Some(rel), [first, second]) => {
            rel != target
                && ((first == target && second == rel) || (first == rel && second == target))
        }
        _ => false,
    }
}

/// A single-node MATCH constrained by an existing scalar can use the bounded
/// column lookup operator instead of scanning every node and filtering it.
///
/// A mandatory MATCH may carry further conjuncts: one `node.property = column`
/// conjunct becomes the lookup key and the others its node predicate, so
/// each upstream row no longer scans the label (#1544). The other conjuncts
/// must be infallible and must not include another equality on the node, which
/// an index could serve. An optional MATCH still requires a lone key.
fn column_node_lookup(program: &mut GraphMatchProgram, input: Box<LogicalPlan>) -> NormalizeResult {
    if !program.imports.is_empty() || !introduced_bindings_are_disjoint(program, &input) {
        return NormalizeResult::Unchanged(input);
    }
    let [GraphMatchStep::Node(node)] = program.steps.as_slice() else {
        return NormalizeResult::Unchanged(input);
    };
    if program.introduced.as_slice() != [node.variable.as_str()] || !node.properties.is_empty() {
        return NormalizeResult::Unchanged(input);
    }
    let Some(predicate) = program.predicate.as_ref() else {
        return NormalizeResult::Unchanged(input);
    };
    let mut conjuncts = Vec::new();
    flatten_conjuncts(predicate, &mut conjuncts);
    if program.optional && conjuncts.len() != 1 {
        return NormalizeResult::Unchanged(input);
    }
    let Some(key) = conjuncts
        .iter()
        .position(|conjunct| lookup_key(conjunct, &node.variable).is_some())
    else {
        return NormalizeResult::Unchanged(input);
    };
    // Planning has no index catalog. Another equality on the node may be the
    // indexed one the per-row path would seek, so keep that path (#1545).
    if conjuncts
        .iter()
        .enumerate()
        .any(|(index, conjunct)| index != key && node_equality(conjunct, &node.variable))
    {
        return NormalizeResult::Unchanged(input);
    }
    let Some((property, column)) = lookup_key(conjuncts[key], &node.variable) else {
        return NormalizeResult::Unchanged(input);
    };
    // The scan evaluates every conjunct on every candidate node, so a
    // conjunct that can fail surfaces its error even when the key matches no
    // node. Defer only conjuncts that cannot fail, keeping that contract.
    if !conjuncts
        .iter()
        .enumerate()
        .all(|(index, conjunct)| index == key || infallible_predicate(conjunct, &node.variable))
    {
        return NormalizeResult::Unchanged(input);
    }
    let property = property.to_owned();
    let column = column.to_owned();
    let optional = program.optional;
    let Some(GraphMatchStep::Node(node)) = std::mem::take(&mut program.steps).into_iter().next()
    else {
        unreachable!("validated single-node lookup")
    };
    let predicate = program
        .predicate
        .take()
        .expect("validated lookup predicate");
    let mut residual = take_residual_conjuncts(predicate, key);
    // The remaining conjuncts become the lookup's node predicate, which it
    // evaluates on each matched node before counting the row, so a row limit
    // still stops the lookup. Visibility policies extend the same predicate.
    let node_predicate = match residual.len() {
        0 => None,
        1 => residual.pop(),
        _ => Some(Predicate::And(residual)),
    };
    NormalizeResult::Lowered(LogicalPlan::NodeColumnLookup {
        variable: node.variable,
        label: node.label,
        property,
        column,
        optional,
        node_visibility_predicate: node_predicate,
        input,
    })
}

fn take_residual_conjuncts(predicate: Predicate, key_index: usize) -> Vec<Predicate> {
    fn collect(
        predicate: Predicate,
        key_index: usize,
        index: &mut usize,
        out: &mut Vec<Predicate>,
    ) {
        match predicate {
            Predicate::And(predicates) => {
                for child in predicates {
                    collect(child, key_index, index, out);
                }
            }
            predicate => {
                let current = *index;
                *index += 1;
                if current != key_index {
                    out.push(predicate);
                }
            }
        }
    }
    let mut index = 0usize;
    let mut residual = Vec::new();
    collect(predicate, key_index, &mut index, &mut residual);
    residual
}

fn flatten_conjuncts<'a>(predicate: &'a Predicate, conjuncts: &mut Vec<&'a Predicate>) {
    match predicate {
        Predicate::And(predicates) => {
            for predicate in predicates {
                flatten_conjuncts(predicate, conjuncts);
            }
        }
        predicate => conjuncts.push(predicate),
    }
}

/// Predicates whose evaluation cannot raise an error on any binding; anything
/// else keeps the per-row scan. Deliberately conservative: comparisons,
/// string operators and function calls are excluded.
/// Only properties of the matched node itself are admitted, so no conjunct
/// depends on another binding being declared.
fn infallible_predicate(predicate: &Predicate, node: &str) -> bool {
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => predicates
            .iter()
            .all(|predicate| infallible_predicate(predicate, node)),
        Predicate::Not(predicate) => infallible_predicate(predicate, node),
        Predicate::ConstantBool(_) => true,
        Predicate::PropertyEq { variable, .. }
        | Predicate::PropertyNotEq { variable, .. }
        | Predicate::PropertyIn { variable, .. }
        | Predicate::PropertyIsNull { variable, .. }
        | Predicate::PropertyIsNotNull { variable, .. }
        // The pattern is validated at planning; non-strings do not match.
        | Predicate::PropertyRegexMatch { variable, .. } => variable == node,
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value } => {
            infallible_expression(expression, node) && infallible_expression(value, node)
        }
        _ => false,
    }
}

fn infallible_expression(expression: &ProjectionExpression, node: &str) -> bool {
    match expression {
        ProjectionExpression::Column(_) | ProjectionExpression::Literal(_) => true,
        ProjectionExpression::Property { variable, .. }
        | ProjectionExpression::DefaultIfNullOrEq { variable, .. }
        | ProjectionExpression::DefaultIfNull { variable, .. } => variable == node,
        ProjectionExpression::Coalesce(expressions) => expressions
            .iter()
            .all(|expression| infallible_expression(expression, node)),
        _ => false,
    }
}

/// An equality or membership test on a plain property of `node`, in either
/// orientation: the per-row path can seek such a conjunct through an index.
fn node_equality(predicate: &Predicate, node: &str) -> bool {
    let property = |expression: &ProjectionExpression| matches!(expression, ProjectionExpression::Property { variable, .. } if variable == node);
    match predicate {
        Predicate::PropertyEq { variable, .. } | Predicate::PropertyIn { variable, .. } => {
            variable == node
        }
        Predicate::ExpressionEq { expression, value } => property(expression) || property(value),
        Predicate::ExpressionIn { expression, .. } => property(expression),
        _ => false,
    }
}

/// `variable.property = column`, the only shape the lookup operator binds.
fn lookup_key<'a>(predicate: &'a Predicate, variable: &str) -> Option<(&'a str, &'a str)> {
    let Predicate::ExpressionEq { expression, value } = predicate else {
        return None;
    };
    let ProjectionExpression::Property {
        variable: bound,
        property,
    } = expression
    else {
        return None;
    };
    let ProjectionExpression::Column(column) = value else {
        return None;
    };
    (bound == variable).then_some((property.as_str(), column.as_str()))
}

fn independent_nodes(program: &GraphMatchProgram, input: Option<&LogicalPlan>) -> bool {
    if program.optional
        || !program.imports.is_empty()
        || program.steps.is_empty()
        || program.steps.len() != program.introduced.len()
    {
        return false;
    }
    for (index, step) in program.steps.iter().enumerate() {
        let GraphMatchStep::Node(node) = step else {
            return false;
        };
        let name = node.variable.as_str();
        if program.steps[..index].iter().any(
            |prev| matches!(prev, GraphMatchStep::Node(prev_node) if prev_node.variable == name),
        ) || !program.introduced.iter().any(|entry| entry == name)
        {
            return false;
        }
    }
    // Projection may retain stale native bindings after dropping their logical scope.
    // Only combine with inputs whose actual native bindings are fully known here.
    input.is_none_or(|input| disjoint_node_input(input, program.introduced.as_slice()))
}

// Project retains native nodes and relationships after their logical variables
// leave scope. Native operators cannot clear logically introduced bindings;
// keep GraphMatch's explicit scope transition unless absence is proven here.
fn introduced_bindings_are_disjoint(program: &GraphMatchProgram, input: &LogicalPlan) -> bool {
    disjoint_native_bindings(input, program.introduced.as_slice(), 0)
}

fn disjoint_native_bindings(input: &LogicalPlan, variables: &[String], depth: usize) -> bool {
    if depth >= 256 {
        return false;
    }
    let contains = |name: &str| variables.iter().any(|v| v == name);
    let next = depth + 1;
    match input {
        LogicalPlan::NodeScan { variable, .. } => !contains(variable.as_str()),
        LogicalPlan::VectorSeed { .. }
        | LogicalPlan::TextSeed { .. }
        | LogicalPlan::Unwind { .. } => true,
        LogicalPlan::GraphSeed { variable, .. } => !contains(variable.as_str()),
        LogicalPlan::VectorIndexSearch(scan) => !contains(scan.variable.as_str()),
        // Aggregate constructs fresh value-only bindings, including its spill
        // paths. No native entity binding survives from the input.
        LogicalPlan::Aggregate { .. } => true,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::UnwindRows { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::OptionalDegree { input, .. } => {
            disjoint_native_bindings(input, variables, next)
        }
        LogicalPlan::NodeColumnLookup {
            variable, input, ..
        } => !contains(variable.as_str()) && disjoint_native_bindings(input, variables, next),
        LogicalPlan::Expand {
            source_variable,
            target_variable,
            rel_variable,
            input,
            ..
        } => {
            !contains(source_variable.as_str())
                && !contains(target_variable.as_str())
                && rel_variable
                    .as_ref()
                    .is_none_or(|name| !contains(name.as_str()))
                && disjoint_native_bindings(input, variables, next)
        }
        LogicalPlan::NodeCartesianProduct { left, right } => {
            disjoint_native_bindings(left, variables, next)
                && disjoint_native_bindings(right, variables, next)
        }
        LogicalPlan::GraphMatch { program, input } => {
            program
                .imports
                .iter()
                .all(|import| !contains(import.variable.as_str()))
                && program.steps.iter().all(|step| match step {
                    GraphMatchStep::Node(node) => !contains(node.variable.as_str()),
                    GraphMatchStep::Expand {
                        source,
                        relationship,
                        target,
                        ..
                    } => {
                        !contains(source.as_str())
                            && !contains(target.variable.as_str())
                            && relationship
                                .as_ref()
                                .is_none_or(|name| !contains(name.as_str()))
                    }
                    // A path is a value binding, never a native one.
                    GraphMatchStep::ShortestPath(_) => true,
                })
                && input
                    .as_ref()
                    .is_none_or(|input| disjoint_native_bindings(input, variables, next))
        }
        _ => false,
    }
}

fn disjoint_node_input(input: &LogicalPlan, variables: &[String]) -> bool {
    match input {
        LogicalPlan::NodeScan { variable, .. } => !variables.iter().any(|name| name == variable),
        LogicalPlan::Filter { input, .. } => disjoint_node_input(input, variables),
        LogicalPlan::NodeCartesianProduct { left, right } => {
            disjoint_node_input(left, variables) && disjoint_node_input(right, variables)
        }
        _ => false,
    }
}

fn node_product(program: GraphMatchProgram, mut input: Option<Box<LogicalPlan>>) -> LogicalPlan {
    let (mut side_predicates, residual) = split_product_predicate(&program);
    for step in program.steps {
        let GraphMatchStep::Node(mut node) = step else {
            unreachable!()
        };
        let mut predicates = node_predicates(&mut node);
        predicates.extend(side_predicates.remove(&node.variable).unwrap_or_default());
        let predicate = combine_predicates(predicates);
        let mut right = LogicalPlan::NodeScan {
            variable: node.variable,
            label: node.label,
        };
        if let Some(predicate) = predicate {
            right = LogicalPlan::Filter {
                predicate,
                input: Box::new(right),
            };
        }
        input = Some(match input {
            Some(left) => Box::new(LogicalPlan::NodeCartesianProduct {
                left,
                right: Box::new(right),
            }),
            None => Box::new(right),
        });
    }
    let mut input = *input.expect("at least one independent node pattern");
    if let Some(predicate) = residual {
        input = LogicalPlan::Filter {
            predicate,
            input: Box::new(input),
        };
    }
    input
}

/// Splits a product's WHERE into the conjuncts each new node scan can apply
/// on its own and the residual the product must apply to joined rows (#2125).
///
/// WHERE keeps a row only when its predicate is TRUE, and a conjunction is
/// TRUE exactly when every conjunct is. A conjunct that reads one node
/// variable has the same value on every product row carrying that node, so
/// filtering that node's scan keeps exactly the product rows the conjunct
/// keeps, NULL included. Cross-variable conjuncts (and hash-join keys among
/// them), constant conjuncts and conjuncts over names bound by an earlier
/// clause stay above the product in their original order.
///
/// The predicate IR has no nondeterministic or side-effecting constructs
/// (see `predicate_variables`), so placement only changes which rows a
/// conjunct is evaluated on and in which order. That is unobservable only
/// when nothing can fail: a moved conjunct runs even when the other side is
/// empty, and a row it drops never reaches a residual conjunct that might
/// have raised an error. Pushdown therefore requires every conjunct to be
/// infallible; otherwise the predicate stays whole above the product.
fn split_product_predicate(
    program: &GraphMatchProgram,
) -> (BTreeMap<String, Vec<Predicate>>, Option<Predicate>) {
    let Some(predicate) = &program.predicate else {
        return (BTreeMap::new(), None);
    };
    let mut conjuncts = Vec::new();
    flatten_conjuncts(predicate, &mut conjuncts);
    if !conjuncts
        .iter()
        .all(|conjunct| product_conjunct_cannot_fail(conjunct))
    {
        return (BTreeMap::new(), Some(predicate.clone()));
    }
    let nodes = program
        .steps
        .iter()
        .filter_map(|step| match step {
            GraphMatchStep::Node(node) => Some(node.variable.as_str()),
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    let mut sides = BTreeMap::<String, Vec<Predicate>>::new();
    let mut residual = Vec::new();
    for conjunct in conjuncts {
        let variables = predicate_variables(conjunct);
        match variables.iter().next() {
            Some(variable) if variables.len() == 1 && nodes.contains(variable.as_str()) => {
                sides
                    .entry(variable.clone())
                    .or_default()
                    .push(conjunct.clone());
            }
            _ => residual.push(conjunct.clone()),
        }
    }
    (sides, combine_predicates(residual))
}

/// `predicate_cannot_fail` plus equality between stored properties and
/// constants (as `infallible_expression` admits for one node), so a
/// cross-side hash-join key such as `a.key = b.key` does not block pushing
/// the per-side conjuncts beside it, and single-variable relationship
/// existence, which only reads adjacency.
fn product_conjunct_cannot_fail(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::And(children) | Predicate::Or(children) => {
            children.iter().all(product_conjunct_cannot_fail)
        }
        Predicate::Not(child) => product_conjunct_cannot_fail(child),
        Predicate::RelationshipExists { .. } => true,
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value } => {
            stored_value(expression) && stored_value(value)
        }
        predicate => predicate_cannot_fail(predicate),
    }
}

fn stored_value(expression: &ProjectionExpression) -> bool {
    matches!(
        expression,
        ProjectionExpression::Property { .. } | ProjectionExpression::Literal(_)
    )
}

/// Lowers a later one-hop MATCH whose source is already bound by an earlier
/// clause. The generic representation includes the source node again so the
/// binder can validate scope; the conventional plan represents that clause as
/// one more `Expand` over the prior input.
fn chained_match(program: &mut GraphMatchProgram, input: Box<LogicalPlan>) -> NormalizeResult {
    if program.optional
        || !program.imports.is_empty()
        || !introduced_bindings_are_disjoint(program, &input)
    {
        return NormalizeResult::Unchanged(input);
    }
    let [GraphMatchStep::Node(source), GraphMatchStep::Expand {
        source: expand_source,
        relationship,
        rel_type: _,
        rel_types,
        properties,
        direction: _,
        min_hops,
        max_hops,
        target,
        hop_predicate,
        materialize_relationships,
        path_variable,
    }] = program.steps.as_slice()
    else {
        return NormalizeResult::Unchanged(input);
    };
    // Expand reads one relationship type and has no per-hop predicate,
    // materialized relationship list, or path binding; those stay a GraphMatch.
    if expand_source != &source.variable
        || !rel_types.is_empty()
        || hop_predicate.is_some()
        || *materialize_relationships
        || path_variable.is_some()
        || ((*min_hops != 1 || *max_hops != 1)
            && (relationship.is_some() || !properties.is_empty()))
    {
        return NormalizeResult::Unchanged(input);
    }

    if !introduces_expand_bindings(program, &target.variable, relationship.as_deref()) {
        return NormalizeResult::Unchanged(input);
    }

    let (input, prior_predicate) = match input.as_ref() {
        LogicalPlan::Filter { predicate, .. } if reorderable_filter(predicate) => {
            let LogicalPlan::Filter { predicate, input } = *input else {
                unreachable!()
            };
            (input, Some(predicate))
        }
        _ => (input, None),
    };
    let mut steps = std::mem::take(&mut program.steps).into_iter();
    let (
        Some(GraphMatchStep::Node(mut source)),
        Some(GraphMatchStep::Expand {
            relationship,
            rel_type,
            properties,
            direction,
            min_hops,
            max_hops,
            mut target,
            ..
        }),
    ) = (steps.next(), steps.next())
    else {
        unreachable!("validated two-step chained match")
    };
    let mut predicates = node_predicates(&mut source);
    extend_node_predicates(&mut predicates, &mut target);
    let mut output = LogicalPlan::Expand {
        source_variable: source.variable,
        source_label: source.label,
        rel_variable: relationship,
        rel_type,
        rel_properties: properties,
        direction,
        target_variable: target.variable,
        target_label: target.label,
        min_hops,
        max_hops,
        optional: false,
        input,
    };
    let predicate =
        combine_optional_predicates(combine_predicates(predicates), program.predicate.take());
    let predicate = match (prior_predicate, predicate) {
        (Some(prior), Some(predicate)) => combine_predicates(vec![prior, predicate]),
        (Some(predicate), None) | (None, Some(predicate)) => Some(predicate),
        (None, None) => None,
    };
    if let Some(predicate) = predicate
        && let Some(predicate) =
            pushdown_relationship_property_eq_predicates(&mut output, predicate)
    {
        output = LogicalPlan::Filter {
            predicate,
            input: Box::new(output),
        };
    }
    NormalizeResult::Lowered(output)
}

fn reorderable_filter(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::And(children) | Predicate::Or(children) => {
            children.iter().all(reorderable_filter)
        }
        Predicate::Not(child) => reorderable_filter(child),
        Predicate::ConstantBool(_)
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
        | Predicate::PropertyIn { .. } => true,
        Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. }
        | Predicate::ExpressionEq { .. }
        | Predicate::ExpressionNotEq { .. }
        | Predicate::ExpressionCompare { .. }
        | Predicate::ExpressionContains { .. }
        | Predicate::ExpressionRegexMatch { .. } => false,
        Predicate::ExpressionIn { .. } => false,
    }
}

enum OptionalCountLowering {
    FlipOptional,
    ForwardExpand,
    ReversedExpand,
}

/// A global `COUNT` ignores unmatched rows from an OPTIONAL MATCH. It can
/// therefore use the existing Expand path when the generic program is exactly
/// one optional hop and returns no other optional bindings.
fn lower_optional_count_match(items: &[Aggregation], input: &mut Box<LogicalPlan>) {
    let lowering = match classify_optional_count_match(items, input) {
        Some(lowering) => lowering,
        None => return,
    };
    if matches!(lowering, OptionalCountLowering::FlipOptional) {
        if let LogicalPlan::Expand { optional, .. } = input.as_mut() {
            *optional = false;
        }
        return;
    }
    let placeholder = LogicalPlan::NodeScan {
        variable: String::new(),
        label: String::new(),
    };
    let owned = std::mem::replace(input.as_mut(), placeholder);
    let LogicalPlan::GraphMatch {
        program,
        input: Some(inner),
    } = owned
    else {
        unreachable!("validated optional count GraphMatch")
    };
    let mut steps = program.steps.into_iter();
    let (
        Some(GraphMatchStep::Node(first)),
        Some(GraphMatchStep::Expand {
            relationship,
            rel_type,
            properties,
            direction,
            target,
            ..
        }),
    ) = (steps.next(), steps.next())
    else {
        unreachable!("validated optional count two-step match")
    };
    let lowered = match lowering {
        OptionalCountLowering::FlipOptional => unreachable!(),
        OptionalCountLowering::ForwardExpand => LogicalPlan::Expand {
            source_variable: first.variable,
            source_label: first.label,
            rel_variable: relationship,
            rel_type,
            rel_properties: properties,
            direction,
            target_variable: target.variable,
            target_label: target.label,
            min_hops: 1,
            max_hops: 1,
            optional: false,
            input: inner,
        },
        OptionalCountLowering::ReversedExpand => LogicalPlan::Expand {
            source_variable: target.variable,
            source_label: target.label,
            rel_variable: relationship,
            rel_type,
            rel_properties: properties,
            direction: reverse_direction(direction),
            target_variable: first.variable,
            target_label: first.label,
            min_hops: 1,
            max_hops: 1,
            optional: false,
            input: inner,
        },
    };
    **input = lowered;
}

fn classify_optional_count_match(
    items: &[Aggregation],
    input: &LogicalPlan,
) -> Option<OptionalCountLowering> {
    let [Aggregation {
        function: AggregateFunction::Count,
        target: AggregateTarget::Variable(counted),
        ..
    }] = items
    else {
        return None;
    };
    if let LogicalPlan::Expand {
        rel_variable,
        target_variable,
        min_hops: 1,
        max_hops: 1,
        optional: true,
        input,
        ..
    } = input
    {
        let counts_relationship = rel_variable.as_deref() == Some(counted);
        let counts_target = target_variable == counted;
        if (counts_relationship || counts_target)
            && disjoint_native_bindings(input, std::slice::from_ref(counted), 0)
        {
            return Some(OptionalCountLowering::FlipOptional);
        }
    }
    let LogicalPlan::GraphMatch {
        program,
        input: Some(input),
    } = input
    else {
        return None;
    };
    if !program.optional
        || !program.imports.is_empty()
        || program.predicate.is_some()
        || !introduced_bindings_are_disjoint(program, input)
    {
        return None;
    }
    let [GraphMatchStep::Node(first), GraphMatchStep::Expand {
        source,
        relationship,
        rel_types,
        min_hops: 1,
        max_hops: 1,
        target,
        hop_predicate: None,
        materialize_relationships: false,
        path_variable: None,
        ..
    }] = program.steps.as_slice()
    else {
        return None;
    };
    // Expand reads one relationship type; a disjunction stays a GraphMatch.
    if !rel_types.is_empty() {
        return None;
    }
    let counts_relationship = relationship.as_deref() == Some(counted);
    let counts_target = target.variable == *counted;
    let first_is_introduced = program
        .introduced
        .iter()
        .any(|name| name == &first.variable);
    let target_is_introduced = program
        .introduced
        .iter()
        .any(|name| name == &target.variable);
    if !first.properties.is_empty() || !target.properties.is_empty() {
        return None;
    }
    if source == &first.variable
        && !first_is_introduced
        && target_is_introduced
        && (counts_relationship || counts_target)
        && introduces_expand_bindings(program, &target.variable, relationship.as_deref())
    {
        return Some(OptionalCountLowering::ForwardExpand);
    }
    if source == &first.variable
        && first_is_introduced
        && !target_is_introduced
        && counts_relationship
        && introduces_expand_bindings(program, &first.variable, relationship.as_deref())
    {
        return Some(OptionalCountLowering::ReversedExpand);
    }
    None
}

fn reverse_direction(direction: RelationshipDirection) -> RelationshipDirection {
    match direction {
        RelationshipDirection::Outgoing => RelationshipDirection::Incoming,
        RelationshipDirection::Incoming => RelationshipDirection::Outgoing,
        RelationshipDirection::Undirected => RelationshipDirection::Undirected,
    }
}

enum SmallStrSet<'a> {
    Inline { items: [&'a str; 8], len: usize },
    Heap(BTreeSet<&'a str>),
}

impl<'a> SmallStrSet<'a> {
    fn new(first: &'a str) -> Self {
        let mut items = [""; 8];
        items[0] = first;
        Self::Inline { items, len: 1 }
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
                let mut set = items.iter().copied().collect::<BTreeSet<_>>();
                let inserted = set.insert(value);
                *self = Self::Heap(set);
                inserted
            }
            Self::Heap(set) => set.insert(value),
        }
    }

    fn contains(&self, value: &str) -> bool {
        match self {
            Self::Inline { items, len } => items[..*len].contains(&value),
            Self::Heap(set) => set.contains(value),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => *len,
            Self::Heap(set) => set.len(),
        }
    }
}

// Keep the inline buffer unboxed so common short MATCH chains avoid heap allocation.
#[allow(clippy::large_enum_variant)]
enum SmallStrMap<'a> {
    Inline {
        items: [(&'a str, &'a str); 8],
        len: usize,
    },
    Heap(BTreeMap<&'a str, &'a str>),
}

impl<'a> SmallStrMap<'a> {
    fn new(key: &'a str, value: &'a str) -> Self {
        let mut items = [("", ""); 8];
        items[0] = (key, value);
        Self::Inline { items, len: 1 }
    }

    fn get(&self, key: &str) -> Option<&'a str> {
        match self {
            Self::Inline { items, len } => items[..*len]
                .iter()
                .find(|(existing, _)| *existing == key)
                .map(|(_, value)| *value),
            Self::Heap(map) => map.get(key).copied(),
        }
    }

    fn insert(&mut self, key: &'a str, value: &'a str) {
        match self {
            Self::Inline { items, len } => {
                if let Some(slot) = items[..*len]
                    .iter_mut()
                    .find(|(existing, _)| *existing == key)
                {
                    slot.1 = value;
                    return;
                }
                if *len < items.len() {
                    items[*len] = (key, value);
                    *len += 1;
                    return;
                }
                let mut map = items.iter().copied().collect::<BTreeMap<_, _>>();
                map.insert(key, value);
                *self = Self::Heap(map);
            }
            Self::Heap(map) => {
                map.insert(key, value);
            }
        }
    }
}

fn can_lower_initial_match(program: &GraphMatchProgram) -> bool {
    if program.optional || !program.imports.is_empty() {
        return false;
    }
    let [GraphMatchStep::Node(first), tail @ ..] = program.steps.as_slice() else {
        return false;
    };
    // Multiple expansions in one clause normally have relationship-isomorphism
    // constraints that conventional Expand operators cannot express. Fixed,
    // distinct relationship types cannot alias the same relationship, so that
    // subset can retain the conventional chain shape safely.
    let expansions = tail
        .iter()
        .filter(|step| matches!(step, GraphMatchStep::Expand { .. }))
        .count();
    if expansions > 1 && !has_distinct_fixed_relationship_types(tail) {
        return false;
    }
    let mut introduced = SmallStrSet::new(first.variable.as_str());
    let mut node_labels = SmallStrMap::new(first.variable.as_str(), first.label.as_str());
    let mut source_variable = first.variable.as_str();
    for (index, step) in tail.iter().enumerate() {
        // A later comma pattern that starts from a node this clause already
        // bound, as in `(a)-[:R]->(b), (b)-[:S]->(c)`, continues from that
        // binding. The repeated node must not narrow the label; its property
        // map becomes an ordinary conjunct like any other pattern property.
        // Only a repeated node that starts the next expansion is accepted.
        if let GraphMatchStep::Node(node) = step {
            if !matches!(
                tail.get(index + 1),
                Some(GraphMatchStep::Expand { source, .. }) if source == &node.variable
            ) {
                return false;
            }
            let Some(label) = node_labels.get(node.variable.as_str()) else {
                return false;
            };
            if !node.label.is_empty() && node.label != label {
                return false;
            }
            source_variable = node.variable.as_str();
            continue;
        }
        let GraphMatchStep::Expand {
            source,
            relationship,
            rel_types,
            properties,
            min_hops,
            max_hops,
            target,
            hop_predicate,
            materialize_relationships,
            path_variable,
            ..
        } = step
        else {
            return false;
        };
        // Expand reads one relationship type and has no per-hop predicate,
        // materialized relationship list, or path binding; those stay a GraphMatch.
        if !rel_types.is_empty()
            || hop_predicate.is_some()
            || *materialize_relationships
            || path_variable.is_some()
            || ((*min_hops != 1 || *max_hops != 1)
                && (relationship.is_some() || !properties.is_empty()))
        {
            return false;
        }
        if source.as_str() != source_variable || !introduced.insert(target.variable.as_str()) {
            return false;
        }
        if let Some(relationship) = relationship
            && !introduced.insert(relationship.as_str())
        {
            return false;
        }
        node_labels.insert(target.variable.as_str(), target.label.as_str());
        source_variable = target.variable.as_str();
    }
    introduced.len() == program.introduced.len()
        && program.introduced.iter().enumerate().all(|(i, name)| {
            introduced.contains(name.as_str()) && !program.introduced[..i].contains(name)
        })
}

fn find_chain_node_label<'a>(mut plan: &'a LogicalPlan, variable: &str) -> Option<&'a str> {
    loop {
        match plan {
            LogicalPlan::NodeScan {
                variable: node_var,
                label,
            } => return (node_var == variable).then_some(label.as_str()),
            LogicalPlan::Expand {
                target_variable,
                target_label,
                input,
                ..
            } => {
                if target_variable == variable {
                    return Some(target_label.as_str());
                }
                plan = input;
            }
            _ => return None,
        }
    }
}

fn chain_tip_node(plan: &LogicalPlan) -> (&str, &str) {
    match plan {
        LogicalPlan::NodeScan { variable, label } => (variable.as_str(), label.as_str()),
        LogicalPlan::Expand {
            target_variable,
            target_label,
            ..
        } => (target_variable.as_str(), target_label.as_str()),
        _ => unreachable!("validated initial match chain"),
    }
}

fn initial_match(program: &mut GraphMatchProgram) -> Option<LogicalPlan> {
    if !can_lower_initial_match(program) {
        return None;
    }
    let mut steps = std::mem::take(&mut program.steps).into_iter();
    let Some(GraphMatchStep::Node(mut first)) = steps.next() else {
        unreachable!("validated initial match start node")
    };
    let mut predicates = node_predicates(&mut first);
    let mut input = LogicalPlan::NodeScan {
        variable: first.variable,
        label: first.label,
    };
    let mut source_override: Option<(String, String)> = None;
    for step in steps {
        match step {
            GraphMatchStep::Node(mut node) => {
                let label = find_chain_node_label(&input, &node.variable)
                    .expect("validated repeated node exists")
                    .to_string();
                extend_node_predicates(&mut predicates, &mut node);
                source_override = Some((node.variable, label));
            }
            GraphMatchStep::Expand {
                relationship,
                rel_type,
                properties,
                direction,
                min_hops,
                max_hops,
                mut target,
                ..
            } => {
                let (source_variable, source_label) = match source_override.take() {
                    Some(pair) => pair,
                    None => {
                        let (var, label) = chain_tip_node(&input);
                        (var.to_string(), label.to_string())
                    }
                };
                extend_node_predicates(&mut predicates, &mut target);
                input = LogicalPlan::Expand {
                    source_variable,
                    source_label,
                    rel_variable: relationship,
                    rel_type,
                    rel_properties: properties,
                    direction,
                    target_variable: target.variable,
                    target_label: target.label,
                    min_hops,
                    max_hops,
                    optional: false,
                    input: Box::new(input),
                };
            }
            GraphMatchStep::ShortestPath(_) => {
                unreachable!("validated initial match excludes shortest path")
            }
        }
    }
    let predicate =
        combine_optional_predicates(combine_predicates(predicates), program.predicate.take());
    if let Some(predicate) = predicate
        && let Some(predicate) = pushdown_relationship_property_eq_predicates(&mut input, predicate)
    {
        input = LogicalPlan::Filter {
            predicate,
            input: Box::new(input),
        };
    }
    Some(input)
}

fn has_distinct_fixed_relationship_types(steps: &[GraphMatchStep]) -> bool {
    for (index, step) in steps.iter().enumerate() {
        match step {
            GraphMatchStep::Expand {
                rel_type,
                rel_types,
                ..
            } => {
                if !rel_types.is_empty() || rel_type.is_empty() {
                    return false;
                }
                if steps[..index].iter().any(|prev| {
                    matches!(prev, GraphMatchStep::Expand { rel_type: prev_type, .. } if prev_type == rel_type)
                }) {
                    return false;
                }
            }
            GraphMatchStep::Node(_) => {}
            GraphMatchStep::ShortestPath(_) => return false,
        }
    }
    true
}

fn extend_node_predicates(predicates: &mut Vec<Predicate>, node: &mut GraphMatchNode) {
    if node.properties.is_empty() {
        return;
    }
    let properties = std::mem::take(&mut node.properties);
    predicates.reserve(properties.len());
    for (property, value) in properties {
        predicates.push(Predicate::PropertyEq {
            variable: node.variable.clone(),
            property,
            value,
        });
    }
}

fn node_predicates(node: &mut GraphMatchNode) -> Vec<Predicate> {
    let mut predicates = Vec::new();
    extend_node_predicates(&mut predicates, node);
    predicates
}

fn all_projection_names_unique(projections: &[Projection]) -> bool {
    if projections.len() <= 16 {
        return projections.iter().enumerate().all(|(index, projection)| {
            !projections[..index]
                .iter()
                .any(|prev| prev.name == projection.name)
        });
    }
    let mut seen = BTreeSet::new();
    projections
        .iter()
        .all(|projection| seen.insert(projection.name.as_str()))
}

fn project_boxed(projections: Vec<Projection>, mut input: Box<LogicalPlan>) -> LogicalPlan {
    let placeholder = LogicalPlan::NodeScan {
        variable: String::new(),
        label: String::new(),
    };
    let inner = std::mem::replace(&mut *input, placeholder);
    let (projections, inner) = match aggregate_projection::project(projections, inner) {
        aggregate_projection::ProjectRewrite::Applied(plan) => return plan,
        aggregate_projection::ProjectRewrite::Unchanged { items, input } => (items, input),
    };
    if let Some(keys) = order::inline_keys(&projections, &inner) {
        return order::remove_hidden_keys(projections.len(), inner, keys);
    }
    if let LogicalPlan::Aggregate {
        group_keys, items, ..
    } = &inner
    {
        let input_names = group_keys
            .iter()
            .map(|item| &item.name)
            .chain(items.iter().map(|item| &item.name));
        let identity = group_keys.iter().all(|item| item.name.starts_with('\0'))
            && items.iter().all(|item| item.name.starts_with('\0'))
            && projections.len() == group_keys.len() + items.len()
            && projections.iter().zip(input_names).all(|(projection, name)| {
                matches!(&projection.expression, ProjectionExpression::Column(column) if column == name)
            })
            && all_projection_names_unique(&projections);
        if identity {
            let LogicalPlan::Aggregate {
                mut group_keys,
                mut items,
                graph_keys,
                input,
            } = inner
            else {
                unreachable!()
            };
            for (name, projection) in group_keys
                .iter_mut()
                .map(|item| &mut item.name)
                .chain(items.iter_mut().map(|item| &mut item.name))
                .zip(projections)
            {
                *name = projection.name;
            }
            return LogicalPlan::Aggregate {
                group_keys,
                items,
                graph_keys,
                input,
            };
        }
    }
    *input = inner;
    LogicalPlan::Project {
        items: projections,
        input,
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod stacksafe_tests {
    use super::*;

    #[test]
    fn deep_filter_normalize_and_fingerprint_survive_256k_stack() {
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
        let mut expr = ProjectionExpression::Literal(Value::Bool(true));
        for _ in 0..DEPTH {
            expr = ProjectionExpression::Not(Box::new(expr));
        }
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let normalized = normalize(plan);
                let mut out = String::new();
                crate::physical::write_projection_expression(&mut out, &expr);
                assert!(!out.is_empty());

                let mut cur_plan = Some(normalized);
                while let Some(node) = cur_plan.take() {
                    if let LogicalPlan::Filter { input, .. } = node {
                        cur_plan = Some(*input);
                    }
                }
                let mut cur_expr = Some(expr);
                while let Some(node) = cur_expr.take() {
                    if let ProjectionExpression::Not(inner) = node {
                        cur_expr = Some(*inner);
                    }
                }
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn normalize_helpers_match_set_semantics_and_preserve_box() {
        let program_with = |introduced: &[&str]| GraphMatchProgram {
            imports: Vec::new(),
            introduced: introduced.iter().map(|s| (*s).to_string()).collect(),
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
        assert!(introduces_expand_bindings(&program_with(&["f"]), "f", None));
        assert!(!introduces_expand_bindings(
            &program_with(&["g"]),
            "f",
            None
        ));
        assert!(introduces_expand_bindings(
            &program_with(&["f"]),
            "f",
            Some("f")
        ));
        assert!(!introduces_expand_bindings(
            &program_with(&["f", "f"]),
            "f",
            Some("f")
        ));
        assert!(introduces_expand_bindings(
            &program_with(&["r", "f"]),
            "f",
            Some("r")
        ));
        assert!(introduces_expand_bindings(
            &program_with(&["f", "r"]),
            "f",
            Some("r")
        ));
        assert!(!introduces_expand_bindings(
            &program_with(&["f", "g"]),
            "f",
            Some("r")
        ));
        assert!(!introduces_expand_bindings(
            &program_with(&["f", "r", "x"]),
            "f",
            Some("r")
        ));

        let expand = |rel_type: &str, rel_types: Vec<String>| GraphMatchStep::Expand {
            source: "a".into(),
            relationship: None,
            rel_type: rel_type.into(),
            rel_types,
            properties: BTreeMap::new(),
            direction: RelationshipDirection::Outgoing,
            min_hops: 1,
            max_hops: 1,
            target: GraphMatchNode {
                variable: "b".into(),
                label: String::new(),
                properties: BTreeMap::new(),
            },
            hop_predicate: None,
            materialize_relationships: false,
            path_variable: None,
        };
        assert!(has_distinct_fixed_relationship_types(&[]));
        assert!(has_distinct_fixed_relationship_types(&[
            expand("KNOWS", vec![]),
            expand("CREATED", vec![]),
        ]));
        assert!(!has_distinct_fixed_relationship_types(&[
            expand("KNOWS", vec![]),
            expand("KNOWS", vec![]),
        ]));
        assert!(!has_distinct_fixed_relationship_types(&[expand(
            "",
            vec!["KNOWS".into()],
        )]));

        let scan = LogicalPlan::NodeScan {
            variable: "p".into(),
            label: "Person".into(),
        };
        assert!(introduced_bindings_are_disjoint(
            &program_with(&["f"]),
            &scan
        ));
        assert!(!introduced_bindings_are_disjoint(
            &program_with(&["p"]),
            &scan
        ));
        assert!(!introduced_bindings_are_disjoint(
            &program_with(&["f", "p"]),
            &scan
        ));

        // normalize_boxed reuses the existing Box<LogicalPlan> allocation in place.
        let inner_box = Box::new(scan);
        let orig_ptr = Box::as_ptr(&inner_box);
        let normalized_box = normalize_boxed(inner_box);
        assert_eq!(Box::as_ptr(&normalized_box), orig_ptr);
    }

    #[test]
    fn small_str_set_and_map_promote_cleanly_and_keep_semantics() {
        let keys = ["v0", "v1", "v2", "v3", "v4", "v5", "v6", "v7", "v8", "v9"];
        let mut set = SmallStrSet::new(keys[0]);
        let mut map = SmallStrMap::new(keys[0], "L0");
        assert!(!set.insert(keys[0]));
        assert_eq!(map.get(keys[0]), Some("L0"));
        map.insert(keys[0], "L0_new");
        assert_eq!(map.get(keys[0]), Some("L0_new"));
        for (i, key) in keys.iter().enumerate().skip(1) {
            assert!(set.insert(key));
            assert!(!set.insert(key));
            map.insert(key, if i % 2 == 0 { "Even" } else { "Odd" });
        }
        assert!(matches!(set, SmallStrSet::Heap(_)));
        assert!(matches!(map, SmallStrMap::Heap(_)));
        assert_eq!(set.len(), keys.len());
        for (i, key) in keys.iter().enumerate() {
            assert!(set.contains(key));
            let expected = if i == 0 {
                "L0_new"
            } else if i % 2 == 0 {
                "Even"
            } else {
                "Odd"
            };
            assert_eq!(map.get(key), Some(expected));
        }
        assert!(!set.contains("missing"));
        assert_eq!(map.get("missing"), None);
    }

    #[test]
    fn project_boxed_reuses_input_box_allocation() {
        let inner = Box::new(LogicalPlan::NodeScan {
            variable: "n".into(),
            label: "Person".into(),
        });
        let inner_ptr = Box::as_ptr(&inner);
        let rewritten = project_boxed(
            vec![Projection {
                name: "n.pid".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "pid".into(),
                },
            }],
            inner,
        );
        let LogicalPlan::Project { input, .. } = rewritten else {
            panic!("expected Project");
        };
        assert_eq!(Box::as_ptr(&input), inner_ptr);
    }

    #[test]
    fn independent_nodes_checks_distinctness_and_input_disjointness() {
        let node = |variable: &str| {
            GraphMatchStep::Node(GraphMatchNode {
                variable: variable.into(),
                label: String::new(),
                properties: BTreeMap::new(),
            })
        };
        let program = GraphMatchProgram {
            imports: Vec::new(),
            introduced: vec!["b".into(), "a".into()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps: vec![node("a"), node("b")],
            predicate: None,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            optional: false,
            hash_join: None,
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        };
        let disjoint = LogicalPlan::NodeScan {
            variable: "c".into(),
            label: String::new(),
        };
        let overlapping = LogicalPlan::NodeScan {
            variable: "a".into(),
            label: String::new(),
        };
        assert!(independent_nodes(&program, None));
        assert!(independent_nodes(&program, Some(&disjoint)));
        assert!(!independent_nodes(&program, Some(&overlapping)));

        let mut dup = program.clone();
        dup.steps = vec![node("a"), node("a")];
        assert!(!independent_nodes(&dup, None));

        let mut mismatch = program;
        mismatch.introduced = vec!["a".into(), "c".into()];
        assert!(!independent_nodes(&mismatch, None));
    }

    #[test]
    fn move_lowering_preserves_programs_on_miss_and_reuses_box_on_hit() {
        let base_node = |variable: &str, label: &str| GraphMatchNode {
            variable: variable.into(),
            label: label.into(),
            properties: BTreeMap::new(),
        };
        let empty_program = || GraphMatchProgram {
            imports: Vec::new(),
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

        // 1. initial_match miss leaves program intact.
        let mut missed_initial = empty_program();
        missed_initial.introduced = vec!["a".into(), "b".into()];
        missed_initial.steps = vec![
            GraphMatchStep::Node(base_node("a", "Person")),
            GraphMatchStep::Node(base_node("b", "Person")),
        ];
        let expected_miss = missed_initial.clone();
        assert!(initial_match(&mut missed_initial).is_none());
        assert_eq!(missed_initial, expected_miss);

        // 2. initial_match hit moves inline properties and repeated comma node cleanly.
        let mut start = base_node("a", "Person");
        start.properties.insert("pid".into(), Value::Int(7));
        let mut repeated = base_node("a", "");
        repeated
            .properties
            .insert("name".into(), Value::String("alice".into()));
        let mut hit_initial = empty_program();
        hit_initial.introduced = vec!["a".into(), "b".into(), "c".into()];
        hit_initial.steps = vec![
            GraphMatchStep::Node(start),
            GraphMatchStep::Expand {
                source: "a".into(),
                relationship: None,
                rel_type: "KNOWS".into(),
                rel_types: Vec::new(),
                properties: BTreeMap::new(),
                direction: RelationshipDirection::Outgoing,
                min_hops: 1,
                max_hops: 1,
                target: base_node("b", "Person"),
                hop_predicate: None,
                materialize_relationships: false,
                path_variable: None,
            },
            GraphMatchStep::Node(repeated),
            GraphMatchStep::Expand {
                source: "a".into(),
                relationship: None,
                rel_type: "CREATED".into(),
                rel_types: Vec::new(),
                properties: BTreeMap::new(),
                direction: RelationshipDirection::Outgoing,
                min_hops: 1,
                max_hops: 1,
                target: base_node("c", "Post"),
                hop_predicate: None,
                materialize_relationships: false,
                path_variable: None,
            },
        ];
        let lowered = initial_match(&mut hit_initial).expect("distinct chain lowers");
        assert!(matches!(
            lowered,
            LogicalPlan::Filter {
                predicate: Predicate::And(ref preds),
                input: ref inner,
            } if preds.len() == 2
                && matches!(
                    inner.as_ref(),
                    LogicalPlan::Expand {
                        source_variable,
                        source_label,
                        rel_type,
                        target_variable,
                        ..
                    } if source_variable == "a"
                        && source_label == "Person"
                        && rel_type == "CREATED"
                        && target_variable == "c"
                )
        ));

        // 3. column_node_lookup moves residual conjuncts in order and leaves program intact on miss.
        let mut lookup = empty_program();
        lookup.introduced = vec!["n".into()];
        lookup.steps = vec![GraphMatchStep::Node(base_node("n", "Item"))];
        let key_pred = Predicate::ExpressionEq {
            expression: ProjectionExpression::Property {
                variable: "n".into(),
                property: "id".into(),
            },
            value: ProjectionExpression::Column("row_id".into()),
        };
        let keep_1 = Predicate::PropertyIsNotNull {
            variable: "n".into(),
            property: "a".into(),
        };
        let keep_2 = Predicate::PropertyIsNotNull {
            variable: "n".into(),
            property: "b".into(),
        };
        lookup.predicate = Some(Predicate::And(vec![
            keep_1.clone(),
            key_pred,
            keep_2.clone(),
        ]));
        let input = Box::new(LogicalPlan::NodeScan {
            variable: "s".into(),
            label: "Seed".into(),
        });
        let NormalizeResult::Lowered(LogicalPlan::NodeColumnLookup {
            variable,
            property,
            column,
            node_visibility_predicate,
            ..
        }) = column_node_lookup(&mut lookup, input)
        else {
            panic!("expected NodeColumnLookup");
        };
        assert_eq!(variable, "n");
        assert_eq!(property, "id");
        assert_eq!(column, "row_id");
        assert_eq!(
            node_visibility_predicate,
            Some(Predicate::And(vec![keep_1, keep_2]))
        );

        // 4. lower_optional_count_match flips optional Expand in place keeping the same Box pointer.
        let items = [Aggregation {
            name: "c".into(),
            function: AggregateFunction::Count,
            target: AggregateTarget::Variable("f".into()),
            distinct: false,
        }];
        let mut expand_box = Box::new(LogicalPlan::Expand {
            source_variable: "p".into(),
            source_label: "Person".into(),
            rel_variable: None,
            rel_type: "KNOWS".into(),
            rel_properties: BTreeMap::new(),
            direction: RelationshipDirection::Outgoing,
            target_variable: "f".into(),
            target_label: "Person".into(),
            min_hops: 1,
            max_hops: 1,
            optional: true,
            input: Box::new(LogicalPlan::NodeScan {
                variable: "p".into(),
                label: "Person".into(),
            }),
        });
        let ptr_before = Box::as_ptr(&expand_box);
        lower_optional_count_match(&items, &mut expand_box);
        assert_eq!(Box::as_ptr(&expand_box), ptr_before);
        assert!(matches!(
            expand_box.as_ref(),
            LogicalPlan::Expand {
                optional: false,
                ..
            }
        ));
    }
}
