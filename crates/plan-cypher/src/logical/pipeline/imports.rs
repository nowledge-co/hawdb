// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Restore typed graph identities only for expressions that require native records.

use super::*;

pub(super) fn restore(input: LogicalPlan, scope: &Scope, needed: &BTreeSet<String>) -> LogicalPlan {
    if needed.is_empty() || !scope.has_graph_imports() {
        return input;
    }
    let imports = scope
        .0
        .iter()
        .filter_map(|(variable, binding)| match binding {
            BindingType::Graph {
                kind,
                column: Some(column),
            } if needed.contains(variable) => Some(GraphBindingImport {
                variable: variable.clone(),
                column: column.clone(),
                kind: *kind,
            }),
            _ => None,
        })
        .collect::<Vec<_>>();
    if imports.is_empty() {
        return input;
    }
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
        input: Some(Box::new(input)),
    }
}

pub(super) fn for_returns(returns: &mut PlannedReturns, scope: &Scope) -> Result<BTreeSet<String>> {
    if !scope.has_graph_imports() {
        return Ok(BTreeSet::new());
    }
    let mut needed = BTreeSet::new();
    match returns {
        PlannedReturns::Projections(items) => projections(items, scope, &mut needed)?,
        PlannedReturns::Aggregations { group_keys, items } => {
            projections(group_keys, scope, &mut needed)?;
            aggregations(items, scope, &mut needed)?;
        }
        PlannedReturns::AggregateProjection {
            group_keys,
            items,
            projections: output,
        } => {
            projections(group_keys, scope, &mut needed)?;
            aggregations(items, scope, &mut needed)?;
            projections(output, scope, &mut needed)?;
        }
    }
    Ok(needed)
}

pub(super) fn for_expression(
    expression: &mut ProjectionExpression,
    scope: &Scope,
) -> Result<BTreeSet<String>> {
    if !scope.has_graph_imports() {
        return Ok(BTreeSet::new());
    }
    let mut needed = BTreeSet::new();
    projection(expression, scope, &mut needed)?;
    Ok(needed)
}

fn projections(
    items: &mut [Projection],
    scope: &Scope,
    needed: &mut BTreeSet<String>,
) -> Result<()> {
    for item in items {
        projection(&mut item.expression, scope, needed)?;
    }
    Ok(())
}

fn aggregations(
    items: &mut [Aggregation],
    scope: &Scope,
    needed: &mut BTreeSet<String>,
) -> Result<()> {
    for item in items {
        if let AggregateTarget::Expression(expression) = &mut item.target {
            projection(expression, scope, needed)?;
        }
        if let AggregateTarget::ColumnProperty { column, property } = &item.target
            && metadata_property(scope, column, property)
        {
            item.target = AggregateTarget::Property {
                variable: column.clone(),
                property: property.clone(),
            };
        }
        if let AggregateTarget::Variable(variable) | AggregateTarget::Property { variable, .. } =
            &item.target
        {
            insert_unique_variable(needed, variable);
        }
    }
    Ok(())
}

fn metadata_property(scope: &Scope, variable: &str, property: &str) -> bool {
    match scope.0.get(variable) {
        Some(BindingType::Graph {
            kind: GraphEntityKind::Node,
            column: Some(_),
        }) => matches!(property, "_id" | "labels"),
        Some(BindingType::Graph {
            kind: GraphEntityKind::Relationship,
            column: Some(_),
        }) => matches!(property, "_id" | "source_id" | "target_id" | "type"),
        _ => false,
    }
}

fn projection(
    expression: &mut ProjectionExpression,
    scope: &Scope,
    needed: &mut BTreeSet<String>,
) -> Result<()> {
    expression.try_for_each_child_mut(|child| projection(child, scope, needed))?;
    match expression {
        ProjectionExpression::ColumnProperty { column, property }
            if metadata_property(scope, column, property) =>
        {
            *expression = ProjectionExpression::Property {
                variable: column.clone(),
                property: property.clone(),
            };
        }
        ProjectionExpression::ColumnDefaultIfNullOrEq {
            column,
            property,
            empty,
            default,
        } if metadata_property(scope, column, property) => {
            *expression = ProjectionExpression::DefaultIfNullOrEq {
                variable: column.clone(),
                property: property.clone(),
                empty: empty.clone(),
                default: default.clone(),
            };
        }
        _ => {}
    }
    native_projection_self(expression, needed);
    Ok(())
}

fn native_projection(expression: &ProjectionExpression, needed: &mut BTreeSet<String>) {
    native_projection_self(expression, needed);
    expression.all_children(|child| {
        native_projection(child, needed);
        true
    });
}

fn native_projection_self(expression: &ProjectionExpression, needed: &mut BTreeSet<String>) {
    match expression {
        ProjectionExpression::Variable { variable }
        | ProjectionExpression::Property { variable, .. }
        | ProjectionExpression::Id { variable }
        | ProjectionExpression::RelationshipType { variable }
        | ProjectionExpression::Label { variable, .. }
        | ProjectionExpression::RelationshipEndpoint { variable, .. }
        | ProjectionExpression::DatePart { variable, .. }
        | ProjectionExpression::DefaultIfNullOrEq { variable, .. }
        | ProjectionExpression::DefaultIfNull { variable, .. }
        | ProjectionExpression::CasePropertyNotNullOrEq { variable, .. }
        | ProjectionExpression::CasePropertyEqualsRank { variable, .. }
        | ProjectionExpression::CaseLowerPropertyDefault { variable, .. }
        | ProjectionExpression::CaseCoalesceDifferenceFloorZero { variable, .. } => {
            insert_unique_variable(needed, variable);
        }
        ProjectionExpression::CaseEntitySearchRank(rank) => {
            insert_unique_variable(needed, &rank.variable);
        }
        // The subquery row copies these from the enclosing row's records.
        ProjectionExpression::Pattern(pattern) => {
            for variable in &pattern.graph_variables {
                insert_unique_variable(needed, variable);
            }
        }
        ProjectionExpression::Literal(_)
        | ProjectionExpression::Coalesce(_)
        | ProjectionExpression::JsonValue { .. }
        | ProjectionExpression::JsonString { .. }
        | ProjectionExpression::Left { .. }
        | ProjectionExpression::Lower(_)
        | ProjectionExpression::Case { .. }
        | ProjectionExpression::VectorDistance { .. }
        | ProjectionExpression::Binary { .. }
        | ProjectionExpression::Not(_)
        | ProjectionExpression::IsNull { .. }
        | ProjectionExpression::CaseColumnSearchRank(_)
        | ProjectionExpression::ColumnDefaultIfNullOrEq { .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { .. }
        | ProjectionExpression::Column(_)
        | ProjectionExpression::ColumnProperty { .. }
        | ProjectionExpression::ListFunction { .. }
        | ProjectionExpression::StringFunction { .. }
        | ProjectionExpression::ListComprehension(_)
        | ProjectionExpression::ListQuantifier(_)
        | ProjectionExpression::LocalVariable { .. }
        | ProjectionExpression::List(_)
        | ProjectionExpression::ListIndex { .. }
        | ProjectionExpression::Conversion { .. }
        | ProjectionExpression::NumericFunction { .. }
        | ProjectionExpression::Reduce(_)
        | ProjectionExpression::ListSlice { .. }
        | ProjectionExpression::Path { .. }
        | ProjectionExpression::TemporalFunction { .. }
        | ProjectionExpression::PropertyAccess { .. }
        | ProjectionExpression::RelationshipValueEndpoint { .. }
        | ProjectionExpression::MapLiteral(_) => {}
    }
}

pub(super) fn for_predicate(predicate: &Predicate) -> BTreeSet<String> {
    let mut needed = BTreeSet::new();
    collect_predicate(predicate, &mut needed);
    needed
}

fn collect_predicate(predicate: &Predicate, needed: &mut BTreeSet<String>) {
    match predicate {
        Predicate::And(children) | Predicate::Or(children) => {
            for child in children {
                collect_predicate(child, needed);
            }
        }
        Predicate::Not(child) => collect_predicate(child, needed),
        Predicate::ConstantBool(_) => {}
        Predicate::BoundRelationshipExists {
            source_variable,
            target_variable,
            ..
        } => {
            insert_unique_variable(needed, source_variable);
            insert_unique_variable(needed, target_variable);
        }
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            native_projection(expression, needed);
            native_projection(value, needed);
        }
        Predicate::ExpressionRegexMatch { expression, .. } => {
            native_projection(expression, needed);
        }
        Predicate::ExpressionIn { expression, .. } => native_projection(expression, needed),
        Predicate::RelationshipExists { variable, .. }
        | Predicate::IdEq { variable, .. }
        | Predicate::IdNotEq { variable, .. }
        | Predicate::IdCompare { variable, .. }
        | Predicate::IdIn { variable, .. }
        | Predicate::PropertyEq { variable, .. }
        | Predicate::PropertyNotEq { variable, .. }
        | Predicate::PropertyCompare { variable, .. }
        | Predicate::PropertyListContains { variable, .. }
        | Predicate::PropertyListContainsLower { variable, .. }
        | Predicate::PropertyContains { variable, .. }
        | Predicate::PropertyStartsWith { variable, .. }
        | Predicate::PropertyEndsWith { variable, .. }
        | Predicate::PropertyRegexMatch { variable, .. }
        | Predicate::PropertyIsNull { variable, .. }
        | Predicate::PropertyIsNotNull { variable, .. }
        | Predicate::PropertyIn { variable, .. } => {
            insert_unique_variable(needed, variable);
        }
    }
}

pub(super) fn for_sort(items: &mut [SortItem], scope: &Scope) -> Result<BTreeSet<String>> {
    if !scope.has_graph_imports() {
        return Ok(BTreeSet::new());
    }
    let mut needed = BTreeSet::new();
    for item in items {
        match &mut item.key {
            SortKey::Property { variable, .. } | SortKey::Id { variable } => {
                insert_unique_variable(&mut needed, variable);
            }
            SortKey::Expression(expression) => projection(expression, scope, &mut needed)?,
            SortKey::Column(_) => {}
        }
    }
    Ok(needed)
}
