// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Bind one explicitly scoped, bounded neighbor query without exposing its
//! local variables to the outer pipeline.
use super::*;
use hawdb_cypher::{
    AstNode, MatchPattern, OrderDirection, OrderExpression, ReturnExpressionKind,
    ScalarExpressionKind,
};

pub(super) fn bind(
    scope: &Scope,
    import: &str,
    pattern: &MatchPattern,
    projection: &ProjectionClause,
    parameters: &BTreeMap<String, Value>,
) -> Result<(ProjectionExpression, String)> {
    let invalid = || {
        HawDBError::Semantic("CALL requires a bound node, a single MATCH, one aliased property, ORDER BY a property and LIMIT".into())
    };
    if !matches!(
        scope.0.get(import),
        Some(BindingType::Graph {
            kind: GraphEntityKind::Node,
            ..
        })
    ) || pattern.first.variable != import
        || pattern.first.anonymous
        || projection.distinct
        || projection.predicate.is_some()
        || projection.offset.is_some()
    {
        return Err(invalid());
    }
    let ([item], [order], Some(limit)) = (
        projection.items.as_slice(),
        projection.order_by.as_slice(),
        projection.limit.as_ref(),
    ) else {
        return Err(invalid());
    };
    let alias = item.alias.as_ref().ok_or_else(invalid)?;
    if scope.0.contains_key(alias) {
        return Err(HawDBError::Semantic(format!(
            "CALL output '{alias}' is already bound"
        )));
    }
    let ReturnExpressionKind::Value(value) = &item.expression.kind else {
        return Err(invalid());
    };
    if !matches!(value.kind, ScalarExpressionKind::Property { .. }) {
        return Err(invalid());
    }
    let key = match &order.expression {
        OrderExpression::Property { variable, property } => {
            AstNode::synthetic(ScalarExpressionKind::Property {
                variable: variable.clone(),
                property: property.clone(),
            })
        }
        OrderExpression::Column(name) if name == alias => value.clone(),
        _ => return Err(invalid()),
    };
    let limit = super::super::projection::bind_non_negative_usize(limit, parameters, "CALL LIMIT")?;
    let direction = match order.direction {
        OrderDirection::Asc => SortDirection::Asc,
        OrderDirection::Desc => SortDirection::Desc,
    };
    // Plan both fields together so projection pruning keeps the order key.
    let pair = AstNode::synthetic(ScalarExpressionKind::List(vec![key, value.clone()]));
    let mut expression = super::super::pattern_expression::plan_pattern_expression(
        &BTreeSet::from([import.to_owned()]),
        &BTreeSet::new(),
        super::super::pattern_expression::PatternParts {
            pattern,
            predicate: None,
            projection: Some(&pair),
        },
        parameters,
    )?;
    let ProjectionExpression::Pattern(program) = &mut expression else {
        return Err(invalid());
    };
    program.per_input_top = Some((direction, limit));
    Ok((expression, alias.clone()))
}
