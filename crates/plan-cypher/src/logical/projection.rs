// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

/// Name-membership view used by projection and expression planning so callers
/// backed by a [`super::pipeline::Scope`] can check visibility without cloning
/// variable names into temporary `BTreeSet<String>` sets.
pub(super) trait NameLookup {
    fn contains_name(&self, name: &str) -> bool;

    /// Materializes this view into `out` for rare downstream planners (such as
    /// pattern expressions) that still require an owned [`BTreeSet<String>`].
    fn insert_names_into(&self, out: &mut BTreeSet<String>);

    fn to_name_set(&self) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        self.insert_names_into(&mut out);
        out
    }
}

impl NameLookup for BTreeSet<String> {
    fn contains_name(&self, name: &str) -> bool {
        self.contains(name)
    }

    fn insert_names_into(&self, out: &mut BTreeSet<String>) {
        out.extend(self.iter().cloned());
    }
}

/// Stack-only [`NameLookup`] overlay adding one or two local names without
/// cloning the base set.
pub(super) struct WithExtra<'a, T: NameLookup + ?Sized> {
    base: &'a T,
    first: &'a str,
    second: Option<&'a str>,
}

impl<'a, T: NameLookup + ?Sized> WithExtra<'a, T> {
    pub(super) fn one(base: &'a T, first: &'a str) -> Self {
        Self {
            base,
            first,
            second: None,
        }
    }

    pub(super) fn two(base: &'a T, first: &'a str, second: &'a str) -> Self {
        Self {
            base,
            first,
            second: Some(second),
        }
    }
}

impl<T: NameLookup + ?Sized> NameLookup for WithExtra<'_, T> {
    fn contains_name(&self, name: &str) -> bool {
        name == self.first || self.second == Some(name) || self.base.contains_name(name)
    }

    fn insert_names_into(&self, out: &mut BTreeSet<String>) {
        self.base.insert_names_into(out);
        out.insert(self.first.to_string());
        if let Some(second) = self.second {
            out.insert(second.to_string());
        }
    }
}

pub(super) fn plan_comparison_op(op: CypherComparisonOp) -> ComparisonOp {
    match op {
        CypherComparisonOp::Lt => ComparisonOp::Lt,
        CypherComparisonOp::Lte => ComparisonOp::Lte,
        CypherComparisonOp::Gt => ComparisonOp::Gt,
        CypherComparisonOp::Gte => ComparisonOp::Gte,
    }
}

pub(super) fn plan_sort_items(
    scope: &dyn NameLookup,
    projection_names: &dyn NameLookup,
    items: &[OrderItem],
    parameters: &BTreeMap<String, Value>,
) -> Result<Vec<SortItem>> {
    items
        .iter()
        .map(|item| {
            let key = match &item.expression {
                OrderExpression::Property { variable, property } => {
                    let projected_property = format!("{variable}.{property}");
                    if projection_names.contains_name(&projected_property) {
                        return Ok(SortItem {
                            key: SortKey::Column(projected_property),
                            direction: match item.direction {
                                CypherOrderDirection::Asc => SortDirection::Asc,
                                CypherOrderDirection::Desc => SortDirection::Desc,
                            },
                        });
                    }
                    if projection_names.contains_name(variable) {
                        return Ok(SortItem {
                            key: SortKey::Expression(ProjectionExpression::ColumnProperty {
                                column: variable.clone(),
                                property: property.clone(),
                            }),
                            direction: match item.direction {
                                CypherOrderDirection::Asc => SortDirection::Asc,
                                CypherOrderDirection::Desc => SortDirection::Desc,
                            },
                        });
                    }
                    if !scope.contains_name(variable) {
                        return Err(HawDBError::Semantic(format!(
                            "unknown variable '{variable}' in order item"
                        )));
                    }
                    SortKey::Property {
                        variable: variable.clone(),
                        property: property.clone(),
                    }
                }
                OrderExpression::Id { variable } => {
                    if !scope.contains_name(variable) {
                        return Err(HawDBError::Semantic(format!(
                            "unknown variable '{variable}' in order item"
                        )));
                    }
                    SortKey::Id {
                        variable: variable.clone(),
                    }
                }
                OrderExpression::Value(expression) => SortKey::Expression(
                    plan_order_value_expression(scope, projection_names, expression, parameters)?,
                ),
                OrderExpression::Projection(expression) => {
                    // `bind_projection` resolves aggregate keys before it gets
                    // here; this guards any other caller.
                    if super::arithmetic::contains_aggregate(expression) {
                        return Err(HawDBError::Semantic(
                            "aggregate ORDER BY keys require a RETURN or WITH projection"
                                .to_string(),
                        ));
                    }
                    SortKey::Expression(super::arithmetic::bind_composed_expression(
                        scope,
                        projection_names,
                        expression,
                        parameters,
                    )?)
                }
                OrderExpression::Column(name) => {
                    if !projection_names.contains_name(name) {
                        return Err(HawDBError::Semantic(format!(
                            "unknown column '{name}' in order item"
                        )));
                    }
                    SortKey::Column(name.clone())
                }
            };
            let direction = match item.direction {
                CypherOrderDirection::Asc => SortDirection::Asc,
                CypherOrderDirection::Desc => SortDirection::Desc,
            };
            Ok(SortItem { key, direction })
        })
        .collect()
}

/// Resolves an aggregate `ORDER BY` key to the column its projection already
/// computes by matching the AST expression against the projected items and
/// returning that item's deduplicated output name. Ordering never introduces
/// an aggregate of its own and never collides on shared default names such as
/// `"case"`.
pub(super) fn plan_aggregate_sort_item(
    scope: &dyn NameLookup,
    columns: &dyn NameLookup,
    projection: (&[ReturnItem], &[String], &dyn NameLookup),
    item: &OrderItem,
    expression: &ReturnExpression,
    parameters: &BTreeMap<String, Value>,
) -> Result<SortItem> {
    let (items, output_names, projection_names) = projection;
    if let Some(index) = items
        .iter()
        .position(|projected| &projected.expression == expression)
        && let Some(name) = output_names.get(index)
        && projection_names.contains_name(name)
    {
        return Ok(SortItem {
            key: SortKey::Column(name.clone()),
            direction: match item.direction {
                CypherOrderDirection::Asc => SortDirection::Asc,
                CypherOrderDirection::Desc => SortDirection::Desc,
            },
        });
    }
    let returned = AstNode::synthetic(ReturnItemKind {
        expression: expression.clone(),
        alias: None,
    });
    let name = plan_return_items_with_columns(
        scope,
        columns,
        std::slice::from_ref(&returned),
        parameters,
    )?
    .names()
    .swap_remove(0);
    Err(HawDBError::Semantic(format!(
        "aggregate ORDER BY key '{name}' must also be projected by the RETURN or WITH"
    )))
}

pub(super) fn plan_order_value_expression(
    scope: &dyn NameLookup,
    projection_names: &dyn NameLookup,
    expression: &ScalarExpression,
    parameters: &BTreeMap<String, Value>,
) -> Result<ProjectionExpression> {
    if let AstNode {
        kind:
            ScalarExpressionKind::CasePropertyNotNullOrEq {
                variable,
                property,
                empty,
                non_empty,
                null_or_empty,
            },
        ..
    } = expression
    {
        let projected_property = format!("{variable}.{property}");
        if projection_names.contains_name(&projected_property) {
            return Ok(ProjectionExpression::ColumnValueCasePropertyNotNullOrEq {
                column: projected_property,
                empty: bind_value(empty, parameters)?,
                non_empty: bind_value(non_empty, parameters)?,
                null_or_empty: bind_value(null_or_empty, parameters)?,
            });
        }
    }
    if let AstNode {
        kind:
            ScalarExpressionKind::DefaultIfNull {
                variable,
                property,
                default,
            },
        ..
    } = expression
    {
        let projected_property = format!("{variable}.{property}");
        if projection_names.contains_name(&projected_property) {
            return Ok(ProjectionExpression::ColumnValueDefaultIfNull {
                column: projected_property,
                default: bind_value(default, parameters)?,
            });
        }
    }
    plan_scalar_expression_with_columns(scope, projection_names, expression, parameters)
}

pub(super) fn bind_pagination_value(
    expression: &ValueExpression,
    parameters: &BTreeMap<String, Value>,
    name: &str,
) -> Result<usize> {
    bind_non_negative_usize(expression, parameters, name)
}

pub(super) fn bind_non_negative_usize(
    expression: &ValueExpression,
    parameters: &BTreeMap<String, Value>,
    name: &str,
) -> Result<usize> {
    match bind_value(expression, parameters)? {
        Value::Int(value) if value >= 0 => Ok(value as usize),
        value => Err(HawDBError::Semantic(format!(
            "{name} must be a non-negative integer, got {value:?}"
        ))),
    }
}

fn bind_json_value_path(
    expression: &ValueExpression,
    parameters: &BTreeMap<String, Value>,
    function: &str,
) -> Result<String> {
    let Value::String(path) = bind_value(expression, parameters)? else {
        return Err(HawDBError::Semantic(format!(
            "{function} path must be a string"
        )));
    };
    let Some(fields) = path.strip_prefix("$.") else {
        return Err(HawDBError::Semantic(format!(
            "{function} path must start with $."
        )));
    };
    if path.len() > 256
        || fields.split('.').any(|field| {
            field.is_empty()
                || !field
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        })
    {
        return Err(HawDBError::Semantic(format!(
            "{function} path must contain bounded dotted field names"
        )));
    }
    Ok(path)
}

pub(super) fn bind_optional_f64(
    expression: &ValueExpression,
    parameters: &BTreeMap<String, Value>,
    name: &str,
) -> Result<f64> {
    match bind_value(expression, parameters)? {
        Value::Float(value) => Ok(value),
        Value::Int(value) => Ok(value as f64),
        value => Err(HawDBError::Semantic(format!(
            "{name} must be numeric, got {value:?}"
        ))),
    }
}

pub(super) fn bind_bool(
    expression: &ValueExpression,
    parameters: &BTreeMap<String, Value>,
    name: &str,
) -> Result<bool> {
    match bind_value(expression, parameters)? {
        Value::Bool(value) => Ok(value),
        value => Err(HawDBError::Semantic(format!(
            "{name} must be a boolean, got {value:?}"
        ))),
    }
}

pub(super) enum PlannedReturns {
    Projections(Vec<Projection>),
    Aggregations {
        group_keys: Vec<Projection>,
        items: Vec<Aggregation>,
    },
    AggregateProjection {
        group_keys: Vec<Projection>,
        items: Vec<Aggregation>,
        projections: Vec<Projection>,
    },
}

impl PlannedReturns {
    /// The grouping keys of an aggregating projection.
    pub(super) fn group_keys(&self) -> Option<&[Projection]> {
        match self {
            Self::Projections(_) => None,
            Self::Aggregations { group_keys, .. }
            | Self::AggregateProjection { group_keys, .. } => Some(group_keys),
        }
    }
}

impl PlannedReturns {
    pub(super) fn try_for_each_expression(
        &self,
        mut f: impl FnMut(&ProjectionExpression) -> Result<()>,
    ) -> Result<()> {
        match self {
            PlannedReturns::Projections(items) => {
                for item in items {
                    f(&item.expression)?;
                }
            }
            PlannedReturns::Aggregations { group_keys, items } => {
                for item in group_keys {
                    f(&item.expression)?;
                }
                for item in items {
                    if let AggregateTarget::Expression(expr) = &item.target {
                        f(expr)?;
                    }
                }
            }
            PlannedReturns::AggregateProjection {
                group_keys,
                items,
                projections,
            } => {
                for item in group_keys {
                    f(&item.expression)?;
                }
                for item in items {
                    if let AggregateTarget::Expression(expr) = &item.target {
                        f(expr)?;
                    }
                }
                for item in projections {
                    f(&item.expression)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn names_eq(&self, names: &[String]) -> bool {
        match self {
            PlannedReturns::Projections(items) => {
                items.len() == names.len()
                    && items
                        .iter()
                        .zip(names)
                        .all(|(item, name)| item.name == *name)
            }
            PlannedReturns::Aggregations { group_keys, items } => {
                group_keys.len().saturating_add(items.len()) == names.len()
                    && group_keys
                        .iter()
                        .map(|item| item.name.as_str())
                        .chain(items.iter().map(|item| item.name.as_str()))
                        .zip(names)
                        .all(|(actual, expected)| actual == expected)
            }
            PlannedReturns::AggregateProjection { projections, .. } => {
                projections.len() == names.len()
                    && projections
                        .iter()
                        .zip(names)
                        .all(|(item, name)| item.name == *name)
            }
        }
    }

    pub(super) fn names(&self) -> Vec<String> {
        match self {
            PlannedReturns::Projections(items) => {
                items.iter().map(|item| item.name.clone()).collect()
            }
            PlannedReturns::Aggregations { group_keys, items } => {
                let mut names = Vec::with_capacity(group_keys.len().saturating_add(items.len()));
                names.extend(group_keys.iter().map(|item| item.name.clone()));
                names.extend(items.iter().map(|item| item.name.clone()));
                names
            }
            PlannedReturns::AggregateProjection { projections, .. } => {
                projections.iter().map(|item| item.name.clone()).collect()
            }
        }
    }

    pub(super) fn into_logical(self, input: LogicalPlan) -> LogicalPlan {
        let ranked = match &self {
            Self::Aggregations { items, .. } | Self::AggregateProjection { items, .. } => items
                .iter()
                .any(|item| matches!(item.target, AggregateTarget::Ranked { .. })),
            Self::Projections(_) => false,
        };
        let input = if ranked {
            super::pipeline::normalize_ranked_input(input)
        } else {
            input
        };
        match self {
            PlannedReturns::Projections(items) => LogicalPlan::Project {
                items,
                input: Box::new(input),
            },
            PlannedReturns::Aggregations { group_keys, items } => LogicalPlan::Aggregate {
                group_keys,
                items,
                graph_keys: GraphGroupKeys::Values,
                input: Box::new(input),
            },
            PlannedReturns::AggregateProjection {
                group_keys,
                items,
                projections,
            } => LogicalPlan::Project {
                items: projections,
                input: Box::new(LogicalPlan::Aggregate {
                    group_keys,
                    items,
                    graph_keys: GraphGroupKeys::Values,
                    input: Box::new(input),
                }),
            },
        }
    }
}

pub(super) fn plan_set_node_properties_return_mode(
    updated_variable: &str,
    returns: &[ReturnItem],
    parameters: &BTreeMap<String, Value>,
) -> Result<SetNodePropertiesReturnMode> {
    if returns.len() == 1 {
        let item = &returns[0];
        match &item.expression.kind {
            ReturnExpressionKind::Aggregate(AggregateExpression::CountAll) => {
                return Ok(SetNodePropertiesReturnMode::Count {
                    name: item.alias.clone().unwrap_or_else(|| "count(*)".to_string()),
                });
            }
            ReturnExpressionKind::Aggregate(AggregateExpression::CountVariable {
                variable,
                distinct,
            }) if !distinct => {
                if variable != updated_variable {
                    return Err(HawDBError::Semantic(format!(
                        "SET RETURN count variable '{variable}' does not match updated variable '{}'",
                        updated_variable
                    )));
                }
                return Ok(SetNodePropertiesReturnMode::Count {
                    name: item
                        .alias
                        .clone()
                        .unwrap_or_else(|| format!("count({variable})")),
                });
            }
            _ => {}
        }
    }
    let scope = BTreeSet::from([updated_variable.to_string()]);
    let projections = returns
        .iter()
        .map(|item| plan_projection(&scope, item, parameters))
        .collect::<Result<Vec<_>>>()?;
    Ok(SetNodePropertiesReturnMode::Project(projections))
}

pub(super) fn plan_return_items_with_columns(
    scope: &dyn NameLookup,
    column_scope: &dyn NameLookup,
    items: &[ReturnItem],
    parameters: &BTreeMap<String, Value>,
) -> Result<PlannedReturns> {
    if items.iter().any(|item| {
        !matches!(
            item.expression.kind,
            ReturnExpressionKind::Value(_)
                | ReturnExpressionKind::Path(_)
                | ReturnExpressionKind::Aggregate(_)
        )
    }) {
        return super::arithmetic::plan_composed_returns(scope, column_scope, items, parameters);
    }
    let has_aggregate = items.iter().any(|item| {
        matches!(
            item.expression,
            AstNode {
                kind: ReturnExpressionKind::Aggregate(_),
                ..
            }
        )
    });
    if has_aggregate {
        let mut group_keys = Vec::new();
        let mut aggregations = Vec::new();
        for item in items {
            match &item.expression.kind {
                ReturnExpressionKind::Aggregate(_) => {
                    aggregations.push(plan_aggregation_with_columns(
                        scope,
                        column_scope,
                        item,
                        parameters,
                    )?);
                }
                ReturnExpressionKind::Value(_) | ReturnExpressionKind::Path(_) => {
                    group_keys.push(plan_projection_with_columns(
                        scope,
                        column_scope,
                        item,
                        parameters,
                    )?);
                }
                _ => unreachable!("composed return items handled above"),
            }
        }
        Ok(PlannedReturns::Aggregations {
            group_keys,
            items: aggregations,
        })
    } else {
        items
            .iter()
            .map(|item| plan_projection_with_columns(scope, column_scope, item, parameters))
            .collect::<Result<Vec<_>>>()
            .map(PlannedReturns::Projections)
    }
}

pub(super) fn plan_projection(
    scope: &BTreeSet<String>,
    item: &ReturnItem,
    parameters: &BTreeMap<String, Value>,
) -> Result<Projection> {
    plan_projection_with_columns(scope, &BTreeSet::new(), item, parameters)
}

pub(super) fn plan_projection_with_columns(
    scope: &dyn NameLookup,
    column_scope: &dyn NameLookup,
    item: &ReturnItem,
    parameters: &BTreeMap<String, Value>,
) -> Result<Projection> {
    let value = match &item.expression.kind {
        ReturnExpressionKind::Value(value) => value,
        ReturnExpressionKind::Path(path) => {
            let (expression, name) = plan_path_function(column_scope, path)?;
            return Ok(Projection {
                expression,
                name: item.alias.clone().unwrap_or(name),
            });
        }
        _ => {
            return Err(HawDBError::Semantic(
                "expected projection return item".to_string(),
            ))
        }
    };
    let need_name = item.alias.is_none();
    let (expression, default_name) = match &value.kind {
        ScalarExpressionKind::Path(path) => plan_path_function(column_scope, path)?,
        ScalarExpressionKind::Variable(variable) => {
            if column_scope.contains_name(variable) {
                return Ok(Projection {
                    expression: ProjectionExpression::Column(variable.clone()),
                    name: item.alias.clone().unwrap_or_else(|| variable.clone()),
                });
            }
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::Variable {
                    variable: variable.clone(),
                },
                if need_name {
                    variable.clone()
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::Property { variable, property } => {
            if column_scope.contains_name(variable) {
                return Ok(Projection {
                    expression: ProjectionExpression::ColumnProperty {
                        column: variable.clone(),
                        property: property.clone(),
                    },
                    name: item
                        .alias
                        .clone()
                        .unwrap_or_else(|| format!("{variable}.{property}")),
                });
            }
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::Property {
                    variable: variable.clone(),
                    property: property.clone(),
                },
                if need_name {
                    format!("{variable}.{property}")
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::Id(variable) => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::Id {
                    variable: variable.clone(),
                },
                if need_name {
                    format!("id({variable})")
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::RelationshipType(variable) => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::RelationshipType {
                    variable: variable.clone(),
                },
                if need_name {
                    format!("label({variable})")
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::Label { function, variable } => (
            plan_label(scope, *function, variable)?,
            if need_name {
                format!("{}({variable})", function.function_name())
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::Value(value) => (
            ProjectionExpression::Literal(bind_value(value, parameters)?),
            if need_name {
                "literal".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::Coalesce(expressions) => (
            ProjectionExpression::Coalesce(
                expressions
                    .iter()
                    .map(|expression| {
                        plan_scalar_expression_with_columns(
                            scope,
                            column_scope,
                            expression,
                            parameters,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?,
            ),
            if need_name {
                "coalesce".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::JsonString {
            expression,
            path,
            null_on_error,
        } => {
            let (label, name) = if *null_on_error {
                ("TRY_JSON_STRING", "try_json_string")
            } else {
                ("JSON_STRING", "json_string")
            };
            (
                ProjectionExpression::JsonString {
                    expression: Box::new(plan_scalar_expression_with_columns(
                        scope,
                        column_scope,
                        expression,
                        parameters,
                    )?),
                    path: bind_json_value_path(path, parameters, label)?,
                    null_on_error: *null_on_error,
                },
                if need_name {
                    name.to_string()
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::JsonValue {
            expression,
            path,
            null_on_non_scalar,
            null_on_error,
        } => {
            let (label, name) = if *null_on_error {
                ("TRY_JSON_VALUE", "try_json_value")
            } else {
                ("JSON_VALUE", "json_value")
            };
            (
                ProjectionExpression::JsonValue {
                    expression: Box::new(plan_scalar_expression_with_columns(
                        scope,
                        column_scope,
                        expression,
                        parameters,
                    )?),
                    path: bind_json_value_path(path, parameters, label)?,
                    null_on_non_scalar: *null_on_non_scalar,
                    null_on_error: *null_on_error,
                },
                if need_name {
                    name.to_string()
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::Left { expression, length } => (
            ProjectionExpression::Left {
                expression: Box::new(plan_scalar_expression_with_columns(
                    scope,
                    column_scope,
                    expression,
                    parameters,
                )?),
                length: bind_non_negative_usize(length, parameters, "LEFT length")?,
            },
            if need_name {
                "left".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::VectorDistance {
            metric,
            left,
            right,
        } => (
            ProjectionExpression::VectorDistance {
                metric: *metric,
                left: Box::new(plan_scalar_expression_with_columns(
                    scope,
                    column_scope,
                    left,
                    parameters,
                )?),
                right: Box::new(plan_scalar_expression_with_columns(
                    scope,
                    column_scope,
                    right,
                    parameters,
                )?),
            },
            if need_name {
                metric.function_name().to_owned()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::Lower(expression) => (
            ProjectionExpression::Lower(Box::new(plan_scalar_expression_with_columns(
                scope,
                column_scope,
                expression,
                parameters,
            )?)),
            if need_name {
                "lower".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::DatePart {
            part,
            variable,
            property,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::DatePart {
                    part: plan_date_part(part)?,
                    variable: variable.clone(),
                    property: property.clone(),
                },
                if need_name {
                    format!("date_part({part}, {variable}.{property})")
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::DefaultIfNullOrEq {
            variable,
            property,
            empty,
            default,
        } => {
            if column_scope.contains_name(variable) {
                return Ok(Projection {
                    expression: ProjectionExpression::ColumnDefaultIfNullOrEq {
                        column: variable.clone(),
                        property: property.clone(),
                        empty: bind_value(empty, parameters)?,
                        default: bind_value(default, parameters)?,
                    },
                    name: item.alias.clone().unwrap_or_else(|| property.clone()),
                });
            }
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::DefaultIfNullOrEq {
                    variable: variable.clone(),
                    property: property.clone(),
                    empty: bind_value(empty, parameters)?,
                    default: bind_value(default, parameters)?,
                },
                if need_name {
                    property.clone()
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::DefaultIfNull {
            variable,
            property,
            default,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::DefaultIfNull {
                    variable: variable.clone(),
                    property: property.clone(),
                    default: bind_value(default, parameters)?,
                },
                if need_name {
                    property.clone()
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::CasePropertyNotNullOrEq {
            variable,
            property,
            empty,
            non_empty,
            null_or_empty,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::CasePropertyNotNullOrEq {
                    variable: variable.clone(),
                    property: property.clone(),
                    empty: bind_value(empty, parameters)?,
                    non_empty: bind_value(non_empty, parameters)?,
                    null_or_empty: bind_value(null_or_empty, parameters)?,
                },
                if need_name {
                    "case".to_string()
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::CasePropertyEqualsRank {
            variable,
            property,
            branches,
            default,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::CasePropertyEqualsRank {
                    variable: variable.clone(),
                    property: property.clone(),
                    branches: bind_value_pairs(branches, parameters)?,
                    default: bind_value(default, parameters)?,
                },
                if need_name {
                    "case".to_string()
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::CaseLowerPropertyDefault {
            variable,
            property,
            default,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::CaseLowerPropertyDefault {
                    variable: variable.clone(),
                    property: property.clone(),
                    default: bind_value(default, parameters)?,
                },
                if need_name {
                    "case".to_string()
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::CaseCoalesceDifferenceFloorZero { variable, terms } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                ProjectionExpression::CaseCoalesceDifferenceFloorZero {
                    variable: variable.clone(),
                    terms: bind_coalesce_difference_terms(terms, parameters)?,
                },
                if need_name {
                    "case".to_string()
                } else {
                    String::new()
                },
            )
        }
        ScalarExpressionKind::Case { .. }
        | ScalarExpressionKind::Binary { .. }
        | ScalarExpressionKind::Not(_)
        | ScalarExpressionKind::IsNull { .. } => (
            plan_case_scalar(scope, column_scope, value, parameters, true)?,
            if need_name {
                "case".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::ListFunction { function, .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                function.function_name().to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::StringFunction { function, .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                function.function_name().to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::List(_) => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                "list".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::ListComprehension { .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                "list_comprehension".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::ListQuantifier { quantifier, .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                quantifier.function_name().to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::NumericFunction { function, .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                function.function_name().to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::Reduce { .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                "reduce".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::RelationshipEndpoint { endpoint, variable } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                format!("{}({variable})", endpoint.function_name())
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::ListIndex { .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                "list_index".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::Conversion { function, .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                function.function_name().to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::ListSlice { .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                "list_slice".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::TemporalFunction { function, .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                function.function_name()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::PropertyAccess { .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                property_access_name(value)
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::MapLiteral(_) => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                "map".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::PatternPredicate(_) => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                "pattern".to_string()
            } else {
                String::new()
            },
        ),
        ScalarExpressionKind::PatternComprehension { .. } => (
            plan_scalar_expression_with_columns(scope, column_scope, value, parameters)?,
            if need_name {
                "pattern_comprehension".to_string()
            } else {
                String::new()
            },
        ),
    };
    Ok(Projection {
        expression,
        name: item.alias.clone().unwrap_or(default_name),
    })
}

pub(super) fn bind_relationship_set_value(
    value: &hawdb_cypher::SetValueExpression,
    parameters: &BTreeMap<String, Value>,
) -> Result<Value> {
    match value {
        hawdb_cypher::SetValueExpression::Value(value) => bind_value(value, parameters),
        hawdb_cypher::SetValueExpression::Property { .. } => Err(HawDBError::Semantic(
            "relationship property reference SET is only supported by relationship-copy MERGE"
                .to_string(),
        )),
        hawdb_cypher::SetValueExpression::PropertyAdd { .. }
        | hawdb_cypher::SetValueExpression::CoalesceProperty { .. }
        | hawdb_cypher::SetValueExpression::DecrementFloorZero { .. }
        | hawdb_cypher::SetValueExpression::PreserveNewerExisting { .. }
        | hawdb_cypher::SetValueExpression::PreserveOlderExisting { .. }
        | hawdb_cypher::SetValueExpression::CoalescePropertyAdd { .. } => {
            Err(HawDBError::Semantic(
                "relationship property increment SET is not supported".to_string(),
            ))
        }
        hawdb_cypher::SetValueExpression::Expression(_) => Err(expression_set_unsupported()),
    }
}

/// General SET expressions are evaluated over the rows of `MATCH ... SET`;
/// the fixed-form SET of other clauses accepts no other value.
fn expression_set_unsupported() -> HawDBError {
    HawDBError::Semantic(
        "this SET accepts only literals, parameters and fixed property updates; general SET expressions require MATCH ... SET".to_string(),
    )
}

pub(super) fn plan_set_value(
    set: &hawdb_cypher::SetProperty,
    parameters: &BTreeMap<String, Value>,
) -> Result<SetValue> {
    match &set.value {
        hawdb_cypher::SetValueExpression::Value(value) => {
            Ok(SetValue::Value(bind_value(value, parameters)?))
        }
        hawdb_cypher::SetValueExpression::Expression(_) => Err(expression_set_unsupported()),
        hawdb_cypher::SetValueExpression::Property { .. } => Err(HawDBError::Semantic(
            "property reference SET is only supported by relationship-copy MERGE".to_string(),
        )),
        hawdb_cypher::SetValueExpression::CoalesceProperty {
            variable,
            property,
            default,
        } => {
            if variable != &set.variable || property != &set.property {
                return Err(HawDBError::Semantic(
                    "COALESCE property SET must read the same variable property it writes"
                        .to_string(),
                ));
            }
            Ok(SetValue::Coalesce {
                property: property.clone(),
                default: bind_value(default, parameters)?,
            })
        }
        hawdb_cypher::SetValueExpression::PropertyAdd {
            variable,
            property,
            value,
        } => {
            if variable != &set.variable || property != &set.property {
                return Err(HawDBError::Semantic(
                    "property increment SET must read the same variable property it writes"
                        .to_string(),
                ));
            }
            let amount = bind_value(value, parameters)?;
            let Value::Int(amount) = amount else {
                return Err(HawDBError::Semantic(
                    "property increment SET requires an integer increment".to_string(),
                ));
            };
            Ok(SetValue::AddInt {
                property: property.clone(),
                amount,
            })
        }
        hawdb_cypher::SetValueExpression::DecrementFloorZero { variable, property } => {
            if variable != &set.variable || property != &set.property {
                return Err(HawDBError::Semantic(
                    "CASE decrement SET must read the same variable property it writes".to_string(),
                ));
            }
            Ok(SetValue::DecrementFloorZero {
                property: property.clone(),
            })
        }
        hawdb_cypher::SetValueExpression::PreserveNewerExisting {
            variable,
            property,
            incoming,
            preserve,
        } => {
            if variable != &set.variable || property != &set.property {
                return Err(HawDBError::Semantic(
                    "CASE preserve SET must read the same variable property it writes".to_string(),
                ));
            }
            let preserve = bind_value(preserve, parameters)?;
            let Value::Bool(preserve) = preserve else {
                return Err(HawDBError::Semantic(
                    "CASE preserve SET requires a boolean preserve flag".to_string(),
                ));
            };
            Ok(SetValue::PreserveNewerExisting {
                property: property.clone(),
                incoming: bind_value(incoming, parameters)?,
                preserve,
            })
        }
        hawdb_cypher::SetValueExpression::PreserveOlderExisting {
            variable,
            property,
            incoming,
            preserve,
        } => {
            if variable != &set.variable || property != &set.property {
                return Err(HawDBError::Semantic(
                    "CASE preserve SET must read the same variable property it writes".to_string(),
                ));
            }
            let preserve = bind_value(preserve, parameters)?;
            let Value::Bool(preserve) = preserve else {
                return Err(HawDBError::Semantic(
                    "CASE preserve SET requires a boolean preserve flag".to_string(),
                ));
            };
            Ok(SetValue::PreserveOlderExisting {
                property: property.clone(),
                incoming: bind_value(incoming, parameters)?,
                preserve,
            })
        }
        hawdb_cypher::SetValueExpression::CoalescePropertyAdd {
            variable,
            property,
            default,
            value,
        } => {
            if variable != &set.variable || property != &set.property {
                return Err(HawDBError::Semantic(
                    "property increment SET must read the same variable property it writes"
                        .to_string(),
                ));
            }
            let default = bind_value(default, parameters)?;
            if default != Value::Int(0) {
                return Err(HawDBError::Semantic(
                    "COALESCE property increment SET only supports integer zero defaults"
                        .to_string(),
                ));
            }
            let amount = bind_value(value, parameters)?;
            let Value::Int(amount) = amount else {
                return Err(HawDBError::Semantic(
                    "property increment SET requires an integer increment".to_string(),
                ));
            };
            Ok(SetValue::AddInt {
                property: property.clone(),
                amount,
            })
        }
    }
}

pub(super) fn plan_aggregation_with_columns(
    scope: &dyn NameLookup,
    columns: &dyn NameLookup,
    item: &ReturnItem,
    parameters: &BTreeMap<String, Value>,
) -> Result<Aggregation> {
    let aggregate = match &item.expression.kind {
        ReturnExpressionKind::Aggregate(aggregate) => aggregate,
        _ => return plan_aggregation(scope, item),
    };
    if let AggregateExpression::Expression {
        function,
        distinct,
        argument,
    } = aggregate
    {
        return plan_expression_aggregation(
            scope, columns, item, *function, *distinct, argument, parameters,
        );
    }
    let direct = match aggregate {
        AggregateExpression::MaxVariable { variable } => {
            if !columns.contains_name(variable) {
                return Err(HawDBError::Semantic(
                    "MAX without a property requires a scalar column".into(),
                ));
            }
            Some((
                AggregateFunction::Max,
                AggregateTarget::Column(variable.clone()),
            ))
        }
        AggregateExpression::CollectTop {
            document_id,
            score,
            limit,
        } => {
            if !columns.contains_name(document_id) || !columns.contains_name(score) {
                return Err(HawDBError::Semantic(
                    "collect_top requires document ID and score scalar columns".into(),
                ));
            }
            let limit = bind_non_negative_usize(limit, parameters, "collect_top evidence limit")?;
            if limit == 0 {
                return Err(HawDBError::Semantic(
                    "collect_top evidence limit must be positive".into(),
                ));
            }
            Some((
                AggregateFunction::Collect,
                AggregateTarget::Ranked {
                    document_id: document_id.clone(),
                    score: score.clone(),
                    limit,
                },
            ))
        }
        _ => None,
    };
    if let Some((function, target)) = direct {
        let name = item
            .alias
            .clone()
            .unwrap_or_else(|| default_aggregation_name(function, &target, false));
        return Ok(Aggregation {
            function,
            target,
            distinct: false,
            name,
        });
    }
    let variable = match aggregate {
        AggregateExpression::MaxVariable { .. }
        | AggregateExpression::CollectTop { .. }
        | AggregateExpression::Expression { .. } => {
            unreachable!("scalar and expression aggregates bound above")
        }
        AggregateExpression::CountAll => return plan_aggregation(scope, item),
        AggregateExpression::CountVariable { variable, .. }
        | AggregateExpression::CollectVariable { variable, .. }
        | AggregateExpression::CountProperty { variable, .. }
        | AggregateExpression::CollectProperty { variable, .. }
        | AggregateExpression::MinProperty { variable, .. }
        | AggregateExpression::MaxProperty { variable, .. }
        | AggregateExpression::AvgProperty { variable, .. } => variable,
    };
    if !columns.contains_name(variable) {
        return plan_aggregation(scope, item);
    }
    let scope = WithExtra::one(scope, variable);
    let mut result = plan_aggregation(&scope, item)?;
    result.target = match result.target {
        AggregateTarget::Variable(column) => AggregateTarget::Column(column),
        AggregateTarget::Property { variable, property } => AggregateTarget::ColumnProperty {
            column: variable,
            property,
        },
        other => other,
    };
    Ok(result)
}

/// Plans an aggregate over a general argument expression. Plain variable and
/// property arguments reuse the direct targets; any other aggregate-free
/// argument is evaluated per input row by the aggregate operator itself.
fn plan_expression_aggregation(
    scope: &dyn NameLookup,
    columns: &dyn NameLookup,
    item: &ReturnItem,
    function: AggregateFunctionName,
    distinct: bool,
    argument: &ReturnExpression,
    parameters: &BTreeMap<String, Value>,
) -> Result<Aggregation> {
    let function = match function {
        AggregateFunctionName::Count => AggregateFunction::Count,
        AggregateFunctionName::Sum => AggregateFunction::Sum,
        AggregateFunctionName::Min => AggregateFunction::Min,
        AggregateFunctionName::Max => AggregateFunction::Max,
        AggregateFunctionName::Avg => AggregateFunction::Avg,
        AggregateFunctionName::Collect => AggregateFunction::Collect,
    };
    let (expression, argument_name) =
        super::arithmetic::bind_aggregate_argument(scope, columns, argument, parameters)?;
    let argument_name = match &argument.kind {
        ReturnExpressionKind::Arithmetic { .. } => argument_name
            .strip_prefix('(')
            .and_then(|name| name.strip_suffix(')'))
            .map(str::to_string)
            .unwrap_or(argument_name),
        _ => argument_name,
    };
    let target = match expression {
        ProjectionExpression::Column(column) => AggregateTarget::Column(column),
        ProjectionExpression::ColumnProperty { column, property } => {
            AggregateTarget::ColumnProperty { column, property }
        }
        ProjectionExpression::Property { variable, property } => {
            AggregateTarget::Property { variable, property }
        }
        expression => AggregateTarget::Expression(expression),
    };
    let name = item.alias.clone().unwrap_or_else(|| {
        format!(
            "{}({}{argument_name})",
            function.as_str(),
            if distinct { "DISTINCT " } else { "" }
        )
    });
    Ok(Aggregation {
        function,
        target,
        distinct,
        name,
    })
}

pub(super) fn plan_aggregation(scope: &dyn NameLookup, item: &ReturnItem) -> Result<Aggregation> {
    let AstNode {
        kind: ReturnExpressionKind::Aggregate(value),
        ..
    } = &item.expression
    else {
        return Err(HawDBError::Semantic(
            "expected aggregate return item".to_string(),
        ));
    };
    let (function, target, distinct) = match value {
        AggregateExpression::MaxVariable { .. }
        | AggregateExpression::CollectTop { .. }
        | AggregateExpression::Expression { .. } => {
            return Err(HawDBError::Semantic(
                "scalar aggregate requires column-aware binding".into(),
            ));
        }
        AggregateExpression::CountAll => (AggregateFunction::Count, AggregateTarget::All, false),
        AggregateExpression::CountVariable { variable, distinct } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                AggregateFunction::Count,
                AggregateTarget::Variable(variable.clone()),
                *distinct,
            )
        }
        AggregateExpression::CountProperty {
            variable,
            property,
            distinct,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                AggregateFunction::Count,
                AggregateTarget::Property {
                    variable: variable.clone(),
                    property: property.clone(),
                },
                *distinct,
            )
        }
        AggregateExpression::CollectProperty {
            variable,
            property,
            distinct,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                AggregateFunction::Collect,
                AggregateTarget::Property {
                    variable: variable.clone(),
                    property: property.clone(),
                },
                *distinct,
            )
        }
        AggregateExpression::CollectVariable { variable, distinct } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                AggregateFunction::Collect,
                AggregateTarget::Variable(variable.clone()),
                *distinct,
            )
        }
        AggregateExpression::MinProperty { variable, property } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                AggregateFunction::Min,
                AggregateTarget::Property {
                    variable: variable.clone(),
                    property: property.clone(),
                },
                false,
            )
        }
        AggregateExpression::MaxProperty { variable, property } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                AggregateFunction::Max,
                AggregateTarget::Property {
                    variable: variable.clone(),
                    property: property.clone(),
                },
                false,
            )
        }
        AggregateExpression::AvgProperty { variable, property } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            (
                AggregateFunction::Avg,
                AggregateTarget::Property {
                    variable: variable.clone(),
                    property: property.clone(),
                },
                false,
            )
        }
    };
    let name = item
        .alias
        .clone()
        .unwrap_or_else(|| default_aggregation_name(function, &target, distinct));
    Ok(Aggregation {
        function,
        target,
        distinct,
        name,
    })
}

pub(super) fn plan_scalar_expression(
    scope: &BTreeSet<String>,
    expression: &ScalarExpression,
    parameters: &BTreeMap<String, Value>,
) -> Result<ProjectionExpression> {
    plan_scalar_expression_with_columns(scope, &BTreeSet::new(), expression, parameters)
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
pub(super) fn plan_scalar_expression_with_columns(
    scope: &dyn NameLookup,
    column_scope: &dyn NameLookup,
    expression: &ScalarExpression,
    parameters: &BTreeMap<String, Value>,
) -> Result<ProjectionExpression> {
    match &expression.kind {
        ScalarExpressionKind::Variable(variable) => {
            if column_scope.contains_name(variable) {
                return Ok(ProjectionExpression::Column(variable.clone()));
            }
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            Ok(ProjectionExpression::Variable {
                variable: variable.clone(),
            })
        }
        ScalarExpressionKind::Property { variable, property } => {
            if column_scope.contains_name(variable) {
                return Ok(ProjectionExpression::ColumnProperty {
                    column: variable.clone(),
                    property: property.clone(),
                });
            }
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            Ok(ProjectionExpression::Property {
                variable: variable.clone(),
                property: property.clone(),
            })
        }
        ScalarExpressionKind::Id(variable) => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            Ok(ProjectionExpression::Id {
                variable: variable.clone(),
            })
        }
        ScalarExpressionKind::RelationshipType(variable) => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            Ok(ProjectionExpression::RelationshipType {
                variable: variable.clone(),
            })
        }
        ScalarExpressionKind::Label { function, variable } => {
            plan_label(scope, *function, variable)
        }
        ScalarExpressionKind::Value(value) => Ok(ProjectionExpression::Literal(bind_value(
            value, parameters,
        )?)),
        ScalarExpressionKind::Coalesce(expressions) => Ok(ProjectionExpression::Coalesce(
            expressions
                .iter()
                .map(|expression| {
                    plan_scalar_expression_with_columns(scope, column_scope, expression, parameters)
                })
                .collect::<Result<Vec<_>>>()?,
        )),
        ScalarExpressionKind::JsonString {
            expression,
            path,
            null_on_error,
        } => Ok(ProjectionExpression::JsonString {
            expression: Box::new(plan_scalar_expression_with_columns(
                scope,
                column_scope,
                expression,
                parameters,
            )?),
            path: bind_json_value_path(
                path,
                parameters,
                if *null_on_error {
                    "TRY_JSON_STRING"
                } else {
                    "JSON_STRING"
                },
            )?,
            null_on_error: *null_on_error,
        }),
        ScalarExpressionKind::JsonValue {
            expression,
            path,
            null_on_non_scalar,
            null_on_error,
        } => Ok(ProjectionExpression::JsonValue {
            expression: Box::new(plan_scalar_expression_with_columns(
                scope,
                column_scope,
                expression,
                parameters,
            )?),
            path: bind_json_value_path(
                path,
                parameters,
                if *null_on_error {
                    "TRY_JSON_VALUE"
                } else {
                    "JSON_VALUE"
                },
            )?,
            null_on_non_scalar: *null_on_non_scalar,
            null_on_error: *null_on_error,
        }),
        ScalarExpressionKind::Left { expression, length } => Ok(ProjectionExpression::Left {
            expression: Box::new(plan_scalar_expression_with_columns(
                scope,
                column_scope,
                expression,
                parameters,
            )?),
            length: bind_non_negative_usize(length, parameters, "LEFT length")?,
        }),
        ScalarExpressionKind::VectorDistance {
            metric,
            left,
            right,
        } => Ok(ProjectionExpression::VectorDistance {
            metric: *metric,
            left: Box::new(plan_scalar_expression_with_columns(
                scope,
                column_scope,
                left,
                parameters,
            )?),
            right: Box::new(plan_scalar_expression_with_columns(
                scope,
                column_scope,
                right,
                parameters,
            )?),
        }),
        ScalarExpressionKind::Lower(expression) => Ok(ProjectionExpression::Lower(Box::new(
            plan_scalar_expression_with_columns(scope, column_scope, expression, parameters)?,
        ))),
        ScalarExpressionKind::Path(path) => {
            plan_path_function(column_scope, path).map(|(expression, _)| expression)
        }
        ScalarExpressionKind::DatePart {
            part,
            variable,
            property,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in expression"
                )));
            }
            Ok(ProjectionExpression::DatePart {
                part: plan_date_part(part)?,
                variable: variable.clone(),
                property: property.clone(),
            })
        }
        ScalarExpressionKind::DefaultIfNullOrEq {
            variable,
            property,
            empty,
            default,
        } => {
            if column_scope.contains_name(variable) {
                return Ok(ProjectionExpression::ColumnDefaultIfNullOrEq {
                    column: variable.clone(),
                    property: property.clone(),
                    empty: bind_value(empty, parameters)?,
                    default: bind_value(default, parameters)?,
                });
            }
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in expression"
                )));
            }
            Ok(ProjectionExpression::DefaultIfNullOrEq {
                variable: variable.clone(),
                property: property.clone(),
                empty: bind_value(empty, parameters)?,
                default: bind_value(default, parameters)?,
            })
        }
        ScalarExpressionKind::DefaultIfNull {
            variable,
            property,
            default,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in expression"
                )));
            }
            Ok(ProjectionExpression::DefaultIfNull {
                variable: variable.clone(),
                property: property.clone(),
                default: bind_value(default, parameters)?,
            })
        }
        ScalarExpressionKind::CasePropertyNotNullOrEq {
            variable,
            property,
            empty,
            non_empty,
            null_or_empty,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in expression"
                )));
            }
            Ok(ProjectionExpression::CasePropertyNotNullOrEq {
                variable: variable.clone(),
                property: property.clone(),
                empty: bind_value(empty, parameters)?,
                non_empty: bind_value(non_empty, parameters)?,
                null_or_empty: bind_value(null_or_empty, parameters)?,
            })
        }
        ScalarExpressionKind::CasePropertyEqualsRank {
            variable,
            property,
            branches,
            default,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in expression"
                )));
            }
            Ok(ProjectionExpression::CasePropertyEqualsRank {
                variable: variable.clone(),
                property: property.clone(),
                branches: bind_value_pairs(branches, parameters)?,
                default: bind_value(default, parameters)?,
            })
        }
        ScalarExpressionKind::CaseLowerPropertyDefault {
            variable,
            property,
            default,
        } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in expression"
                )));
            }
            Ok(ProjectionExpression::CaseLowerPropertyDefault {
                variable: variable.clone(),
                property: property.clone(),
                default: bind_value(default, parameters)?,
            })
        }
        ScalarExpressionKind::CaseCoalesceDifferenceFloorZero { variable, terms } => {
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in expression"
                )));
            }
            Ok(ProjectionExpression::CaseCoalesceDifferenceFloorZero {
                variable: variable.clone(),
                terms: bind_coalesce_difference_terms(terms, parameters)?,
            })
        }
        ScalarExpressionKind::Case { .. }
        | ScalarExpressionKind::Binary { .. }
        | ScalarExpressionKind::Not(_)
        | ScalarExpressionKind::IsNull { .. } => {
            plan_case_scalar(scope, column_scope, expression, parameters, false)
        }
        ScalarExpressionKind::List(elements) => Ok(ProjectionExpression::List(
            elements
                .iter()
                .map(|element| {
                    plan_scalar_expression_with_columns(scope, column_scope, element, parameters)
                })
                .collect::<Result<Vec<_>>>()?,
        )),
        ScalarExpressionKind::ListFunction {
            function,
            arguments,
        } => Ok(ProjectionExpression::ListFunction {
            function: *function,
            arguments: arguments
                .iter()
                .map(|argument| {
                    plan_scalar_expression_with_columns(scope, column_scope, argument, parameters)
                })
                .collect::<Result<Vec<_>>>()?,
        }),
        ScalarExpressionKind::StringFunction {
            function,
            arguments,
        } => {
            let arguments = arguments
                .iter()
                .map(|argument| {
                    plan_scalar_expression_with_columns(scope, column_scope, argument, parameters)
                })
                .collect::<Result<Vec<_>>>()?;
            let pattern = match (function, arguments.get(1)) {
                (
                    hawdb_core::StringFunction::RegexpReplace,
                    Some(ProjectionExpression::Literal(Value::String(source))),
                ) => Some(Box::new(ValidatedRegex::new(source.clone())?)),
                _ => None,
            };
            Ok(ProjectionExpression::StringFunction {
                function: *function,
                arguments,
                pattern,
            })
        }
        ScalarExpressionKind::ListComprehension {
            variable,
            list,
            predicate,
            projection,
        } => plan_list_comprehension(
            scope,
            column_scope,
            ListComprehensionParts {
                variable,
                list,
                predicate: predicate.as_deref(),
                projection: projection.as_deref(),
            },
            parameters,
        ),
        ScalarExpressionKind::ListQuantifier {
            quantifier,
            variable,
            list,
            predicate,
        } => plan_list_quantifier(
            scope,
            column_scope,
            *quantifier,
            variable,
            list,
            predicate,
            parameters,
        ),
        ScalarExpressionKind::NumericFunction { function, argument } => {
            Ok(ProjectionExpression::NumericFunction {
                function: *function,
                argument: Box::new(plan_scalar_expression_with_columns(
                    scope,
                    column_scope,
                    argument,
                    parameters,
                )?),
            })
        }
        ScalarExpressionKind::Reduce {
            accumulator,
            initial,
            variable,
            list,
            expression,
        } => plan_reduce(
            scope,
            column_scope,
            ReduceParts {
                accumulator,
                initial,
                variable,
                list,
                expression,
            },
            parameters,
        ),
        ScalarExpressionKind::RelationshipEndpoint { endpoint, variable } => {
            if column_scope.contains_name(variable) {
                // A relationship value, such as an element of
                // `relationships(p)`, records the ids of its endpoints.
                return Ok(ProjectionExpression::RelationshipValueEndpoint {
                    endpoint: *endpoint,
                    relationship: Box::new(ProjectionExpression::Column(variable.clone())),
                    visibility: None,
                });
            }
            if !scope.contains_name(variable) {
                return Err(HawDBError::Semantic(format!(
                    "unknown variable '{variable}' in return item"
                )));
            }
            // The binding pattern step is resolved once the plan is built.
            Ok(ProjectionExpression::RelationshipEndpoint {
                endpoint: *endpoint,
                variable: variable.clone(),
                endpoints: None,
            })
        }
        ScalarExpressionKind::Conversion { function, argument } => {
            Ok(ProjectionExpression::Conversion {
                function: *function,
                argument: Box::new(plan_scalar_expression_with_columns(
                    scope,
                    column_scope,
                    argument,
                    parameters,
                )?),
            })
        }
        ScalarExpressionKind::ListIndex { list, index } => Ok(ProjectionExpression::ListIndex {
            list: Box::new(plan_scalar_expression_with_columns(
                scope,
                column_scope,
                list,
                parameters,
            )?),
            index: Box::new(plan_scalar_expression_with_columns(
                scope,
                column_scope,
                index,
                parameters,
            )?),
        }),
        ScalarExpressionKind::ListSlice { list, start, end } => {
            let bind = |expression: &ScalarExpression| {
                plan_scalar_expression_with_columns(scope, column_scope, expression, parameters)
                    .map(Box::new)
            };
            Ok(ProjectionExpression::ListSlice {
                list: bind(list)?,
                start: start.as_deref().map(bind).transpose()?,
                end: end.as_deref().map(bind).transpose()?,
            })
        }
        ScalarExpressionKind::TemporalFunction {
            function,
            arguments,
        } => {
            if function.reads_clock(arguments.len()) {
                // `date()`, `datetime()`, ...: one statement clock, bound now.
                return hawdb_core::temporal::evaluate(
                    *function,
                    &[],
                    hawdb_core::temporal::statement_now(),
                )
                .map(ProjectionExpression::Literal)
                .map_err(|error| HawDBError::Semantic(error.to_string()));
            }
            Ok(ProjectionExpression::TemporalFunction {
                function: *function,
                arguments: arguments
                    .iter()
                    .map(|argument| {
                        plan_scalar_expression_with_columns(
                            scope,
                            column_scope,
                            argument,
                            parameters,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?,
            })
        }
        ScalarExpressionKind::PropertyAccess { expression, key } => {
            Ok(ProjectionExpression::PropertyAccess {
                expression: Box::new(plan_scalar_expression_with_columns(
                    scope,
                    column_scope,
                    expression,
                    parameters,
                )?),
                key: key.clone(),
            })
        }
        ScalarExpressionKind::PatternPredicate(pattern) => {
            super::pattern_expression::plan_pattern_expression(
                &scope.to_name_set(),
                &column_scope.to_name_set(),
                super::pattern_expression::PatternParts {
                    pattern,
                    predicate: None,
                    projection: None,
                },
                parameters,
            )
        }
        ScalarExpressionKind::PatternComprehension {
            pattern,
            predicate,
            projection,
        } => super::pattern_expression::plan_pattern_expression(
            &scope.to_name_set(),
            &column_scope.to_name_set(),
            super::pattern_expression::PatternParts {
                pattern,
                predicate: predicate.as_deref(),
                projection: Some(projection),
            },
            parameters,
        ),
        ScalarExpressionKind::MapLiteral(entries) => Ok(ProjectionExpression::MapLiteral(
            entries
                .iter()
                .map(|(key, value)| {
                    Ok((
                        key.clone(),
                        plan_scalar_expression_with_columns(
                            scope,
                            column_scope,
                            value,
                            parameters,
                        )?,
                    ))
                })
                .collect::<Result<Vec<_>>>()?,
        )),
    }
}

/// The default column name of `a.b.c`-style access: the dotted path when
/// the base is a variable or property, otherwise the final key.
fn property_access_name(expression: &ScalarExpression) -> String {
    fn path(expression: &ScalarExpression) -> Option<String> {
        match &expression.kind {
            ScalarExpressionKind::Variable(variable) => Some(variable.clone()),
            ScalarExpressionKind::Property { variable, property } => {
                Some(format!("{variable}.{property}"))
            }
            ScalarExpressionKind::PropertyAccess { expression, key } => {
                Some(format!("{}.{key}", path(expression)?))
            }
            _ => None,
        }
    }
    path(expression).unwrap_or_else(|| match &expression.kind {
        ScalarExpressionKind::PropertyAccess { key, .. } => key.clone(),
        _ => "property".to_string(),
    })
}

struct ListComprehensionParts<'a> {
    variable: &'a str,
    list: &'a ScalarExpression,
    predicate: Option<&'a ScalarExpression>,
    projection: Option<&'a ScalarExpression>,
}

/// `label(x)` or `labels(n)` over a graph variable in scope. Whether `x` is a
/// node or a relationship is decided by the bound record at execution time.
fn plan_label(
    scope: &dyn NameLookup,
    function: hawdb_core::LabelFunction,
    variable: &str,
) -> Result<ProjectionExpression> {
    if !scope.contains_name(variable) {
        return Err(HawDBError::Semantic(format!(
            "unknown variable '{variable}' in return item"
        )));
    }
    Ok(ProjectionExpression::Label {
        function,
        variable: variable.to_owned(),
    })
}

/// Plans `[variable IN list WHERE predicate | projection]`.
///
/// The element variable must not shadow a graph variable or a column that is
/// already visible; reusing a name would make `x` mean different values inside
/// and outside the brackets. Inside the body the element is planned as a
/// column and then rebound to [`ProjectionExpression::LocalVariable`], so no
/// row-column analysis ever sees it.
fn plan_list_comprehension(
    scope: &dyn NameLookup,
    column_scope: &dyn NameLookup,
    parts: ListComprehensionParts<'_>,
    parameters: &BTreeMap<String, Value>,
) -> Result<ProjectionExpression> {
    let variable = parts.variable;
    if scope.contains_name(variable) || column_scope.contains_name(variable) {
        return Err(HawDBError::Semantic(format!(
            "list comprehension variable '{variable}' shadows a variable that is already in scope; use a different name"
        )));
    }
    let list = plan_scalar_expression_with_columns(scope, column_scope, parts.list, parameters)?;
    let body_columns = WithExtra::one(column_scope, variable);
    let bind_body = |expression: &ScalarExpression| {
        let mut planned =
            plan_scalar_expression_with_columns(scope, &body_columns, expression, parameters)?;
        bind_list_local(&mut planned, variable)?;
        Ok::<_, HawDBError>(planned)
    };
    Ok(ProjectionExpression::ListComprehension(Box::new(
        ListComprehensionProjection {
            variable: variable.to_string(),
            list,
            predicate: parts.predicate.map(bind_body).transpose()?,
            projection: parts.projection.map(bind_body).transpose()?,
        },
    )))
}

fn plan_list_quantifier(
    scope: &dyn NameLookup,
    column_scope: &dyn NameLookup,
    quantifier: hawdb_core::ListQuantifier,
    variable: &str,
    list: &ScalarExpression,
    predicate: &ScalarExpression,
    parameters: &BTreeMap<String, Value>,
) -> Result<ProjectionExpression> {
    if scope.contains_name(variable) || column_scope.contains_name(variable) {
        return Err(HawDBError::Semantic(format!(
            "{}() variable '{variable}' shadows a variable that is already in scope; use a different name",
            quantifier.function_name()
        )));
    }
    let list = plan_scalar_expression_with_columns(scope, column_scope, list, parameters)?;
    let body_columns = WithExtra::one(column_scope, variable);
    let mut planned_predicate =
        plan_scalar_expression_with_columns(scope, &body_columns, predicate, parameters)?;
    bind_list_local(&mut planned_predicate, variable)?;
    Ok(ProjectionExpression::ListQuantifier(Box::new(
        ListQuantifierProjection {
            quantifier,
            variable: variable.to_string(),
            list,
            predicate: planned_predicate,
        },
    )))
}

struct ReduceParts<'a> {
    accumulator: &'a str,
    initial: &'a ScalarExpression,
    variable: &'a str,
    list: &'a ScalarExpression,
    expression: &'a ScalarExpression,
}

/// Plans `reduce(accumulator = initial, variable IN list | expression)`.
///
/// `initial` and `list` are planned in the enclosing scope. As for list
/// comprehensions, neither local name may shadow a visible variable or
/// column, and the two names must differ; inside `expression` both are
/// planned as columns and rebound to [`ProjectionExpression::LocalVariable`].
fn plan_reduce(
    scope: &dyn NameLookup,
    column_scope: &dyn NameLookup,
    parts: ReduceParts<'_>,
    parameters: &BTreeMap<String, Value>,
) -> Result<ProjectionExpression> {
    let ReduceParts {
        accumulator,
        variable,
        ..
    } = parts;
    for name in [accumulator, variable] {
        if scope.contains_name(name) || column_scope.contains_name(name) {
            return Err(HawDBError::Semantic(format!(
                "reduce() variable '{name}' shadows a variable that is already in scope; use a different name"
            )));
        }
    }
    if accumulator == variable {
        return Err(HawDBError::Semantic(format!(
            "reduce() accumulator and list variable must differ, both are '{variable}'"
        )));
    }
    let initial =
        plan_scalar_expression_with_columns(scope, column_scope, parts.initial, parameters)?;
    let list = plan_scalar_expression_with_columns(scope, column_scope, parts.list, parameters)?;
    let body_columns = WithExtra::two(column_scope, accumulator, variable);
    let mut expression =
        plan_scalar_expression_with_columns(scope, &body_columns, parts.expression, parameters)?;
    bind_list_local(&mut expression, accumulator)?;
    bind_list_local(&mut expression, variable)?;
    Ok(ProjectionExpression::Reduce(Box::new(ReduceProjection {
        accumulator: accumulator.to_string(),
        initial,
        variable: variable.to_string(),
        list,
        expression,
    })))
}

pub(super) fn bind_list_local(expression: &mut ProjectionExpression, variable: &str) -> Result<()> {
    match expression {
        ProjectionExpression::Column(column) if column == variable => {
            *expression = ProjectionExpression::LocalVariable {
                name: variable.to_string(),
                property: None,
            };
            Ok(())
        }
        ProjectionExpression::ColumnProperty { column, property } if column == variable => {
            *expression = ProjectionExpression::LocalVariable {
                name: variable.to_string(),
                property: Some(property.clone()),
            };
            Ok(())
        }
        ProjectionExpression::ColumnDefaultIfNullOrEq { column, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { column, .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { column, .. }
            if column == variable =>
        {
            Err(unsupported_list_local(variable))
        }
        ProjectionExpression::CaseColumnSearchRank(rank) if rank.column == variable => {
            Err(unsupported_list_local(variable))
        }
        _ => expression.try_for_each_child_mut(|child| bind_list_local(child, variable)),
    }
}

fn unsupported_list_local(variable: &str) -> HawDBError {
    HawDBError::Semantic(format!(
        "this CASE form is not supported over list comprehension variable '{variable}'; use a generic CASE WHEN expression"
    ))
}

/// Lowers a path function over a path column bound by a shortest-path MATCH.
/// Other path aliases are never materialized and cannot be projected.
pub(super) fn plan_path_function(
    column_scope: &dyn NameLookup,
    path: &hawdb_cypher::ShortestPathReturnExpression,
) -> Result<(ProjectionExpression, String)> {
    use hawdb_cypher::ShortestPathReturnExpression as Path;
    let column = path.path_variable();
    if !column_scope.contains_name(column) {
        return Err(HawDBError::Semantic(format!(
            "path function requires a path value (bound by shortestPath or allShortestPaths, or carried through WITH), got unknown variable '{column}'"
        )));
    }
    let function = match path {
        Path::Length { .. } => PathFunction::Length,
        Path::Nodes { .. } => PathFunction::Nodes,
        Path::Relationships { .. } => PathFunction::Relationships,
        Path::NodePropertyList { property, .. } => PathFunction::NodeProperties(property.clone()),
    };
    let name = function.display(column);
    Ok((
        ProjectionExpression::Path {
            function,
            column: column.to_string(),
        },
        name,
    ))
}

pub(super) fn bind_coalesce_difference_terms(
    terms: &[hawdb_cypher::CoalesceDifferenceTerm],
    parameters: &BTreeMap<String, Value>,
) -> Result<Vec<CoalesceDifferenceProjectionTerm>> {
    terms
        .iter()
        .map(|term| {
            Ok(CoalesceDifferenceProjectionTerm {
                property: term.property.clone(),
                default: bind_value(&term.default, parameters)?,
            })
        })
        .collect()
}

pub(super) fn bind_value_pairs(
    pairs: &[(ValueExpression, ValueExpression)],
    parameters: &BTreeMap<String, Value>,
) -> Result<Vec<(Value, Value)>> {
    pairs
        .iter()
        .map(|(left, right)| {
            Ok((
                bind_value(left, parameters)?,
                bind_value(right, parameters)?,
            ))
        })
        .collect()
}

pub(super) fn plan_date_part(part: &str) -> Result<DatePart> {
    match part.to_ascii_lowercase().as_str() {
        "year" => Ok(DatePart::Year),
        "month" => Ok(DatePart::Month),
        _ => Err(HawDBError::Semantic(format!(
            "unsupported date_part component '{part}'"
        ))),
    }
}

pub(super) fn default_aggregation_name(
    function: AggregateFunction,
    target: &AggregateTarget,
    distinct: bool,
) -> String {
    match target {
        AggregateTarget::Ranked {
            document_id,
            score,
            limit,
        } => {
            return format!("collect_top({document_id}, {score}, {limit})");
        }
        AggregateTarget::Column(column) => {
            return default_aggregation_name(
                function,
                &AggregateTarget::Variable(column.clone()),
                distinct,
            )
        }
        AggregateTarget::ColumnProperty { column, property } => {
            return default_aggregation_name(
                function,
                &AggregateTarget::Property {
                    variable: column.clone(),
                    property: property.clone(),
                },
                distinct,
            )
        }
        AggregateTarget::Expression(_) => return format!("{}(?)", function.as_str()),
        _ => {}
    }
    match (function, target) {
        (AggregateFunction::Count, AggregateTarget::All) => "count(*)".to_string(),
        (AggregateFunction::Count, AggregateTarget::Variable(variable)) if distinct => {
            format!("count(DISTINCT {variable})")
        }
        (AggregateFunction::Count, AggregateTarget::Variable(variable)) => {
            format!("count({variable})")
        }
        (AggregateFunction::Count, AggregateTarget::Property { variable, property })
            if distinct =>
        {
            format!("count(DISTINCT {variable}.{property})")
        }
        (AggregateFunction::Count, AggregateTarget::Property { variable, property }) => {
            format!("count({variable}.{property})")
        }
        (AggregateFunction::Sum, AggregateTarget::Property { variable, property }) => {
            format!("sum({variable}.{property})")
        }
        (AggregateFunction::Sum, AggregateTarget::All | AggregateTarget::Variable(_)) => {
            "sum(?)".to_string()
        }
        (AggregateFunction::Min, AggregateTarget::Property { variable, property }) => {
            format!("min({variable}.{property})")
        }
        (AggregateFunction::Min, AggregateTarget::All | AggregateTarget::Variable(_)) => {
            "min(?)".to_string()
        }
        (AggregateFunction::Max, AggregateTarget::Property { variable, property }) => {
            format!("max({variable}.{property})")
        }
        (AggregateFunction::Max, AggregateTarget::Variable(variable)) => format!("max({variable})"),
        (AggregateFunction::Max, AggregateTarget::All) => "max(?)".into(),
        (AggregateFunction::Avg, AggregateTarget::Property { variable, property }) => {
            format!("avg({variable}.{property})")
        }
        (AggregateFunction::Avg, AggregateTarget::All | AggregateTarget::Variable(_)) => {
            "avg(?)".to_string()
        }
        (AggregateFunction::Collect, AggregateTarget::Variable(variable)) if distinct => {
            format!("collect(DISTINCT {variable})")
        }
        (AggregateFunction::Collect, AggregateTarget::Variable(variable)) => {
            format!("collect({variable})")
        }
        (AggregateFunction::Collect, AggregateTarget::Property { variable, property })
            if distinct =>
        {
            format!("collect(DISTINCT {variable}.{property})")
        }
        (AggregateFunction::Collect, AggregateTarget::Property { variable, property }) => {
            format!("collect({variable}.{property})")
        }
        (AggregateFunction::Collect, AggregateTarget::All) => "collect(*)".to_string(),
        (
            _,
            AggregateTarget::Ranked { .. }
            | AggregateTarget::Column(_)
            | AggregateTarget::ColumnProperty { .. }
            | AggregateTarget::Expression(_),
        ) => {
            unreachable!("columns normalized before naming")
        }
    }
}

#[cfg(test)]
mod name_lookup_tests {
    use super::*;

    #[test]
    fn with_extra_matches_btreeset_for_nesting_and_shadowing() {
        let base = BTreeSet::from(["a".to_string(), "b".to_string()]);
        let one = WithExtra::one(&base, "x");
        let two = WithExtra::two(&base, "b", "y");
        let nested_base: &dyn NameLookup = &one;
        let nested = WithExtra::two(nested_base, "x", "z");

        let expected_one = BTreeSet::from(["a".to_string(), "b".to_string(), "x".to_string()]);
        let expected_two = BTreeSet::from(["a".to_string(), "b".to_string(), "y".to_string()]);
        let expected_nested = BTreeSet::from([
            "a".to_string(),
            "b".to_string(),
            "x".to_string(),
            "z".to_string(),
        ]);

        assert_eq!(one.to_name_set(), expected_one);
        assert_eq!(two.to_name_set(), expected_two);
        assert_eq!(nested.to_name_set(), expected_nested);
        for probe in ["a", "b", "c", "x", "y", "z"] {
            assert_eq!(one.contains_name(probe), expected_one.contains(probe));
            assert_eq!(two.contains_name(probe), expected_two.contains(probe));
            assert_eq!(nested.contains_name(probe), expected_nested.contains(probe));
        }
        // Base set remains unmodified after overlays are built.
        assert_eq!(base.len(), 2);
        assert!(!base.contains("x"));
        assert!(!base.contains("y"));
        assert!(!base.contains("z"));
    }

    #[test]
    fn plan_projection_preserves_aliased_and_default_names_and_errors() {
        let scope = BTreeSet::from(["p".to_string(), "r".to_string()]);
        let columns = BTreeSet::new();
        let params = BTreeMap::new();
        let make_item = |kind: ScalarExpressionKind, alias: Option<&str>| {
            AstNode::synthetic(ReturnItemKind {
                expression: AstNode::synthetic(ReturnExpressionKind::Value(AstNode::synthetic(
                    kind,
                ))),
                alias: alias.map(str::to_string),
            })
        };

        // Default names remain byte-identical when alias is None.
        let unaliased_cases = [
            (ScalarExpressionKind::Variable("p".into()), "p"),
            (
                ScalarExpressionKind::Property {
                    variable: "p".into(),
                    property: "name".into(),
                },
                "p.name",
            ),
            (ScalarExpressionKind::Id("p".into()), "id(p)"),
            (
                ScalarExpressionKind::RelationshipType("r".into()),
                "label(r)",
            ),
            (
                ScalarExpressionKind::Value(AstNode::synthetic(
                    hawdb_cypher::ValueExpressionKind::Literal(Value::Null),
                )),
                "literal",
            ),
            (ScalarExpressionKind::Coalesce(Vec::new()), "coalesce"),
        ];
        for (kind, expected_name) in unaliased_cases {
            let item = make_item(kind, None);
            let planned = plan_projection_with_columns(&scope, &columns, &item, &params)
                .expect("unaliased projection succeeds");
            assert_eq!(planned.name, expected_name);
        }

        // Aliased items skip default_name allocation and preserve exact alias.
        let aliased_cases = [
            (ScalarExpressionKind::Variable("p".into()), "pv"),
            (
                ScalarExpressionKind::Property {
                    variable: "p".into(),
                    property: "name".into(),
                },
                "pn",
            ),
            (ScalarExpressionKind::Id("p".into()), "pid"),
            (ScalarExpressionKind::RelationshipType("r".into()), "rtype"),
            (
                ScalarExpressionKind::Value(AstNode::synthetic(
                    hawdb_cypher::ValueExpressionKind::Literal(Value::Null),
                )),
                "lit",
            ),
            (ScalarExpressionKind::Coalesce(Vec::new()), "cval"),
        ];
        for (kind, alias) in aliased_cases {
            let item = make_item(kind, Some(alias));
            let planned = plan_projection_with_columns(&scope, &columns, &item, &params)
                .expect("aliased projection succeeds");
            assert_eq!(planned.name, alias);
        }

        // Unknown variable errors remain unchanged with or without alias.
        for alias in [None, Some("out")] {
            let missing = make_item(
                ScalarExpressionKind::Property {
                    variable: "ghost".into(),
                    property: "id".into(),
                },
                alias,
            );
            let err = plan_projection_with_columns(&scope, &columns, &missing, &params)
                .expect_err("unknown variable must fail");
            assert_eq!(
                err.to_string(),
                "semantic error: unknown variable 'ghost' in return item"
            );
        }
    }
}
