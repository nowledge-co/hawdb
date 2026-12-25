// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_cypher::ArithmeticOp;

pub(super) fn plan_composed_returns(
    scope: &BTreeSet<String>,
    columns: &BTreeSet<String>,
    items: &[ReturnItem],
    parameters: &BTreeMap<String, Value>,
) -> Result<PlannedReturns> {
    let aggregate = items
        .iter()
        .any(|item| contains_aggregate(&item.expression));
    let mut binder = ComposedReturnBinder {
        scope,
        columns,
        parameters,
        aggregate,
        literal_names: false,
        group_keys: Vec::new(),
        aggregations: Vec::new(),
    };
    let projections = items
        .iter()
        .map(|item| {
            let (expression, name) = binder.bind(&item.expression)?;
            Ok(Projection {
                expression,
                name: item.alias.clone().unwrap_or(name),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    if aggregate {
        Ok(PlannedReturns::AggregateProjection {
            group_keys: binder.group_keys,
            items: binder.aggregations,
            projections,
        })
    } else {
        Ok(PlannedReturns::Projections(projections))
    }
}

/// Binds an aggregate argument as a per-row expression and its display name.
pub(super) fn bind_aggregate_argument(
    scope: &BTreeSet<String>,
    columns: &BTreeSet<String>,
    argument: &ReturnExpression,
    parameters: &BTreeMap<String, Value>,
) -> Result<(ProjectionExpression, String)> {
    if contains_aggregate(argument) {
        return Err(HawDBError::Semantic(
            "aggregate function arguments cannot contain aggregate functions".to_string(),
        ));
    }
    ComposedReturnBinder {
        scope,
        columns,
        parameters,
        aggregate: false,
        literal_names: true,
        group_keys: Vec::new(),
        aggregations: Vec::new(),
    }
    .bind(argument)
}

/// Binds an aggregate-free composed expression, such as an `ORDER BY` key.
pub(super) fn bind_composed_expression(
    scope: &BTreeSet<String>,
    columns: &BTreeSet<String>,
    expression: &ReturnExpression,
    parameters: &BTreeMap<String, Value>,
) -> Result<ProjectionExpression> {
    ComposedReturnBinder {
        scope,
        columns,
        parameters,
        aggregate: false,
        literal_names: false,
        group_keys: Vec::new(),
        aggregations: Vec::new(),
    }
    .bind(expression)
    .map(|(expression, _)| expression)
}

fn literal_name(value: &ValueExpression) -> Option<String> {
    Some(match &value.kind {
        ValueExpressionKind::Parameter(name) => format!("${name}"),
        ValueExpressionKind::Literal(Value::Null) => "null".to_string(),
        ValueExpressionKind::Literal(Value::Bool(value)) => value.to_string(),
        ValueExpressionKind::Literal(Value::Int(value)) => value.to_string(),
        ValueExpressionKind::Literal(Value::Float(value)) => format!("{value:?}"),
        ValueExpressionKind::Literal(Value::String(value)) => {
            format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
        }
        _ => return None,
    })
}

pub(super) fn contains_aggregate(expression: &ReturnExpression) -> bool {
    expression.kind.contains_aggregate()
}

struct ComposedReturnBinder<'a> {
    scope: &'a BTreeSet<String>,
    columns: &'a BTreeSet<String>,
    parameters: &'a BTreeMap<String, Value>,
    aggregate: bool,
    /// Render literal operands in default names (aggregate arguments only;
    /// composed RETURN names keep their historical `literal` placeholder).
    literal_names: bool,
    group_keys: Vec<Projection>,
    aggregations: Vec<Aggregation>,
}

impl ComposedReturnBinder<'_> {
    #[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
    fn bind(&mut self, expression: &ReturnExpression) -> Result<(ProjectionExpression, String)> {
        match &expression.kind {
            ReturnExpressionKind::Arithmetic { first, rest } => {
                let (mut bound, mut name) = self.bind(first)?;
                for (op, right) in rest {
                    let (right, right_name) = self.bind(right)?;
                    let (op, symbol) = match op {
                        ArithmeticOp::Add => (ScalarBinaryOp::Add, "+"),
                        ArithmeticOp::Subtract => (ScalarBinaryOp::Subtract, "-"),
                        ArithmeticOp::Multiply => (ScalarBinaryOp::Multiply, "*"),
                        ArithmeticOp::Divide => (ScalarBinaryOp::Divide, "/"),
                        ArithmeticOp::Remainder => (ScalarBinaryOp::Remainder, "%"),
                    };
                    bound = ProjectionExpression::Binary {
                        left: Box::new(bound),
                        op,
                        right: Box::new(right),
                    };
                    name = format!("({name} {symbol} {right_name})");
                }
                Ok((bound, name))
            }
            ReturnExpressionKind::ListFunction {
                function,
                arguments,
            } => {
                let mut bound = Vec::with_capacity(arguments.len());
                let mut names = Vec::with_capacity(arguments.len());
                for argument in arguments {
                    let (argument, name) = self.bind(argument)?;
                    bound.push(argument);
                    names.push(name);
                }
                Ok((
                    ProjectionExpression::ListFunction {
                        function: *function,
                        arguments: bound,
                    },
                    format!("{}({})", function.function_name(), names.join(", ")),
                ))
            }
            ReturnExpressionKind::Aggregate(_) => {
                let item = AstNode::synthetic(ReturnItemKind {
                    expression: expression.clone(),
                    alias: None,
                });
                let mut aggregation = plan_aggregation_with_columns(
                    self.scope,
                    self.columns,
                    &item,
                    self.parameters,
                )?;
                let name = aggregation.name.clone();
                if let Some(existing) = self.aggregations.iter().find(|candidate| {
                    candidate.function == aggregation.function
                        && candidate.target == aggregation.target
                        && candidate.distinct == aggregation.distinct
                }) {
                    return Ok((ProjectionExpression::Column(existing.name.clone()), name));
                }
                // Internal columns cannot collide with Cypher identifiers or public aliases.
                aggregation.name = format!("\0aggregate.{}", self.aggregations.len());
                let column = ProjectionExpression::Column(aggregation.name.clone());
                self.aggregations.push(aggregation);
                Ok((column, name))
            }
            ReturnExpressionKind::Coalesce(arguments) => {
                let mut bound = Vec::with_capacity(arguments.len());
                let mut names = Vec::with_capacity(arguments.len());
                for argument in arguments {
                    let (argument, name) = self.bind(argument)?;
                    bound.push(argument);
                    names.push(name);
                }
                Ok((
                    ProjectionExpression::Coalesce(bound),
                    format!("coalesce({})", names.join(", ")),
                ))
            }
            ReturnExpressionKind::Lower(child) => {
                let (bound, name) = self.bind(child)?;
                Ok((
                    ProjectionExpression::Lower(Box::new(bound)),
                    format!("lower({name})"),
                ))
            }
            ReturnExpressionKind::IsNull {
                expression: child,
                negated,
            } => {
                let (bound, name) = self.bind(child)?;
                let suffix = if *negated { "IS NOT NULL" } else { "IS NULL" };
                Ok((
                    ProjectionExpression::IsNull {
                        expression: Box::new(bound),
                        negated: *negated,
                    },
                    format!("{name} {suffix}"),
                ))
            }
            ReturnExpressionKind::Not(child) => {
                let (bound, name) = self.bind(child)?;
                Ok((
                    ProjectionExpression::Not(Box::new(bound)),
                    format!("NOT ({name})"),
                ))
            }
            ReturnExpressionKind::Binary { left, op, right } => {
                let (left, left_name) = self.bind(left)?;
                let (right, right_name) = self.bind(right)?;
                let (mapped_op, symbol) = match op {
                    hawdb_cypher::ScalarBinaryOp::Eq => (ScalarBinaryOp::Eq, "="),
                    hawdb_cypher::ScalarBinaryOp::NotEq => (ScalarBinaryOp::NotEq, "<>"),
                    hawdb_cypher::ScalarBinaryOp::Lt => (ScalarBinaryOp::Lt, "<"),
                    hawdb_cypher::ScalarBinaryOp::Lte => (ScalarBinaryOp::Lte, "<="),
                    hawdb_cypher::ScalarBinaryOp::Gt => (ScalarBinaryOp::Gt, ">"),
                    hawdb_cypher::ScalarBinaryOp::Gte => (ScalarBinaryOp::Gte, ">="),
                    hawdb_cypher::ScalarBinaryOp::Contains => {
                        (ScalarBinaryOp::Contains, "CONTAINS")
                    }
                    hawdb_cypher::ScalarBinaryOp::StartsWith => {
                        (ScalarBinaryOp::StartsWith, "STARTS WITH")
                    }
                    hawdb_cypher::ScalarBinaryOp::EndsWith => {
                        (ScalarBinaryOp::EndsWith, "ENDS WITH")
                    }
                    hawdb_cypher::ScalarBinaryOp::ListContains => {
                        (ScalarBinaryOp::ListContains, "LIST_CONTAINS")
                    }
                    hawdb_cypher::ScalarBinaryOp::In => (ScalarBinaryOp::In, "IN"),
                    hawdb_cypher::ScalarBinaryOp::And => (ScalarBinaryOp::And, "AND"),
                    hawdb_cypher::ScalarBinaryOp::Or => (ScalarBinaryOp::Or, "OR"),
                    hawdb_cypher::ScalarBinaryOp::Add => (ScalarBinaryOp::Add, "+"),
                    hawdb_cypher::ScalarBinaryOp::Subtract => (ScalarBinaryOp::Subtract, "-"),
                    hawdb_cypher::ScalarBinaryOp::Multiply => (ScalarBinaryOp::Multiply, "*"),
                    hawdb_cypher::ScalarBinaryOp::Divide => (ScalarBinaryOp::Divide, "/"),
                    hawdb_cypher::ScalarBinaryOp::Remainder => (ScalarBinaryOp::Remainder, "%"),
                };
                Ok((
                    ProjectionExpression::Binary {
                        left: Box::new(left),
                        op: mapped_op,
                        right: Box::new(right),
                    },
                    format!("({left_name} {symbol} {right_name})"),
                ))
            }
            ReturnExpressionKind::Case {
                operand,
                branches,
                otherwise,
            } => {
                let operand = operand
                    .as_deref()
                    .map(|child| self.bind(child).map(|(expr, _)| Box::new(expr)))
                    .transpose()?;
                let branches = branches
                    .iter()
                    .map(|(condition, result)| {
                        let (condition, _) = self.bind(condition)?;
                        let (result, _) = self.bind(result)?;
                        Ok((condition, result))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let otherwise = otherwise
                    .as_deref()
                    .map(|child| self.bind(child).map(|(expr, _)| Box::new(expr)))
                    .transpose()?;
                Ok((
                    ProjectionExpression::Case {
                        operand,
                        branches,
                        otherwise,
                    },
                    "case".to_string(),
                ))
            }
            ReturnExpressionKind::Conversion { function, argument } => {
                let (bound, name) = self.bind(argument)?;
                Ok((
                    ProjectionExpression::Conversion {
                        function: *function,
                        argument: Box::new(bound),
                    },
                    format!("{}({name})", function.function_name()),
                ))
            }
            ReturnExpressionKind::StringFunction {
                function,
                arguments,
            } => {
                let mut bound = Vec::with_capacity(arguments.len());
                let mut names = Vec::with_capacity(arguments.len());
                for argument in arguments {
                    let (argument, name) = self.bind(argument)?;
                    bound.push(argument);
                    names.push(name);
                }
                let pattern = match (function, bound.get(1)) {
                    (
                        hawdb_core::StringFunction::RegexpReplace,
                        Some(ProjectionExpression::Literal(Value::String(source))),
                    ) => Some(Box::new(ValidatedRegex::new(source.clone())?)),
                    _ => None,
                };
                Ok((
                    ProjectionExpression::StringFunction {
                        function: *function,
                        arguments: bound,
                        pattern,
                    },
                    format!("{}({})", function.function_name(), names.join(", ")),
                ))
            }
            ReturnExpressionKind::NumericFunction { function, argument } => {
                let (bound, name) = self.bind(argument)?;
                Ok((
                    ProjectionExpression::NumericFunction {
                        function: *function,
                        argument: Box::new(bound),
                    },
                    format!("{}({name})", function.function_name()),
                ))
            }
            ReturnExpressionKind::List(elements) => {
                let mut bound = Vec::with_capacity(elements.len());
                let mut names = Vec::with_capacity(elements.len());
                for element in elements {
                    let (element, name) = self.bind(element)?;
                    bound.push(element);
                    names.push(name);
                }
                Ok((
                    ProjectionExpression::List(bound),
                    format!("[{}]", names.join(", ")),
                ))
            }
            ReturnExpressionKind::Value(value) => {
                let item = AstNode::synthetic(ReturnItemKind {
                    expression: expression.clone(),
                    alias: None,
                });
                let mut projection =
                    plan_projection_with_columns(self.scope, self.columns, &item, self.parameters)?;
                let name = match &value.kind {
                    ScalarExpressionKind::Value(literal) if self.literal_names => {
                        literal_name(literal).unwrap_or_else(|| projection.name.clone())
                    }
                    _ => projection.name.clone(),
                };
                if self.aggregate
                    && !scalar_expression_is_scoped(value, &BTreeSet::new(), &BTreeSet::new())
                {
                    projection.name = format!("\0group.{}", self.group_keys.len());
                    let column = ProjectionExpression::Column(projection.name.clone());
                    self.group_keys.push(projection);
                    Ok((column, name))
                } else {
                    Ok((projection.expression, name))
                }
            }
            ReturnExpressionKind::Path(path) => self.bind(&AstNode {
                kind: ReturnExpressionKind::Value(AstNode {
                    kind: ScalarExpressionKind::Path(path.clone()),
                    span: expression.span,
                }),
                span: expression.span,
            }),
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
pub(super) fn scalar_expression_is_scoped(
    expression: &ScalarExpression,
    scope: &BTreeSet<String>,
    column_names: &BTreeSet<String>,
) -> bool {
    match &expression.kind {
        ScalarExpressionKind::Variable(variable)
        | ScalarExpressionKind::Property { variable, .. }
        | ScalarExpressionKind::DefaultIfNullOrEq { variable, .. }
        | ScalarExpressionKind::DefaultIfNull { variable, .. }
        | ScalarExpressionKind::CasePropertyNotNullOrEq { variable, .. }
        | ScalarExpressionKind::CasePropertyEqualsRank { variable, .. }
        | ScalarExpressionKind::CaseLowerPropertyDefault { variable, .. }
        | ScalarExpressionKind::CaseCoalesceDifferenceFloorZero { variable, .. } => {
            column_names.contains(variable) || scope.contains(variable)
        }
        ScalarExpressionKind::Case { .. }
        | ScalarExpressionKind::VectorDistance { .. }
        | ScalarExpressionKind::Binary { .. }
        | ScalarExpressionKind::Not(_)
        | ScalarExpressionKind::IsNull { .. }
        | ScalarExpressionKind::ListFunction { .. }
        | ScalarExpressionKind::StringFunction { .. }
        | ScalarExpressionKind::List(_)
        | ScalarExpressionKind::ListIndex { .. }
        | ScalarExpressionKind::Conversion { .. }
        | ScalarExpressionKind::NumericFunction { .. }
        | ScalarExpressionKind::ListSlice { .. }
        | ScalarExpressionKind::TemporalFunction { .. }
        | ScalarExpressionKind::PropertyAccess { .. }
        | ScalarExpressionKind::MapLiteral(_) => expression
            .kind
            .all_children(|child| scalar_expression_is_scoped(child, scope, column_names)),
        ScalarExpressionKind::Reduce {
            accumulator,
            initial,
            variable,
            list,
            expression,
        } => {
            let mut body_columns = column_names.clone();
            body_columns.insert(accumulator.clone());
            body_columns.insert(variable.clone());
            scalar_expression_is_scoped(initial, scope, column_names)
                && scalar_expression_is_scoped(list, scope, column_names)
                && scalar_expression_is_scoped(expression, scope, &body_columns)
        }
        ScalarExpressionKind::ListComprehension {
            variable,
            list,
            predicate,
            projection,
        } => {
            let mut body_columns = column_names.clone();
            body_columns.insert(variable.clone());
            scalar_expression_is_scoped(list, scope, column_names)
                && predicate
                    .iter()
                    .chain(projection.iter())
                    .all(|child| scalar_expression_is_scoped(child, scope, &body_columns))
        }
        ScalarExpressionKind::ListQuantifier {
            variable,
            list,
            predicate,
            ..
        } => {
            let mut body_columns = column_names.clone();
            body_columns.insert(variable.clone());
            scalar_expression_is_scoped(list, scope, column_names)
                && scalar_expression_is_scoped(predicate, scope, &body_columns)
        }
        ScalarExpressionKind::Value(_) => true,
        ScalarExpressionKind::Coalesce(expressions) => expressions
            .iter()
            .all(|expression| scalar_expression_is_scoped(expression, scope, column_names)),
        ScalarExpressionKind::Left { expression, .. }
        | ScalarExpressionKind::Lower(expression)
        | ScalarExpressionKind::JsonValue { expression, .. }
        | ScalarExpressionKind::JsonString { expression, .. } => {
            scalar_expression_is_scoped(expression, scope, column_names)
        }
        ScalarExpressionKind::Path(path) => column_names.contains(path.path_variable()),
        ScalarExpressionKind::Id(_)
        | ScalarExpressionKind::RelationshipType(_)
        | ScalarExpressionKind::Label { .. }
        | ScalarExpressionKind::RelationshipEndpoint { .. }
        | ScalarExpressionKind::DatePart { .. }
        | ScalarExpressionKind::PatternPredicate(_)
        | ScalarExpressionKind::PatternComprehension { .. } => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bind(query: &str) -> PlannedReturns {
        let pipeline = hawdb_cypher::parse_pipeline(query).unwrap();
        let hawdb_cypher::ClauseKind::Return(projection) = &pipeline.clauses.last().unwrap().kind
        else {
            panic!("expected RETURN");
        };
        plan_return_items_with_columns(
            &BTreeSet::from(["n".to_string()]),
            &BTreeSet::new(),
            &projection.items,
            &BTreeMap::new(),
        )
        .unwrap()
    }

    #[test]
    fn aggregate_arithmetic_keeps_constants_out_of_grouping_and_hides_internal_columns() {
        let bound = bind("MATCH (n:Item) RETURN COUNT(n) + 1 AS total");
        assert_eq!(bound.names(), vec!["total"]);
        let PlannedReturns::AggregateProjection {
            group_keys,
            items,
            projections,
        } = bound
        else {
            panic!("expected aggregate projection")
        };
        assert!(group_keys.is_empty());
        assert_eq!(items.len(), 1);
        assert_eq!(projections.len(), 1);
        let ProjectionExpression::Binary { left, op, right } = &projections[0].expression else {
            panic!("expected arithmetic")
        };
        assert_eq!(*op, ScalarBinaryOp::Add);
        assert_eq!(
            left.as_ref(),
            &ProjectionExpression::Column(items[0].name.clone())
        );
        assert_eq!(
            right.as_ref(),
            &ProjectionExpression::Literal(Value::Int(1))
        );
    }

    #[test]
    fn arithmetic_preserves_grouping_and_public_projection_order() {
        let bound = bind("MATCH (n:Item) RETURN COUNT(n) + 2 AS total, n.category AS category, n.weight + COUNT(n) AS weighted");
        assert_eq!(bound.names(), vec!["total", "category", "weighted"]);
        let PlannedReturns::AggregateProjection {
            group_keys,
            items,
            projections,
        } = bound
        else {
            panic!("expected aggregate projection")
        };
        assert_eq!(group_keys.len(), 2);
        assert_eq!(items.len(), 1);
        assert_eq!(
            projections[1].expression,
            ProjectionExpression::Column(group_keys[0].name.clone())
        );
        assert_eq!(
            group_keys[0].expression,
            ProjectionExpression::Property {
                variable: "n".to_string(),
                property: "category".to_string()
            }
        );
        assert_eq!(
            group_keys[1].expression,
            ProjectionExpression::Property {
                variable: "n".to_string(),
                property: "weight".to_string()
            }
        );
        assert!(matches!(
            &projections[0].expression,
            ProjectionExpression::Binary { left, op: ScalarBinaryOp::Add, .. }
                if left.as_ref() == &ProjectionExpression::Column(items[0].name.clone())
        ));
        assert!(matches!(
            &projections[2].expression,
            ProjectionExpression::Binary { left, op: ScalarBinaryOp::Add, right }
                if left.as_ref() == &ProjectionExpression::Column(group_keys[1].name.clone())
                    && right.as_ref() == &ProjectionExpression::Column(items[0].name.clone())
        ));
    }

    #[test]
    fn nested_case_coalesce_and_functions_deduplicate_aggregates() {
        let bound = bind(
            "MATCH (n:Item) RETURN \
             CASE WHEN MAX(n.last_message_at) IS NOT NULL THEN MAX(n.last_message_at) ELSE n.created_at END AS last_at",
        );
        assert_eq!(bound.names(), vec!["last_at"]);
        let PlannedReturns::AggregateProjection {
            group_keys,
            items,
            projections,
        } = bound
        else {
            panic!("expected aggregate projection")
        };
        assert_eq!(group_keys.len(), 1);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].function, AggregateFunction::Max);
        let ProjectionExpression::Case {
            operand: None,
            branches,
            otherwise: Some(otherwise),
        } = &projections[0].expression
        else {
            panic!("expected CASE projection");
        };
        assert_eq!(branches.len(), 1);
        assert_eq!(
            branches[0].0,
            ProjectionExpression::IsNull {
                expression: Box::new(ProjectionExpression::Column(items[0].name.clone())),
                negated: true,
            }
        );
        assert_eq!(
            branches[0].1,
            ProjectionExpression::Column(items[0].name.clone())
        );
        assert_eq!(
            otherwise.as_ref(),
            &ProjectionExpression::Column(group_keys[0].name.clone())
        );

        let bound = bind("MATCH (n:Item) RETURN COALESCE(MAX(n.a), MAX(n.b), 0) AS latest");
        let PlannedReturns::AggregateProjection {
            group_keys,
            items,
            projections,
        } = bound
        else {
            panic!("expected aggregate projection")
        };
        assert!(group_keys.is_empty());
        assert_eq!(items.len(), 2);
        assert!(matches!(
            &projections[0].expression,
            ProjectionExpression::Coalesce(args) if args.len() == 3
        ));

        for query in [
            "MATCH (n:Item) RETURN lower(max(n.name)) AS name",
            "MATCH (n:Item) RETURN trim(max(n.name)) AS name",
            "MATCH (n:Item) RETURN abs(sum(n.x)) AS total",
            "MATCH (n:Item) RETURN toInteger(count(*)) AS cnt",
            "MATCH (n:Item) RETURN max(n.x) IS NULL AS missing",
            "MATCH (n:Item) RETURN [count(*), max(n.x)] AS pair",
        ] {
            let bound = bind(query);
            assert!(
                matches!(bound, PlannedReturns::AggregateProjection { .. }),
                "{query}"
            );
        }
    }

    #[test]
    fn nested_aggregates_support_order_by_and_report_semantic_errors() {
        let plan = plan_pipeline_query(
            "MATCH (n:Item) RETURN n.kind AS kind, coalesce(max(n.score), 0) AS latest \
             ORDER BY coalesce(max(n.score), 0) DESC",
            &BTreeMap::new(),
        )
        .unwrap();
        let text = format!("{plan:?}");
        assert!(text.contains("key: Column(\"latest\")"), "{text}");

        let err = plan_pipeline_query(
            "MATCH (n:Item) RETURN n.kind AS kind ORDER BY coalesce(max(n.score), 0) DESC",
            &BTreeMap::new(),
        )
        .unwrap_err();
        assert!(matches!(err, HawDBError::Semantic(_)), "{err:?}");
        assert!(err.to_string().contains("must also be projected"), "{err}");

        // Distinct unaliased CASE expressions share the default name "case";
        // ORDER BY must match by AST and bind the deduplicated output column,
        // never silently sort by an earlier CASE.
        let plan = plan_pipeline_query(
            "MATCH (n:Item) RETURN n.kind AS kind, \
             CASE WHEN max(n.a) IS NOT NULL THEN max(n.a) ELSE 0 END, \
             CASE WHEN max(n.b) IS NOT NULL THEN max(n.b) ELSE 0 END \
             ORDER BY CASE WHEN max(n.b) IS NOT NULL THEN max(n.b) ELSE 0 END DESC",
            &BTreeMap::new(),
        )
        .unwrap();
        let text = format!("{plan:?}");
        assert!(text.contains("key: Column(\"case#2\")"), "{text}");

        let err = plan_pipeline_query(
            "MATCH (n:Item) RETURN n.kind AS kind, \
             CASE WHEN max(n.a) IS NOT NULL THEN max(n.a) ELSE 0 END \
             ORDER BY CASE WHEN max(n.b) IS NOT NULL THEN max(n.b) ELSE 0 END DESC",
            &BTreeMap::new(),
        )
        .unwrap_err();
        assert!(matches!(err, HawDBError::Semantic(_)), "{err:?}");
        assert!(err.to_string().contains("must also be projected"), "{err}");

        for invalid in [
            "MATCH (n:Item) RETURN max(count(n.x)) AS bad",
            "MATCH (n:Item) RETURN max(coalesce(count(n.x), 0)) AS bad",
            "MATCH (n:Item) RETURN CASE WHEN max(n.x) > 0 THEN missing.y ELSE 0 END AS bad",
        ] {
            let err = plan_pipeline_query(invalid, &BTreeMap::new()).unwrap_err();
            assert!(
                matches!(err, HawDBError::Semantic(_)),
                "{invalid}: expected Semantic, got {err:?}"
            );
        }
    }

    #[test]
    fn scalar_arithmetic_is_left_associative_with_multiplication_precedence() {
        let PlannedReturns::Projections(projections) = bind("RETURN 20 - 3 * 2 - 4 AS value")
        else {
            panic!("expected project")
        };
        let expression = &projections[0].expression;
        let ProjectionExpression::Binary { left, op, right } = expression else {
            panic!("expected arithmetic")
        };
        assert_eq!(*op, ScalarBinaryOp::Subtract);
        assert_eq!(
            right.as_ref(),
            &ProjectionExpression::Literal(Value::Int(4))
        );
        let ProjectionExpression::Binary { right, op, .. } = left.as_ref() else {
            panic!("expected left-associative subtraction")
        };
        assert_eq!(*op, ScalarBinaryOp::Subtract);
        assert!(matches!(
            right.as_ref(),
            ProjectionExpression::Binary {
                op: ScalarBinaryOp::Multiply,
                ..
            }
        ));
    }
}
