// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use hawdb_core::Value;
use hawdb_cypher as cypher;
use std::collections::BTreeMap;

/// Controls whether the AST walk checks static non-determinism (default) or
/// specifically whether a temporal constructor receives a parameter whose
/// runtime value is a clock-reading map (`{}` or `{"timezone": ...}`).
#[derive(Clone, Copy)]
enum Mode<'a> {
    Static,
    ClockParameters(&'a BTreeMap<String, Value>),
}

impl Mode<'_> {
    fn is_clock_param(self, name: &str) -> bool {
        match self {
            Mode::Static => false,
            Mode::ClockParameters(parameters) => parameters
                .get(name)
                .is_some_and(hawdb_core::temporal::is_clock_reading_map),
        }
    }
}

/// Whether `statement` passes any parameter whose value in `parameters` is a
/// clock-reading map (`{}` or `{"timezone": ...}`) directly as an argument to
/// a temporal constructor.
pub fn statement_has_clock_reading_parameter(
    statement: &cypher::Statement,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    let mode = Mode::ClockParameters(parameters);
    match statement {
        cypher::Statement::Pipeline(query) => {
            query.clauses.iter().any(|clause| match &clause.kind {
                cypher::ClauseKind::Match {
                    patterns,
                    predicate,
                    ..
                } => !match_is_deterministic_with(patterns, predicate.as_ref(), mode),
                cypher::ClauseKind::With(projection) | cypher::ClauseKind::Return(projection) => {
                    !projection_is_deterministic_with(projection, mode)
                }
                cypher::ClauseKind::Call { procedure, .. } => match &procedure.kind {
                    cypher::ProcedureCallKind::GraphAlgorithm { options, .. } => {
                        !graph_options_are_deterministic_with(options, mode)
                    }
                    _ => false,
                },
                _ => false,
            })
        }
        cypher::Statement::GraphAlgorithm(query) => {
            !graph_options_are_deterministic_with(&query.options, mode)
        }
        _ => false,
    }
}

pub fn match_is_deterministic(
    patterns: &[cypher::MatchPattern],
    predicate: Option<&cypher::PredicateExpression>,
) -> bool {
    match_is_deterministic_with(patterns, predicate, Mode::Static)
}

fn match_is_deterministic_with(
    patterns: &[cypher::MatchPattern],
    predicate: Option<&cypher::PredicateExpression>,
    mode: Mode<'_>,
) -> bool {
    patterns.iter().all(|pattern| {
        pattern
            .first
            .properties
            .values()
            .all(|value| value_is_deterministic_with(value, mode))
            && pattern.steps.iter().all(|step| {
                step.relationship
                    .properties
                    .values()
                    .chain(step.target.properties.values())
                    .all(|value| value_is_deterministic_with(value, mode))
                    && step
                        .relationship
                        .predicate
                        .as_ref()
                        .is_none_or(|predicate| {
                            predicate_is_deterministic_with(&predicate.kind, mode)
                        })
            })
    }) && predicate.is_none_or(|predicate| predicate_is_deterministic_with(&predicate.kind, mode))
}

pub fn projection_is_deterministic(projection: &cypher::ProjectionClause) -> bool {
    projection_is_deterministic_with(projection, Mode::Static)
}

fn projection_is_deterministic_with(projection: &cypher::ProjectionClause, mode: Mode<'_>) -> bool {
    projection
        .items
        .iter()
        .all(|item| return_is_deterministic_with(&item.expression, mode))
        && projection
            .order_by
            .iter()
            .all(|item| match &item.expression {
                cypher::OrderExpression::Value(value) => scalar_is_deterministic_with(value, mode),
                cypher::OrderExpression::Projection(expression) => {
                    return_is_deterministic_with(expression, mode)
                }
                cypher::OrderExpression::Property { .. }
                | cypher::OrderExpression::Id { .. }
                | cypher::OrderExpression::Column(_) => true,
            })
        && projection
            .predicate
            .as_ref()
            .is_none_or(|predicate| predicate_is_deterministic_with(&predicate.kind, mode))
        && projection
            .offset
            .iter()
            .chain(projection.limit.iter())
            .all(|value| value_is_deterministic_with(value, mode))
}

pub fn graph_options_are_deterministic(options: &cypher::GraphAlgorithmOptions) -> bool {
    graph_options_are_deterministic_with(options, Mode::Static)
}

fn graph_options_are_deterministic_with(
    options: &cypher::GraphAlgorithmOptions,
    mode: Mode<'_>,
) -> bool {
    [
        &options.damping,
        &options.max_iterations,
        &options.max_phases,
        &options.max_levels,
        &options.tolerance,
        &options.normalize_initial,
        &options.resolution,
    ]
    .into_iter()
    .flatten()
    .all(|value| value_is_deterministic_with(value, mode))
}

pub fn value_is_deterministic(value: &cypher::ValueExpression) -> bool {
    value_is_deterministic_with(value, Mode::Static)
}

fn value_is_deterministic_with(value: &cypher::ValueExpression, mode: Mode<'_>) -> bool {
    match &value.kind {
        cypher::ValueExpressionKind::CurrentTimestamp => !matches!(mode, Mode::Static),
        cypher::ValueExpressionKind::List(values) => values
            .iter()
            .all(|value| value_is_deterministic_with(value, mode)),
        cypher::ValueExpressionKind::Timestamp(value)
        | cypher::ValueExpressionKind::Conversion {
            argument: value, ..
        } => value_is_deterministic_with(value, mode),
        // `date()`, `datetime()`, ... read the statement clock, and so does a
        // constructor whose map argument has no keys other than `"timezone"`.
        // Static arguments are checked in `Mode::Static`; parameter arguments
        // are checked against the bound values in `Mode::ClockParameters`.
        cypher::ValueExpressionKind::Temporal {
            function,
            arguments,
        } => match mode {
            Mode::Static => {
                !function.reads_clock(arguments.len())
                    && !arguments.iter().any(value_is_clock_reading_map)
                    && arguments
                        .iter()
                        .all(|value| value_is_deterministic_with(value, mode))
            }
            Mode::ClockParameters(_) => {
                !arguments.iter().any(|argument| match &argument.kind {
                    cypher::ValueExpressionKind::Parameter(name) => mode.is_clock_param(name),
                    _ => false,
                }) && arguments
                    .iter()
                    .all(|value| value_is_deterministic_with(value, mode))
            }
        },
        cypher::ValueExpressionKind::Map(entries) => entries
            .values()
            .all(|value| value_is_deterministic_with(value, mode)),
        cypher::ValueExpressionKind::BindingIndex { .. }
        | cypher::ValueExpressionKind::Literal(_)
        | cypher::ValueExpressionKind::Parameter(_)
        | cypher::ValueExpressionKind::Binding(_)
        | cypher::ValueExpressionKind::BindingProperty { .. } => true,
    }
}

fn value_is_clock_reading_map(value: &cypher::ValueExpression) -> bool {
    match &value.kind {
        cypher::ValueExpressionKind::Map(entries) => entries.keys().all(|key| key == "timezone"),
        cypher::ValueExpressionKind::Literal(value) => {
            hawdb_core::temporal::is_clock_reading_map(value)
        }
        _ => false,
    }
}

pub fn scalar_is_deterministic(expression: &cypher::ScalarExpression) -> bool {
    scalar_is_deterministic_with(expression, Mode::Static)
}

fn scalar_is_deterministic_with(expression: &cypher::ScalarExpression, mode: Mode<'_>) -> bool {
    use cypher::ScalarExpressionKind as Scalar;
    let values_are_deterministic = match &expression.kind {
        Scalar::Value(value) => value_is_deterministic_with(value, mode),
        Scalar::JsonValue { path, .. } | Scalar::JsonString { path, .. } => {
            value_is_deterministic_with(path, mode)
        }
        Scalar::Left { length, .. } => value_is_deterministic_with(length, mode),
        Scalar::DefaultIfNullOrEq { empty, default, .. } => {
            value_is_deterministic_with(empty, mode) && value_is_deterministic_with(default, mode)
        }
        Scalar::DefaultIfNull { default, .. }
        | Scalar::CaseLowerPropertyDefault { default, .. } => {
            value_is_deterministic_with(default, mode)
        }
        Scalar::CasePropertyNotNullOrEq {
            empty,
            non_empty,
            null_or_empty,
            ..
        } => [empty, non_empty, null_or_empty]
            .into_iter()
            .all(|value| value_is_deterministic_with(value, mode)),
        Scalar::CasePropertyEqualsRank {
            branches, default, ..
        } => branches
            .iter()
            .flat_map(|(condition, result)| [condition, result])
            .chain([default])
            .all(|value| value_is_deterministic_with(value, mode)),
        Scalar::CaseCoalesceDifferenceFloorZero { terms, .. } => terms
            .iter()
            .all(|term| value_is_deterministic_with(&term.default, mode)),
        Scalar::PatternPredicate(pattern) | Scalar::PatternComprehension { pattern, .. } => {
            match_is_deterministic_with(std::slice::from_ref(pattern.as_ref()), None, mode)
        }
        Scalar::Variable(_)
        | Scalar::Property { .. }
        | Scalar::Id(_)
        | Scalar::RelationshipType(_)
        | Scalar::Label { .. }
        | Scalar::Coalesce(_)
        | Scalar::Lower(_)
        | Scalar::DatePart { .. }
        | Scalar::Case { .. }
        | Scalar::VectorDistance { .. }
        | Scalar::Binary { .. }
        | Scalar::Not(_)
        | Scalar::IsNull { .. }
        | Scalar::ListFunction { .. }
        | Scalar::StringFunction { .. }
        | Scalar::ListComprehension { .. }
        | Scalar::List(_)
        | Scalar::ListIndex { .. }
        | Scalar::Conversion { .. }
        | Scalar::NumericFunction { .. }
        | Scalar::Reduce { .. }
        | Scalar::RelationshipEndpoint { .. }
        | Scalar::ListSlice { .. }
        | Scalar::Path(_)
        | Scalar::PropertyAccess { .. }
        | Scalar::MapLiteral(_) => true,
        Scalar::ListQuantifier {
            list, predicate, ..
        } => {
            scalar_is_deterministic_with(list, mode)
                && scalar_is_deterministic_with(predicate, mode)
        }
        // A clock read (`date()`) differs between executions; a map
        // argument with no keys other than `"timezone"` reads the clock at run time.
        Scalar::TemporalFunction {
            function,
            arguments,
        } => match mode {
            Mode::Static => {
                !function.reads_clock(arguments.len())
                    && !arguments.iter().any(|argument| {
                        matches!(&argument.kind, Scalar::MapLiteral(entries)
                            if entries.iter().all(|(key, _)| key == "timezone"))
                    })
            }
            Mode::ClockParameters(_) => !arguments.iter().any(|argument| {
                matches!(
                    &argument.kind,
                    Scalar::Value(cypher::ValueExpression {
                        kind: cypher::ValueExpressionKind::Parameter(name),
                        ..
                    }) if mode.is_clock_param(name)
                )
            }),
        },
    };
    values_are_deterministic
        && expression
            .kind
            .all_children(|child| scalar_is_deterministic_with(child, mode))
}

fn return_is_deterministic_with(expression: &cypher::ReturnExpression, mode: Mode<'_>) -> bool {
    match &expression.kind {
        cypher::ReturnExpressionKind::Value(value) => scalar_is_deterministic_with(value, mode),
        cypher::ReturnExpressionKind::Aggregate(cypher::AggregateExpression::Expression {
            argument,
            ..
        }) => return_is_deterministic_with(argument, mode),
        cypher::ReturnExpressionKind::Aggregate(_) | cypher::ReturnExpressionKind::Path(_) => true,
        other => other.all_children(|child| return_is_deterministic_with(child, mode)),
    }
}

fn predicate_is_deterministic_with(predicate: &cypher::PropertyPredicate, mode: Mode<'_>) -> bool {
    use cypher::PropertyPredicate as Predicate;
    match predicate {
        Predicate::And(values) | Predicate::Or(values) => values
            .iter()
            .all(|value| predicate_is_deterministic_with(value, mode)),
        Predicate::Not(value) => predicate_is_deterministic_with(value, mode),
        Predicate::IdEq { value, .. }
        | Predicate::IdNotEq { value, .. }
        | Predicate::IdCompare { value, .. }
        | Predicate::Eq { value, .. }
        | Predicate::NotEq { value, .. }
        | Predicate::Compare { value, .. }
        | Predicate::ListContains { value, .. }
        | Predicate::ListContainsLower { value, .. }
        | Predicate::Contains { value, .. }
        | Predicate::StartsWith { value, .. }
        | Predicate::EndsWith { value, .. }
        | Predicate::RegexMatch { pattern: value, .. }
        | Predicate::ParameterEq { right: value, .. }
        | Predicate::ParameterNotEq { right: value, .. }
        | Predicate::IdIn { values: value, .. }
        | Predicate::In { values: value, .. } => value_is_deterministic_with(value, mode),
        Predicate::ExpressionIn { expression, values } => {
            scalar_is_deterministic_with(expression, mode)
                && value_is_deterministic_with(values, mode)
        }
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            scalar_is_deterministic_with(expression, mode)
                && scalar_is_deterministic_with(value, mode)
        }
        Predicate::ExpressionRegexMatch {
            expression,
            pattern,
        } => {
            scalar_is_deterministic_with(expression, mode)
                && value_is_deterministic_with(pattern, mode)
        }
        Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. }
        | Predicate::IsNull { .. }
        | Predicate::IsNotNull { .. }
        | Predicate::ParameterIsNull { .. }
        | Predicate::ParameterIsNotNull { .. } => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_aggregate_return_expressions_check_leaf_determinism() {
        for query in [
            "MATCH (n:Item) RETURN COALESCE(MAX(n.ts), datetime()) AS latest",
            "MATCH (n:Item) RETURN CASE WHEN MAX(n.ts) IS NOT NULL THEN MAX(n.ts) ELSE datetime() END AS latest",
            "MATCH (n:Item) RETURN [COUNT(n), datetime()] AS pair",
        ] {
            let pipeline = cypher::parse_pipeline(query).unwrap();
            let cypher::ClauseKind::Return(projection) = &pipeline.clauses.last().unwrap().kind
            else {
                panic!("expected RETURN");
            };
            assert!(
                !return_is_deterministic_with(&projection.items[0].expression, Mode::Static),
                "expected non-deterministic: {query}"
            );
        }
        for query in [
            "MATCH (n:Item) RETURN COALESCE(MAX(n.ts), 0) AS latest",
            "MATCH (n:Item) RETURN CASE WHEN MAX(n.ts) IS NOT NULL THEN MAX(n.ts) ELSE n.created_at END AS latest",
            "MATCH (n:Item) RETURN lower(MAX(n.name)) AS name",
            "MATCH (n:Item) RETURN [COUNT(n), MAX(n.score)] AS pair",
        ] {
            let pipeline = cypher::parse_pipeline(query).unwrap();
            let cypher::ClauseKind::Return(projection) = &pipeline.clauses.last().unwrap().kind
            else {
                panic!("expected RETURN");
            };
            assert!(
                return_is_deterministic_with(&projection.items[0].expression, Mode::Static),
                "expected deterministic: {query}"
            );
        }
    }

    #[test]
    fn clock_reading_parameters_only_bypass_when_passed_to_temporal_constructors() {
        let map_with = |entries: &[(&str, Value)]| {
            Value::Map(
                entries
                    .iter()
                    .map(|(k, v)| ((*k).to_string(), v.clone()))
                    .collect(),
            )
        };
        let empty = BTreeMap::from([("props".to_string(), map_with(&[]))]);
        let tz = BTreeMap::from([(
            "tz".to_string(),
            map_with(&[("timezone", Value::String("+01:00".into()))]),
        )]);
        let upper_tz = BTreeMap::from([(
            "tz".to_string(),
            map_with(&[("TIMEZONE", Value::String("+01:00".into()))]),
        )]);
        let empty_tz = BTreeMap::from([("tz".to_string(), map_with(&[]))]);

        let parse = |query: &str| {
            cypher::Statement::Pipeline(Box::new(cypher::parse_pipeline(query).unwrap()))
        };

        assert!(!statement_has_clock_reading_parameter(
            &parse("MATCH (n:Item) RETURN n.id, $props AS props"),
            &empty,
        ));
        assert!(!statement_has_clock_reading_parameter(
            &parse("RETURN datetime() AS now, $props AS props"),
            &empty,
        ));
        assert!(statement_has_clock_reading_parameter(
            &parse("RETURN datetime($tz) AS dt"),
            &tz,
        ));
        assert!(statement_has_clock_reading_parameter(
            &parse("RETURN datetime($tz) AS dt"),
            &empty_tz,
        ));
        assert!(!statement_has_clock_reading_parameter(
            &parse("RETURN datetime($tz) AS dt"),
            &upper_tz,
        ));
        assert!(statement_has_clock_reading_parameter(
            &parse("MATCH (e:Event) WHERE e.at < datetime($tz) RETURN e.id"),
            &tz,
        ));
        assert!(statement_has_clock_reading_parameter(
            &parse("MATCH (e:Event) RETURN COALESCE(e.at, datetime($tz)) AS dt"),
            &empty_tz,
        ));
        // Exact case-sensitive matching for literal map arguments too.
        let pipeline =
            cypher::parse_pipeline("RETURN datetime({TIMEZONE: '+01:00'}) AS dt").unwrap();
        let cypher::ClauseKind::Return(projection) = &pipeline.clauses.last().unwrap().kind else {
            panic!("expected RETURN");
        };
        assert!(return_is_deterministic_with(
            &projection.items[0].expression,
            Mode::Static
        ));
    }
}
