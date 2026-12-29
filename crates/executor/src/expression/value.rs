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

use super::predicate::{predicate_comparison_truth, PredicateTruth};
use super::*;
use hawdb_plan_cypher::ScalarBinaryOp;

mod borrowed;
pub(crate) use borrowed::{
    evaluate_projection_borrowed, evaluate_projection_in_graph, node_value_bytes,
    relationship_value_bytes, ExpressionGraph, ProjectedValue,
};
pub(super) use borrowed::{evaluate_projection_in_graph_with_work, ListWork};

pub fn insert_projected_value<V>(values: &mut BTreeMap<String, V>, name: &str, value: V) {
    let mut candidate = name.to_string();
    let mut suffix = 2;
    loop {
        match values.entry(candidate) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(value);
                return;
            }
            std::collections::btree_map::Entry::Occupied(_) => {
                candidate = format!("{name}#{suffix}");
                suffix += 1;
            }
        }
    }
}

pub fn project_value(item: &Projection, catalog: &Catalog, binding: &Binding) -> Result<Value> {
    evaluate_projection_expression(&item.expression, catalog, binding)
}

pub fn evaluate_projection_expression(
    expression: &ProjectionExpression,
    catalog: &Catalog,
    binding: &Binding,
) -> Result<Value> {
    evaluate_projection_borrowed(expression, catalog, binding, None).map(ProjectedValue::into_owned)
}

fn coalesce_difference(
    binding: &Binding,
    variable: &str,
    terms: &[CoalesceDifferenceProjectionTerm],
) -> Result<i64> {
    let Some((first, rest)) = terms.split_first() else {
        return Err(HawDBError::Execution(
            "coalesce difference requires at least one term".to_string(),
        ));
    };
    let mut value = coalesce_integer_term(binding, variable, first)?;
    for term in rest {
        value -= coalesce_integer_term(binding, variable, term)?;
    }
    Ok(value)
}

fn coalesce_integer_term(
    binding: &Binding,
    variable: &str,
    term: &CoalesceDifferenceProjectionTerm,
) -> Result<i64> {
    match binding_property(binding, variable, &term.property) {
        Some(Value::Int(value)) => Ok(*value),
        Some(Value::Null) | None => integer_value(&term.default, "COALESCE default"),
        Some(value) => Err(HawDBError::Execution(format!(
            "COALESCE difference requires integer property '{}.{}', got {value:?}",
            variable, term.property
        ))),
    }
}

fn integer_value(value: &Value, context: &str) -> Result<i64> {
    match value {
        Value::Int(value) => Ok(*value),
        value => Err(HawDBError::Execution(format!(
            "{context} requires an integer value, got {value:?}"
        ))),
    }
}

fn timestamp_date_part(part: DatePart, nanos: i64) -> i64 {
    let days = div_floor(nanos, 86_400_000_000_000);
    let (year, month, _) = civil_from_days(days);
    match part {
        DatePart::Year => year as i64,
        DatePart::Month => month as i64,
    }
}

fn div_floor(value: i64, divisor: i64) -> i64 {
    let quotient = value / divisor;
    let remainder = value % divisor;
    if remainder != 0 && ((remainder < 0) != (divisor < 0)) {
        quotient - 1
    } else {
        quotient
    }
}

fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let days = days + 719_468;
    let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    let year = year + i64::from(month <= 2);
    (year as i32, month as u32, day as u32)
}

fn binding_declares_variable(binding: &Binding, variable: &str) -> bool {
    binding_has_variable(binding, variable) || binding.values.get(variable) == Some(&Value::Null)
}

pub fn binding_has_variable(binding: &Binding, variable: &str) -> bool {
    binding.nodes.contains_key(variable) || binding.relationships.contains_key(variable)
}

pub fn binding_property<'a>(
    binding: &'a Binding,
    variable: &str,
    property: &str,
) -> Option<&'a Value> {
    binding
        .nodes
        .get(variable)
        .and_then(|node| node.properties.get(property))
        .or_else(|| {
            binding
                .relationships
                .get(variable)
                .and_then(|relationship| relationship.properties.get(property))
        })
}

pub fn binding_value(binding: &Binding, catalog: &Catalog, variable: &str) -> Option<Value> {
    binding
        .nodes
        .get(variable)
        .map(|node| node_value(node, catalog))
        .or_else(|| {
            binding
                .relationships
                .get(variable)
                .map(|relationship| relationship_value(relationship, catalog))
        })
        .or_else(|| (binding.values.get(variable) == Some(&Value::Null)).then_some(Value::Null))
}

/// Map keys of the value bound to a shortest-path variable. Returning a path
/// variable yields this map; path functions read it.
pub(crate) const PATH_LENGTH_KEY: &str = "length";
pub(crate) const PATH_NODES_KEY: &str = "nodes";
pub(crate) const PATH_RELATIONSHIPS_KEY: &str = "relationships";

/// Builds a path value from ordered node and relationship values.
pub(crate) fn path_value(nodes: Vec<Value>, relationships: Vec<Value>) -> Value {
    Value::Map(BTreeMap::from([
        (
            PATH_LENGTH_KEY.to_string(),
            Value::Int(relationships.len() as i64),
        ),
        (PATH_NODES_KEY.to_string(), Value::List(nodes)),
        (
            PATH_RELATIONSHIPS_KEY.to_string(),
            Value::List(relationships),
        ),
    ]))
}

/// Builds a path value carrying only its length (`length(p)` / `p IS NULL`).
pub(crate) fn path_length_value(length: usize) -> Value {
    Value::Map(BTreeMap::from([(
        PATH_LENGTH_KEY.to_string(),
        Value::Int(length as i64),
    )]))
}

/// Builds a path value carrying only its length and projected node values.
pub(crate) fn path_nodes_value(length: usize, nodes: Vec<Value>) -> Value {
    Value::Map(BTreeMap::from([
        (PATH_LENGTH_KEY.to_string(), Value::Int(length as i64)),
        (PATH_NODES_KEY.to_string(), Value::List(nodes)),
    ]))
}

pub(crate) fn node_value(node: &NodeRecord, catalog: &Catalog) -> Value {
    build_node_value(node.id, &node.labels, node.properties.clone(), catalog)
}

pub(crate) fn node_value_owned(node: std::sync::Arc<NodeRecord>, catalog: &Catalog) -> Value {
    match std::sync::Arc::try_unwrap(node) {
        Ok(record) => build_node_value(record.id, &record.labels, record.properties, catalog),
        Err(shared) => build_node_value(
            shared.id,
            &shared.labels,
            shared.properties.clone(),
            catalog,
        ),
    }
}

fn build_node_value(
    id: hawdb_storage_contracts::NodeId,
    labels: &std::collections::BTreeSet<hawdb_core::LabelId>,
    mut values: BTreeMap<String, Value>,
    catalog: &Catalog,
) -> Value {
    values.insert("_id".to_string(), Value::Int(id.0 as i64));
    values.insert(
        "labels".to_string(),
        Value::List(
            labels
                .iter()
                .filter_map(|label_id| catalog.label_name(*label_id))
                .map(|label| Value::String(label.to_string()))
                .collect(),
        ),
    );
    Value::Map(values)
}

pub(crate) fn relationship_value(relationship: &RelRecord, catalog: &Catalog) -> Value {
    build_relationship_value(
        relationship.id,
        relationship.source,
        relationship.target,
        relationship.rel_type,
        relationship.properties.clone(),
        catalog,
    )
}

pub(crate) fn relationship_value_owned(relationship: RelRecord, catalog: &Catalog) -> Value {
    build_relationship_value(
        relationship.id,
        relationship.source,
        relationship.target,
        relationship.rel_type,
        relationship.properties,
        catalog,
    )
}

pub(crate) fn relationship_value_arc_owned(
    relationship: std::sync::Arc<RelRecord>,
    catalog: &Catalog,
) -> Value {
    match std::sync::Arc::try_unwrap(relationship) {
        Ok(record) => relationship_value_owned(record, catalog),
        Err(shared) => relationship_value(&shared, catalog),
    }
}

fn build_relationship_value(
    id: hawdb_storage_contracts::RelId,
    source: hawdb_storage_contracts::NodeId,
    target: hawdb_storage_contracts::NodeId,
    rel_type: hawdb_core::RelTypeId,
    mut values: BTreeMap<String, Value>,
    catalog: &Catalog,
) -> Value {
    values.insert("_id".to_string(), Value::Int(id.0 as i64));
    values.insert("source_id".to_string(), Value::Int(source.0 as i64));
    values.insert("target_id".to_string(), Value::Int(target.0 as i64));
    values.insert(
        "type".to_string(),
        catalog
            .rel_type_name(rel_type)
            .map(|rel_type| Value::String(rel_type.to_string()))
            .unwrap_or(Value::Null),
    );
    Value::Map(values)
}

pub(super) fn binding_id(binding: &Binding, variable: &str) -> Option<Value> {
    binding
        .nodes
        .get(variable)
        .map(|node| Value::Int(node.id.0 as i64))
        .or_else(|| {
            binding
                .relationships
                .get(variable)
                .map(|relationship| Value::Int(relationship.id.0 as i64))
        })
}

pub fn binding_identity_key(binding: &Binding, variable: &str) -> Option<(u8, u64)> {
    binding
        .nodes
        .get(variable)
        .map(|node| (0, node.id.0))
        .or_else(|| {
            binding
                .relationships
                .get(variable)
                .map(|relationship| (1, relationship.id.0))
        })
}

/// Resolves a graph variable binding to its identity key (`Some(Some((kind, id)))`),
/// `NULL` (`Some(None)`), or missing (`None`, leaving the caller to raise the
/// standard missing-variable error).
pub(super) fn graph_variable_identity(
    binding: &Binding,
    variable: &str,
) -> Option<Option<(u8, u64)>> {
    if let Some(key) = binding_identity_key(binding, variable) {
        return Some(Some(key));
    }
    (binding.values.get(variable) == Some(&Value::Null)).then_some(None)
}

/// Compares two graph variables by `(entity_kind, id)` without materializing
/// `node_value` / `relationship_value` maps or cloning properties (#1484).
/// Returns `None` when either variable is missing so the caller can fall back
/// to the standard evaluation error path.
pub(super) fn compare_graph_variables(
    binding: &Binding,
    left: &str,
    right: &str,
) -> Option<Option<bool>> {
    match (
        graph_variable_identity(binding, left)?,
        graph_variable_identity(binding, right)?,
    ) {
        (Some(left), Some(right)) => Some(Some(left == right)),
        (None, _) | (_, None) => Some(None),
    }
}

/// Evaluates `variable IN [v1, v2, ...]` directly by `(entity_kind, id)` when
/// every list element is a graph variable or `NULL` literal, avoiding full
/// entity map materialization and property clones (#1484).
/// Returns `Ok(None)` when any variable is missing so standard error reporting
/// stays intact.
pub(super) fn graph_variable_in_list(
    binding: &Binding,
    variable: &str,
    items: &[ProjectionExpression],
    work: &ListWork,
) -> Result<Option<Value>> {
    if !items.iter().all(|item| {
        matches!(
            item,
            ProjectionExpression::Variable { .. } | ProjectionExpression::Literal(Value::Null)
        )
    }) {
        return Ok(None);
    }
    let Some(target) = graph_variable_identity(binding, variable) else {
        return Ok(None);
    };
    let mut matched = false;
    let mut unknown = false;
    for item in items {
        let candidate = match item {
            ProjectionExpression::Variable { variable } => {
                let Some(id) = graph_variable_identity(binding, variable) else {
                    return Ok(None);
                };
                id
            }
            ProjectionExpression::Literal(Value::Null) => None,
            _ => unreachable!("checked above"),
        };
        match (target, candidate) {
            (Some(target), Some(candidate)) if target == candidate => matched = true,
            (None, _) | (_, None) => unknown = true,
            (Some(_), Some(_)) => {}
        }
    }
    work.charge(items.len())?;
    Ok(Some(if matched {
        Value::Bool(true)
    } else if unknown {
        Value::Null
    } else {
        Value::Bool(false)
    }))
}

fn scalar_truth(value: &Value) -> Result<PredicateTruth> {
    match value {
        Value::Bool(value) => Ok(PredicateTruth::from_bool(*value)),
        Value::Null => Ok(PredicateTruth::Unknown),
        value => Err(HawDBError::Execution(format!(
            "CASE condition requires a boolean value, got {value:?}"
        ))),
    }
}

fn truth_value(truth: PredicateTruth) -> Value {
    match truth {
        PredicateTruth::True => Value::Bool(true),
        PredicateTruth::False => Value::Bool(false),
        PredicateTruth::Unknown => Value::Null,
    }
}

/// The byte length of `left + right` when `+` concatenates strings: both
/// operands are strings, or one is a string and the other `NULL`. Kùzu reads
/// a `NULL` operand of a string concatenation as the empty string.
fn concatenation_bytes(left: &Value, right: &Value) -> Option<usize> {
    match (left, right) {
        (Value::String(left), Value::String(right)) => Some(left.len().saturating_add(right.len())),
        (Value::String(text), Value::Null) | (Value::Null, Value::String(text)) => Some(text.len()),
        _ => None,
    }
}

fn concatenate(left: &Value, right: &Value, bytes: usize) -> Value {
    let mut output = String::with_capacity(bytes);
    for value in [left, right] {
        if let Value::String(text) = value {
            output.push_str(text);
        }
    }
    Value::String(output)
}

fn evaluate_arithmetic(left: &Value, op: ScalarBinaryOp, right: &Value) -> Result<Value> {
    if op == ScalarBinaryOp::Add
        && let Some(bytes) = concatenation_bytes(left, right)
    {
        return Ok(concatenate(left, right, bytes));
    }
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Value::Null);
    }
    let temporal_op = match op {
        ScalarBinaryOp::Add => hawdb_core::temporal::TemporalArithmeticOp::Add,
        ScalarBinaryOp::Subtract => hawdb_core::temporal::TemporalArithmeticOp::Subtract,
        ScalarBinaryOp::Multiply => hawdb_core::temporal::TemporalArithmeticOp::Multiply,
        ScalarBinaryOp::Divide => hawdb_core::temporal::TemporalArithmeticOp::Divide,
        ScalarBinaryOp::Remainder => hawdb_core::temporal::TemporalArithmeticOp::Remainder,
        _ => unreachable!("arithmetic operators only"),
    };
    if let Some(result) = hawdb_core::temporal::arithmetic(left, temporal_op, right) {
        return result.map_err(HawDBError::from_execution_error);
    }
    use hawdb_core::numeric::{evaluate_numeric, NumericBinaryOp};
    let op = match op {
        ScalarBinaryOp::Add => NumericBinaryOp::Add,
        ScalarBinaryOp::Subtract => NumericBinaryOp::Subtract,
        ScalarBinaryOp::Multiply => NumericBinaryOp::Multiply,
        ScalarBinaryOp::Divide => NumericBinaryOp::Divide,
        ScalarBinaryOp::Remainder => NumericBinaryOp::Remainder,
        _ => unreachable!("arithmetic operators only"),
    };
    evaluate_numeric(left.as_ref(), op, right.as_ref())
}

#[cfg(test)]
mod case_tests {
    use super::*;

    fn literal(value: Value) -> ProjectionExpression {
        ProjectionExpression::Literal(value)
    }
    fn evaluate(expression: &ProjectionExpression) -> Result<Value> {
        evaluate_projection_expression(
            expression,
            &Catalog::default(),
            &Binding::values(BTreeMap::new()),
        )
    }
    fn invalid() -> ProjectionExpression {
        ProjectionExpression::Lower(Box::new(literal(Value::Int(7))))
    }

    #[test]
    fn derived_column_rank_matches_generic_case_across_types_and_missing_values() {
        let values = [
            Value::Null,
            Value::String("first".into()),
            Value::String("first second".into()),
            Value::Int(1),
            Value::Bool(true),
            Value::Float(1.5),
            Value::List(vec![Value::Int(1)]),
        ];
        for raw in &values {
            for normalized in &values {
                let binary = |op, value: &Value| ProjectionExpression::Binary {
                    left: Box::new(ProjectionExpression::Column("value".into())),
                    op,
                    right: Box::new(literal(value.clone())),
                };
                let generic = ProjectionExpression::Case {
                    operand: None,
                    branches: vec![
                        (binary(ScalarBinaryOp::Eq, raw), literal(Value::Int(3))),
                        (
                            binary(ScalarBinaryOp::Eq, normalized),
                            literal(Value::Int(3)),
                        ),
                        (
                            binary(ScalarBinaryOp::Contains, raw),
                            literal(Value::Int(2)),
                        ),
                        (
                            binary(ScalarBinaryOp::Contains, normalized),
                            literal(Value::Int(2)),
                        ),
                    ],
                    otherwise: Some(Box::new(literal(Value::Int(1)))),
                };
                let specialized = ProjectionExpression::CaseColumnSearchRank(Box::new(
                    hawdb_plan_cypher::CaseColumnSearchRankProjection {
                        column: "value".into(),
                        raw_query: raw.clone(),
                        normalized_query: normalized.clone(),
                        exact_rank: Value::Int(3),
                        contains_rank: Value::Int(2),
                        fallback_rank: Value::Int(1),
                    },
                ));
                for column in values.iter().map(Some).chain([None]) {
                    let binding = Binding::values(
                        column
                            .map(|value| BTreeMap::from([("value".into(), value.clone())]))
                            .unwrap_or_default(),
                    );
                    let evaluate = |expression| {
                        evaluate_projection_expression(expression, &Catalog::default(), &binding)
                            .map_err(|error| error.to_string())
                    };
                    assert_eq!(
                        evaluate(&specialized),
                        evaluate(&generic),
                        "raw={raw:?} normalized={normalized:?} column={column:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn derived_entity_rank_matches_generic_case_for_values_nulls_and_errors() {
        let property = |property: &str| ProjectionExpression::Property {
            variable: "n".into(),
            property: property.into(),
        };
        let comparison = |query: Value| ProjectionExpression::Binary {
            left: Box::new(ProjectionExpression::Lower(Box::new(property("name")))),
            op: ScalarBinaryOp::Eq,
            right: Box::new(literal(query)),
        };
        let raw = Value::String("first".into());
        let normalized = Value::String("second".into());
        let alias = Value::String("alias".into());
        let generic = ProjectionExpression::Case {
            operand: None,
            branches: vec![
                (comparison(raw.clone()), literal(Value::Int(0))),
                (comparison(normalized.clone()), literal(Value::Int(0))),
                (
                    ProjectionExpression::Binary {
                        left: Box::new(property("aliases")),
                        op: ScalarBinaryOp::ListContains,
                        right: Box::new(literal(alias.clone())),
                    },
                    literal(Value::Int(1)),
                ),
            ],
            otherwise: Some(Box::new(literal(Value::Int(2)))),
        };
        let specialized = ProjectionExpression::CaseEntitySearchRank(Box::new(
            hawdb_plan_cypher::CaseEntitySearchRankProjection {
                variable: "n".into(),
                name_property: "name".into(),
                aliases_property: "aliases".into(),
                raw_query: raw,
                normalized_query: normalized,
                raw_input: alias.clone(),
                exact_rank: Value::Int(0),
                alias_rank: Value::Int(1),
                fallback_rank: Value::Int(2),
            },
        ));
        for name in [
            None,
            Some(Value::Null),
            Some(Value::String("FIRST".into())),
            Some(Value::String("SECOND".into())),
            Some(Value::String("other".into())),
            Some(Value::Int(5)),
            Some(Value::Bool(false)),
        ] {
            for aliases in [
                Value::Null,
                Value::List(vec![alias.clone()]),
                Value::List(vec![]),
                Value::Int(7),
            ] {
                let mut properties = BTreeMap::from([("aliases".into(), aliases)]);
                if let Some(name) = &name {
                    properties.insert("name".into(), name.clone());
                }
                let mut binding = Binding::values(BTreeMap::new());
                binding.nodes.insert(
                    "n".into(),
                    NodeRecord {
                        id: hawdb_storage_contracts::NodeId(1),
                        labels: Default::default(),
                        properties,
                    },
                );
                let evaluate = |expression| {
                    evaluate_projection_expression(expression, &Catalog::default(), &binding)
                        .map_err(|error| error.to_string())
                };
                assert_eq!(evaluate(&specialized), evaluate(&generic));
            }
        }
    }

    #[test]
    fn case_is_lazy_and_null_does_not_select_a_branch() {
        let expression = ProjectionExpression::Case {
            operand: None,
            branches: vec![
                (literal(Value::Null), invalid()),
                (literal(Value::Bool(true)), literal(Value::Int(9))),
                (invalid(), invalid()),
            ],
            otherwise: Some(Box::new(invalid())),
        };
        assert_eq!(evaluate(&expression).unwrap(), Value::Int(9));
        let expression = ProjectionExpression::Case {
            operand: None,
            branches: vec![(literal(Value::Bool(false)), invalid())],
            otherwise: None,
        };
        assert_eq!(evaluate(&expression).unwrap(), Value::Null);
    }

    #[test]
    fn simple_case_null_does_not_equal_null_and_selected_errors_propagate() {
        let expression = ProjectionExpression::Case {
            operand: Some(Box::new(literal(Value::Null))),
            branches: vec![(literal(Value::Null), invalid())],
            otherwise: Some(Box::new(literal(Value::Int(4)))),
        };
        assert_eq!(evaluate(&expression).unwrap(), Value::Int(4));
        for condition in [literal(Value::Int(1)), literal(Value::Bool(true))] {
            let expression = ProjectionExpression::Case {
                operand: None,
                branches: vec![(condition, invalid())],
                otherwise: None,
            };
            assert!(evaluate(&expression).is_err());
        }
    }

    #[test]
    fn conditional_boolean_operators_preserve_three_valued_truth_and_short_circuit() {
        let values = [Value::Bool(false), Value::Bool(true), Value::Null];
        let and = [
            [Some(false), Some(false), Some(false)],
            [Some(false), Some(true), None],
            [Some(false), None, None],
        ];
        let or = [
            [Some(false), Some(true), None],
            [Some(true), Some(true), Some(true)],
            [None, Some(true), None],
        ];
        for (op, truth) in [(ScalarBinaryOp::And, and), (ScalarBinaryOp::Or, or)] {
            for (i, left) in values.iter().enumerate() {
                for (j, right) in values.iter().enumerate() {
                    let expression = ProjectionExpression::Binary {
                        left: Box::new(literal(left.clone())),
                        op,
                        right: Box::new(literal(right.clone())),
                    };
                    assert_eq!(
                        evaluate(&expression).unwrap(),
                        truth[i][j].map(Value::Bool).unwrap_or(Value::Null)
                    );
                }
            }
        }
        for (op, left) in [(ScalarBinaryOp::And, false), (ScalarBinaryOp::Or, true)] {
            let expression = ProjectionExpression::Binary {
                left: Box::new(literal(Value::Bool(left))),
                op,
                right: Box::new(invalid()),
            };
            assert_eq!(evaluate(&expression).unwrap(), Value::Bool(left));
        }
        assert_eq!(
            evaluate(&ProjectionExpression::Not(Box::new(literal(Value::Null)))).unwrap(),
            Value::Null
        );
    }
}

#[cfg(test)]
mod arithmetic_tests {
    use super::*;

    #[test]
    fn arithmetic_preserves_numeric_types_and_nulls() {
        for (op, left, right, expected) in [
            (
                ScalarBinaryOp::Add,
                Value::Int(2),
                Value::Int(3),
                Value::Int(5),
            ),
            (
                ScalarBinaryOp::Subtract,
                Value::Int(2),
                Value::Int(3),
                Value::Int(-1),
            ),
            (
                ScalarBinaryOp::Multiply,
                Value::Int(2),
                Value::Int(3),
                Value::Int(6),
            ),
            (
                ScalarBinaryOp::Divide,
                Value::Int(7),
                Value::Int(3),
                Value::Int(2),
            ),
            (
                ScalarBinaryOp::Remainder,
                Value::Int(-7),
                Value::Int(3),
                Value::Int(-1),
            ),
            (
                ScalarBinaryOp::Add,
                Value::Float(1.5),
                Value::Int(2),
                Value::Float(3.5),
            ),
            (
                ScalarBinaryOp::Divide,
                Value::Int(7),
                Value::Float(2.0),
                Value::Float(3.5),
            ),
            (
                ScalarBinaryOp::Multiply,
                Value::Int(7),
                Value::Null,
                Value::Null,
            ),
            (ScalarBinaryOp::Add, Value::Null, Value::Int(7), Value::Null),
            (
                ScalarBinaryOp::Add,
                Value::String("ab".into()),
                Value::String("cd".into()),
                Value::String("abcd".into()),
            ),
            (
                ScalarBinaryOp::Add,
                Value::Null,
                Value::String("cd".into()),
                Value::String("cd".into()),
            ),
            (
                ScalarBinaryOp::Add,
                Value::String("ab".into()),
                Value::Null,
                Value::String("ab".into()),
            ),
            (
                ScalarBinaryOp::Add,
                Value::Decimal("9007199254740993.01".parse().unwrap()),
                Value::Decimal("0.0001".parse().unwrap()),
                Value::Decimal("9007199254740993.0101".parse().unwrap()),
            ),
            (
                ScalarBinaryOp::Multiply,
                Value::Decimal("1.25".parse().unwrap()),
                Value::Int(3),
                Value::Decimal("3.75".parse().unwrap()),
            ),
        ] {
            assert_eq!(evaluate_arithmetic(&left, op, &right).unwrap(), expected);
        }
    }

    #[test]
    fn arithmetic_errors_propagate_through_projection() {
        let catalog = Catalog::default();
        let binding = Binding::values(BTreeMap::new());
        for (op, left, right, message) in [
            (
                ScalarBinaryOp::Add,
                Value::Int(i64::MAX),
                Value::Int(1),
                "overflow",
            ),
            (
                ScalarBinaryOp::Divide,
                Value::Int(i64::MIN),
                Value::Int(-1),
                "overflow",
            ),
            (
                ScalarBinaryOp::Remainder,
                Value::Int(i64::MIN),
                Value::Int(-1),
                "overflow",
            ),
            (
                ScalarBinaryOp::Divide,
                Value::Int(1),
                Value::Int(0),
                "division by zero",
            ),
            (
                ScalarBinaryOp::Remainder,
                Value::Float(1.0),
                Value::Float(-0.0),
                "division by zero",
            ),
            (
                ScalarBinaryOp::Add,
                Value::String("1".to_string()),
                Value::Int(1),
                "numeric operands",
            ),
            (
                ScalarBinaryOp::Multiply,
                Value::Float(f64::MAX),
                Value::Float(2.0),
                "non-finite",
            ),
        ] {
            let expression = ProjectionExpression::Binary {
                left: Box::new(ProjectionExpression::Literal(left)),
                op,
                right: Box::new(ProjectionExpression::Literal(right)),
            };
            let error =
                evaluate_projection_expression(&expression, &catalog, &binding).unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
    }

    #[test]
    fn graph_variable_comparisons_and_in_list_use_identity_with_three_valued_logic() {
        use crate::binding::GraphSlots;
        use hawdb_core::ids::{NodeId, RelId};
        use hawdb_core::RelTypeId;
        use std::collections::BTreeSet;

        let catalog = Catalog::default();
        let node_with_name = NodeRecord {
            id: NodeId(7),
            labels: BTreeSet::new(),
            properties: BTreeMap::from([("name".to_string(), Value::String("alice".into()))]),
        };
        let node_empty = NodeRecord {
            id: NodeId(7),
            labels: BTreeSet::new(),
            properties: BTreeMap::new(),
        };
        let node_other = NodeRecord {
            id: NodeId(9),
            labels: BTreeSet::new(),
            properties: BTreeMap::new(),
        };
        let rel_a = RelRecord {
            id: RelId(7),
            source: NodeId(1),
            target: NodeId(2),
            rel_type: RelTypeId(1),
            properties: BTreeMap::from([("weight".to_string(), Value::Int(10))]),
        };
        let rel_a_empty = RelRecord {
            id: RelId(7),
            source: NodeId(1),
            target: NodeId(2),
            rel_type: RelTypeId(1),
            properties: BTreeMap::new(),
        };
        let binding = Binding {
            values: BTreeMap::from([("missing_opt".to_string(), Value::Null)]),
            nodes: GraphSlots::from(BTreeMap::from([
                ("a".to_string(), node_with_name),
                ("a_proj".to_string(), node_empty),
                ("b".to_string(), node_other),
            ])),
            relationships: GraphSlots::from(BTreeMap::from([
                ("r1".to_string(), rel_a),
                ("r2".to_string(), rel_a_empty),
            ])),
        };
        let var = |name: &str| ProjectionExpression::Variable {
            variable: name.to_string(),
        };
        let eval = |expr: &ProjectionExpression| {
            evaluate_projection_expression(expr, &catalog, &binding).unwrap()
        };

        // Equality / inequality compare identity even when projected property sets differ.
        assert_eq!(
            compare_graph_variables(&binding, "a", "a_proj"),
            Some(Some(true))
        );
        assert_eq!(
            compare_graph_variables(&binding, "a", "b"),
            Some(Some(false))
        );
        assert_eq!(
            compare_graph_variables(&binding, "r1", "r2"),
            Some(Some(true))
        );
        assert_eq!(
            compare_graph_variables(&binding, "a", "r1"),
            Some(Some(false))
        );
        assert_eq!(
            compare_graph_variables(&binding, "a", "missing_opt"),
            Some(None)
        );
        assert_eq!(compare_graph_variables(&binding, "a", "absent"), None);

        assert_eq!(
            eval(&ProjectionExpression::Binary {
                left: Box::new(var("a")),
                op: ScalarBinaryOp::Eq,
                right: Box::new(var("a_proj")),
            }),
            Value::Bool(true)
        );
        assert_eq!(
            eval(&ProjectionExpression::Binary {
                left: Box::new(var("a")),
                op: ScalarBinaryOp::NotEq,
                right: Box::new(var("a_proj")),
            }),
            Value::Bool(false)
        );
        assert_eq!(
            eval(&ProjectionExpression::Binary {
                left: Box::new(var("r1")),
                op: ScalarBinaryOp::Eq,
                right: Box::new(var("r2")),
            }),
            Value::Bool(true)
        );
        // Node vs relationship with same numeric id are distinct.
        assert_eq!(
            eval(&ProjectionExpression::Binary {
                left: Box::new(var("a")),
                op: ScalarBinaryOp::Eq,
                right: Box::new(var("r1")),
            }),
            Value::Bool(false)
        );
        // Three-valued logic with optional-match NULL variable.
        assert_eq!(
            eval(&ProjectionExpression::Binary {
                left: Box::new(var("a")),
                op: ScalarBinaryOp::Eq,
                right: Box::new(var("missing_opt")),
            }),
            Value::Null
        );
        assert_eq!(
            eval(&ProjectionExpression::IsNull {
                expression: Box::new(var("a")),
                negated: false,
            }),
            Value::Bool(false)
        );
        assert_eq!(
            eval(&ProjectionExpression::IsNull {
                expression: Box::new(var("missing_opt")),
                negated: false,
            }),
            Value::Bool(true)
        );
        assert_eq!(
            eval(&ProjectionExpression::IsNull {
                expression: Box::new(var("missing_opt")),
                negated: true,
            }),
            Value::Bool(false)
        );

        // `variable IN [v1, null, v2]` fast path preserves 3VL and missing-variable errors.
        assert_eq!(
            eval(&ProjectionExpression::Binary {
                left: Box::new(var("a")),
                op: ScalarBinaryOp::In,
                right: Box::new(ProjectionExpression::List(vec![
                    var("b"),
                    ProjectionExpression::Literal(Value::Null),
                    var("a_proj"),
                ])),
            }),
            Value::Bool(true)
        );
        assert_eq!(
            eval(&ProjectionExpression::Binary {
                left: Box::new(var("b")),
                op: ScalarBinaryOp::In,
                right: Box::new(ProjectionExpression::List(vec![
                    var("a"),
                    ProjectionExpression::Literal(Value::Null),
                ])),
            }),
            Value::Null
        );
        assert_eq!(
            eval(&ProjectionExpression::Binary {
                left: Box::new(var("missing_opt")),
                op: ScalarBinaryOp::In,
                right: Box::new(ProjectionExpression::List(vec![])),
            }),
            Value::Bool(false)
        );
        assert_eq!(
            eval(&ProjectionExpression::Binary {
                left: Box::new(var("missing_opt")),
                op: ScalarBinaryOp::In,
                right: Box::new(ProjectionExpression::List(vec![var("a")])),
            }),
            Value::Null
        );
        let missing_err = evaluate_projection_expression(
            &ProjectionExpression::Binary {
                left: Box::new(var("a")),
                op: ScalarBinaryOp::In,
                right: Box::new(ProjectionExpression::List(vec![var("a_proj"), var("nope")])),
            },
            &catalog,
            &binding,
        )
        .unwrap_err();
        assert!(
            missing_err.to_string().contains("missing variable 'nope'"),
            "{missing_err}"
        );
    }
}
