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

//! SQL qualification over caller-owned row values.

use hawdb_core::{HawDBError, Result, Value};
use hawdb_sql::{Expr, ExprKind, SqlColumnRef, SqlComparisonOp, SqlPredicate, SqlValue};
use hawdb_storage::relational::{RelationalScalarType, RelationalValue, RelationalValueRef};

use crate::query_value::{bind_sql_value, value_to_relational_as};

mod scalar;
mod streaming;
pub use streaming::{bind_multi_streaming_column, bind_streaming_column, BoundStreamingPredicate};

fn compare_value_refs(
    left: RelationalValueRef<'_>,
    right: RelationalValueRef<'_>,
    op: SqlComparisonOp,
) -> Result<Option<bool>> {
    if matches!(left, RelationalValueRef::Overflow(_))
        || matches!(right, RelationalValueRef::Overflow(_))
    {
        return Err(HawDBError::Execution(
            "relational filter or join requires overflow hydration before qualification"
                .to_string(),
        ));
    }
    if matches!(left, RelationalValueRef::Null) || matches!(right, RelationalValueRef::Null) {
        return Ok(None);
    }
    let numeric = left.logical_type().is_some_and(|kind| kind.is_numeric())
        && right.logical_type().is_some_and(|kind| kind.is_numeric());
    let ordering = if numeric {
        hawdb_core::numeric::compare_numeric(
            crate::query_value::core_value_ref(left)?,
            crate::query_value::core_value_ref(right)?,
        )?
    } else {
        if left.scalar_type() != right.scalar_type() {
            return Err(HawDBError::Semantic(
                "relational comparison has incompatible scalar types".into(),
            ));
        }
        left.cmp(&right)
    };
    Ok(Some(match op {
        SqlComparisonOp::Eq => ordering.is_eq(),
        SqlComparisonOp::NotEq => !ordering.is_eq(),
        SqlComparisonOp::Lt => ordering.is_lt(),
        SqlComparisonOp::Lte => !ordering.is_gt(),
        SqlComparisonOp::Gt => ordering.is_gt(),
        SqlComparisonOp::Gte => !ordering.is_lt(),
    }))
}

fn compare_row_fields(
    left_len: usize,
    right_len: usize,
    op: SqlComparisonOp,
    mut compare: impl FnMut(usize, SqlComparisonOp) -> Result<Option<bool>>,
) -> Result<Option<bool>> {
    if left_len != right_len {
        return Err(HawDBError::Semantic(
            "row comparison requires the same number of fields on both sides".to_string(),
        ));
    }
    if matches!(op, SqlComparisonOp::Eq | SqlComparisonOp::NotEq) {
        let mut unknown = false;
        for index in 0..left_len {
            match compare(index, SqlComparisonOp::Eq)? {
                Some(false) => return Ok(Some(op == SqlComparisonOp::NotEq)),
                Some(true) => {}
                None => unknown = true,
            }
        }
        return Ok(if unknown {
            None
        } else {
            Some(op == SqlComparisonOp::Eq)
        });
    }
    for index in 0..left_len {
        match compare(index, SqlComparisonOp::Eq)? {
            Some(true) => continue,
            None => return Ok(None),
            Some(false) => return compare(index, op),
        }
    }
    Ok(Some(matches!(
        op,
        SqlComparisonOp::Lte | SqlComparisonOp::Gte
    )))
}

pub fn predicate_truth_with<'a>(
    predicate: &SqlPredicate,
    parameters: &[Value],
    resolve: &impl Fn(&SqlColumnRef) -> Result<(&'a RelationalValue, RelationalScalarType)>,
) -> Result<Option<bool>> {
    match &predicate.kind {
        ExprKind::Value(SqlValue::Literal(Value::Bool(value))) => Ok(Some(*value)),
        ExprKind::And(left, right) => match predicate_truth_with(left, parameters, resolve)? {
            Some(false) => Ok(Some(false)),
            Some(true) => predicate_truth_with(right, parameters, resolve),
            None => match predicate_truth_with(right, parameters, resolve)? {
                Some(false) => Ok(Some(false)),
                Some(true) | None => Ok(None),
            },
        },
        ExprKind::Or(left, right) => match predicate_truth_with(left, parameters, resolve)? {
            Some(true) => Ok(Some(true)),
            Some(false) => predicate_truth_with(right, parameters, resolve),
            None => match predicate_truth_with(right, parameters, resolve)? {
                Some(true) => Ok(Some(true)),
                Some(false) | None => Ok(None),
            },
        },
        ExprKind::Not(predicate) => {
            Ok(predicate_truth_with(predicate, parameters, resolve)?.map(|value| !value))
        }
        ExprKind::Compare { left, op, right } => {
            compare_predicate_expressions(left, right, *op, parameters, resolve)
        }
        ExprKind::RowCompare { left, op, right } => {
            compare_row_fields(left.len(), right.len(), *op, |index, field_op| {
                compare_predicate_expressions(
                    &left[index],
                    &right[index],
                    field_op,
                    parameters,
                    resolve,
                )
            })
        }
        ExprKind::InList {
            left,
            values,
            negated,
        } => {
            let (left, scalar_type) = if let Some(column) = left.as_column() {
                let (value, kind) = resolve(column)?;
                (std::borrow::Cow::Borrowed(value), Some(kind))
            } else {
                (predicate_expression(left, parameters, resolve)?, None)
            };
            let mut has_unknown = false;
            let mut matched = false;
            for value in values {
                match compare_values(
                    left.as_ref(),
                    if let Some(kind) = scalar_type {
                        predicate_operand(value, parameters, kind, resolve)?
                    } else {
                        predicate_expression(value, parameters, resolve)?
                    }
                    .as_ref(),
                    SqlComparisonOp::Eq,
                )? {
                    Some(true) => matched = true,
                    None => has_unknown = true,
                    Some(false) => {}
                }
            }
            let result = if matched {
                Some(true)
            } else if has_unknown {
                None
            } else {
                Some(false)
            };
            Ok(result.map(|value| value != *negated))
        }
        ExprKind::Like {
            left,
            pattern,
            case_insensitive,
            negated,
            escape,
        } => {
            let left = if let Some(column) = left.as_column() {
                let (value, scalar_type) = resolve(column)?;
                if scalar_type != RelationalScalarType::Text {
                    return Err(HawDBError::Semantic(
                        "LIKE and ILIKE require a TEXT column".to_string(),
                    ));
                }
                std::borrow::Cow::Borrowed(value)
            } else {
                predicate_expression(left, parameters, resolve)?
            };
            let pattern =
                predicate_operand(pattern, parameters, RelationalScalarType::Text, resolve)?;
            match (left.as_ref(), pattern.as_ref()) {
                (RelationalValue::Null, _) | (_, RelationalValue::Null) => Ok(None),
                (RelationalValue::Text(value), RelationalValue::Text(pattern)) => {
                    let matched =
                        hawdb_sql::sql_like_matches(value, pattern, *escape, *case_insensitive)?;
                    Ok(Some(matched != *negated))
                }
                (RelationalValue::Overflow(_), _) => Err(HawDBError::Execution(
                    "LIKE reached an overflow value without hydration".to_string(),
                )),
                _ => Err(HawDBError::Semantic(
                    "LIKE and ILIKE require TEXT values".to_string(),
                )),
            }
        }
        ExprKind::IsNull {
            expression: column,
            negated,
        } => Ok(Some(
            matches!(
                predicate_expression(column, parameters, resolve)?.as_ref(),
                RelationalValue::Null
            ) != *negated,
        )),
        _ => Err(HawDBError::Semantic(
            "unsupported relational predicate expression".to_owned(),
        )),
    }
}

fn predicate_operand<'a>(
    expression: &Expr,
    parameters: &[Value],
    scalar_type: RelationalScalarType,
    resolve: &impl Fn(&SqlColumnRef) -> Result<(&'a RelationalValue, RelationalScalarType)>,
) -> Result<std::borrow::Cow<'a, RelationalValue>> {
    match &expression.kind {
        ExprKind::Column(column) => Ok(std::borrow::Cow::Borrowed(resolve(column)?.0)),
        ExprKind::Value(value) => Ok(std::borrow::Cow::Owned(value_to_relational_as(
            bind_sql_value(value, parameters)?,
            scalar_type,
        )?)),
        _ => predicate_expression(expression, parameters, resolve),
    }
}

fn compare_values(
    left: &RelationalValue,
    right: &RelationalValue,
    op: SqlComparisonOp,
) -> Result<Option<bool>> {
    compare_value_refs(left.as_ref(), right.as_ref(), op)
}

fn compare_predicate_expressions<'a>(
    left: &Expr,
    right: &Expr,
    op: SqlComparisonOp,
    parameters: &[Value],
    resolve: &impl Fn(&SqlColumnRef) -> Result<(&'a RelationalValue, RelationalScalarType)>,
) -> Result<Option<bool>> {
    let (left_value, scalar_type) = if let Some(column) = left.as_column() {
        let (value, kind) = resolve(column)?;
        (std::borrow::Cow::Borrowed(value), Some(kind))
    } else {
        (predicate_expression(left, parameters, resolve)?, None)
    };
    let right_value = if let Some(kind) = scalar_type {
        predicate_operand(right, parameters, kind, resolve)?
    } else {
        predicate_expression(right, parameters, resolve)?
    };
    compare_values(left_value.as_ref(), right_value.as_ref(), op)
}

/// Compare a bound membership row without turning projected values into SQL
/// expressions. Keep row equality's left-to-right SQL three-valued logic and
/// the same column-directed coercion as a literal comparison.
pub(crate) fn compare_subquery_row<'a>(
    left: &[Expr],
    right: &[Value],
    parameters: &[Value],
    resolve: &impl Fn(&SqlColumnRef) -> Result<(&'a RelationalValue, RelationalScalarType)>,
) -> Result<Option<bool>> {
    compare_row_fields(left.len(), right.len(), SqlComparisonOp::Eq, |index, op| {
        let (left, right) = if let Some(column) = left[index].as_column() {
            let (value, scalar_type) = resolve(column)?;
            (
                std::borrow::Cow::Borrowed(value),
                value_to_relational_as(right[index].clone(), scalar_type)?,
            )
        } else {
            (
                predicate_expression(&left[index], parameters, resolve)?,
                crate::query_value::value_to_relational(right[index].clone())?,
            )
        };
        compare_values(left.as_ref(), &right, op)
    })
}

#[cfg(test)]
mod tests;

fn predicate_expression<'a>(
    expression: &Expr,
    parameters: &[Value],
    resolve: &impl Fn(&SqlColumnRef) -> Result<(&'a RelationalValue, RelationalScalarType)>,
) -> Result<std::borrow::Cow<'a, RelationalValue>> {
    use std::borrow::Cow;
    match &expression.kind {
        ExprKind::Column(column) => Ok(Cow::Borrowed(resolve(column)?.0)),
        ExprKind::Value(value) => Ok(Cow::Owned(crate::query_value::value_to_relational(
            bind_sql_value(value, parameters)?,
        )?)),
        ExprKind::Arithmetic { .. } | ExprKind::Negate(_) | ExprKind::Cast { .. } => {
            crate::query_value::evaluate_numeric_with(expression, &|child| {
                predicate_expression(child, parameters, resolve)
            })
            .map(Cow::Owned)
        }
        ExprKind::Function {
            name,
            arguments,
            distinct: false,
            filter: None,
        } if name == "octet_length" => {
            let argument = crate::query_value::octet_length_argument(arguments)?;
            let value = predicate_expression(argument, parameters, resolve)?;
            crate::query_value::octet_length(value.as_ref().as_ref())
                .map(|value| Cow::Owned(value.to_owned_value()))
        }
        ExprKind::JsonExtract {
            left,
            right,
            as_text,
        } => {
            let doc = predicate_expression(left, parameters, resolve)?;
            let key = predicate_expression(right, parameters, resolve)?;
            crate::json_extract::evaluate_json_operator(
                doc.as_ref().as_ref(),
                key.as_ref().as_ref(),
                *as_text,
            )
            .map(Cow::Owned)
        }
        ExprKind::Function {
            name,
            arguments,
            distinct: false,
            filter: None,
        } if crate::json_extract::JsonFunctionKind::from_name(name).is_some() => {
            let kind = crate::json_extract::JsonFunctionKind::from_name(name)
                .expect("recognized JSON function");
            let (document, path_elems) =
                crate::json_extract::extract_function_arguments(kind, arguments)?;
            let doc_value = predicate_expression(document, parameters, resolve)?;
            let elem_values = path_elems
                .into_iter()
                .map(|elem| predicate_expression(elem, parameters, resolve))
                .collect::<Result<Vec<_>>>()?;
            let elem_refs = elem_values
                .iter()
                .map(|v| v.as_ref().as_ref())
                .collect::<Vec<_>>();
            crate::json_extract::evaluate_json_function(
                kind,
                doc_value.as_ref().as_ref(),
                &elem_refs,
            )
            .map(Cow::Owned)
        }
        _ => Err(HawDBError::Semantic("unsupported predicate operand".into())),
    }
}
