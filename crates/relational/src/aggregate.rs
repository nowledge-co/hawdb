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

//! Ordinary SQL aggregate state and HAVING compilation over borrowed row values.
//!
//! The facade retains grouping, sorting, row binding, and query lifecycle control.
//! State transitions return the same memory deltas consumed by its operator tracker.

use crate::predicate::predicate_truth_with;
use crate::query_value::{
    bind_sql_value, expression_name, relational_to_value, value_to_relational,
};
use hawdb_core::{HawDBError, Result, Value};
use hawdb_executor::kernel::{ensure_operator_item_fits, OperatorMemoryTracker};
use hawdb_sql::{
    Expr, ExprKind, SelectProjection, SelectStatement, SqlColumnRef, SqlComparisonOp,
    SqlExpression, SqlFunctionArgument, SqlPredicate, SqlValue,
};
use hawdb_storage::relational::{
    RelationalScalarType, RelationalState, RelationalTableSchema, RelationalValue,
};
use std::collections::BTreeSet;

mod having;
mod state;

pub(crate) use having::validate_grouped_order_columns;
pub use having::{filter_group, projection_template, validate_having};
pub use state::{
    aggregate_group_base_memory_bytes, charge_aggregate_memory, AggregateMemoryDelta,
    AggregateProjectionState,
};

fn evaluate_row_expression<'a>(
    expression: &SqlExpression,
    row: &impl Fn(&SqlColumnRef) -> Result<(&'a RelationalValue, RelationalScalarType)>,
) -> Result<RelationalValue> {
    match expression {
        Expr {
            kind: ExprKind::Arithmetic { .. } | ExprKind::Negate(_) | ExprKind::Cast { .. },
            ..
        } => crate::query_value::evaluate_numeric_with(expression, &|child| {
            evaluate_row_expression(child, row).map(std::borrow::Cow::Owned)
        }),
        Expr {
            kind: ExprKind::Value(SqlValue::Expression(expression)),
            ..
        } => value_to_relational(hawdb_expression::sql::bind_constant_numeric(
            expression,
            &[],
        )?),
        Expr {
            kind: ExprKind::Column(column),
            ..
        } => Ok(resolve_column(row, column)?.clone()),
        Expr {
            kind: ExprKind::Value(SqlValue::Literal(value)),
            ..
        } => value_to_relational(value.clone()),
        Expr {
            kind: ExprKind::Value(SqlValue::Parameter(position)),
            ..
        } => Err(HawDBError::Semantic(format!(
            "aggregate row expression cannot bind parameter ${position}"
        ))),
        Expr {
            kind:
                ExprKind::Function {
                    name,
                    arguments,
                    distinct: false,
                    filter: None,
                },
            ..
        } if name == "octet_length" => {
            let [SqlFunctionArgument::Expression(Expr {
                kind: ExprKind::Column(column),
                ..
            })] = arguments.as_slice()
            else {
                return Err(HawDBError::Semantic(
                    "OCTET_LENGTH requires exactly one column".to_string(),
                ));
            };
            crate::query_value::octet_length(resolve_column(row, column)?.as_ref())
                .map(|value| value.to_owned_value())
        }
        Expr {
            kind:
                ExprKind::JsonExtract {
                    left,
                    right,
                    as_text,
                },
            ..
        } => {
            let doc_value = evaluate_row_expression(left, row)?;
            let key_value = evaluate_row_expression(right, row)?;
            crate::json_extract::evaluate_json_operator(
                doc_value.as_ref(),
                key_value.as_ref(),
                *as_text,
            )
        }
        Expr {
            kind:
                ExprKind::Function {
                    name,
                    arguments,
                    distinct: false,
                    filter: None,
                },
            ..
        } if crate::json_extract::JsonFunctionKind::from_name(name).is_some() => {
            let kind = crate::json_extract::JsonFunctionKind::from_name(name)
                .expect("recognized JSON function");
            let (document, path_elems) =
                crate::json_extract::extract_function_arguments(kind, arguments)?;
            let doc_value = evaluate_row_expression(document, row)?;
            let elem_values = path_elems
                .into_iter()
                .map(|elem| evaluate_row_expression(elem, row))
                .collect::<Result<Vec<_>>>()?;
            let elem_refs = elem_values
                .iter()
                .map(RelationalValue::as_ref)
                .collect::<Vec<_>>();
            crate::json_extract::evaluate_json_function(kind, doc_value.as_ref(), &elem_refs)
        }
        Expr {
            kind: ExprKind::Function { name, .. },
            ..
        } => Err(HawDBError::Semantic(format!(
            "unsupported aggregate row function {name}"
        ))),
        _ => Err(HawDBError::Semantic(
            "unsupported scalar expression".to_owned(),
        )),
    }
}

pub fn aggregate_filter_matches<'a>(
    filter: Option<&SqlPredicate>,
    row: &impl Fn(&SqlColumnRef) -> Result<(&'a RelationalValue, RelationalScalarType)>,
    parameters: &[Value],
) -> Result<bool> {
    match filter {
        Some(filter) => Ok(predicate_truth_with(filter, parameters, row)? == Some(true)),
        None => Ok(true),
    }
}

fn resolve_column<'a>(
    row: &impl Fn(&SqlColumnRef) -> Result<(&'a RelationalValue, RelationalScalarType)>,
    column: &SqlColumnRef,
) -> Result<&'a RelationalValue> {
    row(column).map(|(value, _)| value)
}

#[cfg(test)]
mod tests;
