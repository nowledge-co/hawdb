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

use super::projection::RELATIONAL_SORT_COLUMN_PREFIX;
use super::{
    projection_contains_aggregate, BTreeSet, Binding, BoundRow, HawDBError, QuerySchema,
    RelationalScalarType, RelationalState, RelationalValue, Result, Row, SelectProjection,
    SelectStatement, SqlColumnRef, SqlExpression, SqlFunctionArgument, SqlPredicate, Value,
};
use crate::predicate::predicate_truth_with;
pub(super) use crate::query_value::{
    bind_bound, bind_sql_value, expression_name, relational_to_value, value_to_relational,
    value_to_relational_as,
};
use hawdb_sql::{Expr, ExprKind};
use std::borrow::Cow;

pub(super) fn projection_uses_non_aggregate_scalar_function(
    projection: &[SelectProjection],
) -> bool {
    projection.iter().any(|projection| {
        let SelectProjection::Expression { expression, .. } = projection else {
            return false;
        };
        match &expression.kind {
            ExprKind::Value(_)
            | ExprKind::Arithmetic { .. }
            | ExprKind::Negate(_)
            | ExprKind::Cast { .. }
            | ExprKind::TimestampCast { .. }
            | ExprKind::JsonExtract { .. } => !projection_contains_aggregate(projection),
            ExprKind::Function {
                name, arguments, ..
            } => {
                (name == "coalesce"
                    || (name == "octet_length"
                        && !matches!(
                            arguments.as_slice(),
                            [SqlFunctionArgument::Expression(Expr {
                                kind: ExprKind::Column(_),
                                ..
                            })]
                        ))
                    || crate::json_extract::JsonFunctionKind::from_name(name).is_some()
                    || hawdb_core::VectorDistance::from_function_name(name).is_some())
                    && !projection_contains_aggregate(projection)
            }
            _ => false,
        }
    })
}

pub(super) fn validate_scalar_expressions(
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
) -> Result<()> {
    for projection in &select.projection {
        let SelectProjection::Expression { expression, .. } = projection else {
            continue;
        };
        let validate = match &expression.kind {
            ExprKind::Arithmetic { .. }
            | ExprKind::Negate(_)
            | ExprKind::Cast { .. }
            | ExprKind::TimestampCast { .. }
            | ExprKind::JsonExtract { .. } => true,
            ExprKind::Function { name, .. } => {
                matches!(name.as_str(), "coalesce" | "octet_length")
                    || crate::json_extract::JsonFunctionKind::from_name(name).is_some()
                    || hawdb_core::VectorDistance::from_function_name(name).is_some()
            }
            _ => false,
        };
        if validate && !projection_contains_aggregate(projection) {
            infer_coalesce_scalar_type(expression, select, parameters, state)?;
        }
    }
    let mut validation = Ok(());
    for expression in select
        .projection
        .iter()
        .filter_map(|projection| match projection {
            SelectProjection::Expression { expression, .. } => Some(expression),
            SelectProjection::Wildcard => None,
        })
        .chain(select.selection.iter())
        .chain(select.joins.iter().map(|join| &join.on))
    {
        expression.visit(&mut |expression| {
            if validation.is_ok()
                && (matches!(&expression.kind, ExprKind::JsonExtract { .. })
                    || matches!(
                        &expression.kind,
                        ExprKind::Function { name, .. }
                            if name == "octet_length"
                                || crate::json_extract::JsonFunctionKind::from_name(name).is_some()
                    ))
            {
                validation =
                    infer_coalesce_scalar_type(expression, select, parameters, state).map(|_| ());
            }
        });
    }
    validation
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
pub(super) fn infer_coalesce_scalar_type(
    expression: &SqlExpression,
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
) -> Result<Option<RelationalScalarType>> {
    match expression {
        Expr {
            kind: ExprKind::Arithmetic { .. } | ExprKind::Negate(_) | ExprKind::Cast { .. },
            ..
        } => crate::query_value::infer_numeric_type(expression, &|child| {
            infer_coalesce_scalar_type(child, select, parameters, state)
        }),
        Expr {
            kind:
                ExprKind::TimestampCast {
                    expression: inner,
                    target,
                },
            ..
        } => {
            let operand = infer_coalesce_scalar_type(inner, select, parameters, state)?;
            crate::query_value::timestamp_cast_type(operand, *target).map(Some)
        }
        Expr {
            kind: ExprKind::Column(column),
            ..
        } => resolve_projection_column_type(select, state, column).map(Some),
        Expr {
            kind: ExprKind::Value(value),
            ..
        } => Ok(value_to_relational(bind_sql_value(value, parameters)?)?.scalar_type()),
        Expr {
            kind:
                ExprKind::Function {
                    name,
                    arguments,
                    distinct,
                    filter,
                },
            ..
        } if name == "octet_length" => {
            if *distinct || filter.is_some() {
                return Err(HawDBError::Semantic(
                    "OCTET_LENGTH does not accept DISTINCT or FILTER".into(),
                ));
            }
            let argument = crate::query_value::octet_length_argument(arguments)?;
            let kind = infer_coalesce_scalar_type(argument, select, parameters, state)?;
            crate::query_value::validate_octet_length_type(
                kind.map(RelationalScalarType::logical_type),
            )?;
            Ok(Some(RelationalScalarType::BigInt))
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
            let left_type = infer_coalesce_scalar_type(left, select, parameters, state)?;
            let right_type = infer_coalesce_scalar_type(right, select, parameters, state)?;
            crate::json_extract::validate_operator_operand_types(
                *as_text,
                left_type.map(RelationalScalarType::logical_type),
                right_type.map(RelationalScalarType::logical_type),
            )?;
            Ok(Some(RelationalScalarType::Text))
        }
        Expr {
            kind:
                ExprKind::Window {
                    function,
                    arguments,
                    ..
                },
            ..
        } => match function {
            hawdb_sql::SqlWindowFunctionKind::RowNumber
            | hawdb_sql::SqlWindowFunctionKind::Rank
            | hawdb_sql::SqlWindowFunctionKind::DenseRank => Ok(Some(RelationalScalarType::BigInt)),
            hawdb_sql::SqlWindowFunctionKind::Lag | hawdb_sql::SqlWindowFunctionKind::Lead => {
                match arguments.first() {
                    Some(arg) => infer_coalesce_scalar_type(arg, select, parameters, state),
                    None => Ok(None),
                }
            }
        },
        Expr {
            kind:
                ExprKind::Function {
                    name,
                    arguments,
                    distinct,
                    filter,
                },
            ..
        } if crate::json_extract::JsonFunctionKind::from_name(name).is_some() => {
            let kind = crate::json_extract::JsonFunctionKind::from_name(name)
                .expect("recognized JSON function");
            if *distinct || filter.is_some() {
                return Err(HawDBError::Semantic(format!(
                    "{} does not accept DISTINCT or FILTER",
                    kind.sql_name()
                )));
            }
            let (document, path_elems) =
                crate::json_extract::extract_function_arguments(kind, arguments)?;
            let doc_type = infer_coalesce_scalar_type(document, select, parameters, state)?;
            crate::json_extract::validate_text_argument_type(
                kind.sql_name(),
                "document",
                doc_type.map(RelationalScalarType::logical_type),
            )?;
            for elem in path_elems {
                let elem_type = infer_coalesce_scalar_type(elem, select, parameters, state)?;
                crate::json_extract::validate_text_argument_type(
                    kind.sql_name(),
                    "path",
                    elem_type.map(RelationalScalarType::logical_type),
                )?;
            }
            Ok(Some(kind.return_scalar_type()))
        }
        Expr {
            kind:
                ExprKind::Function {
                    name,
                    arguments,
                    distinct,
                    filter,
                },
            ..
        } if name == "coalesce" => {
            if *distinct {
                return Err(HawDBError::Semantic(
                    "COALESCE does not accept DISTINCT".to_string(),
                ));
            }
            if filter.is_some() {
                return Err(HawDBError::Semantic(
                    "COALESCE does not accept FILTER".to_string(),
                ));
            }
            if arguments.is_empty() {
                return Err(HawDBError::Semantic(
                    "COALESCE requires at least one argument".to_string(),
                ));
            }
            let mut scalar_type = None;
            for argument in arguments {
                let SqlFunctionArgument::Expression(expression) = argument else {
                    return Err(HawDBError::Semantic(
                        "COALESCE does not accept wildcard".to_string(),
                    ));
                };
                let candidate = infer_coalesce_scalar_type(expression, select, parameters, state)?;
                if let Some(candidate) = candidate {
                    if scalar_type.is_some_and(|scalar_type: RelationalScalarType| {
                        !scalar_type.same_value_domain(Some(candidate))
                    }) {
                        return Err(HawDBError::Semantic(
                            "COALESCE arguments have incompatible scalar types".to_string(),
                        ));
                    }
                    scalar_type = Some(candidate);
                }
            }
            Ok(scalar_type)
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
        } if hawdb_core::VectorDistance::from_function_name(name).is_some() => {
            let [SqlFunctionArgument::Expression(left), SqlFunctionArgument::Expression(right)] =
                arguments.as_slice()
            else {
                return Err(HawDBError::Semantic(
                    "distance requires two vector arguments".into(),
                ));
            };
            if [left, right].iter().any(|expression| {
                !matches!(expression.kind, ExprKind::Column(_) | ExprKind::Value(_))
            }) {
                return Err(HawDBError::Semantic(
                    "distance arguments must be vector columns or parameters".into(),
                ));
            }
            let left = infer_coalesce_scalar_type(left, select, parameters, state)?;
            let right = infer_coalesce_scalar_type(right, select, parameters, state)?;
            for scalar_type in [left, right].into_iter().flatten() {
                if !matches!(scalar_type, RelationalScalarType::Vector(_)) {
                    return Err(HawDBError::Semantic(
                        "distance arguments must be vectors".into(),
                    ));
                }
            }
            if let (Some(left), Some(right)) = (left, right)
                && left != right
            {
                return Err(HawDBError::Semantic(
                    "distance dimensions must match".into(),
                ));
            }
            Ok(Some(RelationalScalarType::DoublePrecision))
        }
        Expr {
            kind: ExprKind::Function { name, .. },
            ..
        } => Err(HawDBError::Semantic(format!(
            "unsupported COALESCE argument function {name}"
        ))),
        _ => Err(HawDBError::Semantic(
            "unsupported scalar expression".to_owned(),
        )),
    }
}

/// Bind projected names without evaluating their values. Used when the input
/// can be empty or the projection may be elided entirely.
pub(super) fn validate_projection_columns(
    select: &SelectStatement,
    state: &RelationalState,
) -> Result<()> {
    let mut result = Ok(());
    for projection in &select.projection {
        if let SelectProjection::Expression { expression, .. } = projection {
            expression.visit(&mut |expression| {
                if result.is_ok()
                    && let ExprKind::Column(column) = &expression.kind
                {
                    result = resolve_projection_column_type(select, state, column).map(|_| ());
                }
            });
        }
    }
    result
}

pub(super) fn resolve_projection_column_type(
    select: &SelectStatement,
    state: &RelationalState,
    column: &SqlColumnRef,
) -> Result<RelationalScalarType> {
    let base = select.from.iter().map(|table| {
        (
            table.name.as_str(),
            select.from_alias.as_deref().unwrap_or(&table.name),
        )
    });
    let joins = select.joins.iter().map(|join| {
        (
            join.table.name.as_str(),
            join.alias.as_deref().unwrap_or(&join.table.name),
        )
    });
    let mut matches = base.chain(joins).filter_map(|(table, qualifier)| {
        if column
            .qualifier
            .as_deref()
            .is_some_and(|candidate| candidate != table && candidate != qualifier)
        {
            return None;
        }
        let schema = state
            .table_schema(table)
            .expect("projection relation was validated before expression binding");
        schema
            .column_position(&column.name)
            .map(|position| schema.columns[position].scalar_type)
    });
    let first = matches.next().ok_or_else(|| {
        HawDBError::Semantic(format!("column {} is unknown or ambiguous", column.name))
    })?;
    if matches.next().is_some() {
        return Err(HawDBError::Semantic(format!(
            "column {} is unknown or ambiguous",
            column.name
        )));
    }
    Ok(first)
}

pub(super) fn aggregate_filter_matches(
    filter: Option<&SqlPredicate>,
    row: &BoundRow<'_>,
    parameters: &[Value],
) -> Result<bool> {
    crate::aggregate::aggregate_filter_matches(
        filter,
        &|column| resolve_column_with_type(row, column),
        parameters,
    )
}

pub(super) fn predicate_truth(
    predicate: &SqlPredicate,
    row: &BoundRow<'_>,
    parameters: &[Value],
) -> Result<Option<bool>> {
    predicate_truth_with(predicate, parameters, &|column| {
        resolve_column_with_type(row, column)
    })
}

pub(super) fn resolve_column<'a>(
    row: &'a BoundRow<'a>,
    column: &SqlColumnRef,
) -> Result<&'a RelationalValue> {
    resolve_column_with_type(row, column).map(|(value, _)| value)
}

pub(super) fn resolve_column_with_type<'a>(
    row: &'a BoundRow<'a>,
    column: &SqlColumnRef,
) -> Result<(&'a RelationalValue, RelationalScalarType)> {
    let mut matched: Option<(&super::Binding<'a>, usize)> = None;
    for binding in &row.bindings {
        if column.qualifier.as_deref().is_some_and(|qualifier| {
            qualifier != binding.qualifier() && qualifier != binding.table()
        }) {
            continue;
        }
        if let Some(position) = binding.schema().column_position(&column.name) {
            if matched.is_some() {
                return Err(HawDBError::Semantic(format!(
                    "column {} is unknown or ambiguous",
                    column.name
                )));
            }
            matched = Some((binding, position));
        }
    }
    let Some((binding, position)) = matched else {
        return Err(HawDBError::Semantic(format!(
            "column {} is unknown or ambiguous",
            column.name
        )));
    };
    Ok((
        binding.value(position)?,
        binding.schema().columns[position].scalar_type,
    ))
}

/// Names the SELECT output columns in SELECT-list order.
///
/// The names match those `project_bound_row` and the aggregate states give
/// each row. A wildcard expands FROM and then each JOIN in syntax order, so
/// this must run before the join planner can reorder the relations. Repeated
/// names and the internal sort-key prefix are refused; blocking projection
/// strips that prefix from its rows.
pub(crate) fn select_output_schema(
    select: &SelectStatement,
    state: &RelationalState,
) -> Result<QuerySchema> {
    let mut columns = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        match item {
            SelectProjection::Wildcard => {
                for table in select
                    .from
                    .iter()
                    .chain(select.joins.iter().map(|join| &join.table))
                {
                    let schema = state.table_schema(&table.name).ok_or_else(|| {
                        HawDBError::Semantic(format!("unknown relational table {}", table.name))
                    })?;
                    columns.extend(schema.columns.iter().map(|column| column.name.clone()));
                }
            }
            SelectProjection::Expression { expression, alias } => {
                columns.push(alias.clone().unwrap_or_else(|| expression_name(expression)));
            }
        }
    }
    let mut names = BTreeSet::new();
    for column in &columns {
        if column.starts_with(RELATIONAL_SORT_COLUMN_PREFIX) {
            return Err(HawDBError::Semantic(format!(
                "relational projection output column {column} uses the reserved prefix \
                 {RELATIONAL_SORT_COLUMN_PREFIX}"
            )));
        }
        if !names.insert(column.as_str()) {
            return Err(HawDBError::Semantic(format!(
                "relational projection contains duplicate output column {column}"
            )));
        }
    }
    QuerySchema::try_new(columns)
}

pub(super) fn project_bound_row(
    row: &BoundRow<'_>,
    projection: &[SelectProjection],
    parameters: &[Value],
) -> Result<Row> {
    project_row(row, projection, parameters, None)
}

/// Plan-local identity. A window result never participates in SQL name lookup.
#[derive(Clone, Copy)]
pub(super) enum ColumnId {
    Source {
        binding: super::BindingId,
        ordinal: usize,
    },
    Window(usize),
}

// Keys identify occurrences in the immutable projection, including identical
// calls in different positions. They are never dereferenced or cached across plans.
pub(super) type ColumnIds = std::collections::HashMap<*const SqlExpression, ColumnId>;

pub(super) struct ProjectionSlots<'a> {
    pub ids: &'a ColumnIds,
    pub results: &'a [(Vec<RelationalValue>, super::QueryMemoryLease)],
    pub row_index: usize,
}

impl ProjectionSlots<'_> {
    fn value<'a>(
        &'a self,
        row: &'a BoundRow<'_>,
        expression: &SqlExpression,
    ) -> Result<&'a RelationalValue> {
        match self.ids.get(&std::ptr::from_ref(expression)) {
            Some(ColumnId::Source { binding, ordinal }) => {
                row.bindings[binding.get() as usize].value(*ordinal)
            }
            Some(ColumnId::Window(id)) => self
                .results
                .get(*id)
                .and_then(|(column, _)| column.get(self.row_index))
                .ok_or_else(|| HawDBError::Execution("window result is unavailable".into())),
            None => Err(HawDBError::Execution("unbound projection column".into())),
        }
    }
}

pub(super) fn project_row(
    row: &BoundRow<'_>,
    projection: &[SelectProjection],
    parameters: &[Value],
    slots: Option<&ProjectionSlots<'_>>,
) -> Result<Row> {
    let mut output = Row::new();
    for item in projection {
        match item {
            SelectProjection::Wildcard => {
                for binding in &row.bindings {
                    for (position, column) in binding.schema().columns.iter().enumerate() {
                        let value = projected_value(position, binding)?;
                        insert_output(&mut output, column.name.clone(), value)?;
                    }
                }
            }
            SelectProjection::Expression { expression, alias }
                if matches!(
                    expression.kind,
                    ExprKind::Column(_) | ExprKind::Window { .. }
                ) =>
            {
                let value = if let Some(slots) = slots {
                    relational_to_value(slots.value(row, expression)?)?
                } else {
                    let (_, binding, position) =
                        resolve_binding(row, expression.require_column()?)?;
                    projected_value(position, binding)?
                };
                insert_output(
                    &mut output,
                    alias.clone().unwrap_or_else(|| expression_name(expression)),
                    value,
                )?;
            }
            SelectProjection::Expression { expression, alias } => insert_output(
                &mut output,
                alias.clone().unwrap_or_else(|| expression_name(expression)),
                relational_to_value(
                    evaluate_scalar_cow(expression, row, parameters, slots)?.as_ref(),
                )?,
            )?,
        }
    }
    Ok(output)
}

pub(super) fn evaluate_projection_expression(
    expression: &SqlExpression,
    row: &BoundRow<'_>,
    parameters: &[Value],
) -> Result<RelationalValue> {
    evaluate_scalar(expression, row, parameters, None)
}

pub(super) fn evaluate_scalar(
    expression: &SqlExpression,
    row: &BoundRow<'_>,
    parameters: &[Value],
    slots: Option<&ProjectionSlots<'_>>,
) -> Result<RelationalValue> {
    evaluate_scalar_cow(expression, row, parameters, slots).map(Cow::into_owned)
}

fn evaluate_scalar_cow<'a>(
    expression: &SqlExpression,
    row: &'a BoundRow<'_>,
    parameters: &[Value],
    slots: Option<&'a ProjectionSlots<'_>>,
) -> Result<Cow<'a, RelationalValue>> {
    if let Some(slots) = slots
        && matches!(
            expression.kind,
            ExprKind::Column(_) | ExprKind::Window { .. }
        )
    {
        return slots.value(row, expression).map(Cow::Borrowed);
    }
    match expression {
        Expr {
            kind: ExprKind::Arithmetic { .. } | ExprKind::Negate(_) | ExprKind::Cast { .. },
            ..
        } => crate::query_value::evaluate_numeric_with(expression, &|child| {
            evaluate_scalar_cow(child, row, parameters, slots)
        })
        .map(Cow::Owned),
        Expr {
            kind:
                ExprKind::TimestampCast {
                    expression: inner,
                    target,
                },
            ..
        } => {
            let value = evaluate_scalar_cow(inner, row, parameters, slots)?;
            crate::query_value::evaluate_timestamp_cast(value.as_ref(), *target).map(Cow::Owned)
        }
        Expr {
            kind: ExprKind::Column(column),
            ..
        } => resolve_column(row, column).map(Cow::Borrowed),
        Expr {
            kind: ExprKind::Value(value),
            ..
        } => value_to_relational(bind_sql_value(value, parameters)?).map(Cow::Owned),
        Expr {
            kind:
                ExprKind::Function {
                    name,
                    arguments,
                    distinct: false,
                    filter: None,
                },
            ..
        } if name == "uuidv7" && arguments.is_empty() => Ok(Cow::Owned(RelationalValue::Uuid(
            hawdb_core::generate_uuidv7()?,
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
        } if name == "version" && arguments.is_empty() => {
            Ok(Cow::Owned(RelationalValue::Text(format!(
                "HawDB {} (PostgreSQL-dialect SQL)",
                env!("CARGO_PKG_VERSION")
            ))))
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
        } if name == "coalesce" => evaluate_coalesce_cow(arguments, row, parameters, slots),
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
            let argument = crate::query_value::octet_length_argument(arguments)?;
            let value = evaluate_scalar_cow(argument, row, parameters, slots)?;
            let val_ref: &RelationalValue = value.as_ref();
            crate::query_value::octet_length(val_ref.as_ref())
                .map(|value| Cow::Owned(value.to_owned_value()))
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
            let doc_value = evaluate_scalar_cow(left, row, parameters, slots)?;
            let key_value = evaluate_scalar_cow(right, row, parameters, slots)?;
            let doc_ref: &RelationalValue = doc_value.as_ref();
            let key_ref: &RelationalValue = key_value.as_ref();
            crate::json_extract::evaluate_json_operator(
                doc_ref.as_ref(),
                key_ref.as_ref(),
                *as_text,
            )
            .map(Cow::Owned)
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
            let doc_value = evaluate_scalar_cow(document, row, parameters, slots)?;
            let doc_ref: &RelationalValue = doc_value.as_ref();
            if path_elems.len() <= 8 {
                let mut elem_values: [Option<Cow<'a, RelationalValue>>; 8] = Default::default();
                for (slot, elem) in elem_values.iter_mut().zip(path_elems.iter()) {
                    *slot = Some(evaluate_scalar_cow(elem, row, parameters, slots)?);
                }
                let mut elem_refs = [hawdb_storage::relational::RelationalValueRef::Null; 8];
                for (dst, src) in elem_refs.iter_mut().zip(elem_values.iter().flatten()) {
                    let val: &RelationalValue = src.as_ref();
                    *dst = val.as_ref();
                }
                crate::json_extract::evaluate_json_function(
                    kind,
                    doc_ref.as_ref(),
                    &elem_refs[..path_elems.len()],
                )
                .map(Cow::Owned)
            } else {
                let elem_values = path_elems
                    .into_iter()
                    .map(|elem| evaluate_scalar_cow(elem, row, parameters, slots))
                    .collect::<Result<Vec<_>>>()?;
                let elem_refs = elem_values
                    .iter()
                    .map(|value| {
                        let val: &RelationalValue = value.as_ref();
                        val.as_ref()
                    })
                    .collect::<Vec<_>>();
                crate::json_extract::evaluate_json_function(kind, doc_ref.as_ref(), &elem_refs)
                    .map(Cow::Owned)
            }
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
        } if hawdb_core::VectorDistance::from_function_name(name).is_some() => {
            crate::query_value::evaluate_vector_distance(
                hawdb_core::VectorDistance::from_function_name(name).expect("recognized function"),
                arguments,
                parameters,
                |column| resolve_column(row, column),
            )
            .map(Cow::Owned)
        }
        Expr {
            kind: ExprKind::Function { name, .. },
            ..
        } => Err(HawDBError::Semantic(format!(
            "unsupported relational projection function {name}"
        ))),
        _ => Err(HawDBError::Semantic(
            "unsupported projection expression".to_owned(),
        )),
    }
}

fn evaluate_coalesce_cow<'a>(
    arguments: &[SqlFunctionArgument],
    row: &'a BoundRow<'_>,
    parameters: &[Value],
    slots: Option<&'a ProjectionSlots<'_>>,
) -> Result<Cow<'a, RelationalValue>> {
    for argument in arguments {
        let SqlFunctionArgument::Expression(expression) = argument else {
            return Err(HawDBError::Semantic(
                "COALESCE does not accept wildcard".to_string(),
            ));
        };
        let value = match expression {
            Expr {
                kind: ExprKind::Column(_) | ExprKind::Window { .. },
                ..
            } => evaluate_scalar_cow(expression, row, parameters, slots)?,
            Expr {
                kind: ExprKind::Value(value),
                ..
            } => Cow::Owned(value_to_relational(bind_sql_value(value, parameters)?)?),
            Expr {
                kind:
                    ExprKind::Function {
                        name,
                        arguments,
                        distinct: false,
                        filter: None,
                    },
                ..
            } if name == "coalesce" => evaluate_coalesce_cow(arguments, row, parameters, slots)?,
            Expr {
                kind: ExprKind::Function { name, .. },
                ..
            } if name == "octet_length"
                || crate::json_extract::JsonFunctionKind::from_name(name).is_some()
                || hawdb_core::VectorDistance::from_function_name(name).is_some() =>
            {
                evaluate_scalar_cow(expression, row, parameters, slots)?
            }
            Expr {
                kind: ExprKind::Function { name, .. },
                ..
            } => {
                return Err(HawDBError::Semantic(format!(
                    "unsupported COALESCE argument function {name}"
                )))
            }
            Expr {
                kind:
                    ExprKind::Arithmetic { .. }
                    | ExprKind::Negate(_)
                    | ExprKind::Cast { .. }
                    | ExprKind::TimestampCast { .. }
                    | ExprKind::JsonExtract { .. },
                ..
            } => evaluate_scalar_cow(expression, row, parameters, slots)?,
            _ => {
                return Err(HawDBError::Semantic(
                    "unsupported COALESCE argument expression".into(),
                ))
            }
        };
        if !matches!(value.as_ref(), RelationalValue::Null) {
            return Ok(value);
        }
    }
    Ok(Cow::Owned(RelationalValue::Null))
}

pub(super) fn resolve_binding<'a>(
    row: &'a BoundRow<'a>,
    column: &SqlColumnRef,
) -> Result<(usize, &'a Binding<'a>, usize)> {
    let mut matches = row
        .bindings
        .iter()
        .enumerate()
        .filter_map(|(index, binding)| {
            let qualifier_matches = column.qualifier.as_deref().is_none_or(|qualifier| {
                qualifier == binding.qualifier() || qualifier == binding.table()
            });
            qualifier_matches
                .then(|| binding.schema().column_position(&column.name))
                .flatten()
                .map(|position| (index, binding, position))
        });
    let first = matches.next().ok_or_else(|| {
        HawDBError::Semantic(format!("unknown relational column {}", column.name))
    })?;
    if matches.next().is_some() {
        return Err(HawDBError::Semantic(format!(
            "ambiguous relational column {}",
            column.name
        )));
    }
    Ok(first)
}

pub(super) fn projected_value(position: usize, binding: &Binding<'_>) -> Result<Value> {
    relational_to_value(binding.value(position)?)
}

pub(super) fn insert_output(output: &mut Row, name: String, value: Value) -> Result<()> {
    match output.entry(name) {
        std::collections::btree_map::Entry::Vacant(slot) => {
            slot.insert(value);
            Ok(())
        }
        std::collections::btree_map::Entry::Occupied(slot) => Err(HawDBError::Semantic(format!(
            "relational projection contains duplicate output column {}",
            slot.key()
        ))),
    }
}

pub(super) fn account_intermediate(total: &mut usize, rows: usize, limit: usize) -> Result<()> {
    let used = *total;
    *total = total.checked_add(rows).ok_or_else(|| {
        HawDBError::Execution("relational intermediate row count overflow".to_string())
    })?;
    if *total > limit {
        return Err(work_budget_exceeded(
            hawdb_core::ResourceBudgetOption::MaxIntermediateRows,
            used,
            rows,
            limit,
        ));
    }
    Ok(())
}

pub(super) fn work_budget_exceeded(
    option: hawdb_core::ResourceBudgetOption,
    used: usize,
    requested: usize,
    budget: usize,
) -> HawDBError {
    hawdb_core::ResourceBudgetError {
        resource: hawdb_core::ResourceBudgetKind::WorkUnits,
        scope: hawdb_core::ResourceBudgetScope::Query,
        owner: "relational SQL".into(),
        memory_class: None,
        requested: requested as u64,
        used: used as u64,
        budget: budget as u64,
        budget_option: option,
        message: format!("relational SQL exceeds {option} {budget}"),
        retryable: false,
    }
    .into()
}

pub(super) fn reject_non_public_schema(schema: Option<&str>) -> Result<()> {
    if schema.is_some_and(|schema| schema != "public") {
        return Err(HawDBError::Semantic(
            "relational content tables must use the public schema".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod cow_eval_tests {
    use super::*;
    use crate::query::{BindingId, BindingMeta, BoundRowBindings};
    use crate::row_runtime::{RelationalReadRow, RelationalRowSource};
    use hawdb_storage::relational::{RelationalColumnSchema, RelationalTableSchema};

    fn fixture_schema() -> RelationalTableSchema {
        RelationalTableSchema {
            name: "docs".to_owned(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_owned(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "body".to_owned(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "doc".to_owned(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "num".to_owned(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "ts".to_owned(),
                    scalar_type: RelationalScalarType::Timestamp(
                        hawdb_core::TimestampPrecision::DEFAULT,
                    ),
                    nullable: true,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_owned()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
            materialized_view: None,
        }
    }

    fn parse_expr(sql: &str) -> SqlExpression {
        let hawdb_sql::SqlStatement::Select(select) =
            hawdb_sql::prepare_postgres_sql(sql).unwrap().statement
        else {
            panic!("expected SELECT");
        };
        match select.projection.into_iter().next().unwrap() {
            SelectProjection::Expression { expression, .. } => expression,
            SelectProjection::Wildcard => panic!("expected expression"),
        }
    }

    #[test]
    fn evaluate_scalar_cow_borrows_and_preserves_json_coalesce_and_cast_semantics() {
        let schema = fixture_schema();
        let meta = BindingMeta {
            binding: BindingId::new(0),
            qualifier: "docs",
            schema: &schema,
        };
        let nested_json = r#"{"a":{"b":{"c":{"d":{"e":{"f":{"g":{"h":{"i":"deep"}}}}}}}}}"#;
        let wide_body = "x".repeat(256);
        let read_row = RelationalReadRow::from_values(vec![
            RelationalValue::BigInt(42),
            RelationalValue::Text(wide_body.clone()),
            RelationalValue::Text(nested_json.to_owned()),
            RelationalValue::BigInt(7),
            RelationalValue::Text("2026-10-30T12:34:56Z".to_owned()),
        ]);
        let mut bindings = BoundRowBindings::with_capacity(1);
        bindings.push(Binding::new(
            &meta,
            Some(RelationalRowSource::Owned(read_row)),
        ));
        let bound = BoundRow { bindings };

        // 1. Direct column & COALESCE borrow without cloning.
        let body_expr = parse_expr("SELECT body FROM docs");
        assert!(matches!(
            evaluate_scalar_cow(&body_expr, &bound, &[], None).unwrap(),
            Cow::Borrowed(RelationalValue::Text(s)) if s == &wide_body
        ));
        let coalesce_expr = parse_expr("SELECT COALESCE(NULL, body, 'fallback') FROM docs");
        assert!(matches!(
            evaluate_scalar_cow(&coalesce_expr, &bound, &[], None).unwrap(),
            Cow::Borrowed(RelationalValue::Text(s)) if s == &wide_body
        ));

        // 2. octet_length, JsonExtract, JsonFunction (<=8 and >8 path elements), Cast, TimestampCast.
        let len_expr = parse_expr("SELECT octet_length(body) FROM docs");
        assert_eq!(
            evaluate_scalar(&len_expr, &bound, &[], None).unwrap(),
            RelationalValue::BigInt(256)
        );
        let json_op_expr = parse_expr("SELECT doc -> 'a' ->> 'b' FROM docs");
        assert!(matches!(
            evaluate_scalar(&json_op_expr, &bound, &[], None).unwrap(),
            RelationalValue::Text(s) if s.contains("\"c\"")
        ));
        let json_8_expr = parse_expr(
            "SELECT json_extract_path_text(doc, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h') FROM docs",
        );
        assert_eq!(
            evaluate_scalar(&json_8_expr, &bound, &[], None).unwrap(),
            RelationalValue::Text(r#"{"i":"deep"}"#.to_owned())
        );
        let json_9_expr = parse_expr(
            "SELECT json_extract_path_text(doc, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i') FROM docs",
        );
        assert_eq!(
            evaluate_scalar(&json_9_expr, &bound, &[], None).unwrap(),
            RelationalValue::Text("deep".to_owned())
        );
        let cast_expr = parse_expr(
            "SELECT CAST(num AS DOUBLE PRECISION) + CAST(0.5 AS DOUBLE PRECISION) FROM docs",
        );
        assert_eq!(
            evaluate_scalar(&cast_expr, &bound, &[], None).unwrap(),
            RelationalValue::DoublePrecision(7.5)
        );
        let ts_expr = parse_expr("SELECT CAST(ts AS TIMESTAMPTZ) FROM docs");
        assert!(matches!(
            evaluate_scalar(&ts_expr, &bound, &[], None).unwrap(),
            RelationalValue::TimestampTz(_)
        ));

        // 3. COALESCE error messages remain byte-identical.
        let err_star = parse_expr("SELECT COALESCE(*) FROM docs");
        assert_eq!(
            evaluate_scalar(&err_star, &bound, &[], None)
                .unwrap_err()
                .to_string(),
            "semantic error: COALESCE does not accept wildcard"
        );
        let err_fn = parse_expr("SELECT COALESCE(version()) FROM docs");
        assert_eq!(
            evaluate_scalar(&err_fn, &bound, &[], None)
                .unwrap_err()
                .to_string(),
            "semantic error: unsupported COALESCE argument function version"
        );
    }
}
