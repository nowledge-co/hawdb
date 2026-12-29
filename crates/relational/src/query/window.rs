// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL 18.0 window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`,
//! `LEAD`) with `OVER ([PARTITION BY ...] [ORDER BY ...])`.

use super::expression::{evaluate_projection_expression, infer_coalesce_scalar_type};
use super::projection::{
    add_relational_order_keys, execute_relational_order, strip_relational_sort_columns,
};
use super::*;
use hawdb_sql::{SqlWindowFunctionKind, SqlWindowSpec};
use hawdb_storage::relational::RelationalColumnSchema;
use std::cmp::Ordering;

const WINDOW_BINDING_NAME: &str = "__hawdb_window";

/// Returns true if any expression in `select.projection` contains a window call.
pub(crate) fn select_contains_window(select: &SelectStatement) -> bool {
    select.projection.iter().any(|item| match item {
        SelectProjection::Wildcard => false,
        SelectProjection::Expression { expression, .. } => expr_contains_window(expression),
    })
}

pub(crate) fn expr_contains_window(expression: &SqlExpression) -> bool {
    let mut found = false;
    expression.visit(&mut |node| {
        if matches!(node.kind, hawdb_sql::ExprKind::Window { .. }) {
            found = true;
        }
    });
    found
}

struct WindowCall {
    column_name: String,
    function: SqlWindowFunctionKind,
    arguments: Vec<SqlExpression>,
    window: SqlWindowSpec,
}

struct BindingLayout<'a> {
    table: &'a str,
    qualifier: &'a str,
    schema: &'a RelationalTableSchema,
    start_col: usize,
    col_count: usize,
}

fn rewrite_window_expression(expr: &SqlExpression, calls: &mut Vec<WindowCall>) -> SqlExpression {
    use hawdb_sql::ExprKind;
    let span = expr.span;
    let kind = match &expr.kind {
        ExprKind::Window {
            function,
            arguments,
            window,
        } => {
            let idx = calls.len();
            let column_name = format!("__hawdb_win_{idx}");
            calls.push(WindowCall {
                column_name: column_name.clone(),
                function: *function,
                arguments: arguments.clone(),
                window: (**window).clone(),
            });
            ExprKind::Column(SqlColumnRef {
                qualifier: Some(WINDOW_BINDING_NAME.to_owned()),
                name: column_name,
            })
        }
        ExprKind::Column(c) => ExprKind::Column(c.clone()),
        ExprKind::Value(v) => ExprKind::Value(v.clone()),
        ExprKind::Default => ExprKind::Default,
        ExprKind::CurrentTimestamp(t) => ExprKind::CurrentTimestamp(*t),
        ExprKind::Arithmetic { left, op, right } => ExprKind::Arithmetic {
            left: Box::new(rewrite_window_expression(left, calls)),
            op: *op,
            right: Box::new(rewrite_window_expression(right, calls)),
        },
        ExprKind::Negate(inner) => {
            ExprKind::Negate(Box::new(rewrite_window_expression(inner, calls)))
        }
        ExprKind::Cast { expression, target } => ExprKind::Cast {
            expression: Box::new(rewrite_window_expression(expression, calls)),
            target: *target,
        },
        ExprKind::TimestampCast { expression, target } => ExprKind::TimestampCast {
            expression: Box::new(rewrite_window_expression(expression, calls)),
            target: *target,
        },
        ExprKind::JsonExtract {
            left,
            right,
            as_text,
        } => ExprKind::JsonExtract {
            left: Box::new(rewrite_window_expression(left, calls)),
            right: Box::new(rewrite_window_expression(right, calls)),
            as_text: *as_text,
        },
        ExprKind::Function {
            name,
            arguments,
            distinct,
            filter,
        } => ExprKind::Function {
            name: name.clone(),
            arguments: arguments
                .iter()
                .map(|arg| match arg {
                    SqlFunctionArgument::Wildcard => SqlFunctionArgument::Wildcard,
                    SqlFunctionArgument::Expression(e) => {
                        SqlFunctionArgument::Expression(rewrite_window_expression(e, calls))
                    }
                })
                .collect(),
            distinct: *distinct,
            filter: filter
                .as_ref()
                .map(|f| Box::new(rewrite_window_expression(f, calls))),
        },
        ExprKind::And(l, r) => ExprKind::And(
            Box::new(rewrite_window_expression(l, calls)),
            Box::new(rewrite_window_expression(r, calls)),
        ),
        ExprKind::Or(l, r) => ExprKind::Or(
            Box::new(rewrite_window_expression(l, calls)),
            Box::new(rewrite_window_expression(r, calls)),
        ),
        ExprKind::Not(inner) => ExprKind::Not(Box::new(rewrite_window_expression(inner, calls))),
        ExprKind::Compare { left, op, right } => ExprKind::Compare {
            left: Box::new(rewrite_window_expression(left, calls)),
            op: *op,
            right: Box::new(rewrite_window_expression(right, calls)),
        },
        ExprKind::RowCompare { left, op, right } => ExprKind::RowCompare {
            left: left
                .iter()
                .map(|e| rewrite_window_expression(e, calls))
                .collect(),
            op: *op,
            right: right
                .iter()
                .map(|e| rewrite_window_expression(e, calls))
                .collect(),
        },
        ExprKind::InList {
            left,
            values,
            negated,
        } => ExprKind::InList {
            left: Box::new(rewrite_window_expression(left, calls)),
            values: values
                .iter()
                .map(|v| rewrite_window_expression(v, calls))
                .collect(),
            negated: *negated,
        },
        ExprKind::Like {
            left,
            pattern,
            case_insensitive,
            negated,
            escape,
        } => ExprKind::Like {
            left: Box::new(rewrite_window_expression(left, calls)),
            pattern: Box::new(rewrite_window_expression(pattern, calls)),
            case_insensitive: *case_insensitive,
            negated: *negated,
            escape: *escape,
        },
        ExprKind::IsNull {
            expression,
            negated,
        } => ExprKind::IsNull {
            expression: Box::new(rewrite_window_expression(expression, calls)),
            negated: *negated,
        },
    };
    hawdb_sql::Expr { kind, span }
}

fn extract_window_calls(select: &SelectStatement) -> (Vec<WindowCall>, Vec<SelectProjection>) {
    let mut calls = Vec::new();
    let mut rewritten = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        match item {
            SelectProjection::Wildcard => rewritten.push(SelectProjection::Wildcard),
            SelectProjection::Expression { expression, alias } => {
                let effective_alias = alias
                    .clone()
                    .or_else(|| Some(crate::query_value::expression_name(expression)));
                let new_expr = rewrite_window_expression(expression, &mut calls);
                rewritten.push(SelectProjection::Expression {
                    expression: new_expr,
                    alias: effective_alias,
                });
            }
        }
    }
    (calls, rewritten)
}

fn validate_window_select(
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
) -> Result<()> {
    if select.lock_strength.is_some() {
        return Err(HawDBError::Semantic(
            "FOR UPDATE/SHARE is not allowed with window functions".into(),
        ));
    }
    if !select.group_by.is_empty()
        || select.having.is_some()
        || select.projection.iter().any(projection_contains_aggregate)
    {
        return Err(HawDBError::Semantic(
            "window functions cannot be combined directly with GROUP BY or aggregates in the same SELECT; wrap the aggregation in a CTE or subquery".into(),
        ));
    }
    if let Some(from) = &select.from {
        reject_non_public_schema(from.schema.as_deref())?;
        if state.table_schema(&from.name).is_none() {
            return Err(HawDBError::Semantic(format!(
                "unknown relational table {}",
                from.name
            )));
        }
    }
    for join in &select.joins {
        reject_non_public_schema(join.table.schema.as_deref())?;
        if state.table_schema(&join.table.name).is_none() {
            return Err(HawDBError::Semantic(format!(
                "unknown relational table {}",
                join.table.name
            )));
        }
    }
    validate_scalar_expressions(select, parameters, state)?;
    Ok(())
}

/// PostgreSQL 18.0 float comparison: `-0.0 == +0.0`, `NaN == NaN`, and `NaN > +Infinity`.
fn pg_cmp_f64(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => {
            let a = if a == 0.0 { 0.0 } else { a };
            let b = if b == 0.0 { 0.0 } else { b };
            a.partial_cmp(&b).unwrap_or(Ordering::Equal)
        }
    }
}

fn pg_compare_non_null(a: &RelationalValue, b: &RelationalValue) -> Result<Ordering> {
    use RelationalValue as RV;
    match (a, b) {
        (RV::Boolean(x), RV::Boolean(y)) => Ok(x.cmp(y)),
        (RV::BigInt(x), RV::BigInt(y)) => Ok(x.cmp(y)),
        (RV::Decimal(x), RV::Decimal(y)) => Ok(x.cmp(y)),
        (RV::DoublePrecision(x), RV::DoublePrecision(y)) => Ok(pg_cmp_f64(*x, *y)),
        (RV::BigInt(x), RV::Decimal(y)) => Ok(hawdb_core::Decimal::from(*x).cmp(y)),
        (RV::Decimal(x), RV::BigInt(y)) => Ok(x.cmp(&hawdb_core::Decimal::from(*y))),
        (RV::BigInt(x), RV::DoublePrecision(y)) => Ok(pg_cmp_f64(*x as f64, *y)),
        (RV::DoublePrecision(x), RV::BigInt(y)) => Ok(pg_cmp_f64(*x, *y as f64)),
        (RV::Decimal(x), RV::DoublePrecision(y)) => {
            let x_f64 = x.to_string().parse::<f64>().unwrap_or(f64::NAN);
            Ok(pg_cmp_f64(x_f64, *y))
        }
        (RV::DoublePrecision(x), RV::Decimal(y)) => {
            let y_f64 = y.to_string().parse::<f64>().unwrap_or(f64::NAN);
            Ok(pg_cmp_f64(*x, y_f64))
        }
        (RV::Text(x), RV::Text(y)) => Ok(x.cmp(y)),
        (RV::Bytea(x), RV::Bytea(y)) => Ok(x.cmp(y)),
        (RV::Uuid(x), RV::Uuid(y)) => Ok(x.cmp(y)),
        (RV::Timestamp(x), RV::Timestamp(y)) => Ok(x.cmp(y)),
        (RV::TimestampTz(x), RV::TimestampTz(y)) => Ok(x.cmp(y)),
        (RV::Vector(x), RV::Vector(y)) => {
            let lx = x.encoded()[4..].as_chunks::<4>().0;
            let ly = y.encoded()[4..].as_chunks::<4>().0;
            for (lb, rb) in lx.iter().zip(ly.iter()) {
                let ord = pg_cmp_f64(
                    f64::from(f32::from_le_bytes(*lb)),
                    f64::from(f32::from_le_bytes(*rb)),
                );
                if ord != Ordering::Equal {
                    return Ok(ord);
                }
            }
            Ok(lx.len().cmp(&ly.len()))
        }
        _ => Err(HawDBError::Semantic(
            "cannot compare incompatible types in window PARTITION BY / ORDER BY".into(),
        )),
    }
}

/// PostgreSQL 18.0 ordering: `ASC` defaults to `NULLS LAST`, `DESC` defaults to `NULLS FIRST`.
fn pg_compare_value(
    a: &RelationalValue,
    b: &RelationalValue,
    direction: SqlOrderDirection,
    nulls: SqlNullOrder,
) -> Result<Ordering> {
    let nulls_first = match nulls {
        SqlNullOrder::First => true,
        SqlNullOrder::Last => false,
        SqlNullOrder::DialectDefault => matches!(direction, SqlOrderDirection::Desc),
    };
    match (a, b) {
        (RelationalValue::Null, RelationalValue::Null) => Ok(Ordering::Equal),
        (RelationalValue::Null, _) => Ok(if nulls_first {
            Ordering::Less
        } else {
            Ordering::Greater
        }),
        (_, RelationalValue::Null) => Ok(if nulls_first {
            Ordering::Greater
        } else {
            Ordering::Less
        }),
        (left, right) => {
            let ord = pg_compare_non_null(left, right)?;
            Ok(match direction {
                SqlOrderDirection::Asc => ord,
                SqlOrderDirection::Desc => ord.reverse(),
            })
        }
    }
}

fn pg_slice_peer_equal(a: &[RelationalValue], b: &[RelationalValue]) -> Result<bool> {
    if a.len() != b.len() {
        return Ok(false);
    }
    for (left, right) in a.iter().zip(b.iter()) {
        if pg_compare_value(left, right, SqlOrderDirection::Asc, SqlNullOrder::Last)?
            != Ordering::Equal
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn coerce_window_default(
    expected_type: Option<RelationalScalarType>,
    default_value: RelationalValue,
) -> Result<RelationalValue> {
    if matches!(default_value, RelationalValue::Null) {
        return Ok(RelationalValue::Null);
    }
    let Some(expected) = expected_type else {
        return Ok(default_value);
    };
    if default_value.scalar_type() == Some(expected) {
        return Ok(default_value);
    }
    match (expected, default_value) {
        (RelationalScalarType::Decimal(spec), RelationalValue::BigInt(value)) => {
            let decimal = hawdb_core::Decimal::from(value);
            decimal
                .rescale(spec.scale())
                .ok()
                .filter(|d| d.precision() <= spec.precision())
                .map(RelationalValue::Decimal)
                .ok_or_else(|| {
                    HawDBError::Semantic(
                        "window LAG/LEAD default value overflows DECIMAL precision".into(),
                    )
                })
        }
        (RelationalScalarType::Decimal(spec), RelationalValue::Decimal(value)) => value
            .rescale(spec.scale())
            .ok()
            .filter(|d| d.precision() <= spec.precision())
            .map(RelationalValue::Decimal)
            .ok_or_else(|| {
                HawDBError::Semantic(
                    "window LAG/LEAD default value overflows DECIMAL precision".into(),
                )
            }),
        (RelationalScalarType::DoublePrecision, RelationalValue::BigInt(value)) => {
            Ok(RelationalValue::DoublePrecision(value as f64))
        }
        (RelationalScalarType::DoublePrecision, RelationalValue::Decimal(value)) => {
            let float = value
                .to_string()
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .ok_or_else(|| {
                    HawDBError::Semantic(
                        "window LAG/LEAD default value overflows DOUBLE PRECISION".into(),
                    )
                })?;
            Ok(RelationalValue::DoublePrecision(float))
        }
        _ => Err(HawDBError::Semantic(
            "window LAG/LEAD default value type does not match expression type".into(),
        )),
    }
}

fn validate_lag_lead_types(
    call: &WindowCall,
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
) -> Result<Option<RelationalScalarType>> {
    let val_type = infer_coalesce_scalar_type(&call.arguments[0], select, parameters, state)?;
    if let Some(offset_expr) = call.arguments.get(1) {
        let offset_type = infer_coalesce_scalar_type(offset_expr, select, parameters, state)?;
        if let Some(ty) = offset_type
            && !matches!(ty, RelationalScalarType::BigInt)
        {
            return Err(HawDBError::Semantic(format!(
                "window function {} offset must be an integer",
                call.function.as_str()
            )));
        }
    }
    if let Some(default_expr) = call.arguments.get(2) {
        let default_type = infer_coalesce_scalar_type(default_expr, select, parameters, state)?;
        if let (Some(vt), Some(dt)) = (val_type, default_type)
            && vt != dt
            && !matches!(
                (vt, dt),
                (
                    RelationalScalarType::Decimal(_),
                    RelationalScalarType::BigInt
                ) | (
                    RelationalScalarType::Decimal(_),
                    RelationalScalarType::Decimal(_)
                ) | (
                    RelationalScalarType::DoublePrecision,
                    RelationalScalarType::BigInt
                ) | (
                    RelationalScalarType::DoublePrecision,
                    RelationalScalarType::Decimal(_)
                )
            )
        {
            return Err(HawDBError::Semantic(format!(
                "window function {} default value type does not match expression type",
                call.function.as_str()
            )));
        }
    }
    Ok(val_type)
}

fn infer_window_column_type(
    call: &WindowCall,
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
) -> Result<RelationalScalarType> {
    match call.function {
        SqlWindowFunctionKind::RowNumber
        | SqlWindowFunctionKind::Rank
        | SqlWindowFunctionKind::DenseRank => Ok(RelationalScalarType::BigInt),
        SqlWindowFunctionKind::Lag | SqlWindowFunctionKind::Lead => {
            Ok(validate_lag_lead_types(call, select, parameters, state)?
                .unwrap_or(RelationalScalarType::Text))
        }
    }
}

fn make_read_row(values: Vec<RelationalValue>) -> RelationalReadRow {
    RelationalReadRow::from_values(values)
}

fn build_bound_row<'a>(
    layouts: &'a [BindingLayout<'a>],
    rows_for_index: &[RelationalReadRow],
    window_schema: Option<&'a RelationalTableSchema>,
    window_row: Option<RelationalReadRow>,
) -> BoundRow<'a> {
    let mut bindings = Vec::with_capacity(layouts.len() + usize::from(window_schema.is_some()));
    for (idx, layout) in layouts.iter().enumerate() {
        bindings.push(Binding {
            binding: BindingId::new(u32::try_from(idx).expect("binding index fits u32")),
            table: layout.table,
            qualifier: layout.qualifier,
            schema: layout.schema,
            row: rows_for_index.get(idx).cloned(),
        });
    }
    if let Some(win_schema) = window_schema {
        bindings.push(Binding {
            binding: BindingId::new(u32::try_from(layouts.len()).expect("binding index fits u32")),
            table: WINDOW_BINDING_NAME,
            qualifier: WINDOW_BINDING_NAME,
            schema: win_schema,
            row: window_row,
        });
    }
    BoundRow { bindings }
}

fn table_scan_access_path(name: String, estimated_rows: usize) -> RelationalAccessPathDescriptor {
    RelationalAccessPathDescriptor {
        kind: RelationalAccessPathKind::FullScan,
        name,
        index_columns: Vec::new(),
        access_columns: BTreeSet::new(),
        equality_prefix_len: 0,
        order_prefix_len: 0,
        exclusive_range: false,
        range: None,
        reverse_order: false,
        unique_point: false,
        covering: false,
        requires_row_fetch: false,
        estimated_rows,
    }
}

fn row_memory_bytes(row: &Row) -> usize {
    let mut bytes = std::mem::size_of::<Row>();
    for (key, value) in row {
        bytes = bytes
            .saturating_add(std::mem::size_of::<(String, Value)>())
            .saturating_add(key.capacity())
            .saturating_add(hawdb_executor::binding::value_memory_bytes(value));
    }
    bytes
}

fn validate_column_ref(
    col: &SqlColumnRef,
    layouts: &[BindingLayout<'_>],
    window_schema: Option<&RelationalTableSchema>,
    projection_aliases: &[&str],
) -> Result<()> {
    if let Some(qualifier) = col.qualifier.as_deref() {
        if qualifier == WINDOW_BINDING_NAME
            && let Some(win) = window_schema
            && win.column_position(&col.name).is_some()
        {
            return Ok(());
        }
        let mut matched = 0usize;
        for layout in layouts {
            if layout.qualifier == qualifier || layout.table == qualifier {
                if layout.schema.column_position(&col.name).is_some() {
                    matched += 1;
                } else {
                    return Err(HawDBError::Semantic(format!(
                        "unknown column {}.{}",
                        qualifier, col.name
                    )));
                }
            }
        }
        if matched == 0 {
            return Err(HawDBError::Semantic(format!(
                "unknown qualifier {} in column reference {}.{}",
                qualifier, qualifier, col.name
            )));
        }
        if matched > 1 {
            return Err(HawDBError::Semantic(format!(
                "ambiguous column reference {}.{}",
                qualifier, col.name
            )));
        }
        return Ok(());
    }
    let mut matched = 0usize;
    for layout in layouts {
        if layout.schema.column_position(&col.name).is_some() {
            matched += 1;
        }
    }
    if matched == 1 {
        return Ok(());
    }
    if matched > 1 {
        return Err(HawDBError::Semantic(format!(
            "ambiguous column reference {}",
            col.name
        )));
    }
    if projection_aliases.contains(&col.name.as_str()) {
        return Ok(());
    }
    Err(HawDBError::Semantic(format!("unknown column {}", col.name)))
}

fn validate_expr_bindings(
    expr: &SqlExpression,
    layouts: &[BindingLayout<'_>],
    window_schema: Option<&RelationalTableSchema>,
    projection_aliases: &[&str],
) -> Result<()> {
    let mut err: Option<HawDBError> = None;
    expr.visit(&mut |node| {
        if err.is_some() {
            return;
        }
        match &node.kind {
            hawdb_sql::ExprKind::Column(col) => {
                if let Err(e) = validate_column_ref(col, layouts, window_schema, projection_aliases)
                {
                    err = Some(e);
                }
            }
            hawdb_sql::ExprKind::Default => {
                err = Some(HawDBError::Semantic(
                    "DEFAULT is not allowed in SELECT expressions".into(),
                ));
            }
            _ => {}
        }
    });
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

fn validate_window_bindings(
    outer_select: &SelectStatement,
    calls: &[WindowCall],
    layouts: &[BindingLayout<'_>],
    window_schema: &RelationalTableSchema,
) -> Result<()> {
    let mut aliases: Vec<&str> = Vec::with_capacity(outer_select.projection.len());
    for item in &outer_select.projection {
        match item {
            SelectProjection::Wildcard => {
                if layouts.is_empty() {
                    return Err(HawDBError::Semantic(
                        "SELECT * requires a FROM table".into(),
                    ));
                }
            }
            SelectProjection::Expression { expression, alias } => {
                validate_expr_bindings(expression, layouts, Some(window_schema), &[])?;
                if let Some(name) = alias.as_deref() {
                    aliases.push(name);
                }
            }
        }
    }
    for item in &outer_select.order_by {
        validate_expr_bindings(&item.expression, layouts, Some(window_schema), &aliases)?;
    }
    for call in calls {
        for expr in &call.window.partition_by {
            validate_expr_bindings(expr, layouts, None, &[])?;
        }
        for item in &call.window.order_by {
            validate_expr_bindings(&item.expression, layouts, None, &[])?;
        }
        for arg in &call.arguments {
            validate_expr_bindings(arg, layouts, None, &[])?;
        }
    }
    Ok(())
}

struct WindowEvalContext<'a> {
    select: &'a SelectStatement,
    parameters: &'a [Value],
    state: &'a RelationalState,
    layouts: &'a [BindingLayout<'a>],
    input_rows: &'a [Vec<RelationalReadRow>],
    account: &'a hawdb_executor::QueryMemoryAccount,
    task: Option<&'a hawdb_core::RuntimeTaskContext>,
}

fn evaluate_window_call(
    call: &WindowCall,
    ctx: &WindowEvalContext<'_>,
) -> Result<(Vec<RelationalValue>, QueryMemoryLease)> {
    let WindowEvalContext {
        select,
        parameters,
        state,
        layouts,
        input_rows,
        account,
        task,
    } = *ctx;
    let n = input_rows.len();
    let expected_val_type = match call.function {
        SqlWindowFunctionKind::Lag | SqlWindowFunctionKind::Lead => {
            validate_lag_lead_types(call, select, parameters, state)?
        }
        _ => None,
    };
    if n == 0 {
        return Ok((Vec::new(), account.reserve(0)?));
    }

    // Separate lifetimes:
    // - `scratch_lease` covers temporary partition/order keys, index arrays,
    //   and cached LAG/LEAD target values; it releases on return.
    // - `results_lease` covers the returned `results` column (fixed slots plus
    //   variable-width payloads) and stays alive with its owner in the caller.
    let mut scratch_lease = account.reserve(n.saturating_mul(std::mem::size_of::<usize>() * 2))?;

    // 1) Evaluate PARTITION BY keys (charging variable-width payloads before storing)
    let mut part_keys: Vec<Vec<RelationalValue>> = if call.window.partition_by.is_empty() {
        Vec::new()
    } else {
        scratch_lease.grow(n.saturating_mul(std::mem::size_of::<Vec<RelationalValue>>()))?;
        Vec::with_capacity(n)
    };
    if !call.window.partition_by.is_empty() {
        for row_bindings in input_rows {
            hawdb_executor::pipeline::runtime_checkpoint(task)?;
            let bound = build_bound_row(layouts, row_bindings, None, None);
            let mut key = Vec::with_capacity(call.window.partition_by.len());
            for expr in &call.window.partition_by {
                let val = evaluate_projection_expression(expr, &bound, parameters)?;
                scratch_lease.grow(
                    std::mem::size_of::<RelationalValue>()
                        .saturating_add(val.estimated_payload_bytes()),
                )?;
                key.push(val);
            }
            part_keys.push(key);
        }
    }

    // 2) Evaluate ORDER BY keys (charging variable-width payloads before storing)
    let mut order_keys: Vec<Vec<RelationalValue>> = if call.window.order_by.is_empty() {
        Vec::new()
    } else {
        scratch_lease.grow(n.saturating_mul(std::mem::size_of::<Vec<RelationalValue>>()))?;
        Vec::with_capacity(n)
    };
    if !call.window.order_by.is_empty() {
        for row_bindings in input_rows {
            hawdb_executor::pipeline::runtime_checkpoint(task)?;
            let bound = build_bound_row(layouts, row_bindings, None, None);
            let mut key = Vec::with_capacity(call.window.order_by.len());
            for item in &call.window.order_by {
                let val = evaluate_projection_expression(&item.expression, &bound, parameters)?;
                scratch_lease.grow(
                    std::mem::size_of::<RelationalValue>()
                        .saturating_add(val.estimated_payload_bytes()),
                )?;
                key.push(val);
            }
            order_keys.push(key);
        }
    }

    // 3) Build partitions (PostgreSQL IS NOT DISTINCT FROM semantics)
    let mut indices: Vec<usize> = (0..n).collect();
    let mut sort_error: Option<HawDBError> = None;
    let partitions: Vec<&[usize]> = if call.window.partition_by.is_empty() {
        vec![&indices[..]]
    } else {
        indices.sort_by(|&a, &b| {
            if sort_error.is_some() {
                return Ordering::Equal;
            }
            for (ka, kb) in part_keys[a].iter().zip(part_keys[b].iter()) {
                match pg_compare_value(ka, kb, SqlOrderDirection::Asc, SqlNullOrder::Last) {
                    Ok(Ordering::Equal) => continue,
                    Ok(ord) => return ord,
                    Err(err) => {
                        sort_error = Some(err);
                        return Ordering::Equal;
                    }
                }
            }
            Ordering::Equal
        });
        if let Some(err) = sort_error.take() {
            return Err(err);
        }
        let mut ranges = Vec::new();
        let mut start = 0usize;
        for i in 1..n {
            if !pg_slice_peer_equal(&part_keys[indices[i - 1]], &part_keys[indices[i]])? {
                ranges.push(start..i);
                start = i;
            }
        }
        ranges.push(start..n);
        // Sort each partition in-place by window ORDER BY
        if !call.window.order_by.is_empty() {
            for range in &ranges {
                let slice = &mut indices[range.clone()];
                slice.sort_by(|&a, &b| {
                    if sort_error.is_some() {
                        return Ordering::Equal;
                    }
                    for ((ka, kb), item) in order_keys[a]
                        .iter()
                        .zip(order_keys[b].iter())
                        .zip(call.window.order_by.iter())
                    {
                        match pg_compare_value(ka, kb, item.direction, item.nulls) {
                            Ok(Ordering::Equal) => continue,
                            Ok(ord) => return ord,
                            Err(err) => {
                                sort_error = Some(err);
                                return Ordering::Equal;
                            }
                        }
                    }
                    Ordering::Equal
                });
                if let Some(err) = sort_error.take() {
                    return Err(err);
                }
            }
        }
        ranges.into_iter().map(|r| &indices[r]).collect()
    };

    // Sort single unpartitioned slice if ORDER BY is present
    let single_sorted;
    let partitions: Vec<&[usize]> =
        if call.window.partition_by.is_empty() && !call.window.order_by.is_empty() {
            let mut all: Vec<usize> = (0..n).collect();
            all.sort_by(|&a, &b| {
                if sort_error.is_some() {
                    return Ordering::Equal;
                }
                for ((ka, kb), item) in order_keys[a]
                    .iter()
                    .zip(order_keys[b].iter())
                    .zip(call.window.order_by.iter())
                {
                    match pg_compare_value(ka, kb, item.direction, item.nulls) {
                        Ok(Ordering::Equal) => continue,
                        Ok(ord) => return ord,
                        Err(err) => {
                            sort_error = Some(err);
                            return Ordering::Equal;
                        }
                    }
                }
                Ordering::Equal
            });
            if let Some(err) = sort_error.take() {
                return Err(err);
            }
            single_sorted = all;
            vec![&single_sorted[..]]
        } else {
            partitions
        };

    // 4) Compute window output per partition.
    //    For LAG/LEAD, evaluate offset on the current row first; if NULL return
    //    NULL without evaluating value or default. Otherwise evaluate argument 0
    //    lazily on the selected target row only (cached per targeted row), and
    //    evaluate argument 2 (default) lazily only when the target falls outside
    //    the partition (matching PostgreSQL 18). Charge every variable-width
    //    cached value and output slot BEFORE cloning/storing it.
    let mut results_lease =
        account.reserve(n.saturating_mul(std::mem::size_of::<RelationalValue>()))?;
    let mut results = vec![RelationalValue::Null; n];
    let mut observed_val_type = expected_val_type;
    let mut cached_lag_values: Vec<Option<RelationalValue>> = if matches!(
        call.function,
        SqlWindowFunctionKind::Lag | SqlWindowFunctionKind::Lead
    ) {
        scratch_lease.grow(n.saturating_mul(std::mem::size_of::<Option<RelationalValue>>()))?;
        vec![None; n]
    } else {
        Vec::new()
    };
    let mut pending_default_rows: Vec<usize> = Vec::new();
    for part in partitions {
        hawdb_executor::pipeline::runtime_checkpoint(task)?;
        match call.function {
            SqlWindowFunctionKind::RowNumber => {
                for (pos, &row_idx) in part.iter().enumerate() {
                    results[row_idx] = RelationalValue::BigInt((pos + 1) as i64);
                }
            }
            SqlWindowFunctionKind::Rank => {
                let mut rank = 1i64;
                for (pos, &row_idx) in part.iter().enumerate() {
                    if pos > 0
                        && !call.window.order_by.is_empty()
                        && !pg_slice_peer_equal(&order_keys[part[pos - 1]], &order_keys[row_idx])?
                    {
                        rank = (pos + 1) as i64;
                    }
                    results[row_idx] = RelationalValue::BigInt(rank);
                }
            }
            SqlWindowFunctionKind::DenseRank => {
                let mut rank = 1i64;
                for (pos, &row_idx) in part.iter().enumerate() {
                    if pos > 0
                        && !call.window.order_by.is_empty()
                        && !pg_slice_peer_equal(&order_keys[part[pos - 1]], &order_keys[row_idx])?
                    {
                        rank += 1;
                    }
                    results[row_idx] = RelationalValue::BigInt(rank);
                }
            }
            SqlWindowFunctionKind::Lag | SqlWindowFunctionKind::Lead => {
                let is_lag = matches!(call.function, SqlWindowFunctionKind::Lag);
                for (pos, &row_idx) in part.iter().enumerate() {
                    hawdb_executor::pipeline::runtime_checkpoint(task)?;
                    let offset = if let Some(offset_expr) = call.arguments.get(1) {
                        let bound = build_bound_row(layouts, &input_rows[row_idx], None, None);
                        match evaluate_projection_expression(offset_expr, &bound, parameters)? {
                            RelationalValue::BigInt(v) => Some(v),
                            RelationalValue::Null => None,
                            _ => {
                                return Err(HawDBError::Semantic(format!(
                                    "window function {} offset must be an integer",
                                    call.function.as_str()
                                )));
                            }
                        }
                    } else {
                        Some(1)
                    };
                    let Some(offset) = offset else {
                        results[row_idx] = RelationalValue::Null;
                        continue;
                    };
                    let target = if is_lag {
                        (pos as i128).saturating_sub(i128::from(offset))
                    } else {
                        (pos as i128).saturating_add(i128::from(offset))
                    };
                    if let Some(target_pos) =
                        usize::try_from(target).ok().filter(|&t| t < part.len())
                    {
                        let target_row_idx = part[target_pos];
                        let val = if let Some(cached) = &cached_lag_values[target_row_idx] {
                            // Charge BEFORE cloning variable-width payload into `results`.
                            results_lease.grow(cached.estimated_payload_bytes())?;
                            cached.clone()
                        } else {
                            let target_bound =
                                build_bound_row(layouts, &input_rows[target_row_idx], None, None);
                            let evaluated = evaluate_projection_expression(
                                &call.arguments[0],
                                &target_bound,
                                parameters,
                            )?;
                            if observed_val_type.is_none() {
                                observed_val_type = evaluated.scalar_type();
                            }
                            let payload_bytes = evaluated.estimated_payload_bytes();
                            // Charge both the cache copy and the output copy BEFORE cloning.
                            scratch_lease.grow(payload_bytes)?;
                            results_lease.grow(payload_bytes)?;
                            cached_lag_values[target_row_idx] = Some(evaluated.clone());
                            evaluated
                        };
                        results[row_idx] = val;
                    } else if let Some(default_expr) = call.arguments.get(2) {
                        let bound = build_bound_row(layouts, &input_rows[row_idx], None, None);
                        let raw_default =
                            evaluate_projection_expression(default_expr, &bound, parameters)?;
                        let resolved = if observed_val_type.is_some() {
                            coerce_window_default(observed_val_type, raw_default)?
                        } else {
                            pending_default_rows.push(row_idx);
                            raw_default
                        };
                        results_lease.grow(resolved.estimated_payload_bytes())?;
                        results[row_idx] = resolved;
                    } else {
                        results[row_idx] = RelationalValue::Null;
                    }
                }
            }
        }
    }
    if let Some(ty) = observed_val_type {
        for row_idx in pending_default_rows {
            let raw = std::mem::replace(&mut results[row_idx], RelationalValue::Null);
            let old_bytes = raw.estimated_payload_bytes();
            let coerced = coerce_window_default(Some(ty), raw)?;
            let new_bytes = coerced.estimated_payload_bytes();
            if new_bytes > old_bytes {
                results_lease.grow(new_bytes - old_bytes)?;
            } else if old_bytes > new_bytes {
                results_lease.shrink(old_bytes - new_bytes);
            }
            results[row_idx] = coerced;
        }
    }
    Ok((results, results_lease))
}

struct WindowRowsSource {
    rows: Vec<Row>,
    memory_lease: QueryMemoryLease,
    batch_rows: usize,
    batch_payload_bytes: NonZeroUsize,
    ledger: QueryMemoryLedger,
}

impl BindingBatchSource<()> for WindowRowsSource {
    fn execute(
        &mut self,
        _: &(),
        _: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let mut batch = AccountedBindingBatch::with_ledger(
            "WindowExec output",
            self.batch_rows,
            self.batch_payload_bytes,
            &self.ledger,
        );
        for row in std::mem::take(&mut self.rows) {
            let row_bytes = row_memory_bytes(&row);
            let res = batch.push(ExecutorBinding::values(row), emit);
            self.memory_lease.shrink(row_bytes);
            if res? == BatchControl::Stop {
                self.memory_lease.reset();
                return Ok(BatchControl::Stop);
            }
        }
        self.memory_lease.reset();
        batch.emit(emit)
    }
}

pub(super) fn execute_window_select<R: RelationalQueryStoreReader>(
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
    read_modes: RelationalQueryReadModes<'_, R>,
    resources: RelationalQueryResourceContext<'_>,
    stage_timings: RelationalSqlStageTimings,
    subquery_filter: Option<&RelationalSubqueryFilter<'_>>,
) -> Result<RelationalQueryOutput> {
    validate_window_select(select, parameters, state)?;
    let (calls, outer_projection) = extract_window_calls(select);
    let output_schema = select_output_schema(select, state)?;
    let ledger = resources.memory_ledger()?;
    let account = ledger.account(
        QueryMemoryClass::BlockingState,
        "WindowExec",
        resources.execution_memory.blocking_operator_bytes,
    );

    // Build layout for all FROM + JOIN relations
    let mut layouts = Vec::new();
    let mut next_col = 0usize;
    if let Some(from) = &select.from {
        let schema = state.table_schema(&from.name).ok_or_else(|| {
            HawDBError::Semantic(format!("unknown relational table {}", from.name))
        })?;
        let qualifier = select.from_alias.as_deref().unwrap_or(from.name.as_str());
        let col_count = schema.columns.len();
        layouts.push(BindingLayout {
            table: from.name.as_str(),
            qualifier,
            schema,
            start_col: next_col,
            col_count,
        });
        next_col += col_count;
    }
    for join in &select.joins {
        let schema = state.table_schema(&join.table.name).ok_or_else(|| {
            HawDBError::Semantic(format!("unknown relational table {}", join.table.name))
        })?;
        let qualifier = join.alias.as_deref().unwrap_or(join.table.name.as_str());
        let col_count = schema.columns.len();
        layouts.push(BindingLayout {
            table: join.table.name.as_str(),
            qualifier,
            schema,
            start_col: next_col,
            col_count,
        });
        next_col += col_count;
    }

    // Build virtual window schema
    let mut win_columns = Vec::with_capacity(calls.len());
    for call in &calls {
        let scalar_type = infer_window_column_type(call, select, parameters, state)?;
        win_columns.push(RelationalColumnSchema {
            name: call.column_name.clone(),
            scalar_type,
            nullable: true,
            default: None,
        });
    }
    let window_schema = RelationalTableSchema {
        materialized_view: None,
        name: WINDOW_BINDING_NAME.to_owned(),
        columns: win_columns,
        primary_key: Vec::new(),
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    };

    let mut outer_select = select.clone();
    outer_select.projection = outer_projection;

    // Validate all projection / order_by / window bindings statically even on
    // empty input without executing runtime arithmetic (e.g., unused `1 / 0`).
    validate_window_bindings(&outer_select, &calls, &layouts, &window_schema)?;

    let offset = usize::try_from(bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0))
        .map_err(|_| HawDBError::Semantic("SQL OFFSET is too large".into()))?;
    let limit = bind_bound(select.limit, parameters, "LIMIT")?
        .map(usize::try_from)
        .transpose()
        .map_err(|_| HawDBError::Semantic("SQL LIMIT is too large".into()))?
        .unwrap_or(usize::MAX);

    // Step 1: Collect base rows via standard relational scan/join/where pipeline
    let mut input_memory = account.reserve(0)?;
    let (input_rows, mut base_output_meta): (
        Vec<Vec<RelationalReadRow>>,
        Option<RelationalQueryOutput>,
    ) = if select.from.is_none() {
        let qualifies = match subquery_filter {
            Some(filter) => filter.matches(&BoundRow {
                bindings: Vec::new(),
            })?,
            None => true,
        };
        (
            if qualifies {
                vec![Vec::new()]
            } else {
                Vec::new()
            },
            None,
        )
    } else {
        let mut base_projection = Vec::with_capacity(next_col);
        let mut col_idx = 0usize;
        for layout in &layouts {
            for column in &layout.schema.columns {
                base_projection.push(SelectProjection::Expression {
                    expression: hawdb_sql::Expr::column(SqlColumnRef {
                        qualifier: Some(layout.qualifier.to_owned()),
                        name: column.name.clone(),
                    }),
                    alias: Some(format!("__hawdb_base_{col_idx}")),
                });
                col_idx += 1;
            }
        }
        let base_select = SelectStatement {
            table_function: None,
            projection: base_projection,
            distinct: false,
            from: select.from.clone(),
            from_alias: select.from_alias.clone(),
            joins: select.joins.clone(),
            selection: select.selection.clone(),
            subquery_predicate: None,
            group_by: Vec::new(),
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
            lock_strength: None,
        };
        let mut base_limits = resources.limits;
        base_limits.max_output_rows = resources.limits.max_intermediate_rows;
        base_limits.max_output_payload_bytes = usize::MAX;
        let base_resources = RelationalQueryResourceContext {
            limits: base_limits,
            ..resources
        }
        .with_memory_ledger(&ledger);
        let mut base_output = execute_select_statement_with_filter(
            base_select,
            parameters,
            state,
            read_modes,
            base_resources,
            stage_timings,
            subquery_filter,
        )?;
        let mut materialized = Vec::with_capacity(base_output.rows.len());
        for row_values in base_output.rows.value_rows() {
            hawdb_executor::pipeline::runtime_checkpoint(resources.task_context)?;
            let mut per_binding = Vec::with_capacity(layouts.len());
            let mut row_bytes = 256usize;
            for layout in &layouts {
                let mut values = Vec::with_capacity(layout.col_count);
                for (offset_in_layout, col_schema) in layout.schema.columns.iter().enumerate() {
                    let raw = &row_values[layout.start_col + offset_in_layout];
                    let rel = if matches!(raw, Value::Null) {
                        RelationalValue::Null
                    } else {
                        value_to_relational_as(raw.clone(), col_schema.scalar_type)?
                    };
                    row_bytes = row_bytes.saturating_add(rel.estimated_payload_bytes().max(16));
                    values.push(rel);
                }
                per_binding.push(make_read_row(values));
            }
            input_memory.grow(row_bytes)?;
            materialized.push(per_binding);
        }
        // Release the duplicated QueryRows buffer immediately; retain only metadata.
        base_output.rows = QueryRows::empty();
        (materialized, Some(base_output))
    };

    // Step 2: Evaluate each WindowCall across all materialized input rows,
    // keeping each output column's memory lease alive with `per_call_results`.
    let eval_ctx = WindowEvalContext {
        select,
        parameters,
        state,
        layouts: &layouts,
        input_rows: &input_rows,
        account: &account,
        task: resources.task_context,
    };
    let mut per_call_results: Vec<(Vec<RelationalValue>, QueryMemoryLease)> =
        Vec::with_capacity(calls.len());
    for call in &calls {
        let col_values = evaluate_window_call(call, &eval_ctx)?;
        per_call_results.push(col_values);
    }

    // Step 3: Project outer_projection + sort keys onto rows (charged to `projected_memory`
    // before pushing, and kept alive inside `WindowRowsSource` until drained).
    let n = input_rows.len();
    let mut projected_memory = account.reserve(n.saturating_mul(std::mem::size_of::<Row>()))?;
    let mut projected_rows = Vec::with_capacity(n);
    for (row_idx, row_bindings) in input_rows.iter().enumerate() {
        hawdb_executor::pipeline::runtime_checkpoint(resources.task_context)?;
        let win_values: Vec<RelationalValue> = per_call_results
            .iter()
            .map(|(col, _)| col[row_idx].clone())
            .collect();
        let win_row = make_read_row(win_values);
        let bound = build_bound_row(&layouts, row_bindings, Some(&window_schema), Some(win_row));
        let mut projected = project_bound_row(&bound, &outer_select.projection, parameters)?;
        add_relational_order_keys(&outer_select, &bound, &mut projected)?;
        projected_memory.grow(row_memory_bytes(&projected))?;
        projected_rows.push(projected);
    }
    drop(per_call_results);
    drop(input_rows);
    drop(input_memory);

    // Step 4: DISTINCT -> ORDER BY -> OFFSET / LIMIT -> Output budgets
    let mut source = WindowRowsSource {
        rows: projected_rows,
        memory_lease: projected_memory,
        batch_rows: resources.execution_memory.batch_rows.get(),
        batch_payload_bytes: resources.execution_memory.batch_payload_bytes,
        ledger: ledger.clone(),
    };
    let catalog = Catalog::default();
    let observer = RelationalBlockingObserver::default();
    let blocking_ctx = BlockingExecutionContext {
        catalog: &catalog,
        memory: resources.execution_memory,
        memory_ledger: &ledger,
        task_context: resources.task_context,
        observer: &observer,
        graph: None,
    };

    let mut final_rows = Vec::new();
    let mut payload_bytes = 0usize;
    let mut skipped = 0usize;

    if limit != 0 {
        if select.distinct {
            let mut distinct_rows = Vec::new();
            let mut distinct_memory = account.reserve(0)?;
            let mut collect_distinct = |batch: BindingBatch| {
                for row in batch {
                    distinct_memory.grow(row_memory_bytes(&row.values))?;
                    distinct_rows.push(row.values);
                }
                Ok(BatchControl::Continue)
            };
            stream_distinct_batches(
                &(),
                &mut source,
                blocking_ctx,
                ExecutionLimit::unlimited(),
                &mut collect_distinct,
            )?;
            let mut distinct_source = WindowRowsSource {
                rows: distinct_rows,
                memory_lease: distinct_memory,
                batch_rows: resources.execution_memory.batch_rows.get(),
                batch_payload_bytes: resources.execution_memory.batch_payload_bytes,
                ledger: ledger.clone(),
            };
            let mut emit = |batch: BindingBatch| {
                for mut row in batch {
                    if select.order_by.is_empty() && skipped < offset {
                        skipped += 1;
                        continue;
                    }
                    if final_rows.len() >= limit {
                        return Ok(BatchControl::Stop);
                    }
                    strip_relational_sort_columns(&mut row.values);
                    push_relational_output(
                        row.values,
                        &mut final_rows,
                        &mut payload_bytes,
                        resources.limits,
                    )?;
                }
                Ok(BatchControl::Continue)
            };
            if select.order_by.is_empty() {
                distinct_source.execute(&(), ExecutionLimit::unlimited(), &mut emit)?;
            } else {
                execute_relational_order(
                    &(),
                    &mut distinct_source,
                    &outer_select,
                    offset,
                    limit.min(resources.limits.max_output_rows.saturating_add(1)),
                    blocking_ctx,
                    &mut emit,
                )?;
            }
        } else {
            let mut emit = |batch: BindingBatch| {
                for mut row in batch {
                    if select.order_by.is_empty() && skipped < offset {
                        skipped += 1;
                        continue;
                    }
                    if final_rows.len() >= limit {
                        return Ok(BatchControl::Stop);
                    }
                    strip_relational_sort_columns(&mut row.values);
                    push_relational_output(
                        row.values,
                        &mut final_rows,
                        &mut payload_bytes,
                        resources.limits,
                    )?;
                }
                Ok(BatchControl::Continue)
            };
            if select.order_by.is_empty() {
                source.execute(&(), ExecutionLimit::unlimited(), &mut emit)?;
            } else {
                execute_relational_order(
                    &(),
                    &mut source,
                    &outer_select,
                    offset,
                    limit.min(resources.limits.max_output_rows.saturating_add(1)),
                    blocking_ctx,
                    &mut emit,
                )?;
            }
        }
    }

    let mut output = base_output_meta
        .take()
        .unwrap_or_else(|| RelationalQueryOutput {
            rows: QueryRows::empty(),
            stage_timings,
            join_planning: RelationalJoinPlanningOutcome::not_eligible(
                RelationalJoinPlanningReason::NoJoin,
                Vec::new(),
                RelationalJoinEnumerationConfig::default(),
            ),
            operator_cardinality_profiles: Vec::new(),
            intermediate_rows: n,
            hydration: resources.limits.hydration,
            access_path: table_scan_access_path(
                select
                    .from
                    .as_ref()
                    .map_or_else(|| "fromless".to_owned(), |f| f.name.clone()),
                n,
            ),
            join_access_paths: Vec::new(),
            index_execution_evidence: Vec::new(),
            row_execution_evidence: RelationalRowExecutionEvidence::default(),
            blocking_operator_memory_reports: Vec::new(),
            search_index_scan: None,
        });
    output.rows = QueryRows::try_from_named_rows(output_schema, final_rows)?;
    output.intermediate_rows = output.intermediate_rows.max(n);
    Ok(output)
}

pub(super) fn explain_window_select<R: RelationalQueryStoreReader>(
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
    read_modes: RelationalQueryReadModes<'_, R>,
    resources: RelationalQueryResourceContext<'_>,
    stage_timings: RelationalSqlStageTimings,
    analyze: bool,
) -> Result<RelationalQueryOutput> {
    validate_window_select(select, parameters, state)?;
    let (calls, outer_projection) = extract_window_calls(select);
    let output_schema = select_output_schema(select, state)?;

    // Validate all column/window bindings even for non-ANALYZE EXPLAIN
    if !analyze {
        let mut layouts = Vec::new();
        let mut next_col = 0usize;
        if let Some(from) = &select.from {
            let schema = state.table_schema(&from.name).ok_or_else(|| {
                HawDBError::Semantic(format!("unknown relational table {}", from.name))
            })?;
            let qualifier = select.from_alias.as_deref().unwrap_or(from.name.as_str());
            layouts.push(BindingLayout {
                table: from.name.as_str(),
                qualifier,
                schema,
                start_col: next_col,
                col_count: schema.columns.len(),
            });
            next_col += schema.columns.len();
        }
        for join in &select.joins {
            let schema = state.table_schema(&join.table.name).ok_or_else(|| {
                HawDBError::Semantic(format!("unknown relational table {}", join.table.name))
            })?;
            let qualifier = join.alias.as_deref().unwrap_or(join.table.name.as_str());
            layouts.push(BindingLayout {
                table: join.table.name.as_str(),
                qualifier,
                schema,
                start_col: next_col,
                col_count: schema.columns.len(),
            });
            next_col += schema.columns.len();
        }
        let _ = next_col;
        let mut win_columns = Vec::with_capacity(calls.len());
        for call in &calls {
            let scalar_type = infer_window_column_type(call, select, parameters, state)?;
            win_columns.push(RelationalColumnSchema {
                name: call.column_name.clone(),
                scalar_type,
                nullable: true,
                default: None,
            });
        }
        let window_schema = RelationalTableSchema {
            materialized_view: None,
            name: WINDOW_BINDING_NAME.to_owned(),
            columns: win_columns,
            primary_key: Vec::new(),
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        };
        let mut outer_select = select.clone();
        outer_select.projection = outer_projection;
        validate_window_bindings(&outer_select, &calls, &layouts, &window_schema)?;
        let _ = bind_bound(select.limit, parameters, "LIMIT")?;
        let _ = bind_bound(select.offset, parameters, "OFFSET")?;
    }

    let mut output = if analyze {
        execute_window_select(
            select,
            parameters,
            state,
            read_modes,
            resources,
            stage_timings,
            None,
        )?
    } else {
        RelationalQueryOutput {
            rows: QueryRows::try_from_named_rows(output_schema, Vec::new())?,
            stage_timings,
            join_planning: RelationalJoinPlanningOutcome::not_eligible(
                RelationalJoinPlanningReason::NoJoin,
                Vec::new(),
                RelationalJoinEnumerationConfig::default(),
            ),
            operator_cardinality_profiles: Vec::new(),
            intermediate_rows: 0,
            hydration: resources.limits.hydration,
            access_path: table_scan_access_path(
                select
                    .from
                    .as_ref()
                    .map_or_else(|| "fromless".to_owned(), |f| f.name.clone()),
                0,
            ),
            join_access_paths: Vec::new(),
            index_execution_evidence: Vec::new(),
            row_execution_evidence: RelationalRowExecutionEvidence::default(),
            blocking_operator_memory_reports: Vec::new(),
            search_index_scan: None,
        }
    };

    let statement_rows = output.rows.len();
    let limit = bind_bound(select.limit, parameters, "LIMIT")?;
    let offset = bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0);
    let mut nodes: Vec<crate::explain::ExplainRow> = Vec::new();
    if select.limit.is_some() || select.offset.is_some() {
        nodes.push(crate::explain::ExplainRow {
            operator: "LimitExec",
            id: "logical_limit".into(),
            estimated_rows: limit.map(|l| usize::try_from(l).unwrap_or(usize::MAX)),
            actual_rows: Some(statement_rows),
            access_object: String::new(),
            operator_info: format!(
                "implementation=blocking, offset={offset}, count={}",
                limit.map_or_else(|| "unbounded".to_owned(), |l| l.to_string())
            ),
            execution_info: None,
        });
    }
    if !select.order_by.is_empty() {
        nodes.push(crate::explain::ExplainRow {
            operator: "TopNExec",
            id: "blocking_top_n".into(),
            estimated_rows: None,
            actual_rows: Some(statement_rows),
            access_object: String::new(),
            operator_info: format!(
                "order_by={}, offset={offset}",
                crate::explain::explain_order_by(&select.order_by)
            ),
            execution_info: None,
        });
    }
    if select.distinct {
        nodes.push(crate::explain::ExplainRow {
            operator: "DistinctExec",
            id: "blocking_distinct".into(),
            estimated_rows: None,
            actual_rows: Some(statement_rows),
            access_object: String::new(),
            operator_info: "implementation=blocking".into(),
            execution_info: None,
        });
    }
    let fn_names = calls
        .iter()
        .map(|c| c.function.as_str())
        .collect::<Vec<_>>()
        .join(",");
    nodes.push(crate::explain::ExplainRow {
        operator: "WindowExec",
        id: "blocking_window".into(),
        estimated_rows: None,
        actual_rows: Some(output.intermediate_rows),
        access_object: select
            .from
            .as_ref()
            .map_or_else(String::new, |f| format!("table:{}", f.name)),
        operator_info: format!("functions=[{fn_names}], count={}", calls.len()),
        execution_info: analyze.then(|| format!("input_rows={}", output.intermediate_rows)),
    });
    output.rows =
        crate::explain::render_explain_rows(&nodes, analyze, statement_rows, resources.limits)?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{compile_relational_statement_sql, RelationalMaterializedReader};
    use hawdb_executor::ExecutionMemoryConfig;
    use hawdb_storage::relational::{
        RelationalHydrationBudget, RelationalIndexReadLimits, RelationalMutationLimits,
        RelationalOverflowConfig, RelationalRowPageSnapshotReadLimits,
    };

    #[test]
    fn tight_budget_refuses_amplified_lag_and_lead_and_releases_ledger() {
        let mut state = RelationalState::default();
        let create_tx = compile_relational_statement_sql(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)",
            &[],
            &state,
        )
        .unwrap();
        state = state
            .stage_transaction(
                create_tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .unwrap();
        let wide = "X".repeat(64 * 1024);
        for batch_start in (1..=1024i64).step_by(64) {
            let batch_end = (batch_start + 63).min(1024);
            let mut sql = String::from("INSERT INTO t (id, payload) VALUES ");
            for id in batch_start..=batch_end {
                if id > batch_start {
                    sql.push(',');
                }
                if id == 1 || id == 1024 {
                    sql.push_str(&format!("({id}, '{wide}')"));
                } else {
                    sql.push_str(&format!("({id}, '')"));
                }
            }
            let tx = compile_relational_statement_sql(&sql, &[], &state).unwrap();
            state = state
                .stage_transaction(
                    tx,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .unwrap();
        }

        let memory = ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(2 * 1024 * 1024).unwrap(),
            query_memory_bytes: NonZeroUsize::new(32 * 1024 * 1024).unwrap(),
            ..ExecutionMemoryConfig::default()
        };
        let limits = RelationalQueryLimits {
            max_output_rows: 4096,
            max_intermediate_rows: 4096,
            max_output_payload_bytes: 16 * 1024 * 1024,
            max_candidate_work: 50_000,
            hydration: RelationalHydrationBudget::default(),
            index_read: RelationalIndexReadLimits::default(),
            row_read: RelationalRowPageSnapshotReadLimits::default(),
        };

        for sql in [
            "SELECT LAG(payload, id - 1) OVER (ORDER BY id) FROM t LIMIT 1",
            "SELECT LEAD(payload, 1024 - id) OVER (ORDER BY id) FROM t LIMIT 1",
        ] {
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let prepared = hawdb_sql::RelationalPlanTemplateCache::new(Some(4))
                .prepare(sql)
                .unwrap();
            let err = execute_prepared_relational_query_with_resources(
                prepared,
                &[],
                &state,
                RelationalQueryReadModes::new(
                    RelationalIndexReadMode::<RelationalMaterializedReader>::Materialized,
                    RelationalRowReadMode::<RelationalMaterializedReader>::CanonicalMemory,
                ),
                RelationalQueryResourceContext::new(
                    RelationalJoinEnumerationConfig::default(),
                    limits,
                    &memory,
                    None,
                )
                .with_memory_ledger(&ledger),
            )
            .unwrap_err()
            .to_string();
            assert!(
                err.contains("WindowExec") && err.contains("budget"),
                "{sql}: expected WindowExec memory budget refusal, got: {err}"
            );
            assert_eq!(
                ledger.snapshot().used_bytes,
                0,
                "{sql}: ledger must release all reserved bytes on budget error"
            );
        }

        // Control: non-amplifying LAG fits inside the exact same 2 MiB budget and
        // releases all ledger bytes on normal completion.
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let prepared = hawdb_sql::RelationalPlanTemplateCache::new(Some(4))
            .prepare("SELECT LAG(payload, 1) OVER (ORDER BY id) AS v FROM t ORDER BY id LIMIT 2")
            .unwrap();
        let out = execute_prepared_relational_query_with_resources(
            prepared,
            &[],
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                limits,
                &memory,
                None,
            )
            .with_memory_ledger(&ledger),
        )
        .unwrap();
        assert_eq!(out.rows.len(), 2);
        assert_eq!(out.rows[0]["v"], Value::Null);
        assert_eq!(out.rows[1]["v"], Value::String(wide));
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}
