// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL 18.0 window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`,
//! `LEAD`) with `OVER ([PARTITION BY ...] [ORDER BY ...])`.

use super::expression::{evaluate_scalar, infer_coalesce_scalar_type, ProjectionSlots};
use super::projection::{
    add_relational_order_keys, execute_relational_order, strip_relational_sort_columns,
};
use super::*;
use hawdb_sql::{SqlWindowFunctionKind, SqlWindowSpec};
use std::cmp::Ordering;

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

struct WindowCall<'a> {
    value_type: Option<RelationalScalarType>,
    function: SqlWindowFunctionKind,
    arguments: &'a [SqlExpression],
    window: &'a SqlWindowSpec,
}

struct BindingLayout<'a> {
    meta: BindingMeta<'a>,
    start_col: usize,
}

fn binding_layouts<'a>(
    select: &'a SelectStatement,
    state: &'a RelationalState,
) -> Result<(Vec<BindingLayout<'a>>, usize)> {
    let sources = select
        .from
        .iter()
        .map(|from| (&from.name, select.from_alias.as_deref()))
        .chain(
            select
                .joins
                .iter()
                .map(|join| (&join.table.name, join.alias.as_deref())),
        );
    let mut layouts = Vec::new();
    let mut next_col = 0;
    for (idx, (name, alias)) in sources.enumerate() {
        let schema = state
            .table_schema(name)
            .ok_or_else(|| HawDBError::Semantic(format!("unknown relational table {name}")))?;
        layouts.push(BindingLayout {
            meta: BindingMeta {
                binding: BindingId::new(u32::try_from(idx).expect("binding index fits u32")),
                qualifier: alias.unwrap_or(name),
                schema,
            },
            start_col: next_col,
        });
        next_col += schema.columns.len();
    }
    Ok((layouts, next_col))
}

struct WindowProjection<'a> {
    calls: Vec<WindowCall<'a>>,
    ids: expression::ColumnIds,
}

fn bind_window_projection<'a>(
    select: &'a SelectStatement,
    layouts: &[BindingLayout<'_>],
    parameters: &[Value],
    state: &RelationalState,
) -> Result<WindowProjection<'a>> {
    use expression::ColumnId;
    use hawdb_sql::ExprKind;
    let mut calls = Vec::new();
    let mut ids = expression::ColumnIds::new();
    let sources = build_bound_row(layouts, &[]);
    for item in &select.projection {
        let SelectProjection::Expression { expression, .. } = item else {
            if layouts.is_empty() {
                return Err(HawDBError::Semantic(
                    "SELECT * requires a FROM table".into(),
                ));
            }
            continue;
        };
        let mut result = Ok(());
        expression.visit(&mut |node| {
            if result.is_err() {
                return;
            }
            let id = match &node.kind {
                ExprKind::Window {
                    function,
                    arguments,
                    window,
                } => {
                    let id = ColumnId::Window(calls.len());
                    calls.push(WindowCall {
                        value_type: None,
                        function: *function,
                        arguments,
                        window,
                    });
                    id
                }
                ExprKind::Column(name) => match expression::resolve_binding(&sources, name) {
                    Ok((_, binding, ordinal)) => ColumnId::Source {
                        binding: binding.binding(),
                        ordinal,
                    },
                    Err(error) => {
                        result = Err(error);
                        return;
                    }
                },
                ExprKind::Default => {
                    result = Err(HawDBError::Semantic(
                        "DEFAULT is not allowed in SELECT expressions".into(),
                    ));
                    return;
                }
                _ => return,
            };
            ids.insert(std::ptr::from_ref(node), id);
        });
        result?;
    }
    // Binding and type checks must also run for EXPLAIN and empty inputs.
    for call in &mut calls {
        if matches!(
            call.function,
            SqlWindowFunctionKind::Lag | SqlWindowFunctionKind::Lead
        ) {
            call.value_type = validate_lag_lead_types(call, select, parameters, state)?;
        }
    }
    for item in &select.order_by {
        if let crate::field_plan::RelationalOrderTarget::InputColumn(column) =
            crate::field_plan::resolve_relational_order_target(select, item)?
        {
            expression::resolve_binding(&sources, column)?;
        }
    }
    Ok(WindowProjection { calls, ids })
}

// Make implicit result names available to ORDER BY without changing the
// expressions whose occurrences are bound to column IDs.
fn named_projection(select: &SelectStatement) -> std::borrow::Cow<'_, SelectStatement> {
    let mut named = std::borrow::Cow::Borrowed(select);
    if !select.order_by.is_empty()
        && select
            .projection
            .iter()
            .any(|item| matches!(item, SelectProjection::Expression { alias: None, .. }))
    {
        for item in &mut named.to_mut().projection {
            if let SelectProjection::Expression { expression, alias } = item {
                alias.get_or_insert_with(|| crate::query_value::expression_name(expression));
            }
        }
    }
    named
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

fn decimal_to_f64(value: &hawdb_core::Decimal) -> Option<f64> {
    use std::fmt::Write as _;

    struct StackFmt {
        buf: [u8; 64],
        len: usize,
    }

    impl std::fmt::Write for StackFmt {
        fn write_str(&mut self, s: &str) -> std::fmt::Result {
            let bytes = s.as_bytes();
            if self.len + bytes.len() > self.buf.len() {
                return Err(std::fmt::Error);
            }
            self.buf[self.len..self.len + bytes.len()].copy_from_slice(bytes);
            self.len += bytes.len();
            Ok(())
        }
    }

    let mut stack = StackFmt {
        buf: [0u8; 64],
        len: 0,
    };
    if write!(&mut stack, "{value}").is_ok() {
        return std::str::from_utf8(&stack.buf[..stack.len])
            .ok()?
            .parse::<f64>()
            .ok();
    }
    value.to_string().parse::<f64>().ok()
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
            let x_f64 = decimal_to_f64(x).unwrap_or(f64::NAN);
            Ok(pg_cmp_f64(x_f64, *y))
        }
        (RV::DoublePrecision(x), RV::Decimal(y)) => {
            let y_f64 = decimal_to_f64(y).unwrap_or(f64::NAN);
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
            let float = decimal_to_f64(&value)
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
    call: &WindowCall<'_>,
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

fn make_read_row(values: Vec<RelationalValue>) -> RelationalReadRow {
    RelationalReadRow::from_values(values)
}

fn build_bound_row<'a>(
    layouts: &'a [BindingLayout<'a>],
    rows_for_index: &[RelationalReadRow],
) -> BoundRow<'a> {
    let mut bindings = BoundRowBindings::with_capacity(layouts.len());
    for (idx, layout) in layouts.iter().enumerate() {
        bindings.push(Binding::new(
            &layout.meta,
            rows_for_index
                .get(idx)
                .cloned()
                .map(RelationalRowSource::Owned),
        ));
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

struct WindowEvalContext<'a> {
    ids: &'a expression::ColumnIds,
    parameters: &'a [Value],
    layouts: &'a [BindingLayout<'a>],
    input_rows: &'a [Vec<RelationalReadRow>],
    account: &'a hawdb_executor::QueryMemoryAccount,
    task: Option<&'a hawdb_core::RuntimeTaskContext>,
}

fn evaluate_window_call(
    call: &WindowCall<'_>,
    ctx: &WindowEvalContext<'_>,
) -> Result<(Vec<RelationalValue>, QueryMemoryLease)> {
    let WindowEvalContext {
        ids,
        parameters,
        layouts,
        input_rows,
        account,
        task,
    } = *ctx;
    let n = input_rows.len();
    let expected_val_type = call.value_type;
    // Window arguments may only access source columns, never another result.
    let inputs = ProjectionSlots {
        ids,
        results: &[],
        row_index: 0,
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

    // 1) Evaluate PARTITION BY and ORDER BY keys in a single pass into flat
    //    stride-indexed buffers, charging fixed slots BEFORE `Vec::with_capacity`
    //    and charging variable-width payloads BEFORE storing each key.
    let part_stride = call.window.partition_by.len();
    let order_stride = call.window.order_by.len();
    let part_slots = n.checked_mul(part_stride).ok_or_else(|| {
        HawDBError::Execution("window PARTITION BY key buffer size overflow".into())
    })?;
    let order_slots = n
        .checked_mul(order_stride)
        .ok_or_else(|| HawDBError::Execution("window ORDER BY key buffer size overflow".into()))?;
    let total_slots = part_slots
        .checked_add(order_slots)
        .ok_or_else(|| HawDBError::Execution("window key buffer size overflow".into()))?;
    if total_slots > 0 {
        let fixed_bytes = total_slots
            .checked_mul(std::mem::size_of::<RelationalValue>())
            .ok_or_else(|| HawDBError::Execution("window key buffer byte size overflow".into()))?;
        scratch_lease.grow(fixed_bytes)?;
    }
    let mut part_keys: Vec<RelationalValue> = Vec::with_capacity(part_slots);
    let mut order_keys: Vec<RelationalValue> = Vec::with_capacity(order_slots);
    if part_stride > 0 || order_stride > 0 {
        for row_bindings in input_rows {
            hawdb_executor::pipeline::runtime_checkpoint(task)?;
            let bound = build_bound_row(layouts, row_bindings);
            for expr in &call.window.partition_by {
                let val = evaluate_scalar(expr, &bound, parameters, Some(&inputs))?;
                let payload_bytes = val.estimated_payload_bytes();
                if payload_bytes > 0 {
                    scratch_lease.grow(payload_bytes)?;
                }
                part_keys.push(val);
            }
            for item in &call.window.order_by {
                let val = evaluate_scalar(&item.expression, &bound, parameters, Some(&inputs))?;
                let payload_bytes = val.estimated_payload_bytes();
                if payload_bytes > 0 {
                    scratch_lease.grow(payload_bytes)?;
                }
                order_keys.push(val);
            }
        }
    }
    fn key_slice(keys: &[RelationalValue], stride: usize, row: usize) -> &[RelationalValue] {
        let start = row * stride;
        &keys[start..start + stride]
    }

    // 2) Build partitions (PostgreSQL IS NOT DISTINCT FROM semantics) and sort
    //    `indices` in place without allocating a second index vector.
    let mut indices: Vec<usize> = (0..n).collect();
    let mut sort_error: Option<HawDBError> = None;
    let sort_by_order = |slice: &mut [usize], sort_error: &mut Option<HawDBError>| {
        slice.sort_by(|&a, &b| {
            if sort_error.is_some() {
                return Ordering::Equal;
            }
            for ((ka, kb), item) in key_slice(&order_keys, order_stride, a)
                .iter()
                .zip(key_slice(&order_keys, order_stride, b).iter())
                .zip(call.window.order_by.iter())
            {
                match pg_compare_value(ka, kb, item.direction, item.nulls) {
                    Ok(Ordering::Equal) => continue,
                    Ok(ord) => return ord,
                    Err(err) => {
                        *sort_error = Some(err);
                        return Ordering::Equal;
                    }
                }
            }
            Ordering::Equal
        });
    };
    let full_range = 0..n;
    let owned_ranges: Vec<std::ops::Range<usize>>;
    let ranges: &[std::ops::Range<usize>] = if part_stride == 0 {
        if order_stride > 0 {
            sort_by_order(&mut indices, &mut sort_error);
            if let Some(err) = sort_error.take() {
                return Err(err);
            }
        }
        std::slice::from_ref(&full_range)
    } else {
        indices.sort_by(|&a, &b| {
            if sort_error.is_some() {
                return Ordering::Equal;
            }
            for (ka, kb) in key_slice(&part_keys, part_stride, a)
                .iter()
                .zip(key_slice(&part_keys, part_stride, b).iter())
            {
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
            if !pg_slice_peer_equal(
                key_slice(&part_keys, part_stride, indices[i - 1]),
                key_slice(&part_keys, part_stride, indices[i]),
            )? {
                ranges.push(start..i);
                start = i;
            }
        }
        ranges.push(start..n);
        if order_stride > 0 {
            for range in &ranges {
                sort_by_order(&mut indices[range.clone()], &mut sort_error);
                if let Some(err) = sort_error.take() {
                    return Err(err);
                }
            }
        }
        owned_ranges = ranges;
        &owned_ranges
    };

    // 3) Compute window output per partition.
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
    for range in ranges {
        let part = &indices[range.clone()];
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
                        && order_stride > 0
                        && !pg_slice_peer_equal(
                            key_slice(&order_keys, order_stride, part[pos - 1]),
                            key_slice(&order_keys, order_stride, row_idx),
                        )?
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
                        && order_stride > 0
                        && !pg_slice_peer_equal(
                            key_slice(&order_keys, order_stride, part[pos - 1]),
                            key_slice(&order_keys, order_stride, row_idx),
                        )?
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
                        let bound = build_bound_row(layouts, &input_rows[row_idx]);
                        match evaluate_scalar(offset_expr, &bound, parameters, Some(&inputs))? {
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
                                build_bound_row(layouts, &input_rows[target_row_idx]);
                            let evaluated = evaluate_scalar(
                                &call.arguments[0],
                                &target_bound,
                                parameters,
                                Some(&inputs),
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
                        let bound = build_bound_row(layouts, &input_rows[row_idx]);
                        let raw_default =
                            evaluate_scalar(default_expr, &bound, parameters, Some(&inputs))?;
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

struct WindowRowsSource<'a> {
    rows: Vec<Row>,
    memory_lease: QueryMemoryLease,
    batch_rows: usize,
    batch_payload_bytes: NonZeroUsize,
    ledger: QueryMemoryLedger,
    task_context: Option<&'a hawdb_core::RuntimeTaskContext>,
}

impl BindingBatchSource<()> for WindowRowsSource<'_> {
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
            hawdb_executor::pipeline::runtime_checkpoint(self.task_context)?;
            let row_bytes = row_memory_bytes(&row);
            let res = batch.push(ExecutorBinding::values(row), emit);
            self.memory_lease.shrink(row_bytes);
            let mut control = res?;
            // `push` only flushes on memory pressure; the producer enforces `batch_rows`.
            if control == BatchControl::Continue && batch.is_full() {
                control = batch.emit(emit)?;
            }
            if control == BatchControl::Stop {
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
    let outer_select = named_projection(select);
    let output_schema = select_output_schema(select, state)?;
    let ledger = resources.memory_ledger()?;
    let account = ledger.account(
        QueryMemoryClass::BlockingState,
        "WindowExec",
        resources.execution_memory.blocking_operator_bytes,
    );

    let (layouts, next_col) = binding_layouts(select, state)?;

    let WindowProjection { calls, ids } =
        bind_window_projection(&outer_select, &layouts, parameters, state)?;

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
                bindings: BoundRowBindings::new(),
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
            for column in &layout.meta.schema.columns {
                base_projection.push(SelectProjection::Expression {
                    expression: hawdb_sql::Expr::column(SqlColumnRef {
                        qualifier: Some(layout.meta.qualifier.to_owned()),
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
                let mut values = Vec::with_capacity(layout.meta.schema.columns.len());
                for (offset_in_layout, col_schema) in layout.meta.schema.columns.iter().enumerate()
                {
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
        ids: &ids,
        parameters,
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
        let bound = build_bound_row(&layouts, row_bindings);
        let slots = expression::ProjectionSlots {
            ids: &ids,
            results: &per_call_results,
            row_index: row_idx,
        };
        let mut projected =
            expression::project_row(&bound, &outer_select.projection, parameters, Some(&slots))?;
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
        task_context: resources.task_context,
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
                task_context: resources.task_context,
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
    let outer_select = named_projection(select);
    let output_schema = select_output_schema(select, state)?;

    let (layouts, _) = binding_layouts(select, state)?;
    let WindowProjection { calls, .. } =
        bind_window_projection(&outer_select, &layouts, parameters, state)?;
    if !analyze {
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

    #[test]
    fn flat_keys_single_pass_and_stack_decimal_match_window_semantics() {
        let mut state = RelationalState::default();
        for sql in [
            "CREATE TABLE w (id BIGINT PRIMARY KEY, grp TEXT, subgrp BIGINT, d DECIMAL(18, 2), f DOUBLE PRECISION, label TEXT)",
            "INSERT INTO w (id, grp, subgrp, d, f, label) VALUES \
             (1, 'a', 1, 10.50, 2.0, 'r1'), \
             (2, 'a', 1, 10.50, 5.0, 'r2'), \
             (3, 'a', 2, 3.00, 1.0, 'r3'), \
             (4, 'b', 1, 7.25, 0.0, 'r4'), \
             (5, 'b', 1, 7.25, -0.0, 'r5'), \
             (6, 'b', 1, NULL, 9.0, 'r6')",
        ] {
            let tx = compile_relational_statement_sql(sql, &[], &state).unwrap();
            state = state
                .stage_transaction(
                    tx,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .unwrap();
        }
        let memory = ExecutionMemoryConfig::default();
        let limits = RelationalQueryLimits {
            max_output_rows: 1024,
            max_intermediate_rows: 1024,
            max_output_payload_bytes: 1024 * 1024,
            max_candidate_work: 10_000,
            hydration: RelationalHydrationBudget::default(),
            index_read: RelationalIndexReadLimits::default(),
            row_read: RelationalRowPageSnapshotReadLimits::default(),
        };
        let run = |sql: &str| {
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let prepared = hawdb_sql::RelationalPlanTemplateCache::new(Some(4))
                .prepare(sql)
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
            assert_eq!(ledger.snapshot().used_bytes, 0);
            out.rows
        };

        // Multi-column PARTITION BY + ORDER BY with RANK / DENSE_RANK / LAG / LEAD.
        let rows = run(
            "SELECT id, \
                    ROW_NUMBER() OVER (PARTITION BY grp, subgrp ORDER BY d, id) AS rn, \
                    RANK() OVER (PARTITION BY grp, subgrp ORDER BY d) AS rk, \
                    DENSE_RANK() OVER (PARTITION BY grp, subgrp ORDER BY d) AS dr, \
                    LAG(label, 1, 'none') OVER (PARTITION BY grp, subgrp ORDER BY d, id) AS prev_l, \
                    LEAD(label, 1, 'none') OVER (PARTITION BY grp, subgrp ORDER BY d, id) AS next_l \
             FROM w ORDER BY id",
        );
        assert_eq!(rows.len(), 6);
        assert_eq!(rows[0]["rn"], Value::Int(1));
        assert_eq!(rows[1]["rk"], Value::Int(1));
        assert_eq!(rows[1]["prev_l"], Value::String("r1".into()));
        assert_eq!(rows[3]["rk"], Value::Int(1));
        assert_eq!(rows[4]["dr"], Value::Int(1));
        assert_eq!(rows[5]["rn"], Value::Int(3));
        assert_eq!(rows[5]["next_l"], Value::String("none".into()));

        // Unpartitioned ORDER BY reuses `indices` in place.
        let unpart = run("SELECT id, ROW_NUMBER() OVER (ORDER BY f, id) AS rn FROM w ORDER BY id");
        assert_eq!(unpart[3]["rn"], Value::Int(1));
        assert_eq!(unpart[4]["rn"], Value::Int(2));

        // Stack Decimal -> f64 conversion matches std Display/parse bit-for-bit including NaN/-0.0.
        for s in [
            "0.00",
            "-0.00",
            "123456789012345.67",
            "-9999999999999999.99",
        ] {
            let dec: hawdb_core::Decimal = s.parse().unwrap();
            assert_eq!(decimal_to_f64(&dec), dec.to_string().parse::<f64>().ok());
        }
        assert_eq!(
            pg_compare_non_null(
                &RelationalValue::Decimal("10.50".parse().unwrap()),
                &RelationalValue::DoublePrecision(10.5),
            )
            .unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            pg_compare_non_null(
                &RelationalValue::Decimal("10.50".parse().unwrap()),
                &RelationalValue::DoublePrecision(f64::NAN),
            )
            .unwrap(),
            Ordering::Less
        );
        assert_eq!(
            pg_compare_non_null(
                &RelationalValue::DoublePrecision(f64::NAN),
                &RelationalValue::Decimal("10.50".parse().unwrap()),
            )
            .unwrap(),
            Ordering::Greater
        );
        assert_eq!(
            pg_compare_non_null(
                &RelationalValue::Decimal("0.00".parse().unwrap()),
                &RelationalValue::DoublePrecision(-0.0),
            )
            .unwrap(),
            Ordering::Equal
        );

        // Tight budget rejects fixed key-slot reservation BEFORE allocating key Vecs
        // and releases all ledger bytes.
        let tiny_mem = ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(1024).unwrap(),
            query_memory_bytes: NonZeroUsize::new(32 * 1024 * 1024).unwrap(),
            ..ExecutionMemoryConfig::default()
        };
        let ledger = QueryMemoryLedger::new(tiny_mem.query_memory_bytes);
        let prepared = hawdb_sql::RelationalPlanTemplateCache::new(Some(4))
            .prepare("SELECT id, ROW_NUMBER() OVER (PARTITION BY grp, subgrp ORDER BY d, id) AS rn FROM w")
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
                &tiny_mem,
                None,
            )
            .with_memory_ledger(&ledger),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("WindowExec") && err.contains("budget"),
            "{err}"
        );
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn output_source_never_exceeds_batch_rows_and_preserves_order() {
        const BATCH: usize = 8;
        let memory = ExecutionMemoryConfig::default();
        for count in [0, 1, BATCH - 1, BATCH, BATCH + 1, 2 * BATCH, 3 * BATCH + 2] {
            for stop_after in [None, Some(1usize)] {
                let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
                let rows: Vec<Row> = (0..count)
                    .map(|id| Row::from([("id".to_owned(), Value::Int(id as i64))]))
                    .collect();
                let bytes = rows.iter().map(row_memory_bytes).sum();
                let account = ledger.account(
                    QueryMemoryClass::BlockingState,
                    "window test input",
                    memory.blocking_operator_bytes,
                );
                let mut source = WindowRowsSource {
                    rows: rows.clone(),
                    memory_lease: account.reserve(bytes).unwrap(),
                    batch_rows: BATCH,
                    batch_payload_bytes: memory.batch_payload_bytes,
                    ledger: ledger.clone(),
                    task_context: None,
                };
                let mut sizes = Vec::new();
                let mut seen = Vec::new();
                source
                    .execute(&(), ExecutionLimit::unlimited(), &mut |batch| {
                        sizes.push(batch.len());
                        seen.extend(batch.into_iter().map(|binding| binding.values));
                        Ok(if stop_after == Some(sizes.len()) {
                            BatchControl::Stop
                        } else {
                            BatchControl::Continue
                        })
                    })
                    .unwrap();
                let mut expected: Vec<usize> = rows.chunks(BATCH).map(<[Row]>::len).collect();
                if let Some(batches) = stop_after {
                    expected.truncate(batches);
                }
                assert_eq!(sizes, expected, "count={count} stop_after={stop_after:?}");
                assert_eq!(seen, rows[..expected.iter().sum::<usize>()]);
                drop(source);
                assert_eq!(ledger.snapshot().used_bytes, 0);
            }
        }
    }

    #[test]
    fn batched_output_matches_single_batch_output() {
        const BATCH: usize = 8;
        let limits = RelationalQueryLimits {
            max_output_rows: 1024,
            max_intermediate_rows: 1024,
            max_output_payload_bytes: 1024 * 1024,
            max_candidate_work: 100_000,
            hydration: RelationalHydrationBudget::default(),
            index_read: RelationalIndexReadLimits::default(),
            row_read: RelationalRowPageSnapshotReadLimits::default(),
        };
        // Empty input, exactly one and two batches, one row over, and many partial batches.
        for count in [0, BATCH, 2 * BATCH, 2 * BATCH + 1, 101] {
            let mut state = RelationalState::default();
            let mut statements =
                vec!["CREATE TABLE w (id BIGINT PRIMARY KEY, grp BIGINT)".to_owned()];
            statements.extend(
                (0..count).map(|id| format!("INSERT INTO w (id, grp) VALUES ({id}, {})", id % 5)),
            );
            for sql in &statements {
                let tx = compile_relational_statement_sql(sql, &[], &state).unwrap();
                state = state
                    .stage_transaction(
                        tx,
                        RelationalMutationLimits::default(),
                        RelationalOverflowConfig::default(),
                    )
                    .unwrap();
            }
            let run = |sql: &str, batch_rows: usize| {
                let memory = ExecutionMemoryConfig {
                    batch_rows: NonZeroUsize::new(batch_rows).unwrap(),
                    ..ExecutionMemoryConfig::default()
                };
                let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
                let prepared = hawdb_sql::RelationalPlanTemplateCache::new(Some(4))
                    .prepare(sql)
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
                assert_eq!(ledger.snapshot().used_bytes, 0);
                out.rows
            };
            let window = "ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) AS rn";
            for sql in [
                format!("SELECT id, {window} FROM w"),
                format!("SELECT id, {window} FROM w ORDER BY rn, id"),
                format!("SELECT id, {window} FROM w LIMIT 9 OFFSET 7"),
                format!("SELECT DISTINCT grp, {window} FROM w"),
                format!("SELECT DISTINCT grp, {window} FROM w ORDER BY grp, rn"),
            ] {
                assert_eq!(run(&sql, BATCH), run(&sql, 4096), "count={count}: {sql}");
            }
        }
    }
}
