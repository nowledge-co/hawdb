// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Schema-bound, parameter-neutral mutation template cache (Step 1, #2163).
//!
//! Caches validated single-table DML compilation metadata inside the existing
//! `BoundRelationalPlanSlot` keyed by `(schema_epoch, BoundPlanParamShape)`:
//! - Pre-resolves table schema, `insert_column_positions`, column positions,
//!   target types, `returning` projections, `#1516` literal coercions, and
//!   pure-constant numeric/literal folds.
//! - Never caches row data, bound parameter values, `UuidV7`, or
//!   `CurrentTimestamp` defaults (all dynamic values evaluate fresh per run).
//! - Caps retention to `insert.rows.len() <= 16` and conservative estimated
//!   template size `<= 16 KiB`; larger statements execute uncached.

use super::{
    bind_relational_value_as, compile_comparison_op, compile_returning,
    materialize_column_default_parts, validate_mutation_column, CompiledRelationalStatement,
    RelationalReturningProjection,
};
use crate::{bind_relational_value, reject_non_public_schema};
use hawdb_core::numeric::{NumericBinaryOp, NumericType};
use hawdb_core::{HawDBError, Result, Value};
use hawdb_sql::{
    BoundPlanParamShape, Expr, ExprKind, PreparedRelationalSql, SqlArithmeticOperand,
    SqlAssignmentValue, SqlComparisonOp, SqlConflictAction, SqlPredicate, SqlStatement, SqlValue,
};
use hawdb_storage::relational::{
    BoundBigIntOperand, BoundNumericExpr, BoundParams, BoundPredicate, BoundRelationalWrite,
    BoundUpdateAssignment, BoundUpdateValue, BoundWritePlan, RelationalBigIntArithmeticOperator,
    RelationalBigIntOperand, RelationalColumnDefault, RelationalComparisonOp,
    RelationalConflictAction, RelationalInsertMode, RelationalNumericExpression,
    RelationalPredicate, RelationalRowComparisonField, RelationalScalarType, RelationalState,
    RelationalTableSchema, RelationalTransaction, RelationalUpdateAssignment,
    RelationalUpdateValue, RelationalUpsertAssignment, RelationalUpsertValue, RelationalValue,
    RelationalWrite, MAX_NUMERIC_EXPRESSION_DEPTH, MAX_NUMERIC_EXPRESSION_NODES,
};
use std::sync::Arc;

const MAX_CACHED_INSERT_ROWS: usize = 16;
const MAX_CACHED_TEMPLATE_BYTES: usize = 16 * 1024;

#[doc(hidden)]
pub fn compile_prepared_relational_statement_cached(
    prepared: &PreparedRelationalSql,
    parameters: &[Value],
    state: &RelationalState,
) -> Result<CompiledRelationalStatement> {
    if prepared.template.parameters.len() != parameters.len() {
        return Err(HawDBError::Semantic(format!(
            "PostgreSQL statement requires {} parameters, but {} parameters were supplied",
            prepared.template.parameters.len(),
            parameters.len()
        )));
    }
    let Some(slot) = prepared.bound_mutation.as_deref() else {
        return super::compile_prepared_relational_statement_with_result(
            &prepared.template,
            parameters,
            state,
        );
    };
    if !matches!(
        &prepared.template.statement,
        SqlStatement::Insert(_) | SqlStatement::Update(_) | SqlStatement::Delete(_)
    ) {
        return super::compile_prepared_relational_statement_with_result(
            &prepared.template,
            parameters,
            state,
        );
    }
    let Some(param_shape) = BoundPlanParamShape::from_parameters(parameters) else {
        return super::compile_prepared_relational_statement_with_result(
            &prepared.template,
            parameters,
            state,
        );
    };
    let schema_epoch = state.schema_epoch();
    if let Some(cached) = slot
        .get(schema_epoch, param_shape)
        .and_then(|any| any.downcast::<CompiledMutationTemplate>().ok())
    {
        return cached.instantiate(parameters);
    }
    let Some(template) =
        CompiledMutationTemplate::compile(&prepared.template.statement, parameters, state)?
    else {
        return super::compile_prepared_relational_statement_with_result(
            &prepared.template,
            parameters,
            state,
        );
    };
    // Instantiate before caching so failing parameter shapes never enter the slot.
    let compiled = template.instantiate(parameters)?;
    if template.estimated_bytes <= MAX_CACHED_TEMPLATE_BYTES {
        slot.set(
            schema_epoch,
            param_shape,
            Arc::new(template) as Arc<dyn std::any::Any + Send + Sync>,
        );
    }
    Ok(compiled)
}

#[doc(hidden)]
pub struct CompiledBoundRelationalStatement {
    pub write: BoundRelationalWrite,
    pub returning: Option<RelationalReturningProjection>,
}

/// Compiles or reuses a cached mutation template directly into a zero-AST-alloc
/// [`BoundRelationalWrite`] (#2163). Returns `Ok(None)` when the statement
/// shape must fall back to [`compile_prepared_relational_statement_cached`]
/// (multi-row `INSERT`, `ON CONFLICT`, `RowCompare`, cross-domain `#1516`
/// comparisons, or oversized templates).
#[doc(hidden)]
pub fn compile_prepared_relational_statement_bound(
    prepared: &PreparedRelationalSql,
    parameters: &[Value],
    state: &RelationalState,
) -> Result<Option<CompiledBoundRelationalStatement>> {
    if prepared.template.parameters.len() != parameters.len() {
        return Err(HawDBError::Semantic(format!(
            "PostgreSQL statement requires {} parameters, but {} parameters were supplied",
            prepared.template.parameters.len(),
            parameters.len()
        )));
    }
    let Some(slot) = prepared.bound_mutation.as_deref() else {
        return Ok(None);
    };
    if !matches!(
        &prepared.template.statement,
        SqlStatement::Insert(_) | SqlStatement::Update(_) | SqlStatement::Delete(_)
    ) {
        return Ok(None);
    }
    let Some(param_shape) = BoundPlanParamShape::from_parameters(parameters) else {
        return Ok(None);
    };
    let schema_epoch = state.schema_epoch();
    if let Some(cached) = slot
        .get(schema_epoch, param_shape)
        .and_then(|any| any.downcast::<CompiledMutationTemplate>().ok())
    {
        return cached.instantiate_bound(parameters);
    }
    let Some(template) =
        CompiledMutationTemplate::compile(&prepared.template.statement, parameters, state)?
    else {
        return Ok(None);
    };
    // Validate and bind before caching so failing parameter shapes never enter the slot.
    let bound = template.instantiate_bound(parameters)?;
    if bound.is_none() {
        // Still validate via instantiate before caching the fallback template.
        let _ = template.instantiate(parameters)?;
    }
    if template.estimated_bytes <= MAX_CACHED_TEMPLATE_BYTES {
        slot.set(
            schema_epoch,
            param_shape,
            Arc::new(template) as Arc<dyn std::any::Any + Send + Sync>,
        );
    }
    Ok(bound)
}

struct CompiledMutationTemplate {
    kind: MutationTemplateKind,
    bound: Option<BoundTemplateCache>,
    estimated_bytes: usize,
}

struct BoundTemplateCache {
    plan: Arc<BoundWritePlan>,
    slots: Vec<BoundParamSlot>,
}

enum BoundParamSlot {
    /// Dynamic value for an `UPDATE` assignment (`SET col = $n`) coerced to `target_type`.
    UpdateValue {
        expr: SqlValue,
        target_type: RelationalScalarType,
    },
    /// Dynamic value for a `BIGINT` arithmetic assignment operand.
    BigIntOperand(SqlValue),
    /// Dynamic numeric expression inside `SET col = <expr>`.
    Numeric(NumericTemplate),
    /// Dynamic column-free comparison RHS (`WHERE col <op> <expr>` or flipped `<expr> <op> col`).
    /// Returns `None` (falling back to cached `RelationalWrite`) if cross-domain.
    CompareDynamic {
        column_type: RelationalScalarType,
        expr: NumericTemplate,
    },
}

enum MutationTemplateKind {
    Insert(InsertTemplate),
    Update(UpdateTemplate),
    Delete(DeleteTemplate),
}

struct InsertTemplate {
    table: String,
    columns: Vec<(
        String,
        RelationalScalarType,
        Option<RelationalColumnDefault>,
    )>,
    positions: InsertPositionsTemplate,
    rows: Vec<Vec<BoundValueTemplate>>,
    on_conflict: Option<ConflictTemplate>,
    returning: Option<RelationalReturningProjection>,
}

enum InsertPositionsTemplate {
    Positional,
    Named { positions: Vec<usize> },
}

enum BoundValueTemplate {
    Constant(RelationalValue),
    Dynamic(SqlValue),
}

struct ConflictTemplate {
    conflict_columns: Vec<String>,
    action: ConflictActionTemplate,
}

enum ConflictActionTemplate {
    DoNothing,
    Update(Vec<UpsertAssignmentTemplate>),
}

struct UpsertAssignmentTemplate {
    column: String,
    value: UpsertValueTemplate,
}

enum UpsertValueTemplate {
    ExcludedColumn(String),
    Constant(RelationalValue),
    Dynamic(SqlValue),
}

struct UpdateTemplate {
    table: String,
    assignments: Vec<UpdateAssignmentTemplate>,
    predicate: PredicateTemplate,
    returning: Option<RelationalReturningProjection>,
}

struct UpdateAssignmentTemplate {
    column: String,
    target_type: RelationalScalarType,
    value: UpdateValueTemplate,
}

enum UpdateValueTemplate {
    Numeric(NumericTemplate),
    Column(String),
    Constant(RelationalValue),
    Dynamic(SqlValue),
    BigIntArithmetic {
        left: BigIntOperandTemplate,
        operator: RelationalBigIntArithmeticOperator,
        right: BigIntOperandTemplate,
    },
}

enum BigIntOperandTemplate {
    Column(String),
    Constant(RelationalValue),
    Dynamic(SqlValue),
}

struct DeleteTemplate {
    table: String,
    predicate: PredicateTemplate,
    returning: Option<RelationalReturningProjection>,
}

enum NumericTemplate {
    Constant(RelationalValue),
    Dynamic(SqlValue),
    Column(String),
    Binary {
        left: Box<Self>,
        op: NumericBinaryOp,
        right: Box<Self>,
    },
    Negate(Box<Self>),
    Cast {
        expression: Box<Self>,
        target: NumericType,
    },
}

enum PredicateTemplate {
    CompareConst {
        column: String,
        op: RelationalComparisonOp,
        value: RelationalValue,
    },
    CompareDynamic {
        column: String,
        column_type: RelationalScalarType,
        op: RelationalComparisonOp,
        expr: NumericTemplate,
    },
    NumericCompare {
        left: NumericTemplate,
        op: RelationalComparisonOp,
        right: NumericTemplate,
    },
    IsNull {
        column: String,
        negated: bool,
    },
    NumericIsNull {
        expression: NumericTemplate,
        negated: bool,
    },
    RowCompare {
        fields: Vec<RowComparisonFieldTemplate>,
        op: RelationalComparisonOp,
    },
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
}

struct RowComparisonFieldTemplate {
    equality: PredicateTemplate,
    ordering: Option<PredicateTemplate>,
}

impl CompiledMutationTemplate {
    fn compile(
        statement: &SqlStatement,
        parameters: &[Value],
        state: &RelationalState,
    ) -> Result<Option<Self>> {
        if let SqlStatement::Insert(insert) = statement
            && insert.rows.len() > MAX_CACHED_INSERT_ROWS
        {
            return Ok(None);
        }
        let coerced = crate::literal_coercion::coerce_mutation(statement, state, parameters)?;
        let kind = match coerced.as_ref() {
            SqlStatement::Insert(insert) => {
                reject_non_public_schema(insert.table.schema.as_deref())?;
                let schema = state.table_schema(&insert.table.name).ok_or_else(|| {
                    HawDBError::Semantic(format!("unknown relational table {}", insert.table.name))
                })?;
                if insert.rows.is_empty()
                    || schema
                        .columns
                        .iter()
                        .any(|col| matches!(col.default, Some(RelationalColumnDefault::Identity(_))))
                    || insert.rows.iter().flatten().any(|v| {
                        matches!(v, SqlValue::Expression(e) if matches!(e.kind, ExprKind::Default))
                    })
                {
                    return Ok(None);
                }
                let returning = compile_returning(
                    &insert.returning,
                    &insert.table.name,
                    None,
                    schema,
                    "INSERT",
                )?;
                let columns: Vec<_> = schema
                    .columns
                    .iter()
                    .map(|col| (col.name.clone(), col.scalar_type, col.default.clone()))
                    .collect();
                let (positions, rows) = if insert.columns.is_empty() {
                    let arity = insert.rows.first().map_or(0, Vec::len);
                    if insert.rows.is_empty()
                        || insert.rows.iter().any(|row| row.len() != arity)
                        || arity > schema.columns.len()
                    {
                        return Err(HawDBError::Semantic(format!(
                            "INSERT VALUES arity does not match columns of table {}",
                            schema.name
                        )));
                    }
                    let mut rows = Vec::with_capacity(insert.rows.len());
                    for values in &insert.rows {
                        let mut row = Vec::with_capacity(values.len());
                        for (position, value) in values.iter().enumerate() {
                            let column = &schema.columns[position];
                            row.push(compile_bound_value(
                                value,
                                column.scalar_type,
                                &column.name,
                            )?);
                        }
                        rows.push(row);
                    }
                    (InsertPositionsTemplate::Positional, rows)
                } else {
                    let positions = crate::insert_column_positions(
                        &insert.columns,
                        &insert.rows,
                        &schema.name,
                        &schema.columns,
                    )?;
                    let mut rows = Vec::with_capacity(insert.rows.len());
                    for values in &insert.rows {
                        let mut row = Vec::with_capacity(values.len());
                        for (position, value) in positions.iter().zip(values) {
                            let column = &schema.columns[*position];
                            row.push(compile_bound_value(
                                value,
                                column.scalar_type,
                                &column.name,
                            )?);
                        }
                        rows.push(row);
                    }
                    (InsertPositionsTemplate::Named { positions }, rows)
                };
                let on_conflict = match &insert.on_conflict {
                    None => None,
                    Some(conflict) => {
                        let action = match &conflict.action {
                            SqlConflictAction::DoNothing => ConflictActionTemplate::DoNothing,
                            SqlConflictAction::DoUpdate(assignments) => {
                                let mut compiled = Vec::with_capacity(assignments.len());
                                for assignment in assignments {
                                    let value = match &assignment.value {
                                        SqlAssignmentValue::Column(column)
                                            if column.qualifier.as_deref() == Some("excluded") =>
                                        {
                                            UpsertValueTemplate::ExcludedColumn(column.name.clone())
                                        }
                                        SqlAssignmentValue::Column(_) => {
                                            return Err(HawDBError::Semantic(
                                                "ON CONFLICT assignments only support EXCLUDED columns"
                                                    .to_string(),
                                            ));
                                        }
                                        SqlAssignmentValue::Value(value) => match value {
                                            SqlValue::Literal(_) => UpsertValueTemplate::Constant(
                                                bind_relational_value(value.clone(), &[])?,
                                            ),
                                            dynamic => {
                                                UpsertValueTemplate::Dynamic(dynamic.clone())
                                            }
                                        },
                                        SqlAssignmentValue::Expression(_)
                                        | SqlAssignmentValue::Arithmetic { .. } => {
                                            return Err(HawDBError::Semantic(
                                                "ON CONFLICT assignments do not support arithmetic expressions"
                                                    .to_string(),
                                            ));
                                        }
                                    };
                                    compiled.push(UpsertAssignmentTemplate {
                                        column: assignment.column.clone(),
                                        value,
                                    });
                                }
                                ConflictActionTemplate::Update(compiled)
                            }
                        };
                        Some(ConflictTemplate {
                            conflict_columns: conflict.columns.clone(),
                            action,
                        })
                    }
                };
                MutationTemplateKind::Insert(InsertTemplate {
                    table: insert.table.name.clone(),
                    columns,
                    positions,
                    rows,
                    on_conflict,
                    returning,
                })
            }
            SqlStatement::Delete(delete) => {
                reject_non_public_schema(delete.table.schema.as_deref())?;
                let schema = state.table_schema(&delete.table.name).ok_or_else(|| {
                    HawDBError::Semantic(format!("unknown relational table {}", delete.table.name))
                })?;
                let selection = delete.selection.as_ref().ok_or_else(|| {
                    HawDBError::Semantic(
                        "unbounded relational DELETE requires an explicit qualified workflow"
                            .to_string(),
                    )
                })?;
                let returning = compile_returning(
                    &delete.returning,
                    &delete.table.name,
                    delete.alias.as_deref(),
                    schema,
                    "DELETE",
                )?;
                let predicate = compile_predicate_template(
                    selection,
                    schema,
                    delete.alias.as_deref(),
                    &delete.table.name,
                )?;
                MutationTemplateKind::Delete(DeleteTemplate {
                    table: delete.table.name.clone(),
                    predicate,
                    returning,
                })
            }
            SqlStatement::Update(update) => {
                reject_non_public_schema(update.table.schema.as_deref())?;
                let schema = state.table_schema(&update.table.name).ok_or_else(|| {
                    HawDBError::Semantic(format!("unknown relational table {}", update.table.name))
                })?;
                if update.assignments.iter().any(|assignment| {
                    schema.column_position(&assignment.column).is_some_and(|p| {
                        matches!(
                            schema.columns[p].default,
                            Some(RelationalColumnDefault::Identity(spec)) if spec.always
                        )
                    })
                }) {
                    return Ok(None);
                }
                let selection = update.selection.as_ref().ok_or_else(|| {
                    HawDBError::Semantic(
                        "unbounded relational UPDATE requires an explicit qualified workflow"
                            .to_string(),
                    )
                })?;
                let returning = compile_returning(
                    &update.returning,
                    &update.table.name,
                    update.alias.as_deref(),
                    schema,
                    "UPDATE",
                )?;
                let mut assignments = Vec::with_capacity(update.assignments.len());
                for assignment in &update.assignments {
                    let position = schema.column_position(&assignment.column).ok_or_else(|| {
                        HawDBError::Semantic(format!(
                            "table {} has no column {}",
                            schema.name, assignment.column
                        ))
                    })?;
                    let target_type = schema.columns[position].scalar_type;
                    let value = match &assignment.value {
                        SqlAssignmentValue::Expression(expression) => {
                            UpdateValueTemplate::Numeric(compile_numeric_template(
                                expression,
                                schema,
                                update.alias.as_deref(),
                                &update.table.name,
                            )?)
                        }
                        SqlAssignmentValue::Column(column) => {
                            validate_mutation_column(
                                column,
                                schema,
                                update.alias.as_deref(),
                                &update.table.name,
                            )?;
                            if target_type.logical_type().is_numeric() {
                                UpdateValueTemplate::Numeric(NumericTemplate::Column(
                                    column.name.clone(),
                                ))
                            } else {
                                UpdateValueTemplate::Column(column.name.clone())
                            }
                        }
                        SqlAssignmentValue::Value(value) => match value {
                            SqlValue::Literal(_) => UpdateValueTemplate::Constant(
                                bind_relational_value_as(value, &[], target_type)?,
                            ),
                            dynamic => UpdateValueTemplate::Dynamic(dynamic.clone()),
                        },
                        SqlAssignmentValue::Arithmetic {
                            left,
                            operator,
                            right,
                        } => {
                            if target_type != RelationalScalarType::BigInt {
                                return Err(HawDBError::Semantic(format!(
                                    "UPDATE arithmetic assignment target {} must be BIGINT",
                                    assignment.column
                                )));
                            }
                            UpdateValueTemplate::BigIntArithmetic {
                                left: compile_bigint_operand_template(
                                    left,
                                    schema,
                                    update.alias.as_deref(),
                                    &update.table.name,
                                )?,
                                operator: match operator {
                                    hawdb_sql::SqlArithmeticOperator::Add => {
                                        RelationalBigIntArithmeticOperator::Add
                                    }
                                    hawdb_sql::SqlArithmeticOperator::Subtract => {
                                        RelationalBigIntArithmeticOperator::Subtract
                                    }
                                },
                                right: compile_bigint_operand_template(
                                    right,
                                    schema,
                                    update.alias.as_deref(),
                                    &update.table.name,
                                )?,
                            }
                        }
                    };
                    assignments.push(UpdateAssignmentTemplate {
                        column: assignment.column.clone(),
                        target_type,
                        value,
                    });
                }
                let predicate = compile_predicate_template(
                    selection,
                    schema,
                    update.alias.as_deref(),
                    &update.table.name,
                )?;
                MutationTemplateKind::Update(UpdateTemplate {
                    table: update.table.name.clone(),
                    assignments,
                    predicate,
                    returning,
                })
            }
            _ => return Ok(None),
        };
        let bound = build_bound_template(&kind);
        let estimated_bytes = estimate_template_bytes(&kind)
            .saturating_add(bound.as_ref().map_or(0, |b| b.plan.estimated_bytes()));
        Ok(Some(Self {
            kind,
            bound,
            estimated_bytes,
        }))
    }

    fn instantiate_bound(
        &self,
        parameters: &[Value],
    ) -> Result<Option<CompiledBoundRelationalStatement>> {
        let Some(bound) = self.bound.as_ref() else {
            return Ok(None);
        };
        let (insert_row, returning) = match &self.kind {
            MutationTemplateKind::Insert(insert) => {
                if insert.rows.len() != 1 || insert.on_conflict.is_some() {
                    return Ok(None);
                }
                let values = &insert.rows[0];
                let mut row = Vec::with_capacity(insert.columns.len());
                match &insert.positions {
                    InsertPositionsTemplate::Positional => {
                        for (position, value) in values.iter().enumerate() {
                            let (column_name, scalar_type, _) = &insert.columns[position];
                            row.push(instantiate_bound_value(
                                value,
                                parameters,
                                *scalar_type,
                                column_name,
                            )?);
                        }
                        for (_, scalar_type, default) in &insert.columns[values.len()..] {
                            row.push(materialize_column_default_parts(
                                *scalar_type,
                                default.as_ref(),
                            )?);
                        }
                    }
                    InsertPositionsTemplate::Named { positions } => {
                        for (_, scalar_type, default) in &insert.columns {
                            row.push(materialize_column_default_parts(
                                *scalar_type,
                                default.as_ref(),
                            )?);
                        }
                        for (position, value) in positions.iter().zip(values) {
                            let (column_name, scalar_type, _) = &insert.columns[*position];
                            row[*position] = instantiate_bound_value(
                                value,
                                parameters,
                                *scalar_type,
                                column_name,
                            )?;
                        }
                    }
                }
                (
                    Some(hawdb_storage::relational::RelationalRow::new(row)),
                    insert.returning.clone(),
                )
            }
            MutationTemplateKind::Update(update) => (None, update.returning.clone()),
            MutationTemplateKind::Delete(delete) => (None, delete.returning.clone()),
        };
        let params = if bound.slots.is_empty() {
            BoundParams::empty()
        } else if bound.slots.len() <= hawdb_storage::relational::bound_write::INLINE_BOUND_PARAMS {
            let mut inline = [const { RelationalValue::Null };
                hawdb_storage::relational::bound_write::INLINE_BOUND_PARAMS];
            for (idx, slot) in bound.slots.iter().enumerate() {
                let Some(value) = eval_bound_param_slot(slot, parameters)? else {
                    return Ok(None);
                };
                inline[idx] = value;
            }
            BoundParams::Inline {
                values: inline,
                len: bound.slots.len() as u8,
            }
        } else {
            let mut values = Vec::with_capacity(bound.slots.len());
            for slot in &bound.slots {
                let Some(value) = eval_bound_param_slot(slot, parameters)? else {
                    return Ok(None);
                };
                values.push(value);
            }
            BoundParams::Heap(values)
        };
        Ok(Some(CompiledBoundRelationalStatement {
            write: BoundRelationalWrite {
                plan: Arc::clone(&bound.plan),
                params,
                insert_row,
            },
            returning,
        }))
    }

    fn instantiate(&self, parameters: &[Value]) -> Result<CompiledRelationalStatement> {
        let (write, returning) = match &self.kind {
            MutationTemplateKind::Insert(insert) => {
                let mut rows = Vec::with_capacity(insert.rows.len());
                match &insert.positions {
                    InsertPositionsTemplate::Positional => {
                        for values in &insert.rows {
                            let mut row = Vec::with_capacity(insert.columns.len());
                            for (position, value) in values.iter().enumerate() {
                                let (column_name, scalar_type, _) = &insert.columns[position];
                                row.push(instantiate_bound_value(
                                    value,
                                    parameters,
                                    *scalar_type,
                                    column_name,
                                )?);
                            }
                            for (_, scalar_type, default) in &insert.columns[values.len()..] {
                                row.push(materialize_column_default_parts(
                                    *scalar_type,
                                    default.as_ref(),
                                )?);
                            }
                            rows.push(hawdb_storage::relational::RelationalRow::new(row));
                        }
                    }
                    InsertPositionsTemplate::Named { positions } => {
                        for values in &insert.rows {
                            let mut row = Vec::with_capacity(insert.columns.len());
                            for (_, scalar_type, default) in &insert.columns {
                                row.push(materialize_column_default_parts(
                                    *scalar_type,
                                    default.as_ref(),
                                )?);
                            }
                            for (position, value) in positions.iter().zip(values) {
                                let (column_name, scalar_type, _) = &insert.columns[*position];
                                row[*position] = instantiate_bound_value(
                                    value,
                                    parameters,
                                    *scalar_type,
                                    column_name,
                                )?;
                            }
                            rows.push(hawdb_storage::relational::RelationalRow::new(row));
                        }
                    }
                }
                let write = if let Some(conflict) = &insert.on_conflict {
                    let action = match &conflict.action {
                        ConflictActionTemplate::DoNothing => RelationalConflictAction::DoNothing,
                        ConflictActionTemplate::Update(assignments) => {
                            let mut compiled = Vec::with_capacity(assignments.len());
                            for assignment in assignments {
                                let value = match &assignment.value {
                                    UpsertValueTemplate::ExcludedColumn(name) => {
                                        RelationalUpsertValue::ExcludedColumn(name.clone())
                                    }
                                    UpsertValueTemplate::Constant(val) => {
                                        RelationalUpsertValue::Value(val.clone())
                                    }
                                    UpsertValueTemplate::Dynamic(expr) => {
                                        RelationalUpsertValue::Value(bind_relational_value(
                                            expr.clone(),
                                            parameters,
                                        )?)
                                    }
                                };
                                compiled.push(RelationalUpsertAssignment {
                                    column: assignment.column.clone(),
                                    value,
                                });
                            }
                            RelationalConflictAction::Update(compiled)
                        }
                    };
                    RelationalWrite::Upsert {
                        table: insert.table.clone(),
                        rows,
                        conflict_columns: conflict.conflict_columns.clone(),
                        action,
                    }
                } else {
                    RelationalWrite::Insert {
                        table: insert.table.clone(),
                        rows,
                        mode: RelationalInsertMode::Error,
                    }
                };
                (write, insert.returning.clone())
            }
            MutationTemplateKind::Delete(delete) => (
                RelationalWrite::DeleteWhere {
                    table: delete.table.clone(),
                    predicate: delete.predicate.instantiate(parameters)?,
                },
                delete.returning.clone(),
            ),
            MutationTemplateKind::Update(update) => {
                let mut assignments = Vec::with_capacity(update.assignments.len());
                for assignment in &update.assignments {
                    let value = match &assignment.value {
                        UpdateValueTemplate::Numeric(expr) => {
                            RelationalUpdateValue::Numeric(expr.instantiate(parameters)?)
                        }
                        UpdateValueTemplate::Column(name) => {
                            RelationalUpdateValue::Column(name.clone())
                        }
                        UpdateValueTemplate::Constant(val) => {
                            RelationalUpdateValue::Value(val.clone())
                        }
                        UpdateValueTemplate::Dynamic(expr) => RelationalUpdateValue::Value(
                            bind_relational_value_as(expr, parameters, assignment.target_type)?,
                        ),
                        UpdateValueTemplate::BigIntArithmetic {
                            left,
                            operator,
                            right,
                        } => RelationalUpdateValue::BigIntArithmetic {
                            left: left.instantiate(parameters)?,
                            operator: *operator,
                            right: right.instantiate(parameters)?,
                        },
                    };
                    assignments.push(RelationalUpdateAssignment {
                        column: assignment.column.clone(),
                        value,
                    });
                }
                (
                    RelationalWrite::UpdateWhere {
                        table: update.table.clone(),
                        assignments,
                        predicate: update.predicate.instantiate(parameters)?,
                    },
                    update.returning.clone(),
                )
            }
        };
        Ok(CompiledRelationalStatement {
            transaction: RelationalTransaction {
                writes: vec![write],
            },
            returning,
        })
    }
}

fn instantiate_bound_value(
    value: &BoundValueTemplate,
    parameters: &[Value],
    scalar_type: RelationalScalarType,
    column_name: &str,
) -> Result<RelationalValue> {
    match value {
        BoundValueTemplate::Constant(val) => Ok(val.clone()),
        BoundValueTemplate::Dynamic(expr) => {
            bind_relational_value_as(expr, parameters, scalar_type).map_err(|error| {
                HawDBError::Semantic(format!(
                    "failed to bind INSERT column {column_name}: {error}"
                ))
            })
        }
    }
}

fn compile_bound_value(
    value: &SqlValue,
    scalar_type: RelationalScalarType,
    column_name: &str,
) -> Result<BoundValueTemplate> {
    match value {
        SqlValue::Literal(_) => bind_relational_value_as(value, &[], scalar_type)
            .map(BoundValueTemplate::Constant)
            .map_err(|error| {
                HawDBError::Semantic(format!(
                    "failed to bind INSERT column {column_name}: {error}"
                ))
            }),
        dynamic => Ok(BoundValueTemplate::Dynamic(dynamic.clone())),
    }
}

fn compile_bigint_operand_template(
    operand: &SqlArithmeticOperand,
    schema: &RelationalTableSchema,
    alias: Option<&str>,
    table: &str,
) -> Result<BigIntOperandTemplate> {
    match operand {
        SqlArithmeticOperand::Column(column) => {
            validate_mutation_column(column, schema, alias, table)?;
            let position = schema.column_position(&column.name).ok_or_else(|| {
                HawDBError::Semantic(format!(
                    "table {} has no column {}",
                    schema.name, column.name
                ))
            })?;
            if schema.columns[position].scalar_type != RelationalScalarType::BigInt {
                return Err(HawDBError::Semantic(format!(
                    "UPDATE arithmetic source column {} must be BIGINT",
                    column.name
                )));
            }
            Ok(BigIntOperandTemplate::Column(column.name.clone()))
        }
        SqlArithmeticOperand::Value(value) => match value {
            SqlValue::Literal(_) => {
                let bound = bind_relational_value_as(value, &[], RelationalScalarType::BigInt)?;
                if !matches!(bound, RelationalValue::BigInt(_)) {
                    return Err(HawDBError::Semantic(
                        "UPDATE arithmetic values must be non-null BIGINT scalars".to_string(),
                    ));
                }
                Ok(BigIntOperandTemplate::Constant(bound))
            }
            dynamic => Ok(BigIntOperandTemplate::Dynamic(dynamic.clone())),
        },
    }
}

impl BigIntOperandTemplate {
    fn instantiate(&self, parameters: &[Value]) -> Result<RelationalBigIntOperand> {
        match self {
            Self::Column(name) => Ok(RelationalBigIntOperand::Column(name.clone())),
            Self::Constant(value) => Ok(RelationalBigIntOperand::Value(value.clone())),
            Self::Dynamic(expr) => {
                let value =
                    bind_relational_value_as(expr, parameters, RelationalScalarType::BigInt)?;
                if !matches!(value, RelationalValue::BigInt(_)) {
                    return Err(HawDBError::Semantic(
                        "UPDATE arithmetic values must be non-null BIGINT scalars".to_string(),
                    ));
                }
                Ok(RelationalBigIntOperand::Value(value))
            }
        }
    }
}

fn compile_numeric_template(
    expression: &Expr,
    schema: &RelationalTableSchema,
    alias: Option<&str>,
    table: &str,
) -> Result<NumericTemplate> {
    let mut remaining = MAX_NUMERIC_EXPRESSION_NODES;
    compile_numeric_node(expression, schema, alias, table, 0, &mut remaining)
}

fn compile_numeric_node(
    expression: &Expr,
    schema: &RelationalTableSchema,
    alias: Option<&str>,
    table: &str,
    depth: usize,
    remaining: &mut usize,
) -> Result<NumericTemplate> {
    use NumericTemplate as N;
    if depth > MAX_NUMERIC_EXPRESSION_DEPTH || *remaining == 0 {
        return Err(HawDBError::Semantic(
            "numeric expression exceeds 64 levels or 4096 nodes".into(),
        ));
    }
    *remaining -= 1;
    let mut child = |expr| compile_numeric_node(expr, schema, alias, table, depth + 1, remaining);
    Ok(match &expression.kind {
        ExprKind::Column(column) => {
            validate_mutation_column(column, schema, alias, table)?;
            N::Column(column.name.clone())
        }
        ExprKind::Value(value) => match value {
            SqlValue::Literal(_) => N::Constant(bind_relational_value(value.clone(), &[])?),
            dynamic => N::Dynamic(dynamic.clone()),
        },
        ExprKind::Arithmetic { left, op, right } => {
            let left = child(left)?;
            let right = child(right)?;
            if let (N::Constant(left), N::Constant(right)) = (&left, &right) {
                let left = crate::query_value::relational_to_value(left)?;
                let right = crate::query_value::relational_to_value(right)?;
                N::Constant(crate::query_value::value_to_relational(
                    hawdb_core::numeric::evaluate_numeric(left.as_ref(), *op, right.as_ref())?,
                )?)
            } else {
                N::Binary {
                    left: Box::new(left),
                    op: *op,
                    right: Box::new(right),
                }
            }
        }
        ExprKind::Negate(inner) => {
            let inner = child(inner)?;
            if let N::Constant(value) = &inner {
                let value = crate::query_value::relational_to_value(value)?;
                N::Constant(crate::query_value::value_to_relational(
                    hawdb_core::numeric::negate_numeric(value.as_ref())?,
                )?)
            } else {
                N::Negate(Box::new(inner))
            }
        }
        ExprKind::Cast { expression, target } => {
            let inner = child(expression)?;
            if let N::Constant(value) = &inner {
                let value = crate::query_value::relational_to_value(value)?;
                N::Constant(crate::query_value::value_to_relational(
                    hawdb_core::numeric::cast_numeric(value.as_ref(), *target)?,
                )?)
            } else {
                N::Cast {
                    expression: Box::new(inner),
                    target: *target,
                }
            }
        }
        _ => {
            return Err(HawDBError::Semantic(
                "unsupported numeric mutation expression".into(),
            ))
        }
    })
}

impl NumericTemplate {
    fn is_column_free(&self) -> bool {
        match self {
            Self::Constant(_) | Self::Dynamic(_) => true,
            Self::Column(_) => false,
            Self::Binary { left, right, .. } => left.is_column_free() && right.is_column_free(),
            Self::Negate(inner)
            | Self::Cast {
                expression: inner, ..
            } => inner.is_column_free(),
        }
    }

    fn instantiate(&self, parameters: &[Value]) -> Result<RelationalNumericExpression> {
        use RelationalNumericExpression as R;
        Ok(match self {
            Self::Constant(value) => R::Value(value.clone()),
            Self::Dynamic(expr) => R::Value(bind_relational_value(expr.clone(), parameters)?),
            Self::Column(name) => R::Column(name.clone()),
            Self::Binary { left, op, right } => {
                let left = left.instantiate(parameters)?;
                let right = right.instantiate(parameters)?;
                if let (R::Value(left), R::Value(right)) = (&left, &right) {
                    let left = crate::query_value::relational_to_value(left)?;
                    let right = crate::query_value::relational_to_value(right)?;
                    R::Value(crate::query_value::value_to_relational(
                        hawdb_core::numeric::evaluate_numeric(left.as_ref(), *op, right.as_ref())?,
                    )?)
                } else {
                    R::Binary {
                        left: Box::new(left),
                        op: *op,
                        right: Box::new(right),
                    }
                }
            }
            Self::Negate(inner) => {
                let inner = inner.instantiate(parameters)?;
                if let R::Value(value) = &inner {
                    let value = crate::query_value::relational_to_value(value)?;
                    R::Value(crate::query_value::value_to_relational(
                        hawdb_core::numeric::negate_numeric(value.as_ref())?,
                    )?)
                } else {
                    R::Negate(Box::new(inner))
                }
            }
            Self::Cast { expression, target } => {
                let inner = expression.instantiate(parameters)?;
                if let R::Value(value) = &inner {
                    let value = crate::query_value::relational_to_value(value)?;
                    R::Value(crate::query_value::value_to_relational(
                        hawdb_core::numeric::cast_numeric(value.as_ref(), *target)?,
                    )?)
                } else {
                    R::Cast {
                        expression: Box::new(inner),
                        target: *target,
                    }
                }
            }
        })
    }
}

fn compile_predicate_template(
    predicate: &SqlPredicate,
    schema: &RelationalTableSchema,
    alias: Option<&str>,
    table: &str,
) -> Result<PredicateTemplate> {
    let compile = |pred| compile_predicate_template(pred, schema, alias, table);
    Ok(match &predicate.kind {
        ExprKind::And(left, right) => {
            PredicateTemplate::And(Box::new(compile(left)?), Box::new(compile(right)?))
        }
        ExprKind::Or(left, right) => {
            PredicateTemplate::Or(Box::new(compile(left)?), Box::new(compile(right)?))
        }
        ExprKind::Not(inner) => PredicateTemplate::Not(Box::new(compile(inner)?)),
        ExprKind::Compare { left, op, right } => {
            compile_comparison_template(left, *op, right, schema, alias, table)?
        }
        ExprKind::RowCompare { left, op, right } => {
            if left.len() != right.len() || left.is_empty() {
                return Err(HawDBError::Semantic(
                    "row comparison requires the same non-zero number of fields on both sides"
                        .to_string(),
                ));
            }
            let strict = match op {
                SqlComparisonOp::Lt | SqlComparisonOp::Lte => Some(SqlComparisonOp::Lt),
                SqlComparisonOp::Gt | SqlComparisonOp::Gte => Some(SqlComparisonOp::Gt),
                SqlComparisonOp::Eq | SqlComparisonOp::NotEq => None,
            };
            let fields = (0..left.len())
                .map(|index| {
                    Ok(RowComparisonFieldTemplate {
                        equality: compile_comparison_template(
                            &left[index],
                            SqlComparisonOp::Eq,
                            &right[index],
                            schema,
                            alias,
                            table,
                        )?,
                        ordering: strict
                            .map(|strict_op| {
                                compile_comparison_template(
                                    &left[index],
                                    strict_op,
                                    &right[index],
                                    schema,
                                    alias,
                                    table,
                                )
                            })
                            .transpose()?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            PredicateTemplate::RowCompare {
                fields,
                op: compile_comparison_op(*op),
            }
        }
        ExprKind::Like { .. } => {
            return Err(HawDBError::Semantic(
                "single-table mutation predicates do not support LIKE or ILIKE".to_string(),
            ));
        }
        ExprKind::InList {
            left,
            values,
            negated,
        } => {
            let comparison_op = if *negated {
                SqlComparisonOp::NotEq
            } else {
                SqlComparisonOp::Eq
            };
            let mut values = values.iter();
            let first = values.next().ok_or_else(|| {
                HawDBError::Semantic("mutation IN list must not be empty".to_string())
            })?;
            let mut acc =
                compile_comparison_template(left, comparison_op, first, schema, alias, table)?;
            for right in values {
                let pred =
                    compile_comparison_template(left, comparison_op, right, schema, alias, table)?;
                acc = if *negated {
                    PredicateTemplate::And(Box::new(acc), Box::new(pred))
                } else {
                    PredicateTemplate::Or(Box::new(acc), Box::new(pred))
                };
            }
            acc
        }
        ExprKind::IsNull {
            expression,
            negated,
        } => {
            if let Some(column) = expression.as_column() {
                validate_mutation_column(column, schema, alias, table)?;
                PredicateTemplate::IsNull {
                    column: column.name.clone(),
                    negated: *negated,
                }
            } else {
                PredicateTemplate::NumericIsNull {
                    expression: compile_numeric_template(expression, schema, alias, table)?,
                    negated: *negated,
                }
            }
        }
        _ => {
            return Err(HawDBError::Semantic(
                "unsupported single-table mutation predicate".to_owned(),
            ));
        }
    })
}

fn compile_comparison_template(
    left: &Expr,
    op: SqlComparisonOp,
    right: &Expr,
    schema: &RelationalTableSchema,
    alias: Option<&str>,
    table: &str,
) -> Result<PredicateTemplate> {
    use NumericTemplate as N;
    let mut left = compile_numeric_template(left, schema, alias, table)?;
    let mut right = compile_numeric_template(right, schema, alias, table)?;
    let mut op = compile_comparison_op(op);
    if left.is_column_free() && matches!(&right, N::Column(_)) {
        std::mem::swap(&mut left, &mut right);
        op = match op {
            RelationalComparisonOp::Lt => RelationalComparisonOp::Gt,
            RelationalComparisonOp::Lte => RelationalComparisonOp::Gte,
            RelationalComparisonOp::Gt => RelationalComparisonOp::Lt,
            RelationalComparisonOp::Gte => RelationalComparisonOp::Lte,
            other => other,
        };
    }
    match (left, right) {
        (N::Column(column), N::Constant(raw_value)) => {
            let kind = schema.columns[schema
                .column_position(&column)
                .expect("validated numeric column")]
            .scalar_type;
            let value = crate::query_value::value_to_relational_as(
                crate::query_value::relational_to_value(&raw_value)?,
                kind,
            )?;
            if value == RelationalValue::Null || kind.same_value_domain(value.scalar_type()) {
                return Ok(PredicateTemplate::CompareConst { column, op, value });
            }
            Ok(PredicateTemplate::NumericCompare {
                left: N::Column(column),
                op,
                right: N::Constant(raw_value),
            })
        }
        (N::Column(column), expr) if expr.is_column_free() => {
            let column_type = schema.columns[schema
                .column_position(&column)
                .expect("validated numeric column")]
            .scalar_type;
            Ok(PredicateTemplate::CompareDynamic {
                column,
                column_type,
                op,
                expr,
            })
        }
        (left, right) => Ok(PredicateTemplate::NumericCompare { left, op, right }),
    }
}

impl PredicateTemplate {
    fn instantiate(&self, parameters: &[Value]) -> Result<RelationalPredicate> {
        Ok(match self {
            Self::CompareConst { column, op, value } => RelationalPredicate::Compare {
                column: column.clone(),
                op: *op,
                value: value.clone(),
            },
            Self::CompareDynamic {
                column,
                column_type,
                op,
                expr,
            } => {
                let raw_value = match expr.instantiate(parameters)? {
                    RelationalNumericExpression::Value(value) => value,
                    other => {
                        return Ok(RelationalPredicate::NumericCompare {
                            left: RelationalNumericExpression::Column(column.clone()),
                            op: *op,
                            right: other,
                        });
                    }
                };
                let coerced = crate::query_value::value_to_relational_as(
                    crate::query_value::relational_to_value(&raw_value)?,
                    *column_type,
                )?;
                if coerced == RelationalValue::Null
                    || column_type.same_value_domain(coerced.scalar_type())
                {
                    RelationalPredicate::Compare {
                        column: column.clone(),
                        op: *op,
                        value: coerced,
                    }
                } else {
                    RelationalPredicate::NumericCompare {
                        left: RelationalNumericExpression::Column(column.clone()),
                        op: *op,
                        right: RelationalNumericExpression::Value(raw_value),
                    }
                }
            }
            Self::NumericCompare { left, op, right } => RelationalPredicate::NumericCompare {
                left: left.instantiate(parameters)?,
                op: *op,
                right: right.instantiate(parameters)?,
            },
            Self::IsNull { column, negated } => RelationalPredicate::IsNull {
                column: column.clone(),
                negated: *negated,
            },
            Self::NumericIsNull {
                expression,
                negated,
            } => RelationalPredicate::NumericIsNull {
                expression: expression.instantiate(parameters)?,
                negated: *negated,
            },
            Self::RowCompare { fields, op } => RelationalPredicate::RowCompare {
                fields: fields
                    .iter()
                    .map(|field| {
                        Ok(RelationalRowComparisonField {
                            equality: field.equality.instantiate(parameters)?,
                            ordering: field
                                .ordering
                                .as_ref()
                                .map(|ord| ord.instantiate(parameters))
                                .transpose()?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?,
                op: *op,
            },
            Self::And(left, right) => RelationalPredicate::And(
                Box::new(left.instantiate(parameters)?),
                Box::new(right.instantiate(parameters)?),
            ),
            Self::Or(left, right) => RelationalPredicate::Or(
                Box::new(left.instantiate(parameters)?),
                Box::new(right.instantiate(parameters)?),
            ),
            Self::Not(inner) => RelationalPredicate::Not(Box::new(inner.instantiate(parameters)?)),
        })
    }
}

fn eval_numeric_value(template: &NumericTemplate, parameters: &[Value]) -> Result<RelationalValue> {
    match template {
        NumericTemplate::Constant(value) => Ok(value.clone()),
        NumericTemplate::Dynamic(expr) => bind_relational_value(expr.clone(), parameters),
        NumericTemplate::Column(_) => Err(HawDBError::Semantic(
            "expected column-free numeric expression".into(),
        )),
        NumericTemplate::Binary { left, op, right } => {
            let left = eval_numeric_value(left, parameters)?;
            let right = eval_numeric_value(right, parameters)?;
            let left = crate::query_value::relational_to_value(&left)?;
            let right = crate::query_value::relational_to_value(&right)?;
            crate::query_value::value_to_relational(hawdb_core::numeric::evaluate_numeric(
                left.as_ref(),
                *op,
                right.as_ref(),
            )?)
        }
        NumericTemplate::Negate(inner) => {
            let value = eval_numeric_value(inner, parameters)?;
            let value = crate::query_value::relational_to_value(&value)?;
            crate::query_value::value_to_relational(hawdb_core::numeric::negate_numeric(
                value.as_ref(),
            )?)
        }
        NumericTemplate::Cast { expression, target } => {
            let value = eval_numeric_value(expression, parameters)?;
            let value = crate::query_value::relational_to_value(&value)?;
            crate::query_value::value_to_relational(hawdb_core::numeric::cast_numeric(
                value.as_ref(),
                *target,
            )?)
        }
    }
}

fn eval_bound_param_slot(
    slot: &BoundParamSlot,
    parameters: &[Value],
) -> Result<Option<RelationalValue>> {
    match slot {
        BoundParamSlot::UpdateValue { expr, target_type } => {
            bind_relational_value_as(expr, parameters, *target_type).map(Some)
        }
        BoundParamSlot::BigIntOperand(expr) => {
            let value = bind_relational_value_as(expr, parameters, RelationalScalarType::BigInt)?;
            if !matches!(value, RelationalValue::BigInt(_)) {
                return Err(HawDBError::Semantic(
                    "UPDATE arithmetic values must be non-null BIGINT scalars".to_string(),
                ));
            }
            Ok(Some(value))
        }
        BoundParamSlot::Numeric(template) => eval_numeric_value(template, parameters).map(Some),
        BoundParamSlot::CompareDynamic { column_type, expr } => {
            let raw_value = eval_numeric_value(expr, parameters)?;
            let coerced = crate::query_value::value_to_relational_as(
                crate::query_value::relational_to_value(&raw_value)?,
                *column_type,
            )?;
            if coerced == RelationalValue::Null
                || column_type.same_value_domain(coerced.scalar_type())
            {
                Ok(Some(coerced))
            } else {
                // Preserve #1516 cross-domain NumericCompare fallback.
                Ok(None)
            }
        }
    }
}

fn build_bound_numeric(
    template: &NumericTemplate,
    slots: &mut Vec<BoundParamSlot>,
) -> Option<BoundNumericExpr> {
    if template.is_column_free() && !matches!(template, NumericTemplate::Constant(_)) {
        let slot = u16::try_from(slots.len()).ok()?;
        slots.push(BoundParamSlot::Numeric(clone_numeric_template(template)));
        return Some(BoundNumericExpr::Param(slot));
    }
    Some(match template {
        NumericTemplate::Constant(value) => BoundNumericExpr::Value(value.clone()),
        NumericTemplate::Dynamic(_) => unreachable!("handled above as column-free"),
        NumericTemplate::Column(name) => BoundNumericExpr::Column(Arc::from(name.as_str())),
        NumericTemplate::Binary { left, op, right } => BoundNumericExpr::Binary {
            left: Box::new(build_bound_numeric(left, slots)?),
            op: *op,
            right: Box::new(build_bound_numeric(right, slots)?),
        },
        NumericTemplate::Negate(inner) => {
            BoundNumericExpr::Negate(Box::new(build_bound_numeric(inner, slots)?))
        }
        NumericTemplate::Cast { expression, target } => BoundNumericExpr::Cast {
            expression: Box::new(build_bound_numeric(expression, slots)?),
            target: *target,
        },
    })
}

fn clone_numeric_template(template: &NumericTemplate) -> NumericTemplate {
    match template {
        NumericTemplate::Constant(v) => NumericTemplate::Constant(v.clone()),
        NumericTemplate::Dynamic(v) => NumericTemplate::Dynamic(v.clone()),
        NumericTemplate::Column(s) => NumericTemplate::Column(s.clone()),
        NumericTemplate::Binary { left, op, right } => NumericTemplate::Binary {
            left: Box::new(clone_numeric_template(left)),
            op: *op,
            right: Box::new(clone_numeric_template(right)),
        },
        NumericTemplate::Negate(inner) => {
            NumericTemplate::Negate(Box::new(clone_numeric_template(inner)))
        }
        NumericTemplate::Cast { expression, target } => NumericTemplate::Cast {
            expression: Box::new(clone_numeric_template(expression)),
            target: *target,
        },
    }
}

fn build_bound_predicate(
    template: &PredicateTemplate,
    slots: &mut Vec<BoundParamSlot>,
) -> Option<BoundPredicate> {
    Some(match template {
        PredicateTemplate::CompareConst { column, op, value } => BoundPredicate::CompareConst {
            column: Arc::from(column.as_str()),
            op: *op,
            value: value.clone(),
        },
        PredicateTemplate::CompareDynamic {
            column,
            column_type,
            op,
            expr,
        } => {
            let slot = u16::try_from(slots.len()).ok()?;
            slots.push(BoundParamSlot::CompareDynamic {
                column_type: *column_type,
                expr: clone_numeric_template(expr),
            });
            BoundPredicate::CompareParam {
                column: Arc::from(column.as_str()),
                op: *op,
                slot,
            }
        }
        PredicateTemplate::IsNull { column, negated } => BoundPredicate::IsNull {
            column: Arc::from(column.as_str()),
            negated: *negated,
        },
        PredicateTemplate::And(left, right) => BoundPredicate::And(
            Box::new(build_bound_predicate(left, slots)?),
            Box::new(build_bound_predicate(right, slots)?),
        ),
        PredicateTemplate::Or(left, right) => BoundPredicate::Or(
            Box::new(build_bound_predicate(left, slots)?),
            Box::new(build_bound_predicate(right, slots)?),
        ),
        PredicateTemplate::Not(inner) => {
            BoundPredicate::Not(Box::new(build_bound_predicate(inner, slots)?))
        }
        PredicateTemplate::NumericCompare { .. }
        | PredicateTemplate::NumericIsNull { .. }
        | PredicateTemplate::RowCompare { .. } => return None,
    })
}

fn build_bound_template(kind: &MutationTemplateKind) -> Option<BoundTemplateCache> {
    let mut slots = Vec::new();
    let plan = match kind {
        MutationTemplateKind::Insert(insert) => {
            if insert.rows.len() != 1 || insert.on_conflict.is_some() {
                return None;
            }
            BoundWritePlan::Insert {
                table: Arc::from(insert.table.as_str()),
                mode: RelationalInsertMode::Error,
            }
        }
        MutationTemplateKind::Delete(delete) => BoundWritePlan::DeleteWhere {
            table: Arc::from(delete.table.as_str()),
            predicate: Arc::new(build_bound_predicate(&delete.predicate, &mut slots)?),
        },
        MutationTemplateKind::Update(update) => {
            let mut assignments = Vec::with_capacity(update.assignments.len());
            for assignment in &update.assignments {
                let value = match &assignment.value {
                    UpdateValueTemplate::Numeric(expr) => {
                        BoundUpdateValue::Numeric(build_bound_numeric(expr, &mut slots)?)
                    }
                    UpdateValueTemplate::Column(name) => {
                        BoundUpdateValue::Column(Arc::from(name.as_str()))
                    }
                    UpdateValueTemplate::Constant(val) => BoundUpdateValue::Value(val.clone()),
                    UpdateValueTemplate::Dynamic(expr) => {
                        let slot = u16::try_from(slots.len()).ok()?;
                        slots.push(BoundParamSlot::UpdateValue {
                            expr: expr.clone(),
                            target_type: assignment.target_type,
                        });
                        BoundUpdateValue::Param(slot)
                    }
                    UpdateValueTemplate::BigIntArithmetic {
                        left,
                        operator,
                        right,
                    } => {
                        let mut convert =
                            |op: &BigIntOperandTemplate| -> Option<BoundBigIntOperand> {
                                Some(match op {
                                    BigIntOperandTemplate::Column(name) => {
                                        BoundBigIntOperand::Column(Arc::from(name.as_str()))
                                    }
                                    BigIntOperandTemplate::Constant(val) => {
                                        BoundBigIntOperand::Value(val.clone())
                                    }
                                    BigIntOperandTemplate::Dynamic(expr) => {
                                        let slot = u16::try_from(slots.len()).ok()?;
                                        slots.push(BoundParamSlot::BigIntOperand(expr.clone()));
                                        BoundBigIntOperand::Param(slot)
                                    }
                                })
                            };
                        BoundUpdateValue::BigIntArithmetic {
                            left: convert(left)?,
                            operator: *operator,
                            right: convert(right)?,
                        }
                    }
                };
                assignments.push(BoundUpdateAssignment {
                    column: Arc::from(assignment.column.as_str()),
                    value,
                });
            }
            BoundWritePlan::UpdateWhere {
                table: Arc::from(update.table.as_str()),
                assignments: assignments.into(),
                predicate: Arc::new(build_bound_predicate(&update.predicate, &mut slots)?),
            }
        }
    };
    Some(BoundTemplateCache {
        plan: Arc::new(plan),
        slots,
    })
}

fn estimate_template_bytes(kind: &MutationTemplateKind) -> usize {
    fn rel_value(value: &RelationalValue) -> usize {
        std::mem::size_of::<RelationalValue>().saturating_add(value.estimated_payload_bytes())
    }
    fn core_value(value: &Value) -> usize {
        match value {
            Value::String(text) => text.capacity(),
            Value::Binary(bytes) => bytes.capacity(),
            Value::Vector(vector) => vector.retained_capacity(),
            Value::List(items) => items
                .capacity()
                .saturating_mul(std::mem::size_of::<Value>())
                .saturating_add(
                    items
                        .iter()
                        .fold(0usize, |acc, item| acc.saturating_add(core_value(item))),
                ),
            Value::Map(entries) => entries.iter().fold(0usize, |acc, (k, v)| {
                acc.saturating_add(
                    std::mem::size_of::<(String, Value)>()
                        .saturating_add(k.capacity())
                        .saturating_add(core_value(v)),
                )
            }),
            Value::Duration(duration) => std::mem::size_of_val(duration.as_ref()),
            Value::Null
            | Value::Bool(_)
            | Value::Int(_)
            | Value::Float(_)
            | Value::Decimal(_)
            | Value::Uuid(_)
            | Value::Date(_)
            | Value::LocalTime(_)
            | Value::LocalDateTime(_)
            | Value::DateTime(_) => 0,
        }
    }
    fn expr_bytes(expr: &Expr) -> usize {
        let base = std::mem::size_of::<Expr>();
        let extra = match &expr.kind {
            ExprKind::Column(col) => col
                .qualifier
                .as_ref()
                .map_or(0, String::capacity)
                .saturating_add(col.name.capacity()),
            ExprKind::Value(value) => sql_value(value),
            ExprKind::Arithmetic { left, right, .. }
            | ExprKind::JsonExtract { left, right, .. }
            | ExprKind::And(left, right)
            | ExprKind::Or(left, right)
            | ExprKind::Compare { left, right, .. } => {
                expr_bytes(left).saturating_add(expr_bytes(right))
            }
            ExprKind::Negate(inner)
            | ExprKind::Cast {
                expression: inner, ..
            }
            | ExprKind::TimestampCast {
                expression: inner, ..
            }
            | ExprKind::Not(inner)
            | ExprKind::IsNull {
                expression: inner, ..
            } => expr_bytes(inner),
            ExprKind::CurrentTimestamp(_) | ExprKind::Default => 0,
            ExprKind::Function {
                name,
                arguments,
                filter,
                ..
            } => name
                .capacity()
                .saturating_add(
                    arguments
                        .capacity()
                        .saturating_mul(std::mem::size_of::<hawdb_sql::SqlFunctionArgument>()),
                )
                .saturating_add(arguments.iter().fold(0usize, |acc, arg| {
                    acc.saturating_add(match arg {
                        hawdb_sql::SqlFunctionArgument::Expression(e) => expr_bytes(e),
                        hawdb_sql::SqlFunctionArgument::Wildcard => 0,
                    })
                }))
                .saturating_add(filter.as_deref().map_or(0, expr_bytes)),
            ExprKind::RowCompare { left, right, .. } => left
                .capacity()
                .saturating_add(right.capacity())
                .saturating_mul(std::mem::size_of::<Expr>())
                .saturating_add(
                    left.iter()
                        .chain(right.iter())
                        .fold(0usize, |acc, item| acc.saturating_add(expr_bytes(item))),
                ),
            ExprKind::InList { left, values, .. } => expr_bytes(left)
                .saturating_add(
                    values
                        .capacity()
                        .saturating_mul(std::mem::size_of::<Expr>()),
                )
                .saturating_add(
                    values
                        .iter()
                        .fold(0usize, |acc, item| acc.saturating_add(expr_bytes(item))),
                ),
            ExprKind::Like { left, pattern, .. } => {
                expr_bytes(left).saturating_add(expr_bytes(pattern))
            }
            ExprKind::Window {
                arguments, window, ..
            } => arguments
                .capacity()
                .saturating_mul(std::mem::size_of::<Expr>())
                .saturating_add(
                    arguments
                        .iter()
                        .fold(0usize, |acc, arg| acc.saturating_add(expr_bytes(arg))),
                )
                .saturating_add(std::mem::size_of::<hawdb_sql::SqlWindowSpec>())
                .saturating_add(
                    window
                        .partition_by
                        .capacity()
                        .saturating_mul(std::mem::size_of::<Expr>()),
                )
                .saturating_add(
                    window
                        .partition_by
                        .iter()
                        .fold(0usize, |acc, expr| acc.saturating_add(expr_bytes(expr))),
                )
                .saturating_add(
                    window
                        .order_by
                        .capacity()
                        .saturating_mul(std::mem::size_of::<hawdb_sql::SqlOrderItem>()),
                )
                .saturating_add(window.order_by.iter().fold(0usize, |acc, item| {
                    acc.saturating_add(expr_bytes(&item.expression))
                })),
        };
        base.saturating_add(extra)
    }
    fn sql_value(value: &SqlValue) -> usize {
        std::mem::size_of::<SqlValue>().saturating_add(match value {
            SqlValue::Literal(val) => core_value(val),
            SqlValue::Parameter(_) => 0,
            SqlValue::Expression(expr) => expr_bytes(expr),
        })
    }
    fn bound_value(value: &BoundValueTemplate) -> usize {
        match value {
            BoundValueTemplate::Constant(val) => rel_value(val),
            BoundValueTemplate::Dynamic(val) => sql_value(val),
        }
    }
    fn col_default(default: &Option<RelationalColumnDefault>) -> usize {
        match default {
            Some(RelationalColumnDefault::Literal(val)) => rel_value(val),
            _ => 0,
        }
    }
    fn returning_bytes(returning: &Option<RelationalReturningProjection>) -> usize {
        returning.as_ref().map_or(0, |ret| {
            ret.table
                .capacity()
                .saturating_add(
                    ret.columns
                        .capacity()
                        .saturating_mul(std::mem::size_of::<String>()),
                )
                .saturating_add(
                    ret.columns
                        .iter()
                        .fold(0usize, |acc, col| acc.saturating_add(col.capacity())),
                )
        })
    }
    fn conflict_bytes(conflict: &Option<ConflictTemplate>) -> usize {
        conflict.as_ref().map_or(0, |c| {
            let cols = c
                .conflict_columns
                .capacity()
                .saturating_mul(std::mem::size_of::<String>())
                .saturating_add(
                    c.conflict_columns
                        .iter()
                        .fold(0usize, |acc, col| acc.saturating_add(col.capacity())),
                );
            let action = match &c.action {
                ConflictActionTemplate::DoNothing => 0,
                ConflictActionTemplate::Update(assignments) => assignments
                    .capacity()
                    .saturating_mul(std::mem::size_of::<UpsertAssignmentTemplate>())
                    .saturating_add(assignments.iter().fold(0usize, |acc, a| {
                        acc.saturating_add(a.column.capacity())
                            .saturating_add(match &a.value {
                                UpsertValueTemplate::ExcludedColumn(col) => col.capacity(),
                                UpsertValueTemplate::Constant(val) => rel_value(val),
                                UpsertValueTemplate::Dynamic(val) => sql_value(val),
                            })
                    })),
            };
            std::mem::size_of::<ConflictTemplate>()
                .saturating_add(cols)
                .saturating_add(action)
        })
    }
    fn bigint_operand(operand: &BigIntOperandTemplate) -> usize {
        match operand {
            BigIntOperandTemplate::Column(name) => name.capacity(),
            BigIntOperandTemplate::Constant(val) => rel_value(val),
            BigIntOperandTemplate::Dynamic(val) => sql_value(val),
        }
    }
    fn numeric(n: &NumericTemplate) -> usize {
        std::mem::size_of::<NumericTemplate>().saturating_add(match n {
            NumericTemplate::Column(s) => s.capacity(),
            NumericTemplate::Binary { left, right, .. } => {
                numeric(left).saturating_add(numeric(right))
            }
            NumericTemplate::Negate(inner)
            | NumericTemplate::Cast {
                expression: inner, ..
            } => numeric(inner),
            NumericTemplate::Constant(val) => rel_value(val),
            NumericTemplate::Dynamic(val) => sql_value(val),
        })
    }
    fn pred(p: &PredicateTemplate) -> usize {
        std::mem::size_of::<PredicateTemplate>().saturating_add(match p {
            PredicateTemplate::CompareConst { column, value, .. } => {
                column.capacity().saturating_add(rel_value(value))
            }
            PredicateTemplate::CompareDynamic { column, expr, .. } => {
                column.capacity().saturating_add(numeric(expr))
            }
            PredicateTemplate::NumericCompare { left, right, .. } => {
                numeric(left).saturating_add(numeric(right))
            }
            PredicateTemplate::IsNull { column, .. } => column.capacity(),
            PredicateTemplate::NumericIsNull { expression, .. } => numeric(expression),
            PredicateTemplate::RowCompare { fields, .. } => fields
                .capacity()
                .saturating_mul(std::mem::size_of::<RowComparisonFieldTemplate>())
                .saturating_add(fields.iter().fold(0usize, |acc, f| {
                    acc.saturating_add(pred(&f.equality))
                        .saturating_add(f.ordering.as_ref().map_or(0, pred))
                })),
            PredicateTemplate::And(l, r) | PredicateTemplate::Or(l, r) => {
                pred(l).saturating_add(pred(r))
            }
            PredicateTemplate::Not(inner) => pred(inner),
        })
    }
    std::mem::size_of::<CompiledMutationTemplate>().saturating_add(match kind {
        MutationTemplateKind::Insert(i) => {
            let cols = i
                .columns
                .capacity()
                .saturating_mul(std::mem::size_of::<(
                    String,
                    RelationalScalarType,
                    Option<RelationalColumnDefault>,
                )>())
                .saturating_add(i.columns.iter().fold(0usize, |acc, (name, _, def)| {
                    acc.saturating_add(name.capacity())
                        .saturating_add(col_default(def))
                }));
            let positions = match &i.positions {
                InsertPositionsTemplate::Positional => 0,
                InsertPositionsTemplate::Named { positions } => positions
                    .capacity()
                    .saturating_mul(std::mem::size_of::<usize>()),
            };
            let rows = i
                .rows
                .capacity()
                .saturating_mul(std::mem::size_of::<Vec<BoundValueTemplate>>())
                .saturating_add(i.rows.iter().fold(0usize, |acc, r| {
                    acc.saturating_add(
                        r.capacity()
                            .saturating_mul(std::mem::size_of::<BoundValueTemplate>()),
                    )
                    .saturating_add(
                        r.iter()
                            .fold(0usize, |r_acc, v| r_acc.saturating_add(bound_value(v))),
                    )
                }));
            i.table
                .capacity()
                .saturating_add(cols)
                .saturating_add(positions)
                .saturating_add(rows)
                .saturating_add(conflict_bytes(&i.on_conflict))
                .saturating_add(returning_bytes(&i.returning))
        }
        MutationTemplateKind::Update(u) => u
            .table
            .capacity()
            .saturating_add(
                u.assignments
                    .capacity()
                    .saturating_mul(std::mem::size_of::<UpdateAssignmentTemplate>()),
            )
            .saturating_add(u.assignments.iter().fold(0usize, |acc, a| {
                acc.saturating_add(a.column.capacity())
                    .saturating_add(match &a.value {
                        UpdateValueTemplate::Numeric(n) => numeric(n),
                        UpdateValueTemplate::Column(c) => c.capacity(),
                        UpdateValueTemplate::Constant(val) => rel_value(val),
                        UpdateValueTemplate::Dynamic(val) => sql_value(val),
                        UpdateValueTemplate::BigIntArithmetic { left, right, .. } => {
                            bigint_operand(left).saturating_add(bigint_operand(right))
                        }
                    })
            }))
            .saturating_add(pred(&u.predicate))
            .saturating_add(returning_bytes(&u.returning)),
        MutationTemplateKind::Delete(d) => d
            .table
            .capacity()
            .saturating_add(pred(&d.predicate))
            .saturating_add(returning_bytes(&d.returning)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile_prepared_relational_statement_with_result;
    use hawdb_sql::RelationalPlanTemplateCache;
    use hawdb_storage::relational::{
        RelationalColumnDefault, RelationalColumnSchema, RelationalScalarType,
        RelationalTableSchema,
    };

    fn base_state() -> RelationalState {
        let state = RelationalState::default();
        let schema = RelationalTableSchema {
            name: "items".into(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "price".into(),
                    scalar_type: RelationalScalarType::DoublePrecision,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "tag".into(),
                    scalar_type: RelationalScalarType::Uuid,
                    nullable: false,
                    default: Some(RelationalColumnDefault::UuidV7),
                },
            ],
            primary_key: vec!["id".into()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
            materialized_view: None,
        };
        state
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(schema)],
                },
                Default::default(),
                Default::default(),
            )
            .unwrap()
    }

    #[test]
    fn mutation_template_caches_invalidates_evaluates_defaults_bypasses_large_and_isolates_branches(
    ) {
        let mut state = base_state();
        let cache = RelationalPlanTemplateCache::new(Some(8));

        // 1. Dynamic UuidV7 default evaluates fresh on every cached hit.
        let insert_sql = "INSERT INTO items (id, price) VALUES ($1, $2 + 1)";
        let p_ins = cache.prepare(insert_sql).unwrap();
        let slot_ins = p_ins.bound_mutation.as_ref().expect("mutation slot");
        let r1 = compile_prepared_relational_statement_cached(
            &p_ins,
            &[Value::Int(1), Value::Int(2)],
            &state,
        )
        .unwrap();
        let r2 = compile_prepared_relational_statement_cached(
            &p_ins,
            &[Value::Int(3), Value::Int(4)],
            &state,
        )
        .unwrap();
        let shape_ii =
            BoundPlanParamShape::from_parameters(&[Value::Int(1), Value::Int(2)]).unwrap();
        assert!(slot_ins.get(state.schema_epoch(), shape_ii).is_some());
        let (
            RelationalWrite::Insert { rows: rows1, .. },
            RelationalWrite::Insert { rows: rows2, .. },
        ) = (&r1.transaction.writes[0], &r2.transaction.writes[0])
        else {
            panic!("expected Insert");
        };
        assert_ne!(rows1[0].values()[2], rows2[0].values()[2]);

        // 2. Param shape switching (Int vs Float vs Null) matches uncached compilation.
        let update_sql = "UPDATE items SET price = $1 WHERE id = $2";
        let p_upd = cache.prepare(update_sql).unwrap();
        for params in [
            vec![Value::Float(1.5), Value::Int(1)],
            vec![Value::Int(7), Value::Int(1)],
            vec![Value::Null, Value::Int(1)],
        ] {
            let actual =
                compile_prepared_relational_statement_cached(&p_upd, &params, &state).unwrap();
            let expected =
                compile_prepared_relational_statement_with_result(&p_upd.template, &params, &state)
                    .unwrap();
            assert_eq!(actual.transaction, expected.transaction);
        }

        // 3. Schema epoch invalidation drops stale templates after ALTER TABLE ADD COLUMN.
        let old_epoch = state.schema_epoch();
        state = state
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::AddColumn {
                        table: "items".into(),
                        column: RelationalColumnSchema {
                            name: "extra".into(),
                            scalar_type: RelationalScalarType::BigInt,
                            nullable: true,
                            default: None,
                        },
                    }],
                },
                Default::default(),
                Default::default(),
            )
            .unwrap();
        assert_ne!(state.schema_epoch(), old_epoch);
        let r3 = compile_prepared_relational_statement_cached(
            &p_ins,
            &[Value::Int(5), Value::Int(6)],
            &state,
        )
        .unwrap();
        let RelationalWrite::Insert { rows: rows3, .. } = &r3.transaction.writes[0] else {
            panic!("expected Insert");
        };
        assert_eq!(rows3[0].values().len(), 4);
        assert!(slot_ins.get(old_epoch, shape_ii).is_none());

        // 4. INSERT with > 16 rows bypasses template retention.
        let values_list = (0..17)
            .map(|i| format!("({i}, {i}.0)"))
            .collect::<Vec<_>>()
            .join(", ");
        let big_sql = format!("INSERT INTO items (id, price) VALUES {values_list}");
        let p_big = cache.prepare(&big_sql).unwrap();
        let _ = compile_prepared_relational_statement_cached(&p_big, &[], &state).unwrap();
        let empty_shape = BoundPlanParamShape::from_parameters(&[]).unwrap();
        assert!(p_big
            .bound_mutation
            .as_ref()
            .unwrap()
            .get(state.schema_epoch(), empty_shape)
            .is_none());

        // 5. Two independent template caches (branches) never share bound mutation slots.
        let other_cache = RelationalPlanTemplateCache::new(Some(8));
        let p_other = other_cache.prepare(update_sql).unwrap();
        assert!(!Arc::ptr_eq(
            p_upd.bound_mutation.as_ref().unwrap(),
            p_other.bound_mutation.as_ref().unwrap()
        ));
    }

    #[test]
    fn mutation_template_comparison_normalization_matches_uncached_for_param_expressions() {
        let state = base_state();
        let cache = RelationalPlanTemplateCache::new(Some(16));

        // Same-domain column-free expressions must normalize to RelationalPredicate::Compare
        // (with flipped operator when the column starts on the right) on both miss and cache hit.
        let cases: &[(&str, Value, RelationalComparisonOp, i64)] = &[
            (
                "UPDATE items SET price = 2.0 WHERE id = $1 + 1",
                Value::Int(9),
                RelationalComparisonOp::Eq,
                10,
            ),
            (
                "UPDATE items SET price = 2.0 WHERE ($1 + 1) = id",
                Value::Int(9),
                RelationalComparisonOp::Eq,
                10,
            ),
            (
                "DELETE FROM items WHERE ($1 + 1) < id",
                Value::Int(9),
                RelationalComparisonOp::Gt,
                10,
            ),
            (
                "DELETE FROM items WHERE id = -$1",
                Value::Int(7),
                RelationalComparisonOp::Eq,
                -7,
            ),
            (
                "DELETE FROM items WHERE id = CAST($1 AS BIGINT)",
                Value::Int(42),
                RelationalComparisonOp::Eq,
                42,
            ),
        ];
        for (sql, param, expected_op, expected_id) in cases {
            let prepared = cache.prepare(sql).unwrap();
            let params = [param.clone()];
            let expected = compile_prepared_relational_statement_with_result(
                &prepared.template,
                &params,
                &state,
            )
            .unwrap();
            let miss =
                compile_prepared_relational_statement_cached(&prepared, &params, &state).unwrap();
            let hit =
                compile_prepared_relational_statement_cached(&prepared, &params, &state).unwrap();
            assert_eq!(
                miss.transaction, expected.transaction,
                "miss mismatch for {sql}"
            );
            assert_eq!(
                hit.transaction, expected.transaction,
                "hit mismatch for {sql}"
            );
            let predicate = match &hit.transaction.writes[0] {
                RelationalWrite::UpdateWhere { predicate, .. }
                | RelationalWrite::DeleteWhere { predicate, .. } => predicate,
                other => panic!("unexpected write for {sql}: {other:?}"),
            };
            assert!(
                matches!(
                    predicate,
                    RelationalPredicate::Compare {
                        column,
                        op,
                        value: RelationalValue::BigInt(v),
                    } if column == "id" && *op == *expected_op && *v == *expected_id
                ),
                "expected Compare for {sql}, got {predicate:?}"
            );
        }

        // Cross-domain expressions (BIGINT column vs DECIMAL or DOUBLE PRECISION result)
        // must stay NumericCompare with raw uncoerced value, matching uncached compilation.
        let cross_dec_sql = "DELETE FROM items WHERE id = $1 + 0.5";
        let prepared = cache.prepare(cross_dec_sql).unwrap();
        let params = [Value::Int(1)];
        let expected =
            compile_prepared_relational_statement_with_result(&prepared.template, &params, &state)
                .unwrap();
        let miss =
            compile_prepared_relational_statement_cached(&prepared, &params, &state).unwrap();
        let hit = compile_prepared_relational_statement_cached(&prepared, &params, &state).unwrap();
        assert_eq!(miss.transaction, expected.transaction);
        assert_eq!(hit.transaction, expected.transaction);
        let RelationalWrite::DeleteWhere { predicate, .. } = &hit.transaction.writes[0] else {
            panic!("expected DeleteWhere");
        };
        assert!(
            matches!(
                predicate,
                RelationalPredicate::NumericCompare {
                    left: RelationalNumericExpression::Column(col),
                    op: RelationalComparisonOp::Eq,
                    right: RelationalNumericExpression::Value(RelationalValue::Decimal(_)),
                } if col == "id"
            ),
            "expected NumericCompare(Decimal) for {cross_dec_sql}, got {predicate:?}"
        );

        let cross_f64_sql = "DELETE FROM items WHERE id = $1 + CAST(0.5 AS DOUBLE PRECISION)";
        let prepared_f64 = cache.prepare(cross_f64_sql).unwrap();
        let expected_f64 = compile_prepared_relational_statement_with_result(
            &prepared_f64.template,
            &params,
            &state,
        )
        .unwrap();
        let hit_f64 =
            compile_prepared_relational_statement_cached(&prepared_f64, &params, &state).unwrap();
        assert_eq!(hit_f64.transaction, expected_f64.transaction);
        let RelationalWrite::DeleteWhere { predicate, .. } = &hit_f64.transaction.writes[0] else {
            panic!("expected DeleteWhere");
        };
        assert!(
            matches!(
                predicate,
                RelationalPredicate::NumericCompare {
                    left: RelationalNumericExpression::Column(col),
                    op: RelationalComparisonOp::Eq,
                    right: RelationalNumericExpression::Value(RelationalValue::DoublePrecision(v)),
                } if col == "id" && (*v - 1.5).abs() == 0.0
            ),
            "expected NumericCompare(DoublePrecision) for {cross_f64_sql}, got {predicate:?}"
        );
    }

    #[test]
    fn mutation_template_large_literal_bypasses_cache_across_insert_update_and_delete() {
        let state = base_state()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::AddColumn {
                        table: "items".into(),
                        column: RelationalColumnSchema {
                            name: "body".into(),
                            scalar_type: RelationalScalarType::Text,
                            nullable: true,
                            default: None,
                        },
                    }],
                },
                Default::default(),
                Default::default(),
            )
            .unwrap();
        let cache = RelationalPlanTemplateCache::new(Some(16));
        let large = "x".repeat(MAX_CACHED_TEMPLATE_BYTES + 1024);
        let shape = BoundPlanParamShape::from_parameters(&[Value::Int(1)]).unwrap();

        let fixed_uuid = "00000000-0000-7000-8000-000000000001";
        let large_sqls = [
            format!("INSERT INTO items (id, tag, body) VALUES ($1, '{fixed_uuid}', '{large}')"),
            format!(
                "INSERT INTO items (id, tag, body) VALUES ($1, '{fixed_uuid}', 'ok') ON CONFLICT (id) DO UPDATE SET body = '{large}'"
            ),
            format!("UPDATE items SET body = '{large}' WHERE id = $1"),
            format!("DELETE FROM items WHERE id = $1 AND body = '{large}'"),
        ];
        for sql in &large_sqls {
            let prepared = cache.prepare(sql).unwrap();
            let params = [Value::Int(1)];
            let actual =
                compile_prepared_relational_statement_cached(&prepared, &params, &state).unwrap();
            let expected = compile_prepared_relational_statement_with_result(
                &prepared.template,
                &params,
                &state,
            )
            .unwrap();
            assert_eq!(actual.transaction, expected.transaction);
            assert!(
                prepared
                    .bound_mutation
                    .as_ref()
                    .unwrap()
                    .get(state.schema_epoch(), shape)
                    .is_none(),
                "expected >16 KiB literal template to bypass cache"
            );
        }

        // Control: small literal in the same shape is retained.
        let small_sql = "INSERT INTO items (id, body) VALUES ($1, 'small')";
        let small_prepared = cache.prepare(small_sql).unwrap();
        let _ =
            compile_prepared_relational_statement_cached(&small_prepared, &[Value::Int(1)], &state)
                .unwrap();
        assert!(small_prepared
            .bound_mutation
            .as_ref()
            .unwrap()
            .get(state.schema_epoch(), shape)
            .is_some());
    }

    #[test]
    fn bound_mutation_template_matches_cached_and_uncached_paths() {
        let state = base_state();
        let cache = RelationalPlanTemplateCache::new(Some(8));

        // 1. Single-row INSERT keeps UuidV7 default dynamic per execution.
        let p_ins = cache
            .prepare("INSERT INTO items (id, price) VALUES ($1, $2 + 1)")
            .unwrap();
        let b1 = compile_prepared_relational_statement_bound(
            &p_ins,
            &[Value::Int(1), Value::Float(2.5)],
            &state,
        )
        .unwrap()
        .expect("single-row insert should use bound path");
        let b2 = compile_prepared_relational_statement_bound(
            &p_ins,
            &[Value::Int(2), Value::Float(3.5)],
            &state,
        )
        .unwrap()
        .expect("cached hit should use bound path");
        let w1 = b1.write.to_relational_write();
        let w2 = b2.write.to_relational_write();
        let (RelationalWrite::Insert { rows: r1, .. }, RelationalWrite::Insert { rows: r2, .. }) =
            (w1, w2)
        else {
            panic!("expected inserts");
        };
        assert_ne!(r1[0].values()[2], r2[0].values()[2], "UuidV7 must be fresh");

        // 2. UPDATE with numeric expression + flipped dynamic predicate matches uncached.
        let p_upd = cache
            .prepare("UPDATE items SET price = price + $1 WHERE ($2 + 1) = id")
            .unwrap();
        let params = [Value::Float(1.5), Value::Int(10)];
        let bound = compile_prepared_relational_statement_bound(&p_upd, &params, &state)
            .unwrap()
            .expect("flipped numeric predicate should stay on bound path");
        let expected =
            compile_prepared_relational_statement_with_result(&p_upd.template, &params, &state)
                .unwrap();
        assert_eq!(
            bound.write.to_relational_write(),
            expected.transaction.writes[0]
        );

        // 3. DELETE matches uncached.
        let p_del = cache.prepare("DELETE FROM items WHERE id = $1").unwrap();
        let del_params = [Value::Int(7)];
        let del_bound = compile_prepared_relational_statement_bound(&p_del, &del_params, &state)
            .unwrap()
            .expect("delete should use bound path");
        let del_expected =
            compile_prepared_relational_statement_with_result(&p_del.template, &del_params, &state)
                .unwrap();
        assert_eq!(
            del_bound.write.to_relational_write(),
            del_expected.transaction.writes[0]
        );

        // 4. Cross-domain Decimal/DoublePrecision comparison falls back cleanly (`Ok(None)`).
        let p_cross = cache
            .prepare("UPDATE items SET price = 1.0 WHERE id = $1")
            .unwrap();
        let cross_params = [Value::Decimal(hawdb_core::Decimal::new(105, 1).unwrap())];
        let fallback =
            compile_prepared_relational_statement_bound(&p_cross, &cross_params, &state).unwrap();
        assert!(
            fallback.is_none(),
            "cross-domain comparison must fall back to cached RelationalWrite"
        );
        let via_cached =
            compile_prepared_relational_statement_cached(&p_cross, &cross_params, &state).unwrap();
        let via_uncached = compile_prepared_relational_statement_with_result(
            &p_cross.template,
            &cross_params,
            &state,
        )
        .unwrap();
        assert_eq!(via_cached.transaction, via_uncached.transaction);

        // 5. Multi-row INSERT falls back cleanly (`Ok(None)`).
        let p_multi = cache
            .prepare("INSERT INTO items (id, price) VALUES ($1, 1.0), ($2, 2.0)")
            .unwrap();
        assert!(compile_prepared_relational_statement_bound(
            &p_multi,
            &[Value::Int(1), Value::Int(2)],
            &state
        )
        .unwrap()
        .is_none());
    }
}
