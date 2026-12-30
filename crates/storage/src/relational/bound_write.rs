// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Template-backed, allocation-free bound single-table DML operations (#2163).
//!
//! Prepared single-table `INSERT` (single-row), `UPDATE ... WHERE`, and
//! `DELETE ... WHERE` statements share an immutable `Arc<BoundWritePlan>` with
//! `Arc<str>` table/column names and pre-built predicate/expression trees,
//! carrying only per-execution dynamic parameter values inline (up to 3 values
//! with zero heap allocation). Existing `RelationalWrite` variants and wire
//! encoding formats remain completely unchanged.

use super::{
    RelationalBigIntArithmeticOperator, RelationalBigIntOperand, RelationalComparisonOp,
    RelationalError, RelationalInsertMode, RelationalNumericExpression, RelationalPredicate,
    RelationalRow, RelationalTableSchema, RelationalUpdateAssignment, RelationalUpdateValue,
    RelationalValue, RelationalWrite, MAX_NUMERIC_EXPRESSION_DEPTH, MAX_NUMERIC_EXPRESSION_NODES,
};
use hawdb_core::numeric::{NumericBinaryOp, NumericType};
use std::sync::Arc;

pub const INLINE_BOUND_PARAMS: usize = 3;

/// Dynamic parameter values bound for one execution of a [`BoundWritePlan`].
/// Up to [`INLINE_BOUND_PARAMS`] values stay on the stack with zero allocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundParams {
    Inline {
        values: [RelationalValue; INLINE_BOUND_PARAMS],
        len: u8,
    },
    Heap(Vec<RelationalValue>),
}

impl Default for BoundParams {
    fn default() -> Self {
        Self::empty()
    }
}

impl BoundParams {
    pub const fn empty() -> Self {
        Self::Inline {
            values: [const { RelationalValue::Null }; INLINE_BOUND_PARAMS],
            len: 0,
        }
    }

    pub fn from_vec(mut values: Vec<RelationalValue>) -> Self {
        if values.len() <= INLINE_BOUND_PARAMS {
            let mut inline = [const { RelationalValue::Null }; INLINE_BOUND_PARAMS];
            let len = values.len();
            for (dst, src) in inline[..len].iter_mut().zip(values.drain(..)) {
                *dst = src;
            }
            Self::Inline {
                values: inline,
                len: len as u8,
            }
        } else {
            Self::Heap(values)
        }
    }

    pub fn as_slice(&self) -> &[RelationalValue] {
        match self {
            Self::Inline { values, len } => &values[..*len as usize],
            Self::Heap(values) => values.as_slice(),
        }
    }

    #[inline]
    pub fn get(&self, slot: u16) -> &RelationalValue {
        &self.as_slice()[slot as usize]
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundNumericExpr {
    Value(RelationalValue),
    Param(u16),
    Column(Arc<str>),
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

impl BoundNumericExpr {
    pub fn node_count(&self) -> Result<usize, RelationalError> {
        fn visit(
            expression: &BoundNumericExpr,
            depth: usize,
            nodes: &mut usize,
        ) -> Result<(), RelationalError> {
            if depth > MAX_NUMERIC_EXPRESSION_DEPTH || *nodes == MAX_NUMERIC_EXPRESSION_NODES {
                return Err(RelationalError::Admission(
                    "numeric expression exceeds 64 levels or 4096 nodes".into(),
                ));
            }
            *nodes += 1;
            match expression {
                BoundNumericExpr::Binary { left, right, .. } => {
                    visit(left, depth + 1, nodes)?;
                    visit(right, depth + 1, nodes)?;
                }
                BoundNumericExpr::Negate(inner)
                | BoundNumericExpr::Cast {
                    expression: inner, ..
                } => visit(inner, depth + 1, nodes)?,
                BoundNumericExpr::Value(_)
                | BoundNumericExpr::Param(_)
                | BoundNumericExpr::Column(_) => {}
            }
            Ok(())
        }
        let mut nodes = 0;
        visit(self, 0, &mut nodes)?;
        Ok(nodes)
    }

    pub fn to_relational_expr(&self, params: &[RelationalValue]) -> RelationalNumericExpression {
        match self {
            Self::Value(value) => RelationalNumericExpression::Value(value.clone()),
            Self::Param(slot) => RelationalNumericExpression::Value(params[*slot as usize].clone()),
            Self::Column(name) => RelationalNumericExpression::Column(name.to_string()),
            Self::Binary { left, op, right } => RelationalNumericExpression::Binary {
                left: Box::new(left.to_relational_expr(params)),
                op: *op,
                right: Box::new(right.to_relational_expr(params)),
            },
            Self::Negate(inner) => {
                RelationalNumericExpression::Negate(Box::new(inner.to_relational_expr(params)))
            }
            Self::Cast { expression, target } => RelationalNumericExpression::Cast {
                expression: Box::new(expression.to_relational_expr(params)),
                target: *target,
            },
        }
    }

    pub fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(match self {
            Self::Value(value) => value.estimated_payload_bytes(),
            Self::Param(_) => 0,
            Self::Column(name) => name.len(),
            Self::Binary { left, right, .. } => left
                .estimated_bytes()
                .saturating_add(right.estimated_bytes()),
            Self::Negate(inner)
            | Self::Cast {
                expression: inner, ..
            } => inner.estimated_bytes(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundBigIntOperand {
    Column(Arc<str>),
    Value(RelationalValue),
    Param(u16),
}

impl BoundBigIntOperand {
    pub fn to_relational_operand(&self, params: &[RelationalValue]) -> RelationalBigIntOperand {
        match self {
            Self::Column(name) => RelationalBigIntOperand::Column(name.to_string()),
            Self::Value(value) => RelationalBigIntOperand::Value(value.clone()),
            Self::Param(slot) => RelationalBigIntOperand::Value(params[*slot as usize].clone()),
        }
    }

    pub fn estimated_bytes(&self) -> usize {
        match self {
            Self::Column(name) => name.len(),
            Self::Value(value) => value.estimated_payload_bytes(),
            Self::Param(_) => 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundUpdateValue {
    Numeric(BoundNumericExpr),
    Column(Arc<str>),
    Value(RelationalValue),
    Param(u16),
    BigIntArithmetic {
        left: BoundBigIntOperand,
        operator: RelationalBigIntArithmeticOperator,
        right: BoundBigIntOperand,
    },
}

impl BoundUpdateValue {
    pub fn estimated_bytes(&self) -> usize {
        match self {
            Self::Numeric(expr) => expr.estimated_bytes(),
            Self::Column(name) => name.len(),
            Self::Value(value) => value.estimated_payload_bytes(),
            Self::Param(_) => 0,
            Self::BigIntArithmetic { left, right, .. } => left
                .estimated_bytes()
                .saturating_add(right.estimated_bytes()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundUpdateAssignment {
    pub column: Arc<str>,
    pub value: BoundUpdateValue,
}

impl BoundUpdateAssignment {
    pub fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.column.len())
            .saturating_add(self.value.estimated_bytes())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundPredicate {
    CompareConst {
        column: Arc<str>,
        op: RelationalComparisonOp,
        value: RelationalValue,
    },
    CompareParam {
        column: Arc<str>,
        op: RelationalComparisonOp,
        slot: u16,
    },
    IsNull {
        column: Arc<str>,
        negated: bool,
    },
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
}

impl BoundPredicate {
    pub fn to_relational_predicate(&self, params: &[RelationalValue]) -> RelationalPredicate {
        match self {
            Self::CompareConst { column, op, value } => RelationalPredicate::Compare {
                column: column.to_string(),
                op: *op,
                value: value.clone(),
            },
            Self::CompareParam { column, op, slot } => RelationalPredicate::Compare {
                column: column.to_string(),
                op: *op,
                value: params[*slot as usize].clone(),
            },
            Self::IsNull { column, negated } => RelationalPredicate::IsNull {
                column: column.to_string(),
                negated: *negated,
            },
            Self::And(left, right) => RelationalPredicate::And(
                Box::new(left.to_relational_predicate(params)),
                Box::new(right.to_relational_predicate(params)),
            ),
            Self::Or(left, right) => RelationalPredicate::Or(
                Box::new(left.to_relational_predicate(params)),
                Box::new(right.to_relational_predicate(params)),
            ),
            Self::Not(inner) => {
                RelationalPredicate::Not(Box::new(inner.to_relational_predicate(params)))
            }
        }
    }

    pub fn references_column(&self, target: &str) -> bool {
        match self {
            Self::CompareConst { column, .. }
            | Self::CompareParam { column, .. }
            | Self::IsNull { column, .. } => column.as_ref() == target,
            Self::And(left, right) | Self::Or(left, right) => {
                left.references_column(target) || right.references_column(target)
            }
            Self::Not(inner) => inner.references_column(target),
        }
    }

    pub fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(match self {
            Self::CompareConst { column, value, .. } => {
                column.len().saturating_add(value.estimated_payload_bytes())
            }
            Self::CompareParam { column, .. } | Self::IsNull { column, .. } => column.len(),
            Self::And(left, right) | Self::Or(left, right) => left
                .estimated_bytes()
                .saturating_add(right.estimated_bytes()),
            Self::Not(inner) => inner.estimated_bytes(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundWritePlan {
    Insert {
        table: Arc<str>,
        mode: RelationalInsertMode,
    },
    DeleteWhere {
        table: Arc<str>,
        predicate: Arc<BoundPredicate>,
    },
    UpdateWhere {
        table: Arc<str>,
        assignments: Arc<[BoundUpdateAssignment]>,
        predicate: Arc<BoundPredicate>,
    },
}

impl BoundWritePlan {
    pub fn table(&self) -> &str {
        match self {
            Self::Insert { table, .. }
            | Self::DeleteWhere { table, .. }
            | Self::UpdateWhere { table, .. } => table.as_ref(),
        }
    }

    pub fn table_arc(&self) -> &Arc<str> {
        match self {
            Self::Insert { table, .. }
            | Self::DeleteWhere { table, .. }
            | Self::UpdateWhere { table, .. } => table,
        }
    }

    pub fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(match self {
            Self::Insert { table, .. } => table.len(),
            Self::DeleteWhere { table, predicate } => {
                table.len().saturating_add(predicate.estimated_bytes())
            }
            Self::UpdateWhere {
                table,
                assignments,
                predicate,
            } => table
                .len()
                .saturating_add(assignments.iter().fold(0usize, |acc, item| {
                    acc.saturating_add(item.estimated_bytes())
                }))
                .saturating_add(predicate.estimated_bytes()),
        })
    }
}

/// One execution of a cached [`BoundWritePlan`], avoiding per-execution
/// `String`, `Box`, and `Vec` allocations across both statement staging and
/// commit replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundRelationalWrite {
    pub plan: Arc<BoundWritePlan>,
    pub params: BoundParams,
    pub insert_row: Option<RelationalRow>,
}

impl BoundRelationalWrite {
    pub fn table(&self) -> &str {
        self.plan.table()
    }

    pub fn table_arc(&self) -> &Arc<str> {
        self.plan.table_arc()
    }

    pub fn estimated_mutation_rows(&self) -> usize {
        match self.plan.as_ref() {
            BoundWritePlan::Insert { .. } => usize::from(self.insert_row.is_some()),
            BoundWritePlan::DeleteWhere { .. } | BoundWritePlan::UpdateWhere { .. } => 0,
        }
    }

    pub fn estimated_payload_bytes(&self) -> usize {
        match self.plan.as_ref() {
            BoundWritePlan::Insert { .. } => self
                .insert_row
                .as_ref()
                .map_or(0, |row| row.estimated_payload_bytes()),
            BoundWritePlan::DeleteWhere { .. } | BoundWritePlan::UpdateWhere { .. } => 0,
        }
    }

    pub fn to_relational_write(&self) -> RelationalWrite {
        let params = self.params.as_slice();
        match self.plan.as_ref() {
            BoundWritePlan::Insert { table, mode } => RelationalWrite::Insert {
                table: table.to_string(),
                rows: self.insert_row.iter().cloned().collect(),
                mode: *mode,
            },
            BoundWritePlan::DeleteWhere { table, predicate } => RelationalWrite::DeleteWhere {
                table: table.to_string(),
                predicate: predicate.to_relational_predicate(params),
            },
            BoundWritePlan::UpdateWhere {
                table,
                assignments,
                predicate,
            } => RelationalWrite::UpdateWhere {
                table: table.to_string(),
                assignments: assignments
                    .iter()
                    .map(|assignment| RelationalUpdateAssignment {
                        column: assignment.column.to_string(),
                        value: match &assignment.value {
                            BoundUpdateValue::Numeric(expr) => {
                                RelationalUpdateValue::Numeric(expr.to_relational_expr(params))
                            }
                            BoundUpdateValue::Column(name) => {
                                RelationalUpdateValue::Column(name.to_string())
                            }
                            BoundUpdateValue::Value(value) => {
                                RelationalUpdateValue::Value(value.clone())
                            }
                            BoundUpdateValue::Param(slot) => {
                                RelationalUpdateValue::Value(params[*slot as usize].clone())
                            }
                            BoundUpdateValue::BigIntArithmetic {
                                left,
                                operator,
                                right,
                            } => RelationalUpdateValue::BigIntArithmetic {
                                left: left.to_relational_operand(params),
                                operator: *operator,
                                right: right.to_relational_operand(params),
                            },
                        },
                    })
                    .collect(),
                predicate: predicate.to_relational_predicate(params),
            },
        }
    }
}

/// Ordered transaction entry preserving interleaving between uncached/DDL
/// [`RelationalWrite`] values and template-backed [`BoundRelationalWrite`]
/// operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingRelationalWrite {
    Write(RelationalWrite),
    Bound(BoundRelationalWrite),
}

impl PendingRelationalWrite {
    pub fn into_relational_write(self) -> RelationalWrite {
        match self {
            Self::Write(write) => write,
            Self::Bound(bound) => bound.to_relational_write(),
        }
    }
}

pub(super) fn bound_mutation_equality<'a>(
    predicate: &'a BoundPredicate,
    params: &'a BoundParams,
    column: &str,
) -> Option<&'a RelationalValue> {
    match predicate {
        BoundPredicate::CompareConst {
            column: name,
            op: RelationalComparisonOp::Eq,
            value,
        } if name.as_ref() == column && !matches!(value, RelationalValue::Null) => Some(value),
        BoundPredicate::CompareParam {
            column: name,
            op: RelationalComparisonOp::Eq,
            slot,
        } if name.as_ref() == column => {
            let value = params.get(*slot);
            (!matches!(value, RelationalValue::Null)).then_some(value)
        }
        BoundPredicate::And(left, right) => bound_mutation_equality(left, params, column)
            .or_else(|| bound_mutation_equality(right, params, column)),
        _ => None,
    }
}

pub(super) fn validate_bound_predicate(
    schema: &RelationalTableSchema,
    predicate: &BoundPredicate,
    params: &BoundParams,
) -> Result<(), RelationalError> {
    match predicate {
        BoundPredicate::And(left, right) | BoundPredicate::Or(left, right) => {
            validate_bound_predicate(schema, left, params)?;
            validate_bound_predicate(schema, right, params)
        }
        BoundPredicate::Not(inner) => validate_bound_predicate(schema, inner, params),
        BoundPredicate::CompareConst { column, value, .. } => {
            let position = schema.column_position(column.as_ref()).ok_or_else(|| {
                RelationalError::Schema(format!("predicate references unknown column {column}"))
            })?;
            if !matches!(value, RelationalValue::Null)
                && !schema.columns[position]
                    .scalar_type
                    .same_value_domain(value.scalar_type())
            {
                return Err(RelationalError::Schema(format!(
                    "predicate on column {column} has an incompatible value type"
                )));
            }
            Ok(())
        }
        BoundPredicate::CompareParam { column, slot, .. } => {
            let value = params.get(*slot);
            let position = schema.column_position(column.as_ref()).ok_or_else(|| {
                RelationalError::Schema(format!("predicate references unknown column {column}"))
            })?;
            if !matches!(value, RelationalValue::Null)
                && !schema.columns[position]
                    .scalar_type
                    .same_value_domain(value.scalar_type())
            {
                return Err(RelationalError::Schema(format!(
                    "predicate on column {column} has an incompatible value type"
                )));
            }
            Ok(())
        }
        BoundPredicate::IsNull { column, .. } => {
            if schema.column_position(column.as_ref()).is_none() {
                return Err(RelationalError::Schema(format!(
                    "predicate references unknown column {column}"
                )));
            }
            Ok(())
        }
    }
}

pub(super) fn bound_predicate_truth(
    schema: &RelationalTableSchema,
    row: &RelationalRow,
    predicate: &BoundPredicate,
    params: &BoundParams,
) -> Result<Option<bool>, RelationalError> {
    match predicate {
        BoundPredicate::And(left, right) => {
            match bound_predicate_truth(schema, row, left, params)? {
                Some(false) => Ok(Some(false)),
                Some(true) => bound_predicate_truth(schema, row, right, params),
                None => match bound_predicate_truth(schema, row, right, params)? {
                    Some(false) => Ok(Some(false)),
                    _ => Ok(None),
                },
            }
        }
        BoundPredicate::Or(left, right) => {
            match bound_predicate_truth(schema, row, left, params)? {
                Some(true) => Ok(Some(true)),
                Some(false) => bound_predicate_truth(schema, row, right, params),
                None => match bound_predicate_truth(schema, row, right, params)? {
                    Some(true) => Ok(Some(true)),
                    _ => Ok(None),
                },
            }
        }
        BoundPredicate::Not(inner) => {
            Ok(bound_predicate_truth(schema, row, inner, params)?.map(|v| !v))
        }
        BoundPredicate::IsNull { column, negated } => {
            let position = schema
                .column_position(column.as_ref())
                .expect("validated predicate column");
            Ok(Some(
                matches!(row.values()[position], RelationalValue::Null) != *negated,
            ))
        }
        BoundPredicate::CompareConst { column, op, value } => {
            super::compare_predicate_truth(schema, row, column.as_ref(), *op, value)
        }
        BoundPredicate::CompareParam { column, op, slot } => {
            super::compare_predicate_truth(schema, row, column.as_ref(), *op, params.get(*slot))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relational::{
        encode_relational_wal_batch_with_owned_captures, encode_relational_wal_batch_with_pending,
        RelationalPrimaryKeyChangeCapture, RelationalTransaction,
    };

    #[test]
    fn bound_write_wal_encoding_matches_relational_write_byte_for_byte() {
        let insert = BoundRelationalWrite {
            plan: Arc::new(BoundWritePlan::Insert {
                table: Arc::from("order_line"),
                mode: RelationalInsertMode::Error,
            }),
            params: BoundParams::empty(),
            insert_row: Some(RelationalRow::new(vec![
                RelationalValue::BigInt(1),
                RelationalValue::BigInt(100),
                RelationalValue::Text("item".into()),
            ])),
        };
        let update = BoundRelationalWrite {
            plan: Arc::new(BoundWritePlan::UpdateWhere {
                table: Arc::from("stock"),
                assignments: Arc::from([
                    BoundUpdateAssignment {
                        column: Arc::from("s_quantity"),
                        value: BoundUpdateValue::Numeric(BoundNumericExpr::Binary {
                            left: Box::new(BoundNumericExpr::Column(Arc::from("s_quantity"))),
                            op: NumericBinaryOp::Subtract,
                            right: Box::new(BoundNumericExpr::Param(0)),
                        }),
                    },
                    BoundUpdateAssignment {
                        column: Arc::from("s_ytd"),
                        value: BoundUpdateValue::BigIntArithmetic {
                            left: BoundBigIntOperand::Column(Arc::from("s_ytd")),
                            operator: RelationalBigIntArithmeticOperator::Add,
                            right: BoundBigIntOperand::Value(RelationalValue::BigInt(1)),
                        },
                    },
                    BoundUpdateAssignment {
                        column: Arc::from("s_note"),
                        value: BoundUpdateValue::Param(1),
                    },
                    BoundUpdateAssignment {
                        column: Arc::from("s_copy"),
                        value: BoundUpdateValue::Column(Arc::from("s_note")),
                    },
                ]),
                predicate: Arc::new(BoundPredicate::And(
                    Box::new(BoundPredicate::CompareConst {
                        column: Arc::from("s_w_id"),
                        op: RelationalComparisonOp::Eq,
                        value: RelationalValue::BigInt(1),
                    }),
                    Box::new(BoundPredicate::Or(
                        Box::new(BoundPredicate::CompareParam {
                            column: Arc::from("s_i_id"),
                            op: RelationalComparisonOp::Eq,
                            slot: 2,
                        }),
                        Box::new(BoundPredicate::Not(Box::new(BoundPredicate::IsNull {
                            column: Arc::from("s_note"),
                            negated: true,
                        }))),
                    )),
                )),
            }),
            params: BoundParams::from_vec(vec![
                RelationalValue::BigInt(3),
                RelationalValue::Text("ok".into()),
                RelationalValue::BigInt(42),
            ]),
            insert_row: None,
        };
        let delete = BoundRelationalWrite {
            plan: Arc::new(BoundWritePlan::DeleteWhere {
                table: Arc::from("items"),
                predicate: Arc::new(BoundPredicate::CompareParam {
                    column: Arc::from("id"),
                    op: RelationalComparisonOp::Lte,
                    slot: 0,
                }),
            }),
            params: BoundParams::from_vec(vec![RelationalValue::BigInt(7)]),
            insert_row: None,
        };
        let pending = vec![
            PendingRelationalWrite::Bound(insert.clone()),
            PendingRelationalWrite::Bound(update.clone()),
            PendingRelationalWrite::Bound(delete.clone()),
        ];
        let materialized = RelationalTransaction {
            writes: vec![
                insert.to_relational_write(),
                update.to_relational_write(),
                delete.to_relational_write(),
            ],
        };
        let encoded_pending = encode_relational_wal_batch_with_pending(
            9,
            &pending,
            None,
            RelationalPrimaryKeyChangeCapture::Captured {
                tables: Vec::new(),
                encoded_bytes: 0,
            },
        )
        .unwrap();
        let encoded_write = encode_relational_wal_batch_with_owned_captures(
            9,
            &materialized,
            None,
            RelationalPrimaryKeyChangeCapture::Captured {
                tables: Vec::new(),
                encoded_bytes: 0,
            },
        )
        .unwrap();
        assert_eq!(encoded_pending.record, encoded_write.record);

        // Verify heap parameter spill (5+ params) preserves exact values and encoding.
        let heap = BoundParams::from_vec((0..6i64).map(RelationalValue::BigInt).collect());
        assert!(matches!(heap, BoundParams::Heap(_)));
        assert_eq!(heap.get(5), &RelationalValue::BigInt(5));
    }

    #[test]
    fn in_place_bound_staging_keeps_snapshot_isolation_and_single_statement_atomicity() {
        use super::super::{
            RelationalColumnSchema, RelationalError, RelationalIndexSchema, RelationalKey,
            RelationalMutationLimits, RelationalOverflowConfig, RelationalScalarType,
            RelationalState, RelationalTableSchema,
        };
        use std::num::NonZeroUsize;

        let schema = RelationalTableSchema {
            name: "accounts".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "email".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "balance".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: vec![],
            foreign_keys: vec![],
            indexes: vec![RelationalIndexSchema {
                name: "idx_accounts_email".to_string(),
                columns: vec!["email".to_string()],
                included_columns: vec![],
                unique: true,
                predicate: None,
            }],
            materialized_view: None,
        };
        let limits = RelationalMutationLimits::default();
        let overflow = RelationalOverflowConfig::default();
        let base = RelationalState::default()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(schema),
                        RelationalWrite::Insert {
                            table: "accounts".to_string(),
                            mode: RelationalInsertMode::Error,
                            rows: vec![RelationalRow::new(vec![
                                RelationalValue::BigInt(1),
                                RelationalValue::Text("a@example.com".into()),
                                RelationalValue::BigInt(100),
                            ])],
                        },
                    ],
                },
                limits,
                overflow,
            )
            .unwrap();

        let make_insert = |id: i64, email: RelationalValue, balance: i64| {
            PendingRelationalWrite::Bound(BoundRelationalWrite {
                plan: Arc::new(BoundWritePlan::Insert {
                    table: Arc::from("accounts"),
                    mode: RelationalInsertMode::Error,
                }),
                params: BoundParams::empty(),
                insert_row: Some(RelationalRow::new(vec![
                    RelationalValue::BigInt(id),
                    email,
                    RelationalValue::BigInt(balance),
                ])),
            })
        };
        let make_update_balance = |id: i64, balance: i64| {
            PendingRelationalWrite::Bound(BoundRelationalWrite {
                plan: Arc::new(BoundWritePlan::UpdateWhere {
                    table: Arc::from("accounts"),
                    assignments: Arc::from(vec![BoundUpdateAssignment {
                        column: Arc::from("balance"),
                        value: BoundUpdateValue::Param(0),
                    }]),
                    predicate: Arc::new(BoundPredicate::CompareParam {
                        column: Arc::from("id"),
                        op: RelationalComparisonOp::Eq,
                        slot: 1,
                    }),
                }),
                params: BoundParams::from_vec(vec![
                    RelationalValue::BigInt(balance),
                    RelationalValue::BigInt(id),
                ]),
                insert_row: None,
            })
        };
        let make_update_email = |id: i64, email: &str| {
            PendingRelationalWrite::Bound(BoundRelationalWrite {
                plan: Arc::new(BoundWritePlan::UpdateWhere {
                    table: Arc::from("accounts"),
                    assignments: Arc::from(vec![BoundUpdateAssignment {
                        column: Arc::from("email"),
                        value: BoundUpdateValue::Param(0),
                    }]),
                    predicate: Arc::new(BoundPredicate::CompareParam {
                        column: Arc::from("id"),
                        op: RelationalComparisonOp::Eq,
                        slot: 1,
                    }),
                }),
                params: BoundParams::from_vec(vec![
                    RelationalValue::Text(email.into()),
                    RelationalValue::BigInt(id),
                ]),
                insert_row: None,
            })
        };

        // Keep an external snapshot clone and verify CoW isolation.
        let snapshot = base.clone();
        let mut tx = base.clone();

        // Statement 1 succeeds in place and detaches `tx` from `snapshot`.
        let out1 = tx
            .try_stage_pending_write_in_place(
                &make_insert(2, RelationalValue::Text("b@example.com".into()), 200),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap()
            .expect("simple insert takes in-place path");
        assert_eq!(out1[0].affected_rows, 1);
        assert!(snapshot.segments.get("accounts").unwrap().rows.len() == 1);
        let seg_ptr_after_1 = Arc::as_ptr(tx.segments.get("accounts").unwrap());

        // Consecutive write reuses the detached table segment Arc in place.
        let out_ryow = tx
            .try_stage_pending_write_in_place(
                &make_update_balance(2, 250),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap()
            .expect("simple update takes in-place path");
        assert_eq!(out_ryow[0].affected_rows, 1);
        assert_eq!(
            Arc::as_ptr(tx.segments.get("accounts").unwrap()),
            seg_ptr_after_1
        );

        // Failing statements must leave stmt 1 + update intact and add zero residue:
        // (a) duplicate primary key
        let err_pk = tx
            .try_stage_pending_write_in_place(
                &make_insert(1, RelationalValue::Text("z@example.com".into()), 10),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap_err();
        assert!(matches!(err_pk, RelationalError::Constraint(_)));

        // (b) unique secondary index conflict on INSERT
        let err_uniq_ins = tx
            .try_stage_pending_write_in_place(
                &make_insert(3, RelationalValue::Text("b@example.com".into()), 300),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap_err();
        assert!(matches!(err_uniq_ins, RelationalError::Constraint(_)));

        // (c) unique secondary index conflict on UPDATE
        let err_uniq_upd = tx
            .try_stage_pending_write_in_place(
                &make_update_email(2, "a@example.com"),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap_err();
        assert!(matches!(err_uniq_upd, RelationalError::Constraint(_)));

        // (d) NOT NULL constraint error
        let err_null = tx
            .try_stage_pending_write_in_place(
                &make_insert(4, RelationalValue::Null, 400),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap_err();
        assert!(matches!(err_null, RelationalError::Constraint(_)));

        // (e) tight max_rows refusal on multi-row UPDATE
        let multi_update = PendingRelationalWrite::Bound(BoundRelationalWrite {
            plan: Arc::new(BoundWritePlan::UpdateWhere {
                table: Arc::from("accounts"),
                assignments: Arc::from(vec![BoundUpdateAssignment {
                    column: Arc::from("balance"),
                    value: BoundUpdateValue::Param(0),
                }]),
                predicate: Arc::new(BoundPredicate::CompareParam {
                    column: Arc::from("id"),
                    op: RelationalComparisonOp::Gte,
                    slot: 1,
                }),
            }),
            params: BoundParams::from_vec(vec![
                RelationalValue::BigInt(999),
                RelationalValue::BigInt(1),
            ]),
            insert_row: None,
        });
        let tight_limits = RelationalMutationLimits {
            max_rows: NonZeroUsize::new(1).unwrap(),
            ..limits
        };
        let err_rows = tx
            .try_stage_pending_write_in_place(&multi_update, tight_limits, overflow, None, None)
            .unwrap_err();
        assert!(matches!(err_rows, RelationalError::Admission(_)));

        // (f) cancelled RuntimeTaskContext
        let token = hawdb_core::RuntimeCancellationToken::new();
        token.cancel();
        let stopped = hawdb_core::RuntimeTaskContext::new(token, None);
        assert!(tx
            .try_stage_pending_write_in_place(
                &multi_update,
                limits,
                overflow,
                NonZeroUsize::new(1),
                None,
            )
            .unwrap()
            .is_none());
        let err_cancel = tx
            .try_stage_pending_write_in_place(
                &make_insert(5, RelationalValue::Text("c@example.com".into()), 500),
                limits,
                overflow,
                None,
                Some(&stopped),
            )
            .unwrap_err();
        assert!(matches!(err_cancel, RelationalError::Stopped(_)));

        // Statement 3 succeeds and sees only rows 1 (unchanged), 2 (balance=250), and 3 (c@example.com).
        let out3 = tx
            .try_stage_pending_write_in_place(
                &make_insert(3, RelationalValue::Text("c@example.com".into()), 300),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap()
            .expect("stmt 3 takes in-place path");
        assert_eq!(out3[0].affected_rows, 1);

        // Overflow payload and PK update cleanly fall back (`Ok(None)`).
        let big = "x".repeat(overflow.threshold_bytes);
        assert!(tx
            .try_stage_pending_write_in_place(
                &make_insert(9, RelationalValue::Text(big), 1),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap()
            .is_none());
        let pk_update = PendingRelationalWrite::Bound(BoundRelationalWrite {
            plan: Arc::new(BoundWritePlan::UpdateWhere {
                table: Arc::from("accounts"),
                assignments: Arc::from(vec![BoundUpdateAssignment {
                    column: Arc::from("id"),
                    value: BoundUpdateValue::Param(0),
                }]),
                predicate: Arc::new(BoundPredicate::CompareParam {
                    column: Arc::from("id"),
                    op: RelationalComparisonOp::Eq,
                    slot: 1,
                }),
            }),
            params: BoundParams::from_vec(vec![
                RelationalValue::BigInt(10),
                RelationalValue::BigInt(3),
            ]),
            insert_row: None,
        });
        assert!(tx
            .try_stage_pending_write_in_place(&pk_update, limits, overflow, None, None)
            .unwrap()
            .is_none());

        // Verify primary rows, unique secondary index postings, and snapshot isolation.
        let tx_seg = tx.segments.get("accounts").unwrap();
        assert_eq!(tx_seg.rows.len(), 3);
        let row2 = tx_seg
            .rows
            .get(&RelationalKey(vec![RelationalValue::BigInt(2)]))
            .unwrap();
        assert_eq!(row2.values()[2], RelationalValue::BigInt(250));
        let idx = tx_seg.indexes.get("idx_accounts_email").unwrap();
        assert_eq!(
            idx.prefix_primary_keys(
                &RelationalKey(vec![RelationalValue::Text("b@example.com".into())]),
                2
            )
            .len(),
            1
        );
        assert_eq!(
            idx.prefix_primary_keys(
                &RelationalKey(vec![RelationalValue::Text("c@example.com".into())]),
                2
            )
            .len(),
            1
        );
        assert!(idx
            .prefix_primary_keys(
                &RelationalKey(vec![RelationalValue::Text("z@example.com".into())]),
                2
            )
            .is_empty());
        // External snapshot still contains only row 1.
        assert_eq!(snapshot.segments.get("accounts").unwrap().rows.len(), 1);
    }

    #[test]
    fn in_place_bound_staging_handles_unique_null_exclusion_and_overflow_fallback() {
        use super::super::{
            relational_unique_index_name, RelationalColumnSchema, RelationalError,
            RelationalIndexSchema, RelationalKey, RelationalMutationLimits,
            RelationalOverflowConfig, RelationalScalarType, RelationalState, RelationalTableSchema,
        };

        let schema = RelationalTableSchema {
            name: "profiles".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "code".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "email".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "bio".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "notes".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: vec![vec!["code".to_string()]],
            foreign_keys: vec![],
            indexes: vec![
                RelationalIndexSchema {
                    name: "idx_profiles_email_uniq".to_string(),
                    columns: vec!["email".to_string()],
                    included_columns: vec!["bio".to_string()],
                    unique: true,
                    predicate: None,
                },
                RelationalIndexSchema {
                    name: "idx_profiles_bio".to_string(),
                    columns: vec!["bio".to_string()],
                    included_columns: vec![],
                    unique: false,
                    predicate: None,
                },
            ],
            materialized_view: None,
        };
        let limits = RelationalMutationLimits::default();
        let overflow = RelationalOverflowConfig::default();
        let mut tx = RelationalState::default()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(schema)],
                },
                limits,
                overflow,
            )
            .unwrap();

        let make_insert =
            |id: i64, code: RelationalValue, email: RelationalValue, bio: RelationalValue| {
                PendingRelationalWrite::Bound(BoundRelationalWrite {
                    plan: Arc::new(BoundWritePlan::Insert {
                        table: Arc::from("profiles"),
                        mode: RelationalInsertMode::Error,
                    }),
                    params: BoundParams::empty(),
                    insert_row: Some(RelationalRow::new(vec![
                        RelationalValue::BigInt(id),
                        code,
                        email,
                        bio,
                        RelationalValue::Null,
                    ])),
                })
            };
        let make_update_col = |id: i64, col: &str, val: RelationalValue| {
            PendingRelationalWrite::Bound(BoundRelationalWrite {
                plan: Arc::new(BoundWritePlan::UpdateWhere {
                    table: Arc::from("profiles"),
                    assignments: Arc::from(vec![BoundUpdateAssignment {
                        column: Arc::from(col),
                        value: BoundUpdateValue::Param(0),
                    }]),
                    predicate: Arc::new(BoundPredicate::CompareParam {
                        column: Arc::from("id"),
                        op: RelationalComparisonOp::Eq,
                        slot: 1,
                    }),
                }),
                params: BoundParams::from_vec(vec![val, RelationalValue::BigInt(id)]),
                insert_row: None,
            })
        };

        // Multiple NULLs are allowed in both unique_constraints and unique secondary indexes,
        // and must NOT insert phantom [Null] postings into unique indexes.
        assert!(tx
            .try_stage_pending_write_in_place(
                &make_insert(
                    1,
                    RelationalValue::Null,
                    RelationalValue::Null,
                    RelationalValue::Null,
                ),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap()
            .is_some());
        assert!(tx
            .try_stage_pending_write_in_place(
                &make_insert(
                    2,
                    RelationalValue::Null,
                    RelationalValue::Null,
                    RelationalValue::Text("b2".into()),
                ),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap()
            .is_some());
        let unique_constraint_name = relational_unique_index_name(0);
        {
            let seg = tx.segments.get("profiles").unwrap();
            assert!(seg
                .indexes
                .get(&unique_constraint_name)
                .unwrap()
                .prefix_primary_keys(&RelationalKey(vec![RelationalValue::Null]), 2)
                .is_empty());
            assert!(seg
                .indexes
                .get("idx_profiles_email_uniq")
                .unwrap()
                .prefix_primary_keys(&RelationalKey(vec![RelationalValue::Null]), 2)
                .is_empty());
            // Non-unique index still indexes NULL.
            assert_eq!(
                seg.indexes
                    .get("idx_profiles_bio")
                    .unwrap()
                    .prefix_primary_keys(&RelationalKey(vec![RelationalValue::Null]), 2)
                    .len(),
                1
            );
        }

        // Updating an included column while the unique key column is NULL must not insert [Null].
        assert!(tx
            .try_stage_pending_write_in_place(
                &make_update_col(1, "bio", RelationalValue::Text("b1".into())),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap()
            .is_some());
        assert!(tx
            .segments
            .get("profiles")
            .unwrap()
            .indexes
            .get("idx_profiles_email_uniq")
            .unwrap()
            .prefix_primary_keys(&RelationalKey(vec![RelationalValue::Null]), 2)
            .is_empty());

        // NULL -> non-NULL transition populates the unique index and enforces uniqueness.
        assert!(tx
            .try_stage_pending_write_in_place(
                &make_update_col(1, "email", RelationalValue::Text("u@example.com".into())),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap()
            .is_some());
        assert!(matches!(
            tx.try_stage_pending_write_in_place(
                &make_update_col(2, "email", RelationalValue::Text("u@example.com".into())),
                limits,
                overflow,
                None,
                None,
            ),
            Err(RelationalError::Constraint(_))
        ));

        // non-NULL -> NULL removes the posting so row 2 can now claim the value without error.
        assert!(tx
            .try_stage_pending_write_in_place(
                &make_update_col(1, "email", RelationalValue::Null),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap()
            .is_some());
        assert!(tx
            .segments
            .get("profiles")
            .unwrap()
            .indexes
            .get("idx_profiles_email_uniq")
            .unwrap()
            .prefix_primary_keys(&RelationalKey(vec![RelationalValue::Null]), 2)
            .is_empty());
        assert!(tx
            .try_stage_pending_write_in_place(
                &make_update_col(2, "email", RelationalValue::Text("u@example.com".into())),
                limits,
                overflow,
                None,
                None,
            )
            .unwrap()
            .is_some());

        // Overflow fallback parity: once an overflow segment exists, in-place UPDATE
        // shrinking that column to a short inline value must return Ok(None) so the
        // fallback path prunes unreachable overflow_segments cleanly.
        let big = "x".repeat(overflow.threshold_bytes + 64);
        let with_overflow = tx
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "profiles".to_string(),
                        mode: RelationalInsertMode::Error,
                        rows: vec![RelationalRow::new(vec![
                            RelationalValue::BigInt(3),
                            RelationalValue::Text("c3".into()),
                            RelationalValue::Text("c3@example.com".into()),
                            RelationalValue::Text("b3".into()),
                            RelationalValue::Text(big),
                        ])],
                    }],
                },
                limits,
                overflow,
            )
            .unwrap();
        assert!(!with_overflow.overflow_segments.is_empty());
        let mut overflow_tx = with_overflow;
        let shrink_notes = make_update_col(3, "notes", RelationalValue::Text("short".into()));
        assert!(overflow_tx
            .try_stage_pending_write_in_place(&shrink_notes, limits, overflow, None, None)
            .unwrap()
            .is_none());
        // Fallback path prunes overflow_segments cleanly and a follow-up write stays valid.
        let pruned = overflow_tx
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![shrink_notes.into_relational_write()],
                },
                limits,
                overflow,
            )
            .unwrap();
        assert!(pruned.overflow_segments.is_empty());
        let follow_up = pruned
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![
                        make_update_col(3, "notes", RelationalValue::Text("done".into()))
                            .into_relational_write(),
                    ],
                },
                limits,
                overflow,
            )
            .unwrap();
        assert!(follow_up.overflow_segments.is_empty());
    }

    #[test]
    fn capture_primary_key_changes_from_keys_matches_replay_and_enforces_limits() {
        use super::super::{
            capture_primary_key_changes_from_keys, InPlaceChangedKey, RelationalColumnSchema,
            RelationalIndexSchema, RelationalMutationLimits, RelationalOverflowConfig,
            RelationalPendingStageOptions, RelationalPrimaryKeyChangeCaptureLimits,
            RelationalScalarType, RelationalState, RelationalTableSchema,
        };
        use std::num::NonZeroUsize;

        let schema = RelationalTableSchema {
            name: "profiles".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "code".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "email".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "bio".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "notes".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: vec![vec!["code".to_string()]],
            foreign_keys: vec![],
            indexes: vec![RelationalIndexSchema {
                name: "idx_profiles_bio".to_string(),
                columns: vec!["bio".to_string()],
                included_columns: vec![],
                unique: false,
                predicate: None,
            }],
            materialized_view: None,
        };
        let limits = RelationalMutationLimits::default();
        let overflow = RelationalOverflowConfig::default();
        let pk_limits = RelationalPrimaryKeyChangeCaptureLimits::default();
        let table_arc: Arc<str> = Arc::from("profiles");
        let base = RelationalState::default()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(schema)],
                },
                limits,
                overflow,
            )
            .unwrap();

        let make_insert =
            |id: i64, code: RelationalValue, email: RelationalValue, bio: RelationalValue| {
                PendingRelationalWrite::Bound(BoundRelationalWrite {
                    plan: Arc::new(BoundWritePlan::Insert {
                        table: Arc::clone(&table_arc),
                        mode: RelationalInsertMode::Error,
                    }),
                    params: BoundParams::empty(),
                    insert_row: Some(RelationalRow::new(vec![
                        RelationalValue::BigInt(id),
                        code,
                        email,
                        bio,
                        RelationalValue::Null,
                    ])),
                })
            };
        let make_update_col = |id: i64, col: &str, val: RelationalValue| {
            PendingRelationalWrite::Bound(BoundRelationalWrite {
                plan: Arc::new(BoundWritePlan::UpdateWhere {
                    table: Arc::clone(&table_arc),
                    assignments: Arc::from(vec![BoundUpdateAssignment {
                        column: Arc::from(col),
                        value: BoundUpdateValue::Param(0),
                    }]),
                    predicate: Arc::new(BoundPredicate::CompareParam {
                        column: Arc::from("id"),
                        op: RelationalComparisonOp::Eq,
                        slot: 1,
                    }),
                }),
                params: BoundParams::from_vec(vec![val, RelationalValue::BigInt(id)]),
                insert_row: None,
            })
        };

        let w1 = make_insert(
            1,
            RelationalValue::Text("c1".into()),
            RelationalValue::Text("a@example.com".into()),
            RelationalValue::Text("bio-1".into()),
        );
        let w2 = make_insert(
            2,
            RelationalValue::Text("c2".into()),
            RelationalValue::Text("b@example.com".into()),
            RelationalValue::Text("bio-2".into()),
        );
        // Update row 1 twice (second reverts bio back to original "bio-1" to verify dedup).
        let w3 = make_update_col(1, "bio", RelationalValue::Text("bio-1-temp".into()));
        let w4 = make_update_col(1, "bio", RelationalValue::Text("bio-1".into()));
        let w5 = make_update_col(2, "bio", RelationalValue::Text("bio-2-updated".into()));

        // Duplicate PK error must not emit a changed key or mutate state.
        let mut pre = base.clone();
        let mut keys = Vec::new();
        let mut outcomes = Vec::new();
        for w in [&w1, &w2] {
            let (out, k) = pre
                .try_stage_pending_write_in_place_with_changed_key(
                    w, limits, overflow, None, None, true,
                )
                .unwrap()
                .expect("in-place write");
            outcomes.extend(out);
            if let InPlaceChangedKey::One(pk) = k {
                keys.push((Arc::clone(&table_arc), pk));
            }
        }
        let snapshot_rows = |state: &RelationalState| {
            state
                .segments
                .get("profiles")
                .unwrap()
                .rows
                .iter()
                .map(|(k, r)| (k.clone(), r.clone()))
                .collect::<Vec<_>>()
        };
        let before_err = snapshot_rows(&pre);
        let dup_err = pre.try_stage_pending_write_in_place_with_changed_key(
            &w1, limits, overflow, None, None, true,
        );
        assert!(dup_err.is_err());
        assert_eq!(snapshot_rows(&pre), before_err);
        for w in [&w3, &w4, &w5] {
            let (out, k) = pre
                .try_stage_pending_write_in_place_with_changed_key(
                    w, limits, overflow, None, None, true,
                )
                .unwrap()
                .expect("in-place update");
            outcomes.extend(out);
            if let InPlaceChangedKey::One(pk) = k {
                keys.push((Arc::clone(&table_arc), pk));
            }
        }

        // Compare against full replay staging across state, PK changes, outcomes, and WAL bytes.
        let pending = vec![w1, w2, w3, w4, w5];
        let replayed = base
            .stage_pending_transaction_with_primary_key_changes_and_row_capture_ref(
                &pending,
                RelationalPendingStageOptions {
                    limits,
                    overflow_config: overflow,
                    index_capture_limits: None,
                    row_capture_limits: None,
                    primary_key_capture_limits: pk_limits,
                    constraint_index: None,
                    capture_mutation_rows: false,
                },
            )
            .unwrap();
        let fast_pk =
            capture_primary_key_changes_from_keys(&base, &pre, &mut keys.clone(), pk_limits);
        assert_eq!(snapshot_rows(&pre), snapshot_rows(&replayed.state));
        assert_eq!(fast_pk, replayed.primary_key_changes);
        assert_eq!(outcomes, replayed.mutation_outcomes);
        let fast_wal =
            encode_relational_wal_batch_with_pending(7, &pending, None, fast_pk).unwrap();
        let replay_wal = encode_relational_wal_batch_with_pending(
            7,
            &pending,
            None,
            replayed.primary_key_changes,
        )
        .unwrap();
        assert_eq!(fast_wal.record, replay_wal.record);
        assert_eq!(fast_wal.primary_key_changes, replay_wal.primary_key_changes);

        // Tight max_entries forces RequiresRebuild identically to replay.
        let tight_entries = RelationalPrimaryKeyChangeCaptureLimits {
            max_entries: NonZeroUsize::new(1).unwrap(),
            ..pk_limits
        };
        let fast_rebuild =
            capture_primary_key_changes_from_keys(&base, &pre, &mut keys, tight_entries);
        let replay_rebuild = base
            .stage_pending_transaction_with_primary_key_changes_and_row_capture_ref(
                &pending,
                RelationalPendingStageOptions {
                    limits,
                    overflow_config: overflow,
                    index_capture_limits: None,
                    row_capture_limits: None,
                    primary_key_capture_limits: tight_entries,
                    constraint_index: None,
                    capture_mutation_rows: false,
                },
            )
            .unwrap()
            .primary_key_changes;
        assert_eq!(fast_rebuild, replay_rebuild);
        assert!(fast_rebuild.requires_rebuild());

        // Owned variant matches borrowed variant on empty, unsorted multi-table, duplicate keys,
        // exact-boundary limits, and RequiresRebuild overflows.
        let empty_owned = super::super::capture_primary_key_changes_from_owned_keys(
            &base,
            &pre,
            Vec::new(),
            pk_limits,
        );
        let empty_borrowed =
            capture_primary_key_changes_from_keys(&base, &pre, &mut Vec::new(), pk_limits);
        assert_eq!(empty_owned, empty_borrowed);
        assert_eq!(empty_owned.operation_count(), 0);

        let mut dup_and_reversed = keys.clone();
        dup_and_reversed.extend(keys.clone());
        dup_and_reversed.reverse();
        let owned_full = super::super::capture_primary_key_changes_from_owned_keys(
            &base,
            &pre,
            dup_and_reversed.clone(),
            pk_limits,
        );
        let borrowed_full = capture_primary_key_changes_from_keys(
            &base,
            &pre,
            &mut dup_and_reversed.clone(),
            pk_limits,
        );
        assert_eq!(owned_full, borrowed_full);
        assert_eq!(owned_full, replay_wal.primary_key_changes);

        let exact_entries = NonZeroUsize::new(owned_full.operation_count()).unwrap();
        let exact_bytes = NonZeroUsize::new(owned_full.encoded_bytes()).unwrap();
        let exact_limits = RelationalPrimaryKeyChangeCaptureLimits {
            max_entries: exact_entries,
            max_bytes: exact_bytes,
        };
        assert_eq!(
            super::super::capture_primary_key_changes_from_owned_keys(
                &base,
                &pre,
                dup_and_reversed.clone(),
                exact_limits,
            ),
            capture_primary_key_changes_from_keys(
                &base,
                &pre,
                &mut dup_and_reversed.clone(),
                exact_limits,
            )
        );

        let tight_bytes = RelationalPrimaryKeyChangeCaptureLimits {
            max_entries: exact_entries,
            max_bytes: NonZeroUsize::new(exact_bytes.get() - 1).unwrap(),
        };
        assert_eq!(
            super::super::capture_primary_key_changes_from_owned_keys(
                &base,
                &pre,
                dup_and_reversed.clone(),
                tight_bytes,
            ),
            capture_primary_key_changes_from_keys(
                &base,
                &pre,
                &mut dup_and_reversed.clone(),
                tight_bytes,
            )
        );
        assert_eq!(
            super::super::capture_primary_key_changes_from_owned_keys(
                &base,
                &pre,
                dup_and_reversed.clone(),
                tight_entries,
            ),
            fast_rebuild
        );

        // Reservation must remain clamped by limits even when many unchanged trailing
        // keys and tables follow the first changed entry.
        let mut padded_entries = dup_and_reversed;
        for extra_id in 10_000i64..10_200i64 {
            padded_entries.push((
                Arc::clone(&table_arc),
                super::super::RelationalKey(vec![RelationalValue::BigInt(extra_id)]),
            ));
        }
        for extra_table in 0usize..32usize {
            padded_entries.push((
                Arc::from(format!("z_unchanged_{extra_table:02}")),
                super::super::RelationalKey(vec![RelationalValue::BigInt(1)]),
            ));
        }
        let bounded = super::super::capture_primary_key_changes_from_owned_keys(
            &base,
            &pre,
            padded_entries,
            exact_limits,
        );
        assert_eq!(bounded, owned_full);
        let RelationalPrimaryKeyChangeCapture::Captured { tables, .. } = bounded else {
            panic!("expected bounded capture");
        };
        assert!(tables.capacity() <= exact_entries.get());
        for table in &tables {
            assert!(table.primary_keys.capacity() <= exact_entries.get());
        }

        // Multi-row UPDATE on a table with a unique secondary constraint falls back (Ok(None)).
        let multi_update = PendingRelationalWrite::Bound(BoundRelationalWrite {
            plan: Arc::new(BoundWritePlan::UpdateWhere {
                table: Arc::clone(&table_arc),
                assignments: Arc::from(vec![BoundUpdateAssignment {
                    column: Arc::from("bio"),
                    value: BoundUpdateValue::Param(0),
                }]),
                predicate: Arc::new(BoundPredicate::IsNull {
                    column: Arc::from("notes"),
                    negated: false,
                }),
            }),
            params: BoundParams::from_vec(vec![RelationalValue::Text("bulk".into())]),
            insert_row: None,
        });
        assert!(pre
            .try_stage_pending_write_in_place_with_changed_key(
                &multi_update,
                limits,
                overflow,
                None,
                None,
                true,
            )
            .unwrap()
            .is_none());

        // Multi-row UPDATE on a table without unique secondary indexes reports Multiple.
        let plain_schema = RelationalTableSchema {
            name: "plain".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "bio".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: vec![],
            foreign_keys: vec![],
            indexes: vec![],
            materialized_view: None,
        };
        let mut plain = RelationalState::default()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(plain_schema)],
                },
                limits,
                overflow,
            )
            .unwrap();
        for id in [1i64, 2i64] {
            let ins = PendingRelationalWrite::Bound(BoundRelationalWrite {
                plan: Arc::new(BoundWritePlan::Insert {
                    table: Arc::from("plain"),
                    mode: RelationalInsertMode::Error,
                }),
                params: BoundParams::empty(),
                insert_row: Some(RelationalRow::new(vec![
                    RelationalValue::BigInt(id),
                    RelationalValue::Text("x".into()),
                ])),
            });
            plain
                .try_stage_pending_write_in_place_with_changed_key(
                    &ins, limits, overflow, None, None, true,
                )
                .unwrap()
                .expect("plain insert");
        }
        let plain_multi = PendingRelationalWrite::Bound(BoundRelationalWrite {
            plan: Arc::new(BoundWritePlan::UpdateWhere {
                table: Arc::from("plain"),
                assignments: Arc::from(vec![BoundUpdateAssignment {
                    column: Arc::from("bio"),
                    value: BoundUpdateValue::Param(0),
                }]),
                predicate: Arc::new(BoundPredicate::IsNull {
                    column: Arc::from("bio"),
                    negated: true,
                }),
            }),
            params: BoundParams::from_vec(vec![RelationalValue::Text("bulk".into())]),
            insert_row: None,
        });
        let (_, multi_key) = plain
            .try_stage_pending_write_in_place_with_changed_key(
                &plain_multi,
                limits,
                overflow,
                None,
                None,
                true,
            )
            .unwrap()
            .expect("plain multi-row update");
        assert_eq!(multi_key, InPlaceChangedKey::Multiple);
    }
}
