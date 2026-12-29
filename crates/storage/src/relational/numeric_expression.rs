// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Parameter-free numeric mutation expressions. Resolve columns once and run a
//! bounded instruction stream against each original row before publishing writes.

use super::RelationalValueRefCheckpointExt;
use super::{
    RelationalError, RelationalRow, RelationalScalarType, RelationalTableSchema, RelationalValue,
    RelationalValueRef,
};
use crate::background::CheckpointDecodeContext;
use hawdb_core::numeric::{
    cast_numeric, evaluate_numeric, negate_numeric, NumericBinaryOp, NumericType,
};
use hawdb_core::{LogicalType, Value, ValueRef};

pub const MAX_NUMERIC_EXPRESSION_DEPTH: usize = 64;
pub const MAX_NUMERIC_EXPRESSION_NODES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalNumericExpression {
    Value(RelationalValue),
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

impl RelationalNumericExpression {
    // Validation precedes row evaluation, bounding recursion without per-row allocation.
    pub(super) fn evaluate_row<'a>(
        &'a self,
        schema: &RelationalTableSchema,
        row: &'a RelationalRow,
    ) -> Result<ValueRef<'a>, RelationalError> {
        match self {
            Self::Value(value) => numeric_ref(value.as_ref()),
            Self::Column(name) => {
                let position = schema.column_position(name).ok_or_else(|| {
                    RelationalError::Schema(format!("unknown numeric column {name}"))
                })?;
                numeric_ref(row.values()[position].as_ref())
            }
            Self::Binary { left, op, right } => result_ref(
                evaluate_numeric(
                    left.evaluate_row(schema, row)?,
                    *op,
                    right.evaluate_row(schema, row)?,
                )
                .map_err(execution)?,
            ),
            Self::Negate(expression) => result_ref(
                negate_numeric(expression.evaluate_row(schema, row)?).map_err(execution)?,
            ),
            Self::Cast { expression, target } => result_ref(
                cast_numeric(expression.evaluate_row(schema, row)?, *target).map_err(execution)?,
            ),
        }
    }

    pub(super) fn clone_with_allocations(
        &self,
        context: &CheckpointDecodeContext,
    ) -> Result<Self, RelationalError> {
        self.node_count()?;
        self.clone_node(context)
    }

    fn clone_node(&self, context: &CheckpointDecodeContext) -> Result<Self, RelationalError> {
        let boxed = |expression: &Self| {
            context
                .reserve(std::mem::size_of::<Self>())
                .map_err(admission)?;
            expression.clone_node(context).map(Box::new)
        };
        Ok(match self {
            Self::Value(value) => {
                Self::Value(value.as_ref().to_owned_value_with_allocations(context)?)
            }
            Self::Column(name) => Self::Column(context.string(name).map_err(admission)?),
            Self::Binary { left, op, right } => Self::Binary {
                left: boxed(left)?,
                op: *op,
                right: boxed(right)?,
            },
            Self::Negate(expression) => Self::Negate(boxed(expression)?),
            Self::Cast { expression, target } => Self::Cast {
                expression: boxed(expression)?,
                target: *target,
            },
        })
    }

    pub(super) fn node_count(&self) -> Result<usize, RelationalError> {
        fn visit(
            expression: &RelationalNumericExpression,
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
                RelationalNumericExpression::Binary { left, right, .. } => {
                    visit(left, depth + 1, nodes)?;
                    visit(right, depth + 1, nodes)?;
                }
                RelationalNumericExpression::Negate(expression)
                | RelationalNumericExpression::Cast { expression, .. } => {
                    visit(expression, depth + 1, nodes)?
                }
                RelationalNumericExpression::Value(_) | RelationalNumericExpression::Column(_) => {}
            }
            Ok(())
        }
        let mut nodes = 0;
        visit(self, 0, &mut nodes)?;
        Ok(nodes)
    }

    pub(super) fn compile<'a>(
        &'a self,
        schema: &RelationalTableSchema,
        allocations: Option<&CheckpointDecodeContext>,
    ) -> Result<CompiledNumericExpression<'a>, RelationalError> {
        let nodes = self.node_count()?;
        // Keep controlled checkpoint decoding on the exact vector_capacity
        // admission path even for small expressions.
        if allocations.is_none()
            && let Some(compiled) = compile_inline(self, schema)?
        {
            return Ok(compiled);
        }
        let mut instructions = match allocations {
            Some(context) => context.vector_capacity(nodes).map_err(admission)?,
            None => Vec::with_capacity(nodes),
        };
        let result_type = compile(self, schema, &mut instructions)?;
        Ok(CompiledNumericExpression {
            instructions: Instructions::Heap(instructions.into_boxed_slice()),
            result_type,
        })
    }
}

pub(super) fn compile_bound<'a>(
    expression: &'a super::bound_write::BoundNumericExpr,
    params: &'a super::bound_write::BoundParams,
    schema: &RelationalTableSchema,
) -> Result<CompiledNumericExpression<'a>, RelationalError> {
    let nodes = expression.node_count()?;
    if let Some(compiled) = compile_bound_inline(expression, params, schema)? {
        return Ok(compiled);
    }
    let mut instructions = Vec::with_capacity(nodes);
    let result_type = compile_bound_node(expression, params, schema, &mut instructions)?;
    Ok(CompiledNumericExpression {
        instructions: Instructions::Heap(instructions.into_boxed_slice()),
        result_type,
    })
}

fn compile_bound_inline<'a>(
    expression: &'a super::bound_write::BoundNumericExpr,
    params: &'a super::bound_write::BoundParams,
    schema: &RelationalTableSchema,
) -> Result<Option<CompiledNumericExpression<'a>>, RelationalError> {
    use super::bound_write::BoundNumericExpr as B;
    let compiled = match expression {
        B::Column(name) => {
            let (column, kind) = resolve_column(name.as_ref(), schema)?;
            Some((Instructions::Column(column), Some(kind)))
        }
        B::Value(RelationalValue::BigInt(value)) => {
            Some((Instructions::Int(*value), Some(LogicalType::Int64)))
        }
        B::Param(slot) => match params.get(*slot) {
            RelationalValue::BigInt(value) => {
                Some((Instructions::Int(*value), Some(LogicalType::Int64)))
            }
            _ => None,
        },
        B::Binary { left, op, right } => match (left.as_ref(), right.as_ref()) {
            (B::Column(name), B::Value(RelationalValue::BigInt(value))) => {
                let (column, kind) = resolve_column(name.as_ref(), schema)?;
                let result_type = common_numeric_type(Some(kind), Some(LogicalType::Int64))?;
                Some((
                    Instructions::BinaryColumnInt {
                        column,
                        value: *value,
                        op: *op,
                    },
                    result_type,
                ))
            }
            (B::Column(name), B::Param(slot)) => match params.get(*slot) {
                RelationalValue::BigInt(value) => {
                    let (column, kind) = resolve_column(name.as_ref(), schema)?;
                    let result_type = common_numeric_type(Some(kind), Some(LogicalType::Int64))?;
                    Some((
                        Instructions::BinaryColumnInt {
                            column,
                            value: *value,
                            op: *op,
                        },
                        result_type,
                    ))
                }
                _ => None,
            },
            (B::Value(RelationalValue::BigInt(value)), B::Column(name)) => {
                let (column, kind) = resolve_column(name.as_ref(), schema)?;
                let result_type = common_numeric_type(Some(LogicalType::Int64), Some(kind))?;
                Some((
                    Instructions::BinaryIntColumn {
                        value: *value,
                        column,
                        op: *op,
                    },
                    result_type,
                ))
            }
            (B::Param(slot), B::Column(name)) => match params.get(*slot) {
                RelationalValue::BigInt(value) => {
                    let (column, kind) = resolve_column(name.as_ref(), schema)?;
                    let result_type = common_numeric_type(Some(LogicalType::Int64), Some(kind))?;
                    Some((
                        Instructions::BinaryIntColumn {
                            value: *value,
                            column,
                            op: *op,
                        },
                        result_type,
                    ))
                }
                _ => None,
            },
            (B::Column(left_name), B::Column(right_name)) => {
                let (left, left_kind) = resolve_column(left_name.as_ref(), schema)?;
                let (right, right_kind) = resolve_column(right_name.as_ref(), schema)?;
                let result_type = common_numeric_type(Some(left_kind), Some(right_kind))?;
                Some((
                    Instructions::BinaryColumnColumn {
                        left,
                        right,
                        op: *op,
                    },
                    result_type,
                ))
            }
            _ => None,
        },
        _ => None,
    };
    Ok(
        compiled.map(|(instructions, result_type)| CompiledNumericExpression {
            instructions,
            result_type,
        }),
    )
}

fn compile_bound_node<'a>(
    expression: &'a super::bound_write::BoundNumericExpr,
    params: &'a super::bound_write::BoundParams,
    schema: &RelationalTableSchema,
    out: &mut Vec<Instruction<'a>>,
) -> Result<Option<LogicalType>, RelationalError> {
    use super::bound_write::BoundNumericExpr as B;
    Ok(match expression {
        B::Value(value) => {
            let value = numeric_ref(value.as_ref())?;
            let kind = (!value.is_null()).then(|| value.logical_type()).flatten();
            out.push(Instruction::Value(value));
            kind
        }
        B::Param(slot) => {
            let value = numeric_ref(params.get(*slot).as_ref())?;
            let kind = (!value.is_null()).then(|| value.logical_type()).flatten();
            out.push(Instruction::Value(value));
            kind
        }
        B::Column(name) => {
            let (column, kind) = resolve_column(name.as_ref(), schema)?;
            out.push(Instruction::Column(column));
            Some(kind)
        }
        B::Binary { left, op, right } => {
            let left = compile_bound_node(left, params, schema, out)?;
            let right = compile_bound_node(right, params, schema, out)?;
            let kind = common_numeric_type(left, right)?;
            out.push(Instruction::Binary(*op));
            return Ok(kind);
        }
        B::Negate(inner) => {
            let kind = compile_bound_node(inner, params, schema, out)?;
            if kind.is_some_and(|kind| !kind.is_numeric()) {
                return Err(RelationalError::Schema(
                    "numeric negation requires a numeric operand".into(),
                ));
            }
            out.push(Instruction::Negate);
            return Ok(kind);
        }
        B::Cast { expression, target } => {
            let kind = compile_bound_node(expression, params, schema, out)?;
            if kind.is_some_and(|kind| !kind.is_numeric() && !kind.is_utf8()) {
                return Err(RelationalError::Schema(
                    "numeric CAST requires a numeric or text operand".into(),
                ));
            }
            out.push(Instruction::Cast(*target));
            Some(target.logical_type())
        }
    })
}

fn admission(error: hawdb_core::HawDBError) -> RelationalError {
    RelationalError::from_admission(error)
}
fn execution(error: hawdb_core::HawDBError) -> RelationalError {
    RelationalError::Constraint(error.to_string())
}

// Each inline variant stays within 24 bytes (size_of::<Vec<_>>()) so
// ResolvedUpdateValue does not grow and non-numeric updates never pay extra
// bytes in apply_update's assignment buffer.
enum Instructions<'a> {
    Column(usize),
    Int(i64),
    BinaryColumnInt {
        column: usize,
        value: i64,
        op: NumericBinaryOp,
    },
    BinaryIntColumn {
        value: i64,
        column: usize,
        op: NumericBinaryOp,
    },
    BinaryColumnColumn {
        left: usize,
        right: usize,
        op: NumericBinaryOp,
    },
    // Box<[Instruction]> is 16 bytes, keeping Instructions at 24 bytes
    // (size_of::<Vec<_>>()) without an extra heap header or growing
    // ResolvedUpdateValue across non-numeric updates.
    Heap(Box<[Instruction<'a>]>),
}

#[cfg(target_pointer_width = "64")]
const _: () =
    assert!(std::mem::size_of::<Instructions<'_>>() == std::mem::size_of::<Vec<Instruction<'_>>>());

fn resolve_column(
    name: &str,
    schema: &RelationalTableSchema,
) -> Result<(usize, LogicalType), RelationalError> {
    let index = schema.column_position(name).ok_or_else(|| {
        RelationalError::Schema(format!(
            "numeric expression references unknown column {name}"
        ))
    })?;
    let kind = schema.columns[index].scalar_type.logical_type();
    if !kind.is_numeric() && !kind.is_utf8() {
        return Err(RelationalError::Schema(
            "numeric expression requires numeric or CAST text operands".into(),
        ));
    }
    Ok((index, kind))
}

fn compile_inline<'a>(
    expression: &'a RelationalNumericExpression,
    schema: &RelationalTableSchema,
) -> Result<Option<CompiledNumericExpression<'a>>, RelationalError> {
    use RelationalNumericExpression as N;
    let compiled = match expression {
        N::Column(name) => {
            let (column, kind) = resolve_column(name, schema)?;
            Some((Instructions::Column(column), Some(kind)))
        }
        N::Value(RelationalValue::BigInt(value)) => {
            Some((Instructions::Int(*value), Some(LogicalType::Int64)))
        }
        N::Binary { left, op, right } => match (left.as_ref(), right.as_ref()) {
            (N::Column(name), N::Value(RelationalValue::BigInt(value))) => {
                let (column, kind) = resolve_column(name, schema)?;
                let result_type = common_numeric_type(Some(kind), Some(LogicalType::Int64))?;
                Some((
                    Instructions::BinaryColumnInt {
                        column,
                        value: *value,
                        op: *op,
                    },
                    result_type,
                ))
            }
            (N::Value(RelationalValue::BigInt(value)), N::Column(name)) => {
                let (column, kind) = resolve_column(name, schema)?;
                let result_type = common_numeric_type(Some(LogicalType::Int64), Some(kind))?;
                Some((
                    Instructions::BinaryIntColumn {
                        value: *value,
                        column,
                        op: *op,
                    },
                    result_type,
                ))
            }
            (N::Column(left_name), N::Column(right_name)) => {
                let (left, left_kind) = resolve_column(left_name, schema)?;
                let (right, right_kind) = resolve_column(right_name, schema)?;
                let result_type = common_numeric_type(Some(left_kind), Some(right_kind))?;
                Some((
                    Instructions::BinaryColumnColumn {
                        left,
                        right,
                        op: *op,
                    },
                    result_type,
                ))
            }
            _ => None,
        },
        _ => None,
    };
    Ok(
        compiled.map(|(instructions, result_type)| CompiledNumericExpression {
            instructions,
            result_type,
        }),
    )
}

pub(super) struct CompiledNumericExpression<'a> {
    instructions: Instructions<'a>,
    pub(super) result_type: Option<LogicalType>,
}

enum Instruction<'a> {
    Value(ValueRef<'a>),
    Column(usize),
    Binary(NumericBinaryOp),
    Negate,
    Cast(NumericType),
}

fn compile<'a>(
    expression: &'a RelationalNumericExpression,
    schema: &RelationalTableSchema,
    instructions: &mut Vec<Instruction<'a>>,
) -> Result<Option<LogicalType>, RelationalError> {
    let (instruction, kind) = match expression {
        RelationalNumericExpression::Value(value) => {
            let value = numeric_ref(value.as_ref())?;
            (Instruction::Value(value), value.logical_type())
        }
        RelationalNumericExpression::Column(name) => {
            let (index, kind) = resolve_column(name, schema)?;
            (Instruction::Column(index), Some(kind))
        }
        RelationalNumericExpression::Binary { left, op, right } => {
            let left = compile(left, schema, instructions)?;
            let right = compile(right, schema, instructions)?;
            (Instruction::Binary(*op), common_numeric_type(left, right)?)
        }
        RelationalNumericExpression::Negate(expression) => {
            let kind = compile(expression, schema, instructions)?;
            (Instruction::Negate, common_numeric_type(kind, None)?)
        }
        RelationalNumericExpression::Cast { expression, target } => {
            compile(expression, schema, instructions)?;
            (Instruction::Cast(*target), Some(target.logical_type()))
        }
    };
    instructions.push(instruction);
    Ok(kind)
}

fn common_numeric_type(
    left: Option<LogicalType>,
    right: Option<LogicalType>,
) -> Result<Option<LogicalType>, RelationalError> {
    hawdb_core::numeric::common_numeric_type(left, right)
        .map_err(|error| RelationalError::Schema(error.to_string()))
}

fn numeric_ref(value: RelationalValueRef<'_>) -> Result<ValueRef<'_>, RelationalError> {
    match value {
        RelationalValueRef::Null => Ok(ValueRef::Null),
        RelationalValueRef::BigInt(value) => Ok(ValueRef::Int(value)),
        RelationalValueRef::DoublePrecision(value) => Ok(ValueRef::Float(value)),
        RelationalValueRef::Decimal(value) => Ok(ValueRef::Decimal(value)),
        RelationalValueRef::Text(value) => Ok(ValueRef::String(value)),
        RelationalValueRef::Overflow(_) => Err(RelationalError::Admission(
            "numeric CAST requires hydrated text".into(),
        )),
        _ => Err(RelationalError::Schema(
            "numeric expression requires numeric or CAST text operands".into(),
        )),
    }
}

fn result_ref(value: Value) -> Result<ValueRef<'static>, RelationalError> {
    match value {
        Value::Null => Ok(ValueRef::Null),
        Value::Int(value) => Ok(ValueRef::Int(value)),
        Value::Float(value) => Ok(ValueRef::Float(value)),
        Value::Decimal(value) => Ok(ValueRef::Decimal(value)),
        _ => Err(RelationalError::Schema(
            "numeric expression must produce a numeric value".into(),
        )),
    }
}

impl CompiledNumericExpression<'_> {
    pub(super) fn evaluate<'a>(
        &'a self,
        row: &'a RelationalRow,
    ) -> Result<ValueRef<'a>, RelationalError> {
        let instructions = match &self.instructions {
            Instructions::Column(index) => {
                return numeric_ref(row.values()[*index].as_ref());
            }
            Instructions::Int(value) => {
                return Ok(ValueRef::Int(*value));
            }
            Instructions::BinaryColumnInt { column, value, op } => {
                let left = numeric_ref(row.values()[*column].as_ref())?;
                return result_ref(
                    evaluate_numeric(left, *op, ValueRef::Int(*value)).map_err(execution)?,
                );
            }
            Instructions::BinaryIntColumn { value, column, op } => {
                let right = numeric_ref(row.values()[*column].as_ref())?;
                return result_ref(
                    evaluate_numeric(ValueRef::Int(*value), *op, right).map_err(execution)?,
                );
            }
            Instructions::BinaryColumnColumn { left, right, op } => {
                let left = numeric_ref(row.values()[*left].as_ref())?;
                let right = numeric_ref(row.values()[*right].as_ref())?;
                return result_ref(evaluate_numeric(left, *op, right).map_err(execution)?);
            }
            Instructions::Heap(instructions) => instructions.as_ref(),
        };
        // A binary expression of depth 64 requires at most 65 live operands.
        let mut stack = [ValueRef::Null; MAX_NUMERIC_EXPRESSION_DEPTH + 2];
        let mut len = 0;
        for instruction in instructions {
            match instruction {
                Instruction::Value(value) => {
                    stack[len] = *value;
                    len += 1;
                }
                Instruction::Column(index) => {
                    stack[len] = numeric_ref(row.values()[*index].as_ref())?;
                    len += 1;
                }
                Instruction::Binary(op) => {
                    let value =
                        evaluate_numeric(stack[len - 2], *op, stack[len - 1]).map_err(execution)?;
                    len -= 1;
                    stack[len - 1] = result_ref(value)?;
                }
                Instruction::Negate => {
                    stack[len - 1] =
                        result_ref(negate_numeric(stack[len - 1]).map_err(execution)?)?;
                }
                Instruction::Cast(target) => {
                    stack[len - 1] =
                        result_ref(cast_numeric(stack[len - 1], *target).map_err(execution)?)?;
                }
            }
        }
        Ok(stack[0])
    }

    pub(super) fn assignment(
        &self,
        row: &RelationalRow,
        target: RelationalScalarType,
    ) -> Result<RelationalValueRef<'static>, RelationalError> {
        let value = self.evaluate(row)?;
        if value.is_null() {
            return Ok(RelationalValueRef::Null);
        }
        let target = match target {
            RelationalScalarType::BigInt => NumericType::BigInt,
            RelationalScalarType::DoublePrecision => NumericType::DoublePrecision,
            RelationalScalarType::Decimal(kind) => {
                if matches!(value, ValueRef::Float(_)) {
                    return Err(RelationalError::Schema(
                        "DOUBLE PRECISION assignment to Decimal requires CAST".into(),
                    ));
                }
                NumericType::Decimal(kind)
            }
            _ => {
                return Err(RelationalError::Schema(
                    "numeric assignment requires a numeric target".into(),
                ))
            }
        };
        match cast_numeric(value, target).map_err(execution)? {
            Value::Null => Ok(RelationalValueRef::Null),
            Value::Int(value) => Ok(RelationalValueRef::BigInt(value)),
            Value::Float(value) => Ok(RelationalValueRef::DoublePrecision(value)),
            Value::Decimal(value) => Ok(RelationalValueRef::Decimal(value)),
            _ => unreachable!("numeric CAST result"),
        }
    }
}

pub(super) fn validate_numeric_comparison(
    left: Option<LogicalType>,
    right: Option<LogicalType>,
) -> Result<(), RelationalError> {
    common_numeric_type(left, right).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relational::RelationalColumnSchema;

    fn test_schema() -> RelationalTableSchema {
        RelationalTableSchema {
            name: "t".to_string(),
            columns: vec![RelationalColumnSchema {
                name: "v".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: true,
                default: None,
            }],
            primary_key: vec![],
            foreign_keys: vec![],
            unique_constraints: vec![],
            indexes: vec![],
            materialized_view: None,
        }
    }

    #[test]
    fn compiled_numeric_inlines_up_to_four_nodes_and_spills_past_four() {
        let schema = test_schema();
        let row = RelationalRow::new(vec![RelationalValue::BigInt(10)]);
        let col = || Box::new(RelationalNumericExpression::Column("v".to_string()));
        let lit = |v| {
            Box::new(RelationalNumericExpression::Value(RelationalValue::BigInt(
                v,
            )))
        };

        // Single column and single int literal stay inline.
        let col_expr = col();
        let compiled_col = col_expr.compile(&schema, None).unwrap();
        assert!(matches!(compiled_col.instructions, Instructions::Column(0)));
        assert_eq!(compiled_col.evaluate(&row).unwrap(), ValueRef::Int(10));

        let int_expr = lit(7);
        let compiled_int = int_expr.compile(&schema, None).unwrap();
        assert!(matches!(compiled_int.instructions, Instructions::Int(7)));
        assert_eq!(compiled_int.evaluate(&row).unwrap(), ValueRef::Int(7));

        // 3-node binary forms stay inline without growing CompiledNumericExpression.
        let expr3 = RelationalNumericExpression::Binary {
            left: col(),
            op: NumericBinaryOp::Add,
            right: lit(1),
        };
        let compiled3 = expr3.compile(&schema, None).unwrap();
        assert!(matches!(
            compiled3.instructions,
            Instructions::BinaryColumnInt {
                column: 0,
                value: 1,
                op: NumericBinaryOp::Add
            }
        ));
        assert_eq!(compiled3.evaluate(&row).unwrap(), ValueRef::Int(11));

        let expr_rev = RelationalNumericExpression::Binary {
            left: lit(20),
            op: NumericBinaryOp::Subtract,
            right: col(),
        };
        let compiled_rev = expr_rev.compile(&schema, None).unwrap();
        assert!(matches!(
            compiled_rev.instructions,
            Instructions::BinaryIntColumn {
                value: 20,
                column: 0,
                op: NumericBinaryOp::Subtract
            }
        ));
        assert_eq!(compiled_rev.evaluate(&row).unwrap(), ValueRef::Int(10));

        let expr_cols = RelationalNumericExpression::Binary {
            left: col(),
            op: NumericBinaryOp::Add,
            right: col(),
        };
        let compiled_cols = expr_cols.compile(&schema, None).unwrap();
        assert!(matches!(
            compiled_cols.instructions,
            Instructions::BinaryColumnColumn {
                left: 0,
                right: 0,
                op: NumericBinaryOp::Add
            }
        ));
        assert_eq!(compiled_cols.evaluate(&row).unwrap(), ValueRef::Int(20));

        // Non-inlineable forms (negate, float literal, deeper trees) use Heap.
        let expr4 = RelationalNumericExpression::Negate(Box::new(expr3.clone()));
        let compiled4 = expr4.compile(&schema, None).unwrap();
        assert!(matches!(compiled4.instructions, Instructions::Heap(ref v) if v.len() == 4));
        assert_eq!(compiled4.evaluate(&row).unwrap(), ValueRef::Int(-11));

        let expr5 = RelationalNumericExpression::Binary {
            left: Box::new(expr3.clone()),
            op: NumericBinaryOp::Add,
            right: lit(2),
        };
        let compiled5 = expr5.compile(&schema, None).unwrap();
        assert!(matches!(compiled5.instructions, Instructions::Heap(ref v) if v.len() == 5));
        assert_eq!(compiled5.evaluate(&row).unwrap(), ValueRef::Int(13));

        // Controlled checkpoint path keeps Heap + exact admission accounting.
        let controlled_ctx = CheckpointDecodeContext {
            work: crate::background::CheckpointWorkContext::new(
                hawdb_core::RuntimeTaskContext::default(),
            ),
            memory: Default::default(),
        };
        let controlled = expr3.compile(&schema, Some(&controlled_ctx)).unwrap();
        assert!(matches!(controlled.instructions, Instructions::Heap(ref v) if v.len() == 3));
        assert_eq!(controlled.evaluate(&row).unwrap(), ValueRef::Int(11));
    }
}
