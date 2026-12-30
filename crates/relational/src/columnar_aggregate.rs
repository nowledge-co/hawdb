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

//! SQL-shaped columnar aggregation over caller-bound borrowed values.

use crate::query_value::expression_name;
use hawdb_core::{HawDBError, LogicalType, Result, Value};
use hawdb_executor::{
    BindingSchema, QueryMemoryClass, QueryMemoryLease, QueryMemoryLedger, SlotDescriptor, SlotId,
    SlotType, ValidityBuilder, ValidityView,
};
#[cfg(test)]
use hawdb_executor::{ColumnVector, ColumnarBatch};
use hawdb_sql::{
    Expr, ExprKind, SelectProjection, SelectStatement, SqlColumnRef, SqlExpression,
    SqlFunctionArgument, SqlValue,
};
use hawdb_storage::relational::{RelationalScalarType, RelationalTableSchema, RelationalValue};
use std::num::NonZeroUsize;
#[cfg(test)]
use std::sync::Arc;

pub struct ColumnarAggregateExecutor {
    projections: Vec<ColumnarAggregateProjection>,
    buffers: Vec<ColumnBuffer>,
    batch_rows: usize,
    row_count: usize,
    _batch_lease: QueryMemoryLease,
}

struct ColumnarAggregateProjection {
    output_name: String,
    kind: ColumnarAggregateKind,
    accumulator: ColumnarAggregateAccumulator,
    null_fallback: Option<Value>,
}

enum ColumnarAggregateKind {
    CountAll,
    CountColumn(SqlColumnRef),
    SumInt64(SqlColumnRef),
    SumOctetLength(SqlColumnRef),
}

enum ColumnarAggregateAccumulator {
    Count(usize),
    SumInt64(Option<i64>),
}

enum ColumnBuffer {
    Bool {
        values: Vec<u8>,
        validity: ValidityBuilder,
    },
    Int64 {
        values: Vec<i64>,
        validity: ValidityBuilder,
    },
}

impl ColumnarAggregateExecutor {
    /// The outer aggregate planner retains GROUP BY, DISTINCT, and ORDER BY handling.
    /// Unsupported shapes return None without reserving a columnar input batch.
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        select: &SelectStatement,
        base_schema: &RelationalTableSchema,
        base_table: &str,
        base_qualifier: &str,
        has_no_joins: bool,
        requested_batch_rows: usize,
        batch_payload_bytes: NonZeroUsize,
        memory_ledger: &QueryMemoryLedger,
    ) -> Result<Option<Self>> {
        if select.having.is_some() {
            return Ok(None);
        }
        if !has_no_joins || select.projection.is_empty() {
            return Ok(None);
        }
        let Some(projections) = select
            .projection
            .iter()
            .map(|projection| {
                prepare_projection(projection, base_schema, base_table, base_qualifier)
            })
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let schema = BindingSchema::try_new(
            projections
                .iter()
                .enumerate()
                .map(|(index, projection)| SlotDescriptor {
                    id: SlotId(index as u32),
                    name: format!("aggregate_{index}"),
                    slot_type: SlotType::logical(match projection.kind {
                        ColumnarAggregateKind::CountAll | ColumnarAggregateKind::CountColumn(_) => {
                            LogicalType::Boolean
                        }
                        ColumnarAggregateKind::SumInt64(_)
                        | ColumnarAggregateKind::SumOctetLength(_) => LogicalType::Int64,
                    }),
                })
                .collect(),
        )?;
        let batch_rows = admitted_batch_rows(
            requested_batch_rows.max(1),
            &projections,
            &schema,
            batch_payload_bytes.get(),
        )
        .ok_or_else(|| {
            HawDBError::Execution(format!(
                "relational columnar aggregate cannot fit one row within batch_payload_bytes {}",
                batch_payload_bytes
            ))
        })?;
        let reserved_bytes = estimated_batch_bytes(batch_rows, &projections, &schema);
        let account = memory_ledger.account(
            QueryMemoryClass::PipelineBatch,
            "RelationalColumnarAggregate input batch",
            batch_payload_bytes,
        );
        let batch_lease = account.reserve(reserved_bytes)?;
        let buffers = create_buffers(&projections, batch_rows);
        Ok(Some(Self {
            projections,
            buffers,
            batch_rows,
            row_count: 0,
            _batch_lease: batch_lease,
        }))
    }

    pub fn blocking_state_bytes(&self) -> usize {
        self.projections.iter().fold(
            std::mem::size_of::<Self>().saturating_add(
                self.projections
                    .capacity()
                    .saturating_mul(std::mem::size_of::<ColumnarAggregateProjection>()),
            ),
            |total, projection| {
                total
                    .saturating_add(projection.output_name.capacity())
                    .saturating_add(match &projection.kind {
                        ColumnarAggregateKind::CountAll => 0,
                        ColumnarAggregateKind::CountColumn(column)
                        | ColumnarAggregateKind::SumInt64(column)
                        | ColumnarAggregateKind::SumOctetLength(column) => {
                            column.name.capacity()
                                + column
                                    .qualifier
                                    .as_ref()
                                    .map_or(0, |qualifier| qualifier.capacity())
                        }
                    })
                    .saturating_add(projection.null_fallback.as_ref().map_or(0, |value| {
                        hawdb_executor::binding::value_memory_bytes(value)
                    }))
            },
        )
    }

    /// The caller retains row binding, hydration, and the referenced value lifetime.
    /// A failed push aborts this operator; callers must not reuse partial input buffers.
    pub fn push<'a>(
        &mut self,
        mut resolve: impl FnMut(&SqlColumnRef) -> Result<&'a RelationalValue>,
    ) -> Result<()> {
        for (projection, buffer) in self.projections.iter().zip(&mut self.buffers) {
            match (&projection.kind, buffer) {
                (ColumnarAggregateKind::CountAll, ColumnBuffer::Bool { values, validity }) => {
                    values.push(1);
                    validity.push(true);
                }
                (
                    ColumnarAggregateKind::CountColumn(column),
                    ColumnBuffer::Bool { values, validity },
                ) => {
                    values.push(1);
                    validity.push(!matches!(resolve(column)?, RelationalValue::Null));
                }
                (
                    ColumnarAggregateKind::SumInt64(column),
                    ColumnBuffer::Int64 { values, validity },
                ) => match resolve(column)? {
                    RelationalValue::Null => {
                        values.push(0);
                        validity.push(false);
                    }
                    RelationalValue::BigInt(value) => {
                        values.push(*value);
                        validity.push(true);
                    }
                    _ => {
                        return Err(HawDBError::Semantic(
                            "SUM requires BIGINT or DOUBLE PRECISION input".to_string(),
                        ));
                    }
                },
                (
                    ColumnarAggregateKind::SumOctetLength(column),
                    ColumnBuffer::Int64 { values, validity },
                ) => match resolve(column)? {
                    RelationalValue::Null => {
                        values.push(0);
                        validity.push(false);
                    }
                    RelationalValue::Text(value) => {
                        values.push(i64::try_from(value.len()).unwrap_or(i64::MAX));
                        validity.push(true);
                    }
                    RelationalValue::Bytea(value) => {
                        values.push(i64::try_from(value.len()).unwrap_or(i64::MAX));
                        validity.push(true);
                    }
                    RelationalValue::Overflow(reference) => {
                        values
                            .push(i64::try_from(reference.uncompressed_bytes).unwrap_or(i64::MAX));
                        validity.push(true);
                    }
                    _ => {
                        return Err(HawDBError::Semantic(
                            "OCTET_LENGTH requires TEXT or BYTEA input".to_string(),
                        ));
                    }
                },
                _ => unreachable!("columnar aggregate schema and buffers are aligned"),
            }
        }
        self.row_count = self.row_count.saturating_add(1);
        if self.row_count == self.batch_rows {
            self.consume_batch()?;
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<Vec<(String, Value)>> {
        self.consume_batch()?;
        self.projections
            .into_iter()
            .map(|projection| {
                let mut value = match projection.accumulator {
                    ColumnarAggregateAccumulator::Count(count) => {
                        Value::Int(i64::try_from(count).unwrap_or(i64::MAX))
                    }
                    ColumnarAggregateAccumulator::SumInt64(sum) => {
                        sum.map_or(Value::Null, Value::Int)
                    }
                };
                if value == Value::Null {
                    value = projection.null_fallback.unwrap_or(Value::Null);
                }
                Ok((projection.output_name, value))
            })
            .collect()
    }

    fn consume_batch(&mut self) -> Result<()> {
        if self.row_count == 0 {
            return Ok(());
        }
        // Accumulate directly from the pre-reserved column buffers and clear
        // them in place to avoid per-batch `Vec`/`Arc`/`ColumnarBatch` churn (#2163).
        for (projection, buffer) in self.projections.iter_mut().zip(&mut self.buffers) {
            match (&projection.kind, &mut projection.accumulator, buffer) {
                (
                    ColumnarAggregateKind::CountAll,
                    ColumnarAggregateAccumulator::Count(count),
                    ColumnBuffer::Bool { values, validity },
                ) => {
                    *count = count.saturating_add(self.row_count);
                    values.clear();
                    validity.clear();
                }
                (
                    ColumnarAggregateKind::CountColumn(_),
                    ColumnarAggregateAccumulator::Count(count),
                    ColumnBuffer::Bool { values, validity },
                ) => {
                    *count = count.saturating_add(validity.view().valid_count());
                    values.clear();
                    validity.clear();
                }
                (
                    ColumnarAggregateKind::SumInt64(_) | ColumnarAggregateKind::SumOctetLength(_),
                    ColumnarAggregateAccumulator::SumInt64(sum),
                    ColumnBuffer::Int64 { values, validity },
                ) => {
                    let view = validity.view();
                    let mut partial = None::<i64>;
                    match view {
                        ValidityView::All { .. } => {
                            for &value in values.iter() {
                                partial =
                                    Some(partial.unwrap_or(0).checked_add(value).ok_or_else(
                                        || HawDBError::Execution("BIGINT SUM overflow".to_string()),
                                    )?);
                            }
                        }
                        ValidityView::Bitmap { .. } => {
                            for (row, &value) in values.iter().enumerate() {
                                if view.is_valid(row) {
                                    partial =
                                        Some(partial.unwrap_or(0).checked_add(value).ok_or_else(
                                            || {
                                                HawDBError::Execution(
                                                    "BIGINT SUM overflow".to_string(),
                                                )
                                            },
                                        )?);
                                }
                            }
                        }
                    }
                    if let Some(partial) = partial {
                        *sum = Some(sum.unwrap_or(0).checked_add(partial).ok_or_else(|| {
                            HawDBError::Execution("BIGINT SUM overflow".to_string())
                        })?);
                    }
                    values.clear();
                    validity.clear();
                }
                _ => unreachable!("columnar aggregate kind and accumulator are aligned"),
            }
        }
        self.row_count = 0;
        Ok(())
    }
}

fn prepare_projection(
    projection: &SelectProjection,
    base_schema: &RelationalTableSchema,
    base_table: &str,
    base_qualifier: &str,
) -> Option<ColumnarAggregateProjection> {
    let SelectProjection::Expression { expression, alias } = projection else {
        return None;
    };
    let outer_expression = expression;
    let (expression, null_fallback) = unwrap_coalesce(outer_expression)?;
    let Expr {
        kind:
            ExprKind::Function {
                name,
                arguments,
                distinct: false,
                filter: None,
            },
        ..
    } = expression
    else {
        return None;
    };
    let output_name = alias
        .clone()
        .unwrap_or_else(|| expression_name(outer_expression));
    let (kind, accumulator) = match (name.as_str(), arguments.as_slice()) {
        ("count", [SqlFunctionArgument::Wildcard]) => (
            ColumnarAggregateKind::CountAll,
            ColumnarAggregateAccumulator::Count(0),
        ),
        (
            "count",
            [SqlFunctionArgument::Expression(Expr {
                kind: ExprKind::Column(column),
                ..
            })],
        ) if base_column_position(column, base_schema, base_table, base_qualifier).is_some() => (
            ColumnarAggregateKind::CountColumn(column.clone()),
            ColumnarAggregateAccumulator::Count(0),
        ),
        (
            "sum",
            [SqlFunctionArgument::Expression(Expr {
                kind: ExprKind::Column(column),
                ..
            })],
        ) if base_column_position(column, base_schema, base_table, base_qualifier).is_some_and(
            |position| base_schema.columns[position].scalar_type == RelationalScalarType::BigInt,
        ) =>
        {
            (
                ColumnarAggregateKind::SumInt64(column.clone()),
                ColumnarAggregateAccumulator::SumInt64(None),
            )
        }
        ("sum", [SqlFunctionArgument::Expression(expression)])
            if octet_length_column(expression).is_some_and(|column| {
                base_column_position(column, base_schema, base_table, base_qualifier).is_some_and(
                    |position| {
                        matches!(
                            base_schema.columns[position].scalar_type,
                            RelationalScalarType::Text | RelationalScalarType::Bytea
                        )
                    },
                )
            }) =>
        {
            (
                ColumnarAggregateKind::SumOctetLength(
                    octet_length_column(expression)
                        .expect("OCTET_LENGTH column shape was checked above")
                        .clone(),
                ),
                ColumnarAggregateAccumulator::SumInt64(None),
            )
        }
        _ => return None,
    };
    Some(ColumnarAggregateProjection {
        output_name,
        kind,
        accumulator,
        null_fallback,
    })
}

fn octet_length_column(expression: &SqlExpression) -> Option<&SqlColumnRef> {
    let Expr {
        kind:
            ExprKind::Function {
                name,
                arguments,
                distinct: false,
                filter: None,
            },
        ..
    } = expression
    else {
        return None;
    };
    let [SqlFunctionArgument::Expression(Expr {
        kind: ExprKind::Column(column),
        ..
    })] = arguments.as_slice()
    else {
        return None;
    };
    (name == "octet_length").then_some(column)
}

fn unwrap_coalesce(expression: &SqlExpression) -> Option<(&SqlExpression, Option<Value>)> {
    let Expr {
        kind:
            ExprKind::Function {
                name,
                arguments,
                distinct: false,
                filter: None,
            },
        ..
    } = expression
    else {
        return Some((expression, None));
    };
    if name != "coalesce" {
        return Some((expression, None));
    }
    let [SqlFunctionArgument::Expression(aggregate), fallback @ ..] = arguments.as_slice() else {
        return None;
    };
    let mut null_fallback = None;
    for argument in fallback {
        let SqlFunctionArgument::Expression(Expr {
            kind: ExprKind::Value(SqlValue::Literal(value)),
            ..
        }) = argument
        else {
            return None;
        };
        if null_fallback.is_none() && value != &Value::Null {
            null_fallback = Some(value.clone());
        }
    }
    Some((aggregate, null_fallback))
}

fn base_column_position(
    column: &SqlColumnRef,
    base_schema: &RelationalTableSchema,
    base_table: &str,
    base_qualifier: &str,
) -> Option<usize> {
    if column
        .qualifier
        .as_deref()
        .is_some_and(|qualifier| qualifier != base_table && qualifier != base_qualifier)
    {
        return None;
    }
    base_schema.column_position(&column.name)
}

fn admitted_batch_rows(
    requested: usize,
    projections: &[ColumnarAggregateProjection],
    schema: &BindingSchema,
    byte_limit: usize,
) -> Option<usize> {
    let mut low = 1usize;
    let mut high = requested;
    let mut admitted = None;
    while low <= high {
        let candidate = low + (high - low) / 2;
        if estimated_batch_bytes(candidate, projections, schema) <= byte_limit {
            admitted = Some(candidate);
            low = candidate.saturating_add(1);
        } else {
            high = candidate.saturating_sub(1);
        }
    }
    admitted
}

fn estimated_batch_bytes(
    rows: usize,
    projections: &[ColumnarAggregateProjection],
    schema: &BindingSchema,
) -> usize {
    let schema_bytes = std::mem::size_of::<BindingSchema>()
        .saturating_add(
            schema
                .slots()
                .len()
                .saturating_mul(std::mem::size_of::<SlotDescriptor>()),
        )
        .saturating_add(
            schema
                .slots()
                .iter()
                .map(|slot| slot.name.len())
                .sum::<usize>(),
        );
    projections.iter().fold(
        schema_bytes
            .saturating_add(std::mem::size_of::<hawdb_executor::ColumnarBatch>())
            .saturating_add(projections.len().saturating_mul(std::mem::size_of::<
                std::sync::Arc<hawdb_executor::ColumnVector>,
            >())),
        |total, projection| {
            let values = match projection.kind {
                ColumnarAggregateKind::CountAll | ColumnarAggregateKind::CountColumn(_) => rows,
                ColumnarAggregateKind::SumInt64(_) | ColumnarAggregateKind::SumOctetLength(_) => {
                    rows.saturating_mul(std::mem::size_of::<i64>())
                }
            };
            let validity = match projection.kind {
                ColumnarAggregateKind::CountAll => 0,
                ColumnarAggregateKind::CountColumn(_)
                | ColumnarAggregateKind::SumInt64(_)
                | ColumnarAggregateKind::SumOctetLength(_) => rows
                    .div_ceil(u64::BITS as usize)
                    .saturating_mul(std::mem::size_of::<u64>()),
            };
            total
                .saturating_add(std::mem::size_of::<hawdb_executor::ColumnVector>())
                .saturating_add(values)
                .saturating_add(validity)
        },
    )
}

fn create_buffers(projections: &[ColumnarAggregateProjection], rows: usize) -> Vec<ColumnBuffer> {
    projections
        .iter()
        .map(|projection| match projection.kind {
            ColumnarAggregateKind::CountAll | ColumnarAggregateKind::CountColumn(_) => {
                ColumnBuffer::Bool {
                    values: Vec::with_capacity(rows),
                    validity: ValidityBuilder::with_capacity(rows),
                }
            }
            ColumnarAggregateKind::SumInt64(_) | ColumnarAggregateKind::SumOctetLength(_) => {
                ColumnBuffer::Int64 {
                    values: Vec::with_capacity(rows),
                    validity: ValidityBuilder::with_capacity(rows),
                }
            }
        })
        .collect()
}

#[cfg(test)]
mod tests;
