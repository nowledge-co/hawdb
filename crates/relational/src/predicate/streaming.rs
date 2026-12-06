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

//! Bound single-relation qualification with caller-owned borrowed row values.

use std::collections::HashSet;

use super::{compare_row_fields, compare_value_refs, scalar::Scalar};
use crate::query_value::{bind_sql_value, value_to_relational};
use hawdb_core::{HawDBError, Result, Value};
use hawdb_executor::{QueryMemoryAccount, QueryMemoryLease};
use hawdb_sql::{ExprKind, SqlColumnRef, SqlComparisonOp, SqlLikeEscape, SqlPredicate};
use hawdb_storage::relational::{
    RelationalScalarType, RelationalTableSchema, RelationalValue, RelationalValueRef,
};

/// An internal, validated predicate plan. Row ownership remains with the caller.
pub struct BoundStreamingPredicate {
    root: StreamingPredicate,
}

impl BoundStreamingPredicate {
    /// Binds a streaming predicate without a memory account.
    ///
    /// Constant `IN` hash-set compilation is declined when no memory account is
    /// provided so validation-only callers do not allocate unaccounted sets.
    pub fn bind(
        predicate: &SqlPredicate,
        parameters: &[Value],
        schema: &RelationalTableSchema,
        table: &str,
        qualifier: &str,
    ) -> Result<Self> {
        Self::bind_with_memory_account(predicate, parameters, schema, table, qualifier, None)
    }

    /// Binds a streaming predicate, charging compiled constant `IN` hash sets
    /// (table capacity and retained payloads) to `memory_account` before
    /// allocation, or falling back to linear `IN` evaluation when admission is
    /// unavailable or refused.
    pub fn bind_with_memory_account(
        predicate: &SqlPredicate,
        parameters: &[Value],
        schema: &RelationalTableSchema,
        table: &str,
        qualifier: &str,
        memory_account: Option<&QueryMemoryAccount>,
    ) -> Result<Self> {
        StreamingPredicate::bind(
            predicate,
            parameters,
            schema,
            table,
            qualifier,
            memory_account,
        )
        .map(|root| Self { root })
    }

    pub fn truth_with<'a>(
        &'a self,
        resolve: &impl Fn(usize) -> Result<RelationalValueRef<'a>>,
    ) -> Result<Option<bool>> {
        self.root.truth(resolve)
    }
}

enum ConstInSet {
    BigInt(HashSet<i64>),
    Text(HashSet<String>),
    Bytea(HashSet<Vec<u8>>),
    Other(HashSet<RelationalValue>),
}

impl ConstInSet {
    fn contains(&self, value: RelationalValueRef<'_>) -> bool {
        match (self, value) {
            (Self::BigInt(set), RelationalValueRef::BigInt(v)) => set.contains(&v),
            (Self::Text(set), RelationalValueRef::Text(s)) => set.contains(s),
            (Self::Bytea(set), RelationalValueRef::Bytea(b)) => set.contains(b),
            (Self::Other(set), RelationalValueRef::Boolean(v)) => {
                set.contains(&RelationalValue::Boolean(v))
            }
            (Self::Other(set), RelationalValueRef::Uuid(v)) => {
                set.contains(&RelationalValue::Uuid(v))
            }
            (Self::Other(set), RelationalValueRef::Timestamp(v)) => {
                set.contains(&RelationalValue::Timestamp(v))
            }
            (Self::Other(set), RelationalValueRef::TimestampTz(v)) => {
                set.contains(&RelationalValue::TimestampTz(v))
            }
            _ => false,
        }
    }
}

enum StreamingPredicate {
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
    Compare {
        left: Scalar,
        op: SqlComparisonOp,
        right: Scalar,
    },
    RowCompare {
        left: Box<[Scalar]>,
        op: SqlComparisonOp,
        right: Box<[Scalar]>,
    },
    InList {
        left: Scalar,
        values: Box<[Scalar]>,
        negated: bool,
    },
    InConstSet {
        left: Scalar,
        values: ConstInSet,
        has_null: bool,
        negated: bool,
        _memory: QueryMemoryLease,
    },
    Like {
        left: usize,
        pattern: RelationalValue,
        case_insensitive: bool,
        negated: bool,
        escape: SqlLikeEscape,
    },
    IsNull {
        column: Scalar,
        negated: bool,
    },
}

impl StreamingPredicate {
    fn bind(
        predicate: &SqlPredicate,
        parameters: &[Value],
        schema: &RelationalTableSchema,
        table: &str,
        qualifier: &str,
        memory_account: Option<&QueryMemoryAccount>,
    ) -> Result<Self> {
        match &predicate.kind {
            ExprKind::And(left, right) => Ok(Self::And(
                Box::new(Self::bind(
                    left,
                    parameters,
                    schema,
                    table,
                    qualifier,
                    memory_account,
                )?),
                Box::new(Self::bind(
                    right,
                    parameters,
                    schema,
                    table,
                    qualifier,
                    memory_account,
                )?),
            )),
            ExprKind::Or(left, right) => Ok(Self::Or(
                Box::new(Self::bind(
                    left,
                    parameters,
                    schema,
                    table,
                    qualifier,
                    memory_account,
                )?),
                Box::new(Self::bind(
                    right,
                    parameters,
                    schema,
                    table,
                    qualifier,
                    memory_account,
                )?),
            )),
            ExprKind::Not(predicate) => Ok(Self::Not(Box::new(Self::bind(
                predicate,
                parameters,
                schema,
                table,
                qualifier,
                memory_account,
            )?))),
            ExprKind::Compare { left, op, right } => {
                let mut left = Scalar::bind(left, parameters, schema, table, qualifier)?;
                let mut right = Scalar::bind(right, parameters, schema, table, qualifier)?;
                right.coerce_comparison_literal(&left)?;
                left.coerce_comparison_literal(&right)?;
                validate_comparison(&left, &right, schema)?;
                Ok(Self::Compare {
                    left,
                    op: *op,
                    right,
                })
            }
            ExprKind::RowCompare { left, op, right } => {
                if left.len() != right.len() {
                    return Err(HawDBError::Semantic(
                        "row comparison requires the same number of fields on both sides"
                            .to_string(),
                    ));
                }
                let mut bound_left = Vec::with_capacity(left.len());
                let mut bound_right = Vec::with_capacity(right.len());
                for (left, right) in left.iter().zip(right) {
                    let mut left = Scalar::bind(left, parameters, schema, table, qualifier)?;
                    let mut right = Scalar::bind(right, parameters, schema, table, qualifier)?;
                    right.coerce_comparison_literal(&left)?;
                    left.coerce_comparison_literal(&right)?;
                    validate_comparison(&left, &right, schema)?;
                    bound_left.push(left);
                    bound_right.push(right);
                }
                Ok(Self::RowCompare {
                    left: bound_left.into_boxed_slice(),
                    op: *op,
                    right: bound_right.into_boxed_slice(),
                })
            }
            ExprKind::InList {
                left,
                values,
                negated,
            } => {
                let left = Scalar::bind(left, parameters, schema, table, qualifier)?;
                let mut values = values
                    .iter()
                    .map(|expression| {
                        let mut value =
                            Scalar::bind(expression, parameters, schema, table, qualifier)?;
                        value.coerce_comparison_literal(&left)?;
                        validate_comparison(&left, &value, schema)?;
                        Ok(value)
                    })
                    .collect::<Result<Box<[_]>>>()?;
                if let Some(in_set) =
                    try_build_const_in_set(&left, &mut values, *negated, memory_account)
                {
                    Ok(in_set)
                } else {
                    Ok(Self::InList {
                        left,
                        values,
                        negated: *negated,
                    })
                }
            }
            ExprKind::Like {
                left,
                pattern,
                case_insensitive,
                negated,
                escape,
            } => {
                let left = bind_streaming_column(left.require_column()?, schema, table, qualifier)?;
                if schema.columns[left].scalar_type != RelationalScalarType::Text {
                    return Err(HawDBError::Semantic(
                        "LIKE and ILIKE require a TEXT column".to_string(),
                    ));
                }
                let pattern =
                    value_to_relational(bind_sql_value(pattern.require_value()?, parameters)?)?;
                validate_value_type(schema, left, &pattern)?;
                Ok(Self::Like {
                    left,
                    pattern,
                    case_insensitive: *case_insensitive,
                    negated: *negated,
                    escape: *escape,
                })
            }
            ExprKind::IsNull {
                expression: column,
                negated,
            } => Ok(Self::IsNull {
                column: Scalar::bind(column, parameters, schema, table, qualifier)?,
                negated: *negated,
            }),
            _ => Err(HawDBError::Semantic(
                "unsupported streaming predicate expression".to_owned(),
            )),
        }
    }

    fn truth<'a>(
        &'a self,
        resolve: &impl Fn(usize) -> Result<RelationalValueRef<'a>>,
    ) -> Result<Option<bool>> {
        match self {
            Self::And(left, right) => match left.truth(resolve)? {
                Some(false) => Ok(Some(false)),
                Some(true) => right.truth(resolve),
                None => match right.truth(resolve)? {
                    Some(false) => Ok(Some(false)),
                    Some(true) | None => Ok(None),
                },
            },
            Self::Or(left, right) => match left.truth(resolve)? {
                Some(true) => Ok(Some(true)),
                Some(false) => right.truth(resolve),
                None => match right.truth(resolve)? {
                    Some(true) => Ok(Some(true)),
                    Some(false) | None => Ok(None),
                },
            },
            Self::Not(predicate) => predicate
                .truth(resolve)
                .map(|truth| truth.map(|value| !value)),
            Self::Compare { left, op, right } => {
                compare_value_refs(left.evaluate(resolve)?, right.evaluate(resolve)?, *op)
            }
            Self::RowCompare { left, op, right } => {
                compare_row_fields(left.len(), right.len(), *op, |index, field_op| {
                    compare_value_refs(
                        left[index].evaluate(resolve)?,
                        right[index].evaluate(resolve)?,
                        field_op,
                    )
                })
            }
            Self::InList {
                left,
                values,
                negated,
            } => {
                let left = left.evaluate(resolve)?;
                let mut has_unknown = false;
                for value in values {
                    match compare_value_refs(left, value.evaluate(resolve)?, SqlComparisonOp::Eq)? {
                        Some(true) => return Ok(Some(!*negated)),
                        None => has_unknown = true,
                        Some(false) => {}
                    }
                }
                Ok(if has_unknown { None } else { Some(*negated) })
            }
            Self::InConstSet {
                left,
                values,
                has_null,
                negated,
                _memory: _,
            } => {
                let left = left.evaluate(resolve)?;
                if matches!(left, RelationalValueRef::Overflow(_)) {
                    return Err(HawDBError::Execution(
                        "predicate comparison reached an overflow value without hydration"
                            .to_string(),
                    ));
                }
                if matches!(left, RelationalValueRef::Null) {
                    return Ok(None);
                }
                if values.contains(left) {
                    Ok(Some(!*negated))
                } else if *has_null {
                    Ok(None)
                } else {
                    Ok(Some(*negated))
                }
            }
            Self::Like {
                left,
                pattern,
                case_insensitive,
                negated,
                escape,
            } => match (resolve(*left)?, pattern.as_ref()) {
                (RelationalValueRef::Null, _) | (_, RelationalValueRef::Null) => Ok(None),
                (RelationalValueRef::Text(value), RelationalValueRef::Text(pattern)) => {
                    let matched =
                        hawdb_sql::sql_like_matches(value, pattern, *escape, *case_insensitive)?;
                    Ok(Some(matched != *negated))
                }
                (RelationalValueRef::Overflow(_), _) => Err(HawDBError::Execution(
                    "LIKE reached an overflow value without hydration".to_string(),
                )),
                _ => Err(HawDBError::Semantic(
                    "LIKE and ILIKE require TEXT values".to_string(),
                )),
            },
            Self::IsNull { column, negated } => Ok(Some(
                matches!(column.evaluate(resolve)?, RelationalValueRef::Null) != *negated,
            )),
        }
    }
}

fn hash_set_table_bytes<T>(len: usize) -> Option<usize> {
    if len == 0 {
        return Some(std::mem::size_of::<HashSet<T>>());
    }
    let buckets = len
        .checked_mul(8)?
        .div_ceil(7)
        .max(4)
        .checked_next_power_of_two()?;
    let item_bytes = buckets.checked_mul(std::mem::size_of::<T>())?;
    let ctrl_bytes = buckets.checked_add(16)?;
    std::mem::size_of::<HashSet<T>>()
        .checked_add(item_bytes)?
        .checked_add(ctrl_bytes)
}

fn try_build_const_in_set(
    left: &Scalar,
    values: &mut [Scalar],
    negated: bool,
    memory_account: Option<&QueryMemoryAccount>,
) -> Option<StreamingPredicate> {
    const IN_CONST_SET_THRESHOLD: usize = 8;
    let account = memory_account?;
    if values.len() <= IN_CONST_SET_THRESHOLD {
        return None;
    }
    let left_kind = left.kind().ok()??;
    // Only index exact-equality types where RelationalValue::Eq matches SQL Eq
    // without cross-numeric coercion (e.g. BigInt vs DoublePrecision/Decimal).
    let expected_type = match left_kind {
        hawdb_core::LogicalType::Int64
        | hawdb_core::LogicalType::Boolean
        | hawdb_core::LogicalType::String
        | hawdb_core::LogicalType::Text
        | hawdb_core::LogicalType::Binary
        | hawdb_core::LogicalType::Uuid
        | hawdb_core::LogicalType::LocalDateTime
        | hawdb_core::LogicalType::DateTime => left_kind,
        _ => return None,
    };
    let mut has_null = false;
    let mut non_null_count = 0usize;
    let mut payload_bytes = 0usize;
    for item in values.iter() {
        let Scalar::Value(value) = item else {
            return None;
        };
        match (expected_type, value) {
            (_, RelationalValue::Null) => has_null = true,
            (hawdb_core::LogicalType::Int64, RelationalValue::BigInt(_)) => {
                non_null_count = non_null_count.checked_add(1)?;
            }
            (
                hawdb_core::LogicalType::String | hawdb_core::LogicalType::Text,
                RelationalValue::Text(s),
            ) => {
                non_null_count = non_null_count.checked_add(1)?;
                payload_bytes = payload_bytes.checked_add(s.len())?;
            }
            (hawdb_core::LogicalType::Binary, RelationalValue::Bytea(b)) => {
                non_null_count = non_null_count.checked_add(1)?;
                payload_bytes = payload_bytes.checked_add(b.len())?;
            }
            (
                hawdb_core::LogicalType::Boolean
                | hawdb_core::LogicalType::Uuid
                | hawdb_core::LogicalType::LocalDateTime
                | hawdb_core::LogicalType::DateTime,
                other,
            ) => {
                if matches!(other, RelationalValue::Overflow(_))
                    || other.logical_type() != Some(expected_type)
                {
                    return None;
                }
                non_null_count = non_null_count.checked_add(1)?;
                payload_bytes = payload_bytes.checked_add(other.estimated_payload_bytes())?;
            }
            _ => return None,
        }
    }
    let table_bytes = match expected_type {
        hawdb_core::LogicalType::Int64 => hash_set_table_bytes::<i64>(non_null_count)?,
        hawdb_core::LogicalType::String | hawdb_core::LogicalType::Text => {
            hash_set_table_bytes::<String>(non_null_count)?
        }
        hawdb_core::LogicalType::Binary => hash_set_table_bytes::<Vec<u8>>(non_null_count)?,
        _ => hash_set_table_bytes::<RelationalValue>(non_null_count)?,
    };
    let total_bytes = table_bytes.checked_add(payload_bytes)?;
    let memory = account.reserve(total_bytes).ok()?;
    let const_set = match expected_type {
        hawdb_core::LogicalType::Int64 => {
            let mut set = HashSet::with_capacity(non_null_count);
            for item in values.iter() {
                if let Scalar::Value(RelationalValue::BigInt(v)) = item {
                    set.insert(*v);
                }
            }
            ConstInSet::BigInt(set)
        }
        hawdb_core::LogicalType::String | hawdb_core::LogicalType::Text => {
            let mut set = HashSet::with_capacity(non_null_count);
            for item in values.iter_mut() {
                if let Scalar::Value(RelationalValue::Text(s)) = item {
                    set.insert(std::mem::take(s));
                }
            }
            ConstInSet::Text(set)
        }
        hawdb_core::LogicalType::Binary => {
            let mut set = HashSet::with_capacity(non_null_count);
            for item in values.iter_mut() {
                if let Scalar::Value(RelationalValue::Bytea(b)) = item {
                    set.insert(std::mem::take(b));
                }
            }
            ConstInSet::Bytea(set)
        }
        _ => {
            let mut set = HashSet::with_capacity(non_null_count);
            for item in values.iter_mut() {
                if let Scalar::Value(other) = item
                    && !matches!(other, RelationalValue::Null)
                {
                    set.insert(std::mem::replace(other, RelationalValue::Null));
                }
            }
            ConstInSet::Other(set)
        }
    };
    Some(StreamingPredicate::InConstSet {
        left: left.clone(),
        values: const_set,
        has_null,
        negated,
        _memory: memory,
    })
}

pub fn bind_streaming_column(
    column: &SqlColumnRef,
    schema: &RelationalTableSchema,
    table: &str,
    qualifier: &str,
) -> Result<usize> {
    if column
        .qualifier
        .as_deref()
        .is_some_and(|candidate| candidate != qualifier && candidate != table)
    {
        return Err(HawDBError::Semantic(format!(
            "column {} is unknown or ambiguous",
            column.name
        )));
    }
    schema.column_position(&column.name).ok_or_else(|| {
        HawDBError::Semantic(format!("column {} is unknown or ambiguous", column.name))
    })
}

fn validate_value_type(
    schema: &RelationalTableSchema,
    ordinal: usize,
    value: &RelationalValue,
) -> Result<()> {
    if value.scalar_type().is_some_and(|scalar_type| {
        !schema.columns[ordinal]
            .scalar_type
            .value_type_matches(Some(scalar_type))
    }) {
        return Err(HawDBError::Semantic(format!(
            "relational comparison on {} has an incompatible scalar type",
            schema.columns[ordinal].name
        )));
    }
    Ok(())
}

fn validate_comparison(
    left: &Scalar,
    right: &Scalar,
    schema: &RelationalTableSchema,
) -> Result<()> {
    left.validate_comparison(right).map_err(|error| {
        if !matches!(error, HawDBError::Semantic(_)) {
            return error;
        }
        match (left, right) {
            (Scalar::Column(left, _), Scalar::Column(right, _)) => HawDBError::Semantic(format!(
                "relational comparison between {} and {} has incompatible scalar types",
                schema.columns[*left].name, schema.columns[*right].name
            )),
            (Scalar::Column(left, _), _) => HawDBError::Semantic(format!(
                "relational comparison on {} has an incompatible scalar type",
                schema.columns[*left].name
            )),
            _ => error,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_sql::SqlStatement;
    use hawdb_storage::relational::RelationalColumnSchema;

    fn test_schema() -> RelationalTableSchema {
        RelationalTableSchema {
            materialized_view: None,
            name: "items".into(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "tag".into(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "blob".into(),
                    scalar_type: RelationalScalarType::Bytea,
                    nullable: true,
                    default: None,
                },
            ],
            primary_key: vec!["id".into()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        }
    }

    fn parse_predicate(where_clause: &str) -> SqlPredicate {
        let prepared =
            hawdb_sql::prepare_postgres_sql(&format!("SELECT id FROM items WHERE {where_clause}"))
                .unwrap();
        let SqlStatement::Select(select) = prepared.statement else {
            panic!("expected SELECT");
        };
        select.selection.expect("predicate")
    }

    #[test]
    fn bound_in_const_set_matches_three_valued_sql_logic() {
        use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
        use std::num::NonZeroUsize;

        let schema = test_schema();
        let budget = NonZeroUsize::new(64 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::BlockingState, "const in set", budget);

        let predicate =
            parse_predicate("id IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, NULL)");
        let bound = BoundStreamingPredicate::bind_with_memory_account(
            &predicate,
            &[],
            &schema,
            "items",
            "items",
            Some(&account),
        )
        .expect("bind IN list");
        assert!(matches!(bound.root, StreamingPredicate::InConstSet { .. }));
        assert!(ledger.snapshot().used_bytes > 0);

        assert_eq!(
            bound
                .truth_with(&|_| Ok(RelationalValueRef::BigInt(10)))
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            bound
                .truth_with(&|_| Ok(RelationalValueRef::BigInt(99)))
                .unwrap(),
            None
        );
        assert_eq!(
            bound.truth_with(&|_| Ok(RelationalValueRef::Null)).unwrap(),
            None
        );
        drop(bound);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        let negated = parse_predicate(
            "id NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, NULL)",
        );
        let bound_neg = BoundStreamingPredicate::bind_with_memory_account(
            &negated,
            &[],
            &schema,
            "items",
            "items",
            Some(&account),
        )
        .expect("bind NOT IN list");
        assert!(matches!(
            bound_neg.root,
            StreamingPredicate::InConstSet { .. }
        ));
        assert_eq!(
            bound_neg
                .truth_with(&|_| Ok(RelationalValueRef::BigInt(10)))
                .unwrap(),
            Some(false)
        );
        assert_eq!(
            bound_neg
                .truth_with(&|_| Ok(RelationalValueRef::BigInt(99)))
                .unwrap(),
            None
        );
        drop(bound_neg);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn bound_in_const_set_declines_without_account_or_under_small_budget_for_variable_width_lists()
    {
        use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
        use std::num::NonZeroUsize;

        let schema = test_schema();
        let text_params: Vec<Value> = (0..16)
            .map(|i| Value::String(format!("tag-{i:02}-{}", "a".repeat(256))))
            .collect();
        let bytea_params: Vec<Value> = (0..16)
            .map(|i| Value::Binary(vec![(i as u8).wrapping_add(1); 256]))
            .collect();
        let placeholders = (1..=16)
            .map(|i| format!("${i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let text_in = parse_predicate(&format!("tag IN ({placeholders}, NULL)"));
        let text_not_in = parse_predicate(&format!("tag NOT IN ({placeholders}, NULL)"));
        let text_not_in_no_null = parse_predicate(&format!("tag NOT IN ({placeholders})"));
        let bytea_in = parse_predicate(&format!("blob IN ({placeholders}, NULL)"));
        let bytea_not_in = parse_predicate(&format!("blob NOT IN ({placeholders}, NULL)"));
        let bytea_not_in_no_null = parse_predicate(&format!("blob NOT IN ({placeholders})"));

        let small_budget = NonZeroUsize::new(512).unwrap();
        let ample_budget = NonZeroUsize::new(64 * 1024).unwrap();

        // Text variable-width list: unbudgeted, small-budget fallback, and admitted set.
        let hit_text = format!("tag-05-{}", "a".repeat(256));
        let miss_text = format!("miss-{}", "b".repeat(256));
        for (mode, use_small) in [("none", false), ("small", true), ("ample", false)] {
            let ledger = QueryMemoryLedger::new(if use_small {
                small_budget
            } else {
                ample_budget
            });
            let account = (mode != "none").then(|| {
                ledger.account(
                    QueryMemoryClass::BlockingState,
                    "text in",
                    if use_small {
                        small_budget
                    } else {
                        ample_budget
                    },
                )
            });
            let bound_in = BoundStreamingPredicate::bind_with_memory_account(
                &text_in,
                &text_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            let bound_not_in = BoundStreamingPredicate::bind_with_memory_account(
                &text_not_in,
                &text_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            let bound_not_in_no_null = BoundStreamingPredicate::bind_with_memory_account(
                &text_not_in_no_null,
                &text_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            if mode == "ample" {
                assert!(matches!(
                    bound_in.root,
                    StreamingPredicate::InConstSet { .. }
                ));
                assert!(ledger.snapshot().used_bytes >= 16 * 256);
            } else {
                assert!(matches!(bound_in.root, StreamingPredicate::InList { .. }));
                assert!(matches!(
                    bound_not_in.root,
                    StreamingPredicate::InList { .. }
                ));
                assert_eq!(ledger.snapshot().used_bytes, 0);
                assert_eq!(ledger.snapshot().peak_bytes, 0);
            }
            assert_eq!(
                bound_in
                    .truth_with(&|_| Ok(RelationalValueRef::Text(&hit_text)))
                    .unwrap(),
                Some(true)
            );
            assert_eq!(
                bound_in
                    .truth_with(&|_| Ok(RelationalValueRef::Text(&miss_text)))
                    .unwrap(),
                None
            );
            assert_eq!(
                bound_in
                    .truth_with(&|_| Ok(RelationalValueRef::Null))
                    .unwrap(),
                None
            );
            assert_eq!(
                bound_not_in
                    .truth_with(&|_| Ok(RelationalValueRef::Text(&hit_text)))
                    .unwrap(),
                Some(false)
            );
            assert_eq!(
                bound_not_in
                    .truth_with(&|_| Ok(RelationalValueRef::Text(&miss_text)))
                    .unwrap(),
                None
            );
            assert_eq!(
                bound_not_in_no_null
                    .truth_with(&|_| Ok(RelationalValueRef::Text(&miss_text)))
                    .unwrap(),
                Some(true)
            );
            assert_eq!(
                bound_not_in_no_null
                    .truth_with(&|_| Ok(RelationalValueRef::Null))
                    .unwrap(),
                None
            );
            drop(bound_in);
            drop(bound_not_in);
            drop(bound_not_in_no_null);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }

        // Bytea variable-width list: unbudgeted, small-budget fallback, and admitted set.
        let hit_bytea = vec![6u8; 256];
        let miss_bytea = vec![250u8; 256];
        for (mode, use_small) in [("none", false), ("small", true), ("ample", false)] {
            let ledger = QueryMemoryLedger::new(if use_small {
                small_budget
            } else {
                ample_budget
            });
            let account = (mode != "none").then(|| {
                ledger.account(
                    QueryMemoryClass::BlockingState,
                    "bytea in",
                    if use_small {
                        small_budget
                    } else {
                        ample_budget
                    },
                )
            });
            let bound_in = BoundStreamingPredicate::bind_with_memory_account(
                &bytea_in,
                &bytea_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            let bound_not_in = BoundStreamingPredicate::bind_with_memory_account(
                &bytea_not_in,
                &bytea_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            let bound_not_in_no_null = BoundStreamingPredicate::bind_with_memory_account(
                &bytea_not_in_no_null,
                &bytea_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            if mode == "ample" {
                assert!(matches!(
                    bound_in.root,
                    StreamingPredicate::InConstSet { .. }
                ));
                assert!(ledger.snapshot().used_bytes >= 16 * 256);
            } else {
                assert!(matches!(bound_in.root, StreamingPredicate::InList { .. }));
                assert_eq!(ledger.snapshot().used_bytes, 0);
                assert_eq!(ledger.snapshot().peak_bytes, 0);
            }
            assert_eq!(
                bound_in
                    .truth_with(&|_| Ok(RelationalValueRef::Bytea(&hit_bytea)))
                    .unwrap(),
                Some(true)
            );
            assert_eq!(
                bound_in
                    .truth_with(&|_| Ok(RelationalValueRef::Bytea(&miss_bytea)))
                    .unwrap(),
                None
            );
            assert_eq!(
                bound_not_in
                    .truth_with(&|_| Ok(RelationalValueRef::Bytea(&hit_bytea)))
                    .unwrap(),
                Some(false)
            );
            assert_eq!(
                bound_not_in
                    .truth_with(&|_| Ok(RelationalValueRef::Bytea(&miss_bytea)))
                    .unwrap(),
                None
            );
            assert_eq!(
                bound_not_in_no_null
                    .truth_with(&|_| Ok(RelationalValueRef::Bytea(&miss_bytea)))
                    .unwrap(),
                Some(true)
            );
            drop(bound_in);
            drop(bound_not_in);
            drop(bound_not_in_no_null);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }
}
