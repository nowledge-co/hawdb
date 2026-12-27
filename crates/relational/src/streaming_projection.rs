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

//! Borrowed-row streaming projection owned by the relational runtime.

use crate::predicate::{bind_multi_streaming_column, bind_streaming_column};
use crate::query_value::relational_ref_to_value;
use crate::row_runtime::RelationalReadRowRef;
use hawdb_core::{HawDBError, ReadBudgetResource, Result, Value};
use hawdb_executor::{QueryRowsBuilder, QuerySchema};
use hawdb_sql::{Expr, ExprKind, SelectProjection};
use hawdb_storage::relational::{RelationalTableSchema, RelationalValueRef};

#[doc(hidden)]
#[derive(Clone)]
pub struct BoundStreamingProjection {
    columns: Box<[BoundStreamingValue]>,
    schema: QuerySchema,
    row_name_bytes: usize,
}

#[derive(Clone, Copy)]
enum BoundStreamingValue {
    Column(usize, usize),
    OctetLength(usize, usize),
    UuidV7,
}

impl BoundStreamingProjection {
    pub fn bind(
        projection: &[SelectProjection],
        schema: &RelationalTableSchema,
        table: &str,
        qualifier: &str,
    ) -> Result<Self> {
        let initial_cap = projection
            .iter()
            .map(|item| match item {
                SelectProjection::Wildcard => schema.columns.len(),
                SelectProjection::Expression { .. } => 1,
            })
            .sum();
        let mut columns = Vec::with_capacity(initial_cap);
        let mut output_names = Vec::with_capacity(initial_cap);
        for item in projection {
            match item {
                SelectProjection::Wildcard => {
                    for (ordinal, column) in schema.columns.iter().enumerate() {
                        columns.push(BoundStreamingValue::Column(0, ordinal));
                        output_names.push(column.name.clone());
                    }
                }
                SelectProjection::Expression {
                    expression:
                        Expr {
                            kind: ExprKind::Column(name),
                            ..
                        },
                    alias,
                    ..
                } => {
                    columns.push(BoundStreamingValue::Column(
                        0,
                        bind_streaming_column(name, schema, table, qualifier)?,
                    ));
                    output_names.push(alias.clone().unwrap_or_else(|| name.name.clone()));
                }
                SelectProjection::Expression { expression, alias } => match expression {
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
                        let ordinal = bind_streaming_column(
                            argument.require_column()?,
                            schema,
                            table,
                            qualifier,
                        )?;
                        crate::query_value::validate_octet_length_type(Some(
                            schema.columns[ordinal].scalar_type.logical_type(),
                        ))?;
                        columns.push(BoundStreamingValue::OctetLength(0, ordinal));
                        output_names.push(alias.clone().unwrap_or_else(|| name.clone()));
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
                    } if name == "uuidv7" && arguments.is_empty() => {
                        columns.push(BoundStreamingValue::UuidV7);
                        output_names.push(alias.clone().unwrap_or_else(|| name.clone()));
                    }
                    _ => {
                        return Err(HawDBError::Semantic(
                            "non-aggregate relational projection expressions are not supported"
                                .to_string(),
                        ));
                    }
                },
            }
        }
        Self::finish_bind(columns, output_names)
    }

    pub fn bind_multi(
        projection: &[SelectProjection],
        relations: &[(&RelationalTableSchema, &str, &str)],
        wildcard_order: &[usize],
    ) -> Result<Self> {
        let initial_cap = projection
            .iter()
            .map(|item| match item {
                SelectProjection::Wildcard => wildcard_order
                    .iter()
                    .map(|&idx| relations[idx].0.columns.len())
                    .sum(),
                SelectProjection::Expression { .. } => 1,
            })
            .sum();
        let mut columns = Vec::with_capacity(initial_cap);
        let mut output_names = Vec::with_capacity(initial_cap);
        for item in projection {
            match item {
                SelectProjection::Wildcard => {
                    for &binding_idx in wildcard_order {
                        let schema = relations[binding_idx].0;
                        for (ordinal, column) in schema.columns.iter().enumerate() {
                            columns.push(BoundStreamingValue::Column(binding_idx, ordinal));
                            output_names.push(column.name.clone());
                        }
                    }
                }
                SelectProjection::Expression {
                    expression:
                        Expr {
                            kind: ExprKind::Column(name),
                            ..
                        },
                    alias,
                    ..
                } => {
                    let (binding_idx, ordinal, _) = bind_multi_streaming_column(name, relations)?;
                    columns.push(BoundStreamingValue::Column(binding_idx, ordinal));
                    output_names.push(alias.clone().unwrap_or_else(|| name.name.clone()));
                }
                SelectProjection::Expression { expression, alias } => match expression {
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
                        let (binding_idx, ordinal, scalar_type) =
                            bind_multi_streaming_column(argument.require_column()?, relations)?;
                        crate::query_value::validate_octet_length_type(Some(
                            scalar_type.logical_type(),
                        ))?;
                        columns.push(BoundStreamingValue::OctetLength(binding_idx, ordinal));
                        output_names.push(alias.clone().unwrap_or_else(|| name.clone()));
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
                    } if name == "uuidv7" && arguments.is_empty() => {
                        columns.push(BoundStreamingValue::UuidV7);
                        output_names.push(alias.clone().unwrap_or_else(|| name.clone()));
                    }
                    _ => {
                        return Err(HawDBError::Semantic(
                            "non-aggregate relational projection expressions are not supported"
                                .to_string(),
                        ));
                    }
                },
            }
        }
        Self::finish_bind(columns, output_names)
    }

    fn finish_bind(columns: Vec<BoundStreamingValue>, output_names: Vec<String>) -> Result<Self> {
        let duplicate = if output_names.len() <= 16 {
            output_names.iter().enumerate().find_map(|(idx, name)| {
                output_names[..idx]
                    .iter()
                    .any(|prev| prev == name)
                    .then_some(name)
            })
        } else {
            let mut names = std::collections::BTreeSet::new();
            output_names
                .iter()
                .find(|name| !names.insert(name.as_str()))
        };
        if let Some(duplicate) = duplicate {
            return Err(HawDBError::Semantic(format!(
                "relational projection contains duplicate output column {duplicate}"
            )));
        }
        let row_name_bytes = output_names
            .iter()
            .fold(0usize, |total, name| total.saturating_add(name.len()));
        let schema = QuerySchema::try_new(output_names)?;
        Ok(Self {
            columns: columns.into_boxed_slice(),
            schema,
            row_name_bytes,
        })
    }

    pub fn schema(&self) -> &QuerySchema {
        &self.schema
    }

    pub(crate) fn admit_copy(
        &self,
        row: RelationalReadRowRef<'_>,
        account: &hawdb_executor::QueryMemoryAccount,
    ) -> Result<hawdb_executor::QueryMemoryLease> {
        self.admit_copy_with(&|_, ordinal| row.value(ordinal), account)
    }

    pub(crate) fn admit_copy_with<'a>(
        &self,
        resolve: &impl Fn(usize, usize) -> Result<RelationalValueRef<'a>>,
        account: &hawdb_executor::QueryMemoryAccount,
    ) -> Result<hawdb_executor::QueryMemoryLease> {
        let bytes = self
            .columns
            .iter()
            .try_fold(self.row_name_bytes, |bytes, column| {
                let payload = match column {
                    BoundStreamingValue::Column(binding, ordinal) => {
                        resolve(*binding, *ordinal)?.estimated_payload_bytes()
                    }
                    BoundStreamingValue::UuidV7 => 16,
                    BoundStreamingValue::OctetLength(binding, ordinal) => {
                        crate::query_value::octet_length(resolve(*binding, *ordinal)?)?
                            .estimated_payload_bytes()
                    }
                };
                Ok::<_, HawDBError>(
                    bytes
                        .saturating_add(payload)
                        .saturating_add(std::mem::size_of::<Value>()),
                )
            })?;
        account.reserve(bytes.saturating_mul(2))
    }

    pub fn project_into(
        &self,
        row: RelationalReadRowRef<'_>,
        output: &mut QueryRowsBuilder,
        payload_bytes: &mut usize,
        max_payload_bytes: usize,
    ) -> Result<()> {
        self.project_into_with(
            &|_, ordinal| row.value(ordinal),
            output,
            payload_bytes,
            max_payload_bytes,
        )
    }

    pub fn project_into_with<'a>(
        &self,
        resolve: &impl Fn(usize, usize) -> Result<RelationalValueRef<'a>>,
        output: &mut QueryRowsBuilder,
        payload_bytes: &mut usize,
        max_payload_bytes: usize,
    ) -> Result<()> {
        let row_payload = self
            .columns
            .iter()
            .try_fold(self.row_name_bytes, |bytes, column| {
                let payload = match column {
                    BoundStreamingValue::Column(binding, ordinal) => {
                        resolve(*binding, *ordinal)?.estimated_payload_bytes()
                    }
                    BoundStreamingValue::UuidV7 => 16,
                    BoundStreamingValue::OctetLength(binding, ordinal) => {
                        crate::query_value::octet_length(resolve(*binding, *ordinal)?)?
                            .estimated_payload_bytes()
                    }
                };
                Ok::<_, HawDBError>(bytes.saturating_add(payload))
            })?;
        if payload_bytes.saturating_add(row_payload) > max_payload_bytes {
            return Err(HawDBError::read_budget_exceeded(
                ReadBudgetResource::PayloadBytes,
                max_payload_bytes,
                format!(
                    "relational SQL output exceeds max_output_payload_bytes {max_payload_bytes}"
                ),
            ));
        }
        let previous_payload_bytes = *payload_bytes;
        *payload_bytes = payload_bytes.saturating_add(self.row_name_bytes);
        let result = output.try_push_values(self.columns.iter().map(|column| {
            let value = match column {
                BoundStreamingValue::Column(binding, ordinal) => {
                    relational_ref_to_value(resolve(*binding, *ordinal)?)?
                }
                BoundStreamingValue::UuidV7 => Value::Uuid(hawdb_core::generate_uuidv7()?),
                BoundStreamingValue::OctetLength(binding, ordinal) => relational_ref_to_value(
                    crate::query_value::octet_length(resolve(*binding, *ordinal)?)?,
                )?,
            };
            *payload_bytes =
                payload_bytes.saturating_add(hawdb_executor::query_value_payload_bytes(&value));
            if *payload_bytes > max_payload_bytes {
                return Err(HawDBError::read_budget_exceeded(
                    ReadBudgetResource::PayloadBytes,
                    max_payload_bytes,
                    format!(
                    "relational SQL output exceeds max_output_payload_bytes {max_payload_bytes}"
                ),
                ));
            }
            Ok(value)
        }));
        if result.is_err() {
            *payload_bytes = previous_payload_bytes;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_executor::Row;
    use hawdb_sql::SqlStatement;
    use hawdb_storage::relational::{
        RelationalColumnSchema, RelationalKey, RelationalProjectedField, RelationalProjectedRow,
        RelationalScalarType, RelationalValue,
    };

    #[test]
    fn projection_uses_the_schema_once_for_borrowed_rows() {
        let projection = projection("SELECT id AS external_id, body FROM records");
        let projection = BoundStreamingProjection::bind(&projection, &schema(), "records", "r")
            .expect("bind streaming projection");
        let row = RelationalProjectedRow {
            primary_key: RelationalKey(vec![RelationalValue::Text("row-1".to_string())]),
            fields: vec![
                RelationalProjectedField {
                    ordinal: 0,
                    value: RelationalValue::Text("row-1".to_string()),
                },
                RelationalProjectedField {
                    ordinal: 1,
                    value: RelationalValue::Text("body".to_string()),
                },
            ],
        };
        let mut output = QueryRowsBuilder::with_schema(projection.schema().clone(), 1);
        let mut payload_bytes = 0;

        projection
            .project_into(
                RelationalReadRowRef::from_projected(&row),
                &mut output,
                &mut payload_bytes,
                usize::MAX,
            )
            .expect("project borrowed row");

        assert_eq!(
            output.finish().into_rows(),
            vec![Row::from([
                (
                    "external_id".to_string(),
                    Value::String("row-1".to_string())
                ),
                ("body".to_string(), Value::String("body".to_string())),
            ])]
        );
        assert_eq!(
            payload_bytes,
            "external_id".len() + "body".len() + "row-1".len() + "body".len()
        );
    }

    #[test]
    fn projection_rolls_back_the_payload_counter_when_the_output_budget_is_exceeded() {
        let projection = projection("SELECT id FROM records");
        let projection = BoundStreamingProjection::bind(&projection, &schema(), "records", "r")
            .expect("bind streaming projection");
        let row = RelationalProjectedRow {
            primary_key: RelationalKey(vec![RelationalValue::Text("row-1".to_string())]),
            fields: vec![RelationalProjectedField {
                ordinal: 0,
                value: RelationalValue::Text("row-1".to_string()),
            }],
        };
        let mut output = QueryRowsBuilder::with_schema(projection.schema().clone(), 1);
        let mut payload_bytes = 0;

        let error = projection
            .project_into(
                RelationalReadRowRef::from_projected(&row),
                &mut output,
                &mut payload_bytes,
                1,
            )
            .expect_err("payload cap must reject the row");

        assert_eq!(
            error,
            HawDBError::read_budget_exceeded(
                ReadBudgetResource::PayloadBytes,
                1,
                "relational SQL output exceeds max_output_payload_bytes 1"
            )
        );
        assert_eq!(payload_bytes, 0);
        assert!(output.finish().is_empty());
    }

    #[test]
    fn projection_rejects_duplicate_output_columns() {
        let projection = projection("SELECT id AS value, body AS value FROM records");

        let error = match BoundStreamingProjection::bind(&projection, &schema(), "records", "r") {
            Ok(_) => panic!("duplicate output columns must fail during binding"),
            Err(error) => error,
        };
        assert_eq!(
            error,
            HawDBError::Semantic(
                "relational projection contains duplicate output column value".to_string()
            )
        );
    }

    #[test]
    fn wide_projection_over_16_columns_rejects_duplicates() {
        let items = (0..17)
            .map(|i| {
                let alias = if i == 16 {
                    "c0".to_string()
                } else {
                    format!("c{i}")
                };
                format!("id AS {alias}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        let projection = projection(&format!("SELECT {items} FROM records"));
        let error = match BoundStreamingProjection::bind(&projection, &schema(), "records", "r") {
            Ok(_) => panic!("duplicate output column past inline threshold must fail"),
            Err(error) => error,
        };
        assert_eq!(
            error,
            HawDBError::Semantic(
                "relational projection contains duplicate output column c0".to_string()
            )
        );
    }

    fn projection(source: &str) -> Vec<SelectProjection> {
        let prepared = hawdb_sql::prepare_postgres_sql(source).expect("parse select");
        let SqlStatement::Select(select) = prepared.statement else {
            panic!("expected SELECT");
        };
        select.projection
    }

    fn schema() -> RelationalTableSchema {
        RelationalTableSchema {
            materialized_view: None,
            name: "records".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "body".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        }
    }
}
