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

//! Storage-neutral relational statement compilation and execution contracts.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

#[doc(hidden)]
pub mod aggregate;
mod append;
#[doc(hidden)]
pub mod columnar_aggregate;
#[doc(hidden)]
pub mod field_plan;
#[doc(hidden)]
pub mod index_access;
#[doc(hidden)]
pub mod index_runtime;
mod json_extract;
mod literal_coercion;
mod materialized_view;
mod read_profile;
#[doc(hidden)]
pub mod row_access;
mod statement;
mod subquery_scope;
#[doc(hidden)]
pub mod system_schema;

#[doc(hidden)]
pub mod predicate;
#[doc(hidden)]
pub mod query_value;

#[doc(hidden)]
pub mod explain;
#[doc(hidden)]
pub mod query_output;

#[doc(hidden)]
pub mod locator;

pub use append::{
    compile_append_explain_sql, compile_append_select_sql, compile_append_statement_sql,
    compile_prepared_append_explain_sql, compile_prepared_append_select_sql,
    compile_prepared_append_statement_sql, format_append_explain, project_append_rows,
    AppendExplainPlan, AppendSelectPlan,
};
pub use system_schema::{
    SchemaMigration, SchemaMigrationRegistry, SchemaMigrationReport, SchemaMigrationStatus,
    SystemSchemaMigration, SystemSchemaRegistry, SystemSchemaStatus, SystemSchemaUpgradeReport,
};

// These are internal ownership seams. Hosts continue to use the embedded facade.
#[doc(hidden)]
pub use query::text_search::SearchIndexScanEvidence;
#[doc(hidden)]
pub use read_profile::{
    ProfiledRelationalSqlQueryOutput, RelationalSqlIndexReadProfile, RelationalSqlReadProfile,
    RelationalSqlRowReadProfile,
};

// These are internal ownership seams. Hosts continue to use the embedded facade.
#[doc(hidden)]
pub use statement::{
    compile_prepared_data_modifying_cte_query, compile_prepared_relational_statement_bound,
    compile_prepared_relational_statement_cached,
    compile_prepared_relational_statement_with_result, compile_relational_statement_sql,
    compile_relational_statement_sql_with_result, materialize_data_modifying_ctes,
    CompiledBoundRelationalStatement, CompiledDataModifyingCteQuery, CompiledRelationalStatement,
    RelationalDataModifyingCte, RelationalReturningProjection,
};

#[doc(hidden)]
pub mod row_runtime;

#[doc(hidden)]
pub mod streaming_projection;

#[doc(hidden)]
pub mod physical_plan;

#[doc(hidden)]
pub mod query;

/// Internal marker for query paths that read only the materialized relational state.
/// Such paths never consult a caller-selected persistent row or index view.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct RelationalMaterializedReader;

impl index_runtime::RelationalIndexStoreReader for RelationalMaterializedReader {
    fn relational_index_probe_statistics(
        &self,
        _table: &str,
        _index: &str,
        _prefix_len: usize,
    ) -> Option<hawdb_storage::relational_index_view::RelationalIndexProbeStatistics> {
        None
    }

    fn visit_relational_index_read_view_prefix_entries(
        &self,
        _table: &str,
        _index: &str,
        _prefix: &hawdb_storage::relational::RelationalKey,
        _limits: hawdb_storage::relational::RelationalIndexReadLimits,
        _visit: impl FnMut(
            &hawdb_storage::relational::RelationalKey,
            &hawdb_storage::relational::RelationalKey,
        ) -> bool,
    ) -> Option<
        std::result::Result<
            hawdb_storage::relational_index_view::RelationalIndexReadViewReport,
            hawdb_storage::relational::RelationalIndexShadowError,
        >,
    > {
        None
    }

    fn visit_relational_index_read_view_prefix_entries_many(
        &self,
        _table: &str,
        _index: &str,
        _prefixes: &[hawdb_storage::relational::RelationalKey],
        _limits: hawdb_storage::relational::RelationalIndexReadLimits,
        _visit: impl FnMut(
            &hawdb_storage::relational::RelationalKey,
            &hawdb_storage::relational::RelationalKey,
        ) -> bool,
    ) -> Option<
        std::result::Result<
            hawdb_storage::relational_index_view::RelationalIndexReadViewReport,
            hawdb_storage::relational::RelationalIndexShadowError,
        >,
    > {
        None
    }

    fn visit_relational_index_read_view_range_entries(
        &self,
        _table: &str,
        _index: &str,
        _scan: &hawdb_storage::relational::RelationalIndexRangeScan,
        _limits: hawdb_storage::relational::RelationalIndexReadLimits,
        _visit: impl FnMut(
            &hawdb_storage::relational::RelationalKey,
            &hawdb_storage::relational::RelationalKey,
        ) -> bool,
    ) -> Option<
        std::result::Result<
            hawdb_storage::relational_index_view::RelationalIndexReadViewReport,
            hawdb_storage::relational::RelationalIndexShadowError,
        >,
    > {
        None
    }
}

impl row_runtime::RelationalRowStoreReader for RelationalMaterializedReader {
    type TransactionRows = ();

    fn open_relational_row_snapshot_reader(
        &self,
    ) -> hawdb_core::Result<Option<hawdb_storage::relational::RelationalRowPageSnapshotReader>>
    {
        Ok(None)
    }

    fn open_relational_transaction_row_snapshot_reader(
        &self,
        _rows: &Self::TransactionRows,
    ) -> hawdb_core::Result<hawdb_storage::relational::RelationalRowPageSnapshotReader> {
        Err(hawdb_core::HawDBError::Execution(
            "materialized relational reader does not expose transaction rows".to_string(),
        ))
    }
}

use hawdb_core::{HawDBError, Result, Value};
use hawdb_sql::{SqlColumnDefault, SqlColumnDefinition, SqlDataType, SqlValue};
use hawdb_storage::relational::{
    RelationalColumnDefault, RelationalColumnSchema, RelationalScalarType, RelationalValue,
};

#[doc(hidden)]
pub fn bind_relational_value(value: SqlValue, parameters: &[Value]) -> Result<RelationalValue> {
    query_value::value_to_relational(hawdb_expression::sql::bind_sql_value(&value, parameters)?)
}

#[doc(hidden)]
pub fn compile_column(column: SqlColumnDefinition) -> Result<RelationalColumnSchema> {
    let scalar_type = compile_data_type(column.data_type);
    let default = column
        .default
        .map(|default| match default {
            SqlColumnDefault::Literal(value) => {
                compile_schema_value(value, scalar_type).map(RelationalColumnDefault::Literal)
            }
            SqlColumnDefault::UuidV7 => Ok(RelationalColumnDefault::UuidV7),
            SqlColumnDefault::CurrentTimestamp(kind) => {
                Ok(RelationalColumnDefault::CurrentTimestamp(kind))
            }
            SqlColumnDefault::Identity(spec) => {
                if scalar_type != RelationalScalarType::BigInt {
                    return Err(HawDBError::Semantic(format!(
                        "identity column {} must be BIGINT",
                        column.name
                    )));
                }
                if column.nullable {
                    return Err(HawDBError::Semantic(format!(
                        "identity column {} must be NOT NULL",
                        column.name
                    )));
                }
                if spec.increment == 0 {
                    return Err(HawDBError::Semantic("INCREMENT must not be zero".into()));
                }
                if spec.increment > 0 && spec.start < 1 {
                    return Err(HawDBError::Semantic(format!(
                        "START value ({}) cannot be less than minimum value (1)",
                        spec.start
                    )));
                }
                if spec.increment < 0 && spec.start > -1 {
                    return Err(HawDBError::Semantic(format!(
                        "START value ({}) cannot be greater than maximum value (-1)",
                        spec.start
                    )));
                }
                Ok(RelationalColumnDefault::Identity(
                    hawdb_storage::relational::RelationalIdentitySpec {
                        always: spec.always,
                        start: spec.start,
                        increment: spec.increment,
                        next_value: Some(spec.start),
                    },
                ))
            }
        })
        .transpose()?;
    Ok(RelationalColumnSchema {
        name: column.name,
        scalar_type,
        nullable: column.nullable,
        default,
    })
}

fn compile_data_type(data_type: SqlDataType) -> RelationalScalarType {
    match data_type {
        SqlDataType::Boolean => RelationalScalarType::Boolean,
        SqlDataType::BigInt => RelationalScalarType::BigInt,
        SqlDataType::DoublePrecision => RelationalScalarType::DoublePrecision,
        SqlDataType::Decimal(kind) => RelationalScalarType::Decimal(kind),
        SqlDataType::Text => RelationalScalarType::Text,
        SqlDataType::Bytea => RelationalScalarType::Bytea,
        SqlDataType::Uuid => RelationalScalarType::Uuid,
        SqlDataType::Vector(dimension) => RelationalScalarType::Vector(dimension),
        SqlDataType::Timestamp(kind) if kind.zoned => {
            RelationalScalarType::TimestampTz(kind.precision)
        }
        SqlDataType::Timestamp(kind) => RelationalScalarType::Timestamp(kind.precision),
    }
}

fn compile_schema_value(
    value: SqlValue,
    scalar_type: RelationalScalarType,
) -> Result<RelationalValue> {
    let value = hawdb_expression::sql::bind_sql_value(&value, &[])?;
    // SQL string constants in a default acquire the declared column type at DDL
    // binding. Keep typed runtime parameters on their existing conversion path.
    let value = if let Value::String(text) = &value {
        let invalid = || HawDBError::Semantic(format!("invalid {scalar_type:?} default {text:?}"));
        match scalar_type {
            RelationalScalarType::BigInt => Value::Int(text.trim().parse().map_err(|_| invalid())?),
            RelationalScalarType::DoublePrecision => {
                Value::Float(text.trim().parse().map_err(|_| invalid())?)
            }
            RelationalScalarType::Decimal(_) => {
                Value::Decimal(text.trim().parse().map_err(|_| invalid())?)
            }
            RelationalScalarType::Boolean => {
                let text = text.trim().to_ascii_lowercase();
                let boolean = match text.as_str() {
                    "1" => true,
                    "0" => false,
                    _ if !text.is_empty()
                        && ["true", "yes", "on"]
                            .iter()
                            .any(|word| word.starts_with(&text))
                        && !"off".starts_with(&text) =>
                    {
                        true
                    }
                    _ if !text.is_empty()
                        && ["false", "no", "off"]
                            .iter()
                            .any(|word| word.starts_with(&text))
                        && !"on".starts_with(&text) =>
                    {
                        false
                    }
                    _ => return Err(invalid()),
                };
                Value::Bool(boolean)
            }
            _ => value,
        }
    } else {
        value
    };
    query_value::value_to_relational(value)
        .and_then(|value| coerce_relational_value(value, scalar_type))
}

fn insert_column_positions(
    names: &[String],
    rows: &[Vec<SqlValue>],
    table: &str,
    columns: &[RelationalColumnSchema],
) -> Result<Vec<usize>> {
    let arity = rows.first().map_or(0, Vec::len);
    if rows.is_empty()
        || rows.iter().any(|row| row.len() != arity)
        || (!names.is_empty() && names.len() != arity)
        || (names.is_empty() && arity > columns.len())
    {
        return Err(HawDBError::Semantic(format!(
            "INSERT VALUES arity does not match columns of table {table}"
        )));
    }
    if names.is_empty() {
        return Ok((0..arity).collect());
    }
    let mut seen_mask = 0u64;
    let mut seen = (columns.len() > 64).then(std::collections::BTreeSet::new);
    let mut positions = Vec::with_capacity(names.len());
    for name in names {
        let position = columns
            .iter()
            .position(|column| column.name == *name)
            .ok_or_else(|| HawDBError::Semantic(format!("table {table} has no column {name}")))?;
        let duplicate = if let Some(seen) = &mut seen {
            !seen.insert(position)
        } else {
            let bit = 1u64 << position;
            let exists = (seen_mask & bit) != 0;
            seen_mask |= bit;
            exists
        };
        if duplicate {
            return Err(HawDBError::Semantic(format!(
                "INSERT column {name} is specified more than once"
            )));
        }
        positions.push(position);
    }
    Ok(positions)
}

#[doc(hidden)]
pub fn coerce_relational_value(
    value: RelationalValue,
    scalar_type: RelationalScalarType,
) -> Result<RelationalValue> {
    match (scalar_type, value) {
        (RelationalScalarType::Decimal(kind), RelationalValue::BigInt(value)) => kind
            .coerce(value.into())
            .map(RelationalValue::Decimal)
            .map_err(|error| HawDBError::Semantic(error.to_string())),
        (RelationalScalarType::Decimal(kind), RelationalValue::Decimal(value)) => kind
            .coerce(value)
            .map(RelationalValue::Decimal)
            .map_err(|error| HawDBError::Semantic(error.to_string())),
        (RelationalScalarType::Decimal(_), RelationalValue::DoublePrecision(_)) => Err(
            HawDBError::Semantic("DOUBLE PRECISION assignment to Decimal requires CAST".into()),
        ),
        (RelationalScalarType::DoublePrecision, RelationalValue::Decimal(value)) => {
            hawdb_core::numeric::cast_numeric(
                hawdb_core::ValueRef::Decimal(value),
                hawdb_core::numeric::NumericType::DoublePrecision,
            )
            .and_then(query_value::value_to_relational)
        }
        (RelationalScalarType::BigInt, RelationalValue::Decimal(value)) => value
            .to_i64()
            .map(RelationalValue::BigInt)
            .map_err(|error| HawDBError::Semantic(error.to_string())),
        (RelationalScalarType::Uuid, RelationalValue::Text(value)) => {
            hawdb_core::Uuid::parse_str(&value)
                .map(RelationalValue::Uuid)
                .map_err(|_| HawDBError::Semantic(format!("invalid UUID value {value:?}")))
        }
        (RelationalScalarType::Uuid, RelationalValue::Uuid(value)) => {
            Ok(RelationalValue::Uuid(value))
        }
        (
            RelationalScalarType::Timestamp(precision)
            | RelationalScalarType::TimestampTz(precision),
            value @ (RelationalValue::Text(_)
            | RelationalValue::Timestamp(_)
            | RelationalValue::TimestampTz(_)),
        ) => {
            // Assignment parses text, converts between TIMESTAMP and
            // TIMESTAMPTZ through UTC and rounds to the declared precision.
            let kind = hawdb_core::sql_timestamp::TimestampType {
                zoned: matches!(scalar_type, RelationalScalarType::TimestampTz(_)),
                precision,
            };
            let micros = match value {
                RelationalValue::Text(text) => kind.convert(&Value::String(text))?,
                RelationalValue::Timestamp(micros) | RelationalValue::TimestampTz(micros) => {
                    Some(precision.round(micros.get())?)
                }
                _ => unreachable!("matched timestamp assignment operand"),
            }
            .expect("non-NULL timestamp assignment");
            Ok(if kind.zoned {
                RelationalValue::TimestampTz(micros.into())
            } else {
                RelationalValue::Timestamp(micros.into())
            })
        }
        (_, value) => Ok(value),
    }
}

#[doc(hidden)]
pub fn reject_non_public_schema(schema: Option<&str>) -> Result<()> {
    if matches!(schema, Some("system" | "information_schema" | "pg_catalog")) {
        return Err(HawDBError::Semantic(format!(
            "PostgreSQL compatibility catalog {} is read-only",
            schema.unwrap_or_default()
        )));
    }
    if schema.is_some_and(|schema| schema != "public") {
        return Err(HawDBError::Semantic(
            "relational content tables must use the public schema".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_storage::append_table::{AppendOrderMode, AppendState, AppendTableSchema};

    fn append_state() -> AppendState {
        let schema = AppendTableSchema {
            name: "events".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "tenant".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "sequence".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
            ],
            partition_key: vec!["tenant".to_string()],
            order_key: vec!["sequence".to_string()],
            order_mode: AppendOrderMode::CallerProvided,
        };
        AppendState::from_checkpoint(
            std::collections::BTreeMap::from([("events".to_string(), schema)]),
            std::collections::BTreeMap::new(),
        )
        .unwrap()
    }

    #[test]
    fn append_select_compiles_from_storage_neutral_sql_ir() {
        let state = append_state();

        let plan = compile_append_select_sql(
            "SELECT tenant, sequence FROM events WHERE tenant = 'a' ORDER BY sequence LIMIT 10",
            &[],
            &state,
            100,
        )
        .unwrap()
        .unwrap();

        assert_eq!(plan.table, "events");
        assert_eq!(plan.max_rows, 10);
        assert!(compile_append_select_sql(
            "SELECT tenant, sequence FROM events WHERE tenant = 'a' HAVING FALSE ORDER BY sequence LIMIT 10",
            &[], &state, 100,
        ).is_err());
    }

    #[test]
    fn prepared_append_mutations_rebind_parameters_and_table_routing() {
        use hawdb_storage::append_table::{AppendTransaction, AppendWrite};
        use hawdb_storage::relational::RelationalRow;

        let state = append_state();
        let prepared = hawdb_sql::prepare_postgres_sql(
            "INSERT INTO events (tenant, sequence) VALUES ($1, $2)",
        )
        .unwrap();
        for (tenant, sequence) in [("a", 1), ("b", 42)] {
            let parameters = [Value::String(tenant.into()), Value::Int(sequence)];
            let compiled = compile_prepared_append_statement_sql(&prepared, &parameters, &state)
                .unwrap()
                .unwrap();
            assert_eq!(
                compiled,
                AppendTransaction {
                    writes: vec![AppendWrite::Append {
                        table: "events".into(),
                        rows: vec![RelationalRow::new(vec![
                            RelationalValue::Text(tenant.into()),
                            RelationalValue::BigInt(sequence),
                        ])],
                    }],
                }
            );
            assert!(compile_prepared_append_statement_sql(
                &prepared,
                &parameters,
                &AppendState::default(),
            )
            .unwrap()
            .is_none());
        }
        for current in [&state, &AppendState::default()] {
            assert!(
                compile_prepared_append_statement_sql(&prepared, &[], current)
                    .unwrap_err()
                    .to_string()
                    .contains("requires 2 parameters")
            );
        }
    }

    #[test]
    fn prepared_append_reads_rebind_parameters_schema_and_limits() {
        let state = append_state();
        let sql = "SELECT tenant, sequence FROM events WHERE tenant = $1 AND sequence > $2 ORDER BY sequence LIMIT $3";
        let prepared = hawdb_sql::prepare_postgres_sql(sql).unwrap();
        let explain_sql = format!("EXPLAIN ANALYZE {sql}");
        let explain = hawdb_sql::prepare_postgres_sql(&explain_sql).unwrap();
        for (tenant, after, limit) in [("a", 1, 10), ("b", 42, 3)] {
            let parameters = [
                Value::String(tenant.into()),
                Value::Int(after),
                Value::Int(limit),
            ];
            let plan = compile_prepared_append_select_sql(&prepared, &parameters, &state, 10)
                .unwrap()
                .unwrap();
            assert_eq!(plan.partition.0, vec![RelationalValue::Text(tenant.into())]);
            assert_eq!(plan.after.unwrap().0, vec![RelationalValue::BigInt(after)]);
            assert_eq!(plan.max_rows, limit as usize);
            assert_eq!(
                compile_prepared_append_select_sql(&prepared, &parameters, &state, 10).unwrap(),
                compile_append_select_sql(sql, &parameters, &state, 10).unwrap(),
            );
            assert_eq!(
                compile_prepared_append_explain_sql(&explain, &parameters, &state, 10).unwrap(),
                compile_append_explain_sql(&explain_sql, &parameters, &state, 10).unwrap(),
            );
            // A cached template never caches append-table routing or bound keys.
            assert!(compile_prepared_append_select_sql(
                &prepared,
                &parameters,
                &AppendState::default(),
                10
            )
            .unwrap()
            .is_none());
        }
        for limit in [0, 11] {
            let parameters = [Value::String("a".into()), Value::Int(1), Value::Int(limit)];
            assert!(
                compile_prepared_append_select_sql(&prepared, &parameters, &state, 10).is_err()
            );
            assert!(
                compile_prepared_append_explain_sql(&explain, &parameters, &state, 10).is_err()
            );
        }
        // Parameter-count errors precede non-append fallthrough, as before.
        for state in [&state, &AppendState::default()] {
            assert!(
                compile_prepared_append_select_sql(&prepared, &[], state, 10)
                    .unwrap_err()
                    .to_string()
                    .contains("requires 3 parameters")
            );
            assert!(
                compile_prepared_append_explain_sql(&explain, &[], state, 10)
                    .unwrap_err()
                    .to_string()
                    .contains("requires 3 parameters")
            );
        }
        let constant = hawdb_sql::prepare_postgres_sql("SELECT 1").unwrap();
        assert!(
            compile_prepared_append_select_sql(&constant, &[], &state, 10)
                .unwrap()
                .is_none()
        );
    }
}

#[cfg(test)]
mod pgq_create_tests;
