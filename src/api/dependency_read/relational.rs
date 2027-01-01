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

//! Canonical SQL reads using existing row and declared-index identities.

use super::*;
use crate::sql::{
    Expr, ExprKind, SelectProjection, SelectStatement, SqlComparisonOp, SqlStatement, SqlValue,
};
use hawdb_relational::query_value::value_to_relational_as;
use hawdb_storage::relational::{RelationalKey, RelationalTableSchema, RelationalValue};

#[path = "relational/indexed.rs"]
mod indexed;
#[path = "relational/joined.rs"]
mod joined;

const MAX_INPUT_BYTES: usize = 64 * 1024;
const MAX_PARAMETERS: usize = 1024;
const MAX_TOKENS: usize = 4096;
const MAX_RECURSIVE_TOKENS: usize = 32;
const MAX_EXPRESSION_NODES: usize = 1024;
const MAX_EXPRESSION_DEPTH: usize = 64;
const MAX_KEY_COLUMNS: usize = 32;
const MAX_KEY_BYTES: usize = 4096;

pub(in crate::api) fn admit_transaction_input(text: &str, parameters: &[Value]) -> Result<()> {
    admit_input(text, parameters)?;
    crate::sql::admit_postgres_sql_syntax(text, MAX_INPUT_BYTES, MAX_TOKENS, MAX_RECURSIVE_TOKENS)
}

pub(in crate::api) fn admit_transaction_input_parameters_only(
    text: &str,
    parameters: &[Value],
) -> Result<()> {
    admit_input(text, parameters)
}

/// Capture from the transaction's current private relational view, without
/// re-executing the statement or replacing its ordinary query semantics.
pub(in crate::api) fn collect_transaction(
    text: &str,
    statement: &SqlStatement,
    parameters: &[Value],
    state: &hawdb_storage::relational::RelationalState,
    dependencies: &mut GraphReadDependencies,
) -> Result<()> {
    admit_input(text, parameters)?;
    let record = |dependencies: &mut GraphReadDependencies, key| {
        dependencies
            .record(key)
            .map_err(HawDBError::from_execution_error)
    };
    match statement {
        SqlStatement::Select(select) if let Some(search) = select.text_search() => {
            // BM25 statistics depend on every indexed document, and results
            // on the hydrated source rows. Index rows change only with source
            // rows, so the source table's domain covers both; an index name
            // that does not resolve keeps the database barrier.
            let index = match &search.index {
                crate::sql::SqlValue::Literal(Value::String(index)) => Some(index.as_str()),
                crate::sql::SqlValue::Parameter(position) => position
                    .checked_sub(1)
                    .and_then(|position| parameters.get(position))
                    .and_then(|value| match value {
                        Value::String(index) => Some(index.as_str()),
                        _ => None,
                    }),
                _ => None,
            };
            let source = index
                .and_then(|index| state.table_schema(index))
                .filter(|schema| schema.search_index().is_some())
                .and_then(|schema| schema.materialized_view.as_deref())
                .map(|definition| definition.source.clone());
            match source {
                Some(source) => {
                    record(dependencies, VersionKey::ReadRelationalTableDomain(source))?;
                    if select.joins.len() > MAX_KEY_COLUMNS {
                        return Err(refusal("unbounded joined text_search transaction SELECT"));
                    }
                    for join in &select.joins {
                        record(
                            dependencies,
                            VersionKey::ReadRelationalTableDomain(
                                transaction_schema(state, &join.table)?.name.clone(),
                            ),
                        )?;
                    }
                    Ok(())
                }
                None => record(dependencies, VersionKey::Database),
            }
        }
        SqlStatement::Select(select) => {
            qualify_expressions(select)?;
            let table = select
                .from
                .as_ref()
                .ok_or_else(|| refusal("FROM-less transaction SELECT"))?;
            transaction_schema(state, table)?;
            if system_sql::is_virtual_catalog_select(select) || select.joins.len() > MAX_KEY_COLUMNS
            {
                return Err(refusal("virtual or unbounded joined transaction SELECT"));
            }
            if !select.joins.is_empty() {
                // Private writes may change join keys. Complete table domains
                // cover both parent/child membership without querying a second
                // snapshot or guessing from the returned rows.
                for table in
                    std::iter::once(table).chain(select.joins.iter().map(|join| &join.table))
                {
                    record(
                        dependencies,
                        VersionKey::ReadRelationalTableDomain(
                            transaction_schema(state, table)?.name.clone(),
                        ),
                    )?;
                }
                return Ok(());
            }
            let schema = transaction_schema(state, table)?;
            let key = primary_key(select, schema, parameters)?;
            let key = if matches!(key, VersionKey::Database) {
                indexed::prefix_key(select, schema, parameters, state)?
                    .unwrap_or_else(|| VersionKey::ReadRelationalTableDomain(schema.name.clone()))
            } else {
                key
            };
            record(dependencies, key)
        }
        // Compound queries can read several lexical scopes, including CTE
        // definitions whose names shadow catalog tables. Retain a conservative
        // database dependency until every query-body scope can emit exact
        // table/range keys; this is broad but never misses a conflict.
        SqlStatement::Query(_) => record(dependencies, VersionKey::Database),
        SqlStatement::Insert(insert) | SqlStatement::InsertOverriding { insert, .. } => {
            let schema = transaction_schema(state, &insert.table)?;
            if schema.columns.iter().enumerate().any(|(index, column)| {
                matches!(
                    column.default,
                    Some(
                        hawdb_storage::relational::RelationalColumnDefault::UuidV7
                            | hawdb_storage::relational::RelationalColumnDefault::CurrentTimestamp(
                                _,
                            )
                            | hawdb_storage::relational::RelationalColumnDefault::Identity(_),
                    )
                ) && if insert.columns.is_empty() {
                    insert.rows.iter().any(|row| row.len() <= index)
                } else {
                    !insert.columns.contains(&column.name)
                }
            }) {
                return Err(refusal("unversioned generated UUID or clock default"));
            }
            let key = match statement {
                SqlStatement::Insert(_) => insert_point(schema, insert, parameters),
                _ => None,
            };
            record(
                dependencies,
                key.unwrap_or_else(|| VersionKey::ReadRelationalTableDomain(schema.name.clone())),
            )
        }
        SqlStatement::Update(statement) => {
            if let Some(predicate) = &statement.selection {
                qualify_expression(predicate, &mut 0, 0)?;
            }
            let schema = transaction_schema(state, &statement.table)?;
            let changes_key = statement
                .assignments
                .iter()
                .any(|assignment| schema.primary_key.contains(&assignment.column));
            record(
                dependencies,
                mutation_dependency(
                    schema,
                    statement.selection.as_ref().filter(|_| !changes_key),
                    true,
                    parameters,
                ),
            )
        }
        SqlStatement::Delete(statement) => {
            if let Some(predicate) = &statement.selection {
                qualify_expression(predicate, &mut 0, 0)?;
            }
            record(
                dependencies,
                mutation_dependency(
                    transaction_schema(state, &statement.table)?,
                    statement.selection.as_ref(),
                    false,
                    parameters,
                ),
            )
        }
        SqlStatement::CreateTable(_)
        | SqlStatement::DropTable(_)
        | SqlStatement::CreateMaterializedView(_)
        | SqlStatement::DropMaterializedView(_)
        | SqlStatement::CreateSearchIndex(_)
        | SqlStatement::DropSearchIndex(_)
        | SqlStatement::CreateIndex(_)
        | SqlStatement::DropIndex(_)
        | SqlStatement::AlterTableAddColumn(_)
        | SqlStatement::AlterTableRenameTable(_)
        | SqlStatement::AlterTableRenameColumn(_)
        | SqlStatement::AlterTableDropColumn(_) => record(dependencies, VersionKey::Database),
        SqlStatement::Explain(_) | SqlStatement::Branch(_) => {
            Err(refusal("noncanonical transaction statement"))
        }
    }
}

fn transaction_schema<'a>(
    state: &'a hawdb_storage::relational::RelationalState,
    table: &crate::sql::SqlTableName,
) -> Result<&'a RelationalTableSchema> {
    if table.name.len() > MAX_KEY_BYTES
        || table
            .schema
            .as_deref()
            .is_some_and(|schema| schema != "public")
    {
        return Err(refusal("noncanonical or unbounded transaction table"));
    }
    state
        .table_schema(&table.name)
        .filter(|schema| schema.columns.len() <= MAX_EXPRESSION_NODES)
        .ok_or_else(|| refusal("unknown or unbounded transaction schema"))
}

impl PreparedRead {
    /// Executes a bounded canonical SELECT. Necessary complete
    /// primary-key equalities use row stamps or qualified column stamps, including
    /// absent keys. Necessary leading equalities of declared indexes record
    /// complete prefix domains, including payload and empty-page changes.
    /// One aliased INNER JOIN to a complete parent primary key collects the
    /// child scope and parent point, including absent/filtered parents. A pinned
    /// child point query may read its join fields (at most one row / 4 KiB).
    /// Other qualified single-table reads retain a complete table domain,
    /// including empty scans and rows outside a selected page. Unsupported
    /// qualified JOIN scopes retain their existing whole-epoch fallback.
    /// Other joins, functions, catalogs, projection bindings and locking reads fail
    /// closed. Metadata admission bounds SQL plus scalar parameters to 64 KiB,
    /// 1024 parameters/expression nodes and 64 nested expression levels. A lexical
    /// preflight caps 4096 non-whitespace tokens and 32 conservative recursive
    /// tokens (keywords, operators and opening delimiters) before parsing,
    /// lowering or dropping a potentially deep upstream AST.
    pub fn query_sql_with_params(
        &mut self,
        sql: &str,
        parameters: &[Value],
    ) -> Result<QueryOutput> {
        let result = self.query_sql_inner(sql, parameters);
        self.failed |= result.is_err();
        result
    }

    fn query_sql_inner(&mut self, sql: &str, parameters: &[Value]) -> Result<QueryOutput> {
        admit_input(sql, parameters)?;
        crate::sql::admit_postgres_sql_syntax(
            sql,
            MAX_INPUT_BYTES,
            MAX_TOKENS,
            MAX_RECURSIVE_TOKENS,
        )?;
        if self.read.projection_relational.is_some() {
            return Err(refusal("projection-bound relational reads"));
        }
        let prepared = self.read.relational_plan_template_cache.prepare(sql)?;
        let SqlStatement::Select(select) = prepared.statement() else {
            return Err(refusal("non-SELECT statements"));
        };
        let Some(table) = &select.from else {
            return Err(refusal("FROM-less SELECT"));
        };
        if system_sql::is_virtual_catalog_select(select)
            || table
                .schema
                .as_deref()
                .is_some_and(|schema| schema != "public")
            || select.lock_strength.is_some()
        {
            return Err(refusal("catalog, join or locking SELECT"));
        }
        qualify_expressions(select)?;
        if !select.joins.is_empty() {
            for key in joined::keys(self, select, parameters)? {
                self.dependencies
                    .graph
                    .record(key)
                    .map_err(HawDBError::from_execution_error)?;
            }
            return self
                .read
                .query_sql_with_prepared_params(sql, parameters, prepared);
        }
        let schema = self
            .read
            .store
            .relational_state()
            .table_schema(&table.name)
            .ok_or_else(|| refusal("noncanonical or unknown relational table"))?;
        let key = primary_key(select, schema, parameters)?;
        let key = if matches!(key, VersionKey::Database) {
            indexed::prefix_key(
                select,
                schema,
                parameters,
                self.read.store.relational_state(),
            )?
            .unwrap_or_else(|| VersionKey::ReadRelationalTableDomain(schema.name.clone()))
        } else {
            key
        };
        self.dependencies
            .graph
            .record(key)
            .map_err(HawDBError::from_execution_error)?;
        self.read
            .query_sql_with_prepared_params(sql, parameters, prepared)
    }
}

fn refusal(shape: &str) -> HawDBError {
    HawDBError::Execution(format!(
        "prepared SQL dependency collector does not qualify {shape}"
    ))
}

fn scalar_bytes(value: &Value) -> Result<usize> {
    match value {
        Value::String(value) => Ok(value.len()),
        Value::Decimal(_) => Ok(17),
        Value::Binary(value) => Ok(value.len()),
        Value::Vector(value) => Ok(value.encoded().len()),
        Value::Null
        | Value::Bool(_)
        | Value::Int(_)
        | Value::Float(_)
        | Value::Uuid(_)
        | Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => Ok(16),
        Value::List(_) | Value::Map(_) => Err(refusal("compound SQL parameter values")),
    }
}

fn admit_input(sql: &str, parameters: &[Value]) -> Result<()> {
    if sql.len() > MAX_INPUT_BYTES || parameters.len() > MAX_PARAMETERS {
        return Err(refusal("SQL input exceeding metadata admission"));
    }
    let mut bytes = sql.len().saturating_add(
        parameters
            .len()
            .saturating_mul(std::mem::size_of::<Value>()),
    );
    for parameter in parameters {
        bytes = bytes.saturating_add(scalar_bytes(parameter)?);
        if bytes > MAX_INPUT_BYTES {
            return Err(refusal("SQL input exceeding metadata admission"));
        }
    }
    Ok(())
}

fn qualify_expressions(select: &SelectStatement) -> Result<()> {
    let mut nodes = 0usize;
    for projection in &select.projection {
        if let SelectProjection::Expression { expression, .. } = projection {
            qualify_expression(expression, &mut nodes, 0)?;
        }
    }
    for expression in select.joins.iter().map(|join| &join.on) {
        qualify_expression(expression, &mut nodes, 0)?;
    }
    for expression in select
        .selection
        .iter()
        .chain(select.having.iter())
        .chain(select.order_by.iter().map(|item| &item.expression))
    {
        qualify_expression(expression, &mut nodes, 0)?;
    }
    Ok(())
}

fn qualify_expression(expression: &Expr, nodes: &mut usize, depth: usize) -> Result<()> {
    *nodes = nodes.saturating_add(1);
    if *nodes > MAX_EXPRESSION_NODES || depth > MAX_EXPRESSION_DEPTH {
        return Err(refusal("expression exceeding metadata work admission"));
    }
    match &expression.kind {
        ExprKind::Value(SqlValue::Expression(expression)) => {
            qualify_expression(expression, nodes, depth + 1)
        }
        ExprKind::Column(_)
        | ExprKind::Value(_)
        | ExprKind::Default
        | ExprKind::CurrentTimestamp(_) => Ok(()),
        ExprKind::And(left, right)
        | ExprKind::Or(left, right)
        | ExprKind::Compare { left, right, .. }
        | ExprKind::Arithmetic { left, right, .. }
        | ExprKind::JsonExtract { left, right, .. }
        | ExprKind::Like {
            left,
            pattern: right,
            ..
        } => {
            qualify_expression(left, nodes, depth + 1)?;
            qualify_expression(right, nodes, depth + 1)
        }
        ExprKind::Not(expression)
        | ExprKind::IsNull { expression, .. }
        | ExprKind::Negate(expression)
        | ExprKind::Cast { expression, .. }
        | ExprKind::TimestampCast { expression, .. } => {
            qualify_expression(expression, nodes, depth + 1)
        }
        ExprKind::InList { left, values, .. } => {
            qualify_expression(left, nodes, depth + 1)?;
            for value in values {
                qualify_expression(value, nodes, depth + 1)?;
            }
            Ok(())
        }
        ExprKind::Window {
            arguments, window, ..
        } => {
            for arg in arguments {
                qualify_expression(arg, nodes, depth + 1)?;
            }
            for expr in &window.partition_by {
                qualify_expression(expr, nodes, depth + 1)?;
            }
            for item in &window.order_by {
                qualify_expression(&item.expression, nodes, depth + 1)?;
            }
            Ok(())
        }
        ExprKind::RowCompare { left, right, .. } => {
            for expression in left.iter().chain(right) {
                qualify_expression(expression, nodes, depth + 1)?;
            }
            Ok(())
        }
        ExprKind::Function { .. } => Err(refusal("function expressions")),
    }
}

fn primary_key(
    select: &SelectStatement,
    schema: &RelationalTableSchema,
    parameters: &[Value],
) -> Result<VersionKey> {
    let point = primary_dependency(schema, parameters, false, |name| {
        select
            .selection
            .as_ref()
            .and_then(|p| necessary_equality(p, select, name))
    })?;
    Ok(projected_column(select, schema, &point).unwrap_or(point))
}

// Only a bare equality and a direct projection observe no other payload.
// Mutations retain full row dependencies even when reading a single field.
fn projected_column(
    select: &SelectStatement,
    schema: &RelationalTableSchema,
    point: &VersionKey,
) -> Option<VersionKey> {
    let VersionKey::RelationalRow { table, primary_key } = point else {
        return None;
    };
    let [RelationalValue::BigInt(key)] = primary_key.0.as_slice() else {
        return None;
    };
    let [SelectProjection::Expression {
        expression,
        alias: None,
    }] = select.projection.as_slice()
    else {
        return None;
    };
    if schema.columns.len() > hawdb_storage::version::MAX_POINT_COLUMNS
        || !matches!(
            select.selection.as_ref()?.kind,
            ExprKind::Compare {
                op: SqlComparisonOp::Eq,
                ..
            }
        )
        || select.distinct
        || select.from_alias.is_some()
        || select.table_function.is_some()
        || !select.joins.is_empty()
        || select.subquery_predicate.is_some()
        || !select.group_by.is_empty()
        || select.having.is_some()
        || !select.order_by.is_empty()
        || select.limit.is_some()
        || select.offset.is_some()
        || select.lock_strength.is_some()
    {
        return None;
    }
    let field = expression.as_column()?;
    if field.qualifier.is_some() || schema.primary_key.contains(&field.name) {
        return None;
    }
    let column = schema.column_position(&field.name)?;
    (schema.columns[column].scalar_type == hawdb_storage::relational::RelationalScalarType::BigInt)
        .then(|| VersionKey::ReadRelationalPointColumn {
            table: table.clone(),
            key: *key,
            column: Some(column),
        })
}

fn stable_primary_key(schema: &RelationalTableSchema) -> bool {
    use hawdb_storage::relational::RelationalScalarType;
    // Key equality must also imply identical projected representation.
    schema.primary_key.iter().all(|name| {
        schema.column_position(name).is_some_and(|i| {
            matches!(
                schema.columns[i].scalar_type,
                RelationalScalarType::Boolean
                    | RelationalScalarType::BigInt
                    | RelationalScalarType::Text
                    | RelationalScalarType::Bytea
                    | RelationalScalarType::Uuid
            )
        })
    })
}

// A plain VALUES insert checks absence at one complete primary key. Keep the
// table dependency for other constraints, generated values and conflict
// handlers, whose observations are not described by this point alone.
fn insert_point(
    schema: &RelationalTableSchema,
    insert: &crate::sql::InsertStatement,
    parameters: &[Value],
) -> Option<VersionKey> {
    let [row] = insert.rows.as_slice() else {
        return None;
    };
    if !(1..=MAX_KEY_COLUMNS).contains(&schema.primary_key.len())
        || insert.on_conflict.is_some()
        || !schema.unique_constraints.is_empty()
        || !schema.foreign_keys.is_empty()
        || schema.indexes.len() > 1024
        || schema.indexes.iter().any(|index| index.unique)
        || schema.materialized_view.is_some()
        || schema.columns.iter().any(|c| c.default.is_some())
        || !stable_primary_key(schema)
        || row.len() != schema.columns.len()
        || row.iter().any(|v| matches!(v, SqlValue::Expression(_)))
    {
        return None;
    }
    primary_dependency(schema, parameters, false, |name| {
        let position = if insert.columns.is_empty() {
            schema.column_position(name)?
        } else {
            insert.columns.iter().position(|column| column == name)?
        };
        row.get(position)
    })
    .ok()
    .filter(|key| matches!(key, VersionKey::RelationalRow { .. }))
}

// Equalities under AND bound the candidates even with residual filters.
// Protect the entire prefix, including missing rows and payload changes.
// Leave expression evaluation and errors to the mutation executor.
fn mutation_dependency(
    schema: &RelationalTableSchema,
    predicate: Option<&Expr>,
    allow_prefix: bool,
    parameters: &[Value],
) -> VersionKey {
    fn equality<'a>(expr: &'a Expr, name: &str) -> Option<&'a SqlValue> {
        match &expr.kind {
            ExprKind::And(left, right) => equality(left, name).or_else(|| equality(right, name)),
            ExprKind::Compare {
                left,
                op: SqlComparisonOp::Eq,
                right,
            } => {
                let column = left.as_column()?;
                (column.name == name && column.qualifier.is_none())
                    .then(|| right.as_value())
                    .flatten()
            }
            _ => None,
        }
    }
    match primary_dependency(schema, parameters, allow_prefix, |name| {
        equality(predicate?, name)
    }) {
        Ok(
            key @ (VersionKey::RelationalRow { .. }
            | VersionKey::ReadRelationalPrimaryPrefix { .. }),
        ) => key,
        _ => VersionKey::ReadRelationalTableDomain(schema.name.clone()),
    }
}

fn primary_dependency<'a>(
    schema: &RelationalTableSchema,
    parameters: &[Value],
    allow_prefix: bool,
    equality: impl Fn(&str) -> Option<&'a SqlValue>,
) -> Result<VersionKey> {
    if schema.primary_key.is_empty() || schema.primary_key.len() > MAX_KEY_COLUMNS {
        return Ok(VersionKey::Database);
    }
    let mut bytes = std::mem::size_of::<VersionKey>()
        .saturating_add(schema.name.len())
        .saturating_add(
            schema
                .primary_key
                .len()
                .saturating_mul(std::mem::size_of::<RelationalValue>()),
        );
    let mut values = Vec::new();
    for name in &schema.primary_key {
        let Some(value) = equality(name) else {
            if allow_prefix
                && hawdb_storage::version::relational_index_prefix_read_key_bytes(
                    &schema.name,
                    "",
                    values.iter(),
                )
                .is_some()
            {
                return Ok(VersionKey::ReadRelationalPrimaryPrefix {
                    table: schema.name.clone(),
                    prefix: RelationalKey(values),
                    scope: hawdb_storage::version::PrimaryPrefixScope::Rows,
                });
            }
            return Ok(VersionKey::Database);
        };
        let value = match value {
            SqlValue::Literal(value) => value,
            SqlValue::Expression(_) => return Ok(VersionKey::Database),
            SqlValue::Parameter(position) => {
                parameters.get(position.saturating_sub(1)).ok_or_else(|| {
                    HawDBError::Semantic(format!("missing PostgreSQL parameter ${position}"))
                })?
            }
        };
        bytes = bytes.saturating_add(scalar_bytes(value)?);
        if bytes > MAX_KEY_BYTES {
            return Ok(VersionKey::Database);
        }
        let column = schema
            .column_position(name)
            .ok_or_else(|| refusal("invalid primary-key schema"))?;
        let scalar_type = schema.columns[column].scalar_type;
        let value = value_to_relational_as(value.clone(), scalar_type)?;
        if matches!(value, RelationalValue::Null) {
            return Ok(VersionKey::Database);
        }
        if !scalar_type.same_value_domain(value.scalar_type()) {
            return Err(refusal(
                "primary-key comparison with incompatible scalar types",
            ));
        }
        values.push(value);
    }
    Ok(VersionKey::RelationalRow {
        table: std::sync::Arc::from(schema.name.as_str()),
        primary_key: RelationalKey(values),
    })
}

fn necessary_equality<'a>(
    expression: &'a Expr,
    select: &SelectStatement,
    name: &str,
) -> Option<&'a SqlValue> {
    match &expression.kind {
        ExprKind::And(left, right) => necessary_equality(left, select, name)
            .or_else(|| necessary_equality(right, select, name)),
        ExprKind::Compare {
            left,
            op: SqlComparisonOp::Eq,
            right,
        } => {
            let column = left.as_column()?;
            (column.name == name
                && (if select.joins.is_empty() {
                    column.qualifier.as_deref().is_none_or(|qualifier| {
                        qualifier == select.from_table().name
                            || Some(qualifier) == select.from_alias.as_deref()
                    })
                } else {
                    column.qualifier.as_deref() == select.from_alias.as_deref()
                }))
            .then(|| right.as_value())
            .flatten()
        }
        _ => None,
    }
}
