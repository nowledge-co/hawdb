// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Necessary typed leading equalities bound primary and secondary index domains
//! independently of the physical access path.
use super::*;
use hawdb_storage::version::{
    relational_index_prefix_read_key, relational_index_prefix_read_key_bytes, PrimaryPrefixScope,
};

pub(super) fn prefix_key(
    select: &SelectStatement,
    schema: &RelationalTableSchema,
    parameters: &[Value],
    state: &hawdb_storage::relational::RelationalState,
) -> Result<Option<VersionKey>> {
    // Exact row dependencies have already taken precedence. Keep joins on
    // their existing collector: their predicates have multiple binding scopes.
    let mut metadata = 0usize;
    let primary = if select.joins.is_empty()
        && select.table_function.is_none()
        && select.subquery_predicate.is_none()
        && (2..=MAX_KEY_COLUMNS).contains(&schema.primary_key.len())
    {
        let values = leading_values(
            select,
            schema,
            parameters,
            "",
            &schema.primary_key,
            &mut metadata,
        )?;
        if values.len() < schema.primary_key.len()
            && relational_index_prefix_read_key_bytes(&schema.name, "", values.iter()).is_some()
        {
            let prefix = RelationalKey(values);
            let scope = primary_scope(select, schema, &prefix, state);
            let key = VersionKey::ReadRelationalPrimaryPrefix {
                table: schema.name.clone(),
                prefix,
                scope,
            };
            if scope != PrimaryPrefixScope::Rows {
                return Ok(Some(key));
            }
            Some(key)
        } else {
            None
        }
    } else {
        None
    };
    // Prefer an existing secondary index for a payload read when available.
    let mut descriptors = 0;
    for index in &schema.indexes {
        descriptors += 1;
        metadata = metadata
            .saturating_add(index.name.len())
            .saturating_add(std::mem::size_of_val(index));
        if descriptors > 1024 || metadata > MAX_INPUT_BYTES {
            return Ok(None);
        }
        // A key prefix does not describe the whole logical key domain of a
        // partial index. Until dependency extraction proves that the query
        // predicate implies the index predicate, retain the table-level read
        // stamp so changes to excluded rows cannot escape validation.
        if index.predicate.is_some() {
            continue;
        }
        if index.columns.is_empty() || index.columns.len() > MAX_KEY_COLUMNS {
            continue;
        }
        let values = leading_values(
            select,
            schema,
            parameters,
            &index.name,
            &index.columns,
            &mut metadata,
        )?;
        // Unique indexes omit rows with any NULL component. An unconstrained
        // nullable suffix would therefore make their membership incomplete.
        if !schema.index_prefix_covers_matches(&index.columns, values.len(), index.unique) {
            continue;
        }
        if let Some(key) =
            relational_index_prefix_read_key(&schema.name, &index.name, values.iter())
        {
            return Ok(Some(key));
        }
    }
    Ok(primary)
}

fn leading_values(
    select: &SelectStatement,
    schema: &RelationalTableSchema,
    parameters: &[Value],
    index_name: &str,
    columns: &[String],
    metadata: &mut usize,
) -> Result<Vec<RelationalValue>> {
    let mut values = Vec::new();
    let mut bytes = std::mem::size_of::<VersionKey>()
        .saturating_add(schema.name.len())
        .saturating_add(index_name.len());
    for name in columns {
        *metadata = metadata
            .saturating_add(name.len())
            .saturating_add(std::mem::size_of::<String>());
        if *metadata > MAX_INPUT_BYTES {
            return Ok(Vec::new());
        }
        let Some(value) = select
            .selection
            .as_ref()
            .and_then(|p| necessary_equality(p, select, name))
        else {
            break;
        };
        let value = match value {
            SqlValue::Literal(value) => value,
            SqlValue::Expression(_) => break,
            SqlValue::Parameter(position) => {
                parameters.get(position.saturating_sub(1)).ok_or_else(|| {
                    HawDBError::Semantic(format!("missing PostgreSQL parameter ${position}"))
                })?
            }
        };
        bytes = bytes
            .saturating_add(scalar_bytes(value)?)
            .saturating_add(std::mem::size_of::<RelationalValue>());
        if bytes > MAX_KEY_BYTES {
            break;
        }
        let position = schema
            .column_position(name)
            .ok_or_else(|| refusal("invalid index schema"))?;
        let scalar_type = schema.columns[position].scalar_type;
        let value = value_to_relational_as(value.clone(), scalar_type)?;
        if matches!(
            value,
            RelationalValue::Null
                | RelationalValue::DoublePrecision(_)
                | RelationalValue::Overflow(_)
        ) {
            break;
        }
        if !scalar_type.same_value_domain(value.scalar_type()) {
            return Err(refusal("indexed comparison with incompatible scalar types"));
        }
        values.push(value);
    }

    Ok(values)
}

// With exactly one free BIGINT column, the first key in the private
// transaction view bounds the entire observable gap. Never use a key from
// the next prefix as an endpoint for an empty result.
fn primary_scope(
    select: &SelectStatement,
    schema: &RelationalTableSchema,
    prefix: &RelationalKey,
    state: &hawdb_storage::relational::RelationalState,
) -> PrimaryPrefixScope {
    use crate::sql::{SqlBound, SqlOrderDirection};
    use hawdb_storage::relational::RelationalScalarType;
    if select.limit.is_none() {
        return if key_only(select, schema, &schema.primary_key) {
            PrimaryPrefixScope::Membership
        } else {
            PrimaryPrefixScope::Rows
        };
    }
    let Some((last, leading)) = schema.primary_key.split_last() else {
        return PrimaryPrefixScope::Rows;
    };
    if !matches!(select.limit, Some(SqlBound::Literal(1)))
        || leading.len() != prefix.0.len()
        || !matches!(select.order_by.as_slice(), [item]
            if item.direction == SqlOrderDirection::Asc
                && item.expression.as_column().is_some_and(|c| c.name == *last))
        || !schema
            .column_position(last)
            .is_some_and(|i| schema.columns[i].scalar_type == RelationalScalarType::BigInt)
        || !key_only(select, schema, leading)
        || !state.materialized_rows_resident()
    {
        return PrimaryPrefixScope::Rows;
    }
    match state.first_primary_key_after(&schema.name, Some(prefix)) {
        Ok(Some(key)) if key.0.starts_with(&prefix.0) => match key.0.last() {
            Some(RelationalValue::BigInt(first)) if key.0.len() == schema.primary_key.len() => {
                PrimaryPrefixScope::ThroughFirst(*first)
            }
            _ => PrimaryPrefixScope::Rows,
        },
        Ok(_) => PrimaryPrefixScope::Membership,
        Err(_) => PrimaryPrefixScope::Rows,
    }
}

// Only direct key projections and ordering with simple key equality filters
// observe membership alone. Residual payload predicates, wildcard projections
// and more complex expressions keep the payload-sensitive dependency.
fn key_only(
    select: &SelectStatement,
    schema: &RelationalTableSchema,
    filter_columns: &[String],
) -> bool {
    use hawdb_storage::relational::RelationalScalarType;
    let key_column = |expr: &Expr| {
        expr.as_column().is_some_and(|column| {
            column.qualifier.is_none() && schema.primary_key.contains(&column.name)
        })
    };
    fn filter(expr: &Expr, key_column: &impl Fn(&Expr) -> bool) -> bool {
        match &expr.kind {
            ExprKind::And(a, b) => filter(a, key_column) && filter(b, key_column),
            ExprKind::Compare {
                left,
                op: SqlComparisonOp::Eq,
                right,
            } => {
                key_column(left)
                    && matches!(
                        right.as_value(),
                        Some(SqlValue::Literal(_) | SqlValue::Parameter(_))
                    )
            }
            _ => false,
        }
    }
    // Key equality must also imply identical projected representation.
    let stable_key = |name: &String| {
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
    };
    select.group_by.is_empty()
        && select.having.is_none()
        && select.lock_strength.is_none()
        && select.offset.is_none()
        && !select.distinct
        && select.selection.as_ref().is_some_and(|p| {
            filter(p, &|expr| {
                expr.as_column()
                    .is_some_and(|c| c.qualifier.is_none() && filter_columns.contains(&c.name))
            })
        })
        && select.projection.iter().all(|p| match p {
            SelectProjection::Expression {
                expression,
                alias: None,
            } => key_column(expression),
            _ => false,
        })
        && select
            .order_by
            .iter()
            .all(|item| key_column(&item.expression))
        && schema.primary_key.iter().all(stable_key)
}
