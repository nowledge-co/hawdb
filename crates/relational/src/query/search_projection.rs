// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Read-only SQL over the Search generation pinned by an embedded snapshot.

use crate::{predicate::BoundStreamingPredicate, query_value::bind_bound};
use hawdb_core::{HawDBError, Result, Value};
use hawdb_optimizer::relational_sargability::plan_text_key_probes;
use hawdb_sql::{
    bind_sql_value, prepare_postgres_sql, Expr, ExprKind, SelectProjection, SqlFunctionArgument,
    SqlOrderDirection, SqlStatement,
};
use hawdb_storage::relational::{
    RelationalColumnSchema, RelationalScalarType, RelationalTableSchema, RelationalValueRef,
};
use std::collections::{BTreeMap, BinaryHeap};

const TABLE: &str = "search_projection";
const ID: &str = "document_id";
const FIELDS: &[&str] = &[ID, "kind", "external_id", "source_id", "space_id"];

fn schema() -> RelationalTableSchema {
    RelationalTableSchema {
        name: TABLE.into(),
        columns: FIELDS
            .iter()
            .map(|name| RelationalColumnSchema {
                name: (*name).into(),
                scalar_type: RelationalScalarType::Text,
                nullable: *name != ID,
                default: None,
            })
            .collect(),
        primary_key: vec![ID.into()],
        unique_constraints: vec![],
        foreign_keys: vec![],
        indexes: vec![],
        materialized_view: None,
    }
}

/// Missing keys count as probes, not examined documents.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProjectionAccess {
    IdLookup { keys: usize },
    Scan,
}

#[derive(Debug)]
#[non_exhaustive]
pub struct ProjectionQueryReport {
    pub access: ProjectionAccess,
    pub examined: usize,
    /// Exact count after WHERE and before LIMIT, including for ID pages.
    pub matched: usize,
    /// Sorted qualified document IDs. Empty for COUNT(*).
    pub ids: Vec<String>,
}

fn unsupported() -> HawDBError {
    HawDBError::Semantic("expected SELECT count(*) or SELECT document_id FROM search_projection with ORDER BY document_id LIMIT for ID pages".into())
}

/// The provider retains the pin and charges reads. The executor only
/// borrows keys and metadata for the duration of each callback.
pub type ProjectionVisitor<'a> = dyn FnMut(&str, &BTreeMap<String, String>) -> Result<()> + 'a;

pub trait ProjectionSource {
    fn visit_all(&mut self, visitor: &mut ProjectionVisitor<'_>) -> Result<()>;
    fn visit_keys(&mut self, keys: &[String], visitor: &mut ProjectionVisitor<'_>) -> Result<()>;
}

pub fn execute(
    source: &mut impl ProjectionSource,
    sql: &str,
    params: &[Value],
    remaining: usize,
) -> Result<ProjectionQueryReport> {
    let prepared = prepare_postgres_sql(sql)?;
    let SqlStatement::Select(select) = prepared.statement else {
        return Err(unsupported());
    };
    if prepared.parameters.len() != params.len()
        || !select
            .from
            .as_ref()
            .is_some_and(|t| t.schema.is_none() && t.name == TABLE)
        || select.table_function.is_some()
        || select.from_alias.is_some()
        || select.distinct
        || !select.joins.is_empty()
        || select.subquery_predicate.is_some()
        || !select.group_by.is_empty()
        || select.having.is_some()
        || select.offset.is_some()
        || select.lock_strength.is_some()
    {
        return Err(unsupported());
    }
    let [SelectProjection::Expression {
        expression,
        alias: None,
    }] = select.projection.as_slice()
    else {
        return Err(unsupported());
    };
    let plain_id = |expr: &Expr| {
        expr.as_column()
            .is_some_and(|c| c.qualifier.is_none() && c.name == ID)
    };
    let limit = match (&expression.kind, select.order_by.as_slice()) {
        (
            ExprKind::Function {
                name,
                arguments,
                distinct: false,
                filter: None,
            },
            [],
        ) if name == "count"
            && matches!(arguments.as_slice(), [SqlFunctionArgument::Wildcard])
            && select.limit.is_none() =>
        {
            0
        }
        (_, [order])
            if plain_id(expression)
                && plain_id(&order.expression)
                && order.direction == SqlOrderDirection::Asc =>
        {
            usize::try_from(bind_bound(select.limit, params, "LIMIT")?.ok_or_else(unsupported)?)
                .map_err(|_| unsupported())?
        }
        _ => return Err(unsupported()),
    };
    let predicate = select
        .selection
        .as_ref()
        .map(|expr| BoundStreamingPredicate::bind(expr, params, &schema(), TABLE, TABLE))
        .transpose()?;
    let keys = select.selection.as_ref().and_then(|expr| {
        plan_text_key_probes(expr, ID, remaining, |value| {
            match bind_sql_value(value, params).ok()? {
                Value::String(id) => Some(id),
                _ => None,
            }
        })
    });
    let mut ids = BinaryHeap::<String>::new();
    let mut examined = 0;
    let mut matched = 0;
    let mut check = |id: &str, metadata: &BTreeMap<String, String>| {
        examined += 1;
        if let Some(pred) = &predicate
            && pred.truth_with(&|i| {
                Ok(if i == 0 {
                    RelationalValueRef::Text(id)
                } else {
                    metadata
                        .get(FIELDS[i])
                        .map_or(RelationalValueRef::Null, |v| RelationalValueRef::Text(v))
                })
            })? != Some(true)
        {
            return Ok(());
        }
        matched += 1;
        if ids.len() < limit {
            ids.push(id.to_owned());
        } else if let Some(mut largest) = ids.peek_mut()
            && id < largest.as_str()
        {
            *largest = id.to_owned();
        }
        Ok(())
    };
    let access = if let Some(keys) = keys {
        let keys: Vec<_> = keys.into_iter().collect();
        for batch in keys.chunks(512) {
            source.visit_keys(batch, &mut check)?;
        }
        ProjectionAccess::IdLookup { keys: keys.len() }
    } else {
        source.visit_all(&mut check)?;
        ProjectionAccess::Scan
    };
    Ok(ProjectionQueryReport {
        access,
        examined,
        matched,
        ids: ids.into_sorted_vec(),
    })
}
