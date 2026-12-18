// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Read-only SQL over the Search generation pinned by an embedded snapshot.

use super::*;
use hawdb_relational::{predicate::BoundStreamingPredicate, query_value::bind_bound};
use hawdb_sql::{
    bind_sql_value, prepare_postgres_sql, Expr, ExprKind, SelectProjection, SqlComparisonOp,
    SqlFunctionArgument, SqlOrderDirection, SqlStatement,
};
use hawdb_storage::relational::{
    RelationalColumnSchema, RelationalScalarType, RelationalTableSchema, RelationalValueRef,
};
use std::collections::{BTreeSet, BinaryHeap};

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

// Either conjunct bounds every match. Never restrict a disjunction by
// one arm. Only compare the physical primary key with exact text values.
fn required_ids(expr: &Expr, params: &[Value]) -> Option<BTreeSet<String>> {
    let is_id = |e: &Expr| e.as_column().is_some_and(|c| c.name == ID);
    let text = |e: &Expr| match bind_sql_value(e.as_value()?, params).ok()? {
        Value::String(s) => Some(s),
        _ => None,
    };
    match &expr.kind {
        ExprKind::And(a, b) => match (required_ids(a, params), required_ids(b, params)) {
            (Some(x), Some(y)) => Some(if x.len() <= y.len() { x } else { y }),
            (x, y) => x.or(y),
        },
        ExprKind::Compare {
            left,
            op: SqlComparisonOp::Eq,
            right,
        } if is_id(left) => Some(BTreeSet::from([text(right)?])),
        ExprKind::Compare {
            left,
            op: SqlComparisonOp::Eq,
            right,
        } if is_id(right) => Some(BTreeSet::from([text(left)?])),
        ExprKind::InList {
            left,
            values,
            negated: false,
        } if is_id(left) => values.iter().map(text).collect(),
        _ => None,
    }
}

fn unsupported() -> HawDBError {
    HawDBError::Semantic("expected SELECT count(*) or SELECT document_id FROM search_projection with ORDER BY document_id LIMIT for ID pages".into())
}

impl EmbeddedReadSnapshot<'_> {
    /// Execute a bounded COUNT(*) or ascending document_id page against the
    /// pinned Search projection. WHERE uses the relational streaming binder.
    /// Columns are document_id (qualified), kind, external_id, source_id and
    /// space_id (raw nullable text metadata). No join or mutation is accepted.
    /// The scratch cap applies to scans. Lookups use existing hydration limits.
    /// Both charge examined documents to the same cumulative snapshot budget.
    pub fn query_projection_sql(
        &mut self,
        sql: &str,
        params: &[Value],
        max_encoded_record_bytes: usize,
    ) -> Result<ProjectionQueryReport> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let remaining = self.statement_row_budget(self.budget.max_rows)?;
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
        let keys = select
            .selection
            .as_ref()
            .and_then(|expr| required_ids(expr, params));
        let mut ids = BinaryHeap::<String>::new();
        let mut examined = 0;
        let mut matched = 0;
        let mut check = |doc: &SearchDocument| {
            examined += 1;
            if let Some(pred) = &predicate
                && pred.truth_with(&|i| {
                    Ok(if i == 0 {
                        RelationalValueRef::Text(&doc.id)
                    } else {
                        doc.metadata
                            .get(FIELDS[i])
                            .map_or(RelationalValueRef::Null, |v| RelationalValueRef::Text(v))
                    })
                })? != Some(true)
            {
                return Ok(());
            }
            matched += 1;
            if ids.len() < limit {
                ids.push(doc.id.clone());
            } else if let Some(mut largest) = ids.peek_mut()
                && doc.id < *largest
            {
                *largest = doc.id.clone();
            }
            Ok(())
        };
        // Sparse IN lists can name more keys than the snapshot can probe.
        // A complete scan may still fit when the projection itself is small.
        let access = if let Some(keys) = keys.filter(|keys| keys.len() <= remaining) {
            let count = keys.len();
            let mut keys = keys.into_iter();
            loop {
                let batch: Vec<_> = keys.by_ref().take(512).collect();
                let lookup = self.lookup_search_projection_documents(&batch)?;
                for doc in &lookup.documents {
                    self.task_context
                        .checkpoint()
                        .map_err(HawDBError::RuntimeTaskStopped)?;
                    check(doc)?;
                }
                if keys.len() == 0 {
                    break;
                }
            }
            ProjectionAccess::IdLookup { keys: count }
        } else {
            self.visit_search_projection(max_encoded_record_bytes, check)?;
            ProjectionAccess::Scan
        };
        Ok(ProjectionQueryReport {
            access,
            examined,
            matched,
            ids: ids.into_sorted_vec(),
        })
    }
}
