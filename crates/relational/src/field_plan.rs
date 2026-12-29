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

//! Storage-neutral SQL field planning and output-alias resolution.
//!
//! This internal ownership seam does not open stores, read rows, or hydrate values.

use crate::subquery_scope::{join_on_scope, CteScope, RelationColumns};
use hawdb_core::{HawDBError, Result};
use hawdb_sql::{
    Expr, ExprKind, SelectProjection, SelectStatement, SqlColumnRef, SqlCommonTableExpressionBody,
    SqlExpression, SqlFunctionArgument, SqlOrderItem, SqlPredicate, SqlQueryBody,
    SqlQueryStatement, SqlSubqueryPredicate,
};
use hawdb_storage::relational::{RelationalState, RelationalTableSchema};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Debug, Clone, Copy)]
pub enum RelationalOrderTarget<'a> {
    InputColumn(&'a SqlColumnRef),
    ProjectionColumn {
        column: &'a SqlColumnRef,
        alias: &'a str,
    },
    ProjectionExpression {
        expression: &'a SqlExpression,
        alias: &'a str,
    },
}

pub fn resolve_relational_order_target<'a>(
    select: &'a SelectStatement,
    item: &'a SqlOrderItem,
) -> Result<RelationalOrderTarget<'a>> {
    let column = item.expression.require_column()?;
    if column.qualifier.is_some() {
        return Ok(RelationalOrderTarget::InputColumn(column));
    }
    let mut aliases = select
        .projection
        .iter()
        .filter_map(|projection| match projection {
            SelectProjection::Expression {
                expression:
                    Expr {
                        kind: ExprKind::Column(name),
                        ..
                    },
                alias: Some(alias),
                ..
            } if alias == &column.name => Some(RelationalOrderTarget::ProjectionColumn {
                column: name,
                alias,
            }),
            SelectProjection::Expression {
                expression,
                alias: Some(alias),
            } if alias == &column.name => {
                Some(RelationalOrderTarget::ProjectionExpression { expression, alias })
            }
            SelectProjection::Wildcard | SelectProjection::Expression { .. } => None,
        });
    let Some(target) = aliases.next() else {
        return Ok(RelationalOrderTarget::InputColumn(column));
    };
    if aliases.next().is_some() {
        return Err(HawDBError::Semantic(format!(
            "ambiguous relational ORDER BY alias {}",
            column.name
        )));
    }
    Ok(target)
}

#[derive(Clone)]
pub struct RelationalFieldPlan {
    scan_fields: Arc<BTreeMap<String, Arc<[usize]>>>,
    scan_hydration_fields: Arc<BTreeMap<String, Arc<[usize]>>>,
    output_fields: Arc<BTreeMap<String, Arc<[usize]>>>,
    output_hydration_fields: Arc<BTreeMap<String, Arc<[usize]>>>,
}

impl RelationalFieldPlan {
    pub(crate) fn all_columns(table: &str, count: usize) -> Self {
        let fields: Arc<[usize]> = Arc::from_iter(0..count);
        let one = Arc::new(BTreeMap::from([(table.to_owned(), fields)]));
        Self::new(Arc::clone(&one), Arc::clone(&one), one)
    }

    pub(crate) fn apply_access_coverage(
        &self,
        access: &mut hawdb_optimizer::RelationalAccessPathDescriptor,
        table: &str,
        schema: &RelationalTableSchema,
    ) -> Result<()> {
        if access.kind == hawdb_optimizer::RelationalAccessPathKind::Index {
            let included_columns = schema
                .indexes
                .iter()
                .find(|index| index.name == access.name && index.columns == access.index_columns)
                .map_or(&[][..], |index| index.included_columns.as_slice());
            access.covering = self.index_covers_table_with_included(
                table,
                schema,
                &access.index_columns,
                included_columns,
            )?;
            access.requires_row_fetch = !access.covering;
        }
        Ok(())
    }

    fn new(
        scan_fields: Arc<BTreeMap<String, Arc<[usize]>>>,
        scan_hydration_fields: Arc<BTreeMap<String, Arc<[usize]>>>,
        output_fields: Arc<BTreeMap<String, Arc<[usize]>>>,
    ) -> Self {
        let output_hydration_fields = Arc::clone(&output_fields);
        Self {
            scan_fields,
            scan_hydration_fields,
            output_fields,
            output_hydration_fields,
        }
    }

    pub fn scan_fields(&self, table: &str) -> Result<&[usize]> {
        Self::fields(&self.scan_fields, table)
    }

    pub fn scan_hydration_fields(&self, table: &str) -> Result<&[usize]> {
        Self::fields(&self.scan_hydration_fields, table)
    }

    pub(crate) fn output_hydration_fields(&self, table: &str) -> Result<&[usize]> {
        Self::fields(&self.output_hydration_fields, table)
    }

    pub fn output_fields(&self, table: &str) -> Result<&[usize]> {
        Self::fields(&self.output_fields, table)
    }

    fn fields<'fields>(
        plan: &'fields BTreeMap<String, Arc<[usize]>>,
        table: &str,
    ) -> Result<&'fields [usize]> {
        plan.get(table).map(AsRef::as_ref).ok_or_else(|| {
            HawDBError::StorageIntegrity(format!(
                "relational query has no field plan for table {table}"
            ))
        })
    }

    pub fn uses_any_table(&self, tables: &BTreeSet<String>) -> bool {
        self.scan_fields.keys().any(|table| tables.contains(table))
    }

    pub fn index_covers_table(
        &self,
        table: &str,
        schema: &RelationalTableSchema,
        index_columns: &[String],
    ) -> Result<bool> {
        self.index_covers_table_with_included(table, schema, index_columns, &[])
    }

    pub fn index_covers_table_with_included(
        &self,
        table: &str,
        schema: &RelationalTableSchema,
        index_columns: &[String],
        included_columns: &[String],
    ) -> Result<bool> {
        let fields = self.scan_fields.get(table).ok_or_else(|| {
            HawDBError::StorageIntegrity(format!(
                "relational query has no field plan for table {table}"
            ))
        })?;
        let mut covered = BTreeSet::new();
        for column in index_columns
            .iter()
            .chain(included_columns)
            .chain(&schema.primary_key)
        {
            let Some(ordinal) = schema.column_position(column) else {
                return Ok(false);
            };
            covered.insert(ordinal);
        }
        Ok(fields.iter().all(|field| covered.contains(field)))
    }
}

pub fn plan_relational_field_plan(
    select: &SelectStatement,
    state: &RelationalState,
) -> Result<RelationalFieldPlan> {
    plan_relational_execution_field_plan(select, state, false)
}

/// Plans fields for the selected execution mode. Rows streamed in their
/// requested order are projected during the scan, so an ordered stream reads
/// its output fields instead of deferring them behind a sort.
pub fn plan_relational_execution_field_plan(
    select: &SelectStatement,
    state: &RelationalState,
    streams_ordered_rows: bool,
) -> Result<RelationalFieldPlan> {
    let has_aggregate =
        select.having.is_some() || select.projection.iter().any(projection_contains_aggregate);
    let output_fields = Arc::new(plan_requested_fields(select, state)?);
    let projects_before_order = order_by_uses_expression_alias(select)?;
    let defers_output_fields = (!select.order_by.is_empty()
        && !select.distinct
        && !has_aggregate
        && !projects_before_order)
        || has_aggregate
        || !select.group_by.is_empty();
    let shared_scan_output = !(defers_output_fields && !streams_ordered_rows);
    let scan_fields = if shared_scan_output {
        Arc::clone(&output_fields)
    } else {
        Arc::new(plan_scan_fields(select, state)?)
    };
    let has_metadata_candidate = select_has_metadata_only_candidate(select);
    let scan_hydration_fields = if has_metadata_candidate {
        Arc::new(plan_scan_hydration_fields(select, state, &scan_fields)?)
    } else {
        Arc::clone(&scan_fields)
    };
    let output_hydration_fields = if shared_scan_output {
        Arc::clone(&scan_hydration_fields)
    } else if has_metadata_candidate {
        Arc::new(plan_scan_hydration_fields(select, state, &output_fields)?)
    } else {
        Arc::clone(&output_fields)
    };
    Ok(RelationalFieldPlan {
        scan_fields,
        scan_hydration_fields,
        output_fields,
        output_hydration_fields,
    })
}

pub fn single_count_distinct_column(
    select: &SelectStatement,
) -> Option<(&SqlColumnRef, String, Option<&SqlPredicate>)> {
    let [SelectProjection::Expression { expression, alias }] = select.projection.as_slice() else {
        return None;
    };
    let Expr {
        kind:
            ExprKind::Function {
                name,
                arguments,
                distinct: true,
                filter,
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
    (name == "count"
        && select.having.is_none()
        && select.group_by.is_empty()
        && select.order_by.is_empty())
    .then(|| {
        (
            column,
            alias.clone().unwrap_or_else(|| "count".to_string()),
            filter.as_deref(),
        )
    })
}

pub fn projection_contains_aggregate(projection: &SelectProjection) -> bool {
    match projection {
        SelectProjection::Expression { expression, .. } => {
            expression_contains_aggregate(expression)
        }
        SelectProjection::Wildcard => false,
    }
}

pub fn order_by_uses_expression_alias(select: &SelectStatement) -> Result<bool> {
    select.order_by.iter().try_fold(false, |found, item| {
        Ok(found
            || matches!(
                resolve_relational_order_target(select, item)?,
                RelationalOrderTarget::ProjectionExpression { .. }
            ))
    })
}

fn expression_contains_aggregate(expression: &SqlExpression) -> bool {
    let mut aggregate = false;
    expression.visit(&mut |expression| {
        if let ExprKind::Function { name, .. } = &expression.kind {
            aggregate |= matches!(name.as_str(), "count" | "sum" | "min" | "max");
        }
    });
    aggregate
}

fn plan_requested_fields(
    select: &SelectStatement,
    state: &RelationalState,
) -> Result<BTreeMap<String, Arc<[usize]>>> {
    plan_fields(select, state, true)
}

fn plan_scan_fields(
    select: &SelectStatement,
    state: &RelationalState,
) -> Result<BTreeMap<String, Arc<[usize]>>> {
    plan_fields(select, state, false)
}

fn plan_scan_hydration_fields(
    select: &SelectStatement,
    state: &RelationalState,
    scan_fields: &BTreeMap<String, Arc<[usize]>>,
) -> Result<BTreeMap<String, Arc<[usize]>>> {
    let base_schema = state
        .table_schema(&select.from_table().name)
        .ok_or_else(|| {
            HawDBError::Semantic(format!(
                "unknown relational table {}",
                select.from_table().name
            ))
        })?;
    let mut bindings = Vec::with_capacity(select.joins.len() + 1);
    bindings.push(FieldBinding {
        table: &select.from_table().name,
        qualifier: select
            .from_alias
            .as_deref()
            .unwrap_or(&select.from_table().name),
        schema: base_schema,
    });
    for join in &select.joins {
        let schema = state.table_schema(&join.table.name).ok_or_else(|| {
            HawDBError::Semantic(format!("unknown relational table {}", join.table.name))
        })?;
        bindings.push(FieldBinding {
            table: &join.table.name,
            qualifier: join.alias.as_deref().unwrap_or(&join.table.name),
            schema,
        });
    }

    let mut metadata_columns = Vec::new();
    let mut value_columns = Vec::new();
    for projection in &select.projection {
        match projection {
            SelectProjection::Wildcard => {
                for binding in &bindings {
                    value_columns.extend(binding.schema.columns.iter().map(|column| {
                        SqlColumnRef {
                            qualifier: Some(binding.qualifier.to_string()),
                            name: column.name.clone(),
                        }
                    }));
                }
            }
            SelectProjection::Expression {
                expression:
                    Expr {
                        kind: ExprKind::Column(name),
                        ..
                    },
                ..
            } => value_columns.push(name.clone()),
            SelectProjection::Expression { expression, .. } => {
                collect_expression_hydration_columns(
                    expression,
                    &mut metadata_columns,
                    &mut value_columns,
                );
            }
        }
    }
    if let Some(having) = &select.having {
        collect_expression_hydration_columns(having, &mut metadata_columns, &mut value_columns);
    }
    let mut raw_references = Vec::new();
    if let Some(selection) = &select.selection {
        collect_expression_hydration_columns(selection, &mut metadata_columns, &mut value_columns);
    }
    if let Some(predicate) = &select.subquery_predicate {
        predicate.visit_scalar_expressions(&mut |expression| {
            collect_expression_hydration_columns(
                expression,
                &mut metadata_columns,
                &mut value_columns,
            );
        });
        collect_subquery_correlation_columns(predicate, &bindings, state, &mut value_columns)?;
    }
    for join in &select.joins {
        collect_expression_hydration_columns(&join.on, &mut metadata_columns, &mut value_columns);
    }
    raw_references.extend(select.group_by.iter());
    for item in &select.order_by {
        match resolve_relational_order_target(select, item)? {
            RelationalOrderTarget::InputColumn(column) => raw_references.push(column),
            RelationalOrderTarget::ProjectionColumn { column, .. } => {
                raw_references.push(column);
            }
            RelationalOrderTarget::ProjectionExpression { expression, .. } => {
                collect_expression_hydration_columns(
                    expression,
                    &mut metadata_columns,
                    &mut value_columns,
                )
            }
        }
    }
    value_columns.extend(raw_references.into_iter().cloned());

    let resolve = |column: &SqlColumnRef| {
        resolve_field_binding(column, &bindings)
            .map(|(table, ordinal)| (table.to_string(), ordinal))
    };
    let metadata_fields = metadata_columns
        .iter()
        .map(resolve)
        .collect::<Result<BTreeSet<_>>>()?;
    let value_fields = value_columns
        .iter()
        .map(resolve)
        .collect::<Result<BTreeSet<_>>>()?;
    let metadata_only = metadata_fields
        .difference(&value_fields)
        .cloned()
        .collect::<BTreeSet<_>>();

    Ok(scan_fields
        .iter()
        .map(|(table, fields)| {
            let hydration_fields = fields
                .iter()
                .copied()
                .filter(|ordinal| !metadata_only.contains(&(table.clone(), *ordinal)))
                .collect::<Vec<_>>();
            (table.clone(), Arc::from(hydration_fields))
        })
        .collect())
}

enum FieldSet {
    Inline(u64),
    Heap(BTreeSet<usize>),
}

impl FieldSet {
    fn for_column_count(count: usize) -> Self {
        if count <= u64::BITS as usize {
            Self::Inline(0)
        } else {
            Self::Heap(BTreeSet::new())
        }
    }

    fn insert(&mut self, ordinal: usize) {
        match self {
            Self::Inline(bits) => *bits |= 1u64 << ordinal,
            Self::Heap(set) => {
                set.insert(ordinal);
            }
        }
    }

    fn extend_range(&mut self, count: usize) {
        match self {
            Self::Inline(bits) => {
                if count == u64::BITS as usize {
                    *bits = u64::MAX;
                } else {
                    *bits |= (1u64 << count) - 1;
                }
            }
            Self::Heap(set) => set.extend(0..count),
        }
    }

    fn into_arc_slice(self) -> Arc<[usize]> {
        match self {
            Self::Inline(mut bits) => {
                let mut ordinals = [0usize; u64::BITS as usize];
                let mut len = 0;
                while bits != 0 {
                    ordinals[len] = bits.trailing_zeros() as usize;
                    len += 1;
                    bits &= bits - 1;
                }
                Arc::from(&ordinals[..len])
            }
            Self::Heap(set) => Arc::from_iter(set),
        }
    }
}

fn is_metadata_only_function_expr(expression: &SqlExpression) -> bool {
    matches!(
        expression,
        Expr {
            kind: ExprKind::Function {
                name,
                arguments,
                distinct: false,
                filter: None,
            },
            ..
        } if matches!(name.as_str(), "count" | "octet_length")
            && matches!(
                arguments.as_slice(),
                [SqlFunctionArgument::Expression(Expr {
                    kind: ExprKind::Column(_),
                    ..
                })]
            )
    )
}

fn expression_has_metadata_only_candidate(expression: &SqlExpression) -> bool {
    let mut found = false;
    expression.visit(&mut |node| {
        if !found && is_metadata_only_function_expr(node) {
            found = true;
        }
    });
    found
}

fn select_has_metadata_only_candidate(select: &SelectStatement) -> bool {
    for projection in &select.projection {
        if let SelectProjection::Expression { expression, .. } = projection
            && !matches!(expression.kind, ExprKind::Column(_))
            && expression_has_metadata_only_candidate(expression)
        {
            return true;
        }
    }
    if let Some(having) = &select.having
        && expression_has_metadata_only_candidate(having)
    {
        return true;
    }
    if let Some(selection) = &select.selection
        && expression_has_metadata_only_candidate(selection)
    {
        return true;
    }
    if let Some(predicate) = &select.subquery_predicate {
        let mut found = false;
        predicate.visit_scalar_expressions(&mut |expression| {
            if !found && expression_has_metadata_only_candidate(expression) {
                found = true;
            }
        });
        if found {
            return true;
        }
    }
    select
        .joins
        .iter()
        .any(|join| expression_has_metadata_only_candidate(&join.on))
}

fn plan_fields(
    select: &SelectStatement,
    state: &RelationalState,
    include_projection: bool,
) -> Result<BTreeMap<String, Arc<[usize]>>> {
    let base_schema = state
        .table_schema(&select.from_table().name)
        .ok_or_else(|| {
            HawDBError::Semantic(format!(
                "unknown relational table {}",
                select.from_table().name
            ))
        })?;
    let base_binding = FieldBinding {
        table: &select.from_table().name,
        qualifier: select
            .from_alias
            .as_deref()
            .unwrap_or(&select.from_table().name),
        schema: base_schema,
    };
    if select.joins.is_empty() {
        let bindings = [base_binding];
        let mut single_set = FieldSet::for_column_count(base_schema.columns.len());
        visit_select_field_ordinals(select, state, &bindings, include_projection, &mut |event| {
            match event {
                FieldEvent::Wildcard(binding) => {
                    single_set.extend_range(binding.schema.columns.len());
                }
                FieldEvent::Column(_, ordinal) => single_set.insert(ordinal),
            }
        })?;
        return Ok(BTreeMap::from([(
            select.from_table().name.clone(),
            single_set.into_arc_slice(),
        )]));
    }

    let mut bindings = Vec::with_capacity(select.joins.len() + 1);
    bindings.push(base_binding);
    for join in &select.joins {
        let schema = state.table_schema(&join.table.name).ok_or_else(|| {
            HawDBError::Semantic(format!("unknown relational table {}", join.table.name))
        })?;
        bindings.push(FieldBinding {
            table: &join.table.name,
            qualifier: join.alias.as_deref().unwrap_or(&join.table.name),
            schema,
        });
    }
    let mut planned: BTreeMap<&str, FieldSet> = BTreeMap::new();
    for binding in &bindings {
        planned
            .entry(binding.table)
            .or_insert_with(|| FieldSet::for_column_count(binding.schema.columns.len()));
    }
    visit_select_field_ordinals(select, state, &bindings, include_projection, &mut |event| {
        match event {
            FieldEvent::Wildcard(binding) => {
                planned
                    .get_mut(binding.table)
                    .expect("field plan contains every binding")
                    .extend_range(binding.schema.columns.len());
            }
            FieldEvent::Column(table, ordinal) => {
                planned
                    .get_mut(table)
                    .expect("resolved table has a field plan")
                    .insert(ordinal);
            }
        }
    })?;
    Ok(planned
        .into_iter()
        .map(|(table, fields)| (table.to_string(), fields.into_arc_slice()))
        .collect())
}

enum FieldEvent<'a> {
    Wildcard(&'a FieldBinding<'a>),
    Column(&'a str, usize),
}

fn record_expression_columns<'a>(
    expression: &SqlExpression,
    bindings: &'a [FieldBinding<'a>],
    on_event: &mut impl FnMut(FieldEvent<'a>),
) -> Result<()> {
    let mut error = None;
    expression.visit(&mut |node| {
        if error.is_none()
            && let Some(column) = node.as_column()
        {
            match resolve_field_binding(column, bindings) {
                Ok((table, ordinal)) => on_event(FieldEvent::Column(table, ordinal)),
                Err(err) => error = Some(err),
            }
        }
    });
    error.map_or(Ok(()), Err)
}

fn visit_select_field_ordinals<'a>(
    select: &'a SelectStatement,
    state: &RelationalState,
    bindings: &'a [FieldBinding<'a>],
    include_projection: bool,
    on_event: &mut impl FnMut(FieldEvent<'a>),
) -> Result<()> {
    if include_projection {
        for projection in &select.projection {
            match projection {
                SelectProjection::Wildcard => {
                    for binding in bindings {
                        on_event(FieldEvent::Wildcard(binding));
                    }
                }
                SelectProjection::Expression {
                    expression:
                        Expr {
                            kind: ExprKind::Column(name),
                            ..
                        },
                    ..
                } => {
                    let (table, ordinal) = resolve_field_binding(name, bindings)?;
                    on_event(FieldEvent::Column(table, ordinal));
                }
                SelectProjection::Expression { expression, .. } => {
                    record_expression_columns(expression, bindings, on_event)?;
                }
            }
        }
    } else {
        // A grouped aggregate can defer output-only columns until after the
        // blocking operator, but every aggregate input is still part of the
        // scan contract. Omitting it would make the row-page reader produce a
        // projection that the aggregate executor cannot evaluate.
        for projection in &select.projection {
            if let SelectProjection::Expression { expression, .. } = projection
                && (select.having.is_some() || expression_contains_aggregate(expression))
            {
                record_expression_columns(expression, bindings, on_event)?;
            }
        }
    }
    if let Some(selection) = &select.selection {
        record_expression_columns(selection, bindings, on_event)?;
    }
    if let Some(having) = &select.having {
        record_expression_columns(having, bindings, on_event)?;
    }
    for join in &select.joins {
        record_expression_columns(&join.on, bindings, on_event)?;
    }
    for column in &select.group_by {
        let (table, ordinal) = resolve_field_binding(column, bindings)?;
        on_event(FieldEvent::Column(table, ordinal));
    }
    for item in &select.order_by {
        match resolve_relational_order_target(select, item)? {
            RelationalOrderTarget::InputColumn(column) => {
                let (table, ordinal) = resolve_field_binding(column, bindings)?;
                on_event(FieldEvent::Column(table, ordinal));
            }
            RelationalOrderTarget::ProjectionColumn { column, .. } => {
                let (table, ordinal) = resolve_field_binding(column, bindings)?;
                on_event(FieldEvent::Column(table, ordinal));
            }
            RelationalOrderTarget::ProjectionExpression { expression, .. } => {
                record_expression_columns(expression, bindings, on_event)?;
            }
        }
    }
    if let Some(predicate) = &select.subquery_predicate {
        let mut subquery_columns = Vec::new();
        predicate.visit_scalar_expressions(&mut |expression| {
            expression.visit(&mut |expression| {
                if let ExprKind::Column(column) = &expression.kind {
                    subquery_columns.push(column.clone());
                }
            });
        });
        collect_subquery_correlation_columns(predicate, bindings, state, &mut subquery_columns)?;
        for column in &subquery_columns {
            let (table, ordinal) = resolve_field_binding(column, bindings)?;
            on_event(FieldEvent::Column(table, ordinal));
        }
    }
    Ok(())
}

fn collect_subquery_correlation_columns(
    predicate: &SqlSubqueryPredicate,
    outer: &[FieldBinding<'_>],
    state: &RelationalState,
    output: &mut Vec<SqlColumnRef>,
) -> Result<()> {
    let mut result = Ok(());
    predicate.visit_queries(&mut |query| {
        if result.is_ok() {
            result = collect_query_correlation_columns(
                query,
                outer,
                state,
                &CteScope::default(),
                &[],
                output,
            );
        }
    });
    result
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn collect_query_correlation_columns(
    query: &SqlQueryStatement,
    outer: &[FieldBinding<'_>],
    state: &RelationalState,
    scope: &CteScope,
    ancestors: &[LocalFieldBinding<'_>],
    output: &mut Vec<SqlColumnRef>,
) -> Result<()> {
    if query.with.is_empty() {
        return collect_body_correlation_columns(
            &query.body,
            outer,
            state,
            scope,
            ancestors,
            output,
        );
    }
    let mut local = scope.clone();
    for cte in &query.with {
        local.seed_recursive(query.recursive, cte, state)?;
        if let SqlCommonTableExpressionBody::Query(child) = &cte.body {
            collect_query_correlation_columns(child, outer, state, &local, ancestors, output)?;
        }
        local.define(cte, state)?;
    }
    collect_body_correlation_columns(&query.body, outer, state, &local, ancestors, output)
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn collect_body_correlation_columns(
    body: &SqlQueryBody,
    outer: &[FieldBinding<'_>],
    state: &RelationalState,
    scope: &CteScope,
    ancestors: &[LocalFieldBinding<'_>],
    output: &mut Vec<SqlColumnRef>,
) -> Result<()> {
    match body {
        SqlQueryBody::Select(select) => {
            collect_select_correlation_columns(select, outer, state, scope, ancestors, output)
        }
        SqlQueryBody::Values(rows) => {
            for expression in rows.iter().flatten() {
                collect_expression_correlation_columns(expression, ancestors, outer, output)?;
            }
            Ok(())
        }
        SqlQueryBody::Nested(query) => {
            collect_query_correlation_columns(query, outer, state, scope, ancestors, output)
        }
        SqlQueryBody::SetOperation { left, right, .. } => {
            collect_body_correlation_columns(left, outer, state, scope, ancestors, output)?;
            collect_body_correlation_columns(right, outer, state, scope, ancestors, output)
        }
    }
}

fn collect_select_correlation_columns(
    select: &SelectStatement,
    outer: &[FieldBinding<'_>],
    state: &RelationalState,
    scope: &CteScope,
    ancestors: &[LocalFieldBinding<'_>],
    output: &mut Vec<SqlColumnRef>,
) -> Result<()> {
    let current = select
        .from
        .iter()
        .map(|table| LocalFieldBinding {
            table: table.name.as_str(),
            qualifier: select.from_alias.as_deref().unwrap_or(&table.name),
            columns: scope.columns(state, &table.name),
        })
        .chain(select.joins.iter().map(|join| LocalFieldBinding {
            table: join.table.name.as_str(),
            qualifier: join.alias.as_deref().unwrap_or(&join.table.name),
            columns: scope.columns(state, &join.table.name),
        }))
        .collect::<Vec<_>>();
    let mut local = ancestors.to_vec();
    for (ordinal, join) in select.joins.iter().enumerate() {
        local.extend_from_slice(join_on_scope(&current, join.on_scope_start, ordinal)?);
        collect_expression_correlation_columns(&join.on, &local, outer, output)?;
        local.truncate(ancestors.len());
    }
    local.extend(current);
    for projection in &select.projection {
        if let SelectProjection::Expression { expression, .. } = projection {
            collect_expression_correlation_columns(expression, &local, outer, output)?;
        }
    }
    if let Some(selection) = &select.selection {
        collect_expression_correlation_columns(selection, &local, outer, output)?;
    }
    if let Some(predicate) = &select.subquery_predicate {
        let mut error = None;
        predicate.visit_scalar_expressions(&mut |expression| {
            if error.is_none() {
                error =
                    collect_expression_correlation_columns(expression, &local, outer, output).err();
            }
        });
        if let Some(error) = error.take() {
            return Err(error);
        }
        predicate.visit_queries(&mut |query| {
            if error.is_none() {
                error =
                    collect_query_correlation_columns(query, outer, state, scope, &local, output)
                        .err();
            }
        });
        if let Some(error) = error.take() {
            return Err(error);
        }
    }
    if let Some(having) = &select.having {
        collect_expression_correlation_columns(having, &local, outer, output)?;
    }
    for order in &select.order_by {
        collect_expression_correlation_columns(&order.expression, &local, outer, output)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct LocalFieldBinding<'a> {
    table: &'a str,
    qualifier: &'a str,
    columns: RelationColumns<'a>,
}

fn collect_expression_correlation_columns(
    expression: &SqlExpression,
    local: &[LocalFieldBinding<'_>],
    outer: &[FieldBinding<'_>],
    output: &mut Vec<SqlColumnRef>,
) -> Result<()> {
    let mut result = Ok(());
    expression.visit(&mut |expression| {
        if result.is_err() {
            return;
        }
        let ExprKind::Column(column) = &expression.kind else {
            return;
        };
        if local.iter().any(|binding| {
            binding
                .columns
                .matches(binding.table, binding.qualifier, column)
        }) {
            return;
        }
        match resolve_optional_outer_field(column, outer) {
            Ok(true) => output.push(column.clone()),
            Ok(false) => {}
            Err(error) => result = Err(error),
        }
    });
    result
}

fn resolve_optional_outer_field(
    column: &SqlColumnRef,
    bindings: &[FieldBinding<'_>],
) -> Result<bool> {
    let matches = bindings
        .iter()
        .filter(|binding| {
            column.qualifier.as_deref().is_none_or(|qualifier| {
                qualifier == binding.qualifier || qualifier == binding.table
            }) && binding.schema.column_position(&column.name).is_some()
        })
        .count();
    match matches {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(HawDBError::Semantic(format!(
            "ambiguous relational column {}",
            column.name
        ))),
    }
}

struct FieldBinding<'a> {
    table: &'a str,
    qualifier: &'a str,
    schema: &'a RelationalTableSchema,
}

fn resolve_field_binding<'a>(
    column: &SqlColumnRef,
    bindings: &'a [FieldBinding<'a>],
) -> Result<(&'a str, usize)> {
    let mut matches = bindings.iter().filter_map(|binding| {
        let qualifier_matches = column
            .qualifier
            .as_deref()
            .is_none_or(|qualifier| qualifier == binding.qualifier || qualifier == binding.table);
        qualifier_matches
            .then(|| binding.schema.column_position(&column.name))
            .flatten()
            .map(|ordinal| (binding.table, ordinal))
    });
    let first = matches.next().ok_or_else(|| {
        HawDBError::Semantic(format!("unknown relational column {}", column.name))
    })?;
    if matches.next().is_some() {
        return Err(HawDBError::Semantic(format!(
            "ambiguous relational column {}",
            column.name
        )));
    }
    Ok(first)
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn collect_expression_hydration_columns(
    expression: &SqlExpression,
    metadata_columns: &mut Vec<SqlColumnRef>,
    value_columns: &mut Vec<SqlColumnRef>,
) {
    match expression {
        Expr {
            kind: ExprKind::Column(column),
            ..
        } => value_columns.push(column.clone()),
        Expr {
            kind: ExprKind::Function { arguments, .. },
            ..
        } if is_metadata_only_function_expr(expression) => {
            let [SqlFunctionArgument::Expression(Expr {
                kind: ExprKind::Column(column),
                ..
            })] = arguments.as_slice()
            else {
                unreachable!("metadata-only function shape was checked above")
            };
            metadata_columns.push(column.clone());
        }
        Expr {
            kind: ExprKind::Function {
                arguments, filter, ..
            },
            ..
        } => {
            for argument in arguments {
                if let SqlFunctionArgument::Expression(expression) = argument {
                    collect_expression_hydration_columns(
                        expression,
                        metadata_columns,
                        value_columns,
                    );
                }
            }
            if let Some(filter) = filter {
                collect_expression_hydration_columns(filter, metadata_columns, value_columns);
            }
        }
        Expr {
            kind: ExprKind::Window {
                arguments, window, ..
            },
            ..
        } => {
            for argument in arguments {
                collect_expression_hydration_columns(argument, metadata_columns, value_columns);
            }
            for expr in &window.partition_by {
                collect_expression_hydration_columns(expr, metadata_columns, value_columns);
            }
            for item in &window.order_by {
                collect_expression_hydration_columns(
                    &item.expression,
                    metadata_columns,
                    value_columns,
                );
            }
        }
        Expr {
            kind: ExprKind::Value(_) | ExprKind::Default | ExprKind::CurrentTimestamp(_),
            ..
        } => {}
        Expr {
            kind:
                ExprKind::And(left, right)
                | ExprKind::Or(left, right)
                | ExprKind::Compare { left, right, .. }
                | ExprKind::Arithmetic { left, right, .. }
                | ExprKind::JsonExtract { left, right, .. },
            ..
        } => {
            collect_expression_hydration_columns(left, metadata_columns, value_columns);
            collect_expression_hydration_columns(right, metadata_columns, value_columns);
        }
        Expr {
            kind: ExprKind::RowCompare { left, right, .. },
            ..
        } => {
            for expression in left.iter().chain(right) {
                collect_expression_hydration_columns(expression, metadata_columns, value_columns);
            }
        }
        Expr {
            kind:
                ExprKind::Not(inner)
                | ExprKind::Negate(inner)
                | ExprKind::Cast {
                    expression: inner, ..
                }
                | ExprKind::TimestampCast {
                    expression: inner, ..
                }
                | ExprKind::IsNull {
                    expression: inner, ..
                },
            ..
        } => {
            collect_expression_hydration_columns(inner, metadata_columns, value_columns);
        }
        Expr {
            kind: ExprKind::InList { left, values, .. },
            ..
        } => {
            collect_expression_hydration_columns(left, metadata_columns, value_columns);
            for value in values {
                collect_expression_hydration_columns(value, metadata_columns, value_columns);
            }
        }
        Expr {
            kind: ExprKind::Like { left, pattern, .. },
            ..
        } => {
            collect_expression_hydration_columns(left, metadata_columns, value_columns);
            collect_expression_hydration_columns(pattern, metadata_columns, value_columns);
        }
    }
}

#[cfg(test)]
mod tests;

pub fn resolved_access_order_by(select: &SelectStatement) -> Result<Vec<hawdb_sql::SqlOrderItem>> {
    let mut resolved = Vec::with_capacity(select.order_by.len());
    let mut supports_ordered_access = true;
    for item in &select.order_by {
        let column = match resolve_relational_order_target(select, item)? {
            RelationalOrderTarget::InputColumn(column) => Some(column),
            RelationalOrderTarget::ProjectionColumn { column, .. } => Some(column),
            RelationalOrderTarget::ProjectionExpression { .. } => {
                supports_ordered_access = false;
                None
            }
        };
        if let Some(column) = column {
            resolved.push(hawdb_sql::SqlOrderItem {
                expression: hawdb_sql::Expr {
                    kind: hawdb_sql::ExprKind::Column(column.clone()),
                    span: item.expression.span,
                },
                direction: item.direction,
                nulls: item.nulls,
            });
        }
    }
    Ok(if supports_ordered_access {
        resolved
    } else {
        Vec::new()
    })
}
