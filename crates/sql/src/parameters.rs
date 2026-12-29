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

use crate::{
    BranchSqlSelector, BranchSqlStatement, BranchSqlValue, DeleteStatement, ExprKind,
    InsertStatement, SelectProjection, SelectStatement, SqlArithmeticOperand, SqlAssignment,
    SqlAssignmentValue, SqlBound, SqlColumnDefault, SqlCommonTableExpressionBody, SqlExpression,
    SqlQueryBody, SqlQueryStatement, SqlStatement, SqlValue, UpdateStatement,
};
use hawdb_core::{HawDBError, Result};
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedPostgresStatement {
    pub statement: SqlStatement,
    pub parameters: Vec<PostgresParameterMetadata>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PostgresParameterMetadata {
    pub position: usize,
}

pub fn prepare_postgres_sql(input: &str) -> Result<PreparedPostgresStatement> {
    let statement = crate::parse_postgres_sql(input)?;
    let mut positions = BTreeSet::new();
    collect_statement_parameters(&statement, &mut positions);
    if !positions.is_empty()
        && matches!(
            &statement,
            SqlStatement::CreateTable(_)
                | SqlStatement::DropTable(_)
                | SqlStatement::CreateMaterializedView(_)
                | SqlStatement::CreateIndex(_)
                | SqlStatement::DropIndex(_)
                | SqlStatement::AlterTableAddColumn(_)
                | SqlStatement::AlterTableRenameTable(_)
                | SqlStatement::AlterTableRenameColumn(_)
                | SqlStatement::AlterTableDropColumn(_)
        )
    {
        return Err(HawDBError::Semantic(
            "PostgreSQL schema statements do not accept parameters".to_string(),
        ));
    }
    let maximum = positions.last().copied().unwrap_or(0);
    let expected = (1..=maximum).collect::<BTreeSet<_>>();
    if positions != expected {
        return Err(HawDBError::Semantic(format!(
            "PostgreSQL parameter positions must be dense from $1 through ${maximum}; found {positions:?}"
        )));
    }
    Ok(PreparedPostgresStatement {
        statement,
        parameters: positions
            .into_iter()
            .map(|position| PostgresParameterMetadata { position })
            .collect(),
    })
}

fn collect_statement_parameters(statement: &SqlStatement, positions: &mut BTreeSet<usize>) {
    match statement {
        SqlStatement::Explain(explain) => {
            collect_statement_parameters(&explain.statement, positions)
        }
        SqlStatement::Select(select) => collect_select_parameters(select, positions),
        SqlStatement::Query(query) => collect_query_parameters(query, positions),
        SqlStatement::CreateMaterializedView(create) => {
            collect_select_parameters(&create.query, positions)
        }
        SqlStatement::DropTable(_)
        | SqlStatement::DropIndex(_)
        | SqlStatement::DropMaterializedView(_)
        | SqlStatement::CreateSearchIndex(_)
        | SqlStatement::DropSearchIndex(_)
        | SqlStatement::AlterTableRenameTable(_)
        | SqlStatement::AlterTableRenameColumn(_)
        | SqlStatement::AlterTableDropColumn(_) => {}
        SqlStatement::Insert(insert) | SqlStatement::InsertOverriding { insert, .. } => {
            collect_insert_parameters(insert, positions)
        }
        SqlStatement::Update(update) => collect_update_parameters(update, positions),
        SqlStatement::Delete(delete) => collect_delete_parameters(delete, positions),
        SqlStatement::CreateTable(create) => {
            for column in &create.columns {
                if let Some(value) = &column.default {
                    collect_column_default_parameter(value, positions);
                }
            }
        }
        SqlStatement::AlterTableAddColumn(alter) => {
            if let Some(value) = &alter.column.default {
                collect_column_default_parameter(value, positions);
            }
        }
        SqlStatement::CreateIndex(_) => {}
        SqlStatement::Branch(branch) => collect_branch_parameters(branch, positions),
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn collect_query_parameters(query: &SqlQueryStatement, positions: &mut BTreeSet<usize>) {
    for cte in &query.with {
        match &cte.body {
            SqlCommonTableExpressionBody::Query(query) => {
                collect_query_parameters(query, positions)
            }
            SqlCommonTableExpressionBody::Mutation(statement) => {
                collect_statement_parameters(statement, positions)
            }
        }
    }
    collect_query_body_parameters(&query.body, positions);
    for order in &query.order_by {
        collect_expression_parameters(&order.expression, positions);
    }
    collect_bound_parameter(query.limit, positions);
    collect_bound_parameter(query.offset, positions);
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn collect_query_body_parameters(body: &SqlQueryBody, positions: &mut BTreeSet<usize>) {
    match body {
        SqlQueryBody::Select(select) => collect_select_parameters(select, positions),
        SqlQueryBody::Values(rows) => {
            for expression in rows.iter().flatten() {
                collect_expression_parameters(expression, positions);
            }
        }
        SqlQueryBody::Nested(query) => collect_query_parameters(query, positions),
        SqlQueryBody::SetOperation { left, right, .. } => {
            collect_query_body_parameters(left, positions);
            collect_query_body_parameters(right, positions);
        }
    }
}

fn collect_branch_parameters(branch: &BranchSqlStatement, positions: &mut BTreeSet<usize>) {
    match branch {
        BranchSqlStatement::ShowBranches(statement) => {
            collect_bound_parameter(Some(statement.limit), positions);
            collect_bound_parameter(statement.offset, positions);
        }
        BranchSqlStatement::ShowBranch(statement) => {
            collect_branch_selector(&statement.selector, positions)
        }
        BranchSqlStatement::UseBranch(selector) => collect_branch_selector(selector, positions),
        BranchSqlStatement::ShowCurrentBranch => {}
        BranchSqlStatement::CreateBranch(statement) => {
            if let Some(name) = &statement.name {
                collect_branch_value(name, positions);
            }
            collect_branch_selector(&statement.source, positions);
            collect_bound_parameter(Some(statement.expected_source_revision), positions);
            collect_branch_value(&statement.request_key, positions);
            if let Some(owner) = &statement.owner {
                collect_branch_value(owner, positions);
            }
        }
        BranchSqlStatement::DropBranch(statement) => {
            collect_branch_value(&statement.id, positions);
            collect_bound_parameter(Some(statement.expected_metadata_revision), positions);
        }
    }
}

fn collect_branch_selector(selector: &BranchSqlSelector, positions: &mut BTreeSet<usize>) {
    let (BranchSqlSelector::Name(value) | BranchSqlSelector::Id(value)) = selector;
    collect_branch_value(value, positions);
}

fn collect_branch_value(value: &BranchSqlValue, positions: &mut BTreeSet<usize>) {
    if let BranchSqlValue::Parameter(position) = value {
        positions.insert(*position);
    }
}

fn collect_column_default_parameter(default: &SqlColumnDefault, positions: &mut BTreeSet<usize>) {
    if let SqlColumnDefault::Literal(value) = default {
        collect_value_parameter(value, positions);
    }
}

fn collect_select_parameters(select: &SelectStatement, positions: &mut BTreeSet<usize>) {
    if let Some(search) = select.vector_index() {
        for value in [&search.index, &search.embedding, &search.top_k] {
            collect_value_parameter(value, positions);
        }
        if let Some(value) = &search.max_work {
            collect_value_parameter(value, positions);
        }
        if let Some(value) = &search.candidates {
            collect_value_parameter(value, positions);
        }
    }
    if let Some(search) = select.text_search() {
        for value in [&search.index, &search.query, &search.top_k] {
            collect_value_parameter(value, positions);
        }
    }
    for projection in &select.projection {
        if let SelectProjection::Expression { expression, .. } = projection {
            collect_expression_parameters(expression, positions);
        }
    }
    for join in &select.joins {
        collect_expression_parameters(&join.on, positions);
    }
    if let Some(predicate) = &select.selection {
        collect_expression_parameters(predicate, positions);
    }
    if let Some(predicate) = &select.subquery_predicate {
        collect_subquery_predicate_parameters(predicate, positions);
    }
    if let Some(predicate) = &select.having {
        collect_expression_parameters(predicate, positions);
    }
    for order in &select.order_by {
        collect_expression_parameters(&order.expression, positions);
    }
    collect_bound_parameter(select.limit, positions);
    collect_bound_parameter(select.offset, positions);
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn collect_subquery_predicate_parameters(
    predicate: &crate::SqlSubqueryPredicate,
    positions: &mut BTreeSet<usize>,
) {
    match predicate {
        crate::SqlSubqueryPredicate::Scalar(expression) => {
            collect_expression_parameters(expression, positions)
        }
        crate::SqlSubqueryPredicate::And(left, right)
        | crate::SqlSubqueryPredicate::Or(left, right) => {
            collect_subquery_predicate_parameters(left, positions);
            collect_subquery_predicate_parameters(right, positions);
        }
        crate::SqlSubqueryPredicate::Not(predicate) => {
            collect_subquery_predicate_parameters(predicate, positions)
        }
        crate::SqlSubqueryPredicate::Exists { query } => collect_query_parameters(query, positions),
        crate::SqlSubqueryPredicate::In { left, query, .. } => {
            for expression in left {
                collect_expression_parameters(expression, positions);
            }
            collect_query_parameters(query, positions);
        }
    }
}

fn collect_insert_parameters(insert: &InsertStatement, positions: &mut BTreeSet<usize>) {
    for row in &insert.rows {
        for value in row {
            collect_value_parameter(value, positions);
        }
    }
    if let Some(conflict) = &insert.on_conflict
        && let crate::SqlConflictAction::DoUpdate(assignments) = &conflict.action
    {
        collect_assignment_parameters(assignments, positions);
    }
}

fn collect_update_parameters(update: &UpdateStatement, positions: &mut BTreeSet<usize>) {
    collect_assignment_parameters(&update.assignments, positions);
    if let Some(predicate) = &update.selection {
        collect_expression_parameters(predicate, positions);
    }
}

fn collect_delete_parameters(delete: &DeleteStatement, positions: &mut BTreeSet<usize>) {
    if let Some(predicate) = &delete.selection {
        collect_expression_parameters(predicate, positions);
    }
}

fn collect_assignment_parameters(assignments: &[SqlAssignment], positions: &mut BTreeSet<usize>) {
    for assignment in assignments {
        match &assignment.value {
            SqlAssignmentValue::Value(value) => collect_value_parameter(value, positions),
            SqlAssignmentValue::Expression(expression) => {
                collect_expression_parameters(expression, positions)
            }
            SqlAssignmentValue::Column(_) => {}
            SqlAssignmentValue::Arithmetic { left, right, .. } => {
                collect_arithmetic_operand_parameter(left, positions);
                collect_arithmetic_operand_parameter(right, positions);
            }
        }
    }
}

fn collect_arithmetic_operand_parameter(
    operand: &SqlArithmeticOperand,
    positions: &mut BTreeSet<usize>,
) {
    if let SqlArithmeticOperand::Value(value) = operand {
        collect_value_parameter(value, positions);
    }
}

fn collect_expression_parameters(expression: &SqlExpression, positions: &mut BTreeSet<usize>) {
    expression.visit(&mut |expression| {
        if let ExprKind::Value(SqlValue::Parameter(position)) = &expression.kind {
            positions.insert(*position);
        }
    });
}

fn collect_value_parameter(value: &SqlValue, positions: &mut BTreeSet<usize>) {
    match value {
        SqlValue::Parameter(position) => {
            positions.insert(*position);
        }
        SqlValue::Expression(expression) => collect_expression_parameters(expression, positions),
        SqlValue::Literal(_) => {}
    }
}

fn collect_bound_parameter(bound: Option<SqlBound>, positions: &mut BTreeSet<usize>) {
    if let Some(SqlBound::Parameter(position)) = bound {
        positions.insert(position);
    }
}
