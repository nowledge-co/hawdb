// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Rewrites comparison-only `collect(v) AS col` (#1484).
//!
//! When an `AggregateExec` computes `collect(v) AS col` (with or without
//! `DISTINCT`) for an unambiguous graph variable `v`, and every use of `col`
//! above it up to the enclosing projection/aggregation is
//! `probe IN col` where `probe` is an unambiguous graph variable of the same
//! `GraphEntityKind` (never compared by `DISTINCT`, never returned, projected,
//! indexed, unwound, or passed across an unknown operator), we rewrite:
//!
//! - `collect(v) AS col` -> `collect(id(v)) AS col`
//! - `probe IN col` -> `id(probe) IN col`
//!
//! This preserves exact Cypher identity equality, three-valued logic (`NULL`
//! handling), and `GraphMatchExec`'s `id_set_conjuncts` hash semi-join while
//! avoiding full node/relationship reads and full `Value::Map` clones.

use hawdb_plan_cypher::{
    AggregateFunction, AggregateTarget, GraphEntityKind, GraphMatchProgram, GraphMatchStep,
    PhysicalPlan, Predicate, ProjectionExpression, ScalarBinaryOp, SortItem, SortKey,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColUse {
    /// Only seen inside `probe IN col` where every `probe` had this exact kind.
    IdentityIn(GraphEntityKind),
    /// Disqualified by any non-identity use, mixed entity kinds, or row comparison.
    Disqualified,
}

#[derive(Debug, Default, Clone)]
struct AllowedCols {
    cols: BTreeMap<String, ColUse>,
    /// True when an operator above (`DISTINCT`) compares whole rows.
    compared: bool,
}

impl AllowedCols {
    fn disqualify(&mut self, col: &str) {
        self.cols.insert(col.to_string(), ColUse::Disqualified);
    }

    fn record_in(&mut self, col: &str, kind: Option<GraphEntityKind>) {
        if self.compared {
            self.disqualify(col);
            return;
        }
        let Some(kind) = kind else {
            self.disqualify(col);
            return;
        };
        match self.cols.get(col).copied() {
            None => {
                self.cols.insert(col.to_string(), ColUse::IdentityIn(kind));
            }
            Some(ColUse::IdentityIn(existing)) if existing == kind => {}
            Some(_) => self.disqualify(col),
        }
    }

    fn is_eligible(&self, col: &str, source_kind: GraphEntityKind) -> bool {
        !self.compared && self.cols.get(col) == Some(&ColUse::IdentityIn(source_kind))
    }

    fn remove(&mut self, col: &str) {
        self.cols.remove(col);
    }
}

pub(super) fn rewrite_identity_only_collects(plan: &mut PhysicalPlan, decisions: &mut Vec<String>) {
    let mut rewritten = Vec::new();
    let _ = rewrite(plan, AllowedCols::default(), &mut rewritten);
    if !rewritten.is_empty() {
        decisions.push(format!(
            "collect(v) rewritten to identity-only collect(id(v)) because later operators only \
             check same-kind membership: {}",
            rewritten.join(", ")
        ));
    }
}

/// Returns the set of column names whose `collect(v)` definitions directly
/// below this node were rewritten to `collect(id(v))`, so ancestors rewrite
/// their matching `probe IN col` expressions on the way back up.
fn rewrite(
    plan: &mut PhysicalPlan,
    mut allowed: AllowedCols,
    rewritten_log: &mut Vec<String>,
) -> BTreeSet<String> {
    match plan {
        PhysicalPlan::ProjectExec { items, input } => {
            // An output column that shadows `name` isolates upper uses from
            // anything produced below this projection.
            for item in items.iter() {
                allowed.remove(&item.name);
            }
            for item in items.iter() {
                inspect_expression(&item.expression, input, None, &mut allowed);
            }
            let mut rewritten = rewrite(input, allowed, rewritten_log);
            if !rewritten.is_empty() {
                for item in items.iter_mut() {
                    rewrite_expression(&mut item.expression, &rewritten);
                }
            }
            for item in items.iter() {
                rewritten.remove(&item.name);
            }
            rewritten
        }
        PhysicalPlan::FilterExec { predicate, input } => {
            inspect_predicate(predicate, Some(input), None, &mut allowed);
            let rewritten = rewrite(input, allowed, rewritten_log);
            if !rewritten.is_empty() {
                rewrite_predicate(predicate, &rewritten);
            }
            rewritten
        }
        PhysicalPlan::SortExec { items, input } | PhysicalPlan::TopNExec { items, input, .. } => {
            inspect_sort_items(items, input, &mut allowed);
            let rewritten = rewrite(input, allowed, rewritten_log);
            if !rewritten.is_empty() {
                rewrite_sort_items(items, &rewritten);
            }
            rewritten
        }
        PhysicalPlan::LimitExec { input, .. } => rewrite(input, allowed, rewritten_log),
        PhysicalPlan::DistinctExec { input } => {
            allowed.compared = true;
            rewrite(input, allowed, rewritten_log)
        }
        PhysicalPlan::AdjacencyExpandExec {
            rel_variable,
            target_variable,
            input,
            ..
        } => {
            if let Some(rel_var) = rel_variable {
                allowed.remove(rel_var);
            }
            allowed.remove(target_variable);
            let mut rewritten = rewrite(input, allowed, rewritten_log);
            if let Some(rel_var) = rel_variable {
                rewritten.remove(rel_var);
            }
            rewritten.remove(target_variable);
            rewritten
        }
        PhysicalPlan::UnwindRowsExec {
            expression,
            variable,
            input,
            ..
        } => {
            allowed.remove(variable);
            inspect_expression(expression, input, None, &mut allowed);
            let mut rewritten = rewrite(input, allowed, rewritten_log);
            if !rewritten.is_empty() {
                rewrite_expression(expression, &rewritten);
            }
            rewritten.remove(variable);
            rewritten
        }
        PhysicalPlan::GraphMatchExec { program, input } => {
            // Names bound by this GraphMatchExec shadow any input column of the same name.
            for name in program
                .introduced
                .iter()
                .chain(program.imports.iter().map(|import| &import.variable))
            {
                allowed.remove(name);
            }
            let input_ref = input.as_deref();
            if let Some(pred) = &program.predicate {
                inspect_predicate(pred, input_ref, Some(program), &mut allowed);
            }
            for step in &program.steps {
                if let GraphMatchStep::Expand {
                    hop_predicate: Some(hp),
                    ..
                } = step
                {
                    inspect_predicate(hp, input_ref, Some(program), &mut allowed);
                }
            }
            for branch in &program.seeded_union {
                if let Some(pred) = &branch.predicate {
                    inspect_predicate(pred, input_ref, Some(branch), &mut allowed);
                }
                for step in &branch.steps {
                    if let GraphMatchStep::Expand {
                        hop_predicate: Some(hp),
                        ..
                    } = step
                    {
                        inspect_predicate(hp, input_ref, Some(branch), &mut allowed);
                    }
                }
            }
            for import in &program.imports {
                allowed.disqualify(&import.column);
            }
            let Some(input_plan) = input.as_mut() else {
                return BTreeSet::new();
            };
            let mut rewritten = rewrite(input_plan, allowed, rewritten_log);
            for name in program
                .introduced
                .iter()
                .chain(program.imports.iter().map(|import| &import.variable))
            {
                rewritten.remove(name);
            }
            if !rewritten.is_empty() {
                rewrite_program(program, &rewritten);
                for branch in &mut program.seeded_union {
                    rewrite_program(branch, &rewritten);
                }
            }
            rewritten
        }
        PhysicalPlan::AggregateExec {
            group_keys,
            items,
            input,
            ..
        } => {
            // Check this aggregate's `collect(v) AS col` items against `allowed`
            // from the enclosing scope above it.
            let mut local_rewritten = BTreeSet::new();
            let output_counts = {
                let mut counts: BTreeMap<String, usize> = BTreeMap::new();
                for key in group_keys.iter() {
                    *counts.entry(key.name.clone()).or_default() += 1;
                }
                for item in items.iter() {
                    *counts.entry(item.name.clone()).or_default() += 1;
                }
                counts
            };
            for item in items.iter_mut() {
                if item.function != AggregateFunction::Collect {
                    continue;
                }
                let AggregateTarget::Variable(variable) = &item.target else {
                    continue;
                };
                if output_counts.get(item.name.as_str()).copied() != Some(1) {
                    continue;
                }
                let Some(source_kind) = variable_kind(input, variable) else {
                    continue;
                };
                if allowed.is_eligible(&item.name, source_kind) {
                    let var = variable.clone();
                    rewritten_log.push(format!("{var} -> {}", item.name));
                    item.target =
                        AggregateTarget::Expression(ProjectionExpression::Id { variable: var });
                    local_rewritten.insert(item.name.clone());
                }
            }
            // Start a fresh scope for expressions inside this aggregate's input.
            let mut inner_allowed = AllowedCols::default();
            for key in group_keys.iter() {
                inspect_expression(&key.expression, input, None, &mut inner_allowed);
            }
            for item in items.iter() {
                if let AggregateTarget::Expression(expr) = &item.target {
                    inspect_expression(expr, input, None, &mut inner_allowed);
                } else if let AggregateTarget::Column(col) = &item.target {
                    inner_allowed.disqualify(col);
                } else if let AggregateTarget::ColumnProperty { column, .. } = &item.target {
                    inner_allowed.disqualify(column);
                } else if let AggregateTarget::Ranked {
                    document_id, score, ..
                } = &item.target
                {
                    inner_allowed.disqualify(document_id);
                    inner_allowed.disqualify(score);
                }
            }
            let inner_rewritten = rewrite(input, inner_allowed, rewritten_log);
            if !inner_rewritten.is_empty() {
                for key in group_keys.iter_mut() {
                    rewrite_expression(&mut key.expression, &inner_rewritten);
                }
                for item in items.iter_mut() {
                    if let AggregateTarget::Expression(expr) = &mut item.target {
                        rewrite_expression(expr, &inner_rewritten);
                    }
                }
            }
            local_rewritten
        }
        // Any other operator stops rewriting across itself.
        _ => BTreeSet::new(),
    }
}

fn rewrite_program(program: &mut GraphMatchProgram, rewritten: &BTreeSet<String>) {
    if let Some(pred) = &mut program.predicate {
        rewrite_predicate(pred, rewritten);
    }
    for step in &mut program.steps {
        if let GraphMatchStep::Expand {
            hop_predicate: Some(hp),
            ..
        } = step
        {
            rewrite_predicate(hp, rewritten);
        }
    }
}

fn inspect_sort_items(items: &[SortItem], input: &PhysicalPlan, allowed: &mut AllowedCols) {
    for item in items {
        match &item.key {
            SortKey::Column(col) => allowed.disqualify(col),
            SortKey::Expression(expr) => inspect_expression(expr, input, None, allowed),
            SortKey::Property { .. } | SortKey::Id { .. } => {}
        }
    }
}

fn rewrite_sort_items(items: &mut [SortItem], rewritten: &BTreeSet<String>) {
    for item in items {
        if let SortKey::Expression(expr) = &mut item.key {
            rewrite_expression(expr, rewritten);
        }
    }
}

fn inspect_predicate(
    predicate: &Predicate,
    input: Option<&PhysicalPlan>,
    program: Option<&GraphMatchProgram>,
    allowed: &mut AllowedCols,
) {
    match predicate {
        Predicate::And(children) | Predicate::Or(children) => {
            for child in children {
                inspect_predicate(child, input, program, allowed);
            }
        }
        Predicate::Not(child) => inspect_predicate(child, input, program, allowed),
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            inspect_expression_opt(expression, input, program, allowed);
            inspect_expression_opt(value, input, program, allowed);
        }
        Predicate::ExpressionRegexMatch { expression, .. }
        | Predicate::ExpressionIn { expression, .. } => {
            inspect_expression_opt(expression, input, program, allowed);
        }
        _ => {}
    }
}

fn inspect_expression(
    expression: &ProjectionExpression,
    input: &PhysicalPlan,
    program: Option<&GraphMatchProgram>,
    allowed: &mut AllowedCols,
) {
    inspect_expression_opt(expression, Some(input), program, allowed);
}

fn inspect_expression_opt(
    expression: &ProjectionExpression,
    input: Option<&PhysicalPlan>,
    program: Option<&GraphMatchProgram>,
    allowed: &mut AllowedCols,
) {
    match expression {
        ProjectionExpression::Binary {
            left,
            op: ScalarBinaryOp::In,
            right,
        } if let (
            ProjectionExpression::Variable { variable },
            ProjectionExpression::Column(column),
        ) = (left.as_ref(), right.as_ref()) =>
        {
            let kind = match (program, input) {
                (Some(program), input) => program_variable_kind(program, input, variable),
                (None, Some(input)) => variable_kind(input, variable),
                (None, None) => None,
            };
            allowed.record_in(column, kind);
        }
        ProjectionExpression::Variable { variable } => allowed.disqualify(variable),
        ProjectionExpression::Column(column)
        | ProjectionExpression::ColumnProperty { column, .. }
        | ProjectionExpression::ColumnDefaultIfNullOrEq { column, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { column, .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { column, .. } => {
            allowed.disqualify(column);
        }
        ProjectionExpression::Path { column, .. } => allowed.disqualify(column),
        ProjectionExpression::CaseColumnSearchRank(rank) => allowed.disqualify(&rank.column),
        ProjectionExpression::Pattern(pattern) => {
            for name in pattern.graph_variables.iter().chain(&pattern.columns) {
                allowed.disqualify(name);
            }
            expression.all_children(|child| {
                inspect_expression_opt(child, input, program, allowed);
                true
            });
        }
        _ => {
            expression.all_children(|child| {
                inspect_expression_opt(child, input, program, allowed);
                true
            });
        }
    }
}

fn rewrite_predicate(predicate: &mut Predicate, rewritten: &BTreeSet<String>) {
    match predicate {
        Predicate::And(children) | Predicate::Or(children) => {
            for child in children {
                rewrite_predicate(child, rewritten);
            }
        }
        Predicate::Not(child) => rewrite_predicate(child, rewritten),
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            rewrite_expression(expression, rewritten);
            rewrite_expression(value, rewritten);
        }
        Predicate::ExpressionRegexMatch { expression, .. }
        | Predicate::ExpressionIn { expression, .. } => {
            rewrite_expression(expression, rewritten);
        }
        _ => {}
    }
}

fn rewrite_expression(expression: &mut ProjectionExpression, rewritten: &BTreeSet<String>) {
    if let ProjectionExpression::Binary {
        left,
        op: ScalarBinaryOp::In,
        right,
    } = expression
        && let (ProjectionExpression::Variable { variable }, ProjectionExpression::Column(column)) =
            (left.as_ref(), right.as_ref())
        && rewritten.contains(column)
    {
        let variable = variable.clone();
        **left = ProjectionExpression::Id { variable };
        return;
    }
    let _ = expression.try_for_each_child_mut::<()>(|child| {
        rewrite_expression(child, rewritten);
        Ok(())
    });
}

fn program_variable_kind(
    program: &GraphMatchProgram,
    input: Option<&PhysicalPlan>,
    var: &str,
) -> Option<GraphEntityKind> {
    let mut found: Option<GraphEntityKind> = None;
    let mut record = |kind: GraphEntityKind| match found {
        None => {
            found = Some(kind);
            true
        }
        Some(existing) => existing == kind,
    };
    let mut seen_in_program = false;
    for import in &program.imports {
        if import.variable == var {
            seen_in_program = true;
            if !record(import.kind) {
                return None;
            }
        }
    }
    for step in &program.steps {
        match step {
            GraphMatchStep::Node(node) if node.variable == var => {
                seen_in_program = true;
                if !record(GraphEntityKind::Node) {
                    return None;
                }
            }
            GraphMatchStep::Expand {
                relationship,
                target,
                min_hops,
                max_hops,
                ..
            } => {
                if relationship.as_deref() == Some(var) {
                    // Variable-length relationship vars hold lists, not single records.
                    if *min_hops != 1 || *max_hops != 1 {
                        return None;
                    }
                    seen_in_program = true;
                    if !record(GraphEntityKind::Relationship) {
                        return None;
                    }
                }
                if target.variable == var {
                    seen_in_program = true;
                    if !record(GraphEntityKind::Node) {
                        return None;
                    }
                }
            }
            GraphMatchStep::ShortestPath(step) if step.path == var => return None,
            _ => {}
        }
    }
    if seen_in_program {
        found
    } else if program.introduced.iter().any(|name| name == var) {
        None
    } else {
        input.and_then(|input| variable_kind(input, var))
    }
}

/// Resolves the unambiguous `GraphEntityKind` bound to `var` by `plan`, or
/// `None` if unbound, shadowed by a value column, variable-length, or unknown.
fn variable_kind(plan: &PhysicalPlan, var: &str) -> Option<GraphEntityKind> {
    match plan {
        PhysicalPlan::GraphMatchExec { program, input } => {
            program_variable_kind(program, input.as_deref(), var)
        }
        PhysicalPlan::AdjacencyExpandExec {
            rel_variable,
            target_variable,
            min_hops,
            max_hops,
            input,
            ..
        } => {
            if target_variable == var {
                Some(GraphEntityKind::Node)
            } else if rel_variable.as_deref() == Some(var) {
                (*min_hops == 1 && *max_hops == 1).then_some(GraphEntityKind::Relationship)
            } else {
                variable_kind(input, var)
            }
        }
        PhysicalPlan::SeqNodeScan { variable, .. }
        | PhysicalPlan::IndexNodeSeek { variable, .. }
        | PhysicalPlan::IndexNodeRangeSeek { variable, .. }
        | PhysicalPlan::IndexNodeCompositeSeek { variable, .. }
        | PhysicalPlan::IndexNodeMultiSeek { variable, .. }
        | PhysicalPlan::GraphSeedScan { variable, .. }
        | PhysicalPlan::RelationshipSeededNodeScan { variable, .. } => {
            (variable == var).then_some(GraphEntityKind::Node)
        }
        PhysicalPlan::VectorIndexScan(scan) => {
            (scan.variable == var).then_some(GraphEntityKind::Node)
        }
        PhysicalPlan::NodeColumnLookupExec {
            variable, input, ..
        } => {
            if variable == var {
                Some(GraphEntityKind::Node)
            } else {
                variable_kind(input, var)
            }
        }
        PhysicalPlan::ProjectExec { items, input } => {
            if items.iter().any(|item| item.name == var) {
                None
            } else {
                variable_kind(input, var)
            }
        }
        PhysicalPlan::AggregateExec {
            group_keys,
            graph_keys,
            input,
            ..
        } => {
            if !graph_keys.retains_slots() {
                return None;
            }
            let key = group_keys.iter().find(|key| key.name == var)?;
            let ProjectionExpression::Variable { variable } = &key.expression else {
                return None;
            };
            variable_kind(input, variable)
        }
        PhysicalPlan::FilterExec { input, .. }
        | PhysicalPlan::SortExec { input, .. }
        | PhysicalPlan::TopNExec { input, .. }
        | PhysicalPlan::LimitExec { input, .. }
        | PhysicalPlan::DistinctExec { input } => variable_kind(input, var),
        PhysicalPlan::UnwindRowsExec {
            variable, input, ..
        } => {
            if variable == var {
                None
            } else {
                variable_kind(input, var)
            }
        }
        _ => None,
    }
}
