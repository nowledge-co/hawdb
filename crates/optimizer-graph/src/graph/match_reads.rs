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

//! Node and relationship properties that `GraphMatchExec` must read, and
//! unwound list columns that nothing reads after `UNWIND`.
//!
//! `GraphMatchExec` used to read every property of every node and
//! relationship it bound, even when the rest of the query only compares an id
//! or reads one property. This pass walks the finished plan from its root,
//! collects what every operator above a `GraphMatchExec` reads from each graph
//! variable, and records in [`GraphMatchProgram::projected_nodes`] and
//! [`GraphMatchProgram::projected_relationships`] the properties a variable
//! needs when nothing above it uses the whole entity. Only relationships that
//! a one-hop step introduces are projected; imported relationships and path
//! values are read in full.
//!
//! The analysis is conservative:
//! - A variable used as a whole value (`RETURN n`, `collect(n)`, `WITH n`,
//!   comparisons against non-variable values, or a path) or through a column
//!   of the same name is read in full. Identity-only uses (`n = m`, `n <> m`,
//!   `n IN [a, null, b]`, `n IS NULL`) read only identity.
//! - The walk descends only through operators whose expressions it knows
//!   (projection, aggregation, filter, sort, limit, distinct, `UNWIND` of a
//!   row expression and `GraphMatchExec`) from a root that returns values.
//!   Any other operator keeps its whole subtree, and every `GraphMatchExec`
//!   in it, unchanged.
//!
//! The same walk marks an `UnwindRowsExec` whose source is a column that no
//! operator above reads and no `DISTINCT` above compares: the unwind then
//! takes that column out of each input row instead of copying the whole list
//! into every output row (#1606).
//! - The properties a program's own pattern and predicate test are always
//!   included, so every occurrence of a variable sees the same record.

use hawdb_core::Value;
use hawdb_plan_cypher::{
    AggregateFunction, AggregateTarget, GraphEntityKind, GraphMatchNode, GraphMatchProgram,
    GraphMatchStep, PathFunction, PhysicalPlan, Predicate, ProjectionExpression, ScalarBinaryOp,
    ShortestPathProjectionMode, SortItem, SortKey,
};
use std::collections::{BTreeMap, BTreeSet};

mod collect_identity;
#[cfg(test)]
mod tests;

/// What later operators read from one graph variable.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Need {
    /// The whole entity value, with every property.
    Whole,
    /// Its identity and labels, plus these properties.
    Properties(BTreeSet<String>),
    /// A path variable read only via `length(p)` or `p IS NULL`.
    PathLengthOnly,
    /// A path variable read only via `length(p)`, `p IS NULL`, and
    /// `properties(nodes(p), key)` for these keys.
    PathNodeProperties(BTreeSet<String>),
}

/// Reads of graph variables by the operators above a plan node. A variable
/// that is absent is not read, beyond its identity.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Demand(BTreeMap<String, Need>);

impl Demand {
    fn whole(&mut self, variable: &str) {
        if let Some(need) = self.0.get_mut(variable) {
            *need = Need::Whole;
        } else {
            self.0.insert(variable.to_string(), Need::Whole);
        }
    }

    fn identity(&mut self, variable: &str) {
        if let Some(need) = self.0.get_mut(variable) {
            if matches!(need, Need::PathLengthOnly | Need::PathNodeProperties(_)) {
                *need = Need::Whole;
            }
            return;
        }
        self.0
            .insert(variable.to_string(), Need::Properties(BTreeSet::new()));
    }

    fn property(&mut self, variable: &str, property: &str) {
        if let Some(need) = self.0.get_mut(variable) {
            match need {
                Need::Properties(properties) => {
                    if !properties.contains(property) {
                        properties.insert(property.to_string());
                    }
                }
                Need::PathLengthOnly | Need::PathNodeProperties(_) => {
                    *need = Need::Whole;
                }
                Need::Whole => {}
            }
            return;
        }
        self.0.insert(
            variable.to_string(),
            Need::Properties(BTreeSet::from([property.to_string()])),
        );
    }

    fn path_length(&mut self, variable: &str) {
        if let Some(need) = self.0.get_mut(variable) {
            if matches!(need, Need::Properties(_)) {
                *need = Need::Whole;
            }
            return;
        }
        self.0.insert(variable.to_string(), Need::PathLengthOnly);
    }

    fn path_node_property(&mut self, variable: &str, property: &str) {
        if let Some(need) = self.0.get_mut(variable) {
            match need {
                Need::PathNodeProperties(properties) => {
                    if !properties.contains(property) {
                        properties.insert(property.to_string());
                    }
                }
                Need::PathLengthOnly => {
                    *need = Need::PathNodeProperties(BTreeSet::from([property.to_string()]));
                }
                Need::Properties(_) => *need = Need::Whole,
                Need::Whole => {}
            }
            return;
        }
        self.0.insert(
            variable.to_string(),
            Need::PathNodeProperties(BTreeSet::from([property.to_string()])),
        );
    }

    fn merge_need(&mut self, variable: &str, need: &Need) {
        match need {
            Need::Whole => self.whole(variable),
            Need::Properties(properties) => {
                self.identity(variable);
                for property in properties {
                    self.property(variable, property);
                }
            }
            Need::PathLengthOnly => self.path_length(variable),
            Need::PathNodeProperties(properties) => {
                for property in properties {
                    self.path_node_property(variable, property);
                }
            }
        }
    }

    fn merge(&mut self, other: &Demand) {
        for (variable, need) in &other.0 {
            self.merge_need(variable, need);
        }
    }

    fn projection(&self, variable: &str) -> Option<BTreeSet<String>> {
        match self.0.get(variable) {
            None => Some(BTreeSet::new()),
            Some(Need::Properties(properties)) => Some(properties.clone()),
            Some(Need::Whole | Need::PathLengthOnly | Need::PathNodeProperties(_)) => None,
        }
    }

    fn take_projection(&mut self, variable: &str) -> Option<BTreeSet<String>> {
        match self.0.remove(variable) {
            None => Some(BTreeSet::new()),
            Some(Need::Properties(properties)) => Some(properties),
            Some(Need::Whole | Need::PathLengthOnly | Need::PathNodeProperties(_)) => None,
        }
    }
}

fn format_props(props: &BTreeSet<String>) -> String {
    let mut out = String::new();
    for (index, prop) in props.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(prop);
    }
    out
}

/// Fills `projected_nodes` for every `GraphMatchExec` the analysis reaches,
/// and records one decision naming them.
pub(super) fn project_graph_match_reads(
    mut plan: PhysicalPlan,
    decisions: &mut Vec<String>,
) -> PhysicalPlan {
    if !returns_values(&plan) {
        return plan;
    }
    collect_identity::rewrite_identity_only_collects(&mut plan, decisions);
    let mut walk = Walk::default();
    let plan = project(plan, Demand::default(), false, &mut walk);
    if !walk.projected.is_empty() {
        decisions.push(format!(
            "GraphMatchExec reads only the node and relationship properties later operators use: {}",
            walk.projected.join(", ")
        ));
    }
    if !walk.consumed.is_empty() {
        decisions.push(format!(
            "UnwindRowsExec takes its source column out of each row instead of copying it into \
             every output row, because no later operator reads it: {}",
            walk.consumed.join(", ")
        ));
    }
    plan
}

/// The query delivers only the value columns of a projection or aggregation;
/// its graph bindings never leave the plan.
fn returns_values(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::ProjectExec { .. } | PhysicalPlan::AggregateExec { .. } => true,
        PhysicalPlan::LimitExec { input, .. }
        | PhysicalPlan::DistinctExec { input }
        | PhysicalPlan::SortExec { input, .. }
        | PhysicalPlan::TopNExec { input, .. }
        | PhysicalPlan::FilterExec { input, .. } => returns_values(input),
        _ => false,
    }
}

/// What the walk changed, for the optimizer trace.
#[derive(Default)]
struct Walk {
    /// Graph variables whose reads a `GraphMatchExec` projects.
    projected: Vec<String>,
    /// Source columns an `UnwindRowsExec` consumes.
    consumed: Vec<String>,
}

/// `compared` is true when an operator above compares whole rows (`DISTINCT`
/// without a projection between): every value column is then read, even one
/// no expression names.
#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn project(
    plan: PhysicalPlan,
    mut demand: Demand,
    compared: bool,
    walk: &mut Walk,
) -> PhysicalPlan {
    match plan {
        PhysicalPlan::ProjectExec { items, input } => {
            // Projection keeps its input's graph bindings, so later demand
            // passes through.
            for item in &items {
                expression(&item.expression, &mut demand);
            }
            // The projection rebuilds the value columns: nothing above it
            // compares the input row as a whole.
            PhysicalPlan::ProjectExec {
                items,
                input: Box::new(project(*input, demand, false, walk)),
            }
        }
        PhysicalPlan::AggregateExec {
            group_keys,
            items,
            graph_keys,
            input,
        } => {
            // When `graph_keys.retains_slots()`, a `Variable` group key groups
            // by entity identity and emits the record in its graph slot under
            // `key.name` (#1615). Forward only the upper demand for `key.name`
            // onto the input variable so identity-only `WITH DISTINCT n` and
            // `WITH n, count(*) AS c` do not force whole-entity reads (#1484).
            let input_demand = if graph_keys.retains_slots() && !compared {
                let mut input_demand = Demand::default();
                for key in &group_keys {
                    if let ProjectionExpression::Variable { variable } = &key.expression {
                        input_demand.identity(variable);
                        if let Some(need) = demand.0.get(&key.name) {
                            input_demand.merge_need(variable, need);
                        }
                    } else {
                        expression(&key.expression, &mut input_demand);
                    }
                }
                for item in &items {
                    aggregate(item.function, &item.target, &mut input_demand);
                }
                input_demand
            } else {
                for key in &group_keys {
                    expression(&key.expression, &mut demand);
                }
                for item in &items {
                    aggregate(item.function, &item.target, &mut demand);
                }
                demand
            };
            PhysicalPlan::AggregateExec {
                group_keys,
                items,
                graph_keys,
                input: Box::new(project(*input, input_demand, false, walk)),
            }
        }
        PhysicalPlan::FilterExec { predicate, input } => {
            self::predicate(&predicate, &mut demand);
            PhysicalPlan::FilterExec {
                predicate,
                input: Box::new(project(*input, demand, compared, walk)),
            }
        }
        PhysicalPlan::SortExec { items, input } => {
            sort_items(&items, &mut demand);
            PhysicalPlan::SortExec {
                items,
                input: Box::new(project(*input, demand, compared, walk)),
            }
        }
        PhysicalPlan::TopNExec {
            items,
            offset,
            limit,
            input,
        } => {
            sort_items(&items, &mut demand);
            PhysicalPlan::TopNExec {
                items,
                offset,
                limit,
                input: Box::new(project(*input, demand, compared, walk)),
            }
        }
        PhysicalPlan::LimitExec {
            offset,
            limit,
            input,
        } => PhysicalPlan::LimitExec {
            offset,
            limit,
            input: Box::new(project(*input, demand, compared, walk)),
        },
        // Equal rows bind equal ids, and so equal projected records.
        // DISTINCT compares every value column of its input rows.
        PhysicalPlan::DistinctExec { input } => PhysicalPlan::DistinctExec {
            input: Box::new(project(*input, demand, true, walk)),
        },
        PhysicalPlan::AdjacencyExpandExec {
            source_variable,
            source_label,
            rel_variable,
            rel_type,
            rel_properties,
            direction,
            target_variable,
            target_label,
            min_hops,
            max_hops,
            optional,
            graph_budget,
            input,
        } => {
            // Expanding from `source_variable` reads only its identity and
            // labels; newly bound `target_variable` and `rel_variable` stop
            // demand from propagating to the input (unless they alias
            // `source_variable`).
            if let Some(rel_var) = &rel_variable
                && rel_var != &source_variable
            {
                demand.0.remove(rel_var);
            }
            if target_variable != source_variable {
                demand.0.remove(&target_variable);
            }
            demand.identity(&source_variable);
            PhysicalPlan::AdjacencyExpandExec {
                source_variable,
                source_label,
                rel_variable,
                rel_type,
                rel_properties,
                direction,
                target_variable,
                target_label,
                min_hops,
                max_hops,
                optional,
                graph_budget,
                input: Box::new(project(*input, demand, compared, walk)),
            }
        }
        PhysicalPlan::GraphMatchExec { program, input } => {
            let (program, mut input_demand) =
                project_program(program, demand, compared, &mut walk.projected);
            // Imports read their columns from the input row.
            for import in &program.imports {
                input_demand.identity(&import.column);
            }
            PhysicalPlan::GraphMatchExec {
                program,
                input: input.map(|input| Box::new(project(*input, input_demand, compared, walk))),
            }
        }
        PhysicalPlan::UnwindRowsExec {
            expression,
            variable,
            consumes_source,
            input,
        } => {
            // Output rows are input rows plus `variable`. A source column that
            // nothing above reads, and that no row comparison sees, can move
            // into the unwind instead of being copied into every output row.
            let consumes_source = consumes_source
                || matches!(
                    &expression,
                    ProjectionExpression::Column(column)
                        if column != &variable && !compared && !demand.0.contains_key(column)
                );
            if consumes_source && let ProjectionExpression::Column(column) = &expression {
                walk.consumed.push(column.clone());
            }
            demand.0.remove(&variable);
            self::expression(&expression, &mut demand);
            PhysicalPlan::UnwindRowsExec {
                expression,
                variable,
                consumes_source,
                input: Box::new(project(*input, demand, compared, walk)),
            }
        }
        plan => plan,
    }
}

/// Fills one program's projection from the demand above it and returns the
/// demand on its input rows.
fn project_program(
    mut program: GraphMatchProgram,
    mut total: Demand,
    compared: bool,
    projected: &mut Vec<String>,
) -> (GraphMatchProgram, Demand) {
    record_program_demand(&program, &mut total);
    let mut projected_relationships = BTreeMap::new();
    for step in &mut program.steps {
        if let GraphMatchStep::Expand {
            source,
            relationship,
            properties,
            min_hops,
            max_hops,
            target,
            hop_predicate,
            materialize_relationships,
            path_variable,
            ..
        } = step
        {
            let path_live = if let Some(path_var) = path_variable.as_deref() {
                if !compared && !total.0.contains_key(path_var) {
                    projected.push(format!("demoted path {path_var}"));
                    *path_variable = None;
                    false
                } else {
                    total.whole(source);
                    total.whole(&target.variable);
                    true
                }
            } else {
                false
            };
            if let Some(rel_var) = relationship.as_ref()
                && (*min_hops != 1 || *max_hops != 1)
                && !path_live
                && !compared
                && !total.0.contains_key(rel_var)
            {
                *materialize_relationships = false;
                if hop_predicate.is_some() || !properties.is_empty() {
                    let mut hop_demand = Demand::default();
                    hop_demand.identity(rel_var);
                    for property in properties.keys() {
                        hop_demand.property(rel_var, property);
                    }
                    if let Some(hp) = hop_predicate {
                        self::predicate(hp, &mut hop_demand);
                    }
                    if let Some(props) = hop_demand.take_projection(rel_var) {
                        projected.push(format!("relationship {rel_var}[{}]", format_props(&props)));
                        projected_relationships.insert(rel_var.clone(), props);
                    }
                }
            }
        } else if let GraphMatchStep::ShortestPath(step) = step
            && !compared
        {
            match total.0.get(&step.path) {
                None | Some(Need::PathLengthOnly) => {
                    step.projection = ShortestPathProjectionMode::LengthOnly;
                    projected.push(format!("path {}[length]", step.path));
                }
                Some(Need::PathNodeProperties(properties)) => {
                    projected.push(format!(
                        "path {}[nodes:{}]",
                        step.path,
                        format_props(properties)
                    ));
                    step.projection =
                        ShortestPathProjectionMode::NodeProperties(properties.clone());
                }
                Some(Need::Whole | Need::Properties(_)) => {}
            }
        }
    }
    // The program clears introduced names and re-reads imports, so neither
    // reaches its input. Borrow variable names without cloning them into sets.
    let bound = program
        .introduced
        .iter()
        .chain(program.imports.iter().map(|import| &import.variable))
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let mut nodes = program
        .imports
        .iter()
        .filter(|import| import.kind == GraphEntityKind::Node)
        .map(|import| import.variable.as_str())
        .collect::<BTreeSet<_>>();
    let mut relationships = BTreeSet::new();
    for step in &program.steps {
        match step {
            GraphMatchStep::Node(node) => {
                nodes.insert(node.variable.as_str());
            }
            GraphMatchStep::Expand {
                relationship,
                target,
                min_hops,
                max_hops,
                ..
            } => {
                if let Some(relationship) = relationship
                    && *min_hops == 1
                    && *max_hops == 1
                {
                    relationships.insert(relationship.as_str());
                }
                nodes.insert(target.variable.as_str());
            }
            GraphMatchStep::ShortestPath(_) => {}
        }
    }
    // An imported relationship is re-read in full when the program starts.
    for import in &program.imports {
        relationships.remove(import.variable.as_str());
    }
    let mut projected_nodes = BTreeMap::new();
    for variable in nodes
        .iter()
        .copied()
        .filter(|variable| bound.contains(variable))
    {
        let props = if relationships.contains(variable) {
            total.projection(variable)
        } else {
            total.take_projection(variable)
        };
        if let Some(properties) = props {
            projected.push(format!("{variable}[{}]", format_props(&properties)));
            projected_nodes.insert(variable.to_string(), properties);
        }
    }
    for variable in relationships
        .iter()
        .copied()
        .filter(|variable| bound.contains(variable))
    {
        if let Some(properties) = total.take_projection(variable) {
            projected.push(format!(
                "relationship {variable}[{}]",
                format_props(&properties)
            ));
            projected_relationships.insert(variable.to_string(), properties);
        }
    }
    program.projected_nodes = projected_nodes;
    program.projected_relationships = projected_relationships;
    // Seeded branches bind the same variables; their seeks and guards read
    // only properties in the program's own demand, merged above.
    for branch in &mut program.seeded_union {
        branch.projected_nodes = program.projected_nodes.clone();
        branch.projected_relationships = program.projected_relationships.clone();
    }
    // A variable bound by the input keeps the demand of both the program and
    // the operators above it.
    total
        .0
        .retain(|variable, _| !bound.contains(variable.as_str()));
    (program, total)
}

/// Records what the program's own steps and predicate read directly into `demand`.
fn record_program_demand(program: &GraphMatchProgram, demand: &mut Demand) {
    fn node(node: &GraphMatchNode, demand: &mut Demand) {
        demand.identity(&node.variable);
        for property in node.properties.keys() {
            demand.property(&node.variable, property);
        }
    }
    for step in &program.steps {
        match step {
            GraphMatchStep::Node(pattern) => node(pattern, demand),
            GraphMatchStep::Expand {
                source,
                relationship,
                properties,
                min_hops,
                max_hops,
                target,
                hop_predicate,
                ..
            } => {
                demand.identity(source);
                let bounded = *min_hops != 1 || *max_hops != 1;
                if bounded {
                    if let Some(hp) = hop_predicate {
                        let mut hop_demand = Demand::default();
                        self::predicate(hp, &mut hop_demand);
                        if let Some(relationship) = relationship {
                            hop_demand.0.remove(relationship);
                        }
                        demand.merge(&hop_demand);
                    }
                } else {
                    if let Some(relationship) = relationship {
                        // The step tests its pattern properties on the record.
                        demand.identity(relationship);
                        for property in properties.keys() {
                            demand.property(relationship, property);
                        }
                    }
                    if let Some(hp) = hop_predicate {
                        self::predicate(hp, demand);
                    }
                }
                node(target, demand);
            }
            // Endpoints are compared by id; path consumption comes from
            // `program.predicate` and operators above.
            GraphMatchStep::ShortestPath(step) => {
                demand.identity(&step.source);
                demand.identity(&step.target);
            }
        }
    }
    if let Some(predicate) = &program.predicate {
        self::predicate(predicate, demand);
    }
    for branch in &program.seeded_union {
        record_program_demand(branch, demand);
    }
}

fn sort_items(items: &[SortItem], demand: &mut Demand) {
    for item in items {
        match &item.key {
            SortKey::Property { variable, property } => demand.property(variable, property),
            SortKey::Id { variable } => demand.identity(variable),
            SortKey::Expression(expression) => self::expression(expression, demand),
            SortKey::Column(column) => demand.whole(column),
        }
    }
}

fn aggregate(function: AggregateFunction, target: &AggregateTarget, demand: &mut Demand) {
    match target {
        AggregateTarget::All => {}
        // Counting a variable tests only whether it is bound.
        AggregateTarget::Variable(variable) if function == AggregateFunction::Count => {
            demand.identity(variable)
        }
        AggregateTarget::Variable(variable) | AggregateTarget::Column(variable) => {
            demand.whole(variable)
        }
        AggregateTarget::ColumnProperty { column, .. } => demand.whole(column),
        AggregateTarget::Property { variable, property } => demand.property(variable, property),
        AggregateTarget::Ranked {
            document_id, score, ..
        } => {
            demand.whole(document_id);
            demand.whole(score);
        }
        AggregateTarget::Expression(expression) => self::expression(expression, demand),
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn predicate(predicate: &Predicate, demand: &mut Demand) {
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => {
            for predicate in predicates {
                self::predicate(predicate, demand);
            }
        }
        Predicate::Not(predicate) => self::predicate(predicate, demand),
        Predicate::ConstantBool(_) => {}
        // Pattern predicates expand from the bound node ids.
        Predicate::RelationshipExists { variable, .. } => demand.identity(variable),
        Predicate::BoundRelationshipExists {
            source_variable,
            target_variable,
            ..
        } => {
            demand.identity(source_variable);
            demand.identity(target_variable);
        }
        Predicate::IdEq { variable, .. }
        | Predicate::IdNotEq { variable, .. }
        | Predicate::IdCompare { variable, .. }
        | Predicate::IdIn { variable, .. } => demand.identity(variable),
        Predicate::PropertyEq {
            variable, property, ..
        }
        | Predicate::PropertyNotEq {
            variable, property, ..
        }
        | Predicate::PropertyCompare {
            variable, property, ..
        }
        | Predicate::PropertyListContains {
            variable, property, ..
        }
        | Predicate::PropertyListContainsLower {
            variable, property, ..
        }
        | Predicate::PropertyContains {
            variable, property, ..
        }
        | Predicate::PropertyStartsWith {
            variable, property, ..
        }
        | Predicate::PropertyEndsWith {
            variable, property, ..
        }
        | Predicate::PropertyRegexMatch {
            variable, property, ..
        }
        | Predicate::PropertyIsNull { variable, property }
        | Predicate::PropertyIsNotNull { variable, property }
        | Predicate::PropertyIn {
            variable, property, ..
        } => demand.property(variable, property),
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value } => {
            if let (
                ProjectionExpression::Variable { variable: left },
                ProjectionExpression::Variable { variable: right },
            ) = (expression, value)
            {
                demand.identity(left);
                demand.identity(right);
            } else {
                self::expression(expression, demand);
                self::expression(value, demand);
            }
        }
        Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            self::expression(expression, demand);
            self::expression(value, demand);
        }
        Predicate::ExpressionRegexMatch { expression, .. } => {
            self::expression(expression, demand);
        }
        Predicate::ExpressionIn { expression, .. } => self::expression(expression, demand),
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn expression(expression: &ProjectionExpression, demand: &mut Demand) {
    match expression {
        // Whole values: a node value carries every property.
        ProjectionExpression::Variable { variable }
        | ProjectionExpression::RelationshipType { variable } => demand.whole(variable),
        // A column may shadow a graph variable of the same name.
        ProjectionExpression::Column(column)
        | ProjectionExpression::ColumnProperty { column, .. }
        | ProjectionExpression::ColumnDefaultIfNullOrEq { column, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { column, .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { column, .. } => {
            demand.whole(column)
        }
        ProjectionExpression::Path { function, column } => match function {
            PathFunction::Length => demand.path_length(column),
            PathFunction::NodeProperties(property) => demand.path_node_property(column, property),
            PathFunction::Nodes | PathFunction::Relationships => demand.whole(column),
        },
        ProjectionExpression::IsNull {
            expression: inner, ..
        } => match inner.as_ref() {
            ProjectionExpression::Column(column) => demand.path_length(column),
            ProjectionExpression::Variable { variable } => demand.identity(variable),
            other => self::expression(other, demand),
        },
        ProjectionExpression::Binary {
            left,
            op: ScalarBinaryOp::Eq | ScalarBinaryOp::NotEq,
            right,
        } if let (
            ProjectionExpression::Variable { variable: left },
            ProjectionExpression::Variable { variable: right },
        ) = (left.as_ref(), right.as_ref()) =>
        {
            demand.identity(left);
            demand.identity(right);
        }
        ProjectionExpression::Binary {
            left,
            op: ScalarBinaryOp::In,
            right,
        } if let (
            ProjectionExpression::Variable { variable },
            ProjectionExpression::List(items),
        ) = (left.as_ref(), right.as_ref())
            && items.iter().all(|item| {
                matches!(
                    item,
                    ProjectionExpression::Variable { .. }
                        | ProjectionExpression::Literal(Value::Null)
                )
            }) =>
        {
            demand.identity(variable);
            for item in items {
                if let ProjectionExpression::Variable { variable } = item {
                    demand.identity(variable);
                }
            }
        }
        ProjectionExpression::CaseColumnSearchRank(rank) => demand.whole(&rank.column),
        // Projected records keep their labels and relationship type.
        ProjectionExpression::Id { variable } | ProjectionExpression::Label { variable, .. } => {
            demand.identity(variable)
        }
        // The endpoint is returned as a whole node value from one of the
        // binding step's node variables.
        ProjectionExpression::RelationshipEndpoint {
            variable,
            endpoints,
            ..
        } => {
            demand.identity(variable);
            for node in endpoints.iter().flatten() {
                demand.whole(node);
            }
        }
        ProjectionExpression::Property { variable, property }
        | ProjectionExpression::DatePart {
            variable, property, ..
        }
        | ProjectionExpression::DefaultIfNullOrEq {
            variable, property, ..
        }
        | ProjectionExpression::DefaultIfNull {
            variable, property, ..
        }
        | ProjectionExpression::CasePropertyNotNullOrEq {
            variable, property, ..
        }
        | ProjectionExpression::CasePropertyEqualsRank {
            variable, property, ..
        }
        | ProjectionExpression::CaseLowerPropertyDefault {
            variable, property, ..
        } => demand.property(variable, property),
        ProjectionExpression::CaseCoalesceDifferenceFloorZero { variable, terms } => {
            demand.identity(variable);
            for term in terms {
                demand.property(variable, &term.property);
            }
        }
        ProjectionExpression::CaseEntitySearchRank(rank) => {
            demand.property(&rank.variable, &rank.name_property);
            demand.property(&rank.variable, &rank.aliases_property);
        }
        ProjectionExpression::Literal(_) | ProjectionExpression::LocalVariable { .. } => {}
        // The pattern matches labels and properties of the enclosing records
        // it copies, and its body may read any of them. Its other variables
        // are its own.
        ProjectionExpression::Pattern(pattern) => {
            for name in pattern.graph_variables.iter().chain(&pattern.columns) {
                demand.whole(name);
            }
            for argument in pattern
                .arguments
                .iter()
                .map(|(_, argument)| argument)
                .chain(pattern.seeds.iter().flat_map(|seeds| &seeds.expressions))
            {
                self::expression(argument, demand);
            }
        }
        ProjectionExpression::Coalesce(_)
        | ProjectionExpression::VectorDistance { .. }
        | ProjectionExpression::JsonValue { .. }
        | ProjectionExpression::JsonString { .. }
        | ProjectionExpression::Left { .. }
        | ProjectionExpression::Lower(_)
        | ProjectionExpression::Case { .. }
        | ProjectionExpression::Binary { .. }
        | ProjectionExpression::Not(_)
        | ProjectionExpression::List(_)
        | ProjectionExpression::ListFunction { .. }
        | ProjectionExpression::StringFunction { .. }
        | ProjectionExpression::ListComprehension(_)
        | ProjectionExpression::ListQuantifier(_)
        | ProjectionExpression::ListIndex { .. }
        | ProjectionExpression::ListSlice { .. }
        | ProjectionExpression::Conversion { .. }
        | ProjectionExpression::NumericFunction { .. }
        | ProjectionExpression::Reduce(_)
        | ProjectionExpression::TemporalFunction { .. }
        | ProjectionExpression::PropertyAccess { .. }
        | ProjectionExpression::RelationshipValueEndpoint { .. }
        | ProjectionExpression::MapLiteral(_) => {
            expression.all_children(|child| {
                self::expression(child, demand);
                true
            });
        }
    }
}
