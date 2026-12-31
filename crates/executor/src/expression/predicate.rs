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

use super::value::binding_id;
use super::*;
use crate::{QueryMemoryAccount, QueryMemoryLease};
use hawdb_core::{LabelId, RelTypeId};
use std::collections::HashSet;

const PREPARED_IN_SET_THRESHOLD: usize = 8;

struct PreparedInSet<'a> {
    values: HashSet<&'a Value>,
    has_null: bool,
    _memory: QueryMemoryLease,
}

fn hash_set_table_bytes<T>(len: usize) -> Option<usize> {
    if len == 0 {
        return Some(std::mem::size_of::<HashSet<T>>());
    }
    let buckets = len
        .checked_mul(8)?
        .div_ceil(7)
        .max(4)
        .checked_next_power_of_two()?;
    let item_bytes = buckets.checked_mul(std::mem::size_of::<T>())?;
    let ctrl_bytes = buckets.checked_add(16)?;
    std::mem::size_of::<HashSet<T>>()
        .checked_add(item_bytes)?
        .checked_add(ctrl_bytes)
}

enum ResolvedRelExists {
    UnknownRelType,
    Resolved {
        rel_type_id: Option<RelTypeId>,
        target_label_ids: Option<Vec<LabelId>>,
    },
}

/// Pre-compiled predicate state reused across all rows in an operator (#2208).
///
/// Compiles large constant `IN` lists (> 8 values) into hash sets and
/// pre-resolves relationship type / target label catalog IDs once at setup.
pub struct PreparedPredicate<'a> {
    predicate: &'a Predicate,
    in_sets: Vec<(usize, PreparedInSet<'a>)>,
    rel_exists: Vec<(usize, ResolvedRelExists)>,
}

impl<'a> PreparedPredicate<'a> {
    /// Creates a prepared predicate without a memory account.
    ///
    /// Relationship-existence catalog IDs are pre-resolved, while `IN` hash-set
    /// compilation is declined so no unaccounted set allocations occur.
    pub fn new(predicate: &'a Predicate, catalog: &Catalog) -> Self {
        Self::with_memory_account(predicate, catalog, None)
    }

    /// Creates a prepared predicate that charges compiled `IN` hash-set
    /// allocations to `memory_account` before allocating, declining the hash
    /// set and falling back to linear `IN` evaluation when admission is
    /// unavailable or refused.
    pub fn with_memory_account(
        predicate: &'a Predicate,
        catalog: &Catalog,
        memory_account: Option<&QueryMemoryAccount>,
    ) -> Self {
        let mut prepared = Self {
            predicate,
            in_sets: Vec::new(),
            rel_exists: Vec::new(),
        };
        let in_set_account =
            memory_account.map(|account| account.retained_state().unwrap_or(account));
        prepared.collect(predicate, catalog, in_set_account);
        prepared
    }

    /// Indexes additional borrowed predicates (such as split conjuncts owned by
    /// a join operator) into this prepared table under the same memory account.
    pub(crate) fn extend_predicates(
        &mut self,
        predicates: impl IntoIterator<Item = &'a Predicate>,
        catalog: &Catalog,
        memory_account: Option<&QueryMemoryAccount>,
    ) {
        let in_set_account =
            memory_account.map(|account| account.retained_state().unwrap_or(account));
        for predicate in predicates {
            self.collect(predicate, catalog, in_set_account);
        }
    }

    #[cfg(test)]
    pub(crate) fn compiled_in_set_count(&self) -> usize {
        self.in_sets.len()
    }

    #[inline]
    fn find_in_set(&self, predicate: &Predicate) -> Option<&PreparedInSet<'a>> {
        let key = predicate as *const Predicate as usize;
        self.in_sets
            .iter()
            .find(|(addr, _)| *addr == key)
            .map(|(_, set)| set)
    }

    #[inline]
    fn find_rel_exists(&self, predicate: &Predicate) -> Option<&ResolvedRelExists> {
        let key = predicate as *const Predicate as usize;
        self.rel_exists
            .iter()
            .find(|(addr, _)| *addr == key)
            .map(|(_, resolved)| resolved)
    }

    pub fn predicate(&self) -> &'a Predicate {
        self.predicate
    }

    fn collect(
        &mut self,
        predicate: &'a Predicate,
        catalog: &Catalog,
        in_set_account: Option<&QueryMemoryAccount>,
    ) {
        match predicate {
            Predicate::And(predicates) | Predicate::Or(predicates) => {
                for child in predicates {
                    self.collect(child, catalog, in_set_account);
                }
            }
            Predicate::Not(child) => self.collect(child, catalog, in_set_account),
            Predicate::PropertyIn { values, .. }
            | Predicate::IdIn { values, .. }
            | Predicate::ExpressionIn { values, .. } => {
                if values.len() > PREPARED_IN_SET_THRESHOLD
                    && let Some(account) = in_set_account
                {
                    let mut has_null = false;
                    let mut non_null_count = 0usize;
                    for value in values {
                        if value == &Value::Null {
                            has_null = true;
                        } else {
                            non_null_count = non_null_count.saturating_add(1);
                        }
                    }
                    let entry_bytes =
                        std::mem::size_of::<(usize, PreparedInSet<'_>)>().saturating_mul(2);
                    let Some(needed_bytes) = hash_set_table_bytes::<&Value>(non_null_count)
                        .and_then(|bytes| bytes.checked_add(entry_bytes))
                    else {
                        return;
                    };
                    let Ok(memory) = account.reserve(needed_bytes) else {
                        return;
                    };
                    let mut set = HashSet::with_capacity(non_null_count);
                    for value in values {
                        if value != &Value::Null {
                            set.insert(value);
                        }
                    }
                    self.in_sets.push((
                        predicate as *const Predicate as usize,
                        PreparedInSet {
                            values: set,
                            has_null,
                            _memory: memory,
                        },
                    ));
                }
            }
            Predicate::RelationshipExists {
                rel_type,
                target_label,
                ..
            } => {
                let resolved = if rel_type.is_empty() {
                    ResolvedRelExists::Resolved {
                        rel_type_id: None,
                        target_label_ids: label_ids_for_pattern(catalog, target_label),
                    }
                } else if let Some(rel_type_id) = catalog.rel_type_id(rel_type) {
                    ResolvedRelExists::Resolved {
                        rel_type_id: Some(rel_type_id),
                        target_label_ids: label_ids_for_pattern(catalog, target_label),
                    }
                } else {
                    ResolvedRelExists::UnknownRelType
                };
                self.rel_exists
                    .push((predicate as *const Predicate as usize, resolved));
            }
            Predicate::BoundRelationshipExists { rel_type, .. } => {
                let resolved = match catalog.rel_type_id(rel_type) {
                    Some(rel_type_id) => ResolvedRelExists::Resolved {
                        rel_type_id: Some(rel_type_id),
                        target_label_ids: None,
                    },
                    None => ResolvedRelExists::UnknownRelType,
                };
                self.rel_exists
                    .push((predicate as *const Predicate as usize, resolved));
            }
            _ => {}
        }
    }

    pub fn evaluate_with_context(
        &self,
        catalog: &Catalog,
        store: &dyn GraphExecutionRead,
        binding: &Binding,
        observer: &dyn ExecutionObserver,
        adjacency_memory: AdjacencyReadMemory<'_>,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<bool> {
        crate::pipeline::runtime_checkpoint(task_context)?;
        if let Some(task) = task_context {
            task.charge_work(1)?;
        }
        let context = PredicateEvaluationContext {
            catalog,
            store,
            observer,
            adjacency_memory,
            task_context,
            prepared: Some(self),
        };
        Ok(evaluate_predicate_truth(self.predicate, binding, &context)?.is_true())
    }

    /// Evaluates pure, infallible `conjuncts` directly over a `(left, right)`
    /// join pair with right-wins shadowing, matching
    /// `evaluate_predicate_with_context` on `merge_cartesian_bindings(left, right)`
    /// without allocating a merged `Binding` or `GraphSlots` storage.
    pub(crate) fn evaluate_pair_conjuncts_with_context(
        &self,
        conjuncts: &[&Predicate],
        left: &Binding,
        right: &Binding,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<bool> {
        crate::pipeline::runtime_checkpoint(task_context)?;
        if let Some(task) = task_context {
            task.charge_work(1)?;
        }
        let mut truth = PredicateTruth::True;
        for conjunct in conjuncts {
            truth = truth.and(evaluate_pair_predicate_truth(
                conjunct,
                left,
                right,
                Some(self),
            )?);
            if truth == PredicateTruth::False {
                break;
            }
        }
        Ok(truth.is_true())
    }
}

fn is_pair_simple_expr(expression: &ProjectionExpression) -> bool {
    matches!(
        expression,
        ProjectionExpression::Literal(_) | ProjectionExpression::Property { .. }
    )
}

/// Returns `true` when `predicate` is pure, infallible, and can be evaluated
/// directly over `(left, right)` without store reads or binding merging.
pub(crate) fn can_evaluate_pair_predicate(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => {
            predicates.iter().all(can_evaluate_pair_predicate)
        }
        Predicate::Not(predicate) => can_evaluate_pair_predicate(predicate),
        Predicate::ConstantBool(_)
        | Predicate::IdEq { .. }
        | Predicate::IdNotEq { .. }
        | Predicate::IdCompare { .. }
        | Predicate::IdIn { .. }
        | Predicate::PropertyEq { .. }
        | Predicate::PropertyNotEq { .. }
        | Predicate::PropertyCompare { .. }
        | Predicate::PropertyListContains { .. }
        | Predicate::PropertyListContainsLower { .. }
        | Predicate::PropertyContains { .. }
        | Predicate::PropertyStartsWith { .. }
        | Predicate::PropertyEndsWith { .. }
        | Predicate::PropertyRegexMatch { .. }
        | Predicate::PropertyIsNull { .. }
        | Predicate::PropertyIsNotNull { .. }
        | Predicate::PropertyIn { .. } => true,
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            is_pair_simple_expr(expression) && is_pair_simple_expr(value)
        }
        Predicate::ExpressionIn { expression, .. } => is_pair_simple_expr(expression),
        Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. }
        | Predicate::ExpressionRegexMatch { .. } => false,
    }
}

/// Mirrors `binding_property(&merge_cartesian_bindings(left, right), ..)`:
/// merged `nodes` win over merged `relationships`, and `right` wins over
/// `left` within each slot map.
#[inline]
fn pair_property<'a>(
    left: &'a Binding,
    right: &'a Binding,
    variable: &str,
    property: &str,
) -> Option<&'a Value> {
    right
        .nodes
        .get(variable)
        .or_else(|| left.nodes.get(variable))
        .and_then(|node| node.properties.get(property))
        .or_else(|| {
            right
                .relationships
                .get(variable)
                .or_else(|| left.relationships.get(variable))
                .and_then(|relationship| relationship.properties.get(property))
        })
}

/// Mirrors `binding_id(&merge_cartesian_bindings(left, right), ..)`.
#[inline]
fn pair_id(left: &Binding, right: &Binding, variable: &str) -> Option<Value> {
    right
        .nodes
        .get(variable)
        .or_else(|| left.nodes.get(variable))
        .map(|node| Value::Int(node.id.0 as i64))
        .or_else(|| {
            right
                .relationships
                .get(variable)
                .or_else(|| left.relationships.get(variable))
                .map(|relationship| Value::Int(relationship.id.0 as i64))
        })
}

#[inline]
fn pair_declares_variable(left: &Binding, right: &Binding, variable: &str) -> bool {
    right.nodes.contains_key(variable)
        || left.nodes.contains_key(variable)
        || right.relationships.contains_key(variable)
        || left.relationships.contains_key(variable)
        || right
            .values
            .get(variable)
            .or_else(|| left.values.get(variable))
            == Some(&Value::Null)
}

#[inline]
fn pair_simple_expr<'a>(
    expression: &'a ProjectionExpression,
    left: &'a Binding,
    right: &'a Binding,
) -> Result<Option<&'a Value>> {
    match expression {
        ProjectionExpression::Literal(value) => Ok(Some(value)),
        ProjectionExpression::Property { variable, property } => {
            if !pair_declares_variable(left, right, variable) {
                return Err(HawDBError::Execution(format!(
                    "missing variable '{variable}' during projection"
                )));
            }
            Ok(pair_property(left, right, variable, property))
        }
        _ => Ok(None),
    }
}

fn evaluate_pair_predicate_truth(
    predicate: &Predicate,
    left: &Binding,
    right: &Binding,
    prepared: Option<&PreparedPredicate<'_>>,
) -> Result<PredicateTruth> {
    Ok(match predicate {
        Predicate::And(predicates) => {
            let mut truth = PredicateTruth::True;
            for child in predicates {
                truth = truth.and(evaluate_pair_predicate_truth(child, left, right, prepared)?);
                if truth == PredicateTruth::False {
                    break;
                }
            }
            truth
        }
        Predicate::Or(predicates) => {
            let mut truth = PredicateTruth::False;
            for child in predicates {
                truth = truth.or(evaluate_pair_predicate_truth(child, left, right, prepared)?);
                if truth == PredicateTruth::True {
                    break;
                }
            }
            truth
        }
        Predicate::Not(child) => evaluate_pair_predicate_truth(child, left, right, prepared)?.not(),
        Predicate::ConstantBool(value) => PredicateTruth::from_bool(*value),
        Predicate::IdEq { variable, value } => {
            let actual = pair_id(left, right, variable);
            predicate_comparison_truth(actual.as_ref(), value, |actual, expected| {
                actual == expected
            })
        }
        Predicate::IdNotEq { variable, value } => {
            let actual = pair_id(left, right, variable);
            predicate_comparison_truth(actual.as_ref(), value, |actual, expected| {
                actual != expected
            })
        }
        Predicate::IdCompare {
            variable,
            op,
            value,
        } => {
            let actual = pair_id(left, right, variable);
            predicate_ordering_truth(actual.as_ref(), *op, value)
        }
        Predicate::IdIn { variable, values } => {
            let actual = pair_id(left, right, variable);
            predicate_in_truth_with_prepared(predicate, actual.as_ref(), values, prepared)
        }
        Predicate::PropertyEq {
            variable,
            property,
            value,
        } => predicate_comparison_truth(
            pair_property(left, right, variable, property),
            value,
            |actual, expected| actual == expected,
        ),
        Predicate::PropertyNotEq {
            variable,
            property,
            value,
        } => predicate_comparison_truth(
            pair_property(left, right, variable, property),
            value,
            |actual, expected| actual != expected,
        ),
        Predicate::PropertyCompare {
            variable,
            property,
            op,
            value,
        } => predicate_ordering_truth(pair_property(left, right, variable, property), *op, value),
        Predicate::ExpressionEq { expression, value } => {
            let actual = pair_simple_expr(expression, left, right)?;
            match pair_simple_expr(value, left, right)? {
                Some(expected) => {
                    predicate_comparison_truth(actual, expected, |actual, expected| {
                        actual == expected
                    })
                }
                None => PredicateTruth::Unknown,
            }
        }
        Predicate::ExpressionNotEq { expression, value } => {
            let actual = pair_simple_expr(expression, left, right)?;
            match pair_simple_expr(value, left, right)? {
                Some(expected) => {
                    predicate_comparison_truth(actual, expected, |actual, expected| {
                        actual != expected
                    })
                }
                None => PredicateTruth::Unknown,
            }
        }
        Predicate::ExpressionCompare {
            expression,
            op,
            value,
        } => {
            let actual = pair_simple_expr(expression, left, right)?;
            match pair_simple_expr(value, left, right)? {
                Some(expected) => predicate_ordering_truth(actual, *op, expected),
                None => PredicateTruth::Unknown,
            }
        }
        Predicate::ExpressionContains { expression, value } => match (
            pair_simple_expr(expression, left, right)?,
            pair_simple_expr(value, left, right)?,
        ) {
            (None | Some(Value::Null), _) | (_, None | Some(Value::Null)) => {
                PredicateTruth::Unknown
            }
            (Some(Value::String(actual)), Some(Value::String(expected))) => {
                PredicateTruth::from_bool(actual.contains(expected.as_str()))
            }
            _ => PredicateTruth::False,
        },
        Predicate::ExpressionIn { expression, values } => predicate_in_truth_with_prepared(
            predicate,
            pair_simple_expr(expression, left, right)?,
            values,
            prepared,
        ),
        Predicate::PropertyListContains {
            variable,
            property,
            value,
        } => match pair_property(left, right, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::List(values)) => {
                PredicateTruth::from_bool(values.iter().any(|actual| actual == value))
            }
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyListContainsLower {
            variable,
            property,
            value,
        } => match pair_property(left, right, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::List(values)) => {
                PredicateTruth::from_bool(values.iter().any(|actual| match actual {
                    Value::String(actual) => contains_lowercase_needle(actual, value),
                    _ => false,
                }))
            }
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyContains {
            variable,
            property,
            value,
        } => match pair_property(left, right, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::String(actual)) => PredicateTruth::from_bool(actual.contains(value)),
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyStartsWith {
            variable,
            property,
            value,
        } => match pair_property(left, right, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::String(actual)) => PredicateTruth::from_bool(actual.starts_with(value)),
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyEndsWith {
            variable,
            property,
            value,
        } => match pair_property(left, right, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::String(actual)) => PredicateTruth::from_bool(actual.ends_with(value)),
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyRegexMatch {
            variable,
            property,
            pattern,
        } => match pair_property(left, right, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::String(actual)) => PredicateTruth::from_bool(pattern.is_match(actual)),
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyIsNull { variable, property } => PredicateTruth::from_bool(
            pair_property(left, right, variable, property)
                .map(|actual| actual == &Value::Null)
                .unwrap_or(true),
        ),
        Predicate::PropertyIsNotNull { variable, property } => PredicateTruth::from_bool(
            pair_property(left, right, variable, property)
                .map(|actual| actual != &Value::Null)
                .unwrap_or(false),
        ),
        Predicate::PropertyIn {
            variable,
            property,
            values,
        } => predicate_in_truth_with_prepared(
            predicate,
            pair_property(left, right, variable, property),
            values,
            prepared,
        ),
        Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. }
        | Predicate::ExpressionRegexMatch { .. } => {
            unreachable!("caller must verify can_evaluate_pair_predicate")
        }
    })
}

pub fn evaluate_predicate(
    predicate: &Predicate,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    binding: &Binding,
    observer: &dyn ExecutionObserver,
) -> Result<bool> {
    evaluate_predicate_with_memory(
        predicate,
        catalog,
        store,
        binding,
        observer,
        AdjacencyReadMemory {
            budget_bytes: DEFAULT_BLOCKING_OPERATOR_MEMORY_BYTES,
            account: None,
        },
    )
}

pub fn evaluate_predicate_with_memory(
    predicate: &Predicate,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    binding: &Binding,
    observer: &dyn ExecutionObserver,
    adjacency_memory: AdjacencyReadMemory<'_>,
) -> Result<bool> {
    evaluate_predicate_with_context(
        predicate,
        catalog,
        store,
        binding,
        observer,
        adjacency_memory,
        None,
    )
}

pub(crate) fn evaluate_predicate_with_context(
    predicate: &Predicate,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    binding: &Binding,
    observer: &dyn ExecutionObserver,
    adjacency_memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<bool> {
    evaluate_predicate_with_prepared_context(
        predicate,
        binding,
        &PredicateEvaluationContext {
            catalog,
            store,
            observer,
            adjacency_memory,
            task_context,
            prepared: None,
        },
    )
}

pub(crate) fn evaluate_predicate_with_prepared_context(
    predicate: &Predicate,
    binding: &Binding,
    context: &PredicateEvaluationContext<'_>,
) -> Result<bool> {
    crate::pipeline::runtime_checkpoint(context.task_context)?;
    if let Some(task) = context.task_context {
        task.charge_work(1)?;
    }
    Ok(evaluate_predicate_truth(predicate, binding, context)?.is_true())
}

/// Evaluates `conjuncts` exactly as `Predicate::And` over them: in order,
/// stopping at the first false conjunct, true only when every one is true.
pub(crate) fn evaluate_conjunction_with_prepared_context(
    conjuncts: &[&Predicate],
    binding: &Binding,
    context: &PredicateEvaluationContext<'_>,
) -> Result<bool> {
    crate::pipeline::runtime_checkpoint(context.task_context)?;
    if let Some(task) = context.task_context {
        task.charge_work(1)?;
    }
    let mut truth = PredicateTruth::True;
    for conjunct in conjuncts {
        truth = truth.and(evaluate_predicate_truth(conjunct, binding, context)?);
        if truth == PredicateTruth::False {
            break;
        }
    }
    Ok(truth.is_true())
}

pub(crate) struct PredicateEvaluationContext<'a> {
    pub(crate) catalog: &'a Catalog,
    pub(crate) store: &'a dyn GraphExecutionRead,
    pub(crate) observer: &'a dyn ExecutionObserver,
    pub(crate) adjacency_memory: AdjacencyReadMemory<'a>,
    pub(crate) task_context: Option<&'a RuntimeTaskContext>,
    pub(crate) prepared: Option<&'a PreparedPredicate<'a>>,
}

impl<'a> PredicateEvaluationContext<'a> {
    /// The same store and budgets for pattern expressions in the predicate.
    fn expression_graph(&self) -> ExpressionGraph<'a> {
        let budget = std::num::NonZeroUsize::new(self.adjacency_memory.budget_bytes)
            .unwrap_or(std::num::NonZeroUsize::MIN);
        ExpressionGraph {
            store: self.store,
            context: crate::graph_match::MatchContext {
                spill: None,
                catalog: self.catalog,
                observer: self.observer,
                task_context: self.task_context,
                query_memory_bytes: budget,
                blocking_operator_bytes: budget,
            },
            account: self.adjacency_memory.account,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PredicateTruth {
    True,
    False,
    Unknown,
}

impl PredicateTruth {
    pub(super) const fn from_bool(value: bool) -> Self {
        if value {
            Self::True
        } else {
            Self::False
        }
    }

    pub(crate) const fn is_true(self) -> bool {
        matches!(self, Self::True)
    }

    pub(super) const fn not(self) -> Self {
        match self {
            Self::True => Self::False,
            Self::False => Self::True,
            Self::Unknown => Self::Unknown,
        }
    }

    pub(super) const fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
            (Self::True, Self::True) => Self::True,
        }
    }

    pub(super) const fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
            (Self::False, Self::False) => Self::False,
        }
    }
}

pub(super) fn predicate_comparison_truth(
    actual: Option<&Value>,
    expected: &Value,
    compare: impl FnOnce(&Value, &Value) -> bool,
) -> PredicateTruth {
    match actual {
        Some(actual) if actual != &Value::Null && expected != &Value::Null => {
            PredicateTruth::from_bool(compare(actual, expected))
        }
        _ => PredicateTruth::Unknown,
    }
}

/// `<`, `<=`, `>` and `>=`: `NULL` for a `NULL` operand, two durations, or any
/// cross-type temporal comparison (for example `Int` vs `DateTime` or `Date` vs
/// `LocalDateTime`), otherwise HawDB's comparison. Every comparison form
/// (property, parameter, folded literal or general expression) uses this, so
/// `NOT` sees the same truth whether or not planning folded the operand.
pub(crate) fn predicate_ordering_truth(
    actual: Option<&Value>,
    op: ComparisonOp,
    expected: &Value,
) -> PredicateTruth {
    if actual.is_some_and(|actual| hawdb_core::temporal::ordering_is_null(actual, expected)) {
        return PredicateTruth::Unknown;
    }
    predicate_comparison_truth(actual, expected, |actual, expected| {
        compare_property_values(actual, op, expected)
    })
}

fn predicate_in_truth(actual: Option<&Value>, values: &[Value]) -> PredicateTruth {
    let Some(actual) = actual.filter(|actual| *actual != &Value::Null) else {
        return PredicateTruth::Unknown;
    };
    let mut has_null = false;
    for value in values {
        if value == &Value::Null {
            has_null = true;
        } else if value == actual {
            return PredicateTruth::True;
        }
    }
    if has_null {
        PredicateTruth::Unknown
    } else {
        PredicateTruth::False
    }
}

fn predicate_in_truth_with_prepared(
    predicate: &Predicate,
    actual: Option<&Value>,
    values: &[Value],
    prepared: Option<&PreparedPredicate<'_>>,
) -> PredicateTruth {
    if let Some(prepared) = prepared
        && !prepared.in_sets.is_empty()
        && let Some(set) = prepared.find_in_set(predicate)
    {
        let Some(actual) = actual.filter(|actual| *actual != &Value::Null) else {
            return PredicateTruth::Unknown;
        };
        return if set.values.contains(actual) {
            PredicateTruth::True
        } else if set.has_null {
            PredicateTruth::Unknown
        } else {
            PredicateTruth::False
        };
    }
    predicate_in_truth(actual, values)
}

fn predicate_in_truth_prepared(
    predicate: &Predicate,
    actual: Option<&Value>,
    values: &[Value],
    context: &PredicateEvaluationContext<'_>,
) -> PredicateTruth {
    predicate_in_truth_with_prepared(predicate, actual, values, context.prepared)
}

const MAX_STACK_KMP_NEEDLE_BYTES: usize = 64;

#[inline]
fn init_kmp_lps(needle: &[u8], lps: &mut [u8; MAX_STACK_KMP_NEEDLE_BYTES]) {
    let mut prefix = 0usize;
    for i in 1..needle.len() {
        while prefix > 0 && needle[i] != needle[prefix] {
            prefix = lps[prefix - 1] as usize;
        }
        if needle[i] == needle[prefix] {
            prefix += 1;
            lps[i] = prefix as u8;
        }
    }
}

#[inline]
fn kmp_step(
    needle: &[u8],
    lps: &mut [u8; MAX_STACK_KMP_NEEDLE_BYTES],
    lps_ready: &mut bool,
    matched: &mut usize,
    b: u8,
) -> bool {
    if *matched == 0 {
        if b == needle[0] {
            *matched = 1;
            return needle.len() == 1;
        }
        return false;
    }
    if b == needle[*matched] {
        *matched += 1;
        return *matched == needle.len();
    }
    while *matched > 0 && b != needle[*matched] {
        if *matched == 1 {
            *matched = 0;
            break;
        }
        if !*lps_ready {
            init_kmp_lps(needle, lps);
            *lps_ready = true;
        }
        *matched = lps[*matched - 1] as usize;
    }
    if b == needle[*matched] {
        *matched += 1;
        return *matched == needle.len();
    }
    false
}

fn contains_lowercase_needle(haystack: &str, lower_needle: &str) -> bool {
    if lower_needle.is_empty() {
        return true;
    }
    let needle_is_ascii = lower_needle.is_ascii();
    if haystack.is_ascii() && needle_is_ascii {
        return super::string_search::contains_ascii_lowercase(
            haystack.as_bytes(),
            lower_needle.as_bytes(),
        );
    }
    let needle = lower_needle.as_bytes();
    // Fall back for needles larger than the stack KMP table.
    if needle.len() > MAX_STACK_KMP_NEEDLE_BYTES {
        return haystack.to_lowercase().contains(lower_needle);
    }
    let bytes = haystack.as_bytes();
    let mut lps = [0u8; MAX_STACK_KMP_NEEDLE_BYTES];
    let mut lps_ready = false;
    let mut sigma_checked = false;
    let mut matched = 0usize;
    let mut utf8_buf = [0u8; 4];
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b < 0x80 {
            if kmp_step(
                needle,
                &mut lps,
                &mut lps_ready,
                &mut matched,
                b.to_ascii_lowercase(),
            ) {
                return true;
            }
            i += 1;
            continue;
        }
        // U+4000..=U+9FFF (UTF-8 lead bytes 0xE4..=0xE9: CJK Ext A, Yijing
        // Hexagrams, CJK Unified Ideographs) has zero unassigned codepoints in
        // Unicode 16.0 and zero characters affected by `to_lowercase()`.
        if (0xE4..=0xE9).contains(&b) && i + 3 <= bytes.len() {
            if needle_is_ascii {
                matched = 0;
            } else if kmp_step(needle, &mut lps, &mut lps_ready, &mut matched, b)
                || kmp_step(needle, &mut lps, &mut lps_ready, &mut matched, bytes[i + 1])
                || kmp_step(needle, &mut lps, &mut lps_ready, &mut matched, bytes[i + 2])
            {
                return true;
            }
            i += 3;
            continue;
        }
        // `Final_Sigma` (U+03A3, UTF-8 `[0xCE, 0xA3]`) is the sole
        // context-sensitive mapping in `str::to_lowercase`. Scan the remaining
        // tail at most once, only when a byte outside ASCII and
        // U+4000..=U+9FFF is encountered, so ASCII/CJK haystacks stay
        // single-pass while Greek inputs bail out before per-char lowercasing.
        if !sigma_checked {
            sigma_checked = true;
            if bytes[i..].windows(2).any(|w| w == [0xCE, 0xA3]) {
                return haystack.to_lowercase().contains(lower_needle);
            }
        }
        let Some(ch) = haystack[i..].chars().next() else {
            break;
        };
        for lower in ch.to_lowercase() {
            for &lb in lower.encode_utf8(&mut utf8_buf).as_bytes() {
                if kmp_step(needle, &mut lps, &mut lps_ready, &mut matched, lb) {
                    return true;
                }
            }
        }
        i += ch.len_utf8();
    }
    false
}

fn evaluate_predicate_truth(
    predicate: &Predicate,
    binding: &Binding,
    context: &PredicateEvaluationContext<'_>,
) -> Result<PredicateTruth> {
    let catalog = context.catalog;
    let graph = context.expression_graph();
    let evaluate = |expression| {
        evaluate_projection_in_graph(
            expression,
            catalog,
            binding,
            context.adjacency_memory.account,
            Some(&graph),
        )
    };
    Ok(match predicate {
        Predicate::And(predicates) => {
            let mut truth = PredicateTruth::True;
            for predicate in predicates {
                truth = truth.and(evaluate_predicate_truth(predicate, binding, context)?);
                if truth == PredicateTruth::False {
                    break;
                }
            }
            truth
        }
        Predicate::Or(predicates) => {
            let mut truth = PredicateTruth::False;
            for predicate in predicates {
                truth = truth.or(evaluate_predicate_truth(predicate, binding, context)?);
                if truth == PredicateTruth::True {
                    break;
                }
            }
            truth
        }
        Predicate::Not(predicate) => evaluate_predicate_truth(predicate, binding, context)?.not(),
        Predicate::ConstantBool(value) => PredicateTruth::from_bool(*value),
        Predicate::RelationshipExists {
            variable,
            rel_type,
            direction,
            target_label,
        } => PredicateTruth::from_bool(relationship_exists(
            predicate,
            context,
            binding,
            variable,
            rel_type,
            *direction,
            target_label,
        )?),
        Predicate::BoundRelationshipExists {
            source_variable,
            rel_type,
            direction,
            target_variable,
        } => PredicateTruth::from_bool(bound_relationship_exists(
            predicate,
            context,
            binding,
            source_variable,
            rel_type,
            *direction,
            target_variable,
        )?),
        Predicate::IdEq { variable, value } => {
            let actual = binding_id(binding, variable);
            predicate_comparison_truth(actual.as_ref(), value, |actual, expected| {
                actual == expected
            })
        }
        Predicate::IdNotEq { variable, value } => {
            let actual = binding_id(binding, variable);
            predicate_comparison_truth(actual.as_ref(), value, |actual, expected| {
                actual != expected
            })
        }
        Predicate::IdCompare {
            variable,
            op,
            value,
        } => {
            let actual = binding_id(binding, variable);
            predicate_ordering_truth(actual.as_ref(), *op, value)
        }
        Predicate::IdIn { variable, values } => {
            let actual = binding_id(binding, variable);
            predicate_in_truth_prepared(predicate, actual.as_ref(), values, context)
        }
        Predicate::PropertyEq {
            variable,
            property,
            value,
        } => predicate_comparison_truth(
            binding_property(binding, variable, property),
            value,
            |actual, expected| actual == expected,
        ),
        Predicate::PropertyNotEq {
            variable,
            property,
            value,
        } => predicate_comparison_truth(
            binding_property(binding, variable, property),
            value,
            |actual, expected| actual != expected,
        ),
        Predicate::PropertyCompare {
            variable,
            property,
            op,
            value,
        } => predicate_ordering_truth(binding_property(binding, variable, property), *op, value),
        Predicate::ExpressionEq { expression, value } => {
            if let (
                ProjectionExpression::Variable { variable: left },
                ProjectionExpression::Variable { variable: right },
            ) = (expression, value)
                && let Some(equal) = super::value::compare_graph_variables(binding, left, right)
            {
                return Ok(equal
                    .map(PredicateTruth::from_bool)
                    .unwrap_or(PredicateTruth::Unknown));
            }
            let actual = evaluate(expression)?;
            let expected = evaluate(value)?;
            predicate_comparison_truth(
                Some(actual.as_ref()),
                expected.as_ref(),
                |actual, expected| actual == expected,
            )
        }
        Predicate::ExpressionNotEq { expression, value } => {
            if let (
                ProjectionExpression::Variable { variable: left },
                ProjectionExpression::Variable { variable: right },
            ) = (expression, value)
                && let Some(equal) = super::value::compare_graph_variables(binding, left, right)
            {
                return Ok(equal
                    .map(|equal| PredicateTruth::from_bool(!equal))
                    .unwrap_or(PredicateTruth::Unknown));
            }
            let actual = evaluate(expression)?;
            let expected = evaluate(value)?;
            predicate_comparison_truth(
                Some(actual.as_ref()),
                expected.as_ref(),
                |actual, expected| actual != expected,
            )
        }
        Predicate::ExpressionCompare {
            expression,
            op,
            value,
        } => {
            let actual = evaluate(expression)?;
            let expected = evaluate(value)?;
            predicate_ordering_truth(Some(actual.as_ref()), *op, expected.as_ref())
        }
        Predicate::ExpressionContains { expression, value } => {
            let actual = evaluate(expression)?;
            let expected = evaluate(value)?;
            match (actual.as_ref(), expected.as_ref()) {
                (Value::Null, _) | (_, Value::Null) => PredicateTruth::Unknown,
                (Value::String(actual), Value::String(expected)) => {
                    PredicateTruth::from_bool(actual.contains(expected.as_str()))
                }
                _ => PredicateTruth::False,
            }
        }
        Predicate::ExpressionRegexMatch {
            expression,
            pattern,
        } => {
            let actual = evaluate(expression)?;
            match actual.as_ref() {
                Value::Null => PredicateTruth::Unknown,
                Value::String(actual) => PredicateTruth::from_bool(pattern.is_match(actual)),
                actual => {
                    return Err(HawDBError::Execution(format!(
                        "regex match predicate requires a string left operand, got {actual:?}"
                    )))
                }
            }
        }
        Predicate::ExpressionIn { expression, values } => {
            let actual = evaluate(expression)?;
            predicate_in_truth_prepared(predicate, Some(actual.as_ref()), values, context)
        }
        Predicate::PropertyListContains {
            variable,
            property,
            value,
        } => match binding_property(binding, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::List(values)) => {
                PredicateTruth::from_bool(values.iter().any(|actual| actual == value))
            }
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyListContainsLower {
            variable,
            property,
            value,
        } => match binding_property(binding, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::List(values)) => {
                PredicateTruth::from_bool(values.iter().any(|actual| match actual {
                    Value::String(actual) => contains_lowercase_needle(actual, value),
                    _ => false,
                }))
            }
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyContains {
            variable,
            property,
            value,
        } => match binding_property(binding, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::String(actual)) => PredicateTruth::from_bool(actual.contains(value)),
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyStartsWith {
            variable,
            property,
            value,
        } => match binding_property(binding, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::String(actual)) => PredicateTruth::from_bool(actual.starts_with(value)),
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyEndsWith {
            variable,
            property,
            value,
        } => match binding_property(binding, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::String(actual)) => PredicateTruth::from_bool(actual.ends_with(value)),
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyRegexMatch {
            variable,
            property,
            pattern,
        } => match binding_property(binding, variable, property) {
            None | Some(Value::Null) => PredicateTruth::Unknown,
            Some(Value::String(actual)) => PredicateTruth::from_bool(pattern.is_match(actual)),
            Some(_) => PredicateTruth::False,
        },
        Predicate::PropertyIsNull { variable, property } => PredicateTruth::from_bool(
            binding_property(binding, variable, property)
                .map(|actual| actual == &Value::Null)
                .unwrap_or(true),
        ),
        Predicate::PropertyIsNotNull { variable, property } => PredicateTruth::from_bool(
            binding_property(binding, variable, property)
                .map(|actual| actual != &Value::Null)
                .unwrap_or(false),
        ),
        Predicate::PropertyIn {
            variable,
            property,
            values,
        } => predicate_in_truth_prepared(
            predicate,
            binding_property(binding, variable, property),
            values,
            context,
        ),
    })
}

fn relationship_exists(
    predicate: &Predicate,
    context: &PredicateEvaluationContext<'_>,
    binding: &Binding,
    variable: &str,
    rel_type: &str,
    direction: RelationshipDirection,
    target_label: &str,
) -> Result<bool> {
    let catalog = context.catalog;
    let store = context.store;
    let Some(source) = binding.nodes.get(variable) else {
        return Ok(false);
    };
    let (rel_type_id, owned_label_ids, borrowed_label_ids) = if let Some(prepared) =
        context.prepared
        && let Some(resolved) = prepared.find_rel_exists(predicate)
    {
        match resolved {
            ResolvedRelExists::UnknownRelType => return Ok(false),
            ResolvedRelExists::Resolved {
                rel_type_id,
                target_label_ids,
            } => (*rel_type_id, None, target_label_ids.as_deref()),
        }
    } else {
        let rel_type_id = if rel_type.is_empty() {
            None
        } else {
            let Some(rel_type_id) = catalog.rel_type_id(rel_type) else {
                return Ok(false);
            };
            Some(rel_type_id)
        };
        (
            rel_type_id,
            label_ids_for_pattern(catalog, target_label),
            None,
        )
    };
    let target_label_ids = borrowed_label_ids.or(owned_label_ids.as_deref());
    let mut found = false;
    visit_one_hop_relationships_with_context(
        store,
        OneHopRelationshipSpec {
            source: source.id,
            rel_type_id,
            target_label_ids,
            rel_properties: &BTreeMap::new(),
            relationship_scan_filter: None,
            direction,
        },
        context.adjacency_memory,
        context.observer,
        context.task_context,
        &mut |_, _| {
            found = true;
            Ok(ScanControl::Stop)
        },
    )?;
    Ok(found)
}

fn bound_relationship_exists(
    predicate: &Predicate,
    context: &PredicateEvaluationContext<'_>,
    binding: &Binding,
    source_variable: &str,
    rel_type: &str,
    direction: RelationshipDirection,
    target_variable: &str,
) -> Result<bool> {
    let catalog = context.catalog;
    let store = context.store;
    let (Some(source), Some(target)) = (
        binding.nodes.get(source_variable),
        binding.nodes.get(target_variable),
    ) else {
        return Ok(false);
    };
    let rel_type_id = if let Some(prepared) = context.prepared
        && let Some(resolved) = prepared.find_rel_exists(predicate)
    {
        match resolved {
            ResolvedRelExists::UnknownRelType => return Ok(false),
            ResolvedRelExists::Resolved {
                rel_type_id: Some(id),
                ..
            } => *id,
            ResolvedRelExists::Resolved {
                rel_type_id: None, ..
            } => return Ok(false),
        }
    } else {
        let Some(rel_type_id) = catalog.rel_type_id(rel_type) else {
            return Ok(false);
        };
        rel_type_id
    };
    crate::scan::adjacency_exists_with_memory(
        store,
        source.id,
        target.id,
        rel_type_id,
        direction,
        context.adjacency_memory,
        context.task_context,
    )
}

pub fn property_filter_from_predicate(predicate: &Predicate) -> Result<PropertyFilter> {
    match predicate {
        Predicate::And(predicates) => predicates
            .iter()
            .map(property_filter_from_predicate)
            .collect::<Result<Vec<_>>>()
            .map(PropertyFilter::And),
        Predicate::Or(predicates) => predicates
            .iter()
            .map(property_filter_from_predicate)
            .collect::<Result<Vec<_>>>()
            .map(PropertyFilter::Or),
        Predicate::Not(predicate) => property_filter_from_predicate(predicate)
            .map(Box::new)
            .map(PropertyFilter::Not),
        Predicate::IdEq { value, .. } => Ok(PropertyFilter::IdEq {
            value: value.clone(),
        }),
        Predicate::IdNotEq { value, .. } => Ok(PropertyFilter::IdNotEq {
            value: value.clone(),
        }),
        Predicate::IdCompare { op, value, .. } => {
            let (lower, upper) = range_bounds_from_comparison(*op, value.clone());
            Ok(PropertyFilter::IdRange { lower, upper })
        }
        Predicate::IdIn { values, .. } => Ok(PropertyFilter::IdIn {
            values: values.clone(),
        }),
        Predicate::PropertyEq {
            property, value, ..
        } => Ok(PropertyFilter::Eq {
            property: property.clone(),
            value: value.clone(),
        }),
        Predicate::PropertyNotEq {
            property, value, ..
        } => Ok(PropertyFilter::NotEq {
            property: property.clone(),
            value: value.clone(),
        }),
        Predicate::PropertyCompare {
            property,
            op,
            value,
            ..
        } => {
            let (lower, upper) = range_bounds_from_comparison(*op, value.clone());
            Ok(PropertyFilter::Range {
                property: property.clone(),
                lower,
                upper,
            })
        }
        Predicate::ExpressionEq { expression, value } => {
            property_filter_from_default_expression(expression, value, false)
        }
        Predicate::ExpressionNotEq { expression, value } => {
            property_filter_from_default_expression(expression, value, true)
        }
        Predicate::ExpressionCompare { .. }
        | Predicate::ExpressionContains { .. }
        | Predicate::ExpressionRegexMatch { .. }
        | Predicate::ExpressionIn { .. }
        | Predicate::ConstantBool(_)
        | Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. } => Err(HawDBError::Execution(
            "expression predicates are not supported in property filters".to_string(),
        )),
        Predicate::PropertyListContains {
            property, value, ..
        } => Ok(PropertyFilter::ListContains {
            property: property.clone(),
            value: value.clone(),
        }),
        Predicate::PropertyListContainsLower {
            property, value, ..
        } => Ok(PropertyFilter::ListContainsLower {
            property: property.clone(),
            value: value.clone(),
        }),
        Predicate::PropertyContains {
            property, value, ..
        } => Ok(PropertyFilter::Contains {
            property: property.clone(),
            value: value.clone(),
        }),
        Predicate::PropertyStartsWith {
            property, value, ..
        } => Ok(PropertyFilter::StartsWith {
            property: property.clone(),
            value: value.clone(),
        }),
        Predicate::PropertyEndsWith {
            property, value, ..
        } => Ok(PropertyFilter::EndsWith {
            property: property.clone(),
            value: value.clone(),
        }),
        Predicate::PropertyRegexMatch {
            property, pattern, ..
        } => Ok(PropertyFilter::RegexMatch {
            property: property.clone(),
            pattern: pattern.clone(),
        }),
        Predicate::PropertyIsNull { property, .. } => Ok(PropertyFilter::IsNull {
            property: property.clone(),
        }),
        Predicate::PropertyIsNotNull { property, .. } => Ok(PropertyFilter::IsNotNull {
            property: property.clone(),
        }),
        Predicate::PropertyIn {
            property, values, ..
        } => Ok(PropertyFilter::In {
            property: property.clone(),
            values: values.clone(),
        }),
    }
}

pub fn predicate_references_only_variable(predicate: &Predicate, variable: &str) -> bool {
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => predicates
            .iter()
            .all(|predicate| predicate_references_only_variable(predicate, variable)),
        Predicate::Not(predicate) => predicate_references_only_variable(predicate, variable),
        Predicate::IdEq {
            variable: current, ..
        }
        | Predicate::IdNotEq {
            variable: current, ..
        }
        | Predicate::IdCompare {
            variable: current, ..
        }
        | Predicate::IdIn {
            variable: current, ..
        }
        | Predicate::PropertyEq {
            variable: current, ..
        }
        | Predicate::PropertyNotEq {
            variable: current, ..
        }
        | Predicate::PropertyCompare {
            variable: current, ..
        }
        | Predicate::PropertyListContains {
            variable: current, ..
        }
        | Predicate::PropertyListContainsLower {
            variable: current, ..
        }
        | Predicate::PropertyContains {
            variable: current, ..
        }
        | Predicate::PropertyStartsWith {
            variable: current, ..
        }
        | Predicate::PropertyEndsWith {
            variable: current, ..
        }
        | Predicate::PropertyRegexMatch {
            variable: current, ..
        }
        | Predicate::PropertyIsNull {
            variable: current, ..
        }
        | Predicate::PropertyIsNotNull {
            variable: current, ..
        }
        | Predicate::PropertyIn {
            variable: current, ..
        } => current == variable,
        Predicate::ConstantBool(_)
        | Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. }
        | Predicate::ExpressionEq { .. }
        | Predicate::ExpressionNotEq { .. }
        | Predicate::ExpressionCompare { .. }
        | Predicate::ExpressionContains { .. }
        | Predicate::ExpressionRegexMatch { .. } => false,
        Predicate::ExpressionIn { .. } => false,
    }
}

pub fn node_scan_filter_from_predicate(
    predicate: &Predicate,
    variable: &str,
) -> Option<PropertyFilter> {
    if let Predicate::And(predicates) = predicate {
        let mut filters = predicates
            .iter()
            .filter_map(|predicate| node_scan_filter_from_predicate(predicate, variable))
            .collect::<Vec<_>>();
        return match filters.len() {
            0 => None,
            1 => filters.pop(),
            _ => Some(PropertyFilter::And(filters)),
        };
    }
    predicate_references_only_variable(predicate, variable)
        .then(|| property_filter_from_predicate(predicate).ok())
        .flatten()
}

pub fn exact_relationship_scan_filter_from_predicate(
    predicate: &Predicate,
    variable: &str,
) -> Option<PropertyFilter> {
    if let Predicate::And(predicates) = predicate {
        let mut filters = predicates
            .iter()
            .filter_map(|predicate| {
                exact_relationship_scan_filter_from_predicate(predicate, variable)
            })
            .collect::<Vec<_>>();
        return match filters.len() {
            0 => None,
            1 => filters.pop(),
            _ => Some(PropertyFilter::And(filters)),
        };
    }
    if predicate_references_only_variable(predicate, variable) {
        return property_filter_from_predicate(predicate)
            .ok()
            .filter(exact_relationship_scan_filter_is_safe);
    }
    None
}

fn exact_relationship_scan_filter_is_safe(filter: &PropertyFilter) -> bool {
    match filter {
        PropertyFilter::And(filters) | PropertyFilter::Or(filters) => {
            filters.iter().all(exact_relationship_scan_filter_is_safe)
        }
        PropertyFilter::Eq { .. }
        | PropertyFilter::IdEq { .. }
        | PropertyFilter::IdRange { .. }
        | PropertyFilter::IdIn { .. }
        | PropertyFilter::IsNull { .. }
        | PropertyFilter::IsNotNull { .. }
        | PropertyFilter::In { .. }
        | PropertyFilter::Range { .. } => true,
        PropertyFilter::DefaultIfNullOrEq { negated, .. } => !negated,
        PropertyFilter::Not(_)
        | PropertyFilter::IdNotEq { .. }
        | PropertyFilter::NotEq { .. }
        | PropertyFilter::ListContains { .. }
        | PropertyFilter::ListContainsLower { .. }
        | PropertyFilter::Contains { .. }
        | PropertyFilter::StartsWith { .. }
        | PropertyFilter::EndsWith { .. }
        | PropertyFilter::RegexMatch { .. } => false,
    }
}

fn property_filter_from_default_expression(
    expression: &ProjectionExpression,
    value: &ProjectionExpression,
    negated: bool,
) -> Result<PropertyFilter> {
    match (expression, value) {
        (
            ProjectionExpression::DefaultIfNullOrEq {
                property,
                empty,
                default,
                ..
            },
            ProjectionExpression::Literal(value),
        ) => Ok(PropertyFilter::DefaultIfNullOrEq {
            property: property.clone(),
            empty: empty.clone(),
            default: default.clone(),
            value: value.clone(),
            negated,
        }),
        (
            ProjectionExpression::Literal(value),
            ProjectionExpression::DefaultIfNullOrEq {
                property,
                empty,
                default,
                ..
            },
        ) => Ok(PropertyFilter::DefaultIfNullOrEq {
            property: property.clone(),
            empty: empty.clone(),
            default: default.clone(),
            value: value.clone(),
            negated,
        }),
        _ => Err(HawDBError::Execution(
            "expression predicates are not supported in property filters".to_string(),
        )),
    }
}

pub fn relationship_filter_from_properties_and_predicate(
    properties: &BTreeMap<String, Value>,
    predicate: Option<&Predicate>,
) -> Result<Option<PropertyFilter>> {
    Ok(combine_property_filters(
        property_filter_from_properties(properties),
        predicate.map(property_filter_from_predicate).transpose()?,
    ))
}

fn range_bounds_from_comparison(op: ComparisonOp, value: Value) -> ValueRangeBounds {
    match op {
        ComparisonOp::Lt => (None, Some((value, false))),
        ComparisonOp::Lte => (None, Some((value, true))),
        ComparisonOp::Gt => (Some((value, false)), None),
        ComparisonOp::Gte => (Some((value, true)), None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The planner routes a relationship mutation to row evaluation exactly
    /// when the storage filter conversion would refuse its predicate.
    #[test]
    fn property_filter_conversion_agrees_with_the_planner_check() {
        let property = |name: &str| Predicate::PropertyEq {
            variable: "r".into(),
            property: name.into(),
            value: Value::Int(1),
        };
        let is_null = Predicate::PropertyIsNull {
            variable: "r".into(),
            property: "p".into(),
        };
        let expression = Predicate::ExpressionCompare {
            expression: ProjectionExpression::Literal(Value::Int(1)),
            op: ComparisonOp::Lt,
            value: ProjectionExpression::Literal(Value::Int(2)),
        };
        for predicate in [
            property("p"),
            is_null.clone(),
            Predicate::Or(vec![property("p"), is_null.clone()]),
            Predicate::Not(Box::new(Predicate::And(vec![property("p"), is_null]))),
            Predicate::ConstantBool(false),
            Predicate::Or(vec![property("p"), Predicate::ConstantBool(true)]),
            Predicate::And(vec![property("q"), expression.clone()]),
            Predicate::ExpressionEq {
                expression: ProjectionExpression::Literal(Value::Int(1)),
                value: ProjectionExpression::Literal(Value::Int(1)),
            },
            expression,
        ] {
            assert_eq!(
                property_filter_from_predicate(&predicate).is_ok(),
                predicate.is_property_filter(),
                "{predicate:?}"
            );
        }
    }

    #[test]
    fn evaluates_nested_projection_expression_without_rebuilding_projection() {
        let expression = ProjectionExpression::Coalesce(vec![
            ProjectionExpression::Literal(Value::Null),
            ProjectionExpression::Lower(Box::new(ProjectionExpression::Left {
                expression: Box::new(ProjectionExpression::Literal(Value::String(
                    "HAWDB".to_string(),
                ))),
                length: 3,
            })),
        ]);
        let binding = Binding {
            values: BTreeMap::new(),
            nodes: BTreeMap::new().into(),
            relationships: BTreeMap::new().into(),
        };

        let value = evaluate_projection_expression(&expression, &Catalog::default(), &binding)
            .expect("nested projection expression should evaluate");

        assert_eq!(value, Value::String("haw".to_string()));
    }

    #[test]
    fn lowers_conjunctive_predicates_into_storage_filters() {
        let predicate = Predicate::And(vec![
            Predicate::PropertyEq {
                variable: "memory".to_string(),
                property: "space".to_string(),
                value: Value::String("default".to_string()),
            },
            Predicate::PropertyCompare {
                variable: "memory".to_string(),
                property: "importance".to_string(),
                op: ComparisonOp::Gte,
                value: Value::Float(0.5),
            },
        ]);

        let filter = property_filter_from_predicate(&predicate).expect("lowered filter");

        assert!(matches!(
            filter,
            PropertyFilter::And(filters)
                if matches!(filters.as_slice(), [
                    PropertyFilter::Eq { property, .. },
                    PropertyFilter::Range {
                        property: range_property,
                        lower: Some((Value::Float(value), true)),
                        upper: None,
                    },
                ] if property == "space" && range_property == "importance" && *value == 0.5)
        ));
    }

    #[test]
    fn pair_predicate_matches_merged_binding_with_shadowing_and_in_sets() {
        use crate::QueryMemoryLedger;
        use hawdb_storage_contracts::{NodeId, NodeRecord, RelId, RelRecord};
        use std::collections::BTreeSet;
        use std::num::NonZeroUsize;

        let make_node = |id: u64, props: BTreeMap<String, Value>| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::new(),
            properties: props,
        };
        let make_rel = |id: u64, props: BTreeMap<String, Value>| RelRecord {
            id: RelId(id),
            rel_type: hawdb_core::RelTypeId(1),
            source: NodeId(1),
            target: NodeId(2),
            properties: props,
        };
        let left = Binding {
            values: BTreeMap::new(),
            nodes: BTreeMap::from([
                (
                    "a".to_string(),
                    make_node(
                        1,
                        BTreeMap::from([
                            ("id".to_string(), Value::Int(10)),
                            ("name".to_string(), Value::String("alpha-beta".to_string())),
                        ]),
                    ),
                ),
                (
                    "shared".to_string(),
                    make_node(2, BTreeMap::from([("v".to_string(), Value::Int(1))])),
                ),
            ])
            .into(),
            relationships: BTreeMap::new().into(),
        };
        let right = Binding {
            values: BTreeMap::new(),
            nodes: BTreeMap::from([(
                "b".to_string(),
                make_node(
                    3,
                    BTreeMap::from([
                        ("id".to_string(), Value::Int(20)),
                        ("tag".to_string(), Value::String("beta".to_string())),
                    ]),
                ),
            )])
            .into(),
            relationships: BTreeMap::from([(
                "shared".to_string(),
                make_rel(9, BTreeMap::from([("v".to_string(), Value::Int(999))])),
            )])
            .into(),
        };
        let mut merged_nodes = left.nodes.clone();
        merged_nodes.extend_shared(&right.nodes);
        let mut merged_rels = left.relationships.clone();
        merged_rels.extend_shared(&right.relationships);
        let merged = Binding {
            values: BTreeMap::new(),
            nodes: merged_nodes,
            relationships: merged_rels,
        };

        let in_values: Vec<Value> = (0..12).map(Value::Int).collect();
        let predicates = vec![
            Predicate::ExpressionCompare {
                expression: ProjectionExpression::Property {
                    variable: "a".to_string(),
                    property: "id".to_string(),
                },
                op: ComparisonOp::Lt,
                value: ProjectionExpression::Property {
                    variable: "b".to_string(),
                    property: "id".to_string(),
                },
            },
            Predicate::ExpressionContains {
                expression: ProjectionExpression::Property {
                    variable: "a".to_string(),
                    property: "name".to_string(),
                },
                value: ProjectionExpression::Property {
                    variable: "b".to_string(),
                    property: "tag".to_string(),
                },
            },
            Predicate::ExpressionContains {
                expression: ProjectionExpression::Property {
                    variable: "a".to_string(),
                    property: "missing".to_string(),
                },
                value: ProjectionExpression::Property {
                    variable: "b".to_string(),
                    property: "tag".to_string(),
                },
            },
            Predicate::PropertyEq {
                variable: "shared".to_string(),
                property: "v".to_string(),
                value: Value::Int(1),
            },
            Predicate::IdEq {
                variable: "shared".to_string(),
                value: Value::Int(2),
            },
            Predicate::PropertyIn {
                variable: "a".to_string(),
                property: "id".to_string(),
                values: in_values.clone(),
            },
            Predicate::ExpressionIn {
                expression: ProjectionExpression::Property {
                    variable: "b".to_string(),
                    property: "id".to_string(),
                },
                values: in_values,
            },
            Predicate::PropertyIsNull {
                variable: "a".to_string(),
                property: "missing".to_string(),
            },
            Predicate::PropertyIsNotNull {
                variable: "a".to_string(),
                property: "id".to_string(),
            },
        ];

        let catalog = Catalog::default();
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(64 * 1024).unwrap());
        let account = ledger.account(
            crate::QueryMemoryClass::BlockingState,
            "pair predicate test",
            NonZeroUsize::new(64 * 1024).unwrap(),
        );
        let store = crate::batch::tests::store::ReadFixture::default();
        let observer = crate::observer::NoopExecutionObserver;
        for predicate in &predicates {
            assert!(can_evaluate_pair_predicate(predicate));
            let prepared =
                PreparedPredicate::with_memory_account(predicate, &catalog, Some(&account));
            let expected = prepared
                .evaluate_with_context(
                    &catalog,
                    &store,
                    &merged,
                    &observer,
                    AdjacencyReadMemory {
                        budget_bytes: 64 * 1024,
                        account: Some(&account),
                    },
                    None,
                )
                .unwrap();
            let actual = prepared
                .evaluate_pair_conjuncts_with_context(&[predicate], &left, &right, None)
                .unwrap();
            assert_eq!(actual, expected, "predicate={predicate:?}");
        }

        assert!(!can_evaluate_pair_predicate(
            &Predicate::RelationshipExists {
                variable: "a".to_string(),
                rel_type: "KNOWS".to_string(),
                direction: RelationshipDirection::Outgoing,
                target_label: String::new(),
            }
        ));
        assert!(!can_evaluate_pair_predicate(
            &Predicate::BoundRelationshipExists {
                source_variable: "a".to_string(),
                rel_type: "KNOWS".to_string(),
                direction: RelationshipDirection::Outgoing,
                target_variable: "b".to_string(),
            }
        ));

        // Undeclared variable in ExpressionEq must raise the same error as evaluate_with_context.
        let missing_var_pred = Predicate::ExpressionEq {
            expression: ProjectionExpression::Property {
                variable: "ghost".to_string(),
                property: "id".to_string(),
            },
            value: ProjectionExpression::Literal(Value::Int(1)),
        };
        let prepared_missing =
            PreparedPredicate::with_memory_account(&missing_var_pred, &catalog, Some(&account));
        let expected_err = prepared_missing
            .evaluate_with_context(
                &catalog,
                &store,
                &merged,
                &observer,
                AdjacencyReadMemory {
                    budget_bytes: 64 * 1024,
                    account: Some(&account),
                },
                None,
            )
            .unwrap_err();
        let actual_err = prepared_missing
            .evaluate_pair_conjuncts_with_context(&[&missing_var_pred], &left, &right, None)
            .unwrap_err();
        assert_eq!(actual_err.to_string(), expected_err.to_string());
    }

    #[test]
    fn contains_lowercase_needle_streaming_matches_std_to_lowercase_unicode() {
        use hawdb_storage_contracts::NodeId;
        use std::collections::BTreeSet;

        // Explicit edge matrix: expanding U+0130 (`İ` -> `i\u{0307}`), `Final_Sigma`
        // (`Σ`), overlapping KMP prefixes, uppercase needle chars, CJK, emoji,
        // accented Latin, empty needle, 64-byte stack limit, and >64-byte fallback.
        let needle_64 = "a".repeat(64);
        let needle_65 = "a".repeat(65);
        let hay_long = format!("中文前缀{}中文后缀", "A".repeat(70));
        let hay_miss_long = format!("中文前缀{}中文后缀", "A".repeat(63));
        let pairs: Vec<(&str, &str)> = vec![
            // Empty needle
            ("", ""),
            ("中文", ""),
            // Expanding U+0130 (`İ` -> `"i\u{0307}"`)
            ("İ", "i"),
            ("İ", "\u{0307}"),
            ("İ", "i\u{0307}"),
            ("İx", "ix"),
            ("İx", "i\u{0307}x"),
            ("İstanbul", "i\u{0307}stanbul"),
            ("İstanbul", "istanbul"),
            // Context-sensitive Final_Sigma (`Σ` U+03A3)
            ("Σ", "σ"),
            ("Σ", "ς"),
            ("ΟΔΥΣΣΕΥΣ", "οδυσσευς"),
            ("ΟΔΥΣΣΕΥΣ", "οδυσσευσ"),
            ("ΣΑ", "σα"),
            // Overlapping prefixes (must not drop match on backtrack)
            ("中文aaab", "aab"),
            ("中文abababac", "ababac"),
            ("ÉÉÉx", "ééx"),
            ("日本語αααβ", "ααβ"),
            // Uppercase characters inside needle (must return false)
            ("中文Abc", "Abc"),
            ("中文abc", "ABC"),
            ("日本語", "A"),
            // CJK, emoji, accented Latin, Cyrillic, Greek
            ("图数据库HawDB🔥引擎", "hawdb"),
            ("图数据库HawDB🔥引擎", "数据库"),
            ("图数据库HawDB🔥引擎", "🔥引擎"),
            ("图数据库HawDB🔥引擎", "missing"),
            ("Café 🚀 Résumé", "café"),
            ("Café 🚀 Résumé", "résumé"),
            ("Café 🚀 Résumé", "🚀 r"),
            ("ПРИВЕТ мир", "привет"),
            // UTF-8 byte expansion where haystack.len() < needle.len()
            ("İ", "i\u{0307}"),
            // Non-ASCII prefix before Final_Sigma (U+03A3)
            ("İΣ", "i\u{0307}ς"),
            ("İΣa", "i\u{0307}σa"),
            // Kelvin sign (U+212A) lowercases to ASCII 'k'
            ("知识K引擎", "k"),
            ("知识K引擎", "k引"),
            // 64-byte stack KMP boundary & 65-byte fallback
            (&hay_long, &needle_64),
            (&hay_long, &needle_65),
            (&hay_miss_long, &needle_64),
            (&hay_miss_long, &needle_65),
        ];
        for (haystack, needle) in &pairs {
            let expected = haystack.to_lowercase().contains(needle);
            let actual = contains_lowercase_needle(haystack, needle);
            assert_eq!(
                actual, expected,
                "mismatch for haystack={haystack:?} needle={needle:?}"
            );
        }

        // Verify the U+4000..=U+9FFF raw-byte fast path invariant directly
        // against the toolchain's Unicode tables.
        let mut utf8 = [0u8; 4];
        for ch in '\u{4000}'..='\u{9FFF}' {
            let lead = ch.encode_utf8(&mut utf8).as_bytes()[0];
            assert!(
                (0xE4..=0xE9).contains(&lead),
                "unexpected lead byte 0x{lead:02X} for U+{:04X}",
                ch as u32
            );
            let mut lower = ch.to_lowercase();
            assert!(
                lower.next() == Some(ch) && lower.next().is_none(),
                "U+{:04X} changed under to_lowercase()",
                ch as u32
            );
        }

        // End-to-end `PropertyListContainsLower` predicate parity.
        let mut catalog = Catalog::default();
        let tag_node = NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::new(),
            properties: BTreeMap::from([(
                "tags".to_string(),
                Value::List(vec![
                    Value::String("图数据库HawDB".to_string()),
                    Value::String("İzmir".to_string()),
                    Value::String("ΟΔΥΣΣΕΥΣ".to_string()),
                    Value::String("🚀Alpha".to_string()),
                    Value::Null,
                    Value::Int(42),
                ]),
            )]),
        };
        let mut binding = Binding::values(BTreeMap::new());
        binding.nodes.insert("n".to_string(), tag_node);
        let store = crate::batch::tests::store::ReadFixture::default();
        let observer = crate::observer::NoopExecutionObserver;
        for (needle, expected) in [
            ("hawdb", true),
            ("数据库", true),
            ("i\u{0307}z", true),
            ("iz", false),
            ("οδυσσευς", true),
            ("🚀alpha", true),
            ("ALPHA", false),
            ("absent", false),
        ] {
            let pred = Predicate::PropertyListContainsLower {
                variable: "n".to_string(),
                property: "tags".to_string(),
                value: needle.to_string(),
            };
            let got = evaluate_predicate(&pred, &catalog, &store, &binding, &observer).unwrap();
            assert_eq!(
                got, expected,
                "PropertyListContainsLower mismatch for {needle:?}"
            );
        }
        let _ = &mut catalog;
    }
}
