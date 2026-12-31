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

//! Borrow existing values until projection row admission. Computed values own
//! an independently admitted working-memory lease until the output takes them.

use super::*;
use crate::binding::map_memory_bytes;
use crate::{QueryMemoryAccount, QueryMemoryLease};
use hawdb_core::{MAX_LIST_EXPRESSION_WORK, MAX_UNACCOUNTED_LIST_BYTES};
use std::borrow::Cow;

#[cfg(test)]
mod conversion_tests;
mod json;
#[cfg(test)]
mod label_tests;
mod list;
#[cfg(test)]
mod math_reduce_tests;
mod pattern;
mod temporal;

pub(crate) use pattern::ExpressionGraph;

pub(crate) struct ProjectedValue<'a> {
    value: Cow<'a, Value>,
    _allocation: Option<QueryMemoryLease>,
}

impl<'a> ProjectedValue<'a> {
    pub(crate) fn borrowed(value: &'a Value) -> Self {
        Self {
            value: Cow::Borrowed(value),
            _allocation: None,
        }
    }

    pub(crate) fn scalar(value: Value) -> Self {
        Self {
            value: Cow::Owned(value),
            _allocation: None,
        }
    }

    /// Numeric projection eligibility permits borrowed payloads and inline
    /// scalars only. No computed allocation can cross this lending boundary.
    pub(crate) fn into_source_ref(self) -> hawdb_core::ValueRef<'a> {
        use hawdb_core::ValueRef;
        match self.value {
            Cow::Borrowed(value) => value.as_ref(),
            Cow::Owned(Value::Null) => ValueRef::Null,
            Cow::Owned(Value::Bool(value)) => ValueRef::Bool(value),
            Cow::Owned(Value::Int(value)) => ValueRef::Int(value),
            Cow::Owned(Value::Float(value)) => ValueRef::Float(value),
            Cow::Owned(Value::Decimal(value)) => ValueRef::Decimal(value),
            Cow::Owned(Value::Uuid(value)) => ValueRef::Uuid(value),
            Cow::Owned(_) => unreachable!("native numeric projections never allocate payloads"),
        }
    }

    /// The value this projection lends without owning, if any.
    pub(crate) fn lent(&self) -> Option<&'a Value> {
        match self.value {
            Cow::Borrowed(value) => Some(value),
            Cow::Owned(_) => None,
        }
    }

    /// Whether turning this borrowed value into an owned key can copy a
    /// variable-width payload. Scalar and inline temporal values stay on the
    /// cheap path; strings, containers and boxed durations take a checkpoint.
    pub(crate) fn requires_materialization_checkpoint(&self) -> bool {
        matches!(
            &*self.value,
            Value::String(_)
                | Value::Binary(_)
                | Value::Vector(_)
                | Value::List(_)
                | Value::Map(_)
                | Value::Duration(_)
        )
    }

    /// The caller must admit the complete owned output row before this copy.
    pub(crate) fn into_owned(self) -> Value {
        self.value.into_owned()
    }

    /// The destination owns its value slot before this payload is moved or copied.
    /// Computed values and prepared keys use distinct accounts on the same ledger.
    pub(crate) fn into_owned_accounted(mut self, target: &mut QueryMemoryLease) -> Result<Value> {
        let payload = crate::binding::value_memory_bytes(&self.value)
            .saturating_sub(std::mem::size_of::<Value>());
        if let Some(allocation) = self._allocation.as_mut() {
            allocation.transfer_to(allocation.bytes(), target, payload)?;
        } else {
            target.grow(payload)?;
        }
        Ok(self.value.into_owned())
    }
}

impl AsRef<Value> for ProjectedValue<'_> {
    fn as_ref(&self) -> &Value {
        &self.value
    }
}

fn allocated<'a>(
    bytes: usize,
    account: Option<&QueryMemoryAccount>,
    create: impl FnOnce() -> Value,
) -> Result<ProjectedValue<'a>> {
    let allocation = account.map(|account| account.reserve(bytes)).transpose()?;
    Ok(ProjectedValue {
        value: Cow::Owned(create()),
        _allocation: allocation,
    })
}

/// Returns `true` when `value.to_lowercase()` is guaranteed to be identical to
/// `value` without allocating. ASCII checks run in a single byte scan; any
/// non-ASCII suffix verifies each character's `char::to_lowercase()` yields
/// only itself (which also rejects `'Σ'` so `Final_Sigma` falls back to
/// `str::to_lowercase()`).
fn is_already_lowercase(value: &str) -> bool {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte >= 0x80 {
            return value[index..].chars().all(|ch| {
                if ch.is_ascii() {
                    !ch.is_ascii_uppercase()
                } else {
                    let mut lower = ch.to_lowercase();
                    lower.next() == Some(ch) && lower.next().is_none()
                }
            });
        }
        if byte.is_ascii_uppercase() {
            return false;
        }
        index += 1;
    }
    true
}

fn lowered<'a>(value: &str, account: Option<&QueryMemoryAccount>) -> Result<ProjectedValue<'a>> {
    if value.is_ascii() {
        let bytes = std::mem::size_of::<Value>().saturating_add(value.len());
        return allocated(bytes, account, || {
            let mut out = value.to_owned();
            out.make_ascii_lowercase();
            Value::String(out)
        });
    }
    // Unicode case conversion may expand UTF-8. Count the output before its
    // allocation; contextual final sigma has the same byte width as sigma.
    let bytes = value
        .chars()
        .flat_map(char::to_lowercase)
        .fold(std::mem::size_of::<Value>(), |total, value| {
            total.saturating_add(value.len_utf8())
        });
    allocated(bytes, account, || Value::String(value.to_lowercase()))
}

struct ValueDescription<'a> {
    value: &'a Value,
    bounded: bool,
}

impl std::fmt::Debug for ValueDescription<'_> {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.bounded {
            match self.value {
                Value::String(_) => return output.write_str("String(..)"),
                Value::Binary(_) => return output.write_str("Binary(..)"),
                Value::Vector(_) => return output.write_str("Vector(..)"),
                Value::List(_) => return output.write_str("List(..)"),
                Value::Map(_) => return output.write_str("Map(..)"),
                _ => {}
            }
        }
        std::fmt::Debug::fmt(self.value, output)
    }
}

fn description<'a>(value: &'a Value, account: Option<&QueryMemoryAccount>) -> ValueDescription<'a> {
    ValueDescription {
        value,
        bounded: account.is_some(),
    }
}

fn scoped_truth(value: &Value, account: Option<&QueryMemoryAccount>) -> Result<PredicateTruth> {
    if matches!(value, Value::Bool(_) | Value::Null) {
        scalar_truth(value)
    } else {
        Err(HawDBError::Execution(format!(
            "CASE condition requires a boolean value, got {:?}",
            description(value, account)
        )))
    }
}

pub(crate) fn evaluate_projection_borrowed<'a>(
    expression: &'a ProjectionExpression,
    catalog: &'a Catalog,
    binding: &'a Binding,
    account: Option<&QueryMemoryAccount>,
) -> Result<ProjectedValue<'a>> {
    evaluate_projection_in_graph(expression, catalog, binding, account, None)
}

/// Evaluates `expression` with read access to the graph snapshot, which
/// pattern expressions and `startNode`/`endNode` of relationship values
/// need. Without it they fail.
pub(crate) fn evaluate_projection_in_graph<'a>(
    expression: &'a ProjectionExpression,
    catalog: &'a Catalog,
    binding: &'a Binding,
    account: Option<&QueryMemoryAccount>,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<ProjectedValue<'a>> {
    evaluate_projection_in_graph_with_work(
        expression,
        catalog,
        binding,
        account,
        &ListWork::default(),
        graph,
    )
}

/// Evaluates `expression` sharing a caller-owned [`ListWork`] counter across
/// nested dispatched and generic subexpressions (such as `COALESCE` children).
pub(in crate::expression) fn evaluate_projection_in_graph_with_work<'a>(
    expression: &'a ProjectionExpression,
    catalog: &'a Catalog,
    binding: &'a Binding,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<ProjectedValue<'a>> {
    evaluate_scoped(expression, catalog, binding, None, account, work, graph)
}

/// Work and unaccounted memory spent by list expressions in one evaluation,
/// bounded by [`MAX_LIST_EXPRESSION_WORK`] and [`MAX_UNACCOUNTED_LIST_BYTES`].
#[derive(Default)]
pub(in crate::expression) struct ListWork {
    units: std::cell::Cell<usize>,
    unaccounted_bytes: std::cell::Cell<usize>,
}

impl ListWork {
    pub(super) fn remaining(&self) -> usize {
        MAX_LIST_EXPRESSION_WORK.saturating_sub(self.units.get())
    }

    pub(in crate::expression) fn charge(&self, units: usize) -> Result<()> {
        let total = self
            .units
            .get()
            .checked_add(units)
            .filter(|total| *total <= MAX_LIST_EXPRESSION_WORK)
            .ok_or_else(|| {
                HawDBError::Execution(format!(
                    "list expressions exceed the work limit of {MAX_LIST_EXPRESSION_WORK} units"
                ))
            })?;
        self.units.set(total);
        Ok(())
    }

    /// Charges bytes materialized without a query memory account. The total
    /// is cumulative for the evaluation, so it bounds peak usage as well.
    pub(super) fn charge_unaccounted(&self, bytes: usize) -> Result<()> {
        let total = self
            .unaccounted_bytes
            .get()
            .checked_add(bytes)
            .filter(|total| *total <= MAX_UNACCOUNTED_LIST_BYTES)
            .ok_or_else(|| {
                HawDBError::Execution(format!(
                    "list expressions exceed {MAX_UNACCOUNTED_LIST_BYTES} bytes without a query memory account"
                ))
            })?;
        self.unaccounted_bytes.set(total);
        Ok(())
    }
}

/// Elements bound by enclosing list comprehensions, innermost first.
#[derive(Clone, Copy)]
struct ListLocals<'a> {
    name: &'a str,
    value: &'a Value,
    parent: Option<&'a ListLocals<'a>>,
}

impl<'a> ListLocals<'a> {
    fn get(&self, name: &str) -> Option<&'a Value> {
        let mut current = Some(self);
        while let Some(frame) = current {
            if frame.name == name {
                return Some(frame.value);
            }
            current = frame.parent;
        }
        None
    }
}

fn evaluate_scoped<'a>(
    expression: &'a ProjectionExpression,
    catalog: &'a Catalog,
    binding: &'a Binding,
    locals: Option<&'a ListLocals<'a>>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<ProjectedValue<'a>> {
    let evaluate =
        |expression| evaluate_scoped(expression, catalog, binding, locals, account, work, graph);
    match expression {
        ProjectionExpression::Case {
            operand,
            branches,
            otherwise,
        } => {
            let operand = operand.as_deref().map(evaluate).transpose()?;
            for (condition, result) in branches {
                let condition = evaluate(condition)?;
                let matches = if let Some(operand) = &operand {
                    predicate_comparison_truth(
                        Some(operand.as_ref()),
                        condition.as_ref(),
                        |left, right| left == right,
                    )
                    .is_true()
                } else {
                    scoped_truth(condition.as_ref(), account)?.is_true()
                };
                if matches {
                    return evaluate(result);
                }
            }
            otherwise
                .as_deref()
                .map(evaluate)
                .transpose()
                .map(|value| value.unwrap_or_else(|| ProjectedValue::scalar(Value::Null)))
        }
        ProjectionExpression::Binary { left, op, right } => {
            match (left.as_ref(), *op, right.as_ref()) {
                (
                    ProjectionExpression::Variable { variable: left },
                    ScalarBinaryOp::Eq | ScalarBinaryOp::NotEq,
                    ProjectionExpression::Variable { variable: right },
                ) => {
                    if let Some(equal) = super::compare_graph_variables(binding, left, right) {
                        return Ok(ProjectedValue::scalar(match equal {
                            Some(equal) => Value::Bool(if *op == ScalarBinaryOp::Eq {
                                equal
                            } else {
                                !equal
                            }),
                            None => Value::Null,
                        }));
                    }
                }
                (
                    ProjectionExpression::Variable { variable },
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(items),
                ) => {
                    if let Some(result) =
                        super::graph_variable_in_list(binding, variable, items, work)?
                    {
                        return Ok(ProjectedValue::scalar(result));
                    }
                }
                _ => {}
            }
            if *op == ScalarBinaryOp::Add
                && matches!(
                    left.as_ref(),
                    ProjectionExpression::Binary {
                        op: ScalarBinaryOp::Add,
                        ..
                    }
                )
            {
                return add_chain(left, right, evaluate, account, work);
            }
            binary(left, *op, right, evaluate, account, work)
        }
        ProjectionExpression::List(elements) => {
            let mut output = list::ListBuilder::new(account, work, elements.len())?;
            for element in elements {
                work.charge(1)?;
                output.push_projected(evaluate(element)?)?;
            }
            Ok(output.finish())
        }
        ProjectionExpression::ListFunction {
            function,
            arguments,
        } => {
            if *function == hawdb_core::ListFunction::Head
                && let [ProjectionExpression::ListComprehension(comprehension)] =
                    arguments.as_slice()
            {
                return evaluate_list_comprehension_first(
                    comprehension,
                    catalog,
                    binding,
                    locals,
                    account,
                    work,
                    graph,
                );
            }
            list::function(*function, arguments, evaluate, account, work)
        }
        ProjectionExpression::StringFunction {
            function,
            arguments,
            pattern,
        } => {
            if arguments.len() <= 4 {
                let mut stack_values: [Option<ProjectedValue<'_>>; 4] = [None, None, None, None];
                for (slot, argument) in stack_values.iter_mut().zip(arguments.iter()) {
                    *slot = Some(evaluate(argument)?);
                }
                let mut stack_refs: [&Value; 4] = [&Value::Null; 4];
                for (dest, slot) in stack_refs
                    .iter_mut()
                    .zip(stack_values.iter())
                    .take(arguments.len())
                {
                    let value_ref = slot.as_ref().expect("evaluated argument").as_ref();
                    if let Value::String(text) = value_ref {
                        work.charge(text.len())?;
                    }
                    *dest = value_ref;
                }
                let mut allocation = account
                    .map(|a| a.reserve(std::mem::size_of::<Value>()))
                    .transpose()?;
                let value = function.apply_prepared(
                    &stack_refs[..arguments.len()],
                    pattern.as_deref(),
                    |bytes| {
                        work.charge(bytes.saturating_add(1))?;
                        match &mut allocation {
                            Some(lease) => lease.grow(bytes),
                            None => work.charge_unaccounted(bytes),
                        }
                    },
                )?;
                Ok(ProjectedValue {
                    value: Cow::Owned(value),
                    _allocation: allocation,
                })
            } else {
                let values = arguments
                    .iter()
                    .map(&evaluate)
                    .collect::<Result<Vec<_>>>()?;
                let mut refs = Vec::with_capacity(values.len());
                for value in &values {
                    let value_ref = value.as_ref();
                    if let Value::String(text) = value_ref {
                        work.charge(text.len())?;
                    }
                    refs.push(value_ref);
                }
                let mut allocation = account
                    .map(|a| a.reserve(std::mem::size_of::<Value>()))
                    .transpose()?;
                let value = function.apply_prepared(&refs, pattern.as_deref(), |bytes| {
                    work.charge(bytes.saturating_add(1))?;
                    match &mut allocation {
                        Some(lease) => lease.grow(bytes),
                        None => work.charge_unaccounted(bytes),
                    }
                })?;
                Ok(ProjectedValue {
                    value: Cow::Owned(value),
                    _allocation: allocation,
                })
            }
        }
        ProjectionExpression::Conversion { function, argument } => {
            conversion(*function, evaluate(argument)?.as_ref(), account, work)
        }
        ProjectionExpression::ListQuantifier(quantifier) => {
            evaluate_list_quantifier(quantifier, catalog, binding, locals, account, work, graph)
        }
        ProjectionExpression::ListComprehension(comprehension) => {
            if let Some(range_args) = list::range_arguments(&comprehension.list) {
                let Some(range) = list::eval_range(range_args, evaluate, account, work)? else {
                    return Ok(ProjectedValue::scalar(Value::Null));
                };
                let mut output = list::ListBuilder::new(account, work, range.len())?;
                for item in range.iter() {
                    work.charge(1)?;
                    let value = Value::Int(item);
                    let frame = ListLocals {
                        name: &comprehension.variable,
                        value: &value,
                        parent: locals,
                    };
                    if let Some(predicate) = &comprehension.predicate {
                        let truth = evaluate_scoped(
                            predicate,
                            catalog,
                            binding,
                            Some(&frame),
                            account,
                            work,
                            graph,
                        )?;
                        if !list_comprehension_where_keep(truth.as_ref(), account)? {
                            continue;
                        }
                    }
                    match &comprehension.projection {
                        Some(projection) => output.push_projected(evaluate_scoped(
                            projection,
                            catalog,
                            binding,
                            Some(&frame),
                            account,
                            work,
                            graph,
                        )?)?,
                        None => output.push_cloned(&value)?,
                    }
                }
                return Ok(output.finish());
            }
            let list = evaluate(&comprehension.list)?;
            let values = match list.as_ref() {
                Value::Null => return Ok(ProjectedValue::scalar(Value::Null)),
                Value::List(values) => values,
                value => {
                    return Err(HawDBError::Execution(format!(
                        "list comprehension requires a list, got {:?}",
                        description(value, account)
                    )))
                }
            };
            let mut output = list::ListBuilder::new(account, work, values.len())?;
            for value in values {
                work.charge(1)?;
                let frame = ListLocals {
                    name: &comprehension.variable,
                    value,
                    parent: locals,
                };
                if let Some(predicate) = &comprehension.predicate {
                    let truth = evaluate_scoped(
                        predicate,
                        catalog,
                        binding,
                        Some(&frame),
                        account,
                        work,
                        graph,
                    )?;
                    if !list_comprehension_where_keep(truth.as_ref(), account)? {
                        continue;
                    }
                }
                match &comprehension.projection {
                    Some(projection) => output.push_projected(evaluate_scoped(
                        projection,
                        catalog,
                        binding,
                        Some(&frame),
                        account,
                        work,
                        graph,
                    )?)?,
                    None => output.push_cloned(value)?,
                }
            }
            Ok(output.finish())
        }
        ProjectionExpression::NumericFunction { function, argument } => function
            .apply(evaluate(argument)?.as_ref())
            .map(ProjectedValue::scalar),
        ProjectionExpression::Reduce(reduce) => {
            evaluate_reduce(reduce, catalog, binding, locals, account, work, graph)
        }
        ProjectionExpression::RelationshipEndpoint {
            endpoint,
            variable,
            endpoints,
        } => relationship_endpoint(
            *endpoint,
            variable,
            endpoints.as_ref(),
            catalog,
            binding,
            account,
            graph,
        ),
        ProjectionExpression::RelationshipValueEndpoint {
            endpoint,
            relationship,
            visibility,
        } => pattern::relationship_value_endpoint(
            *endpoint,
            evaluate(relationship)?.as_ref(),
            visibility.as_deref(),
            catalog,
            account,
            graph,
            pattern::EndpointMode::Evaluate,
        ),
        ProjectionExpression::Pattern(pattern) => pattern::evaluate(
            pattern,
            pattern::Scope {
                catalog,
                binding,
                locals,
                account,
                work,
            },
            graph,
        ),
        ProjectionExpression::LocalVariable { name, property } => {
            let value = locals.and_then(|locals| locals.get(name)).ok_or_else(|| {
                HawDBError::Execution(format!(
                    "missing list comprehension variable '{name}' during projection"
                ))
            })?;
            match (property, value) {
                (None, value) => Ok(ProjectedValue::borrowed(value)),
                (Some(_), Value::Null) => Ok(ProjectedValue::scalar(Value::Null)),
                (Some(property), Value::Map(values)) => Ok(values
                    .get(property)
                    .map(ProjectedValue::borrowed)
                    .unwrap_or_else(|| ProjectedValue::scalar(Value::Null))),
                (Some(property), value) if hawdb_core::temporal::is_temporal(value) => {
                    temporal::scalar_property(value, property, account).map(ProjectedValue::scalar)
                }
                (Some(_), value) => Err(HawDBError::Execution(format!(
                    "property access on list comprehension variable '{name}' requires a map value, got {:?}",
                    description(value, account)
                ))),
            }
        }
        ProjectionExpression::ListIndex { list, index } => {
            if matches!(index.as_ref(), ProjectionExpression::Literal(Value::Int(0)))
                && let ProjectionExpression::ListComprehension(comprehension) = list.as_ref()
            {
                return evaluate_list_comprehension_first(
                    comprehension,
                    catalog,
                    binding,
                    locals,
                    account,
                    work,
                    graph,
                );
            }
            let list = evaluate(list)?;
            let index = evaluate(index)?;
            list::index(list, index.as_ref(), account)
        }
        ProjectionExpression::TemporalFunction {
            function,
            arguments,
        } => temporal::function(*function, arguments, evaluate, account, work),
        ProjectionExpression::PropertyAccess { expression, key } => {
            temporal::property(evaluate(expression)?, key, account)
        }
        ProjectionExpression::MapLiteral(entries) => {
            temporal::map_literal(entries, evaluate, account, work)
        }
        ProjectionExpression::ListSlice { list, start, end } => {
            let list = evaluate(list)?;
            let start = start.as_deref().map(evaluate).transpose()?;
            let end = end.as_deref().map(evaluate).transpose()?;
            list::slice(
                list,
                start.as_ref().map(AsRef::as_ref),
                end.as_ref().map(AsRef::as_ref),
                account,
                work,
            )
        }
        ProjectionExpression::Not(child) => Ok(ProjectedValue::scalar(truth_value(
            scoped_truth(evaluate(child)?.as_ref(), account)?.not(),
        ))),
        ProjectionExpression::IsNull {
            expression,
            negated,
        } => {
            if let ProjectionExpression::Variable { variable } = expression.as_ref()
                && let Some(identity) = super::graph_variable_identity(binding, variable)
            {
                return Ok(ProjectedValue::scalar(Value::Bool(
                    identity.is_none() != *negated,
                )));
            }
            Ok(ProjectedValue::scalar(Value::Bool(
                (evaluate(expression)?.as_ref() == &Value::Null) != *negated,
            )))
        }
        ProjectionExpression::Variable { variable } => {
            if let Some(node) = binding.nodes.get(variable) {
                return allocated(node_value_bytes(node, catalog), account, || {
                    node_value(node, catalog)
                });
            }
            if let Some(relationship) = binding.relationships.get(variable) {
                return allocated(
                    relationship_value_bytes(relationship, catalog),
                    account,
                    || relationship_value(relationship, catalog),
                );
            }
            if binding.values.get(variable) == Some(&Value::Null) {
                return Ok(ProjectedValue::scalar(Value::Null));
            }
            Err(HawDBError::Execution(format!(
                "missing variable '{variable}' during projection"
            )))
        }
        ProjectionExpression::Property { variable, property } => {
            require_variable(binding, variable)?;
            Ok(binding_property(binding, variable, property)
                .map(ProjectedValue::borrowed)
                .unwrap_or_else(|| ProjectedValue::scalar(Value::Null)))
        }
        ProjectionExpression::Id { variable }
            if binding.values.get(variable) == Some(&Value::Null)
                && !binding_has_variable(binding, variable) =>
        {
            Ok(ProjectedValue::scalar(Value::Null))
        }
        ProjectionExpression::Id { variable } => binding_id(binding, variable)
            .map(ProjectedValue::scalar)
            .ok_or_else(|| {
                HawDBError::Execution(format!("missing variable '{variable}' during projection"))
            }),
        ProjectionExpression::RelationshipType { variable }
            if binding.values.get(variable) == Some(&Value::Null)
                && !binding_has_variable(binding, variable) =>
        {
            Ok(ProjectedValue::scalar(Value::Null))
        }
        ProjectionExpression::RelationshipType { variable } => {
            let relationship = binding.relationships.get(variable).ok_or_else(|| {
                HawDBError::Execution(format!("missing variable '{variable}' during projection"))
            })?;
            match catalog.rel_type_name(relationship.rel_type) {
                Some(name) => allocated(std::mem::size_of::<Value>() + name.len(), account, || {
                    Value::String(name.into())
                }),
                None => Ok(ProjectedValue::scalar(Value::Null)),
            }
        }
        ProjectionExpression::Label { variable, .. }
            if binding.values.get(variable) == Some(&Value::Null)
                && !binding_has_variable(binding, variable) =>
        {
            Ok(ProjectedValue::scalar(Value::Null))
        }
        ProjectionExpression::Label { function, variable } => {
            entity_label(*function, variable, binding, catalog, account)
        }
        ProjectionExpression::Literal(value) => Ok(ProjectedValue::borrowed(value)),
        ProjectionExpression::Coalesce(expressions) => {
            for expression in expressions {
                let value = evaluate(expression)?;
                if value.as_ref() != &Value::Null {
                    return Ok(value);
                }
            }
            Ok(ProjectedValue::scalar(Value::Null))
        }
        ProjectionExpression::JsonString {
            expression,
            path,
            null_on_error,
        } => json::select(
            evaluate(expression)?.as_ref(),
            path,
            json::Selection::String,
            *null_on_error,
            account,
        ),
        ProjectionExpression::JsonValue {
            expression,
            path,
            null_on_non_scalar,
            null_on_error,
        } => {
            let selection = if *null_on_non_scalar {
                json::Selection::NullableScalar
            } else {
                json::Selection::Scalar
            };
            json::select(
                evaluate(expression)?.as_ref(),
                path,
                selection,
                *null_on_error,
                account,
            )
        }
        ProjectionExpression::Left { expression, length } => {
            let value = evaluate(expression)?;
            match value.as_ref() {
                Value::Null => Ok(ProjectedValue::scalar(Value::Null)),
                Value::String(text) => {
                    let Some((byte_end, _)) = text.char_indices().nth(*length) else {
                        return Ok(value);
                    };
                    let bytes = std::mem::size_of::<Value>().saturating_add(byte_end);
                    allocated(bytes, account, || {
                        Value::String(text[..byte_end].to_owned())
                    })
                }
                value => Err(HawDBError::Execution(format!(
                    "LEFT expression requires a string value, got {:?}",
                    description(value, account)
                ))),
            }
        }
        ProjectionExpression::VectorDistance {
            metric,
            left,
            right,
        } => {
            let left = evaluate(left)?;
            let right = evaluate(right)?;
            let distance = metric.evaluate(left.as_ref().as_ref(), right.as_ref().as_ref())?;
            Ok(ProjectedValue::scalar(
                distance.map_or(Value::Null, Value::Float),
            ))
        }
        ProjectionExpression::Lower(expression) => {
            let value = evaluate(expression)?;
            match value.as_ref() {
                Value::Null => Ok(ProjectedValue::scalar(Value::Null)),
                Value::String(text) => {
                    if is_already_lowercase(text) {
                        Ok(value)
                    } else {
                        lowered(text, account)
                    }
                }
                value => Err(HawDBError::Execution(format!(
                    "LOWER expression requires a string value, got {:?}",
                    description(value, account)
                ))),
            }
        }
        ProjectionExpression::DatePart {
            part,
            variable,
            property,
        } => {
            require_variable(binding, variable)?;
            match binding_property(binding, variable, property) {
                Some(Value::Int(nanos)) => Ok(ProjectedValue::scalar(Value::Int(
                    timestamp_date_part(*part, *nanos),
                ))),
                Some(Value::Null) | None => Ok(ProjectedValue::scalar(Value::Null)),
                Some(value) => Err(HawDBError::Execution(format!(
                    "date_part requires an integer timestamp value, got {:?}",
                    description(value, account)
                ))),
            }
        }
        ProjectionExpression::DefaultIfNullOrEq {
            variable,
            property,
            empty,
            default,
        } => {
            require_variable(binding, variable)?;
            let value = binding_property(binding, variable, property);
            Ok(ProjectedValue::borrowed(match value {
                None | Some(Value::Null) => default,
                Some(value) if value.as_ref() == empty => default,
                Some(value) => value,
            }))
        }
        ProjectionExpression::DefaultIfNull {
            variable,
            property,
            default,
        } => {
            require_variable(binding, variable)?;
            Ok(ProjectedValue::borrowed(
                match binding_property(binding, variable, property) {
                    None | Some(Value::Null) => default,
                    Some(value) => value,
                },
            ))
        }
        ProjectionExpression::CasePropertyNotNullOrEq {
            variable,
            property,
            empty,
            non_empty,
            null_or_empty,
        } => {
            require_variable(binding, variable)?;
            let value = binding_property(binding, variable, property)
                .map(Value::as_ref)
                .unwrap_or(ValueRef::Null);
            Ok(ProjectedValue::borrowed(
                if !value.is_null() && value != empty {
                    non_empty
                } else {
                    null_or_empty
                },
            ))
        }
        ProjectionExpression::CasePropertyEqualsRank {
            variable,
            property,
            branches,
            default,
        } => {
            require_variable(binding, variable)?;
            let value = binding_property(binding, variable, property)
                .map(Value::as_ref)
                .unwrap_or(ValueRef::Null);
            Ok(ProjectedValue::borrowed(
                branches
                    .iter()
                    .find(|(candidate, _)| value == candidate)
                    .map(|(_, rank)| rank)
                    .unwrap_or(default),
            ))
        }
        ProjectionExpression::CaseLowerPropertyDefault {
            variable,
            property,
            default,
        } => {
            require_variable(binding, variable)?;
            match binding_property(binding, variable, property) {
                Some(full @ Value::String(value)) => {
                    if is_already_lowercase(value) {
                        Ok(ProjectedValue::borrowed(full))
                    } else {
                        lowered(value, account)
                    }
                }
                Some(Value::Null) | None => Ok(ProjectedValue::borrowed(default)),
                Some(value) => Err(HawDBError::Execution(format!(
                    "CASE lower-default requires a string value, got {:?}",
                    description(value, account)
                ))),
            }
        }
        ProjectionExpression::CaseCoalesceDifferenceFloorZero { variable, terms } => {
            require_variable(binding, variable)?;
            Ok(ProjectedValue::scalar(Value::Int(
                coalesce_difference(binding, variable, terms)?.max(0),
            )))
        }
        ProjectionExpression::CaseEntitySearchRank(expression) => {
            if !binding_has_variable(binding, &expression.variable) {
                return Err(HawDBError::Execution(format!(
                    "missing variable '{}' during projection",
                    expression.variable
                )));
            }
            let name_matches =
                match binding_property(binding, &expression.variable, &expression.name_property) {
                    Some(Value::String(name)) => {
                        if name.is_ascii() {
                            let matches_value = |target: &Value| {
                                matches!(
                                    target,
                                    Value::String(expected)
                                        if name.len() == expected.len()
                                            && name
                                                .bytes()
                                                .zip(expected.bytes())
                                                .all(|(actual, expected)| {
                                                    actual.to_ascii_lowercase() == expected
                                                })
                                )
                            };
                            matches_value(&expression.raw_query)
                                || matches_value(&expression.normalized_query)
                        } else if name.contains('Σ') {
                            // `str::to_lowercase()` applies contextual Final_Sigma
                            // mapping, which `char::to_lowercase()` cannot see.
                            let lowered = lowered(name, account)?;
                            lowered.as_ref() == &expression.raw_query
                                || lowered.as_ref() == &expression.normalized_query
                        } else {
                            let matches_value = |target: &Value| {
                                matches!(
                                    target,
                                    Value::String(expected)
                                        if name
                                            .chars()
                                            .flat_map(char::to_lowercase)
                                            .eq(expected.chars())
                                )
                            };
                            matches_value(&expression.raw_query)
                                || matches_value(&expression.normalized_query)
                        }
                    }
                    None | Some(Value::Null) => false,
                    Some(value) => {
                        return Err(HawDBError::Execution(format!(
                            "LOWER expression requires a string value, got {:?}",
                            description(value, account)
                        )))
                    }
                };
            if name_matches {
                return Ok(ProjectedValue::borrowed(&expression.exact_rank));
            }
            let alias_matches =
                match binding_property(binding, &expression.variable, &expression.aliases_property)
                {
                    Some(Value::List(values)) => {
                        values.iter().any(|alias| alias == &expression.raw_input)
                    }
                    _ => false,
                };
            Ok(ProjectedValue::borrowed(if alias_matches {
                &expression.alias_rank
            } else {
                &expression.fallback_rank
            }))
        }
        ProjectionExpression::CaseColumnSearchRank(expression) => {
            let column = column(binding, &expression.column)?;
            let matches = |query: &Value| {
                predicate_comparison_truth(Some(column), query, |left, right| left == right)
                    .is_true()
            };
            if matches(&expression.raw_query) || matches(&expression.normalized_query) {
                return Ok(ProjectedValue::borrowed(&expression.exact_rank));
            }
            let contains = matches!((column, &expression.raw_query), (Value::String(value), Value::String(query)) if value.contains(query))
                || matches!((column, &expression.normalized_query), (Value::String(value), Value::String(query)) if value.contains(query));
            Ok(ProjectedValue::borrowed(if contains {
                &expression.contains_rank
            } else {
                &expression.fallback_rank
            }))
        }
        ProjectionExpression::ColumnDefaultIfNullOrEq {
            column: name,
            property,
            empty,
            default,
        } => {
            let value = match column(binding, name)? {
                Value::Map(values) => values.get(property),
                Value::Null => None,
                value => {
                    return Err(HawDBError::Execution(format!(
                        "column default expression requires a map value, got {:?}",
                        description(value, account)
                    )))
                }
            };
            Ok(ProjectedValue::borrowed(match value {
                None | Some(Value::Null) => default,
                Some(value) if value.as_ref() == empty => default,
                Some(value) => value,
            }))
        }
        ProjectionExpression::ColumnValueDefaultIfNull {
            column: name,
            default,
        } => {
            let value = column(binding, name)?;
            Ok(ProjectedValue::borrowed(if value == &Value::Null {
                default
            } else {
                value
            }))
        }
        ProjectionExpression::ColumnValueCasePropertyNotNullOrEq {
            column: name,
            empty,
            non_empty,
            null_or_empty,
        } => {
            let value = column(binding, name)?;
            Ok(ProjectedValue::borrowed(
                if value == &Value::Null || value == empty {
                    null_or_empty
                } else {
                    non_empty
                },
            ))
        }
        ProjectionExpression::Column(name) => column(binding, name).map(ProjectedValue::borrowed),
        ProjectionExpression::ColumnProperty {
            column: name,
            property,
        } => match column(binding, name)? {
            Value::Map(values) => Ok(values
                .get(property)
                .map(ProjectedValue::borrowed)
                .unwrap_or_else(|| ProjectedValue::scalar(Value::Null))),
            Value::Null => Ok(ProjectedValue::scalar(Value::Null)),
            value if hawdb_core::temporal::is_temporal(value) => {
                temporal::scalar_property(value, property, account).map(ProjectedValue::scalar)
            }
            value => Err(HawDBError::Execution(format!(
                "column property projection requires a map value, got {:?}",
                description(value, account)
            ))),
        },
        ProjectionExpression::Path {
            function,
            column: name,
        } => path_function(function, column(binding, name)?, account),
    }
}

fn expr_cannot_fail_scalar(
    expression: &ProjectionExpression,
    local_var: &str,
    binding: &Binding,
) -> bool {
    match expression {
        ProjectionExpression::Literal(_) => true,
        ProjectionExpression::LocalVariable {
            name,
            property: None,
        } => name == local_var,
        ProjectionExpression::Property { variable, .. } | ProjectionExpression::Id { variable } => {
            binding_declares_variable(binding, variable)
        }
        ProjectionExpression::Column(name) => binding.values.contains_key(name),
        _ => false,
    }
}

fn expr_cannot_fail_boolean(
    expression: &ProjectionExpression,
    local_var: &str,
    binding: &Binding,
) -> bool {
    match expression {
        ProjectionExpression::IsNull { expression, .. } => {
            expr_cannot_fail_scalar(expression, local_var, binding)
        }
        ProjectionExpression::Not(child) => expr_cannot_fail_boolean(child, local_var, binding),
        ProjectionExpression::Binary {
            left,
            op: ScalarBinaryOp::And | ScalarBinaryOp::Or,
            right,
        } => {
            expr_cannot_fail_boolean(left, local_var, binding)
                && expr_cannot_fail_boolean(right, local_var, binding)
        }
        ProjectionExpression::Binary {
            left,
            op:
                ScalarBinaryOp::Eq
                | ScalarBinaryOp::NotEq
                | ScalarBinaryOp::Lt
                | ScalarBinaryOp::Lte
                | ScalarBinaryOp::Gt
                | ScalarBinaryOp::Gte
                | ScalarBinaryOp::Contains
                | ScalarBinaryOp::StartsWith
                | ScalarBinaryOp::EndsWith
                | ScalarBinaryOp::ListContains,
            right,
        } => {
            expr_cannot_fail_scalar(left, local_var, binding)
                && expr_cannot_fail_scalar(right, local_var, binding)
        }
        _ => false,
    }
}

/// Evaluates `[x IN list WHERE pred | proj][0]` / `head([x IN list WHERE pred | proj])`
/// without allocating a `ListBuilder` or cloning matches after the first.
/// Short-circuits immediately on the first match whenever trailing elements are
/// proven unable to raise predicate, projection, or list-work errors.
fn list_comprehension_where_keep(
    truth: &Value,
    account: Option<&QueryMemoryAccount>,
) -> Result<bool> {
    match truth {
        Value::Bool(value) => Ok(*value),
        Value::Null => Ok(false),
        value => Err(HawDBError::Execution(format!(
            "list comprehension WHERE requires a boolean value, got {:?}",
            description(value, account)
        ))),
    }
}

fn evaluate_list_comprehension_first<'a>(
    comprehension: &'a hawdb_plan_cypher::ListComprehensionProjection,
    catalog: &'a Catalog,
    binding: &'a Binding,
    locals: Option<&'a ListLocals<'a>>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<ProjectedValue<'a>> {
    if let Some(range_args) = list::range_arguments(&comprehension.list) {
        let Some(range) = list::eval_range(
            range_args,
            |expression| {
                evaluate_scoped(expression, catalog, binding, locals, account, work, graph)
            },
            account,
            work,
        )?
        else {
            return Ok(ProjectedValue::scalar(Value::Null));
        };
        let list_len = range.len();
        if list_len == 0 {
            return Ok(ProjectedValue::scalar(Value::Null));
        }
        let pred_cannot_fail = comprehension.predicate.as_ref().is_none_or(|predicate| {
            expr_cannot_fail_boolean(predicate, &comprehension.variable, binding)
        });
        let proj_cannot_fail = comprehension.projection.as_ref().is_none_or(|projection| {
            expr_cannot_fail_scalar(projection, &comprehension.variable, binding)
        });
        let can_short_circuit =
            pred_cannot_fail && proj_cannot_fail && list_len <= work.remaining();
        let mut first: Option<ProjectedValue<'static>> = None;
        for (index, item) in range.iter().enumerate() {
            work.charge(1)?;
            let value = Value::Int(item);
            let frame = ListLocals {
                name: &comprehension.variable,
                value: &value,
                parent: locals,
            };
            if let Some(predicate) = &comprehension.predicate {
                let truth = evaluate_scoped(
                    predicate,
                    catalog,
                    binding,
                    Some(&frame),
                    account,
                    work,
                    graph,
                )?;
                if !list_comprehension_where_keep(truth.as_ref(), account)? {
                    continue;
                }
            }
            if first.is_none() {
                let matched = match &comprehension.projection {
                    Some(projection) => {
                        let projected = evaluate_scoped(
                            projection,
                            catalog,
                            binding,
                            Some(&frame),
                            account,
                            work,
                            graph,
                        )?;
                        own_first_projected(projected, account, work)?
                    }
                    None => ProjectedValue::scalar(Value::Int(item)),
                };
                first = Some(matched);
                if can_short_circuit {
                    work.charge(list_len.saturating_sub(index + 1))?;
                    break;
                }
            } else if let Some(projection) = &comprehension.projection
                && !proj_cannot_fail
            {
                let _ = evaluate_scoped(
                    projection,
                    catalog,
                    binding,
                    Some(&frame),
                    account,
                    work,
                    graph,
                )?;
            }
        }
        return Ok(first.unwrap_or_else(|| ProjectedValue::scalar(Value::Null)));
    }
    let list = evaluate_scoped(
        &comprehension.list,
        catalog,
        binding,
        locals,
        account,
        work,
        graph,
    )?;
    let list_len = match list.as_ref() {
        Value::Null => return Ok(ProjectedValue::scalar(Value::Null)),
        Value::List(values) => values.len(),
        value => {
            return Err(HawDBError::Execution(format!(
                "list comprehension requires a list, got {:?}",
                description(value, account)
            )))
        }
    };
    if list_len == 0 {
        return Ok(ProjectedValue::scalar(Value::Null));
    }
    let pred_cannot_fail = comprehension.predicate.as_ref().is_none_or(|predicate| {
        expr_cannot_fail_boolean(predicate, &comprehension.variable, binding)
    });
    let proj_cannot_fail = comprehension.projection.as_ref().is_none_or(|projection| {
        expr_cannot_fail_scalar(projection, &comprehension.variable, binding)
    });
    let can_short_circuit = pred_cannot_fail && proj_cannot_fail && list_len <= work.remaining();

    let ProjectedValue {
        value: list_value,
        _allocation: list_allocation,
    } = list;
    match list_value {
        Cow::Borrowed(Value::List(values)) => {
            let mut first: Option<ProjectedValue<'a>> = None;
            for (index, value) in values.iter().enumerate() {
                work.charge(1)?;
                let frame = ListLocals {
                    name: &comprehension.variable,
                    value,
                    parent: locals,
                };
                if let Some(predicate) = &comprehension.predicate {
                    let truth = evaluate_scoped(
                        predicate,
                        catalog,
                        binding,
                        Some(&frame),
                        account,
                        work,
                        graph,
                    )?;
                    let keep = match truth.as_ref() {
                        Value::Bool(value) => *value,
                        Value::Null => false,
                        value => {
                            return Err(HawDBError::Execution(format!(
                                "list comprehension WHERE requires a boolean value, got {:?}",
                                description(value, account)
                            )))
                        }
                    };
                    if !keep {
                        continue;
                    }
                }
                if first.is_none() {
                    let matched = match &comprehension.projection {
                        Some(projection) => {
                            let projected = evaluate_scoped(
                                projection,
                                catalog,
                                binding,
                                Some(&frame),
                                account,
                                work,
                                graph,
                            )?;
                            own_first_projected(projected, account, work)?
                        }
                        None => ProjectedValue::borrowed(value),
                    };
                    first = Some(matched);
                    if can_short_circuit {
                        work.charge(list_len.saturating_sub(index + 1))?;
                        break;
                    }
                } else if let Some(projection) = &comprehension.projection
                    && !proj_cannot_fail
                {
                    let _ = evaluate_scoped(
                        projection,
                        catalog,
                        binding,
                        Some(&frame),
                        account,
                        work,
                        graph,
                    )?;
                }
            }
            Ok(first.unwrap_or_else(|| ProjectedValue::scalar(Value::Null)))
        }
        Cow::Owned(Value::List(mut values)) => {
            let mut first_index: Option<usize> = None;
            let mut first_projected: Option<ProjectedValue<'static>> = None;
            for (index, value) in values.iter().enumerate() {
                work.charge(1)?;
                let frame = ListLocals {
                    name: &comprehension.variable,
                    value,
                    parent: locals,
                };
                if let Some(predicate) = &comprehension.predicate {
                    let truth = evaluate_scoped(
                        predicate,
                        catalog,
                        binding,
                        Some(&frame),
                        account,
                        work,
                        graph,
                    )?;
                    let keep = match truth.as_ref() {
                        Value::Bool(value) => *value,
                        Value::Null => false,
                        value => {
                            return Err(HawDBError::Execution(format!(
                                "list comprehension WHERE requires a boolean value, got {:?}",
                                description(value, account)
                            )))
                        }
                    };
                    if !keep {
                        continue;
                    }
                }
                if first_index.is_none() && first_projected.is_none() {
                    match &comprehension.projection {
                        None => first_index = Some(index),
                        Some(projection) => {
                            let projected = evaluate_scoped(
                                projection,
                                catalog,
                                binding,
                                Some(&frame),
                                account,
                                work,
                                graph,
                            )?;
                            first_projected = Some(own_first_projected(projected, account, work)?);
                        }
                    }
                    if can_short_circuit {
                        work.charge(list_len.saturating_sub(index + 1))?;
                        break;
                    }
                } else if let Some(projection) = &comprehension.projection
                    && !proj_cannot_fail
                {
                    let _ = evaluate_scoped(
                        projection,
                        catalog,
                        binding,
                        Some(&frame),
                        account,
                        work,
                        graph,
                    )?;
                }
            }
            if let Some(projected) = first_projected {
                return Ok(projected);
            }
            Ok(match first_index {
                Some(index) => ProjectedValue {
                    value: Cow::Owned(values.swap_remove(index)),
                    _allocation: list_allocation,
                },
                None => ProjectedValue::scalar(Value::Null),
            })
        }
        _ => unreachable!("list comprehension requires a list"),
    }
}

fn own_first_projected(
    projected: ProjectedValue<'_>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
) -> Result<ProjectedValue<'static>> {
    let needs_allocation = projected.requires_materialization_checkpoint();
    let ProjectedValue { value, _allocation } = projected;
    match value {
        Cow::Owned(value) => Ok(ProjectedValue {
            value: Cow::Owned(value),
            _allocation,
        }),
        Cow::Borrowed(value) if !needs_allocation => Ok(ProjectedValue::scalar(value.clone())),
        Cow::Borrowed(value) => {
            let bytes = crate::binding::value_memory_bytes(value);
            if account.is_none() {
                work.charge_unaccounted(bytes)?;
            }
            allocated(bytes, account, || value.clone())
        }
    }
}

/// Folds `reduce(accumulator = initial, variable IN list | expression)` left
/// to right. Each step owns its accumulator under the working-memory account
/// (or the unaccounted-bytes limit), so a growing string or list stays
/// charged; every element is one list work unit, as for comprehensions.
fn update_quantifier_state(
    quantifier: hawdb_core::ListQuantifier,
    result: &Value,
    account: Option<&QueryMemoryAccount>,
    seen_null: &mut bool,
    true_count: &mut usize,
) -> Result<Option<Value>> {
    use hawdb_core::ListQuantifier;

    let matched = match result {
        Value::Bool(value) => Some(*value),
        Value::Null => None,
        value => {
            return Err(HawDBError::Execution(format!(
                "{}() predicate requires a boolean value, got {:?}",
                quantifier.function_name(),
                description(value, account)
            )))
        }
    };
    Ok(match (quantifier, matched) {
        (ListQuantifier::All, Some(false)) | (ListQuantifier::None, Some(true)) => {
            Some(Value::Bool(false))
        }
        (ListQuantifier::Any, Some(true)) => Some(Value::Bool(true)),
        (ListQuantifier::Single, Some(true)) => {
            *true_count += 1;
            (*true_count >= 2).then_some(Value::Bool(false))
        }
        (_, None) => {
            *seen_null = true;
            None
        }
        _ => None,
    })
}

fn finish_list_quantifier(
    quantifier: hawdb_core::ListQuantifier,
    seen_null: bool,
    true_count: usize,
) -> Value {
    use hawdb_core::ListQuantifier;

    if seen_null {
        return Value::Null;
    }
    match quantifier {
        ListQuantifier::All | ListQuantifier::None => Value::Bool(true),
        ListQuantifier::Any => Value::Bool(false),
        ListQuantifier::Single => Value::Bool(true_count == 1),
    }
}

fn evaluate_list_quantifier<'a>(
    quantifier: &'a hawdb_plan_cypher::ListQuantifierProjection,
    catalog: &'a Catalog,
    binding: &'a Binding,
    locals: Option<&'a ListLocals<'a>>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<ProjectedValue<'a>> {
    if let Some(range_args) = list::range_arguments(&quantifier.list) {
        let Some(range) = list::eval_range(
            range_args,
            |expression| {
                evaluate_scoped(expression, catalog, binding, locals, account, work, graph)
            },
            account,
            work,
        )?
        else {
            return Ok(ProjectedValue::scalar(Value::Null));
        };
        let mut seen_null = false;
        let mut true_count = 0usize;
        for item in range.iter() {
            if let Some(graph) = graph {
                crate::pipeline::runtime_checkpoint(graph.context.task_context)?;
            }
            work.charge(1)?;
            let value = Value::Int(item);
            let frame = ListLocals {
                name: &quantifier.variable,
                value: &value,
                parent: locals,
            };
            let result = evaluate_scoped(
                &quantifier.predicate,
                catalog,
                binding,
                Some(&frame),
                account,
                work,
                graph,
            )?;
            if let Some(outcome) = update_quantifier_state(
                quantifier.quantifier,
                result.as_ref(),
                account,
                &mut seen_null,
                &mut true_count,
            )? {
                return Ok(ProjectedValue::scalar(outcome));
            }
        }
        return Ok(ProjectedValue::scalar(finish_list_quantifier(
            quantifier.quantifier,
            seen_null,
            true_count,
        )));
    }
    let list = evaluate_scoped(
        &quantifier.list,
        catalog,
        binding,
        locals,
        account,
        work,
        graph,
    )?;
    let values = match list.as_ref() {
        Value::Null => return Ok(ProjectedValue::scalar(Value::Null)),
        Value::List(values) => values,
        value => {
            return Err(HawDBError::Execution(format!(
                "{}() requires a list, got {:?}",
                quantifier.quantifier.function_name(),
                description(value, account)
            )))
        }
    };
    let mut seen_null = false;
    let mut true_count = 0usize;
    for value in values {
        if let Some(graph) = graph {
            crate::pipeline::runtime_checkpoint(graph.context.task_context)?;
        }
        work.charge(1)?;
        let frame = ListLocals {
            name: &quantifier.variable,
            value,
            parent: locals,
        };
        let result = evaluate_scoped(
            &quantifier.predicate,
            catalog,
            binding,
            Some(&frame),
            account,
            work,
            graph,
        )?;
        if let Some(outcome) = update_quantifier_state(
            quantifier.quantifier,
            result.as_ref(),
            account,
            &mut seen_null,
            &mut true_count,
        )? {
            return Ok(ProjectedValue::scalar(outcome));
        }
    }
    Ok(ProjectedValue::scalar(finish_list_quantifier(
        quantifier.quantifier,
        seen_null,
        true_count,
    )))
}

fn evaluate_reduce<'a>(
    reduce: &'a hawdb_plan_cypher::ReduceProjection,
    catalog: &'a Catalog,
    binding: &'a Binding,
    locals: Option<&'a ListLocals<'a>>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<ProjectedValue<'a>> {
    // A computed value keeps the reservation it was built under; a borrowed
    // or inline one is charged before it is copied.
    let own = |value: ProjectedValue<'_>| -> Result<(Value, Option<QueryMemoryLease>)> {
        let ProjectedValue { value, _allocation } = value;
        if _allocation.is_some() {
            return Ok((value.into_owned(), _allocation));
        }
        let bytes = crate::binding::value_memory_bytes(&value);
        match account {
            Some(account) => {
                let lease = account.reserve(bytes)?;
                Ok((value.into_owned(), Some(lease)))
            }
            // The unaccounted total is cumulative; an inline scalar copies no
            // payload, so long numeric folds stay within it.
            None => {
                work.charge_unaccounted(bytes.saturating_sub(std::mem::size_of::<Value>()))?;
                Ok((value.into_owned(), None))
            }
        }
    };
    let initial = evaluate_scoped(
        &reduce.initial,
        catalog,
        binding,
        locals,
        account,
        work,
        graph,
    )?;
    if let Some(range_args) = list::range_arguments(&reduce.list) {
        let Some(range) = list::eval_range(
            range_args,
            |expression| {
                evaluate_scoped(expression, catalog, binding, locals, account, work, graph)
            },
            account,
            work,
        )?
        else {
            return Ok(ProjectedValue::scalar(Value::Null));
        };
        let (mut accumulated, mut allocation) = own(initial)?;
        for item in range.iter() {
            work.charge(1)?;
            let item_value = Value::Int(item);
            let accumulator = ListLocals {
                name: &reduce.accumulator,
                value: &accumulated,
                parent: locals,
            };
            let element = ListLocals {
                name: &reduce.variable,
                value: &item_value,
                parent: Some(&accumulator),
            };
            let next = evaluate_scoped(
                &reduce.expression,
                catalog,
                binding,
                Some(&element),
                account,
                work,
                graph,
            )?;
            let (value, lease) = own(next)?;
            accumulated = value;
            allocation = lease;
        }
        return Ok(ProjectedValue {
            value: Cow::Owned(accumulated),
            _allocation: allocation,
        });
    }
    let list = evaluate_scoped(&reduce.list, catalog, binding, locals, account, work, graph)?;
    let values = match list.as_ref() {
        Value::Null => return Ok(ProjectedValue::scalar(Value::Null)),
        Value::List(values) => values,
        value => {
            return Err(HawDBError::Execution(format!(
                "reduce() requires a list, got {:?}",
                description(value, account)
            )))
        }
    };
    let (mut accumulated, mut allocation) = own(initial)?;
    for value in values {
        work.charge(1)?;
        let accumulator = ListLocals {
            name: &reduce.accumulator,
            value: &accumulated,
            parent: locals,
        };
        let element = ListLocals {
            name: &reduce.variable,
            value,
            parent: Some(&accumulator),
        };
        let next = evaluate_scoped(
            &reduce.expression,
            catalog,
            binding,
            Some(&element),
            account,
            work,
            graph,
        )?;
        let (value, lease) = own(next)?;
        accumulated = value;
        allocation = lease;
    }
    Ok(ProjectedValue {
        value: Cow::Owned(accumulated),
        _allocation: allocation,
    })
}

/// `startNode(r)`/`endNode(r)`: the stored source or target of `r`, which is
/// one of the two node variables of the pattern step that bound `r`. The
/// match direction does not matter; an undirected match still returns the
/// stored direction. Other row variables are never consulted: one may bind
/// the same node with only the properties it reads.
fn relationship_endpoint<'a>(
    endpoint: hawdb_core::RelationshipEndpoint,
    variable: &str,
    endpoints: Option<&[String; 2]>,
    catalog: &'a Catalog,
    binding: &'a Binding,
    account: Option<&QueryMemoryAccount>,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<ProjectedValue<'a>> {
    let name = endpoint.function_name();
    let Some(relationship) = binding.relationships.get(variable) else {
        if binding.nodes.contains_key(variable) {
            return Err(HawDBError::Execution(format!(
                "{name}() requires a relationship, got node '{variable}'"
            )));
        }
        if binding.values.get(variable) == Some(&Value::Null) {
            return Ok(ProjectedValue::scalar(Value::Null));
        }
        return Err(HawDBError::Execution(format!(
            "{name}() requires a relationship, '{variable}' is not a bound relationship"
        )));
    };
    let id = match endpoint {
        hawdb_core::RelationshipEndpoint::Start => relationship.source,
        hawdb_core::RelationshipEndpoint::End => relationship.target,
    };
    // No pattern step binds `r` beside its endpoints, as for a relationship
    // copied into a pattern expression: read the node by its id.
    if endpoints.is_none() {
        return pattern::stored_node(name, id, catalog, account, graph);
    }
    let node = endpoints
        .into_iter()
        .flatten()
        .filter_map(|name| binding.nodes.get(name))
        .find(|node| node.id == id)
        .ok_or_else(|| {
            HawDBError::Execution(format!(
                "{name}({variable}) requires the relationship's endpoint nodes to be bound by the same MATCH"
            ))
        })?;
    allocated(node_value_bytes(node, catalog), account, || {
        node_value(node, catalog)
    })
}

/// `label(x)` or `labels(n)` of the node or relationship bound to `variable`.
/// See [`hawdb_core::LabelFunction`] for the semantics.
fn entity_label<'a>(
    function: hawdb_core::LabelFunction,
    variable: &str,
    binding: &Binding,
    catalog: &Catalog,
    account: Option<&QueryMemoryAccount>,
) -> Result<ProjectedValue<'a>> {
    use hawdb_core::LabelFunction;
    let string_bytes = |name: &str| std::mem::size_of::<Value>() + name.len();
    if let Some(node) = binding.nodes.get(variable) {
        // A label id missing from the catalog is a storage inconsistency, as on
        // every other read path; it is never skipped. Names are validated by
        // iterating, never collected, so no scratch proportional to the label
        // count is allocated outside the query memory account.
        let name_of = |label: &hawdb_core::LabelId| {
            catalog.label_name(*label).ok_or_else(|| {
                HawDBError::StorageIntegrity(format!(
                    "{}({variable}) found a node label id that is missing from the catalog",
                    function.function_name()
                ))
            })
        };
        return match function {
            LabelFunction::Label => {
                let mut names = node.labels.iter().map(name_of);
                match (names.next().transpose()?, names.next().transpose()?) {
                    (None, _) => Ok(ProjectedValue::scalar(Value::Null)),
                    (Some(name), None) => {
                        allocated(string_bytes(name), account, || Value::String(name.into()))
                    }
                    (Some(_), Some(_)) => {
                        names.try_for_each(|name| name.map(drop))?;
                        Err(HawDBError::Execution(format!(
                            "label({variable}) requires a node with one label, but the node has {}; use labels({variable})",
                            node.labels.len()
                        )))
                    }
                }
            }
            LabelFunction::Labels => {
                if node.labels.is_empty() {
                    return allocated(std::mem::size_of::<Value>(), account, || {
                        Value::List(Vec::new())
                    });
                }
                if node.labels.len() == 1 {
                    let first = node.labels.iter().next().expect("checked non-empty");
                    let name = name_of(first)?;
                    let bytes = std::mem::size_of::<Value>().saturating_add(string_bytes(name));
                    return allocated(bytes, account, || {
                        Value::List(vec![Value::String(name.into())])
                    });
                }
                let bytes =
                    node.labels
                        .iter()
                        .try_fold(std::mem::size_of::<Value>(), |total, label| {
                            Ok::<_, HawDBError>(total.saturating_add(string_bytes(name_of(label)?)))
                        })?;
                // Every name was validated above; pre-size to the exact label
                // count so the list avoids 0->4->8 growth after bytes are charged.
                allocated(bytes, account, || {
                    let mut values = Vec::with_capacity(node.labels.len());
                    for label in &node.labels {
                        if let Some(name) = catalog.label_name(*label) {
                            values.push(Value::String(name.into()));
                        }
                    }
                    Value::List(values)
                })
            }
        };
    }
    if let Some(relationship) = binding.relationships.get(variable) {
        if function == LabelFunction::Labels {
            return Err(HawDBError::Execution(format!(
                "labels({variable}) requires a node, but '{variable}' is a relationship; use label({variable}) or type({variable})"
            )));
        }
        return match catalog.rel_type_name(relationship.rel_type) {
            Some(name) => allocated(string_bytes(name), account, || Value::String(name.into())),
            None => Ok(ProjectedValue::scalar(Value::Null)),
        };
    }
    Err(HawDBError::Execution(format!(
        "missing variable '{variable}' during projection"
    )))
}

/// The bytes [`node_value`] materializes for `node`.
pub(crate) fn node_value_bytes(node: &NodeRecord, catalog: &Catalog) -> usize {
    let entry_bytes = std::mem::size_of::<(String, Value)>() * 3;
    map_memory_bytes(&node.properties)
        .saturating_add(entry_bytes * 2)
        .saturating_add("_id".len() + "labels".len() + std::mem::size_of::<i64>())
        .saturating_add(node.labels.iter().fold(0usize, |total, label| {
            total.saturating_add(
                catalog
                    .label_name(*label)
                    .map(|name| std::mem::size_of::<Value>() + name.len())
                    .unwrap_or(0),
            )
        }))
}

/// The bytes [`relationship_value`] materializes for `relationship`.
pub(crate) fn relationship_value_bytes(relationship: &RelRecord, catalog: &Catalog) -> usize {
    let entry_bytes = std::mem::size_of::<(String, Value)>() * 3;
    map_memory_bytes(&relationship.properties)
        .saturating_add(entry_bytes * 4)
        .saturating_add("_id".len() + "source_id".len() + "target_id".len() + "type".len())
        .saturating_add(std::mem::size_of::<i64>() * 3)
        .saturating_add(
            catalog
                .rel_type_name(relationship.rel_type)
                .map(str::len)
                .unwrap_or(0),
        )
}

fn path_function<'a>(
    function: &PathFunction,
    path: &'a Value,
    account: Option<&QueryMemoryAccount>,
) -> Result<ProjectedValue<'a>> {
    let part = |key: &str| match path {
        Value::Map(path) => path.get(key).ok_or(()),
        _ => Err(()),
    };
    let invalid = || {
        HawDBError::Execution(format!(
            "{} requires a path, got {:?}",
            function.display("_"),
            description(path, account)
        ))
    };
    if *path == Value::Null {
        return Ok(ProjectedValue::scalar(Value::Null));
    }
    match function {
        PathFunction::Length => part(PATH_LENGTH_KEY)
            .map(ProjectedValue::borrowed)
            .map_err(|_| invalid()),
        PathFunction::Nodes => part(PATH_NODES_KEY)
            .map(ProjectedValue::borrowed)
            .map_err(|_| invalid()),
        PathFunction::Relationships => part(PATH_RELATIONSHIPS_KEY)
            .map(ProjectedValue::borrowed)
            .map_err(|_| invalid()),
        PathFunction::NodeProperties(property) => {
            let Ok(Value::List(nodes)) = part(PATH_NODES_KEY) else {
                return Err(invalid());
            };
            let property_value = |node: &'a Value| match node {
                Value::Map(node) => node.get(property),
                _ => None,
            };
            let bytes = nodes.iter().fold(
                std::mem::size_of::<Value>()
                    .saturating_add(nodes.len().saturating_mul(std::mem::size_of::<Value>())),
                |total, node| {
                    total.saturating_add(property_value(node).map_or(0, |value| {
                        crate::binding::value_memory_bytes(value)
                            .saturating_sub(std::mem::size_of::<Value>())
                    }))
                },
            );
            allocated(bytes, account, || {
                Value::List(
                    nodes
                        .iter()
                        .map(|node| property_value(node).cloned().unwrap_or(Value::Null))
                        .collect(),
                )
            })
        }
    }
}

fn require_variable(binding: &Binding, variable: &str) -> Result<()> {
    if binding_declares_variable(binding, variable) {
        Ok(())
    } else {
        Err(HawDBError::Execution(format!(
            "missing variable '{variable}' during projection"
        )))
    }
}

fn column<'a>(binding: &'a Binding, name: &str) -> Result<&'a Value> {
    binding
        .values
        .get(name)
        .ok_or_else(|| HawDBError::Execution(format!("missing column '{name}' during projection")))
}

/// Converts a value, charging a string result to the evaluation's work and
/// memory budgets before the string is allocated: `string(x)` output can be
/// far larger than its input (`1e308` renders as ~310 bytes).
fn conversion<'a>(
    function: hawdb_core::ConversionFunction,
    value: &Value,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
) -> Result<ProjectedValue<'a>> {
    let mut allocation = None;
    let value = function.apply_ref_charged(value.as_ref(), &mut |bytes| {
        work.charge(bytes.saturating_add(1))?;
        match account {
            Some(account) => {
                allocation =
                    Some(account.reserve(std::mem::size_of::<Value>().saturating_add(bytes))?);
            }
            None => work.charge_unaccounted(bytes)?,
        }
        Ok(())
    })?;
    Ok(ProjectedValue {
        value: Cow::Owned(value),
        _allocation: allocation,
    })
}

const INLINE_CONCAT_TERMS: usize = 16;

enum AddTerms<'a> {
    Inline {
        items: [Option<&'a ProjectionExpression>; INLINE_CONCAT_TERMS],
        len: usize,
    },
    Heap(Vec<&'a ProjectionExpression>),
}

impl<'a> AddTerms<'a> {
    fn new() -> Self {
        Self::Inline {
            items: [None; INLINE_CONCAT_TERMS],
            len: 0,
        }
    }

    fn push(&mut self, value: &'a ProjectionExpression) {
        match self {
            Self::Inline { items, len } if *len < INLINE_CONCAT_TERMS => {
                items[*len] = Some(value);
                *len += 1;
            }
            Self::Inline { items, len } => {
                let mut heap = Vec::with_capacity(*len + 1);
                for slot in items.iter_mut().take(*len) {
                    if let Some(item) = slot.take() {
                        heap.push(item);
                    }
                }
                heap.push(value);
                *self = Self::Heap(heap);
            }
            Self::Heap(heap) => heap.push(value),
        }
    }

    fn pop(&mut self) -> Option<&'a ProjectionExpression> {
        match self {
            Self::Inline { items, len } => {
                if *len == 0 {
                    return None;
                }
                *len -= 1;
                items[*len].take()
            }
            Self::Heap(heap) => heap.pop(),
        }
    }
}

/// Fixed stack buffer for deferred string concatenation parts. Flushing when
/// full avoids heap-allocating a `Vec<ProjectedValue>`, whose per-element size
/// exceeds typical intermediate string bytes on long chains.
struct InlineParts<T> {
    items: [Option<T>; INLINE_CONCAT_TERMS],
    len: usize,
}

impl<T> InlineParts<T> {
    fn new() -> Self {
        Self {
            items: [const { None }; INLINE_CONCAT_TERMS],
            len: 0,
        }
    }

    fn is_full(&self) -> bool {
        self.len == INLINE_CONCAT_TERMS
    }

    fn push(&mut self, value: T) {
        debug_assert!(self.len < INLINE_CONCAT_TERMS);
        self.items[self.len] = Some(value);
        self.len += 1;
    }

    fn pop(&mut self) -> Option<T> {
        if self.len == 0 {
            return None;
        }
        self.len -= 1;
        self.items[self.len].take()
    }

    fn len(&self) -> usize {
        self.len
    }

    fn for_each_ref(&self, mut f: impl FnMut(&T)) {
        for slot in self.items.iter().take(self.len) {
            if let Some(item) = slot.as_ref() {
                f(item);
            }
        }
    }
}

fn materialize_string_parts<'a>(
    mut parts: InlineParts<ProjectedValue<'a>>,
    total_bytes: usize,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
) -> Result<ProjectedValue<'a>> {
    match parts.len() {
        0 => Ok(ProjectedValue::scalar(Value::String(String::new()))),
        1 => Ok(parts.pop().expect("single string part")),
        _ => {
            work.charge(total_bytes)?;
            allocated(
                std::mem::size_of::<Value>().saturating_add(total_bytes),
                account,
                || {
                    let mut output = String::with_capacity(total_bytes);
                    parts.for_each_ref(|part| {
                        if let Value::String(text) = part.as_ref() {
                            output.push_str(text);
                        }
                    });
                    Value::String(output)
                },
            )
        }
    }
}

/// Evaluates a left-associated `Add` chain of 3+ terms in left-to-right order,
/// deferring string concatenation until the buffer fills, a non-string/non-`NULL`
/// term requires a materialized left operand, or the chain finishes.
fn add_chain<'a>(
    left: &'a ProjectionExpression,
    right: &'a ProjectionExpression,
    evaluate: impl Fn(&'a ProjectionExpression) -> Result<ProjectedValue<'a>>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
) -> Result<ProjectedValue<'a>> {
    let mut terms = AddTerms::new();
    terms.push(right);
    let mut cursor = left;
    while let ProjectionExpression::Binary {
        left: inner_left,
        op: ScalarBinaryOp::Add,
        right: inner_right,
    } = cursor
    {
        terms.push(inner_right);
        cursor = inner_left;
    }
    terms.push(cursor);

    enum Fold<'a> {
        Empty,
        AllNull,
        Strings { total_bytes: usize },
        Scalar(ProjectedValue<'a>),
    }

    let mut parts: InlineParts<ProjectedValue<'a>> = InlineParts::new();
    let mut state = Fold::Empty;
    while let Some(term) = terms.pop() {
        let value = evaluate(term)?;
        state = match state {
            Fold::Empty | Fold::AllNull => match value.as_ref() {
                Value::Null => Fold::AllNull,
                Value::String(text) => {
                    let total_bytes = text.len();
                    if total_bytes > 0 {
                        parts.push(value);
                    }
                    Fold::Strings { total_bytes }
                }
                _ if matches!(state, Fold::Empty) => Fold::Scalar(value),
                _ => {
                    let next =
                        evaluate_arithmetic(&Value::Null, ScalarBinaryOp::Add, value.as_ref())?;
                    if matches!(next, Value::Null) {
                        Fold::AllNull
                    } else {
                        Fold::Scalar(ProjectedValue::scalar(next))
                    }
                }
            },
            Fold::Strings { mut total_bytes } => match value.as_ref() {
                Value::Null => Fold::Strings { total_bytes },
                Value::String(text) => {
                    if !text.is_empty() {
                        if parts.is_full() {
                            let taken = std::mem::replace(&mut parts, InlineParts::new());
                            let flushed =
                                materialize_string_parts(taken, total_bytes, account, work)?;
                            total_bytes = match flushed.as_ref() {
                                Value::String(flushed_text) => flushed_text.len(),
                                _ => {
                                    unreachable!("materialized string parts produce a string")
                                }
                            };
                            parts.push(flushed);
                        }
                        total_bytes = total_bytes.saturating_add(text.len());
                        parts.push(value);
                    }
                    Fold::Strings { total_bytes }
                }
                _ => {
                    let taken = std::mem::replace(&mut parts, InlineParts::new());
                    let left_acc = materialize_string_parts(taken, total_bytes, account, work)?;
                    let next = evaluate_arithmetic(
                        left_acc.as_ref(),
                        ScalarBinaryOp::Add,
                        value.as_ref(),
                    )?;
                    if matches!(next, Value::Null) {
                        Fold::AllNull
                    } else {
                        Fold::Scalar(ProjectedValue::scalar(next))
                    }
                }
            },
            Fold::Scalar(acc) => {
                let next = evaluate_arithmetic(acc.as_ref(), ScalarBinaryOp::Add, value.as_ref())?;
                if matches!(next, Value::Null) {
                    Fold::AllNull
                } else {
                    Fold::Scalar(ProjectedValue::scalar(next))
                }
            }
        };
    }

    match state {
        Fold::Empty => unreachable!("add_chain always has at least three terms"),
        Fold::AllNull => Ok(ProjectedValue::scalar(Value::Null)),
        Fold::Strings { total_bytes } => {
            materialize_string_parts(parts, total_bytes, account, work)
        }
        Fold::Scalar(value) => Ok(value),
    }
}

fn binary<'a>(
    left: &'a ProjectionExpression,
    op: ScalarBinaryOp,
    right: &'a ProjectionExpression,
    evaluate: impl Fn(&'a ProjectionExpression) -> Result<ProjectedValue<'a>>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
) -> Result<ProjectedValue<'a>> {
    let left = evaluate(left)?;
    if matches!(op, ScalarBinaryOp::And | ScalarBinaryOp::Or) {
        let left = scoped_truth(left.as_ref(), account)?;
        if (op == ScalarBinaryOp::And && left == PredicateTruth::False)
            || (op == ScalarBinaryOp::Or && left == PredicateTruth::True)
        {
            return Ok(ProjectedValue::scalar(truth_value(left)));
        }
        let right = evaluate(right)?;
        let right = scoped_truth(right.as_ref(), account)?;
        return Ok(ProjectedValue::scalar(truth_value(
            if op == ScalarBinaryOp::And {
                left.and(right)
            } else {
                left.or(right)
            },
        )));
    }
    if op == ScalarBinaryOp::In {
        if let Some(range_args) = list::range_arguments(right) {
            let Some(range) = list::eval_range(range_args, evaluate, account, work)? else {
                return Ok(ProjectedValue::scalar(Value::Null));
            };
            return list::contains_range(left.as_ref(), range, work).map(ProjectedValue::scalar);
        }
        let right = evaluate(right)?;
        return list::contains(left.as_ref(), right.as_ref(), account, work)
            .map(ProjectedValue::scalar);
    }
    let right = evaluate(right)?;
    if op == ScalarBinaryOp::Add
        && let Some(bytes) = concatenation_bytes(left.as_ref(), right.as_ref())
    {
        work.charge(bytes)?;
        return allocated(
            std::mem::size_of::<Value>().saturating_add(bytes),
            account,
            || concatenate(left.as_ref(), right.as_ref(), bytes),
        );
    }
    if matches!(
        op,
        ScalarBinaryOp::Add
            | ScalarBinaryOp::Subtract
            | ScalarBinaryOp::Multiply
            | ScalarBinaryOp::Divide
            | ScalarBinaryOp::Remainder
    ) {
        return evaluate_arithmetic(left.as_ref(), op, right.as_ref()).map(ProjectedValue::scalar);
    }
    if matches!(
        op,
        ScalarBinaryOp::Lt | ScalarBinaryOp::Lte | ScalarBinaryOp::Gt | ScalarBinaryOp::Gte
    ) && hawdb_core::temporal::ordering_is_null(left.as_ref(), right.as_ref())
    {
        return Ok(ProjectedValue::scalar(Value::Null));
    }
    if op == ScalarBinaryOp::ListContains {
        return Ok(ProjectedValue::scalar(match left.as_ref() {
            Value::Null => Value::Null,
            Value::List(values) => Value::Bool(values.contains(right.as_ref())),
            _ => Value::Bool(false),
        }));
    }
    Ok(ProjectedValue::scalar(truth_value(
        predicate_comparison_truth(
            Some(left.as_ref()),
            right.as_ref(),
            |left, right| match op {
                ScalarBinaryOp::Eq => left == right,
                ScalarBinaryOp::NotEq => left != right,
                ScalarBinaryOp::Lt => compare_property_values(left, ComparisonOp::Lt, right),
                ScalarBinaryOp::Lte => compare_property_values(left, ComparisonOp::Lte, right),
                ScalarBinaryOp::Gt => compare_property_values(left, ComparisonOp::Gt, right),
                ScalarBinaryOp::Gte => compare_property_values(left, ComparisonOp::Gte, right),
                ScalarBinaryOp::Contains => {
                    matches!((left, right), (Value::String(left), Value::String(right)) if left.contains(right))
                }
                ScalarBinaryOp::StartsWith => {
                    matches!((left, right), (Value::String(left), Value::String(right)) if left.starts_with(right))
                }
                ScalarBinaryOp::EndsWith => {
                    matches!((left, right), (Value::String(left), Value::String(right)) if left.ends_with(right))
                }
                _ => unreachable!("handled before comparison"),
            },
        ),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;

    #[test]
    fn entity_label_labels_uses_exact_vec_capacity_and_validates_missing_ids() {
        let mut catalog = Catalog::default();
        let label_ids: Vec<_> = (0..9)
            .map(|i| catalog.get_or_create_label(&format!("L{i}")))
            .collect();
        let budget = NonZeroUsize::new(64 * 1024).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let account = ledger.account(crate::QueryMemoryClass::BlockingState, "labels", budget);

        for count in [0usize, 1, 2, 5, 9] {
            let labels = label_ids[..count].iter().copied().collect();
            let node = NodeRecord {
                id: hawdb_storage_contracts::NodeId(count as u64),
                labels,
                properties: BTreeMap::new(),
            };
            let mut binding = Binding::values(BTreeMap::new());
            binding.nodes.insert("n".to_string(), node);
            let projected = entity_label(
                hawdb_core::LabelFunction::Labels,
                "n",
                &binding,
                &catalog,
                Some(&account),
            )
            .unwrap();
            match projected.value.as_ref() {
                Value::List(values) => {
                    assert_eq!(values.len(), count);
                    assert_eq!(values.capacity(), count, "count={count}");
                    let expected: Vec<Value> =
                        (0..count).map(|i| Value::String(format!("L{i}"))).collect();
                    assert_eq!(values, &expected);
                }
                other => panic!("expected Value::List, got {other:?}"),
            }
            drop(projected);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }

        // Missing catalog label id still fails with StorageIntegrity.
        let mut bad_binding = Binding::values(BTreeMap::new());
        bad_binding.nodes.insert(
            "n".to_string(),
            NodeRecord {
                id: hawdb_storage_contracts::NodeId(99),
                labels: [hawdb_core::LabelId(9999)].into_iter().collect(),
                properties: BTreeMap::new(),
            },
        );
        let err = entity_label(
            hawdb_core::LabelFunction::Labels,
            "n",
            &bad_binding,
            &catalog,
            Some(&account),
        );
        assert!(matches!(err, Err(HawDBError::StorageIntegrity(_))));
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn add_chain_folds_strings_and_preserves_null_numeric_and_error_precedence() {
        let lit = |value: Value| ProjectionExpression::Literal(value);
        let prop = |name: &str| ProjectionExpression::Property {
            variable: "u".to_string(),
            property: name.to_string(),
        };
        let chain = |mut terms: Vec<ProjectionExpression>| {
            let mut iter = terms.drain(..);
            let mut acc = iter.next().expect("non-empty chain");
            for term in iter {
                acc = ProjectionExpression::Binary {
                    left: Box::new(acc),
                    op: ScalarBinaryOp::Add,
                    right: Box::new(term),
                };
            }
            acc
        };

        let catalog = Catalog::default();
        let mut binding = Binding::values(BTreeMap::new());
        binding.nodes.insert(
            "u".to_string(),
            NodeRecord {
                id: hawdb_storage_contracts::NodeId(1),
                labels: std::collections::BTreeSet::new(),
                properties: BTreeMap::from([
                    ("name".to_string(), Value::String("alice".to_string())),
                    ("city".to_string(), Value::String("paris".to_string())),
                ]),
            },
        );
        let budget = NonZeroUsize::new(64 * 1024).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let account = ledger.account(crate::QueryMemoryClass::BlockingState, "concat", budget);

        let eval = |expr: &ProjectionExpression| {
            let work = ListWork::default();
            let projected =
                evaluate_scoped(expr, &catalog, &binding, None, Some(&account), &work, None)?;
            let lent = projected.lent().is_some();
            let value = projected.into_owned();
            assert_eq!(ledger.snapshot().used_bytes, 0);
            Ok::<(Value, bool), HawDBError>((value, lent))
        };

        // 5-term stack-inline chain.
        let five = chain(vec![
            prop("name"),
            lit(Value::String(":".to_string())),
            prop("city"),
            lit(Value::String(":".to_string())),
            prop("name"),
        ]);
        assert_eq!(
            eval(&five).unwrap().0,
            Value::String("alice:paris:alice".to_string())
        );

        // 12-term chain fits inside the 16-slot stack buffer without spilling.
        let twelve = chain((0..12).map(|i| lit(Value::String(i.to_string()))).collect());
        assert_eq!(
            eval(&twelve).unwrap().0,
            Value::String("01234567891011".to_string())
        );

        // 20-term chain exercises both AddTerms heap fallback and InlineParts flush-on-full.
        let twenty = chain((0..20).map(|i| lit(Value::String(i.to_string()))).collect());
        assert_eq!(
            eval(&twenty).unwrap().0,
            Value::String((0..20).map(|i| i.to_string()).collect())
        );

        // NULL vs empty-string distinctions and single-string zero-copy passthrough.
        let all_null = chain(vec![lit(Value::Null), lit(Value::Null), lit(Value::Null)]);
        assert_eq!(eval(&all_null).unwrap().0, Value::Null);

        let all_empty = chain(vec![
            lit(Value::String(String::new())),
            lit(Value::String(String::new())),
            lit(Value::String(String::new())),
        ]);
        assert_eq!(eval(&all_empty).unwrap().0, Value::String(String::new()));

        let empty_null = chain(vec![
            lit(Value::String(String::new())),
            lit(Value::Null),
            lit(Value::Null),
        ]);
        assert_eq!(eval(&empty_null).unwrap().0, Value::String(String::new()));

        let single_passthrough = chain(vec![prop("name"), lit(Value::Null), lit(Value::Null)]);
        let (value, lent) = eval(&single_passthrough).unwrap();
        assert_eq!(value, Value::String("alice".to_string()));
        assert!(lent, "single string surviving NULLs should stay borrowed");

        let null_int_str = chain(vec![lit(Value::Null), lit(Value::Int(1)), prop("city")]);
        let (value, lent) = eval(&null_int_str).unwrap();
        assert_eq!(value, Value::String("paris".to_string()));
        assert!(lent, "single string after NULL + 1 should stay borrowed");

        // Pure numeric chain.
        let numeric = chain(vec![
            lit(Value::Int(1)),
            lit(Value::Int(2)),
            lit(Value::Int(1)),
        ]);
        assert_eq!(eval(&numeric).unwrap().0, Value::Int(4));

        // Left-to-right error precedence: ("alice" + 1) fails before term 3 is evaluated.
        let error_precedence = chain(vec![
            prop("name"),
            lit(Value::Int(1)),
            ProjectionExpression::Variable {
                variable: "missing".to_string(),
            },
        ]);
        let err = eval(&error_precedence).unwrap_err();
        let message = err.to_string();
        assert!(
            !message.contains("missing"),
            "term 3 should not be evaluated after term 2 fails: {message}"
        );
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn lower_search_rank_and_left_reuse_borrowed_strings_and_match_unicode_semantics() {
        let catalog = Catalog::default();
        let budget = NonZeroUsize::new(64 * 1024).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let account = ledger.account(crate::QueryMemoryClass::BlockingState, "str-fast", budget);

        let make_binding = |text: &str| {
            let mut binding = Binding::values(BTreeMap::new());
            binding.nodes.insert(
                "n".to_string(),
                NodeRecord {
                    id: hawdb_storage_contracts::NodeId(1),
                    labels: std::collections::BTreeSet::new(),
                    properties: BTreeMap::from([("s".to_string(), Value::String(text.to_owned()))]),
                },
            );
            binding
        };
        let eval = |expr: &ProjectionExpression, binding: &Binding| {
            let work = ListWork::default();
            let projected =
                evaluate_scoped(expr, &catalog, binding, None, Some(&account), &work, None)?;
            let lent = projected.lent().is_some();
            let ptr = projected.lent().map(|v| v as *const Value);
            let value = projected.into_owned();
            assert_eq!(ledger.snapshot().used_bytes, 0);
            Ok::<(Value, bool, Option<*const Value>), HawDBError>((value, lent, ptr))
        };

        let cases: &[(&str, bool)] = &[
            ("", true),
            ("alice-123_ok", true),
            ("Alice", false),
            ("HELLO", false),
            ("Σ", false),
            ("ΟΔΥΣΣΕΥΣ", false),
            ("σ", true),
            ("ς", true),
            ("οδυσσευς", true),
            ("İ", false),
            ("İstanbul", false),
            ("ß", true),
            ("ẞ", false),
            ("straße", true),
            ("你好世界", true),
            ("你好A", false),
            ("🚀😀", true),
            ("a🚀B", false),
        ];

        let lower_expr = ProjectionExpression::Lower(Box::new(ProjectionExpression::Property {
            variable: "n".to_string(),
            property: "s".to_string(),
        }));
        let case_lower_expr = ProjectionExpression::CaseLowerPropertyDefault {
            variable: "n".to_string(),
            property: "s".to_string(),
            default: Value::String(String::new()),
        };

        for &(input, expect_borrowed) in cases {
            let binding = make_binding(input);
            let expected = Value::String(input.to_lowercase());
            let source_ptr = binding_property(&binding, "n", "s").unwrap() as *const Value;

            assert_eq!(
                is_already_lowercase(input),
                expect_borrowed,
                "input={input:?}"
            );

            let (val, lent, ptr) = eval(&lower_expr, &binding).unwrap();
            assert_eq!(val, expected, "LOWER input={input:?}");
            assert_eq!(lent, expect_borrowed, "LOWER lent input={input:?}");
            if expect_borrowed {
                assert_eq!(ptr, Some(source_ptr), "LOWER ptr input={input:?}");
            }

            let (val, lent, ptr) = eval(&case_lower_expr, &binding).unwrap();
            assert_eq!(val, expected, "CaseLower input={input:?}");
            assert_eq!(lent, expect_borrowed, "CaseLower lent input={input:?}");
            if expect_borrowed {
                assert_eq!(ptr, Some(source_ptr), "CaseLower ptr input={input:?}");
            }
        }

        // Owned string passthrough through LOWER when already lowercase.
        let owned_lower = ProjectionExpression::Lower(Box::new(ProjectionExpression::Lower(
            Box::new(ProjectionExpression::Property {
                variable: "n".to_string(),
                property: "s".to_string(),
            }),
        )));
        let (val, lent, _) = eval(&owned_lower, &make_binding("Alice")).unwrap();
        assert_eq!(val, Value::String("alice".to_string()));
        assert!(!lent);

        // CaseLowerPropertyDefault null/missing behavior and type error remain intact.
        let mut null_binding = Binding::values(BTreeMap::new());
        null_binding.nodes.insert(
            "n".to_string(),
            NodeRecord {
                id: hawdb_storage_contracts::NodeId(2),
                labels: std::collections::BTreeSet::new(),
                properties: BTreeMap::from([("s".to_string(), Value::Null)]),
            },
        );
        let (val, lent, _) = eval(&case_lower_expr, &null_binding).unwrap();
        assert_eq!(val, Value::String(String::new()));
        assert!(lent);

        // CaseEntitySearchRank: Final_Sigma ('Σ'), multi-char ('İ'), 'ß', CJK, emoji, ASCII.
        for (name, query, expected_rank) in [
            ("ΟΔΥΣΣΕΥΣ", "οδυσσευς", 3),
            ("ΟΔΥΣΣΕΥΣ", "οδυσσευσ", 1),
            ("Σ", "σ", 3),
            ("İ", "i\u{0307}", 3),
            ("İstanbul", "i\u{0307}stanbul", 3),
            ("straße", "straße", 3),
            ("ẞ", "ß", 3),
            ("你好世界", "你好世界", 3),
            ("你好Alice", "你好alice", 3),
            ("🚀Hello", "🚀hello", 3),
            ("Alice", "alice", 3),
            ("你好Alice", "你好bob", 1),
        ] {
            let rank_expr = ProjectionExpression::CaseEntitySearchRank(Box::new(
                hawdb_plan_cypher::CaseEntitySearchRankProjection {
                    variable: "n".to_string(),
                    name_property: "s".to_string(),
                    aliases_property: "aliases".to_string(),
                    raw_input: Value::String(query.to_string()),
                    raw_query: Value::String(query.to_string()),
                    normalized_query: Value::String(query.to_string()),
                    exact_rank: Value::Int(3),
                    alias_rank: Value::Int(2),
                    fallback_rank: Value::Int(1),
                },
            ));
            let binding = make_binding(name);
            let (val, lent, _) = eval(&rank_expr, &binding).unwrap();
            assert_eq!(
                val,
                Value::Int(expected_rank),
                "rank name={name:?} query={query:?}"
            );
            assert!(lent);
        }

        // CaseEntitySearchRank non-Sigma path skips allocation even under a 1-byte budget.
        let tiny_budget = NonZeroUsize::new(1).unwrap();
        let tiny_ledger = crate::QueryMemoryLedger::new(tiny_budget);
        let tiny_account =
            tiny_ledger.account(crate::QueryMemoryClass::BlockingState, "tiny", tiny_budget);
        let non_sigma_rank = ProjectionExpression::CaseEntitySearchRank(Box::new(
            hawdb_plan_cypher::CaseEntitySearchRankProjection {
                variable: "n".to_string(),
                name_property: "s".to_string(),
                aliases_property: "aliases".to_string(),
                raw_input: Value::String("你好alice".to_string()),
                raw_query: Value::String("你好alice".to_string()),
                normalized_query: Value::String("你好alice".to_string()),
                exact_rank: Value::Int(3),
                alias_rank: Value::Int(2),
                fallback_rank: Value::Int(1),
            },
        ));
        let work = ListWork::default();
        let tiny_rank_binding = make_binding("你好Alice");
        let tiny_res = evaluate_scoped(
            &non_sigma_rank,
            &catalog,
            &tiny_rank_binding,
            None,
            Some(&tiny_account),
            &work,
            None,
        )
        .unwrap();
        assert_eq!(tiny_res.into_owned(), Value::Int(3));
        assert_eq!(tiny_ledger.snapshot().used_bytes, 0);

        // LOWER/LEFT on an allocating path still fail admit-before-alloc when budget is tiny.
        let tiny_lower_binding = make_binding("Alice");
        let err = evaluate_scoped(
            &lower_expr,
            &catalog,
            &tiny_lower_binding,
            None,
            Some(&tiny_account),
            &work,
            None,
        );
        assert!(err.is_err());
        assert_eq!(tiny_ledger.snapshot().used_bytes, 0);

        // LEFT: length == 0, untruncated (exact/over/usize::MAX), truncated, multibyte UTF-8, empty.
        for (input, length, expected, expect_borrowed) in [
            ("", 0, "", true),
            ("", 5, "", true),
            ("abc", 0, "", false),
            ("abc", 2, "ab", false),
            ("abc", 3, "abc", true),
            ("abc", usize::MAX, "abc", true),
            ("你好🚀x", 0, "", false),
            ("你好🚀x", 2, "你好", false),
            ("你好🚀x", 3, "你好🚀", false),
            ("你好🚀x", 4, "你好🚀x", true),
            ("你好🚀x", 99, "你好🚀x", true),
        ] {
            let left_expr = ProjectionExpression::Left {
                expression: Box::new(ProjectionExpression::Property {
                    variable: "n".to_string(),
                    property: "s".to_string(),
                }),
                length,
            };
            let binding = make_binding(input);
            let source_ptr = binding_property(&binding, "n", "s").unwrap() as *const Value;
            let (val, lent, ptr) = eval(&left_expr, &binding).unwrap();
            assert_eq!(
                val,
                Value::String(expected.to_string()),
                "LEFT input={input:?} len={length}"
            );
            assert_eq!(
                lent, expect_borrowed,
                "LEFT lent input={input:?} len={length}"
            );
            if expect_borrowed {
                assert_eq!(
                    ptr,
                    Some(source_ptr),
                    "LEFT ptr input={input:?} len={length}"
                );
            }
        }
        let left_trunc_tiny = ProjectionExpression::Left {
            expression: Box::new(ProjectionExpression::Property {
                variable: "n".to_string(),
                property: "s".to_string(),
            }),
            length: 2,
        };
        let tiny_left_binding = make_binding("你好🚀");
        assert!(evaluate_scoped(
            &left_trunc_tiny,
            &catalog,
            &tiny_left_binding,
            None,
            Some(&tiny_account),
            &work,
            None,
        )
        .is_err());
        assert_eq!(tiny_ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn lowered_ascii_fast_path_matches_unicode_and_exact_memory_budgets() {
        let all_ascii: String = (0u8..=127u8).map(char::from).collect();
        let medium_ascii = "GraphDB_Query_Engine_".repeat(6);
        let long_ascii = "ABCDEFGHIJKLMNOP_0123456789_abcd".repeat(32);
        let mixed_unicode_ascii = format!("{}你好İΟΣ", "AbCdEfGh".repeat(16));
        let catalog = Catalog::default();
        let work = ListWork::default();
        let make_binding = |value: &str| {
            let mut binding = Binding::values(BTreeMap::new());
            binding.nodes.insert(
                "n".to_string(),
                NodeRecord {
                    id: hawdb_storage_contracts::NodeId(1),
                    labels: std::collections::BTreeSet::new(),
                    properties: BTreeMap::from([("s".to_string(), Value::String(value.into()))]),
                },
            );
            binding
        };
        let lower_expr = ProjectionExpression::Lower(Box::new(ProjectionExpression::Property {
            variable: "n".to_string(),
            property: "s".to_string(),
        }));

        // Direct parity + exact budget checks on `lowered`.
        for input in [
            "",
            "Alice",
            "hello world",
            "[@`{",
            all_ascii.as_str(),
            medium_ascii.as_str(),
            long_ascii.as_str(),
            "İ",
            "İstanbul",
            "ΟΣ",
            "Σ",
            "ΟΔΥΣΣΕΥΣ",
            "ẞ",
            "你好Alice",
            mixed_unicode_ascii.as_str(),
        ] {
            let expected = input.to_lowercase();
            let exact_bytes = std::mem::size_of::<Value>().saturating_add(expected.len());

            // Exact-fit budget succeeds and charges the exact byte count.
            let exact_budget = NonZeroUsize::new(exact_bytes).unwrap();
            let exact_ledger = crate::QueryMemoryLedger::new(exact_budget);
            let exact_account = exact_ledger.account(
                crate::QueryMemoryClass::BlockingState,
                "exact",
                exact_budget,
            );
            let result = lowered(input, Some(&exact_account)).unwrap();
            assert_eq!(result.as_ref(), &Value::String(expected.clone()));
            assert_eq!(
                exact_ledger.snapshot().used_bytes,
                exact_bytes,
                "exact used_bytes for input={input:?}"
            );
            drop(result);
            assert_eq!(exact_ledger.snapshot().used_bytes, 0);

            // One byte under budget rejects cleanly with zero leaked bytes.
            let under_budget = NonZeroUsize::new(exact_bytes - 1).unwrap();
            let under_ledger = crate::QueryMemoryLedger::new(under_budget);
            let under_account = under_ledger.account(
                crate::QueryMemoryClass::BlockingState,
                "under",
                under_budget,
            );
            assert!(
                lowered(input, Some(&under_account)).is_err(),
                "expected over-budget reject for input={input:?}"
            );
            assert_eq!(under_ledger.snapshot().used_bytes, 0);
        }

        // End-to-end LOWER keeps already-lowercase ASCII borrowed with zero charge.
        let tiny_budget = NonZeroUsize::new(1).unwrap();
        let tiny_ledger = crate::QueryMemoryLedger::new(tiny_budget);
        let tiny_account =
            tiny_ledger.account(crate::QueryMemoryClass::BlockingState, "tiny", tiny_budget);
        let lowercase_binding = make_binding("already_lowercase_0123");
        let borrowed = evaluate_scoped(
            &lower_expr,
            &catalog,
            &lowercase_binding,
            None,
            Some(&tiny_account),
            &work,
            None,
        )
        .unwrap();
        assert!(matches!(borrowed.value, Cow::Borrowed(_)));
        assert_eq!(
            borrowed.as_ref(),
            &Value::String("already_lowercase_0123".to_string())
        );
        assert_eq!(tiny_ledger.snapshot().used_bytes, 0);
    }
}
