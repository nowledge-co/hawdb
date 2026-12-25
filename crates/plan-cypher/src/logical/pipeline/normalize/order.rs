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

use super::*;

pub(super) fn inline_keys(
    projections: &[Projection],
    input: &LogicalPlan,
) -> Option<Vec<SortItem>> {
    let input = match input {
        LogicalPlan::Limit { input, .. } => input,
        input => input,
    };
    let LogicalPlan::Sort { items: keys, input } = input else {
        return None;
    };
    let LogicalPlan::Project { items, input } = input.as_ref() else {
        return None;
    };
    if projections.len() >= items.len()
        || !projections.iter().zip(items).all(|(outer, inner)| {
            outer.name == inner.name
                && matches!(&outer.expression, ProjectionExpression::Column(column) if column == &inner.name)
        })
    {
        return None;
    }
    let mut replacements = BTreeMap::new();
    for item in &items[projections.len()..] {
        if !item.name.starts_with("\0order.") {
            return None;
        }
        let expression = promote_native_column_properties(&item.expression, input);
        let key = match &item.expression {
            ProjectionExpression::Property { variable, property }
                if has_native_binding(input, variable) =>
            {
                SortKey::Property {
                    variable: variable.clone(),
                    property: property.clone(),
                }
            }
            ProjectionExpression::Id { variable } if has_native_binding(input, variable) => {
                SortKey::Id {
                    variable: variable.clone(),
                }
            }
            _ if has_native_bindings(&expression, input) => SortKey::Expression(expression.clone()),
            _ => return None,
        };
        replacements.insert(&item.name, key);
    }
    let mut used = BTreeSet::new();
    let keys = keys
        .iter()
        .map(|item| {
            let key = match &item.key {
                SortKey::Column(column) if replacements.contains_key(column) => {
                    used.insert(column);
                    replacements[column].clone()
                }
                key => key.clone(),
            };
            SortItem {
                key,
                direction: item.direction,
            }
        })
        .collect();
    (used.len() == replacements.len()).then_some(keys)
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn has_native_binding(input: &LogicalPlan, variable: &str) -> bool {
    match input {
        LogicalPlan::NodeScan {
            variable: source, ..
        } => variable == source,
        LogicalPlan::Expand {
            target_variable,
            rel_variable,
            input,
            ..
        } => {
            variable == target_variable
                || rel_variable.as_deref() == Some(variable)
                || has_native_binding(input, variable)
        }
        LogicalPlan::OptionalDegree {
            source_variable,
            input,
            ..
        } => variable == source_variable || has_native_binding(input, variable),
        LogicalPlan::Filter { input, .. } => has_native_binding(input, variable),
        LogicalPlan::Project { items, input } => items.iter().any(|item| {
            item.name == variable
                && matches!(
                    &item.expression,
                    ProjectionExpression::Variable { variable: source } if source == variable
                )
                && has_native_binding(input, variable)
        }),
        _ => false,
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn promote_native_column_properties(
    expression: &ProjectionExpression,
    input: &LogicalPlan,
) -> ProjectionExpression {
    match expression {
        ProjectionExpression::ColumnProperty { column, property } => {
            native_column_variable(input, column)
                .map(|variable| ProjectionExpression::Property {
                    variable: variable.to_string(),
                    property: property.clone(),
                })
                .unwrap_or_else(|| expression.clone())
        }
        ProjectionExpression::Coalesce(expressions) => ProjectionExpression::Coalesce(
            expressions
                .iter()
                .map(|expression| promote_native_column_properties(expression, input))
                .collect(),
        ),
        ProjectionExpression::JsonString {
            expression,
            path,
            null_on_error,
        } => ProjectionExpression::JsonString {
            expression: Box::new(promote_native_column_properties(expression, input)),
            path: path.clone(),
            null_on_error: *null_on_error,
        },
        ProjectionExpression::JsonValue {
            expression,
            path,
            null_on_non_scalar,
            null_on_error,
        } => ProjectionExpression::JsonValue {
            expression: Box::new(promote_native_column_properties(expression, input)),
            path: path.clone(),
            null_on_non_scalar: *null_on_non_scalar,
            null_on_error: *null_on_error,
        },
        ProjectionExpression::Left { expression, length } => ProjectionExpression::Left {
            expression: Box::new(promote_native_column_properties(expression, input)),
            length: *length,
        },
        ProjectionExpression::Lower(expression) => ProjectionExpression::Lower(Box::new(
            promote_native_column_properties(expression, input),
        )),
        ProjectionExpression::Case {
            operand,
            branches,
            otherwise,
        } => ProjectionExpression::Case {
            operand: operand
                .as_deref()
                .map(|expression| Box::new(promote_native_column_properties(expression, input))),
            branches: branches
                .iter()
                .map(|(condition, result)| {
                    (
                        promote_native_column_properties(condition, input),
                        promote_native_column_properties(result, input),
                    )
                })
                .collect(),
            otherwise: otherwise
                .as_deref()
                .map(|expression| Box::new(promote_native_column_properties(expression, input))),
        },
        ProjectionExpression::VectorDistance {
            metric,
            left,
            right,
        } => ProjectionExpression::VectorDistance {
            metric: *metric,
            left: Box::new(promote_native_column_properties(left, input)),
            right: Box::new(promote_native_column_properties(right, input)),
        },
        ProjectionExpression::Binary { left, op, right } => ProjectionExpression::Binary {
            left: Box::new(promote_native_column_properties(left, input)),
            op: *op,
            right: Box::new(promote_native_column_properties(right, input)),
        },
        ProjectionExpression::Not(expression) => ProjectionExpression::Not(Box::new(
            promote_native_column_properties(expression, input),
        )),
        ProjectionExpression::IsNull {
            expression,
            negated,
        } => ProjectionExpression::IsNull {
            expression: Box::new(promote_native_column_properties(expression, input)),
            negated: *negated,
        },
        _ => expression.clone(),
    }
}

fn native_column_variable<'a>(input: &'a LogicalPlan, column: &str) -> Option<&'a str> {
    match input {
        LogicalPlan::Filter { input, .. } => native_column_variable(input, column),
        LogicalPlan::Project { items, input } => items
            .iter()
            .find(|item| item.name == column)
            .and_then(|item| match &item.expression {
                ProjectionExpression::Variable { variable }
                    if has_native_binding(input, variable) =>
                {
                    Some(variable.as_str())
                }
                _ => None,
            }),
        _ => None,
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn has_native_bindings(expression: &ProjectionExpression, input: &LogicalPlan) -> bool {
    match expression {
        ProjectionExpression::Variable { variable }
        | ProjectionExpression::Property { variable, .. }
        | ProjectionExpression::Id { variable }
        | ProjectionExpression::RelationshipType { variable }
        | ProjectionExpression::Label { variable, .. }
        | ProjectionExpression::DatePart { variable, .. }
        | ProjectionExpression::DefaultIfNullOrEq { variable, .. }
        | ProjectionExpression::DefaultIfNull { variable, .. }
        | ProjectionExpression::CasePropertyNotNullOrEq { variable, .. }
        | ProjectionExpression::CasePropertyEqualsRank { variable, .. }
        | ProjectionExpression::CaseLowerPropertyDefault { variable, .. }
        | ProjectionExpression::CaseCoalesceDifferenceFloorZero { variable, .. } => {
            has_native_binding(input, variable)
        }
        ProjectionExpression::Literal(_) => true,
        ProjectionExpression::Coalesce(expressions) => expressions
            .iter()
            .all(|expression| has_native_bindings(expression, input)),
        ProjectionExpression::Left { expression, .. }
        | ProjectionExpression::JsonValue { expression, .. }
        | ProjectionExpression::JsonString { expression, .. }
        | ProjectionExpression::Lower(expression)
        | ProjectionExpression::Not(expression) => has_native_bindings(expression, input),
        ProjectionExpression::Case {
            operand,
            branches,
            otherwise,
        } => {
            operand
                .as_deref()
                .is_none_or(|expression| has_native_bindings(expression, input))
                && branches.iter().all(|(condition, result)| {
                    has_native_bindings(condition, input) && has_native_bindings(result, input)
                })
                && otherwise
                    .as_deref()
                    .is_none_or(|expression| has_native_bindings(expression, input))
        }
        ProjectionExpression::Binary { left, right, .. }
        | ProjectionExpression::VectorDistance { left, right, .. } => {
            has_native_bindings(left, input) && has_native_bindings(right, input)
        }
        ProjectionExpression::IsNull { expression, .. } => has_native_bindings(expression, input),
        ProjectionExpression::ListFunction { .. }
        | ProjectionExpression::StringFunction { .. }
        | ProjectionExpression::ListComprehension(_)
        | ProjectionExpression::ListQuantifier(_)
        | ProjectionExpression::List(_)
        | ProjectionExpression::ListIndex { .. }
        | ProjectionExpression::Conversion { .. }
        | ProjectionExpression::NumericFunction { .. }
        | ProjectionExpression::Reduce(_)
        | ProjectionExpression::ListSlice { .. }
        | ProjectionExpression::TemporalFunction { .. }
        | ProjectionExpression::PropertyAccess { .. }
        | ProjectionExpression::RelationshipValueEndpoint { .. }
        | ProjectionExpression::MapLiteral(_) => {
            expression.all_children(|child| has_native_bindings(child, input))
        }
        // The body reads variables the pattern introduces, which no input binds.
        ProjectionExpression::Pattern(_) => false,
        // A comprehension element is bound by its enclosing expression.
        ProjectionExpression::LocalVariable { .. } => true,
        ProjectionExpression::CaseEntitySearchRank(rank) => {
            has_native_binding(input, &rank.variable)
        }
        ProjectionExpression::CaseColumnSearchRank(_)
        | ProjectionExpression::ColumnDefaultIfNullOrEq { .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { .. }
        | ProjectionExpression::Column(_)
        | ProjectionExpression::ColumnProperty { .. }
        | ProjectionExpression::Path { .. }
        // Reads endpoint nodes the expression does not name.
        | ProjectionExpression::RelationshipEndpoint { .. } => false,
    }
}

pub(super) fn remove_hidden_keys(
    count: usize,
    input: LogicalPlan,
    keys: Vec<SortItem>,
) -> LogicalPlan {
    let (pagination, input) = match input {
        LogicalPlan::Limit {
            offset,
            limit,
            input,
        } => (Some((offset, limit)), *input),
        input => (None, input),
    };
    let LogicalPlan::Sort { input, .. } = input else {
        unreachable!()
    };
    let LogicalPlan::Project { mut items, input } = *input else {
        unreachable!()
    };
    items.truncate(count);
    let sorted = LogicalPlan::Sort {
        items: keys,
        input: Box::new(LogicalPlan::Project { items, input }),
    };
    match pagination {
        Some((offset, limit)) => LogicalPlan::Limit {
            offset,
            limit,
            input: Box::new(sorted),
        },
        None => sorted,
    }
}
