// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Query-owned hash dispatch for constant-list first-match lookups such as
//! `[c IN $candidates WHERE c.id = m.id][0]`,
//! `[c IN $candidates WHERE c.id = m.id | c.score][0]`,
//! `head([c IN $candidates WHERE c.id = m.id])`, and
//! `[c IN $candidates WHERE c.id = m.id][0].score`.
//!
//! Keys and result values remain borrowed from the bound physical plan, and
//! every source element is validated once up front so trailing errors stay
//! visible via fallback to eager comprehension evaluation.

use super::simple_case::{hash_map_table_bytes, SeededFxBuildHasher, MIN_DISPATCH_BRANCHES};
use super::value::{evaluate_projection_in_graph_with_work, ListWork};
use super::{Binding, Catalog, ExpressionGraph, ProjectedValue, ProjectionExpression};
use crate::pipeline::runtime_checkpoint;
use crate::{QueryMemoryAccount, QueryMemoryLease};
use hawdb_core::{ListFunction, Result, RuntimeTaskContext, Value, MAX_LIST_EXPRESSION_WORK};
use hawdb_plan_cypher::{ListComprehensionProjection, ScalarBinaryOp};
use std::collections::HashMap;

#[derive(Clone, Copy)]
enum KeyKind {
    String,
    Int,
}

#[derive(Clone, Copy)]
enum ListLookupResult<'plan> {
    /// Returns the matched list element directly.
    Element,
    /// Returns one property of the matched map element (NULL when absent).
    ElementProperty(&'plan str),
    /// Returns a constant literal when a match exists.
    Literal(&'plan Value),
}

enum ListLookupTable<'plan> {
    String(HashMap<&'plan str, &'plan Value, SeededFxBuildHasher>),
    Int(HashMap<i64, &'plan Value, SeededFxBuildHasher>),
}

pub(super) struct ListLookupDispatch<'plan> {
    pub(super) expression: &'plan ProjectionExpression,
    operand: &'plan ProjectionExpression,
    table: ListLookupTable<'plan>,
    result: ListLookupResult<'plan>,
    source_len: usize,
}

pub(super) struct ListLookupCandidate<'plan> {
    expression: &'plan ProjectionExpression,
    values: &'plan [Value],
    key_property: &'plan str,
    operand: &'plan ProjectionExpression,
    result: ListLookupResult<'plan>,
    key_kind: KeyKind,
    key_count: usize,
}

impl<'plan> ListLookupCandidate<'plan> {
    /// Recognizes a proven-safe constant-list first-match lookup whose every
    /// source element can be inspected without raising a runtime error.
    pub(super) fn detect(
        expression: &'plan ProjectionExpression,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Option<Self>> {
        let (inner, outer_property) = match expression {
            ProjectionExpression::PropertyAccess {
                expression: inner,
                key,
            } => (inner.as_ref(), Some(key.as_str())),
            other => (other, None),
        };
        let comprehension = match inner {
            ProjectionExpression::ListIndex { list, index }
                if matches!(index.as_ref(), ProjectionExpression::Literal(Value::Int(0))) =>
            {
                match list.as_ref() {
                    ProjectionExpression::ListComprehension(comprehension) => comprehension,
                    _ => return Ok(None),
                }
            }
            ProjectionExpression::ListFunction {
                function: ListFunction::Head,
                arguments,
            } => match arguments.as_slice() {
                [ProjectionExpression::ListComprehension(comprehension)] => comprehension,
                _ => return Ok(None),
            },
            _ => return Ok(None),
        };
        Self::from_comprehension(expression, comprehension, outer_property, task)
    }

    fn from_comprehension(
        expression: &'plan ProjectionExpression,
        comprehension: &'plan ListComprehensionProjection,
        outer_property: Option<&'plan str>,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Option<Self>> {
        let ProjectionExpression::Literal(Value::List(values)) = &comprehension.list else {
            return Ok(None);
        };
        if values.len() < MIN_DISPATCH_BRANCHES || values.len() > MAX_LIST_EXPRESSION_WORK {
            return Ok(None);
        }
        let Some(ProjectionExpression::Binary {
            left,
            op: ScalarBinaryOp::Eq,
            right,
        }) = &comprehension.predicate
        else {
            return Ok(None);
        };
        let extract_local_prop = |expr: &'plan ProjectionExpression| match expr {
            ProjectionExpression::LocalVariable {
                name,
                property: Some(property),
            } if name == &comprehension.variable => Some(property.as_str()),
            _ => None,
        };
        let (key_property, operand) = if let Some(prop) = extract_local_prop(left) {
            (prop, right.as_ref())
        } else if let Some(prop) = extract_local_prop(right) {
            (prop, left.as_ref())
        } else {
            return Ok(None);
        };
        if !matches!(
            operand,
            ProjectionExpression::Property { .. }
                | ProjectionExpression::Column(_)
                | ProjectionExpression::Id { .. }
                | ProjectionExpression::Literal(_)
        ) {
            return Ok(None);
        }
        let result = match (comprehension.projection.as_ref(), outer_property) {
            (None, None) => ListLookupResult::Element,
            (
                Some(ProjectionExpression::LocalVariable {
                    name,
                    property: None,
                }),
                None,
            ) if name == &comprehension.variable => ListLookupResult::Element,
            (None, Some(prop)) => ListLookupResult::ElementProperty(prop),
            (
                Some(ProjectionExpression::LocalVariable {
                    name,
                    property: None,
                }),
                Some(prop),
            ) if name == &comprehension.variable => ListLookupResult::ElementProperty(prop),
            (
                Some(ProjectionExpression::LocalVariable {
                    name,
                    property: Some(prop),
                }),
                None,
            ) if name == &comprehension.variable => {
                ListLookupResult::ElementProperty(prop.as_str())
            }
            (Some(ProjectionExpression::Literal(value)), None) => ListLookupResult::Literal(value),
            _ => return Ok(None),
        };
        let mut key_kind: Option<KeyKind> = None;
        let mut key_count = 0usize;
        for (index, value) in values.iter().enumerate() {
            if index % 64 == 0 {
                runtime_checkpoint(task)?;
            }
            match value {
                Value::Null => {}
                Value::Map(fields) => match fields.get(key_property) {
                    None | Some(Value::Null) => {}
                    Some(Value::String(_)) => match key_kind {
                        None => {
                            key_kind = Some(KeyKind::String);
                            key_count += 1;
                        }
                        Some(KeyKind::String) => key_count += 1,
                        Some(KeyKind::Int) => return Ok(None),
                    },
                    Some(Value::Int(_)) => match key_kind {
                        None => {
                            key_kind = Some(KeyKind::Int);
                            key_count += 1;
                        }
                        Some(KeyKind::Int) => key_count += 1,
                        Some(KeyKind::String) => return Ok(None),
                    },
                    _ => return Ok(None),
                },
                // Non-map elements fail property access during eager
                // comprehension evaluation; decline indexing so the error stays
                // visible even when an earlier element matched.
                _ => return Ok(None),
            }
        }
        let Some(key_kind) = key_kind else {
            return Ok(None);
        };
        if key_count < MIN_DISPATCH_BRANCHES {
            return Ok(None);
        }
        Ok(Some(Self {
            expression,
            values,
            key_property,
            operand,
            result,
            key_kind,
            key_count,
        }))
    }

    pub(super) fn table_bytes(&self) -> Option<usize> {
        let entry = match self.key_kind {
            KeyKind::String => hash_map_table_bytes::<&str, &Value>(self.key_count)?,
            KeyKind::Int => hash_map_table_bytes::<i64, &Value>(self.key_count)?,
        };
        std::mem::size_of::<ListLookupDispatch<'_>>().checked_add(entry)
    }

    pub(super) fn build(
        self,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<ListLookupDispatch<'plan>> {
        let table = match self.key_kind {
            KeyKind::String => {
                let mut map =
                    HashMap::with_capacity_and_hasher(self.key_count, SeededFxBuildHasher::new());
                for (index, value) in self.values.iter().enumerate() {
                    if index % 64 == 0 {
                        runtime_checkpoint(task)?;
                    }
                    if let Value::Map(fields) = value
                        && let Some(Value::String(key)) = fields.get(self.key_property)
                    {
                        // Preserve first-match semantics for duplicate keys.
                        map.entry(key.as_str()).or_insert(value);
                    }
                }
                ListLookupTable::String(map)
            }
            KeyKind::Int => {
                let mut map =
                    HashMap::with_capacity_and_hasher(self.key_count, SeededFxBuildHasher::new());
                for (index, value) in self.values.iter().enumerate() {
                    if index % 64 == 0 {
                        runtime_checkpoint(task)?;
                    }
                    if let Value::Map(fields) = value
                        && let Some(Value::Int(key)) = fields.get(self.key_property)
                    {
                        map.entry(*key).or_insert(value);
                    }
                }
                ListLookupTable::Int(map)
            }
        };
        Ok(ListLookupDispatch {
            expression: self.expression,
            operand: self.operand,
            table,
            result: self.result,
            source_len: self.values.len(),
        })
    }
}

impl ListLookupDispatch<'_> {
    pub(super) fn evaluate<'a>(
        &'a self,
        catalog: &'a Catalog,
        binding: &'a Binding,
        account: Option<&QueryMemoryAccount>,
        work: &ListWork,
        graph: Option<&ExpressionGraph<'_>>,
    ) -> Result<ProjectedValue<'a>> {
        // Mirror eager comprehension work accounting: element 0 charges 1 unit
        // before evaluating the predicate operand, and the remaining elements
        // charge the rest of the source list.
        work.charge(1)?;
        let operand = evaluate_projection_in_graph_with_work(
            self.operand,
            catalog,
            binding,
            account,
            work,
            graph,
        )?;
        work.charge(self.source_len.saturating_sub(1))?;
        let matched = match (&self.table, operand.as_ref()) {
            (ListLookupTable::String(map), Value::String(key)) => map.get(key.as_str()).copied(),
            (ListLookupTable::Int(map), Value::Int(key)) => map.get(key).copied(),
            // Every source element is proven safe and homogeneous in key type;
            // NULL and mismatched Value variants never equal any key under
            // HawDB's Value::eq semantics.
            _ => None,
        };
        let Some(element) = matched else {
            return Ok(ProjectedValue::scalar(Value::Null));
        };
        Ok(match self.result {
            ListLookupResult::Element => ProjectedValue::borrowed(element),
            ListLookupResult::ElementProperty(property) => match element {
                Value::Map(fields) => fields
                    .get(property)
                    .map(ProjectedValue::borrowed)
                    .unwrap_or_else(|| ProjectedValue::scalar(Value::Null)),
                _ => unreachable!("indexed list elements are proven maps"),
            },
            ListLookupResult::Literal(value) => ProjectedValue::borrowed(value),
        })
    }
}

/// Builds admitted lookup tables for all eligible candidates, declining them
/// cleanly if the working-memory budget cannot accommodate the hash tables.
pub(super) fn build_list_lookups<'plan>(
    candidates: Vec<ListLookupCandidate<'plan>>,
    account: &QueryMemoryAccount,
    task: Option<&RuntimeTaskContext>,
) -> Result<(Vec<ListLookupDispatch<'plan>>, Option<QueryMemoryLease>)> {
    if candidates.is_empty() {
        return Ok((Vec::new(), None));
    }
    let mut total_bytes = 0usize;
    for candidate in &candidates {
        let Some(bytes) = candidate.table_bytes() else {
            return Ok((Vec::new(), None));
        };
        let Some(next) = total_bytes.checked_add(bytes) else {
            return Ok((Vec::new(), None));
        };
        total_bytes = next;
    }
    let lease = match account.reserve(total_bytes) {
        Ok(lease) => lease,
        Err(hawdb_core::HawDBError::ResourceBudgetExceeded(_)) => return Ok((Vec::new(), None)),
        Err(error) => return Err(error),
    };
    let mut dispatches = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        dispatches.push(candidate.build(task)?);
    }
    Ok((dispatches, Some(lease)))
}

#[cfg(test)]
mod tests {
    use super::super::{evaluate_projection_borrowed, PreparedProjectionExpressions};
    use super::*;
    use crate::observer::QueryExecutionObserver;
    use crate::{QueryMemoryClass, QueryMemoryLedger};
    use hawdb_plan_cypher::Projection;
    use std::collections::BTreeMap;
    use std::num::NonZeroUsize;

    fn string_candidates(count: usize) -> Vec<Value> {
        let mut values: Vec<Value> = (0..count)
            .map(|index| {
                Value::Map(BTreeMap::from([
                    ("id".into(), Value::String(format!("memory-{index:08}"))),
                    ("score".into(), Value::Float(index as f64 / count as f64)),
                    ("ordinal".into(), Value::Int(index as i64)),
                    (
                        "confidence".into(),
                        if index % 5 == 0 {
                            Value::Null
                        } else {
                            Value::Float(0.8)
                        },
                    ),
                ]))
            })
            .collect();
        // Include a duplicate for index 0 (must keep first), a NULL element,
        // and maps with missing/NULL keys.
        values.push(Value::Map(BTreeMap::from([
            ("id".into(), Value::String("memory-00000000".into())),
            ("score".into(), Value::Float(999.0)),
            ("ordinal".into(), Value::Int(-999)),
        ])));
        values.push(Value::Null);
        values.push(Value::Map(BTreeMap::new()));
        values.push(Value::Map(BTreeMap::from([("id".into(), Value::Null)])));
        values
    }

    fn int_candidates(count: usize) -> Vec<Value> {
        let mut values: Vec<Value> = (0..count)
            .map(|index| {
                Value::Map(BTreeMap::from([
                    ("id".into(), Value::Int(index as i64)),
                    ("score".into(), Value::Int((index * 10) as i64)),
                ]))
            })
            .collect();
        values.push(Value::Map(BTreeMap::from([
            ("id".into(), Value::Int(0)),
            ("score".into(), Value::Int(-1)),
        ])));
        values.push(Value::Null);
        values.push(Value::Map(BTreeMap::from([("id".into(), Value::Null)])));
        values
    }

    fn comprehension(
        values: Vec<Value>,
        reversed_eq: bool,
        projection: Option<ProjectionExpression>,
    ) -> ProjectionExpression {
        let local_id = ProjectionExpression::LocalVariable {
            name: "c".into(),
            property: Some("id".into()),
        };
        let operand = ProjectionExpression::Column("key".into());
        let (left, right) = if reversed_eq {
            (operand, local_id)
        } else {
            (local_id, operand)
        };
        ProjectionExpression::ListComprehension(Box::new(ListComprehensionProjection {
            variable: "c".into(),
            list: ProjectionExpression::Literal(Value::List(values)),
            predicate: Some(ProjectionExpression::Binary {
                left: Box::new(left),
                op: ScalarBinaryOp::Eq,
                right: Box::new(right),
            }),
            projection,
        }))
    }

    fn list_index_zero(list: ProjectionExpression) -> ProjectionExpression {
        ProjectionExpression::ListIndex {
            list: Box::new(list),
            index: Box::new(ProjectionExpression::Literal(Value::Int(0))),
        }
    }

    fn head_call(list: ProjectionExpression) -> ProjectionExpression {
        ProjectionExpression::ListFunction {
            function: ListFunction::Head,
            arguments: vec![list],
        }
    }

    #[test]
    fn list_lookup_dispatch_matches_generic_across_forms_and_sizes() {
        let budget = NonZeroUsize::new(8 * 1024 * 1024).unwrap();
        let catalog = Catalog::default();

        for count in [16usize, 64, 1200] {
            let candidates = string_candidates(count);
            let forms = [
                list_index_zero(comprehension(candidates.clone(), false, None)),
                list_index_zero(comprehension(
                    candidates.clone(),
                    true,
                    Some(ProjectionExpression::LocalVariable {
                        name: "c".into(),
                        property: None,
                    }),
                )),
                list_index_zero(comprehension(
                    candidates.clone(),
                    false,
                    Some(ProjectionExpression::LocalVariable {
                        name: "c".into(),
                        property: Some("score".into()),
                    }),
                )),
                list_index_zero(comprehension(
                    candidates.clone(),
                    false,
                    Some(ProjectionExpression::LocalVariable {
                        name: "c".into(),
                        property: Some("confidence".into()),
                    }),
                )),
                list_index_zero(comprehension(
                    candidates.clone(),
                    false,
                    Some(ProjectionExpression::Literal(Value::Int(42))),
                )),
                head_call(comprehension(candidates.clone(), false, None)),
                ProjectionExpression::PropertyAccess {
                    expression: Box::new(list_index_zero(comprehension(
                        candidates.clone(),
                        false,
                        None,
                    ))),
                    key: "ordinal".into(),
                },
                ProjectionExpression::Coalesce(vec![
                    list_index_zero(comprehension(
                        candidates.clone(),
                        false,
                        Some(ProjectionExpression::LocalVariable {
                            name: "c".into(),
                            property: Some("confidence".into()),
                        }),
                    )),
                    ProjectionExpression::Literal(Value::Float(-1.0)),
                ]),
            ];

            for expression in forms {
                let items = [Projection {
                    name: "out".into(),
                    expression,
                }];
                let ledger = QueryMemoryLedger::new(budget);
                let account =
                    ledger.account(QueryMemoryClass::PipelineBatch, "list lookup test", budget);
                let observer = QueryExecutionObserver::default();
                let prepared =
                    PreparedProjectionExpressions::new(&items, &account, None, &observer).unwrap();
                assert_eq!(prepared.list_lookup_table_count(), 1);
                assert!(ledger.snapshot().used_bytes > 0);

                let probe_keys = [
                    Value::String("memory-00000000".into()),
                    Value::String(format!("memory-{:08}", count / 2)),
                    Value::String(format!("memory-{:08}", count - 1)),
                    Value::String("absent".into()),
                    Value::Null,
                    Value::Int(0),
                ];
                for key in probe_keys {
                    let binding = Binding::scalar("key", key);
                    let expected = evaluate_projection_borrowed(
                        &items[0].expression,
                        &catalog,
                        &binding,
                        Some(&account),
                    )
                    .unwrap();
                    let actual = prepared
                        .evaluate(
                            &items[0].expression,
                            &catalog,
                            &binding,
                            Some(&account),
                            &observer,
                        )
                        .unwrap();
                    assert_eq!(actual.as_ref(), expected.as_ref());
                }
                let report = observer.into_reports().pipeline_memory;
                assert_eq!(report.simple_case_dispatch_tables, 0);
                assert_eq!(report.simple_case_dispatch_lookups, 0);
                drop(prepared);
                assert_eq!(ledger.snapshot().used_bytes, 0);
            }
        }
    }

    #[test]
    fn list_lookup_dispatch_supports_integer_keys() {
        let budget = NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::PipelineBatch, "int lookup test", budget);
        let observer = QueryExecutionObserver::default();
        let catalog = Catalog::default();

        let items = [Projection {
            name: "score".into(),
            expression: list_index_zero(comprehension(
                int_candidates(32),
                false,
                Some(ProjectionExpression::LocalVariable {
                    name: "c".into(),
                    property: Some("score".into()),
                }),
            )),
        }];
        let prepared =
            PreparedProjectionExpressions::new(&items, &account, None, &observer).unwrap();
        assert_eq!(prepared.list_lookup_table_count(), 1);
        for key in [
            Value::Int(0),
            Value::Int(15),
            Value::Int(31),
            Value::Int(999),
            Value::Null,
            Value::String("0".into()),
            Value::Float(0.0),
        ] {
            let binding = Binding::scalar("key", key);
            let expected = evaluate_projection_borrowed(
                &items[0].expression,
                &catalog,
                &binding,
                Some(&account),
            )
            .unwrap();
            let actual = prepared
                .evaluate(
                    &items[0].expression,
                    &catalog,
                    &binding,
                    Some(&account),
                    &observer,
                )
                .unwrap();
            assert_eq!(actual.as_ref(), expected.as_ref());
        }
        drop(prepared);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn list_lookup_dispatch_declines_unsafe_trailing_elements_and_small_budgets() {
        let catalog = Catalog::default();
        let big_budget = NonZeroUsize::new(1024 * 1024).unwrap();

        // Trailing non-map element must remain an error even after an earlier match.
        let mut unsafe_candidates = string_candidates(12);
        unsafe_candidates.push(Value::String("not-a-map".into()));
        let items = [Projection {
            name: "cand".into(),
            expression: list_index_zero(comprehension(unsafe_candidates, false, None)),
        }];
        let ledger = QueryMemoryLedger::new(big_budget);
        let account = ledger.account(QueryMemoryClass::PipelineBatch, "unsafe test", big_budget);
        let observer = QueryExecutionObserver::default();
        let prepared =
            PreparedProjectionExpressions::new(&items, &account, None, &observer).unwrap();
        assert_eq!(prepared.list_lookup_table_count(), 0);
        let binding = Binding::scalar("key", Value::String("memory-00000000".into()));
        let err = prepared
            .evaluate(
                &items[0].expression,
                &catalog,
                &binding,
                Some(&account),
                &observer,
            )
            .err()
            .expect("trailing non-map must error")
            .to_string();
        assert!(err.contains("requires a map value"), "{err}");

        // Tight workspace declines indexing cleanly without failing execution.
        let tiny_budget = NonZeroUsize::new(256).unwrap();
        let tiny_ledger = QueryMemoryLedger::new(tiny_budget);
        let tiny_account =
            tiny_ledger.account(QueryMemoryClass::PipelineBatch, "tiny test", tiny_budget);
        let tiny_observer = QueryExecutionObserver::default();
        let safe_items = [Projection {
            name: "score".into(),
            expression: list_index_zero(comprehension(
                string_candidates(20),
                false,
                Some(ProjectionExpression::LocalVariable {
                    name: "c".into(),
                    property: Some("score".into()),
                }),
            )),
        }];
        let prepared =
            PreparedProjectionExpressions::new(&safe_items, &tiny_account, None, &tiny_observer)
                .unwrap();
        assert_eq!(prepared.list_lookup_table_count(), 0);
        let actual = prepared
            .evaluate(
                &safe_items[0].expression,
                &catalog,
                &binding,
                Some(&tiny_account),
                &tiny_observer,
            )
            .unwrap();
        assert_eq!(actual.as_ref(), &Value::Float(0.0));
        drop(actual);
        drop(prepared);
        assert_eq!(tiny_ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn first_match_comprehension_short_circuits_safely_and_preserves_errors() {
        let catalog = Catalog::default();
        let budget = NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::PipelineBatch, "first test", budget);

        // Owned computed list: head([x IN range(1, 1000) WHERE x >= 5])
        let range_expr = ProjectionExpression::ListFunction {
            function: ListFunction::Range,
            arguments: vec![
                ProjectionExpression::Literal(Value::Int(1)),
                ProjectionExpression::Literal(Value::Int(1000)),
            ],
        };
        let head_range = head_call(ProjectionExpression::ListComprehension(Box::new(
            ListComprehensionProjection {
                variable: "x".into(),
                list: range_expr,
                predicate: Some(ProjectionExpression::Binary {
                    left: Box::new(ProjectionExpression::LocalVariable {
                        name: "x".into(),
                        property: None,
                    }),
                    op: ScalarBinaryOp::Gte,
                    right: Box::new(ProjectionExpression::Literal(Value::Int(5))),
                }),
                projection: None,
            },
        )));
        let empty = Binding::values(BTreeMap::new());
        let value =
            evaluate_projection_borrowed(&head_range, &catalog, &empty, Some(&account)).unwrap();
        assert_eq!(value.as_ref(), &Value::Int(5));

        // Failing projection on a later match must still raise its error.
        let failing_proj = list_index_zero(ProjectionExpression::ListComprehension(Box::new(
            ListComprehensionProjection {
                variable: "x".into(),
                list: ProjectionExpression::Literal(Value::List(vec![
                    Value::Int(1),
                    Value::Int(0),
                ])),
                predicate: Some(ProjectionExpression::Binary {
                    left: Box::new(ProjectionExpression::LocalVariable {
                        name: "x".into(),
                        property: None,
                    }),
                    op: ScalarBinaryOp::Gte,
                    right: Box::new(ProjectionExpression::Literal(Value::Int(0))),
                }),
                projection: Some(ProjectionExpression::Binary {
                    left: Box::new(ProjectionExpression::Literal(Value::Int(10))),
                    op: ScalarBinaryOp::Divide,
                    right: Box::new(ProjectionExpression::LocalVariable {
                        name: "x".into(),
                        property: None,
                    }),
                }),
            },
        )));
        assert!(
            evaluate_projection_borrowed(&failing_proj, &catalog, &empty, Some(&account)).is_err()
        );
    }

    #[test]
    fn list_lookup_coalesce_shares_list_work_and_stays_lazy_with_or_without_table() {
        let catalog = Catalog::default();
        // 16 candidates + 4 extras = 20 work units. Pair with a string whose
        // size() uses MAX_LIST_EXPRESSION_WORK - 10 so combined work exceeds
        // MAX_LIST_EXPRESSION_WORK only when ListWork is shared across COALESCE.
        let candidates = string_candidates(16);
        let size_s = ProjectionExpression::ListFunction {
            function: ListFunction::Size,
            arguments: vec![ProjectionExpression::Column("s".into())],
        };
        let work_limit_expr = ProjectionExpression::Coalesce(vec![
            list_index_zero(comprehension(
                candidates.clone(),
                false,
                Some(ProjectionExpression::LocalVariable {
                    name: "c".into(),
                    property: Some("score".into()),
                }),
            )),
            size_s,
        ]);
        let lazy_expr = ProjectionExpression::Coalesce(vec![
            list_index_zero(comprehension(
                candidates,
                false,
                Some(ProjectionExpression::LocalVariable {
                    name: "c".into(),
                    property: Some("ordinal".into()),
                }),
            )),
            ProjectionExpression::Lower(Box::new(ProjectionExpression::Literal(Value::Int(1)))),
        ]);
        let items = [
            Projection {
                name: "work_limit".into(),
                expression: work_limit_expr,
            },
            Projection {
                name: "lazy".into(),
                expression: lazy_expr,
            },
        ];

        let miss_binding = Binding::values(BTreeMap::from([
            ("key".into(), Value::String("absent".into())),
            (
                "s".into(),
                Value::String("a".repeat(MAX_LIST_EXPRESSION_WORK - 10)),
            ),
        ]));
        let hit_binding = Binding::values(BTreeMap::from([
            ("key".into(), Value::String("memory-00000000".into())),
            ("s".into(), Value::String("ok".into())),
        ]));

        let generic_budget = NonZeroUsize::new(1024 * 1024).unwrap();
        let generic_ledger = QueryMemoryLedger::new(generic_budget);
        let generic_account = generic_ledger.account(
            QueryMemoryClass::PipelineBatch,
            "generic list coalesce",
            generic_budget,
        );
        let expected_err = evaluate_projection_borrowed(
            &items[0].expression,
            &catalog,
            &miss_binding,
            Some(&generic_account),
        )
        .err()
        .expect("generic list lookup COALESCE must exceed MAX_LIST_EXPRESSION_WORK")
        .to_string();
        assert!(
            expected_err.contains("exceed the work limit"),
            "{expected_err}"
        );

        for (budget_bytes, expect_tables) in [(1024 * 1024, 2usize), (128, 0usize)] {
            let budget = NonZeroUsize::new(budget_bytes).unwrap();
            let ledger = QueryMemoryLedger::new(budget);
            let account = ledger.account(
                QueryMemoryClass::PipelineBatch,
                "list coalesce test",
                budget,
            );
            let observer = QueryExecutionObserver::default();
            let prepared =
                PreparedProjectionExpressions::new(&items, &account, None, &observer).unwrap();
            assert_eq!(prepared.list_lookup_table_count(), expect_tables);

            let actual_err = prepared
                .evaluate(
                    &items[0].expression,
                    &catalog,
                    &miss_binding,
                    Some(&account),
                    &observer,
                )
                .err()
                .expect("dispatched list lookup COALESCE must enforce the same work limit")
                .to_string();
            assert_eq!(actual_err, expected_err);

            // First matching child returns non-null and skips failing fallback.
            let hit = prepared
                .evaluate(
                    &items[1].expression,
                    &catalog,
                    &hit_binding,
                    Some(&account),
                    &observer,
                )
                .unwrap();
            assert_eq!(hit.as_ref(), &Value::Int(0));

            drop(prepared);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }

    #[test]
    #[ignore = "manual release list lookup and simple CASE dispatch benchmark"]
    fn list_lookup_dispatch_benchmark() {
        use std::hint::black_box;
        use std::time::Instant;

        let catalog = Catalog::default();
        let budget = NonZeroUsize::new(64 * 1024 * 1024).unwrap();

        for (label, count, iters, expr_kind) in [
            ("str_proj_512", 512usize, 20usize, "str_proj"),
            ("str_prop_access_512", 512, 20, "str_prop_access"),
            ("str_full_2048", 2048, 5, "str_full"),
            ("int_proj_512", 512, 20, "int_proj"),
            ("head_512", 512, 20, "head"),
        ] {
            let expression = match expr_kind {
                "str_proj" => list_index_zero(comprehension(
                    string_candidates(count),
                    false,
                    Some(ProjectionExpression::LocalVariable {
                        name: "c".into(),
                        property: Some("score".into()),
                    }),
                )),
                "str_prop_access" => ProjectionExpression::PropertyAccess {
                    expression: Box::new(list_index_zero(comprehension(
                        string_candidates(count),
                        false,
                        None,
                    ))),
                    key: "score".into(),
                },
                "str_full" => list_index_zero(comprehension(string_candidates(count), false, None)),
                "int_proj" => list_index_zero(comprehension(
                    int_candidates(count),
                    false,
                    Some(ProjectionExpression::LocalVariable {
                        name: "c".into(),
                        property: Some("score".into()),
                    }),
                )),
                "head" => head_call(comprehension(string_candidates(count), false, None)),
                _ => unreachable!(),
            };
            let bindings: Vec<Binding> = (0..count)
                .map(|i| {
                    let key = if expr_kind == "int_proj" {
                        Value::Int(i as i64)
                    } else {
                        Value::String(format!("memory-{i:08}"))
                    };
                    Binding::scalar("key", key)
                })
                .collect();
            let items = [Projection {
                name: "out".into(),
                expression,
            }];

            // Baseline: generic per-row evaluation (no ListLookupDispatch)
            let ledger = QueryMemoryLedger::new(budget);
            let account = ledger.account(QueryMemoryClass::PipelineBatch, "bench generic", budget);
            let start = Instant::now();
            for _ in 0..iters {
                for binding in &bindings {
                    let v = evaluate_projection_borrowed(
                        &items[0].expression,
                        &catalog,
                        binding,
                        Some(&account),
                    )
                    .unwrap();
                    black_box(v.as_ref());
                }
            }
            let generic_us = start.elapsed().as_secs_f64() * 1_000_000.0 / iters as f64;

            // Optimized: PreparedProjectionExpressions (build + probe per query)
            let observer = QueryExecutionObserver::default();
            let start = Instant::now();
            for _ in 0..iters {
                let prepared =
                    PreparedProjectionExpressions::new(&items, &account, None, &observer).unwrap();
                for binding in &bindings {
                    let v = prepared
                        .evaluate(
                            &items[0].expression,
                            &catalog,
                            binding,
                            Some(&account),
                            &observer,
                        )
                        .unwrap();
                    black_box(v.as_ref());
                }
            }
            let prepared_us = start.elapsed().as_secs_f64() * 1_000_000.0 / iters as f64;

            println!(
                "{label}: generic={generic_us:.1} us/query, prepared={prepared_us:.1} us/query, speedup={:.1}x",
                generic_us / prepared_us
            );
        }
    }
}
