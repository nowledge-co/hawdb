// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Query-owned hash dispatch for simple CASE with constant string/integer keys
//! and constant-list first-match lookups. Values and result expressions remain
//! borrowed from the bound physical plan.

#[cfg(test)]
use super::evaluate_projection_borrowed;
use super::list_lookup::{build_list_lookups, ListLookupCandidate, ListLookupDispatch};
use super::value::{evaluate_projection_in_graph_with_work, ListWork};
use super::{
    evaluate_projection_in_graph, Binding, Catalog, ExpressionGraph, ProjectedValue, Projection,
    ProjectionExpression,
};
use crate::observer::ExecutionObserver;
use crate::pipeline::runtime_checkpoint;
use crate::{QueryMemoryAccount, QueryMemoryLease};
use hawdb_core::{HawDBError, Result, RuntimeTaskContext, Value};
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};

pub(super) const MIN_DISPATCH_BRANCHES: usize = 8;

/// Fast per-table randomly seeded 64-bit Fx-style hasher for query-owned
/// dispatch tables. Avoids external dependencies while providing O(1) lookup
/// without static hash-collision predictability.
#[derive(Clone)]
pub(super) struct SeededFxBuildHasher {
    seed: u64,
}

impl SeededFxBuildHasher {
    pub(super) fn new() -> Self {
        Self {
            seed: RandomState::new().hash_one(0u64),
        }
    }
}

pub(super) struct SeededFxHasher {
    hash: u64,
}

const FX_K: u64 = 0x517c_c1b7_2722_0a95;

impl SeededFxHasher {
    #[inline]
    fn mix(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(FX_K);
    }
}

impl Hasher for SeededFxHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, mut rem) = bytes.as_chunks::<8>();
        for &chunk in chunks {
            self.mix(u64::from_ne_bytes(chunk));
        }
        if rem.len() >= 4 {
            self.mix(u64::from(u32::from_ne_bytes(
                rem[..4].try_into().expect("4-byte chunk"),
            )));
            rem = &rem[4..];
        }
        if rem.len() >= 2 {
            self.mix(u64::from(u16::from_ne_bytes(
                rem[..2].try_into().expect("2-byte chunk"),
            )));
            rem = &rem[2..];
        }
        if let Some(&last) = rem.first() {
            self.mix(u64::from(last));
        }
        self.mix(bytes.len() as u64);
    }

    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.mix(u64::from(i));
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.mix(i);
    }

    #[inline]
    fn write_i64(&mut self, i: i64) {
        self.mix(i as u64);
    }
}

impl BuildHasher for SeededFxBuildHasher {
    type Hasher = SeededFxHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        SeededFxHasher { hash: self.seed }
    }
}

/// Conservative upper bound on the heap bytes owned by a `HashMap` sized for
/// `len` entries via `HashMap::with_capacity_and_hasher(len, ...)`.
pub(super) fn hash_map_table_bytes<K, V>(len: usize) -> Option<usize> {
    if len == 0 {
        return Some(std::mem::size_of::<HashMap<K, V, SeededFxBuildHasher>>());
    }
    let buckets = len
        .checked_mul(8)?
        .div_ceil(7)
        .max(4)
        .checked_next_power_of_two()?;
    let entry_bytes = buckets.checked_mul(std::mem::size_of::<(K, V)>())?;
    let ctrl_bytes = buckets.checked_add(16)?;
    std::mem::size_of::<HashMap<K, V, SeededFxBuildHasher>>()
        .checked_add(entry_bytes)?
        .checked_add(ctrl_bytes)
}

#[derive(Clone, Copy)]
enum CaseKeyKind {
    String,
    Int,
}

enum SimpleCaseTable<'plan> {
    String(HashMap<&'plan str, &'plan ProjectionExpression, SeededFxBuildHasher>),
    Int(HashMap<i64, &'plan ProjectionExpression, SeededFxBuildHasher>),
}

struct SimpleCaseDispatch<'plan> {
    expression: &'plan ProjectionExpression,
    operand: &'plan ProjectionExpression,
    table: SimpleCaseTable<'plan>,
    otherwise: Option<&'plan ProjectionExpression>,
}

pub(crate) struct PreparedProjectionExpressions<'plan> {
    cases: Vec<SimpleCaseDispatch<'plan>>,
    list_lookups: Vec<ListLookupDispatch<'plan>>,
    _case_allocation: Option<QueryMemoryLease>,
    _list_allocation: Option<QueryMemoryLease>,
}

fn eligible_case(expression: &ProjectionExpression) -> Option<(CaseKeyKind, usize)> {
    let ProjectionExpression::Case {
        operand: Some(operand),
        branches,
        ..
    } = expression
    else {
        return None;
    };
    if !matches!(
        operand.as_ref(),
        ProjectionExpression::Property { .. }
            | ProjectionExpression::Column(_)
            | ProjectionExpression::Id { .. }
    ) || branches.len() < MIN_DISPATCH_BRANCHES
    {
        return None;
    }
    let mut kind: Option<CaseKeyKind> = None;
    let mut non_null = 0usize;
    for (key, _) in branches {
        match key {
            ProjectionExpression::Literal(Value::Null) => {}
            ProjectionExpression::Literal(Value::String(_)) => match kind {
                None => {
                    kind = Some(CaseKeyKind::String);
                    non_null += 1;
                }
                Some(CaseKeyKind::String) => non_null += 1,
                Some(CaseKeyKind::Int) => return None,
            },
            ProjectionExpression::Literal(Value::Int(_)) => match kind {
                None => {
                    kind = Some(CaseKeyKind::Int);
                    non_null += 1;
                }
                Some(CaseKeyKind::Int) => non_null += 1,
                Some(CaseKeyKind::String) => return None,
            },
            _ => return None,
        }
    }
    // Preserve previous behavior for all-NULL CASE branches (treated as String).
    Some((kind.unwrap_or(CaseKeyKind::String), non_null))
}

fn collect_expressions<'plan>(
    expression: &'plan ProjectionExpression,
    task: Option<&RuntimeTaskContext>,
    case_candidates: &mut Vec<(&'plan ProjectionExpression, CaseKeyKind, usize)>,
    list_candidates: &mut Vec<ListLookupCandidate<'plan>>,
) -> Result<()> {
    if let Some((kind, non_null)) = eligible_case(expression) {
        case_candidates.push((expression, kind, non_null));
        return Ok(());
    }
    if let Some(candidate) = ListLookupCandidate::detect(expression, task)? {
        list_candidates.push(candidate);
        return Ok(());
    }
    if let ProjectionExpression::Coalesce(children) = expression {
        for child in children {
            collect_expressions(child, task, case_candidates, list_candidates)?;
        }
    }
    Ok(())
}

impl<'plan> PreparedProjectionExpressions<'plan> {
    pub(crate) fn new(
        items: &'plan [Projection],
        account: &QueryMemoryAccount,
        task: Option<&RuntimeTaskContext>,
        observer: &dyn ExecutionObserver,
    ) -> Result<Self> {
        let mut case_candidates = Vec::new();
        let mut list_candidates = Vec::new();
        for item in items {
            collect_expressions(
                &item.expression,
                task,
                &mut case_candidates,
                &mut list_candidates,
            )?;
        }

        let (cases, case_allocation) =
            build_simple_cases(case_candidates, account, task, observer)?;
        let (list_lookups, list_allocation) = build_list_lookups(list_candidates, account, task)?;

        Ok(Self {
            cases,
            list_lookups,
            _case_allocation: case_allocation,
            _list_allocation: list_allocation,
        })
    }

    #[cfg(test)]
    pub(crate) fn list_lookup_table_count(&self) -> usize {
        self.list_lookups.len()
    }

    #[cfg(test)]
    pub(crate) fn evaluate<'a>(
        &'a self,
        expression: &'a ProjectionExpression,
        catalog: &'a Catalog,
        binding: &'a Binding,
        account: Option<&QueryMemoryAccount>,
        observer: &dyn ExecutionObserver,
    ) -> Result<ProjectedValue<'a>> {
        self.evaluate_in_graph(expression, catalog, binding, account, observer, None)
    }

    pub(crate) fn evaluate_in_graph<'a>(
        &'a self,
        expression: &'a ProjectionExpression,
        catalog: &'a Catalog,
        binding: &'a Binding,
        account: Option<&QueryMemoryAccount>,
        observer: &dyn ExecutionObserver,
        graph: Option<&ExpressionGraph<'_>>,
    ) -> Result<ProjectedValue<'a>> {
        if self.cases.is_empty() && self.list_lookups.is_empty() {
            return evaluate_projection_in_graph(expression, catalog, binding, account, graph);
        }
        let work = ListWork::default();
        self.evaluate_with_context(
            expression,
            PreparedEvalContext {
                catalog,
                binding,
                account,
                observer,
                work: &work,
                graph,
            },
        )
    }

    fn evaluate_with_context<'a>(
        &'a self,
        expression: &'a ProjectionExpression,
        ctx: PreparedEvalContext<'a, '_>,
    ) -> Result<ProjectedValue<'a>> {
        let evaluate = |expression| {
            evaluate_projection_in_graph_with_work(
                expression,
                ctx.catalog,
                ctx.binding,
                ctx.account,
                ctx.work,
                ctx.graph,
            )
        };
        if let Some(dispatch) = self
            .cases
            .iter()
            .find(|case| std::ptr::eq(case.expression, expression))
        {
            let operand = evaluate(dispatch.operand)?;
            let result = match (&dispatch.table, operand.as_ref()) {
                (SimpleCaseTable::String(map), Value::String(key)) => {
                    map.get(key.as_str()).copied().or(dispatch.otherwise)
                }
                (SimpleCaseTable::Int(map), Value::Int(key)) => {
                    map.get(key).copied().or(dispatch.otherwise)
                }
                (_, Value::Null) => dispatch.otherwise,
                _ => return evaluate(expression),
            };
            ctx.observer.record_simple_case_dispatch(0, 1);
            return match result {
                Some(result) => evaluate(result),
                None => Ok(ProjectedValue::scalar(Value::Null)),
            };
        }
        if let Some(dispatch) = self
            .list_lookups
            .iter()
            .find(|lookup| std::ptr::eq(lookup.expression, expression))
        {
            return dispatch.evaluate(ctx.catalog, ctx.binding, ctx.account, ctx.work, ctx.graph);
        }
        if let ProjectionExpression::Coalesce(children) = expression {
            for child in children {
                let value = self.evaluate_with_context(child, ctx)?;
                if value.as_ref() != &Value::Null {
                    return Ok(value);
                }
            }
            return Ok(ProjectedValue::scalar(Value::Null));
        }
        evaluate(expression)
    }
}

#[derive(Clone, Copy)]
struct PreparedEvalContext<'a, 'b> {
    catalog: &'a Catalog,
    binding: &'a Binding,
    account: Option<&'b QueryMemoryAccount>,
    observer: &'b dyn ExecutionObserver,
    work: &'b ListWork,
    graph: Option<&'b ExpressionGraph<'b>>,
}

fn build_simple_cases<'plan>(
    candidates: Vec<(&'plan ProjectionExpression, CaseKeyKind, usize)>,
    account: &QueryMemoryAccount,
    task: Option<&RuntimeTaskContext>,
    observer: &dyn ExecutionObserver,
) -> Result<(Vec<SimpleCaseDispatch<'plan>>, Option<QueryMemoryLease>)> {
    if candidates.is_empty() {
        return Ok((Vec::new(), None));
    }
    let mut bytes = 0usize;
    for &(_, kind, non_null) in &candidates {
        let Some(table_bytes) = (match kind {
            CaseKeyKind::String => hash_map_table_bytes::<&str, &ProjectionExpression>(non_null),
            CaseKeyKind::Int => hash_map_table_bytes::<i64, &ProjectionExpression>(non_null),
        }) else {
            return Ok((Vec::new(), None));
        };
        let Some(next) = bytes
            .checked_add(std::mem::size_of::<SimpleCaseDispatch<'_>>())
            .and_then(|total| total.checked_add(table_bytes))
        else {
            return Ok((Vec::new(), None));
        };
        bytes = next;
    }
    let allocation = match account.reserve(bytes) {
        Ok(allocation) => allocation,
        // Dispatch is optional: the generic expression owns no table and
        // remains a complete execution path under a small workspace.
        Err(HawDBError::ResourceBudgetExceeded(_)) => return Ok((Vec::new(), None)),
        Err(error) => return Err(error),
    };
    let mut cases = Vec::with_capacity(candidates.len());
    for (expression, kind, non_null) in candidates {
        runtime_checkpoint(task)?;
        let ProjectionExpression::Case {
            operand: Some(operand),
            branches,
            otherwise,
        } = expression
        else {
            unreachable!()
        };
        let table = match kind {
            CaseKeyKind::String => {
                let mut map =
                    HashMap::with_capacity_and_hasher(non_null, SeededFxBuildHasher::new());
                for (index, (key, result)) in branches.iter().enumerate() {
                    if index % 64 == 0 {
                        runtime_checkpoint(task)?;
                    }
                    if let ProjectionExpression::Literal(Value::String(key)) = key {
                        // CASE chooses the first duplicate, even if its result is NULL.
                        map.entry(key.as_str()).or_insert(result);
                    }
                }
                SimpleCaseTable::String(map)
            }
            CaseKeyKind::Int => {
                let mut map =
                    HashMap::with_capacity_and_hasher(non_null, SeededFxBuildHasher::new());
                for (index, (key, result)) in branches.iter().enumerate() {
                    if index % 64 == 0 {
                        runtime_checkpoint(task)?;
                    }
                    if let ProjectionExpression::Literal(Value::Int(key)) = key {
                        map.entry(*key).or_insert(result);
                    }
                }
                SimpleCaseTable::Int(map)
            }
        };
        cases.push(SimpleCaseDispatch {
            expression,
            operand,
            table,
            otherwise: otherwise.as_deref(),
        });
    }
    observer.record_simple_case_dispatch(cases.len(), 0);
    Ok((cases, Some(allocation)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observer::QueryExecutionObserver;
    use crate::{QueryMemoryClass, QueryMemoryLedger};
    use std::num::NonZeroUsize;

    fn projection(count: usize) -> Projection {
        Projection {
            name: "score".into(),
            expression: ProjectionExpression::Case {
                operand: Some(Box::new(ProjectionExpression::Column("key".into()))),
                branches: (0..count)
                    .map(|index| {
                        (
                            ProjectionExpression::Literal(Value::String(format!("key-{index}"))),
                            ProjectionExpression::Literal(Value::Int(index as i64)),
                        )
                    })
                    .collect(),
                otherwise: Some(Box::new(ProjectionExpression::Literal(Value::Int(-1)))),
            },
        }
    }

    #[test]
    fn prepared_cases_match_generic_evaluation_and_report_actual_lookups() {
        for count in [20, 100, 512] {
            let items = [projection(count)];
            let budget = NonZeroUsize::new(1024 * 1024).unwrap();
            let ledger = QueryMemoryLedger::new(budget);
            let account = ledger.account(QueryMemoryClass::PipelineBatch, "CASE test", budget);
            let observer = QueryExecutionObserver::default();
            let prepared =
                PreparedProjectionExpressions::new(&items, &account, None, &observer).unwrap();
            let catalog = Catalog::default();
            for index in 0..count {
                let binding = Binding::scalar("key", Value::String(format!("key-{index}")));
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
            for key in [Value::Null, Value::String("missing".into()), Value::Int(0)] {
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
            assert_eq!(report.simple_case_dispatch_tables, 1);
            assert_eq!(report.simple_case_dispatch_lookups, count + 2);
            assert!(ledger.snapshot().used_bytes > 0);
            drop(prepared);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }

    #[test]
    fn dispatch_preserves_first_match_null_keys_and_lazy_errors() {
        let mut item = projection(20);
        let ProjectionExpression::Case { branches, .. } = &mut item.expression else {
            unreachable!()
        };
        branches[0].1 = ProjectionExpression::Literal(Value::Null);
        branches.push((
            ProjectionExpression::Literal(Value::String("key-0".into())),
            ProjectionExpression::Literal(Value::Int(99)),
        ));
        // A NULL key is not selected by a NULL operand; its failing result is lazy.
        branches.push((
            ProjectionExpression::Literal(Value::Null),
            ProjectionExpression::Lower(Box::new(ProjectionExpression::Literal(Value::Int(1)))),
        ));
        let items = [item];
        let budget = NonZeroUsize::new(64 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::PipelineBatch, "CASE test", budget);
        let observer = QueryExecutionObserver::default();
        let prepared =
            PreparedProjectionExpressions::new(&items, &account, None, &observer).unwrap();
        let catalog = Catalog::default();
        for (key, expected) in [
            (Value::String("key-0".into()), Value::Null),
            (Value::Null, Value::Int(-1)),
        ] {
            let binding = Binding::scalar("key", key);
            assert_eq!(
                prepared
                    .evaluate(
                        &items[0].expression,
                        &catalog,
                        &binding,
                        Some(&account),
                        &observer
                    )
                    .unwrap()
                    .as_ref(),
                &expected
            );
        }
    }

    #[test]
    fn small_workspace_retains_complete_generic_case() {
        let items = [projection(20)];
        let budget = NonZeroUsize::new(256).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::PipelineBatch, "CASE test", budget);
        let observer = QueryExecutionObserver::default();
        let prepared =
            PreparedProjectionExpressions::new(&items, &account, None, &observer).unwrap();
        let catalog = Catalog::default();
        let binding = Binding::scalar("key", Value::String("key-19".into()));
        assert_eq!(
            prepared
                .evaluate(
                    &items[0].expression,
                    &catalog,
                    &binding,
                    Some(&account),
                    &observer
                )
                .unwrap()
                .as_ref(),
            &Value::Int(19)
        );
        assert_eq!(
            observer
                .into_reports()
                .pipeline_memory
                .simple_case_dispatch_tables,
            0
        );
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn prepared_int_cases_match_generic_evaluation() {
        let items = [Projection {
            name: "score".into(),
            expression: ProjectionExpression::Case {
                operand: Some(Box::new(ProjectionExpression::Column("key".into()))),
                branches: (0..32i64)
                    .map(|index| {
                        (
                            ProjectionExpression::Literal(Value::Int(index)),
                            ProjectionExpression::Literal(Value::Int(index * 10)),
                        )
                    })
                    .chain([
                        (
                            ProjectionExpression::Literal(Value::Int(0)),
                            ProjectionExpression::Literal(Value::Int(-99)),
                        ),
                        (
                            ProjectionExpression::Literal(Value::Null),
                            ProjectionExpression::Lower(Box::new(ProjectionExpression::Literal(
                                Value::Int(1),
                            ))),
                        ),
                    ])
                    .collect(),
                otherwise: Some(Box::new(ProjectionExpression::Literal(Value::Int(-1)))),
            },
        }];
        let budget = NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::PipelineBatch, "int CASE test", budget);
        let observer = QueryExecutionObserver::default();
        let prepared =
            PreparedProjectionExpressions::new(&items, &account, None, &observer).unwrap();
        let catalog = Catalog::default();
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
        let report = observer.into_reports().pipeline_memory;
        assert_eq!(report.simple_case_dispatch_tables, 1);
        // 4 Int keys + 1 Null key dispatched; String and Float fall back.
        assert_eq!(report.simple_case_dispatch_lookups, 5);
        drop(prepared);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn prepared_coalesce_shares_list_work_and_stays_lazy_with_or_without_dispatch() {
        use hawdb_core::ListFunction;
        use hawdb_plan_cypher::ScalarBinaryOp;

        let size_s = || ProjectionExpression::ListFunction {
            function: ListFunction::Size,
            arguments: vec![ProjectionExpression::Column("s".into())],
        };
        // coalesce(CASE WHEN size(s) > 0 THEN null ELSE 0 END, size(s))
        // Each size(s) charges 5,000,001 units -> 10,000,002 > MAX_LIST_EXPRESSION_WORK.
        let work_limit_coalesce = ProjectionExpression::Coalesce(vec![
            ProjectionExpression::Case {
                operand: None,
                branches: vec![(
                    ProjectionExpression::Binary {
                        left: Box::new(size_s()),
                        op: ScalarBinaryOp::Gt,
                        right: Box::new(ProjectionExpression::Literal(Value::Int(0))),
                    },
                    ProjectionExpression::Literal(Value::Null),
                )],
                otherwise: Some(Box::new(ProjectionExpression::Literal(Value::Int(0)))),
            },
            size_s(),
        ]);
        // Lazy COALESCE stops after the first non-null dispatched child.
        let lazy_coalesce = ProjectionExpression::Coalesce(vec![
            projection(8).expression,
            ProjectionExpression::Lower(Box::new(ProjectionExpression::Literal(Value::Int(1)))),
        ]);
        let items = [
            projection(8),
            Projection {
                name: "work_limit".into(),
                expression: work_limit_coalesce,
            },
            Projection {
                name: "lazy".into(),
                expression: lazy_coalesce,
            },
        ];

        let catalog = Catalog::default();
        let binding = Binding::values(std::collections::BTreeMap::from([
            ("key".into(), Value::String("key-0".into())),
            ("s".into(), Value::String("a".repeat(5_000_001))),
        ]));

        let generic_budget = NonZeroUsize::new(1024 * 1024).unwrap();
        let generic_ledger = QueryMemoryLedger::new(generic_budget);
        let generic_account = generic_ledger.account(
            QueryMemoryClass::PipelineBatch,
            "generic coalesce",
            generic_budget,
        );
        let expected_err = evaluate_projection_borrowed(
            &items[1].expression,
            &catalog,
            &binding,
            Some(&generic_account),
        )
        .err()
        .expect("generic COALESCE must exceed MAX_LIST_EXPRESSION_WORK")
        .to_string();
        assert!(
            expected_err.contains("exceed the work limit"),
            "{expected_err}"
        );

        for (budget_bytes, expect_tables) in [(1024 * 1024, 2usize), (128, 0usize)] {
            let budget = NonZeroUsize::new(budget_bytes).unwrap();
            let ledger = QueryMemoryLedger::new(budget);
            let account = ledger.account(QueryMemoryClass::PipelineBatch, "coalesce test", budget);
            let observer = QueryExecutionObserver::default();
            let prepared =
                PreparedProjectionExpressions::new(&items, &account, None, &observer).unwrap();

            let actual_err = prepared
                .evaluate(
                    &items[1].expression,
                    &catalog,
                    &binding,
                    Some(&account),
                    &observer,
                )
                .err()
                .expect("dispatched COALESCE must enforce the same work limit")
                .to_string();
            assert_eq!(actual_err, expected_err);

            // Non-null first child must not evaluate the failing second child.
            let lazy_value = prepared
                .evaluate(
                    &items[2].expression,
                    &catalog,
                    &binding,
                    Some(&account),
                    &observer,
                )
                .unwrap();
            assert_eq!(lazy_value.as_ref(), &Value::Int(0));

            let report = observer.into_reports().pipeline_memory;
            assert_eq!(report.simple_case_dispatch_tables, expect_tables);
            drop(prepared);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }

    #[test]
    #[ignore = "manual release simple CASE hash vs sorted-vec benchmark"]
    fn simple_case_hash_vs_binary_search_benchmark() {
        use std::hint::black_box;
        use std::time::Instant;

        let catalog = Catalog::default();
        let budget = NonZeroUsize::new(16 * 1024 * 1024).unwrap();
        for (count, iters) in [(100usize, 200usize), (512, 100), (2048, 30)] {
            let items = [projection(count)];
            let bindings: Vec<Binding> = (0..count)
                .map(|i| Binding::scalar("key", Value::String(format!("key-{i}"))))
                .collect();
            let ProjectionExpression::Case { branches, .. } = &items[0].expression else {
                unreachable!()
            };

            // Reference: old sorted-Vec + dedup + binary_search_by algorithm
            let start = Instant::now();
            for _ in 0..iters {
                let mut results: Vec<(&str, usize, &ProjectionExpression)> =
                    Vec::with_capacity(branches.len());
                for (index, (key, result)) in branches.iter().enumerate() {
                    if let ProjectionExpression::Literal(Value::String(key)) = key {
                        results.push((key.as_str(), index, result));
                    }
                }
                results.sort_unstable_by(|a, b| a.0.cmp(b.0).then(a.1.cmp(&b.1)));
                results.dedup_by(|later, earlier| later.0 == earlier.0);
                for binding in &bindings {
                    let Value::String(k) = &binding.values["key"] else {
                        unreachable!()
                    };
                    let hit = results
                        .binary_search_by(|e| e.0.cmp(k.as_str()))
                        .ok()
                        .map(|idx| results[idx].2);
                    black_box(hit);
                }
            }
            let sorted_vec_us = start.elapsed().as_secs_f64() * 1_000_000.0 / iters as f64;

            // New: PreparedProjectionExpressions (SeededFxBuildHasher HashMap)
            let ledger = QueryMemoryLedger::new(budget);
            let account = ledger.account(QueryMemoryClass::PipelineBatch, "bench case", budget);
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
            let hash_us = start.elapsed().as_secs_f64() * 1_000_000.0 / iters as f64;
            println!(
                "simple_case_{count}: sorted_vec={sorted_vec_us:.1} us/query, hash_prepared={hash_us:.1} us/query, speedup={:.2}x",
                sorted_vec_us / hash_us
            );
        }
    }
}
