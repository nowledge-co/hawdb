// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{QueryMemoryClass, QueryMemoryLedger};
use std::cell::Cell;
use std::num::NonZeroUsize;

fn size(bytes: usize) -> NonZeroUsize {
    NonZeroUsize::new(bytes).unwrap()
}

fn items(values: &[Value]) -> Vec<Projection> {
    values
        .iter()
        .enumerate()
        .map(|(index, value)| Projection {
            name: format!("column_{index}"),
            expression: ProjectionExpression::Literal(value.clone()),
        })
        .collect()
}

fn evaluate(expression: &ProjectionExpression) -> Result<ProjectedValue<'_>> {
    let ProjectionExpression::Literal(value) = expression else {
        panic!("literal fixture expected")
    };
    Ok(ProjectedValue::borrowed(value))
}

fn run(items: &[Projection], small: bool, payload: usize) -> Result<Vec<Binding>> {
    let ledger = QueryMemoryLedger::new(size(1024 * 1024));
    let working = ledger.account(QueryMemoryClass::ExternalRead, "projection", size(65536));
    let mut batch = AccountedBindingBatch::with_ledger("projection", 16, size(payload), &ledger);
    let mut rows = Vec::new();
    let mut emit = |bindings: BindingBatch| {
        rows.extend(bindings);
        Ok(BatchControl::Continue)
    };
    let result = if small {
        SmallBorrowedProjection::new(items)
            .unwrap()
            .push(&mut batch, &working, evaluate, None, &mut emit)
    } else {
        push_borrowed_projection(
            &mut batch,
            || prepare_borrowed_projection(items, &working, None, evaluate),
            None,
            &mut emit,
        )
    };
    assert_eq!(ledger.snapshot().used_bytes == 0, result.is_err());
    result?;
    batch.emit(&mut emit)?;
    assert_eq!(ledger.snapshot().used_bytes, 0);
    Ok(rows)
}

#[test]
fn small_projection_matches_general_values_and_refunds() {
    let values = [
        Value::Null,
        Value::Int(-7),
        Value::Float(2.5),
        Value::Bool(true),
        Value::String("Unicode: \u{03bb}".into()),
        Value::List(vec![Value::Int(1), Value::Null]),
        Value::Map(BTreeMap::from([(
            "nested".into(),
            Value::String("value".into()),
        )])),
        Value::String("x".repeat(1024)),
    ];
    for count in 1..=SMALL_PROJECTION_CAPACITY {
        let items = items(&values[..count]);
        assert_eq!(
            SmallBorrowedProjection::new(&items)
                .unwrap()
                .preparation_bytes,
            projection_preparation_bytes(&items, None)
        );
        assert_eq!(
            run(&items, true, 65536).unwrap(),
            run(&items, false, 65536).unwrap()
        );
    }
}

#[test]
fn duplicate_and_wide_projections_keep_general_naming() {
    assert!(SmallBorrowedProjection::new(&[]).is_none());
    let computed = [Projection {
        name: "node".into(),
        expression: ProjectionExpression::Variable {
            variable: "n".into(),
        },
    }];
    assert!(SmallBorrowedProjection::new(&computed).is_none());
    let mut duplicate = items(&[Value::Int(1), Value::Int(2), Value::Int(3)]);
    duplicate[0].name = "value".into();
    duplicate[1].name = "value".into();
    duplicate[2].name = "value#2".into();
    assert!(SmallBorrowedProjection::new(&duplicate).is_none());
    let rows = run(&duplicate, false, 65536).unwrap();
    assert_eq!(
        rows[0].values,
        BTreeMap::from([
            ("value".into(), Value::Int(1)),
            ("value#2".into(), Value::Int(2)),
            ("value#2#2".into(), Value::Int(3))
        ])
    );
    assert!(SmallBorrowedProjection::new(&items(&vec![Value::Null; 9])).is_none());
}

#[test]
fn small_projection_preserves_wide_row_refusal() {
    let items = items(&[Value::String("x".repeat(16384)), Value::Null, Value::Int(3)]);
    let small = run(&items, true, 1024).unwrap_err();
    let general = run(&items, false, 1024).unwrap_err();
    assert_eq!(small.to_string(), general.to_string());
    assert!(small.to_string().contains("exceeding batch_payload_bytes"));
}

#[test]
fn byte_boundary_stop_releases_preparation_without_repeating_it() {
    let items = items(&[Value::String("x".repeat(64))]);
    let row = run(&items, false, 65536).unwrap().pop().unwrap();
    let payload = crate::binding::binding_memory_bytes(&row) * 2 - 1;
    let ledger = QueryMemoryLedger::new(size(65536));
    let working = ledger.account(QueryMemoryClass::ExternalRead, "projection", size(16384));
    let mut batch = AccountedBindingBatch::with_ledger("projection", 16, size(payload), &ledger);
    let projection = SmallBorrowedProjection::new(&items).unwrap();
    let calls = Cell::new(0);
    let mut evaluate = |expression| {
        calls.set(calls.get() + 1);
        evaluate(expression)
    };
    let mut emit = |rows: BindingBatch| {
        assert_eq!(rows.len(), 1);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        Ok(BatchControl::Stop)
    };
    assert_eq!(
        projection
            .push(&mut batch, &working, &mut evaluate, None, &mut emit)
            .unwrap(),
        BatchControl::Continue
    );
    assert_eq!(
        projection
            .push(&mut batch, &working, &mut evaluate, None, &mut emit)
            .unwrap(),
        BatchControl::Stop
    );
    assert_eq!(calls.get(), 2);
    assert!(batch.is_empty());
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn filtered_projection_byte_boundary_stop_skips_next_row_preparation_and_filter() {
    let items = items(&[Value::String("x".repeat(64))]);
    let row = run(&items, false, 65536).unwrap().pop().unwrap();
    let payload = crate::binding::binding_memory_bytes(&row) * 2 - 1;
    for small in [true, false] {
        let ledger = QueryMemoryLedger::new(size(65536));
        let working = ledger.account(QueryMemoryClass::ExternalRead, "projection", size(16384));
        let mut batch =
            AccountedBindingBatch::with_ledger("projection", 16, size(payload), &ledger);
        let small_projection = SmallBorrowedProjection::new(&items).unwrap();
        let eval_calls = Cell::new(0);
        let filter_calls = Cell::new(0);
        let mut emit = |rows: BindingBatch| {
            assert_eq!(rows.len(), 1);
            assert_eq!(ledger.snapshot().used_bytes, 0);
            Ok(BatchControl::Stop)
        };
        let mut filter = |_binding: &Binding| {
            filter_calls.set(filter_calls.get() + 1);
            Ok(true)
        };
        let first = if small {
            small_projection
                .push_filtered(
                    &mut batch,
                    &working,
                    |expression| {
                        eval_calls.set(eval_calls.get() + 1);
                        evaluate(expression)
                    },
                    &mut filter,
                    None,
                    &mut emit,
                )
                .unwrap()
        } else {
            push_borrowed_projection_filtered(
                &mut batch,
                || {
                    prepare_borrowed_projection(&items, &working, None, |expression| {
                        eval_calls.set(eval_calls.get() + 1);
                        evaluate(expression)
                    })
                },
                &mut filter,
                None,
                &mut emit,
            )
            .unwrap()
        };
        assert_eq!(first, FilteredBatchControl::Accepted);
        assert_eq!(filter_calls.get(), 1);

        let second = if small {
            small_projection
                .push_filtered(
                    &mut batch,
                    &working,
                    |expression| {
                        eval_calls.set(eval_calls.get() + 1);
                        evaluate(expression)
                    },
                    &mut filter,
                    None,
                    &mut emit,
                )
                .unwrap()
        } else {
            push_borrowed_projection_filtered(
                &mut batch,
                || {
                    prepare_borrowed_projection(&items, &working, None, |expression| {
                        eval_calls.set(eval_calls.get() + 1);
                        evaluate(expression)
                    })
                },
                &mut filter,
                None,
                &mut emit,
            )
            .unwrap()
        };
        assert_eq!(second, FilteredBatchControl::Stop);
        assert_eq!(eval_calls.get(), 2, "must not re-prepare row after Stop");
        assert_eq!(filter_calls.get(), 1, "must not filter row after Stop");
        assert!(batch.is_empty());
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}

#[test]
fn filtered_projection_rejection_releases_reserved_output_bytes() {
    let items = items(&[Value::String("x".repeat(512))]);
    let row = run(&items, false, 65536).unwrap().pop().unwrap();
    let row_bytes = crate::binding::binding_memory_bytes(&row);
    for small in [true, false] {
        let ledger = QueryMemoryLedger::new(size(65536));
        let working = ledger.account(QueryMemoryClass::ExternalRead, "projection", size(16384));
        let mut batch =
            AccountedBindingBatch::with_ledger("projection", 16, size(row_bytes * 2), &ledger);
        let small_projection = SmallBorrowedProjection::new(&items).unwrap();
        let mut emit = |_rows: BindingBatch| Ok(BatchControl::Continue);
        let mut reject = |_binding: &Binding| {
            assert!(
                ledger.snapshot().used_bytes >= row_bytes,
                "row must be admitted in ledger while filter evaluates"
            );
            Ok(false)
        };
        for _ in 0..8 {
            let outcome = if small {
                small_projection
                    .push_filtered(&mut batch, &working, evaluate, &mut reject, None, &mut emit)
                    .unwrap()
            } else {
                push_borrowed_projection_filtered(
                    &mut batch,
                    || prepare_borrowed_projection(&items, &working, None, evaluate),
                    &mut reject,
                    None,
                    &mut emit,
                )
                .unwrap()
            };
            assert_eq!(outcome, FilteredBatchControl::Rejected);
            assert!(batch.is_empty());
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }
}

#[test]
fn own_projection_values_preserves_all_entries_and_releases_lease() {
    let ledger = QueryMemoryLedger::new(size(65536));
    let working = ledger.account(QueryMemoryClass::ExternalRead, "projection", size(16384));
    let cases = [
        vec![],
        vec![("a", Value::Int(7))],
        vec![
            ("z", Value::String("last".into())),
            ("a", Value::Null),
            ("m", Value::List(vec![Value::Int(1), Value::Bool(true)])),
        ],
    ];
    for pairs in cases {
        let layout = working.reserve(256).expect("reserve layout");
        let borrowed: BTreeMap<String, ProjectedValue<'_>> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), ProjectedValue::borrowed(v)))
            .collect();
        let owned = own_projection_values(PreparedProjectionValues::Map(borrowed), layout);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        let expected: BTreeMap<String, Value> =
            pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
        assert_eq!(owned, expected);
    }
}

#[test]
fn prepare_borrowed_projection_sorts_small_and_flat_and_falls_back_for_dups_or_annotations() {
    let ledger = QueryMemoryLedger::new(size(1024 * 1024));
    let working = ledger.account(QueryMemoryClass::ExternalRead, "projection", size(65536));

    // Unsorted unique <= 2 columns takes inline Small and emits lexicographical order.
    let small_items = vec![
        Projection {
            name: "z".into(),
            expression: ProjectionExpression::Literal(Value::Int(1)),
        },
        Projection {
            name: "a".into(),
            expression: ProjectionExpression::Literal(Value::Int(2)),
        },
    ];
    let (prepared, layout) =
        prepare_borrowed_projection(&small_items, &working, None, evaluate).unwrap();
    assert!(matches!(prepared, PreparedProjectionValues::Small { .. }));
    assert_eq!(prepared.iter().len(), 2);
    let names: Vec<&str> = prepared.iter().map(|(name, _)| name).collect();
    assert_eq!(names, vec!["a", "z"]);
    let owned = own_projection_values(prepared, layout);
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(
        owned,
        BTreeMap::from([("a".into(), Value::Int(2)), ("z".into(), Value::Int(1)),])
    );

    // Unsorted unique > 2 columns takes Flat and emits lexicographical order.
    let flat_items: Vec<Projection> = (0..10)
        .rev()
        .map(|i| Projection {
            name: format!("col_{i:02}"),
            expression: ProjectionExpression::Literal(Value::Int(i)),
        })
        .collect();
    let (prepared, layout) =
        prepare_borrowed_projection(&flat_items, &working, None, evaluate).unwrap();
    assert!(matches!(prepared, PreparedProjectionValues::Flat(_)));
    assert_eq!(prepared.iter().len(), 10);
    let names: Vec<&str> = prepared.iter().map(|(name, _)| name).collect();
    let expected_names: Vec<String> = (0..10).map(|i| format!("col_{i:02}")).collect();
    assert_eq!(
        names,
        expected_names
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
    );
    let mut flat_into = prepared.into_pairs();
    assert_eq!(flat_into.len(), 10);
    assert_eq!(
        flat_into.next().map(|(k, _)| k.into_owned()),
        Some("col_00".into())
    );
    assert_eq!(flat_into.len(), 9);
    drop(flat_into);
    drop(layout);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    let (prepared, layout) =
        prepare_borrowed_projection(&flat_items, &working, None, evaluate).unwrap();
    let owned = own_projection_values(prepared, layout);
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(owned.len(), 10);

    // Duplicate aliases fall back to Map and preserve `#2#2` suffixing.
    let mut dup_items = items(&[Value::Int(1), Value::Int(2), Value::Int(3)]);
    dup_items[0].name = "value".into();
    dup_items[1].name = "value".into();
    dup_items[2].name = "value#2".into();
    let (prepared, layout) =
        prepare_borrowed_projection(&dup_items, &working, None, evaluate).unwrap();
    assert!(matches!(prepared, PreparedProjectionValues::Map(_)));
    let owned = own_projection_values(prepared, layout);
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(
        owned,
        BTreeMap::from([
            ("value".into(), Value::Int(1)),
            ("value#2".into(), Value::Int(2)),
            ("value#2#2".into(), Value::Int(3)),
        ])
    );

    // Seed annotations fall back to Map and preserve annotation overwrite order.
    let mut ann_map = BTreeMap::new();
    crate::scoring::annotate_seed(&mut ann_map, 42.0);
    let annotations = Binding::values(ann_map);
    let score_key = "\0hawdb.scoring.seed_score";
    let score_items = vec![Projection {
        name: score_key.to_string(),
        expression: ProjectionExpression::Literal(Value::Float(1.0)),
    }];
    let (prepared, layout) =
        prepare_borrowed_projection(&score_items, &working, Some(&annotations), evaluate).unwrap();
    assert!(matches!(prepared, PreparedProjectionValues::Map(_)));
    let owned = own_projection_values(prepared, layout);
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(owned.get(score_key), Some(&Value::Float(42.0)));
    assert_eq!(owned.get("\0hawdb.scoring.hops"), Some(&Value::Int(0)));
}

#[test]
fn prepare_borrowed_projection_evaluates_unsorted_items_in_declaration_order() {
    let ledger = QueryMemoryLedger::new(size(1024 * 1024));
    let working = ledger.account(QueryMemoryClass::ExternalRead, "projection", size(65536));
    let items = vec![
        Projection {
            name: "z".into(),
            expression: ProjectionExpression::Literal(Value::Int(1)),
        },
        Projection {
            name: "a".into(),
            expression: ProjectionExpression::Literal(Value::Int(2)),
        },
    ];
    let seen = Cell::new(0);
    let err = prepare_borrowed_projection(&items, &working, None, |expression| {
        let count = seen.get() + 1;
        seen.set(count);
        if count == 1 {
            return Err(hawdb_core::HawDBError::Execution(
                "first item failed".into(),
            ));
        }
        evaluate(expression)
    })
    .err()
    .expect("first item error must propagate");
    assert!(err.to_string().contains("first item failed"));
    assert_eq!(seen.get(), 1);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn small_unique_projection_accepts_computed_up_to_8_and_rejects_dups_and_9() {
    let computed: Vec<Projection> = (0..SMALL_PROJECTION_CAPACITY)
        .rev()
        .map(|i| Projection {
            name: format!("c_{i:02}"),
            expression: ProjectionExpression::Variable {
                variable: "u".into(),
            },
        })
        .collect();
    assert!(SmallBorrowedProjection::new(&computed).is_none());
    for count in 1..=SMALL_PROJECTION_CAPACITY {
        let slice = &computed[..count];
        let small = SmallBorrowedProjection::new_unique(slice)
            .expect("unique computed projections up to 8 must qualify");
        assert_eq!(
            small.preparation_bytes,
            projection_preparation_bytes(slice, None)
        );
    }

    // Duplicate alias and 9+ columns still fall back.
    let mut dup = computed[..3].to_vec();
    dup[2].name = dup[0].name.clone();
    assert!(SmallBorrowedProjection::new_unique(&dup).is_none());
    let mut nine = computed.clone();
    nine.push(Projection {
        name: "c_09".into(),
        expression: ProjectionExpression::Literal(Value::Int(9)),
    });
    assert!(SmallBorrowedProjection::new_unique(&nine).is_none());
    assert!(SmallBorrowedProjection::new_unique(&[]).is_none());

    // Execute end-to-end through `SmallBorrowedProjection::new_unique` with
    // unsorted names and verify declaration-order evaluation + error short-circuit.
    let ledger = QueryMemoryLedger::new(size(1024 * 1024));
    let working = ledger.account(QueryMemoryClass::ExternalRead, "projection", size(65536));
    let mut batch = AccountedBindingBatch::with_ledger("projection", 16, size(65536), &ledger);
    let mut rows = Vec::new();
    let mut emit = |bindings: BindingBatch| {
        rows.extend(bindings);
        Ok(BatchControl::Continue)
    };
    let lit_items: Vec<Projection> = ["z", "m", "a", "q", "b", "x", "k", "d"]
        .into_iter()
        .enumerate()
        .map(|(i, name)| Projection {
            name: name.to_string(),
            expression: ProjectionExpression::Literal(Value::Int(i as i64)),
        })
        .collect();
    let proj = SmallBorrowedProjection::new_unique(&lit_items).unwrap();
    proj.push(&mut batch, &working, evaluate, None, &mut emit)
        .unwrap();
    batch.emit(&mut emit).unwrap();
    drop(emit);
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values.len(), 8);
    assert_eq!(rows[0].values.get("a"), Some(&Value::Int(2)));
    assert_eq!(rows[0].values.get("z"), Some(&Value::Int(0)));

    let calls = Cell::new(0);
    let mut err_emit = |_bindings: BindingBatch| Ok(BatchControl::Continue);
    let err = proj
        .push(
            &mut batch,
            &working,
            |expr| {
                let n = calls.get() + 1;
                calls.set(n);
                if n == 4 {
                    return Err(hawdb_core::HawDBError::Execution(
                        "fourth item failed".into(),
                    ));
                }
                evaluate(expr)
            },
            None,
            &mut err_emit,
        )
        .unwrap_err();
    assert!(err.to_string().contains("fourth item failed"));
    assert_eq!(calls.get(), 4);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}
