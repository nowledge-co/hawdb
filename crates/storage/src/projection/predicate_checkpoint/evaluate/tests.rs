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
use crate::background::CheckpointWorkProbe;
use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};
use std::sync::atomic::Ordering as AtomicOrdering;
use std::sync::Arc;

fn scheduler() -> LocalQosScheduler {
    LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..LocalQosPolicy::default()
    })
}

#[test]
fn checkpoint_units_predicate_evaluation_matches_ordinary_value_and_missing_property_semantics() {
    let wide = format!("{}\0界🦀", "a".repeat(64 * 1024 + 1));
    let values = vec![
        Value::Null,
        Value::Bool(false),
        Value::Bool(true),
        Value::Int(0),
        Value::Int(i64::MAX),
        Value::Float(0.0),
        Value::Float(-0.0),
        Value::Float(f64::INFINITY),
        Value::Float(f64::from_bits(0x7ff8_0000_0000_0001)),
        Value::Float(f64::from_bits(0x7ff8_0000_0000_0002)),
        Value::String(String::new()),
        Value::String(wide.clone()),
        Value::String(format!("{wide}z")),
        Value::Binary(vec![0xff; 64 * 1024 + 1]),
        Value::Uuid(hawdb_core::Uuid::from_u128(17)),
        Value::Vector(hawdb_core::Vector::new(&[1.0, -0.0]).unwrap()),
        Value::Vector(hawdb_core::Vector::new(&[1.0, 0.0]).unwrap()),
        Value::List(vec![Value::Int(0), Value::String(wide.clone())]),
        Value::Map(BTreeMap::from([(
            wide.clone(),
            Value::List(vec![Value::Binary(vec![0x9f; 64 * 1024 + 1])]),
        )])),
    ];
    let local = scheduler();
    for actual in &values {
        let properties = BTreeMap::from([
            ("a-before".into(), Value::Int(1)),
            (wide.clone(), actual.clone()),
            ("z-after".into(), Value::Bool(true)),
        ]);
        for expected in &values {
            for name in [&wide, &format!("{wide}missing")] {
                for predicate in [
                    ProjectedRelationshipPredicate::Eq {
                        property: name.clone(),
                        value: expected.clone(),
                    },
                    ProjectedRelationshipPredicate::Gte {
                        property: name.clone(),
                        value: expected.clone(),
                    },
                ] {
                    let probe = Arc::new(CheckpointWorkProbe::default());
                    assert_eq!(
                        matches(&predicate, &properties, &probe.context(local.clone())).unwrap(),
                        predicate.matches(&properties),
                        "actual type={:?}, expected type={:?}",
                        actual.logical_type(),
                        expected.logical_type()
                    );
                    assert_eq!(probe.peak_units.load(AtomicOrdering::SeqCst), 1);
                    probe.assert_released(&local);
                }
            }
        }
    }
}

#[test]
fn eq_and_ne_are_exact_complements_and_exclude_null() {
    let local = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let ctx = probe.context(local.clone());

    let cases = [
        (Value::Int(5), Value::Float(5.0), true),
        (Value::Decimal("5.00".parse().unwrap()), Value::Int(5), true),
        (Value::Float(-0.0), Value::Float(0.0), true),
        (
            Value::Int(9_007_199_254_740_993),
            Value::Float(9_007_199_254_740_992.0),
            false,
        ),
    ];
    for (actual, expected, should_equal) in cases {
        let props = BTreeMap::from([("v".into(), actual.clone())]);
        let eq = ProjectedRelationshipPredicate::Eq {
            property: "v".into(),
            value: expected.clone(),
        };
        let ne = ProjectedRelationshipPredicate::Ne {
            property: "v".into(),
            value: expected.clone(),
        };
        assert_eq!(
            eq.matches(&props),
            should_equal,
            "{actual:?} == {expected:?}"
        );
        assert_eq!(matches(&eq, &props, &ctx).unwrap(), should_equal);
        assert_eq!(
            ne.matches(&props),
            !should_equal,
            "{actual:?} != {expected:?}"
        );
        assert_eq!(matches(&ne, &props, &ctx).unwrap(), !should_equal);
    }

    // NULL = NULL and NULL <> NULL are both UNKNOWN (false in filter).
    for (props, literal) in [
        (BTreeMap::from([("v".into(), Value::Null)]), Value::Null),
        (BTreeMap::new(), Value::Null),
        (BTreeMap::from([("v".into(), Value::Null)]), Value::Int(1)),
    ] {
        let eq = ProjectedRelationshipPredicate::Eq {
            property: "v".into(),
            value: literal.clone(),
        };
        let ne = ProjectedRelationshipPredicate::Ne {
            property: "v".into(),
            value: literal,
        };
        assert!(!eq.matches(&props));
        assert!(!matches(&eq, &props, &ctx).unwrap());
        assert!(!ne.matches(&props));
        assert!(!matches(&ne, &props, &ctx).unwrap());
    }
    probe.assert_released(&local);
}

#[test]
fn checkpoint_units_predicate_evaluation_splits_wide_comparisons_before_completion() {
    let local = scheduler();
    for value in [
        Value::Binary(vec![0x9f; 32 * 64 * 1024 + 1]),
        Value::Vector(hawdb_core::Vector::new(&vec![1.0; 32 * 16 * 1024 + 1]).unwrap()),
        Value::String(format!("{}界", "a".repeat(32 * 64 * 1024 + 1))),
    ] {
        let bytes = match &value {
            Value::Binary(bytes) => bytes.len(),
            Value::Vector(value) => value.encoded().len(),
            Value::String(text) => text.len(),
            _ => unreachable!(),
        };
        let properties = BTreeMap::from([("payload".into(), value.clone())]);
        let predicate = ProjectedRelationshipPredicate::Eq {
            property: "payload".into(),
            value,
        };
        let probe = Arc::new(CheckpointWorkProbe::default());
        assert!(matches(&predicate, &properties, &probe.context(local.clone())).unwrap());
        let minimum = bytes.div_ceil(64 * 1024);
        assert!(
            probe.completed.load(AtomicOrdering::SeqCst) >= minimum,
            "wide comparison must yield before processing another 64 KiB"
        );
        probe.assert_released(&local);
        let cancelled = Arc::new(CheckpointWorkProbe::default());
        cancelled
            .cancel_after
            .store(minimum / 2, AtomicOrdering::SeqCst);
        assert_eq!(
            matches(&predicate, &properties, &cancelled.context(local.clone()))
                .unwrap_err()
                .to_string(),
            "execution error: runtime task stopped: cancelled"
        );
        cancelled.assert_released(&local);
        let retry = Arc::new(CheckpointWorkProbe::default());
        assert!(matches(&predicate, &properties, &retry.context(local.clone())).unwrap());
        retry.assert_released(&local);
    }
}

#[test]
fn checkpoint_units_predicate_evaluation_cancels_each_actual_unit_and_retries_complete_input() {
    let name = format!("{}界", "a".repeat(2 * 64 * 1024 + 1));
    let value = Value::Map(BTreeMap::from([(
        name.clone(),
        Value::List(vec![
            Value::String("\0界🦀".repeat(17000)),
            Value::Binary(vec![0x9f; 3 * 64 * 1024 + 1]),
            Value::Float(-0.0),
            Value::Vector(hawdb_core::Vector::new(&vec![1.0; 3 * 16 * 1024 + 1]).unwrap()),
        ]),
    )]));
    let properties = BTreeMap::from([(name.clone(), value.clone())]);
    let predicates = [
        ProjectedRelationshipPredicate::And(Vec::new()),
        ProjectedRelationshipPredicate::And(vec![
            ProjectedRelationshipPredicate::Eq {
                property: name.clone(),
                value,
            },
            ProjectedRelationshipPredicate::And(vec![ProjectedRelationshipPredicate::Gte {
                property: name.clone(),
                value: Value::Int(1),
            }]),
        ]),
        ProjectedRelationshipPredicate::Gte {
            property: format!("{name}missing"),
            value: Value::String(name),
        },
    ];
    let local = scheduler();
    for predicate in predicates {
        let expected = predicate.matches(&properties);
        let probe = Arc::new(CheckpointWorkProbe::default());
        assert_eq!(
            matches(&predicate, &properties, &probe.context(local.clone())).unwrap(),
            expected
        );
        let total = probe.completed.load(AtomicOrdering::SeqCst);
        probe.assert_released(&local);
        for cut in 1..=total {
            let cancelled = Arc::new(CheckpointWorkProbe::default());
            cancelled.cancel_after.store(cut, AtomicOrdering::SeqCst);
            assert_eq!(
                matches(&predicate, &properties, &cancelled.context(local.clone()))
                    .unwrap_err()
                    .to_string(),
                "execution error: runtime task stopped: cancelled"
            );
            assert_eq!(cancelled.completed.load(AtomicOrdering::SeqCst), cut);
            cancelled.assert_released(&local);
        }
        let retry = Arc::new(CheckpointWorkProbe::default());
        assert_eq!(
            matches(&predicate, &properties, &retry.context(local.clone())).unwrap(),
            expected
        );
        retry.assert_released(&local);
    }
}

#[test]
fn checkpoint_evaluator_matches_in_memory_for_temporal_and_extended_operators() {
    let dt_utc =
        Value::DateTime(hawdb_core::temporal::parse_datetime("2026-06-01T12:00:00Z").unwrap());
    let dt_plus2 =
        Value::DateTime(hawdb_core::temporal::parse_datetime("2026-06-01T14:00:00+02:00").unwrap());
    let d_may = Value::Date(hawdb_core::temporal::parse_date("2026-05-01").unwrap());
    let d_jun = Value::Date(hawdb_core::temporal::parse_date("2026-06-01").unwrap());
    let dec = Value::Decimal(hawdb_core::Decimal::new(1250, 2).unwrap());
    let dec_other = Value::Decimal(hawdb_core::Decimal::new(1251, 2).unwrap());
    let dur = Value::Duration(Box::new(
        hawdb_core::temporal::parse_duration("P2D").unwrap(),
    ));

    let props_active = BTreeMap::from([
        ("start".to_string(), d_may.clone()),
        ("at".to_string(), dt_utc.clone()),
        ("cost".to_string(), dec.clone()),
        ("span".to_string(), dur.clone()),
        ("weight".to_string(), Value::Int(1)),
    ]);
    let props_closed = BTreeMap::from([
        ("start".to_string(), d_may.clone()),
        ("end".to_string(), d_jun.clone()),
        ("at".to_string(), dt_plus2.clone()),
        ("cost".to_string(), dec_other),
        ("weight".to_string(), Value::Int(2)),
    ]);
    let props_null_end = BTreeMap::from([
        ("start".to_string(), d_may.clone()),
        ("end".to_string(), Value::Null),
    ]);

    let predicates = [
        ProjectedRelationshipPredicate::Eq {
            property: "at".into(),
            value: dt_plus2.clone(),
        },
        ProjectedRelationshipPredicate::Eq {
            property: "cost".into(),
            value: dec,
        },
        ProjectedRelationshipPredicate::Eq {
            property: "span".into(),
            value: dur,
        },
        ProjectedRelationshipPredicate::Ne {
            property: "start".into(),
            value: d_jun.clone(),
        },
        ProjectedRelationshipPredicate::Ne {
            property: "weight".into(),
            value: Value::Float(1.0),
        },
        ProjectedRelationshipPredicate::Lt {
            property: "start".into(),
            value: d_jun.clone(),
        },
        ProjectedRelationshipPredicate::Lte {
            property: "start".into(),
            value: d_may.clone(),
        },
        ProjectedRelationshipPredicate::Gt {
            property: "end".into(),
            value: d_may.clone(),
        },
        ProjectedRelationshipPredicate::IsNull {
            property: "end".into(),
        },
        ProjectedRelationshipPredicate::IsNotNull {
            property: "end".into(),
        },
        ProjectedRelationshipPredicate::And(vec![
            ProjectedRelationshipPredicate::Lte {
                property: "start".into(),
                value: d_jun.clone(),
            },
            ProjectedRelationshipPredicate::Or(vec![
                ProjectedRelationshipPredicate::IsNull {
                    property: "end".into(),
                },
                ProjectedRelationshipPredicate::Gt {
                    property: "end".into(),
                    value: d_jun,
                },
            ]),
        ]),
    ];

    let local = scheduler();
    for predicate in &predicates {
        for props in [&props_active, &props_closed, &props_null_end] {
            let expected = predicate.matches(props);
            let probe = Arc::new(CheckpointWorkProbe::default());
            let actual = matches(predicate, props, &probe.context(local.clone())).unwrap();
            assert_eq!(actual, expected, "predicate={predicate:?}, props={props:?}");
            probe.assert_released(&local);
        }
    }

    let ne_weight = ProjectedRelationshipPredicate::Ne {
        property: "weight".into(),
        value: Value::Float(1.0),
    };
    assert!(!ne_weight.matches(&props_active));
    assert!(ne_weight.matches(&props_closed));
    assert!(!ne_weight.matches(&props_null_end));
}
