// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::read_view::{ControlledGraphReadAllocator, GraphReadAllocation};
use hawdb_core::access::{CompositeRangeSeek, NodeProjectionAccess};
use hawdb_core::Decimal;

fn unique_test_dir(name: &str) -> std::path::PathBuf {
    static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb-{name}-{}-{nanos}-{seq}", std::process::id()))
}

struct TempDirGuard(std::path::PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn setup_ooc_store_with_delta() -> (TempDirGuard, GraphStore, Catalog, LabelId) {
    let dir = unique_test_dir("ooc-resident-index-probe");
    let guard = TempDirGuard(dir.clone());
    let config = WalReplayConfig {
        residency_mode: StorageResidencyMode::OutOfCore,
        ..WalReplayConfig::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &dir,
        &mut catalog,
        DurabilityPolicy::default(),
        config,
    )
    .unwrap();

    store
        .create_property_index(&mut catalog, "Item", "tenant")
        .unwrap();
    store
        .create_composite_property_index(
            &mut catalog,
            "Item",
            &["tenant".to_string(), "score".to_string()],
        )
        .unwrap();
    store
        .create_composite_property_index(
            &mut catalog,
            "Item",
            &["tenant".to_string(), "tag".to_string()],
        )
        .unwrap();

    // Base canonical nodes before checkpoint.
    for i in 0..40_i64 {
        let tenant = format!("t{}", i % 5);
        let tag = format!("k{:02}", i % 10);
        store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([
                    ("id".to_string(), Value::Int(i)),
                    ("tenant".to_string(), Value::String(tenant)),
                    ("score".to_string(), Value::Int((i % 15) * 10)),
                    ("tag".to_string(), Value::String(tag)),
                    ("payload".to_string(), Value::String(format!("base-{i}"))),
                ]),
            )
            .unwrap();
    }
    // Unrelated label sharing property names.
    for i in 0..10_i64 {
        store
            .create_node(
                &mut catalog,
                "Other",
                BTreeMap::from([
                    ("id".to_string(), Value::Int(1000 + i)),
                    ("tenant".to_string(), Value::String("t0".to_string())),
                    ("score".to_string(), Value::Int(20)),
                    ("tag".to_string(), Value::String("k02".to_string())),
                ]),
            )
            .unwrap();
    }

    store.checkpoint(&catalog).unwrap();
    assert!(store.canonical_base.is_some());
    assert!(store.persistent_property_projection.is_some());
    assert!(store.nodes.is_empty());

    // Mutate canonical nodes in the resident overlay:
    // 1. Move id=0 from (t0, score=0) -> (t1, score=25)
    store
        .set_node_property(
            &mut catalog,
            "Item",
            Some(&PropertyFilter::Eq {
                property: "id".to_string(),
                value: Value::Int(0),
            }),
            "tenant",
            Value::String("t1".to_string()),
        )
        .unwrap();
    store
        .set_node_property(
            &mut catalog,
            "Item",
            Some(&PropertyFilter::Eq {
                property: "id".to_string(),
                value: Value::Int(0),
            }),
            "score",
            Value::Int(25),
        )
        .unwrap();

    // 2. Delete canonical node id=5 (t0, score=50, tag=k05) -> tombstoned
    store
        .delete_nodes(
            &mut catalog,
            "Item",
            Some(&PropertyFilter::Eq {
                property: "id".to_string(),
                value: Value::Int(5),
            }),
            false,
        )
        .unwrap();

    // 3. Insert uncheckpointed delta nodes including Int, Float (including -0.0, inf, NaN),
    //    Decimal, String, Null, and missing properties.
    for i in 100..220_i64 {
        let tenant = format!("t{}", i % 6);
        let tag = format!("k{:02}", i % 12);
        store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([
                    ("id".to_string(), Value::Int(i)),
                    ("tenant".to_string(), Value::String(tenant)),
                    ("score".to_string(), Value::Int((i % 20) * 5)),
                    ("tag".to_string(), Value::String(tag)),
                    ("payload".to_string(), Value::String(format!("delta-{i}"))),
                ]),
            )
            .unwrap();
    }

    let mixed_scores: Vec<(i64, Value)> = vec![
        (300, Value::Float(25.5)),
        (301, Value::Float(-0.0)),
        (302, Value::Float(0.0)),
        (303, Value::Float(f64::INFINITY)),
        (304, Value::Float(f64::NEG_INFINITY)),
        (305, Value::Float(f64::NAN)),
        (306, Value::Float(-f64::NAN)),
        (307, Value::Decimal(Decimal::new(2550, 2).unwrap())),
        (308, Value::Decimal(Decimal::new(1000, 2).unwrap())),
        (309, Value::Decimal(Decimal::new(-500, 2).unwrap())),
        (310, Value::Null),
        (311, Value::String("not-a-number".to_string())),
    ];
    for (id, score) in mixed_scores {
        store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([
                    ("id".to_string(), Value::Int(id)),
                    ("tenant".to_string(), Value::String("t0".to_string())),
                    ("score".to_string(), score),
                    ("tag".to_string(), Value::String("k03".to_string())),
                ]),
            )
            .unwrap();
    }

    // 4. Delete a delta node (id=100) so delta tombstone handling is exercised too.
    store
        .delete_nodes(
            &mut catalog,
            "Item",
            Some(&PropertyFilter::Eq {
                property: "id".to_string(),
                value: Value::Int(100),
            }),
            false,
        )
        .unwrap();

    // 5. Insert unrelated label in delta.
    store
        .create_node(
            &mut catalog,
            "Other",
            BTreeMap::from([
                ("id".to_string(), Value::Int(9999)),
                ("tenant".to_string(), Value::String("t0".to_string())),
                ("score".to_string(), Value::Int(20)),
                ("tag".to_string(), Value::String("k03".to_string())),
            ]),
        )
        .unwrap();

    let label = catalog.label_id("Item").unwrap();
    (guard, store, catalog, label)
}

fn reference_ids(
    store: &GraphStore,
    label: LabelId,
    pred: impl Fn(&NodeRecord) -> bool,
) -> Vec<NodeId> {
    let mut ids = Vec::new();
    store
        .visit_nodes_owned(Some(label), |node| {
            if pred(&node) {
                ids.push(node.id);
            }
            GraphScanControl::Continue
        })
        .unwrap();
    ids.sort();
    ids
}

#[test]
fn out_of_core_property_equality_and_projected_probe_match_reference() {
    let (_guard, store, _catalog, label) = setup_ooc_store_with_delta();
    let required = BTreeSet::from(["id".to_string(), "tenant".to_string()]);

    let value_sets = vec![
        vec![Value::String("t0".to_string())],
        vec![Value::String("t1".to_string())],
        vec![
            Value::String("t0".to_string()),
            Value::String("t2".to_string()),
            Value::String("t0".to_string()), // duplicate value in IN list
        ],
        vec![Value::String("t5".to_string())], // delta-only tenant
        vec![Value::String("missing".to_string())],
    ];

    for values in value_sets {
        let expected = reference_ids(&store, label, |node| {
            node.properties
                .get("tenant")
                .is_some_and(|v| values.contains(v))
        });

        let mut owned_ids = Vec::new();
        store
            .visit_nodes_by_property_owned(label, "tenant", &values, |node| {
                owned_ids.push(node.id);
                GraphScanControl::Continue
            })
            .unwrap();
        let mut owned_sorted = owned_ids.clone();
        owned_sorted.sort();
        assert_eq!(owned_sorted, expected, "owned mismatch for {values:?}");
        owned_sorted.dedup();
        assert_eq!(
            owned_sorted.len(),
            owned_ids.len(),
            "duplicate emission for {values:?}"
        );

        let access = NodeProjectionAccess::PropertyValues {
            property: "tenant".to_string(),
            values: values.clone(),
        };
        let mut projected_ids = Vec::new();
        store
            .visit_projected_nodes_by_access_owned(label, &access, &required, |node| {
                assert!(node.properties.contains_key("id"));
                assert!(node.properties.contains_key("tenant"));
                assert!(!node.properties.contains_key("payload"));
                projected_ids.push(node.id);
                GraphScanControl::Continue
            })
            .unwrap();
        let mut projected_sorted = projected_ids.clone();
        projected_sorted.sort();
        assert_eq!(
            projected_sorted, expected,
            "projected mismatch for {values:?}"
        );
        projected_sorted.dedup();
        assert_eq!(
            projected_sorted.len(),
            projected_ids.len(),
            "projected duplicate emission for {values:?}"
        );

        // Full-record admitted path exercises `ProjectionAdmission::canonical_selection(..., None)`.
        let mut admitted_ids = Vec::new();
        let mut admitted_bytes = 0usize;
        let mut admit = |bytes: usize| {
            admitted_bytes += bytes;
            Ok(Some(
                Box::new(UnaccountedReadAllocation(bytes)) as Box<dyn GraphReadAllocation>
            ))
        };
        let mut allocator = ControlledGraphReadAllocator::new(&mut admit, None);
        store
            .visit_nodes_by_access_with_allocation(label, &access, &mut allocator, &mut |record| {
                let (node, _alloc) = record.into_parts();
                assert!(node.properties.contains_key("tenant"));
                admitted_ids.push(node.id);
                Ok(GraphScanControl::Continue)
            })
            .unwrap();
        admitted_ids.sort();
        assert_eq!(
            admitted_ids, expected,
            "admitted full mismatch for {values:?}"
        );
        if !expected.is_empty() {
            assert!(admitted_bytes > 0);
        }

        // Verify early Stop honors GraphScanControl::Stop.
        if !expected.is_empty() {
            let mut count = 0usize;
            let ctrl = store
                .visit_nodes_by_property_owned(label, "tenant", &values, |_| {
                    count += 1;
                    GraphScanControl::Stop
                })
                .unwrap();
            assert_eq!(ctrl, GraphScanControl::Stop);
            assert_eq!(count, 1);

            let mut proj_count = 0usize;
            let ctrl = store
                .visit_projected_nodes_by_access_owned(label, &access, &required, |_| {
                    proj_count += 1;
                    GraphScanControl::Stop
                })
                .unwrap();
            assert_eq!(ctrl, GraphScanControl::Stop);
            assert_eq!(proj_count, 1);
        }
    }
}

#[test]
fn out_of_core_composite_equality_and_projected_probe_match_reference() {
    let (_guard, store, _catalog, label) = setup_ooc_store_with_delta();
    let required = BTreeSet::from(["id".to_string(), "score".to_string()]);

    let predicate_sets = vec![
        vec![
            ("tenant".to_string(), Value::String("t0".to_string())),
            ("score".to_string(), Value::Int(20)),
        ],
        vec![
            ("tenant".to_string(), Value::String("t1".to_string())),
            ("score".to_string(), Value::Int(25)), // moved from canonical id=0
        ],
        vec![
            ("tenant".to_string(), Value::String("t0".to_string())),
            ("score".to_string(), Value::Int(0)), // id=0 moved away, delta nodes remain
        ],
        vec![
            ("tenant".to_string(), Value::String("t5".to_string())),
            ("score".to_string(), Value::Int(25)), // delta-only
        ],
        vec![
            ("tenant".to_string(), Value::String("t0".to_string())),
            ("score".to_string(), Value::Int(9999)), // empty
        ],
    ];

    for predicates in predicate_sets {
        let expected = reference_ids(&store, label, |node| {
            predicates
                .iter()
                .all(|(prop, val)| node.properties.get(prop) == Some(val))
        });

        let mut owned_ids = Vec::new();
        store
            .visit_nodes_by_composite_property_owned(label, &predicates, |node| {
                owned_ids.push(node.id);
                GraphScanControl::Continue
            })
            .unwrap();
        owned_ids.sort();
        assert_eq!(
            owned_ids, expected,
            "composite owned mismatch for {predicates:?}"
        );

        let access = NodeProjectionAccess::CompositeEquality {
            predicates: predicates.clone(),
        };
        let mut projected_ids = Vec::new();
        store
            .visit_projected_nodes_by_access_owned(label, &access, &required, |node| {
                projected_ids.push(node.id);
                GraphScanControl::Continue
            })
            .unwrap();
        projected_ids.sort();
        assert_eq!(
            projected_ids, expected,
            "composite projected mismatch for {predicates:?}"
        );

        if !expected.is_empty() {
            let mut count = 0usize;
            let ctrl = store
                .visit_nodes_by_composite_property_owned(label, &predicates, |_| {
                    count += 1;
                    GraphScanControl::Stop
                })
                .unwrap();
            assert_eq!(ctrl, GraphScanControl::Stop);
            assert_eq!(count, 1);

            let mut proj_count = 0usize;
            let ctrl = store
                .visit_projected_nodes_by_access_owned(label, &access, &required, |_| {
                    proj_count += 1;
                    GraphScanControl::Stop
                })
                .unwrap();
            assert_eq!(ctrl, GraphScanControl::Stop);
            assert_eq!(proj_count, 1);
        }
    }
}

#[test]
fn out_of_core_composite_range_probe_matches_reference_across_types_and_bounds() {
    let (_guard, store, _catalog, label) = setup_ooc_store_with_delta();
    let required = BTreeSet::from(["id".to_string()]);

    let seeks = vec![
        // Int closed inclusive [0, 30] — captures Int, Float (-0.0, 0.0, 25.5), Decimal (10.00, 25.50)
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "score".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t0".to_string()))],
            range_property: "score".to_string(),
            lower: Some((Value::Int(0), true)),
            upper: Some((Value::Int(30), true)),
        },
        // Int closed exclusive (0, 30)
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "score".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t0".to_string()))],
            range_property: "score".to_string(),
            lower: Some((Value::Int(0), false)),
            upper: Some((Value::Int(30), false)),
        },
        // Int open upper [25, ..) — includes +inf, +NaN under total_cmp, Decimal 25.50
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "score".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t0".to_string()))],
            range_property: "score".to_string(),
            lower: Some((Value::Int(25), true)),
            upper: None,
        },
        // Int open lower (.., 10] — includes -inf, -NaN under total_cmp, Decimal -5.00, 10.00
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "score".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t0".to_string()))],
            range_property: "score".to_string(),
            lower: None,
            upper: Some((Value::Int(10), true)),
        },
        // Int inverted empty range [50, 10]
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "score".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t0".to_string()))],
            range_property: "score".to_string(),
            lower: Some((Value::Int(50), true)),
            upper: Some((Value::Int(10), true)),
        },
        // Float bounds (exercises fallback prefix range arm)
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "score".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t0".to_string()))],
            range_property: "score".to_string(),
            lower: Some((Value::Float(10.5), true)),
            upper: Some((Value::Float(35.5), true)),
        },
        // String closed [k02, k06]
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "tag".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t0".to_string()))],
            range_property: "tag".to_string(),
            lower: Some((Value::String("k02".to_string()), true)),
            upper: Some((Value::String("k06".to_string()), true)),
        },
        // String open upper [k05, ..)
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "tag".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t0".to_string()))],
            range_property: "tag".to_string(),
            lower: Some((Value::String("k05".to_string()), true)),
            upper: None,
        },
        // String open lower (.., k04]
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "tag".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t0".to_string()))],
            range_property: "tag".to_string(),
            lower: None,
            upper: Some((Value::String("k04".to_string()), true)),
        },
        // String inverted empty range [k09, k01]
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "tag".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t0".to_string()))],
            range_property: "tag".to_string(),
            lower: Some((Value::String("k09".to_string()), true)),
            upper: Some((Value::String("k01".to_string()), true)),
        },
        // Delta-only tenant range
        CompositeRangeSeek {
            index_properties: vec!["tenant".to_string(), "score".to_string()],
            equality_prefix: vec![("tenant".to_string(), Value::String("t5".to_string()))],
            range_property: "score".to_string(),
            lower: Some((Value::Int(10), true)),
            upper: Some((Value::Int(40), true)),
        },
    ];

    for seek in seeks {
        let expected = reference_ids(&store, label, |node| {
            node_matches_composite_range(node, &seek)
        });

        let mut owned_ids = Vec::new();
        store
            .visit_nodes_by_composite_range_owned(label, &seek, |node| {
                owned_ids.push(node.id);
                GraphScanControl::Continue
            })
            .unwrap();
        let mut owned_sorted = owned_ids.clone();
        owned_sorted.sort();
        assert_eq!(owned_sorted, expected, "range owned mismatch for {seek:?}");
        owned_sorted.dedup();
        assert_eq!(
            owned_sorted.len(),
            owned_ids.len(),
            "range owned duplicate for {seek:?}"
        );

        let access = NodeProjectionAccess::CompositeRange { seek: seek.clone() };
        let mut projected_ids = Vec::new();
        store
            .visit_projected_nodes_by_access_owned(label, &access, &required, |node| {
                projected_ids.push(node.id);
                GraphScanControl::Continue
            })
            .unwrap();
        let mut projected_sorted = projected_ids.clone();
        projected_sorted.sort();
        assert_eq!(
            projected_sorted, expected,
            "range projected mismatch for {seek:?}"
        );

        if !expected.is_empty() {
            let mut count = 0usize;
            let ctrl = store
                .visit_nodes_by_composite_range_owned(label, &seek, |_| {
                    count += 1;
                    GraphScanControl::Stop
                })
                .unwrap();
            assert_eq!(ctrl, GraphScanControl::Stop);
            assert_eq!(count, 1);

            let mut proj_count = 0usize;
            let ctrl = store
                .visit_projected_nodes_by_access_owned(label, &access, &required, |_| {
                    proj_count += 1;
                    GraphScanControl::Stop
                })
                .unwrap();
            assert_eq!(ctrl, GraphScanControl::Stop);
            assert_eq!(proj_count, 1);
        }
    }
}
