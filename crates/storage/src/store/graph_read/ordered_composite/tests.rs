// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn assert_pages(store: &GraphStore, catalog: &Catalog) {
    let label = catalog.label_id("Item").unwrap();
    let properties = vec!["kind".to_string(), "rank".to_string(), "id".to_string()];
    let required = properties.iter().cloned().collect();
    let mut reference = Vec::new();
    store
        .visit_nodes_owned(Some(label), |node| {
            if node.properties.get("kind") == Some(&Value::String("note".into())) {
                let values = properties
                    .iter()
                    .map(|property| node.properties.get(property))
                    .collect::<Option<Vec<_>>>();
                if let Some(values) = values
                    && values.iter().all(|value| !matches!(value, Value::Null))
                {
                    reference.push((values.into_iter().cloned().collect::<Vec<_>>(), node.id));
                }
            }
            GraphScanControl::Continue
        })
        .unwrap();
    reference.sort();
    assert!(!reference.is_empty());
    for descending in [false, true] {
        let mut expected = reference.clone();
        if descending {
            expected.reverse();
        }
        let mut after = None;
        let mut actual = Vec::new();
        loop {
            let seek = CompositeOrderedSeek {
                index_properties: properties.clone(),
                equality_prefix: vec![("kind".into(), Value::String("note".into()))],
                after,
                descending,
            };
            let mut page = Vec::new();
            let control = store
                .visit_projected_nodes_by_access_owned(
                    label,
                    &hawdb_core::access::NodeProjectionAccess::CompositeOrdered { seek },
                    &required,
                    |node| {
                        let key = properties
                            .iter()
                            .map(|property| node.properties[property].clone())
                            .collect::<Vec<_>>();
                        page.push((key, node.id));
                        if page.len() == 3 {
                            GraphScanControl::Stop
                        } else {
                            GraphScanControl::Continue
                        }
                    },
                )
                .unwrap();
            after = page.last().map(|(key, _)| key[1..].to_vec());
            actual.extend(page);
            assert!(actual.len() <= expected.len());
            if control == GraphScanControl::Continue {
                break;
            }
        }
        assert_eq!(actual, expected, "descending={descending}");
    }
}

#[test]
fn ordered_composite_pages_merge_base_and_delta_on_each_retained_view() {
    let path = std::env::temp_dir().join(format!(
        "hawdb-composite-merge-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let config = WalReplayConfig {
        residency_mode: StorageResidencyMode::OutOfCore,
        ..Default::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        config,
    )
    .unwrap();
    store
        .create_composite_property_index(
            &mut catalog,
            "Item",
            &["kind".into(), "rank".into(), "id".into()],
        )
        .unwrap();
    for id in 0..32 {
        store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([
                    (
                        "kind".into(),
                        Value::String(if id % 7 == 0 { "archive" } else { "note" }.into()),
                    ),
                    ("rank".into(), Value::Int(id / 4)),
                    ("id".into(), Value::String(format!("item-{id:03}"))),
                ]),
            )
            .unwrap();
    }
    store
        .create_node(
            &mut catalog,
            "Item",
            BTreeMap::from([
                ("kind".into(), Value::String("note".into())),
                ("rank".into(), Value::Int(2)),
            ]),
        )
        .unwrap();
    assert_pages(&store, &catalog);
    store.checkpoint(&catalog).unwrap();
    assert_pages(&store, &catalog);
    let retained = store.snapshot();
    store
        .set_node_property(
            &mut catalog,
            "Item",
            Some(&PropertyFilter::Eq {
                property: "id".into(),
                value: Value::String("item-001".into()),
            }),
            "rank",
            Value::Int(99),
        )
        .unwrap();
    store
        .set_node_property(
            &mut catalog,
            "Item",
            Some(&PropertyFilter::Eq {
                property: "id".into(),
                value: Value::String("item-002".into()),
            }),
            "kind",
            Value::String("archive".into()),
        )
        .unwrap();
    store
        .delete_nodes(
            &mut catalog,
            "Item",
            Some(&PropertyFilter::Eq {
                property: "id".into(),
                value: Value::String("item-003".into()),
            }),
            false,
        )
        .unwrap();
    store
        .create_node(
            &mut catalog,
            "Item",
            BTreeMap::from([
                ("kind".into(), Value::String("note".into())),
                ("rank".into(), Value::Int(1)),
                ("id".into(), Value::String("new-tie".into())),
            ]),
        )
        .unwrap();
    assert_pages(&store, &catalog);
    assert_pages(&retained, &catalog);
    drop(retained);
    drop(store);
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        config,
    )
    .unwrap();
    assert_pages(&store, &catalog);
    store.checkpoint(&catalog).unwrap();
    assert_pages(&store, &catalog);
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn ordered_composite_large_prefix_shares_borrowed_bounds_under_tight_scratch_cap() {
    use crate::read_view::{GraphReadAllocation, GraphReadAllocator};
    use std::cell::Cell;
    use std::rc::Rc;

    fn memory_budget_error(requested: usize, budget: usize) -> HawDBError {
        HawDBError::ResourceBudgetExceeded(Box::new(hawdb_core::ResourceBudgetError {
            resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
            scope: hawdb_core::ResourceBudgetScope::Query,
            owner: "test_ordered_composite_admission".to_string(),
            memory_class: Some(hawdb_core::MemoryClass::Scratch),
            requested: requested as u64,
            used: requested as u64,
            budget: budget as u64,
            budget_option: hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            message: format!("memory budget exceeded: {requested} > {budget}"),
            retryable: false,
        }))
    }

    struct Tracked {
        bytes: usize,
        cap: usize,
        live: Rc<Cell<usize>>,
        peak: Rc<Cell<usize>>,
    }
    impl Drop for Tracked {
        fn drop(&mut self) {
            self.live.set(self.live.get() - self.bytes);
        }
    }
    impl GraphReadAllocation for Tracked {
        fn bytes(&self) -> usize {
            self.bytes
        }

        fn grow(&mut self, additional: usize) -> Result<()> {
            let next = self.live.get().saturating_add(additional);
            if next > self.cap {
                return Err(memory_budget_error(next, self.cap));
            }
            self.live.set(next);
            if next > self.peak.get() {
                self.peak.set(next);
            }
            self.bytes = self.bytes.saturating_add(additional);
            Ok(())
        }
    }

    let mut catalog = Catalog::default();
    let mut store = GraphStore::default();
    store
        .create_composite_property_index(
            &mut catalog,
            "Item",
            &["kind".into(), "rank".into(), "id".into()],
        )
        .unwrap();
    let large_prefix = "p".repeat(16 * 1024);
    for rank in [1i64, 2, 3] {
        store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([
                    ("kind".into(), Value::String(large_prefix.clone())),
                    ("rank".into(), Value::Int(rank)),
                    ("id".into(), Value::String(format!("id-{rank}"))),
                ]),
            )
            .unwrap();
    }
    let label = catalog.label_id("Item").unwrap();
    let props = BTreeSet::from(["kind".to_string(), "rank".to_string(), "id".to_string()]);

    for descending in [false, true] {
        let seek = CompositeOrderedSeek {
            index_properties: vec!["kind".into(), "rank".into(), "id".into()],
            equality_prefix: vec![("kind".into(), Value::String(large_prefix.clone()))],
            descending,
            after: None,
        };
        let key_charge = key_bytes(&seek);

        // Tight cap below key_bytes refuses before emitting any row.
        let live = Rc::new(Cell::new(0usize));
        let peak = Rc::new(Cell::new(0usize));
        let live_alloc = Rc::clone(&live);
        let peak_alloc = Rc::clone(&peak);
        let deny_cap = key_charge - 1;
        let mut deny = move |bytes: usize| -> Result<Box<dyn GraphReadAllocation>> {
            let next = live_alloc.get().saturating_add(bytes);
            if next > deny_cap {
                return Err(memory_budget_error(next, deny_cap));
            }
            live_alloc.set(next);
            if next > peak_alloc.get() {
                peak_alloc.set(next);
            }
            Ok(Box::new(Tracked {
                bytes,
                cap: deny_cap,
                live: Rc::clone(&live_alloc),
                peak: Rc::clone(&peak_alloc),
            }))
        };
        let mut allocator = GraphReadAllocator::new(&mut deny, None);
        let admission = ProjectionAdmission::new(&mut allocator);
        let result = store.visit_projected_nodes_by_composite_order_with_admission(
            label,
            &seek,
            Some(&props),
            &admission,
            |_| GraphScanControl::Continue,
        );
        let err = admission.finish(result);
        assert!(
            matches!(err, Err(HawDBError::ResourceBudgetExceeded(_))),
            "expected ResourceBudgetExceeded, got {err:?}"
        );
        assert_eq!(live.get(), 0);

        // Cap sized for key_bytes + one projected row (without a second prefix clone) succeeds.
        let tight_ok_cap = key_charge + large_prefix.len() + 4096;
        let live = Rc::new(Cell::new(0usize));
        let peak = Rc::new(Cell::new(0usize));
        let live_alloc = Rc::clone(&live);
        let peak_alloc = Rc::clone(&peak);
        let mut admit = move |bytes: usize| -> Result<Box<dyn GraphReadAllocation>> {
            let next = live_alloc.get().saturating_add(bytes);
            if next > tight_ok_cap {
                return Err(memory_budget_error(next, tight_ok_cap));
            }
            live_alloc.set(next);
            if next > peak_alloc.get() {
                peak_alloc.set(next);
            }
            Ok(Box::new(Tracked {
                bytes,
                cap: tight_ok_cap,
                live: Rc::clone(&live_alloc),
                peak: Rc::clone(&peak_alloc),
            }))
        };
        let mut allocator = GraphReadAllocator::new(&mut admit, None);
        let admission = ProjectionAdmission::new(&mut allocator);
        let mut ranks = Vec::new();
        let control = store
            .visit_projected_nodes_by_composite_order_with_admission(
                label,
                &seek,
                Some(&props),
                &admission,
                |projected| {
                    if let Some(Value::Int(rank)) = projected.node.properties.get("rank") {
                        ranks.push(*rank);
                    }
                    GraphScanControl::Continue
                },
            )
            .unwrap();
        assert_eq!(control, GraphScanControl::Continue);
        let expected = if descending {
            vec![3, 2, 1]
        } else {
            vec![1, 2, 3]
        };
        assert_eq!(ranks, expected);
        assert_eq!(live.get(), 0);
        assert!(peak.get() <= tight_ok_cap);
    }
}
