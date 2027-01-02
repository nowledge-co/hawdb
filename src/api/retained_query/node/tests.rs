// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

const QUERY: &str = "MATCH (n:Item {score: $key}) RETURN n AS node";

fn fixture(handles: usize) -> (Database, RuntimeGovernor) {
    let (mut db, governor) = indexed_fixture(handles);
    db.query("CREATE CONSTRAINT ON :Item(score) ASSERT UNIQUE")
        .unwrap();
    (db, governor)
}

fn indexed_fixture(handles: usize) -> (Database, RuntimeGovernor) {
    let mut db = Database::new();
    db.query("CREATE NODE TABLE Item").unwrap();
    db.query("CREATE PROPERTY ON NODE TABLE Item(score) TYPE INT")
        .unwrap();
    db.query("CREATE INDEX ON :Item(score)").unwrap();
    for key in 0..128 {
        db.query_with_params(
            "CREATE (:Item {score: $key, text: $text, _id: 'shadow', labels: 'shadow'})",
            &BTreeMap::from([
                ("key".into(), Value::Int(key)),
                ("text".into(), Value::String("payload".into())),
            ]),
        )
        .unwrap();
    }
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            retained_result_handle_limit: NonZeroUsize::new(handles).unwrap(),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::detect(),
        IoConcurrencyBudget::new(2, 1),
    );
    db.set_runtime_governor(governor.clone());
    (db, governor)
}

fn params() -> BTreeMap<String, Value> {
    BTreeMap::from([("key".into(), Value::Int(37))])
}

fn first_node_delivery_charges() -> (u64, u64) {
    let (db, governor) = fixture(8);
    let mut probe = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    let owner_bytes = governor.retained_result_snapshot().retained_bytes;
    let view = probe.next_node().unwrap().unwrap();
    let delivery_bytes = governor.retained_result_snapshot().retained_bytes - owner_bytes;
    assert!(owner_bytes > delivery_bytes && delivery_bytes > 0);
    drop((probe, view, db));
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    (owner_bytes, delivery_bytes)
}

#[test]
fn first_node_view_needs_room_beyond_the_cursors_irreducible_owner() {
    let (owner_bytes, delivery_bytes) = first_node_delivery_charges();

    for fits in [false, true] {
        let (mut db, _) = fixture(8);
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(64 * 1024 * 1024),
                result_budget_bytes: owner_bytes + delivery_bytes - u64::from(!fits),
                retained_result_handle_limit: NonZeroUsize::new(8).unwrap(),
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                crate::RuntimeResourceBudget::from_limits(
                    NonZeroUsize::new(4).unwrap(),
                    None,
                    None,
                ),
                crate::RuntimeMemorySnapshot::from_limits(
                    Some(1 << 30),
                    Some(1 << 30),
                    None,
                    None,
                    None,
                ),
            ),
            IoConcurrencyBudget::new(2, 1),
        );
        db.set_runtime_governor(governor.clone());
        let mut cursor = db
            .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
            .unwrap();
        assert_eq!(
            governor.retained_result_snapshot().retained_bytes,
            owner_bytes
        );
        assert_eq!(cursor.profile().visited_rows, 0);
        if fits {
            let first = cursor.next_node().unwrap().unwrap();
            assert!(first.try_retain().unwrap_err().is_retryable());
            cursor.close();
            let retained = first.try_retain().unwrap();
            assert!(matches!(
                retained.field("score").unwrap(),
                Some(RetainedNodeField::Value(Value::Int(37)))
            ));
            drop((first, retained));
        } else {
            let error = cursor.next_node().unwrap_err();
            assert_eq!(error, RetainedQueryError::WorkingUnitTooLarge);
            assert!(!error.is_retryable());
            for _ in 0..2 {
                assert_eq!(cursor.next_node().unwrap_err(), error);
            }
            assert_eq!(cursor.status(), RetainedQueryStatus::Failed);
            assert_eq!(cursor.profile().visited_rows, 0);
            assert_eq!(cursor.profile().emitted_rows, 0);
            assert_eq!(cursor.profile().source_pinned_rows, 0);
            assert_eq!(cursor.profile().source_pinned_capacity_bytes, 0);
            assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
            assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        }
        drop(cursor);
        assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
        assert_eq!(governor.retained_result_snapshot().view_handles, 0);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }
}

#[test]
fn first_node_view_recovers_when_another_cursor_releases_its_owner() {
    let (owner_bytes, delivery_bytes) = first_node_delivery_charges();
    let (mut db, _) = fixture(8);
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(64 * 1024 * 1024),
            result_budget_bytes: 2 * owner_bytes + delivery_bytes - 1,
            retained_result_handle_limit: NonZeroUsize::new(8).unwrap(),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            crate::RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            crate::RuntimeMemorySnapshot::from_limits(
                Some(1 << 30),
                Some(1 << 30),
                None,
                None,
                None,
            ),
        ),
        IoConcurrencyBudget::new(2, 1),
    );
    db.set_runtime_governor(governor.clone());
    let mut first = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    let mut other = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    assert_eq!(
        governor.retained_result_snapshot().retained_bytes,
        2 * owner_bytes
    );
    assert!(first.next_node().unwrap_err().is_retryable());
    assert_eq!(first.status(), RetainedQueryStatus::Open);
    assert_eq!(first.profile().visited_rows, 0);
    assert_eq!(first.profile().source_pinned_rows, 1);
    other.close();
    let view = first.next_node().unwrap().unwrap();
    assert!(matches!(
        view.field("score").unwrap(),
        Some(RetainedNodeField::Value(Value::Int(37)))
    ));
    assert!(first.next_node().unwrap().is_none());
    drop((first, other, view));
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn point_result_ceiling_does_not_reserve_unused_memory() {
    let (mut db, _) = fixture(128);
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(64 * 1024),
            result_budget_bytes: 64 * 1024,
            retained_result_handle_limit: NonZeroUsize::new(128).unwrap(),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            crate::RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            crate::RuntimeMemorySnapshot::from_limits(
                Some(1 << 30),
                Some(1 << 30),
                None,
                None,
                None,
            ),
        ),
        IoConcurrencyBudget::new(2, 1),
    );
    db.set_runtime_governor(governor.clone());
    let other_work = governor
        .try_admit(RuntimeWorkRequest::foreground_query(32 * 1024, 0).with_blocking(false))
        .unwrap();
    let mut cursor = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    let view = cursor.next_node().unwrap().unwrap();
    assert!(matches!(
        view.field("score").unwrap(),
        Some(RetainedNodeField::Value(Value::Int(37)))
    ));
    assert!(cursor.next_node().unwrap().is_none());
    assert_eq!(governor.snapshot().active_foreground_tasks, 1);
    drop((cursor, view));
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 32 * 1024);
    drop(other_work);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn consumed_snapshot_preserves_old_indexed_row_and_releases_the_reader_pin() {
    let (mut db, governor) = fixture(4);
    db.query_with_params(
        "CREATE (:Other {pad: $pad})",
        &BTreeMap::from([("pad".into(), Value::String("x".repeat(1024 * 1024)))]),
    )
    .unwrap();
    let pins = Arc::clone(&db.runtime.get().unwrap().reader_pins);
    let snapshot = db.begin_read_transaction().unwrap();
    let label = snapshot.catalog.label_id("Item").unwrap();
    let row = snapshot
        .store
        .seek_nodes_by_property(label, "score", &Value::Int(37))
        .next()
        .unwrap();
    let value_address = &row.properties["text"] as *const Value as usize;
    let label_address = snapshot.catalog.label_name(label).unwrap().as_ptr() as usize;
    assert_eq!(pins.lock().unwrap().active_views.len(), 1);
    db.query_with_params(
        "MATCH (n:Item {score: $key}) SET n.score = 999, n.text = 'changed'",
        &params(),
    )
    .unwrap();
    let mut cursor = snapshot
        .into_retained_node_query(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    assert_eq!(pins.lock().unwrap().active_views.len(), 0);
    assert!(cursor.profile().source_pinned_capacity_bytes < 1024 * 1024);
    let view = cursor.next_node().unwrap().unwrap();
    let Some(RetainedNodeField::Value(value)) = view.field("text").unwrap() else {
        panic!("original snapshot property");
    };
    assert_eq!(value as *const Value as usize, value_address);
    assert_eq!(value, &Value::String("payload".into()));
    let Some(RetainedNodeField::Labels(labels)) = view.field("labels").unwrap() else {
        panic!("snapshot catalog symbols");
    };
    assert_eq!(
        labels.iter().next().unwrap().as_ptr() as usize,
        label_address
    );
    assert!(cursor.next_node().unwrap().is_none());
    assert_eq!(view.status(), RetainedQueryStatus::Completed);
    drop((cursor, db));
    assert!(matches!(view.field("text").unwrap(),
        Some(RetainedNodeField::Value(Value::String(text))) if text == "payload"));
    assert!(governor.retained_result_snapshot().retained_bytes > 0);
    drop(view);
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.retained_result_snapshot().view_handles, 0);
}

#[test]
fn consumed_snapshot_keeps_task_cancellation_bound_through_empty_and_delivered_eof() {
    for (key, deliver) in [(37, false), (37, true), (999, false)] {
        let (db, governor) = fixture(4);
        let token = hawdb_core::RuntimeCancellationToken::new();
        let context = RuntimeTaskContext::without_deadline(token.clone());
        let snapshot = db.begin_read_transaction_with_context(&context).unwrap();
        drop(context);
        let mut cursor = snapshot
            .into_retained_node_query(
                QUERY,
                &BTreeMap::from([("key".into(), Value::Int(key))]),
                RetainedQueryOptions::default(),
            )
            .unwrap();
        let view = deliver.then(|| cursor.next_node().unwrap().unwrap());
        token.cancel();
        let expected = RetainedQueryError::Stopped(RuntimeCancellationReason::Cancelled);
        assert_eq!(cursor.next_node().unwrap_err(), expected);
        assert_eq!(cursor.next_node().unwrap_err(), expected);
        assert_eq!(cursor.status(), RetainedQueryStatus::Failed);
        if let Some(view) = view.as_ref() {
            assert_eq!(view.status(), RetainedQueryStatus::Failed);
            assert!(view.field("text").unwrap().is_some());
        }
        drop((cursor, view, db));
        assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
        assert_eq!(governor.retained_result_snapshot().view_handles, 0);
    }
}

#[test]
fn cancelled_consumed_snapshot_refuses_before_retained_admission_and_releases_its_pin() {
    let (db, governor) = fixture(4);
    let pins = Arc::clone(&db.runtime.get().unwrap().reader_pins);
    let context = RuntimeTaskContext::default();
    let snapshot = db.begin_read_transaction_with_context(&context).unwrap();
    assert_eq!(pins.lock().unwrap().active_views.len(), 1);
    context.cancellation().cancel();
    assert_eq!(
        snapshot
            .into_retained_node_query(QUERY, &params(), RetainedQueryOptions::default())
            .unwrap_err(),
        RetainedQueryError::Stopped(RuntimeCancellationReason::Cancelled)
    );
    assert!(db.retained_result_snapshot().is_none());
    assert_eq!(pins.lock().unwrap().active_views.len(), 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

fn assert_node_memory_budget_refusal(
    error: RetainedQueryError,
    budget: u64,
    scope: hawdb_core::ResourceBudgetScope,
    budget_option: &str,
) {
    let RetainedQueryError::Execution(HawDBError::ResourceBudgetExceeded(error)) = error else {
        panic!("expected structured retained-node memory refusal, got {error:?}");
    };
    assert_eq!(error.resource, hawdb_core::ResourceBudgetKind::MemoryBytes);
    assert_eq!(error.scope, scope);
    assert_eq!(error.owner, "retained_node");
    assert_eq!(
        error.memory_class,
        Some(hawdb_core::MemoryClass::ResultMaterialization)
    );
    assert_eq!(error.budget, budget);
    assert!(u128::from(error.used) + u128::from(error.requested) > u128::from(budget));
    assert_eq!(error.budget_option.as_str(), budget_option);
}

fn assert_task_reservation_refusal(error: RetainedQueryError, query_bytes: u64, result_bytes: u64) {
    let zero_owner = if query_bytes == 0 {
        Some("query memory")
    } else if result_bytes == 0 {
        Some("query result")
    } else {
        None
    };
    if let Some(owner) = zero_owner {
        assert_eq!(
            error,
            RetainedQueryError::Execution(HawDBError::Execution(format!(
                "runtime-admitted {owner} reservation must be non-zero"
            )))
        );
    } else {
        let (scope, origin) = if query_bytes < result_bytes {
            (
                hawdb_core::ResourceBudgetScope::Query,
                "RuntimeTaskContext.memory_reservation.memory_bytes",
            )
        } else {
            (
                hawdb_core::ResourceBudgetScope::Account,
                "RuntimeTaskContext.memory_reservation.result_bytes",
            )
        };
        assert_node_memory_budget_refusal(error, query_bytes.min(result_bytes), scope, origin);
    }
}

#[test]
fn consumed_snapshot_never_widens_task_reservations_and_completed_eof_is_stable() {
    for (query_bytes, result_bytes) in [(0, 8192), (8192, 0), (1, 8192), (8192, 1)] {
        let (db, governor) = fixture(4);
        let context = RuntimeTaskContext::default().with_memory_reservation(
            hawdb_core::RuntimeMemoryReservation::new(query_bytes, result_bytes),
        );
        let snapshot = db.begin_read_transaction_with_context(&context).unwrap();
        let error = snapshot
            .into_retained_node_query(QUERY, &params(), RetainedQueryOptions::default())
            .unwrap_err();
        assert_task_reservation_refusal(error, query_bytes, result_bytes);
        assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    }
    let (db, governor) = fixture(4);
    let context = RuntimeTaskContext::default()
        .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(8192, 8192));
    let snapshot = db.begin_read_transaction_with_context(&context).unwrap();
    let mut cursor = snapshot
        .into_retained_node_query(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    let view = cursor.next_node().unwrap().unwrap();
    assert!(cursor.profile().query_peak_bytes <= 8192);
    assert!(cursor.next_node().unwrap().is_none());
    context.cancellation().cancel();
    assert!(cursor.next_node().unwrap().is_none());
    assert_eq!(view.status(), RetainedQueryStatus::Completed);
    drop((cursor, view, db));
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
}

#[test]
fn consumed_snapshot_uses_its_own_schema_when_live_database_adds_an_index() {
    let mut db = Database::new();
    // A different property has no declared index in the old snapshot.
    db.query("CREATE NODE TABLE Plain").unwrap();
    db.query("CREATE PROPERTY ON NODE TABLE Plain(key) TYPE INT")
        .unwrap();
    db.query("CREATE CONSTRAINT ON :Plain(key) ASSERT UNIQUE")
        .unwrap();
    db.query_with_params(
        "UNWIND $rows AS row CREATE (:Plain {key: row.key})",
        &BTreeMap::from([(
            "rows".into(),
            Value::List(
                (0..17)
                    .map(|key| Value::Map(BTreeMap::from([("key".into(), Value::Int(key))])))
                    .collect(),
            ),
        )]),
    )
    .unwrap();
    let snapshot = db.begin_read_transaction().unwrap();
    db.query("CREATE INDEX ON :Plain(key)").unwrap();
    let query = "MATCH (n:Plain {key: $key}) RETURN n AS node";
    let parameters = BTreeMap::from([("key".into(), Value::Int(7))]);
    assert!(matches!(
        snapshot.into_retained_node_query(query, &parameters, RetainedQueryOptions::default(),),
        Err(RetainedQueryError::UnsupportedPlan)
    ));
    let mut current = db
        .begin_read_transaction()
        .unwrap()
        .into_retained_node_query(query, &parameters, RetainedQueryOptions::default())
        .unwrap();
    assert!(current.next_node().unwrap().is_some());
    assert!(current.next_node().unwrap().is_none());
}

#[test]
fn indexed_full_node_reuses_original_payload_and_preserves_shadowing() {
    let (mut db, governor) = fixture(4);
    let state = db.runtime.get().unwrap();
    let label = state.catalog.label_id("Item").unwrap();
    let row = state
        .store
        .seek_nodes_by_property(label, "score", &Value::Int(37))
        .next()
        .unwrap();
    let id = row.id.0 as i64;
    let value_address = &row.properties["text"] as *const Value as usize;
    let label_address = state.catalog.label_name(label).unwrap().as_ptr() as usize;
    drop(state);
    let prepared = query_runtime::parse_runtime_execution(QUERY).unwrap();
    let optimized = db
        .optimized_query_plan_for_request(
            QUERY,
            &prepared.statement,
            &params(),
            None,
            super::super::super::PlanTraceMode::Template,
            None,
        )
        .unwrap();
    assert!(
        point_plan(&optimized.physical_plan).is_some(),
        "{:?}",
        optimized.physical_plan
    );
    let ordinary = db.query_with_params(QUERY, &params()).unwrap();
    let Some(Value::Map(expected)) = ordinary.rows[0].get("node") else {
        panic!("ordinary node map");
    };
    let mut cursor = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    assert_eq!(cursor.profile().output_payload_bytes, 0);
    let view = cursor.next_node().unwrap().unwrap();
    assert_eq!(cursor.profile().peak_outstanding_batches, 1);
    assert_eq!(view.column_name(), "node");
    let Some(RetainedNodeField::Value(value)) = view.field("text").unwrap() else {
        panic!("borrowed text");
    };
    assert_eq!(value as *const Value as usize, value_address);
    assert_eq!(value, &expected["text"]);
    assert!(
        matches!(view.field("_id").unwrap(), Some(RetainedNodeField::Identity(found)) if found == id)
    );
    let Some(RetainedNodeField::Labels(labels)) = view.field("labels").unwrap() else {
        panic!("labels");
    };
    assert_eq!(labels.iter().collect::<Vec<_>>(), ["Item"]);
    assert_eq!(
        labels.iter().next().unwrap().as_ptr() as usize,
        label_address
    );
    assert!(view
        .properties()
        .unwrap()
        .all(|(key, _)| key != "_id" && key != "labels"));
    assert!(cursor.next_node().unwrap().is_none());
    assert_eq!(view.status(), RetainedQueryStatus::Completed);
    let second = view.try_retain().unwrap();
    db.query_with_params(
        "MATCH (n:Item {score: $key}) SET n.text = 'changed'",
        &params(),
    )
    .unwrap();
    drop(db);
    assert!(
        matches!(second.field("text").unwrap(), Some(RetainedNodeField::Value(Value::String(text))) if text == "payload")
    );
    drop((cursor, view));
    assert!(governor.retained_result_snapshot().retained_bytes > 0);
    drop(second);
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.retained_result_snapshot().view_handles, 0);
}

#[test]
fn poisoned_source_cannot_complete_a_delivered_or_empty_node_cursor() {
    for key in [37, 999] {
        let (db, governor) = fixture(4);
        let mut cursor = db
            .query_with_params_retained_node(
                QUERY,
                &BTreeMap::from([("key".into(), Value::Int(key))]),
                RetainedQueryOptions::default(),
            )
            .unwrap();
        let delivered = if key == 37 {
            Some(cursor.next_node().unwrap().unwrap())
        } else {
            None
        };
        let payload = delivered.as_ref().map(|view| {
            let Some(RetainedNodeField::Value(Value::String(value))) = view.field("text").unwrap()
            else {
                panic!("expected original text");
            };
            value.as_bytes()
        });
        db.runtime
            .get()
            .unwrap()
            .store
            .poison_on_storage_error::<()>(&Err(HawDBError::StorageIntegrity(
                "injected completion failure".into(),
            )));
        let expected = RetainedQueryError::Execution(
            db.runtime.get().unwrap().store.ensure_usable().unwrap_err(),
        );
        for _ in 0..2 {
            assert_eq!(cursor.next_node().unwrap_err(), expected);
            assert_eq!(cursor.status(), RetainedQueryStatus::Failed);
        }
        if let Some(view) = delivered.as_ref() {
            assert_eq!(view.status(), RetainedQueryStatus::Failed);
            assert_eq!(payload.unwrap(), b"payload");
        }
        let digest = hawdb_query::QueryIdentity::new("cypher", QUERY);
        let summary = db
            .statement_summary
            .borrow()
            .snapshot()
            .into_iter()
            .find(|entry| entry.digest == digest.query_digest())
            .unwrap();
        assert_eq!(summary.execution_count, 1);
        assert_eq!(summary.error_count, 1);
        assert_eq!(summary.success_count, 0);
        drop((cursor, delivered, db));
        assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }
}

#[test]
fn node_view_backpressure_does_not_revoke_source_after_cursor_close() {
    let (db, governor) = fixture(2);
    let mut cursor = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    let view = cursor.next_node().unwrap().unwrap();
    let before = governor.retained_result_snapshot().retained_bytes;
    assert!(view.try_retain().unwrap_err().is_retryable());
    assert_eq!(governor.retained_result_snapshot().retained_bytes, before);
    cursor.close();
    assert_eq!(view.status(), RetainedQueryStatus::Closed);
    let second = view.try_retain().unwrap();
    drop((db, cursor, view));
    assert!(second.field("text").unwrap().is_some());
    drop(second);
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
}

#[test]
fn full_node_budget_refusal_rolls_back() {
    let (db, governor) = fixture(4);
    let options = RetainedQueryOptions {
        max_result_payload_bytes: Some(0),
        ..Default::default()
    };
    assert!(matches!(
        db.query_with_params_retained_node(QUERY, &params(), options),
        Err(RetainedQueryError::ResultBudget { rows: 1, .. })
    ));
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
}

#[test]
fn non_unique_indexed_lookups_refuse_before_retained_admission() {
    let (mut db, governor) = indexed_fixture(4);
    let context = RuntimeTaskContext::default()
        .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(0, 0));
    for duplicate in [false, true] {
        if duplicate {
            db.query("CREATE (:Item {score: 37})").unwrap();
        }
        for key in [37, 999] {
            let parameters = BTreeMap::from([("key".into(), Value::Int(key))]);
            for query in [QUERY.to_owned(), format!("{QUERY} LIMIT 0")] {
                assert_eq!(
                    db.query_with_params_retained_node_context(
                        &query,
                        &parameters,
                        RetainedQueryOptions::default(),
                        &context,
                    )
                    .unwrap_err(),
                    RetainedQueryError::UnsupportedPlan
                );
                assert_eq!(
                    db.begin_read_transaction_with_context(&context)
                        .unwrap()
                        .into_retained_node_query(
                            &query,
                            &parameters,
                            RetainedQueryOptions::default(),
                        )
                        .unwrap_err(),
                    RetainedQueryError::UnsupportedPlan
                );
            }
        }
    }
    assert!(db.retained_runtime.bound.get().is_none());
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn duplicate_unique_lookup_reports_storage_integrity() {
    let (mut db, governor) = indexed_fixture(4);
    let mut unconstrained_catalog = db.runtime.get().unwrap().catalog.clone();
    db.query("CREATE CONSTRAINT ON :Item(score) ASSERT UNIQUE")
        .unwrap();
    assert!(db.query("CREATE (:Item {score: 37})").is_err());
    // Inject a duplicate using the old catalog to bypass the live unique
    // constraint, modeling an inconsistent store without a production hook.
    db.runtime
        .get_mut()
        .unwrap()
        .store
        .create_node(
            &mut unconstrained_catalog,
            "Item",
            BTreeMap::from([("score".into(), Value::Int(37))]),
        )
        .unwrap();
    let error = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap_err();
    assert!(matches!(
        &error,
        RetainedQueryError::Execution(HawDBError::StorageIntegrity(message))
            if message.contains(":Item(score)") && message.contains("multiple matches")
    ));
    assert!(!error.is_retryable());
    assert_eq!(
        db.begin_read_transaction()
            .unwrap()
            .into_retained_node_query(QUERY, &params(), RetainedQueryOptions::default())
            .unwrap_err(),
        error
    );
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn missing_indexed_node_is_storage_integrity_failure_before_admission() {
    let (db, governor) = fixture(4);
    let state = db.runtime.get().unwrap();
    let ledger = QueryMemoryLedger::for_query(&db.config.execution_memory, None).unwrap();
    let account = ledger.account_with_budget_option(
        QueryMemoryClass::ResultMaterialization,
        "retained_node",
        db.config.execution_memory.query_memory_bytes,
        hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
    );
    let mut profile = RetainedQueryProfile::default();
    let error = admit_node(
        &state.store,
        &state.catalog,
        NodeId(u64::MAX),
        "node",
        NodeAdmission {
            config: &db.config,
            runtime: &db.retained_runtime,
            options: RetainedQueryOptions::default(),
            ledger: &ledger,
            account: &account,
            control_bytes: 0,
        },
        &mut profile,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        RetainedQueryError::Execution(HawDBError::StorageIntegrity(_))
    ));
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(profile, RetainedQueryProfile::default());
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn configured_node_budget_keeps_its_origin_with_a_larger_runtime_grant() {
    for reservation in [
        None,
        Some(hawdb_core::RuntimeMemoryReservation::new(8192, 8192)),
    ] {
        let (mut db, governor) = fixture(4);
        db.config.execution_memory.query_memory_bytes = NonZeroUsize::new(1).unwrap();
        let context = reservation
            .map(|reservation| RuntimeTaskContext::default().with_memory_reservation(reservation));
        let error = db
            .query_with_params_retained_node_inner(
                QUERY,
                &params(),
                RetainedQueryOptions::default(),
                context.as_ref(),
            )
            .unwrap_err();
        assert_node_memory_budget_refusal(
            error,
            1,
            hawdb_core::ResourceBudgetScope::Account,
            "ExecutionMemoryConfig.query_memory_bytes",
        );
        assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }
}

#[test]
fn shadowed_source_capacity_is_charged_and_missing_seek_skips_capture() {
    let (mut db, governor) = fixture(4);
    db.query_with_params(
        "MATCH (n:Item {score: $key}) SET n.labels = $large",
        &BTreeMap::from([
            ("key".into(), Value::Int(37)),
            ("large".into(), Value::String("x".repeat(70 * 1024))),
        ]),
    )
    .unwrap();
    let options = RetainedQueryOptions {
        batch_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
        max_result_payload_bytes: Some(1024),
        ..Default::default()
    };
    assert!(matches!(
        db.query_with_params_retained_node(QUERY, &params(), options),
        Err(RetainedQueryError::WorkingUnitTooLarge)
    ));
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    let mut missing = db
        .query_with_params_retained_node(
            QUERY,
            &BTreeMap::from([("key".into(), Value::Int(999))]),
            RetainedQueryOptions::default(),
        )
        .unwrap();
    assert!(missing.next_node().unwrap().is_none());
    assert_eq!(missing.profile().source_pinned_rows, 0);
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
}
#[derive(Debug, Clone)]
struct ObservedQuery {
    digest: String,
    success: bool,
    rows: usize,
    parse_nanos: u64,
    payload_bytes: usize,
}
#[derive(Debug, Default)]
struct QuerySink(std::sync::Mutex<Vec<ObservedQuery>>);
impl crate::telemetry::TelemetrySink for QuerySink {
    fn record_query(&self, event: crate::telemetry::QueryTelemetry<'_>) {
        self.0.lock().unwrap().push(ObservedQuery {
            digest: event.query_digest.to_owned(),
            success: event.success,
            rows: event.row_count,
            parse_nanos: event.parse_nanos,
            payload_bytes: event.output_payload_bytes,
        });
    }
}

#[test]
fn node_observation_records_terminal_outcomes_once_without_materializing() {
    let (mut db, governor) = fixture(2);
    db.config.slow_query_log_threshold_micros = 0;
    let sink = Arc::new(QuerySink::default());
    db.set_telemetry_sink(Some(sink.clone()));
    db.query_with_params(QUERY, &params()).unwrap();
    assert_eq!(sink.0.lock().unwrap().len(), 1);
    let mut cursor = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    let parse_nanos = cursor.observation.as_ref().unwrap().parse_nanos;
    assert_eq!(sink.0.lock().unwrap().len(), 1);
    let view = cursor.next_node().unwrap().unwrap();
    assert_eq!(sink.0.lock().unwrap().len(), 1);
    assert!(view.try_retain().unwrap_err().is_retryable());
    assert_eq!(sink.0.lock().unwrap().len(), 1);
    assert!(cursor.next_node().unwrap().is_none());
    assert!(cursor.next_node().unwrap().is_none());
    cursor.close();
    assert_eq!(sink.0.lock().unwrap().len(), 2);
    assert!(view.field("text").unwrap().is_some());
    drop(view);
    let mut missing = db
        .query_with_params_retained_node(
            QUERY,
            &BTreeMap::from([("key".into(), Value::Int(999))]),
            RetainedQueryOptions::default(),
        )
        .unwrap();
    assert!(missing.next_node().unwrap().is_none());
    let options = RetainedQueryOptions {
        max_result_payload_bytes: Some(0),
        ..Default::default()
    };
    assert!(matches!(
        db.query_with_params_retained_node(QUERY, &params(), options),
        Err(RetainedQueryError::ResultBudget { .. })
    ));
    let mut closed = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    closed.close();
    closed.close();
    drop((cursor, missing, closed));
    let events = sink.0.lock().unwrap().clone();
    assert_eq!(events.len(), 5);
    assert_eq!(
        events
            .iter()
            .map(|event| (event.success, event.rows))
            .collect::<Vec<_>>(),
        [(true, 1), (true, 1), (true, 0), (false, 0), (false, 0)]
    );
    assert_eq!(events[1].parse_nanos, parse_nanos);
    assert!(events[1].payload_bytes > 0);
    assert_eq!(events[1].payload_bytes, events[0].payload_bytes);
    assert!(events[2..].iter().all(|event| event.payload_bytes == 0));
    let digest = hawdb_query::QueryIdentity::new("cypher", QUERY);
    assert!(events
        .iter()
        .all(|event| event.digest == digest.query_digest()));
    let summary = db
        .statement_summary
        .borrow()
        .snapshot()
        .into_iter()
        .find(|summary| summary.digest == digest.query_digest())
        .unwrap();
    assert_eq!(summary.execution_count, 5);
    assert_eq!(summary.success_count, 3);
    assert_eq!(summary.error_count, 2);
    assert_eq!(summary.total_row_count, 2);
    assert_eq!(
        db.slow_query_log_snapshot()
            .iter()
            .filter(|record| record.query_digest == digest.query_digest())
            .count(),
        3
    );
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn empty_cursor_control_is_admitted_and_records_after_database_drop() {
    let (db, governor) = fixture(2);
    let summary = Arc::clone(&db.statement_summary);
    let mut cursor = db
        .query_with_params_retained_node(
            QUERY,
            &BTreeMap::from([("key".into(), Value::Int(999))]),
            RetainedQueryOptions::default(),
        )
        .unwrap();
    assert_eq!(cursor.profile().source_pinned_rows, 0);
    assert!(cursor.profile().query_peak_bytes > 0);
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert!(governor.snapshot().admitted_memory_bytes > 0);
    assert_eq!(governor.snapshot().active_foreground_tasks, 0);
    drop(db);
    assert!(cursor.next_node().unwrap().is_none());
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    let digest = hawdb_query::QueryIdentity::new("cypher", QUERY);
    let record = summary
        .borrow()
        .snapshot()
        .into_iter()
        .find(|record| record.digest == digest.query_digest())
        .unwrap();
    assert_eq!(record.execution_count, 1);
    assert_eq!(record.success_count, 1);
    assert_eq!(record.total_row_count, 0);
}
#[test]
fn foreign_empty_cursor_control_remains_charged_until_drop() {
    let (db, governor) = fixture(2);
    let mut cursor = db
        .query_with_params_retained_node(
            QUERY,
            &BTreeMap::from([("key".into(), Value::Int(999))]),
            RetainedQueryOptions {
                adapter_metadata_bytes: 8192,
                ..Default::default()
            },
        )
        .unwrap();
    let before = governor.snapshot().admitted_memory_bytes;
    assert!(before >= 2 * 8192);
    assert!(cursor.next_node().unwrap().is_none());
    let completed = governor.snapshot().admitted_memory_bytes;
    assert!(completed >= 8192 && completed < before);
    cursor.close();
    assert_eq!(governor.snapshot().admitted_memory_bytes, completed);
    drop(cursor);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn foreign_metadata_is_admitted_and_failed_delivery_preserves_payload() {
    let (db, governor) = fixture(4);
    let mut cursor = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    let view = cursor.next_node().unwrap().unwrap();
    let before = governor.retained_result_snapshot();
    let retained = view.try_retain_with_metadata(8192).unwrap();
    let after = governor.retained_result_snapshot();
    assert_eq!(after.view_handles, before.view_handles + 1);
    assert!(after.retained_bytes >= before.retained_bytes + 8192);
    assert!(matches!(
        view.try_retain_with_metadata(usize::MAX),
        Err(RetainedQueryError::SizeOverflow)
    ));
    assert_eq!(
        governor.retained_result_snapshot().retained_bytes,
        after.retained_bytes
    );
    drop(retained);
    assert_eq!(
        governor.retained_result_snapshot().retained_bytes,
        before.retained_bytes
    );
    cursor.abort_delivery();
    assert_eq!(cursor.status(), RetainedQueryStatus::Failed);
    assert_eq!(view.status(), RetainedQueryStatus::Failed);
    assert!(matches!(
        cursor.next_node(),
        Err(RetainedQueryError::AdapterDelivery)
    ));
    assert!(view.field("text").unwrap().is_some());
    cursor.abort_delivery();
    drop((db, cursor, view));
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn observation_panic_never_completes_provisional_views() {
    #[derive(Debug)]
    struct PanickingSink;
    impl crate::telemetry::TelemetrySink for PanickingSink {
        fn record_query(&self, _: crate::telemetry::QueryTelemetry<'_>) {
            panic!("injected query observation panic");
        }
    }
    let (mut db, governor) = fixture(2);
    db.set_telemetry_sink(Some(Arc::new(PanickingSink)));
    let mut cursor = db
        .query_with_params_retained_node(QUERY, &params(), RetainedQueryOptions::default())
        .unwrap();
    let view = cursor.next_node().unwrap().unwrap();
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| { cursor.next_node() })).is_err()
    );
    assert_eq!(cursor.status(), RetainedQueryStatus::Failed);
    assert_eq!(view.status(), RetainedQueryStatus::Failed);
    assert!(matches!(
        cursor.next_node(),
        Err(RetainedQueryError::AdapterDelivery)
    ));
    assert!(view.field("text").unwrap().is_some());
    drop((db, cursor, view));
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}
#[test]
fn task_cancellation_is_sticky_before_delivery_and_at_empty_or_delivered_eof() {
    for (key, deliver) in [(37, false), (37, true), (999, false)] {
        let (db, governor) = fixture(4);
        let context = RuntimeTaskContext::default();
        let mut cursor = db
            .query_with_params_retained_node_context(
                QUERY,
                &BTreeMap::from([("key".into(), Value::Int(key))]),
                RetainedQueryOptions::default(),
                &context,
            )
            .unwrap();
        let view = deliver.then(|| cursor.next_node().unwrap().unwrap());
        let payload_address = view.as_ref().map(|view| {
            let Some(RetainedNodeField::Value(Value::String(text))) = view.field("text").unwrap()
            else {
                panic!("borrowed text");
            };
            text.as_ptr()
        });
        context.cancellation().cancel();
        let expected = RetainedQueryError::Stopped(RuntimeCancellationReason::Cancelled);
        for _ in 0..2 {
            assert_eq!(cursor.next_node().unwrap_err(), expected);
            assert_eq!(cursor.status(), RetainedQueryStatus::Failed);
        }
        cursor.close();
        assert_eq!(cursor.status(), RetainedQueryStatus::Failed);
        assert_eq!(cursor.profile().emitted_rows, usize::from(deliver));
        let digest = hawdb_query::QueryIdentity::new("cypher", QUERY);
        let record = db
            .statement_summary
            .borrow()
            .snapshot()
            .into_iter()
            .find(|record| record.digest == digest.query_digest())
            .unwrap();
        assert_eq!(record.execution_count, 1);
        assert_eq!(record.error_count, 1);
        assert_eq!(record.success_count, 0);
        drop(cursor);
        drop(context);
        drop(db);
        if let Some(view) = view.as_ref() {
            assert_eq!(view.status(), RetainedQueryStatus::Failed);
            let Some(RetainedNodeField::Value(Value::String(text))) = view.field("text").unwrap()
            else {
                panic!("borrowed text");
            };
            assert_eq!(text.as_ptr(), payload_address.unwrap());
            assert_eq!(text, "payload");
            assert!(governor.retained_result_snapshot().retained_bytes > 0);
        }
        drop(view);
        assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }
}

#[test]
fn expired_task_cannot_deliver_or_complete_an_open_cursor() {
    for (key, deliver) in [(37, false), (37, true), (999, false)] {
        let (db, governor) = fixture(4);
        let mut inner = db
            .query_with_params_retained_node(
                QUERY,
                &BTreeMap::from([("key".into(), Value::Int(key))]),
                RetainedQueryOptions::default(),
            )
            .unwrap();
        let view = deliver.then(|| inner.next_node().unwrap().unwrap());
        // Exercise the post-capture deadline transition without wall-clock
        // sleeps or relying on constructor timing on a loaded CI host.
        let context = RuntimeTaskContext::new(
            hawdb_core::RuntimeCancellationToken::new(),
            Some(hawdb_core::time::Instant::now()),
        );
        let mut cursor = RetainedNodeTaskCursor {
            cursor: inner,
            context: &context,
        };
        let expected = RetainedQueryError::Stopped(RuntimeCancellationReason::DeadlineExceeded);
        assert_eq!(cursor.next_node().unwrap_err(), expected);
        assert_eq!(cursor.next_node().unwrap_err(), expected);
        assert_eq!(cursor.status(), RetainedQueryStatus::Failed);
        if let Some(view) = view.as_ref() {
            assert_eq!(view.status(), RetainedQueryStatus::Failed);
            assert!(view.field("text").unwrap().is_some());
        }
        drop((cursor, view, db));
        assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }
}

#[test]
fn stopped_task_refuses_before_parsing_or_retained_admission() {
    for reason in [
        RuntimeCancellationReason::Cancelled,
        RuntimeCancellationReason::DeadlineExceeded,
    ] {
        let (db, governor) = fixture(4);
        let context = if reason == RuntimeCancellationReason::Cancelled {
            let context = RuntimeTaskContext::default();
            context.cancellation().cancel();
            context
        } else {
            RuntimeTaskContext::new(
                hawdb_core::RuntimeCancellationToken::new(),
                Some(hawdb_core::time::Instant::now()),
            )
        };
        let malformed = "MATCH (";
        assert!(query_runtime::parse_runtime_execution(malformed).is_err());
        for query in [QUERY, malformed] {
            let error = db
                .query_with_params_retained_node_context(
                    query,
                    &params(),
                    RetainedQueryOptions::default(),
                    &context,
                )
                .unwrap_err();
            assert_eq!(error, RetainedQueryError::Stopped(reason));
            assert!(db.retained_result_snapshot().is_none());
            assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        }
    }
}

#[test]
fn task_reservations_bound_all_retained_charges_and_never_widen_zero() {
    for (query_bytes, result_bytes) in [(0, 8192), (8192, 0), (1, 8192), (8192, 1)] {
        let (db, governor) = fixture(4);
        let context = RuntimeTaskContext::default().with_memory_reservation(
            hawdb_core::RuntimeMemoryReservation::new(query_bytes, result_bytes),
        );
        let error = db
            .query_with_params_retained_node_context(
                QUERY,
                &params(),
                RetainedQueryOptions::default(),
                &context,
            )
            .unwrap_err();
        assert_task_reservation_refusal(error, query_bytes, result_bytes);
        assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }
    let (db, governor) = fixture(4);
    let context = RuntimeTaskContext::default()
        .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(8192, 8192));
    let mut cursor = db
        .query_with_params_retained_node_context(
            QUERY,
            &params(),
            RetainedQueryOptions::default(),
            &context,
        )
        .unwrap();
    let view = cursor.next_node().unwrap().unwrap();
    assert!(cursor.profile().query_peak_bytes <= 8192);
    let retained_before = governor.retained_result_snapshot();
    assert_node_memory_budget_refusal(
        view.try_retain_with_metadata(8192).unwrap_err(),
        8192,
        hawdb_core::ResourceBudgetScope::Account,
        "RuntimeTaskContext.memory_reservation.result_bytes",
    );
    let retained_after = governor.retained_result_snapshot();
    assert_eq!(
        retained_after.retained_bytes,
        retained_before.retained_bytes
    );
    assert_eq!(retained_after.view_handles, retained_before.view_handles);
    assert!(cursor.next_node().unwrap().is_none());
    context.cancellation().cancel();
    assert!(cursor.next_node().unwrap().is_none());
    assert_eq!(cursor.status(), RetainedQueryStatus::Completed);
    assert_eq!(view.status(), RetainedQueryStatus::Completed);
    drop((cursor, view, db));
    assert_eq!(governor.retained_result_snapshot().retained_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}
