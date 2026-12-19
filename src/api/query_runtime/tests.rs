// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[cfg(feature = "tokio-runtime")]
#[test]
fn fast_scheduling_requires_a_proven_identity_point_read() {
    let point = PhysicalPlan::IndexNodeSeek {
        variable: "m".into(),
        label: "Memory".into(),
        property: "id".into(),
        value: Value::Int(1),
    };
    assert!(!is_bounded_point_read(&point));
    let identity = PhysicalPlan::NodeProjectionScanExec {
        variable: "m".into(),
        label: "Memory".into(),
        access: hawdb_plan_cypher::NodeProjectionAccess::IdSeek,
        required_properties: vec!["id".into()],
        predicate: Some(hawdb_plan_cypher::Predicate::IdEq {
            variable: "m".into(),
            value: Value::Int(1),
        }),
        items: vec![],
    };
    assert!(is_bounded_point_read(&identity));
    let sorted = PhysicalPlan::SortExec {
        items: Vec::new(),
        input: Box::new(identity),
    };
    assert!(!is_bounded_point_read(&sorted));
}

#[test]
fn plain_explain_uses_a_read_snapshot_without_executing_writes() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'existing'})").unwrap();
    let before_epoch = db.commit_epoch().unwrap();
    let before_stats = db.begin_read_transaction().unwrap().statistics();
    let publication = crate::api::PublishedConcurrentRead::capture(&db).unwrap();
    for statement in [
        "CREATE (:Memory {id: 'planned'})",
        "CREATE NODE TABLE Planned",
    ] {
        let query = format!("EXPLAIN {statement}");
        let request = QueryRequest::new(&query);
        let prepared = publication.prepare(request).unwrap();
        assert!(prepared.uses_read_snapshot());
        assert!(!prepared.admission().is_mutation);
        assert_eq!(prepared.admission().required_io_slots, 0);
        let mut read = publication
            .begin_read_transaction_with_context(&Default::default())
            .unwrap();
        let output = read
            .query_prepared_request(prepared, request)
            .unwrap()
            .output;
        assert_eq!(output.rows.len(), 1);
        assert!(matches!(&output.rows[0]["plan"], Value::String(plan) if !plan.is_empty()));
        assert!(executor::requires_write_access(
            &read.explain_query(statement).unwrap().physical_plan
        ));
        let analyze = format!("EXPLAIN ANALYZE {statement}");
        assert!(!publication
            .prepare(QueryRequest::new(&analyze))
            .unwrap()
            .uses_read_snapshot());
        assert!(read
            .query(&analyze)
            .unwrap_err()
            .to_string()
            .contains("EXPLAIN ANALYZE only supports read queries"));
        for limits in [
            QueryStreamOptions {
                max_rows: Some(0),
                max_payload_bytes: None,
            },
            QueryStreamOptions {
                max_rows: Some(1),
                max_payload_bytes: Some(0),
            },
        ] {
            assert!(read
                .query_request(request.with_output_limits(limits))
                .is_err());
        }
        assert_eq!(read.statistics(), before_stats);
    }
    assert_eq!(db.commit_epoch().unwrap(), before_epoch);
    assert_eq!(
        db.begin_read_transaction().unwrap().statistics(),
        before_stats
    );
    assert_eq!(
        db.query("MATCH (m:Memory) RETURN m.id AS id")
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[test]
fn snapshot_explain_preserves_captured_query_settings_and_statement_overrides() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'existing'})").unwrap();
    db.query("SET system.work_priority = 'background'").unwrap();
    db.query("SET system.work_class = 'import'").unwrap();
    db.query("SET system.estimated_operations = 8").unwrap();
    let direct = db.begin_read_transaction().unwrap();
    let publication = crate::api::PublishedConcurrentRead::capture(&db).unwrap();
    db.query("SET system.work_priority = 'foreground'").unwrap();
    db.query("SET system.work_class = 'query'").unwrap();
    db.query("SET system.estimated_operations = 1").unwrap();
    let fork = publication
        .begin_read_transaction_with_context(&Default::default())
        .unwrap();
    for mut read in [direct, fork] {
        let query = "MATCH (m:Memory) RETURN m.id AS id";
        let expected = WorkRequest::background(WorkClass::Import, 8);
        assert_eq!(read.explain_query(query).unwrap().work_request, expected);
        let output = read.query(&format!("EXPLAIN {query}")).unwrap();
        let Value::Map(work) = &output.rows[0]["work_request"] else {
            panic!("missing work request");
        };
        assert_eq!(work["priority"], Value::String("background".into()));
        assert_eq!(work["class"], Value::String("import".into()));
        assert_eq!(work["estimated_operations"], Value::Int(8));
        let hinted = read
            .explain_query(
                "CYPHER system.work_priority = 'foreground' system.estimated_operations = 3 \
             system.optimizer_search = 'direct_fallback' MATCH (m:Memory) RETURN m.id AS id",
            )
            .unwrap();
        assert_eq!(
            hinted.work_request,
            WorkRequest::foreground(WorkClass::Import, 3)
        );
        assert_eq!(hinted.trace.search_mode.as_str(), "direct_fallback");
        assert_eq!(read.explain_query(query).unwrap().work_request, expected);
    }
    assert_eq!(
        db.begin_read_transaction()
            .unwrap()
            .explain_query("MATCH (m:Memory) RETURN m.id AS id")
            .unwrap()
            .work_request,
        WorkRequest::foreground(WorkClass::Query, 1)
    );
}

#[test]
fn planning_cache_invalidation_does_not_reuse_an_in_flight_generation() {
    let db = Database::new();
    let planning = db.runtime_planning_snapshot().unwrap();
    let parameters = BTreeMap::new();
    let before = planning
        .prepare(
            "MATCH (m:Memory) RETURN m.id AS id".to_string(),
            &parameters,
        )
        .unwrap();
    db.runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow_mut()
        .invalidate();
    let after = planning
        .prepare(
            "MATCH (m:Memory) RETURN m.id AS id".to_string(),
            &parameters,
        )
        .unwrap();
    assert_ne!(before.optimizer_environment, after.optimizer_environment);
    assert_eq!(
        after.optimized.unwrap().plan_cache_lookup,
        PlanCacheLookup::Miss
    );
}

#[test]
fn mutation_preparation_reuses_data_changes_but_checks_configuration() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'initial'})").unwrap();
    let query = "CREATE (:Memory {id: 'new'})";
    let old = db.runtime_planning_snapshot().unwrap();
    let prepared = old.prepare(query.to_string(), &BTreeMap::new()).unwrap();
    assert!(db.accepts_prepared_query(&prepared).unwrap());
    db.query("CREATE (:Memory {id: 'other'})").unwrap();
    assert!(db.accepts_prepared_query(&prepared).unwrap());
    db.config.max_read_result_rows = Some(1);
    assert!(!db.accepts_prepared_query(&prepared).unwrap());
    let current = db.runtime_planning_snapshot().unwrap();
    let prepared = current
        .prepare(query.to_string(), &BTreeMap::new())
        .unwrap();
    assert!(db.accepts_prepared_query(&prepared).unwrap());
    db.system_variables.estimated_operations += 1;
    assert!(!db.accepts_prepared_query(&prepared).unwrap());
}

#[test]
fn prepared_execution_rejects_changed_configuration_and_request() {
    for changed_config in [false, true] {
        let mut db = Database::new();
        let text = "CREATE NODE TABLE Prepared";
        let prepared = db.prepare_runtime_request(QueryRequest::new(text)).unwrap();
        if changed_config {
            db.config.max_read_result_rows = Some(1);
        }
        let request = QueryRequest::new(if changed_config {
            text
        } else {
            "CREATE NODE TABLE Other"
        });
        let epoch = db.commit_epoch().unwrap();
        assert!(db
            .query_prepared_request(prepared, request)
            .unwrap_err()
            .to_string()
            .contains("prepare and admit again"));
        assert_eq!(db.commit_epoch().unwrap(), epoch);
    }
}

#[test]
fn prepared_query_identity_rejects_mismatched_transfer_and_records_current_text() {
    let db = Database::new_with_config(DatabaseConfig {
        slow_query_log_threshold_micros: 0,
        slow_query_log_capacity: 8,
        statement_summary_capacity: 8,
        ..DatabaseConfig::default()
    });
    let original = "MATCH (n:Memory) RETURN 1 AS value";
    let current = " match (n:Memory) return 2 as value; ";
    let original_identity = hawdb_query::QueryIdentity::new("cypher", original);
    let current_identity = hawdb_query::QueryIdentity::new("cypher", current);
    assert_eq!(
        original_identity.query_digest(),
        current_identity.query_digest()
    );
    assert_ne!(
        original_identity.query_text_hash(),
        current_identity.query_text_hash()
    );
    let mut prepared = db
        .prepare_runtime_request(QueryRequest::new(original))
        .unwrap();
    let error = db
        .validate_prepared_request(&prepared, QueryRequest::new(current))
        .unwrap_err();
    let identity = prepared.take_query_identity(current);
    assert!(identity.is_none());
    db.record_statement_execution(
        "cypher",
        current,
        prepared.statement_kind(),
        hawdb_core::time::Instant::now(),
        Err(&error),
        StatementExecutionContext {
            query_identity: identity.as_ref(),
            ..Default::default()
        },
    );
    let summary = db.statement_summary.borrow().snapshot();
    assert_eq!(summary.len(), 1);
    assert_eq!(summary[0].digest, current_identity.query_digest());
    assert_eq!(
        summary[0].sample_query_text_hash,
        current_identity.query_text_hash()
    );
    assert_eq!(summary[0].error_count, 1);
    assert_eq!(summary[0].success_count, 0);
    assert!(db.slow_query_log_snapshot().is_empty());
    assert_eq!(
        prepared.take_query_identity(original),
        Some(original_identity)
    );
    assert!(prepared.take_query_identity(original).is_none());
}

#[test]
fn mutation_preparation_rebinds_after_checkpoint_and_reopen() {
    use hawdb_storage::config::StorageResidencyMode;

    for mode in [
        StorageResidencyMode::Materialized,
        StorageResidencyMode::OutOfCore,
    ] {
        let path = std::env::temp_dir().join(format!(
            "hawdb-planning-durable-{}-{mode:?}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let config = DatabaseConfig {
            storage_residency_mode: mode,
            ..Default::default()
        };
        let mut db = Database::open_with_config(&path, config.clone()).unwrap();
        db.query("CREATE (:Memory {id: 'existing'})").unwrap();
        for id in ["checkpointed", "reopened"] {
            let planning = db.runtime_planning_snapshot().unwrap();
            let request_text = "CREATE (:Memory {id: $id})";
            let parameters = BTreeMap::from([("id".into(), Value::String(id.into()))]);
            let prepared = planning.prepare(request_text.into(), &parameters).unwrap();
            drop(planning);
            db.checkpoint().unwrap();
            // Physical generation replacement alone must not reject compatible
            // syntax. The fresh kernel workspace owns the actual write source.
            assert!(db.accepts_prepared_query(&prepared).unwrap(), "{mode:?}");
            db.query_prepared_request(
                prepared,
                QueryRequest::new(request_text).with_params(&parameters),
            )
            .unwrap();
            drop(db);
            db = Database::open_with_config(&path, config.clone()).unwrap();
        }
        assert_eq!(
            db.query("MATCH (m:Memory) RETURN m.id AS id")
                .unwrap()
                .rows
                .len(),
            3
        );
        drop(db);
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn planning_snapshot_reuses_the_database_template_cache() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'existing'})").unwrap();
    let query = "MATCH (m:Memory) WHERE m.id = $id RETURN m.id AS id";
    let parameters = BTreeMap::from([("id".to_string(), Value::String("existing".to_string()))]);
    let first = db
        .runtime_planning_snapshot()
        .unwrap()
        .prepare(query.to_string(), &parameters)
        .unwrap();
    assert_eq!(
        first.optimized.as_ref().unwrap().plan_cache_lookup,
        PlanCacheLookup::Miss
    );
    let second = db
        .runtime_planning_snapshot()
        .unwrap()
        .prepare(query.to_string(), &parameters)
        .unwrap();
    assert_eq!(
        second.optimized.as_ref().unwrap().plan_cache_lookup,
        PlanCacheLookup::Hit
    );
    let direct = db
        .prepare_runtime_query(query.to_string(), &parameters)
        .unwrap();
    assert_eq!(
        direct.optimized.as_ref().unwrap().plan_cache_lookup,
        PlanCacheLookup::Hit
    );
    assert_eq!(first.admission, second.admission);
    assert_eq!(second.admission, direct.admission);
}

#[test]
fn planning_snapshot_does_not_require_the_database_mutex() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'existing'})").unwrap();
    let db = Mutex::new(db);
    let planning = db.lock().unwrap().runtime_planning_snapshot().unwrap();
    let guard = db.lock().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let prepared =
            planning.prepare_request(QueryRequest::new("MATCH (m:Memory) RETURN m.id AS id"));
        sender
            .send(prepared.map(|prepared| prepared.admission.is_mutation))
            .unwrap();
    });
    // Keep the writer mutex held until the independent planner reports completion.
    let result = receiver.recv_timeout(std::time::Duration::from_secs(5));
    drop(guard);
    worker.join().unwrap();
    assert!(!result.unwrap().unwrap());
}

#[test]
fn planning_snapshots_keep_schema_keys_separate_and_release_reader_pins() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'existing'})").unwrap();
    let old = db.runtime_planning_snapshot().unwrap();
    assert_eq!(
        db.runtime
            .get()
            .unwrap()
            .reader_pins
            .lock()
            .unwrap()
            .active_views
            .len(),
        1
    );
    db.query("CREATE (:NewLabel {id: 'new'})").unwrap();
    let new = db.runtime_planning_snapshot().unwrap();
    assert_eq!(
        db.runtime
            .get()
            .unwrap()
            .reader_pins
            .lock()
            .unwrap()
            .active_views
            .len(),
        2
    );
    assert!(old.catalog.label_id("NewLabel").is_none());
    assert!(new.catalog.label_id("NewLabel").is_some());
    let query = "MATCH (m:Memory) RETURN m.id AS id";
    let parameters = BTreeMap::new();
    let old_prepared = old.prepare(query.to_string(), &parameters).unwrap();
    let new_prepared = new.prepare(query.to_string(), &parameters).unwrap();
    assert_ne!(
        old_prepared.optimizer_environment,
        new_prepared.optimizer_environment
    );
    assert_eq!(
        old_prepared.optimized.as_ref().unwrap().plan_cache_lookup,
        PlanCacheLookup::Miss
    );
    assert_eq!(
        new_prepared.optimized.as_ref().unwrap().plan_cache_lookup,
        PlanCacheLookup::Miss
    );
    // An older snapshot may populate the shared cache after a newer one.
    let old_again = old.prepare(query.to_string(), &parameters).unwrap();
    let old_warm = old.prepare(query.to_string(), &parameters).unwrap();
    let new_again = new.prepare(query.to_string(), &parameters).unwrap();
    let new_warm = new.prepare(query.to_string(), &parameters).unwrap();
    // Republishing different statistics advances the shared generation; it
    // must not alias a generation independently reused by another snapshot.
    assert_ne!(
        old_again.optimizer_environment,
        old_prepared.optimizer_environment
    );
    assert_ne!(
        new_again.optimizer_environment,
        new_prepared.optimizer_environment
    );
    assert_eq!(
        old_again.optimizer_environment,
        old_warm.optimizer_environment
    );
    assert_eq!(
        new_again.optimizer_environment,
        new_warm.optimizer_environment
    );
    assert_eq!(
        old_warm.optimized.as_ref().unwrap().plan_cache_lookup,
        PlanCacheLookup::Hit
    );
    assert_eq!(
        new_warm.optimized.as_ref().unwrap().plan_cache_lookup,
        PlanCacheLookup::Hit
    );
    drop(old);
    assert_eq!(
        db.runtime
            .get()
            .unwrap()
            .reader_pins
            .lock()
            .unwrap()
            .active_views
            .len(),
        1
    );
    drop(new);
    assert!(db
        .runtime
        .get()
        .unwrap()
        .reader_pins
        .lock()
        .unwrap()
        .active_views
        .is_empty());
}

#[test]
fn prepared_runtime_query_reuses_plan_across_data_changes_with_compatible_schema() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'existing'})").unwrap();
    let query = "MATCH (m:Memory) WHERE m.id = $id RETURN m.id AS id";
    let parameters = BTreeMap::from([("id".to_string(), Value::String("existing".to_string()))]);

    let (_, reusable) = db
        .prepare_runtime_query(query.to_string(), &parameters)
        .unwrap()
        .into_execution(
            &db.runtime.get().unwrap().catalog,
            &db.runtime.get().unwrap().store,
        );
    assert!(reusable.optimized.is_some());

    let reusable_after_data_change = db
        .prepare_runtime_query(query.to_string(), &parameters)
        .unwrap();
    db.query("CREATE (:Memory {id: 'newer'})").unwrap();
    let (_, reusable_after_data_change) = reusable_after_data_change.into_execution(
        &db.runtime.get().unwrap().catalog,
        &db.runtime.get().unwrap().store,
    );
    assert!(reusable_after_data_change.optimized.is_some());
}

#[test]
fn preparation_reuse_revalidates_execution_context_without_retaining_a_reader_pin() {
    let mut db = Database::new();
    db.query("CREATE (:Sample {id: 'first'})").unwrap();
    let query = "MATCH (n:Sample) RETURN n.id AS id ORDER BY id";
    let parameters = BTreeMap::new();
    let prepared = {
        let planning = db.runtime_planning_snapshot().unwrap();
        planning
            .prepare_request(QueryRequest::new(query).with_params(&parameters))
            .unwrap()
    };
    assert!(db
        .runtime
        .get()
        .unwrap()
        .reader_pins
        .lock()
        .unwrap()
        .active_views
        .is_empty());
    db.query("CREATE (:Sample {id: 'second'})").unwrap();
    let mut current = db.runtime_planning_snapshot().unwrap();
    assert!(current.accepts_prepared(&prepared));
    current.config.max_read_result_rows = Some(1);
    assert!(!current.accepts_prepared(&prepared));
    current.config = prepared.config.clone();
    current.system_variables.estimated_operations += 1;
    assert!(!current.accepts_prepared(&prepared));
    current.system_variables = prepared.system_variables.clone();
    current.branch_id = Some(hawdb_core::Uuid::nil());
    assert!(!current.accepts_prepared(&prepared));
    drop(current);
    let output = db
        .begin_read_transaction()
        .unwrap()
        .query_prepared_request(prepared, QueryRequest::new(query).with_params(&parameters))
        .unwrap()
        .output;
    assert_eq!(output.rows.len(), 2);

    let prepared = db
        .prepare_runtime_query(query.to_string(), &parameters)
        .unwrap();
    db.query("CREATE (:OtherLabel {id: 'schema-change'})")
        .unwrap();
    assert!(!db
        .runtime_planning_snapshot()
        .unwrap()
        .accepts_prepared(&prepared));
}

#[test]
fn explain_analyze_reserves_the_inner_plan_memory() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'explain-admission'})")
        .unwrap();
    let query = "MATCH (m:Memory) RETURN m.id AS id";
    let parameters = BTreeMap::new();

    let query_admission = db
        .prepare_runtime_query(query.to_string(), &parameters)
        .unwrap()
        .admission;
    let analyze_admission = db
        .prepare_runtime_query(format!("EXPLAIN ANALYZE {query}"), &parameters)
        .unwrap()
        .admission;
    let explain_admission = db
        .prepare_runtime_query(format!("EXPLAIN {query}"), &parameters)
        .unwrap()
        .admission;

    assert_eq!(
        analyze_admission.estimated_memory_bytes,
        query_admission.estimated_memory_bytes
    );
    assert_eq!(
        explain_admission.estimated_memory_bytes,
        CONTROL_STATEMENT_MEMORY_BYTES
    );
}

#[test]
fn prepared_runtime_query_executes_against_a_read_snapshot() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'prepared'})").unwrap();
    let query = "MATCH (m:Memory) WHERE m.id = $id RETURN m.id AS id";
    let parameters = BTreeMap::from([("id".to_string(), Value::String("prepared".to_string()))]);
    let prepared = db
        .prepare_runtime_query(query.to_string(), &parameters)
        .unwrap();
    let mut read = db.begin_read_transaction().unwrap();

    let output = read
        .query_prepared_request(prepared, QueryRequest::new(query).with_params(&parameters))
        .unwrap()
        .output;

    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("prepared".to_string()))
    );
}
