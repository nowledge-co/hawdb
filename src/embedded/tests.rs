// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
#[cfg(feature = "nowledge-integration")]
use crate::{GraphMode, ReadinessOptions, LIBRARY_READINESS_PROTOCOL};
use crate::{HawDBError, RuntimeCapability, Value};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

#[test]
fn embedded_handle_opens_database_and_writes_slow_query_log() {
    let root = TestDir::new("embedded-open");
    let db_path = root.join("graph");
    let slow_log_path = root.join("slow-query-log.jsonl");
    let mut engine = HawDBEmbedded::open_with_options(
        HawDBEmbeddedOpenOptions::new(&db_path).with_config(DatabaseConfig {
            slow_query_log_threshold_micros: 0,
            slow_query_log_capacity: 8,
            ..DatabaseConfig::default()
        }),
    )
    .unwrap();

    engine
        .database_mut()
        .query("CREATE (:Memory {id: 'm1', title: 'Embedded'})")
        .unwrap();
    let output = engine
        .database_mut()
        .query("MATCH (m:Memory {id: 'm1'}) RETURN m.title AS title")
        .unwrap();
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Embedded".to_string()))
    );

    engine.write_slow_query_log_jsonl(&slow_log_path).unwrap();

    let slow_log = std::fs::read_to_string(slow_log_path).unwrap();
    assert!(slow_log.contains("hawdb-slow-query-log-event-v1"));
    assert!(slow_log.contains("query_digest"));
    assert!(!slow_log.contains("MATCH"));
    assert!(!slow_log.contains("m1"));
}

#[cfg(feature = "nowledge-integration")]
#[test]
fn embedded_handle_opens_store() {
    let root = TestDir::new("embedded-nowledge-mem");
    let graph_path = root.join("graph");
    let (store, open_report) = HawDBEmbedded::open_embedded_store(
        EmbeddedStoreOpenOptions::graph_only(&graph_path, GraphMode::WritableCutover),
    )
    .unwrap();

    let readiness = store
        .library_readiness(&ReadinessOptions::default())
        .unwrap();

    assert_eq!(open_report.mode, GraphMode::WritableCutover);
    assert!(open_report.graph_configured);
    assert!(open_report.graph_opened);
    assert!(!open_report.search_projection_configured);
    assert!(!open_report.search_projection_opened);
    assert_eq!(readiness.protocol, LIBRARY_READINESS_PROTOCOL);
    assert_eq!(readiness.mode, GraphMode::WritableCutover);
    assert!(readiness.graph_open);
}

#[test]
fn mobile_profile_uses_bounded_defaults() {
    let options = HawDBEmbeddedOpenOptions::mobile("mobile.db");

    assert_eq!(
        options.deployment_profile,
        EmbeddedDeploymentProfile::MobileEmbedded
    );
    assert_eq!(options.config.max_read_result_rows, Some(512));
    assert_eq!(options.config.mutation_limits.max_operations.get(), 25_000);
    assert_eq!(
        options.config.relational_work_policy,
        crate::RelationalWorkPolicy::mobile_embedded()
    );
    assert_eq!(
        options
            .config
            .mutation_limits
            .max_result_payload_bytes
            .get(),
        8 * 1024 * 1024
    );
    assert_eq!(options.config.max_plan_cache_entries, Some(32));
    assert_eq!(
        options
            .config
            .adaptive_vector_backend_policy
            .flat_scan_memory_budget_bytes,
        4 * 1024 * 1024
    );
    assert_eq!(
        options.config.max_search_projection_change_log_entries,
        Some(512)
    );
    assert_eq!(
        options.config.max_search_projection_change_log_bytes,
        Some(8 * 1024 * 1024)
    );
    assert!(options.config.runtime_capabilities.full_text_search);
    assert!(options.config.runtime_capabilities.vector_search);
    assert!(!options.config.runtime_capabilities.graph_analytics);
    assert!(!options.config.runtime_capabilities.background_maintenance);
}

#[test]
fn in_memory_open_admits_queries_and_drops_data() {
    let mut engine = HawDBEmbedded::open_in_memory();

    assert!(engine.is_in_memory());
    assert!(engine.path().as_os_str().is_empty());
    engine.query_admitted("CREATE (:Memory {id: 1})").unwrap();
    let output = engine
        .query_admitted("MATCH (m:Memory) RETURN m.id AS id")
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    drop(engine);

    let mut reopened = HawDBEmbedded::open_in_memory();
    assert!(reopened
        .query_admitted("MATCH (m:Memory) RETURN m.id AS id")
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn in_memory_open_honors_database_config_budgets() {
    let mut engine = HawDBEmbedded::open_in_memory_with_config(DatabaseConfig {
        max_read_result_rows: Some(1),
        ..DatabaseConfig::default()
    });
    engine.query_admitted("CREATE (:Memory {id: 1})").unwrap();
    engine.query_admitted("CREATE (:Memory {id: 2})").unwrap();

    let error = engine
        .query_admitted("MATCH (m:Memory) RETURN m.id AS id")
        .unwrap_err();
    assert!(
        error.to_string().contains("max_read_result_rows"),
        "{error}"
    );
}

#[test]
fn transaction_commits_own_writes_and_rolls_back() {
    let mut engine = HawDBEmbedded::open_in_memory();
    engine.begin_transaction().unwrap();
    assert!(engine.begin_transaction().is_err());
    engine
        .transaction_query_with_params("CREATE (:Item {id: 1})", &BTreeMap::new())
        .unwrap();
    let own_write = engine
        .transaction_query_with_params("MATCH (i:Item) RETURN i.id AS id", &BTreeMap::new())
        .unwrap();
    assert_eq!(own_write.rows.len(), 1);
    assert!(engine
        .query_admitted("MATCH (i:Item) RETURN i.id AS id")
        .is_err());

    engine.commit_transaction().unwrap();
    let published = engine
        .query_admitted("MATCH (i:Item) RETURN i.id AS id")
        .unwrap();
    assert_eq!(published.rows.len(), 1);

    engine.begin_transaction().unwrap();
    engine
        .transaction_query_with_params("CREATE (:Item {id: 2})", &BTreeMap::new())
        .unwrap();
    engine.rollback_transaction().unwrap();
    let published = engine
        .query_admitted("MATCH (i:Item) RETURN i.id AS id")
        .unwrap();
    assert_eq!(published.rows.len(), 1);
}

fn affected_rows(result: &crate::SqlStatementResult) -> Option<usize> {
    result
        .mutation
        .as_ref()
        .map(|mutation| mutation.affected_rows)
}

fn assert_autocommit_sql_reports_affected_rows(engine: &mut HawDBEmbedded) {
    let database = engine.database_mut();
    let ddl = database
        .query_sql_with_result_and_params(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, qty BIGINT)",
            &[],
        )
        .unwrap();
    assert_eq!(affected_rows(&ddl), None);
    let inserted = database
        .query_sql_with_result_and_params(
            "INSERT INTO items (id, qty) VALUES ($1, 1), ($2, 2), ($3, 3)",
            &[Value::Int(1), Value::Int(2), Value::Int(3)],
        )
        .unwrap();
    assert_eq!(affected_rows(&inserted), Some(3));
    assert!(!inserted.mutation.as_ref().unwrap().provisional);
    assert!(inserted.output.rows.is_empty());
    let returning = database
        .query_sql_with_result_and_params(
            "INSERT INTO items (id, qty) VALUES ($1, 4) RETURNING id",
            &[Value::Int(4)],
        )
        .unwrap();
    assert_eq!(affected_rows(&returning), Some(1));
    assert_eq!(returning.output.rows.len(), 1);
    let updated = database
        .query_sql_with_result_and_params(
            "UPDATE items SET qty = qty + 10 WHERE qty >= $1",
            &[Value::Int(2)],
        )
        .unwrap();
    assert_eq!(affected_rows(&updated), Some(3));
    let unmatched = database
        .query_sql_with_result_and_params("UPDATE items SET qty = 0 WHERE id = 99", &[])
        .unwrap();
    assert_eq!(affected_rows(&unmatched), Some(0));
    let deleted = database
        .query_sql_with_result_and_params("DELETE FROM items WHERE id <= $1", &[Value::Int(2)])
        .unwrap();
    assert_eq!(affected_rows(&deleted), Some(2));
    let selected = database
        .query_sql_with_result_and_params("SELECT id FROM items", &[])
        .unwrap();
    assert_eq!(affected_rows(&selected), None);
    assert_eq!(selected.output.rows.len(), 2);
    // The output-only entry point is unchanged.
    assert!(database
        .query_sql_with_params("DELETE FROM items WHERE id = 3", &[])
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn autocommit_sql_reports_committed_affected_rows() {
    // Default limits commit count-only RowPage DML in one native pass.
    assert_autocommit_sql_reports_affected_rows(&mut HawDBEmbedded::open_in_memory());
    // A custom mutation ceiling validates every DML statement in a
    // transaction before publication instead.
    let mut config = DatabaseConfig::default();
    config.mutation_limits.max_affected_rows = NonZeroUsize::new(1_000).unwrap();
    assert_autocommit_sql_reports_affected_rows(&mut HawDBEmbedded::open_in_memory_with_config(
        config,
    ));
}

#[test]
fn transaction_sql_reports_provisional_affected_rows() {
    let mut engine = HawDBEmbedded::open_in_memory();
    engine
        .database_mut()
        .query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, qty BIGINT)")
        .unwrap();
    engine.begin_transaction().unwrap();
    let ddl = engine
        .transaction_query_sql_with_result_and_params(
            "CREATE TABLE other (id BIGINT PRIMARY KEY)",
            &[],
        )
        .unwrap();
    assert_eq!(affected_rows(&ddl), None);
    let inserted = engine
        .transaction_query_sql_with_result_and_params(
            "INSERT INTO items (id, qty) VALUES ($1, 1), ($2, 2), ($3, 3)",
            &[Value::Int(1), Value::Int(2), Value::Int(3)],
        )
        .unwrap();
    assert_eq!(affected_rows(&inserted), Some(3));
    assert!(inserted.mutation.as_ref().unwrap().provisional);
    let updated = engine
        .transaction_query_sql_with_result_and_params(
            "UPDATE items SET qty = 0 WHERE id >= $1",
            &[Value::Int(2)],
        )
        .unwrap();
    assert_eq!(affected_rows(&updated), Some(2));
    let deleted = engine
        .transaction_query_sql_with_result_and_params("DELETE FROM items WHERE id = 1", &[])
        .unwrap();
    assert_eq!(affected_rows(&deleted), Some(1));
    let selected = engine
        .transaction_query_sql_with_result_and_params("SELECT id FROM items", &[])
        .unwrap();
    assert_eq!(affected_rows(&selected), None);
    assert_eq!(selected.output.rows.len(), 2);
    engine.commit_transaction().unwrap();
    assert_eq!(
        engine
            .database_mut()
            .query_sql("SELECT id FROM items")
            .unwrap()
            .rows
            .len(),
        2
    );
}

/// The binding's two SQL paths, autocommit through `database_mut` and a
/// statement inside an open transaction, carry the relational refusal kind
/// with the surface, and so the text, each path has always reported.
#[test]
fn relational_refusals_carry_their_kind_on_both_sql_paths() {
    use crate::{RelationalErrorKind, RelationalErrorSurface};
    const INSERT: &str = "INSERT INTO items (id, name) VALUES ($1, $2)";
    let root = TestDir::new("embedded-relational-kind");
    for mut engine in [
        HawDBEmbedded::open_in_memory(),
        HawDBEmbedded::open(root.join("graph")).unwrap(),
    ] {
        let database = engine.database_mut();
        database
            .query_sql_with_params(
                "CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT NOT NULL)",
                &[],
            )
            .unwrap();
        database
            .query_sql_with_params(INSERT, &[Value::Int(1), Value::String("one".into())])
            .unwrap();
        for (parameters, kind) in [
            (
                [Value::Int(1), Value::String("again".into())],
                RelationalErrorKind::Constraint,
            ),
            (
                [Value::Int(2), Value::Null],
                RelationalErrorKind::Constraint,
            ),
            ([Value::Int(3), Value::Int(3)], RelationalErrorKind::Schema),
        ] {
            let autocommit = engine
                .database_mut()
                .query_sql_with_params(INSERT, &parameters)
                .unwrap_err();
            assert_eq!(
                autocommit.relational_error_kind(),
                Some(kind),
                "{autocommit:?}"
            );
            assert_eq!(
                autocommit.relational_error_surface(),
                Some(RelationalErrorSurface::Storage)
            );
            assert!(
                autocommit
                    .to_string()
                    .starts_with(&format!("storage error: {kind}: ")),
                "{autocommit}"
            );

            engine.begin_transaction().unwrap();
            let staged = engine
                .transaction_query_sql_with_params(INSERT, &parameters)
                .unwrap_err();
            engine.rollback_transaction().unwrap();
            assert_eq!(staged.relational_error_kind(), Some(kind), "{staged:?}");
            assert_eq!(
                staged.relational_error_surface(),
                Some(RelationalErrorSurface::Execution)
            );
            assert!(
                staged
                    .to_string()
                    .starts_with(&format!("execution error: {kind}: ")),
                "{staged}"
            );
        }
        // Other failures keep their variants and have no relational kind.
        let missing = engine
            .database_mut()
            .query_sql_with_params("SELECT id FROM missing", &[])
            .unwrap_err();
        assert!(matches!(missing, HawDBError::Semantic(_)), "{missing:?}");
        assert_eq!(missing.relational_error_kind(), None);
    }
}

/// Holds every CPU slot of `engine`'s governor, so the next admission is
/// refused as retryable `CpuSaturated` until the permit drops.
fn saturate_admission(engine: &HawDBEmbedded) -> hawdb_qos::RuntimePermit {
    let governor = engine.runtime_governor();
    governor
        .try_admit(
            hawdb_qos::RuntimeWorkRequest::new(
                hawdb_qos::RuntimeWorkPriority::Foreground,
                hawdb_qos::RuntimeWorkKind::Control,
            )
            .with_cpu_slots(governor.snapshot().limits.effective_cpu_slots.get()),
        )
        .unwrap()
}

fn assert_retryable_admission<T: fmt::Debug>(result: std::result::Result<T, EmbeddedQueryError>) {
    match result {
        Err(EmbeddedQueryError::Admission(error)) => {
            assert!(error.is_retryable(), "{error}");
            assert_eq!(error.code, hawdb_qos::RuntimeAdmissionCode::CpuSaturated);
        }
        other => panic!("expected a retryable admission refusal, got {other:?}"),
    }
}

fn assert_governor_idle(engine: &HawDBEmbedded) {
    let snapshot = engine.runtime_governor().snapshot();
    assert_eq!(snapshot.admissions, snapshot.completions);
    assert_eq!(snapshot.admitted_memory_bytes, 0);
    assert_eq!(snapshot.active_cpu_slots, 0);
}

fn sql(text: &str) -> crate::SqlQueryRequest<'_> {
    crate::SqlQueryRequest::new(text)
}

#[test]
fn admitted_autocommit_sql_is_refused_when_saturated_and_reports_affected_rows() {
    let mut engine = HawDBEmbedded::open_in_memory();
    let ddl = engine
        .query_sql_request_admitted_with_result(sql(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, qty BIGINT)",
        ))
        .unwrap();
    assert_eq!(affected_rows(&ddl), None);

    let busy = saturate_admission(&engine);
    assert_retryable_admission(
        engine.query_sql_request_admitted_with_result(sql(
            "INSERT INTO items (id, qty) VALUES (1, 1)",
        )),
    );
    assert_retryable_admission(
        engine.query_sql_request_admitted_with_result(sql("SELECT id FROM items")),
    );
    // A refusal precedes parsing: malformed text is refused, not rejected.
    assert_retryable_admission(engine.query_sql_request_admitted_with_result(sql("SELEC")));
    drop(busy);

    let parameters = [Value::Int(2), Value::Int(3)];
    let inserted = engine
        .query_sql_request_admitted_with_result(
            sql("INSERT INTO items (id, qty) VALUES ($1, 10), ($2, 20)").with_params(&parameters),
        )
        .unwrap();
    assert_eq!(affected_rows(&inserted), Some(2));
    assert!(!inserted.mutation.as_ref().unwrap().provisional);
    let updated = engine
        .query_sql_request_admitted_with_result(sql("UPDATE items SET qty = 0 WHERE id = 3"))
        .unwrap();
    assert_eq!(affected_rows(&updated), Some(1));
    let selected = engine
        .query_sql_request_admitted_with_result(sql("SELECT id FROM items ORDER BY id"))
        .unwrap();
    assert_eq!(affected_rows(&selected), None);
    // The refused INSERT of id 1 never ran.
    assert_eq!(
        selected
            .output
            .rows
            .iter()
            .map(|row| row["id"].clone())
            .collect::<Vec<_>>(),
        [Value::Int(2), Value::Int(3)]
    );
    assert_governor_idle(&engine);
}

#[test]
fn admitted_transaction_sql_is_refused_when_saturated_and_keeps_the_transaction() {
    let mut engine = HawDBEmbedded::open_in_memory();
    assert!(matches!(
        engine.transaction_query_sql_request_admitted_with_result(sql("SELECT 1")),
        Err(EmbeddedQueryError::Database(HawDBError::Execution(_)))
    ));
    engine
        .query_sql_request_admitted(sql(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, qty BIGINT)",
        ))
        .unwrap();
    engine.begin_transaction().unwrap();
    let first = engine
        .transaction_query_sql_request_admitted_with_result(sql(
            "INSERT INTO items (id, qty) VALUES (1, 1)",
        ))
        .unwrap();
    assert_eq!(affected_rows(&first), Some(1));
    assert!(first.mutation.as_ref().unwrap().provisional);

    let busy = saturate_admission(&engine);
    assert_retryable_admission(
        engine.transaction_query_sql_request_admitted_with_result(sql(
            "INSERT INTO items (id, qty) VALUES (2, 2)",
        )),
    );
    assert_retryable_admission(
        engine.transaction_query_sql_request_admitted_with_result(sql("SELECT id FROM items")),
    );
    drop(busy);

    // A stopped task is reported as such and stages nothing either.
    let cancellation = hawdb_core::RuntimeCancellationToken::new();
    cancellation.cancel();
    let cancelled = RuntimeTaskContext::without_deadline(cancellation);
    assert_eq!(
        engine
            .transaction_query_sql_request_admitted_with_result(
                sql("INSERT INTO items (id, qty) VALUES (3, 3)").with_task_context(&cancelled),
            )
            .unwrap_err(),
        EmbeddedQueryError::Stopped(RuntimeCancellationReason::Cancelled)
    );

    assert!(engine.transaction_active());
    let updated = engine
        .transaction_query_sql_request_admitted_with_result(sql(
            "UPDATE items SET qty = 5 WHERE id >= 0",
        ))
        .unwrap();
    // Only the admitted INSERT was staged.
    assert_eq!(affected_rows(&updated), Some(1));
    let selected = engine
        .transaction_query_sql_request_admitted(sql("SELECT id, qty FROM items"))
        .unwrap();
    assert_eq!(selected.rows.len(), 1);
    engine.commit_transaction().unwrap();
    let published = engine
        .query_sql_request_admitted(sql("SELECT id, qty FROM items"))
        .unwrap();
    assert_eq!(published.rows.len(), 1);
    assert_eq!(published.rows[0]["qty"], Value::Int(5));
    assert_governor_idle(&engine);
}

#[test]
fn admitted_sql_result_budget_follows_the_governor_and_names_the_read_ceiling() {
    // About 20 MB of payload: over the 16 MiB shared-host default result
    // budget, under a 24 MiB ceiling the host aligned the governor with.
    const CEILING: usize = 24 * 1024 * 1024;
    let config = DatabaseConfig {
        max_read_result_payload_bytes: Some(CEILING),
        ..DatabaseConfig::default()
    };
    let mut governor = RuntimeGovernorConfig::shared_host();
    governor.result_budget_bytes = CEILING as u64;
    let mut engine =
        HawDBEmbedded::open_in_memory_with_runtime_governor_config(config, Some(governor));
    assert_eq!(engine.admitted_result_budget_bytes(), CEILING as u64);
    engine
        .query_sql_request_admitted(sql("CREATE TABLE big (id BIGINT PRIMARY KEY, v TEXT)"))
        .unwrap();
    let value = Value::String("x".repeat(100_000));
    for batch in 0..4 {
        engine.begin_transaction().unwrap();
        for id in 0..50 {
            let parameters = [Value::Int(batch * 50 + id), value.clone()];
            engine
                .transaction_query_sql_request_admitted(
                    sql("INSERT INTO big (id, v) VALUES ($1, $2)").with_params(&parameters),
                )
                .unwrap();
        }
        engine.commit_transaction().unwrap();
    }
    const WITHIN: &str = "SELECT id, v FROM big";
    const BEYOND: &str = "SELECT id, v, v AS w FROM big";
    let assert_ceiling = |result: std::result::Result<QueryOutput, EmbeddedQueryError>| match result
    {
        Err(EmbeddedQueryError::Database(HawDBError::ReadBudgetExceeded(budget))) => {
            assert_eq!(budget.resource, crate::ReadBudgetResource::PayloadBytes);
            assert_eq!(budget.limit, CEILING);
            assert_eq!(
                budget.resource.budget_option(),
                "max_read_result_payload_bytes"
            );
        }
        other => panic!("expected the read payload ceiling, got {other:?}"),
    };
    assert_eq!(
        engine
            .query_sql_request_admitted(sql(WITHIN))
            .unwrap()
            .rows
            .len(),
        200
    );
    assert_ceiling(engine.query_sql_request_admitted(sql(BEYOND)));
    engine.begin_transaction().unwrap();
    assert_eq!(
        engine
            .transaction_query_sql_request_admitted(sql(WITHIN))
            .unwrap()
            .rows
            .len(),
        200
    );
    assert_ceiling(engine.transaction_query_sql_request_admitted(sql(BEYOND)));
    engine.rollback_transaction().unwrap();
    assert_governor_idle(&engine);
}

#[test]
fn admitted_branch_catalog_sql_does_not_wait_for_a_busy_runtime() {
    let root = TestDir::new("embedded-admitted-branch-catalog");
    let path = root.join("graph");
    let mut writer = HawDBEmbedded::open(&path).unwrap();
    writer
        .query_admitted("CREATE (:Memory {id: 'kept'})")
        .unwrap();
    let mut reader = HawDBEmbedded::open(&path).unwrap();
    // The writer holds the runtime, so the reader's runtime stays deferred.
    assert!(reader
        .query_admitted("MATCH (m:Memory) RETURN m.id")
        .is_err());
    let catalog = reader
        .query_sql_request_admitted(sql("SHOW BRANCHES LIMIT 1"))
        .unwrap();
    assert_eq!(catalog.rows.len(), 1);
    drop(writer);
    assert_eq!(
        reader
            .query_sql_request_admitted(sql("SHOW BRANCHES LIMIT 1"))
            .unwrap(),
        catalog
    );
}

fn statement_summary(
    engine: &mut HawDBEmbedded,
    query_text: &str,
) -> Option<(String, i64, i64, i64, i64)> {
    let parameters = [Value::String(query_text.into())];
    let output = engine
        .database_mut()
        .query_sql_with_params(
            "SELECT statement_kind, execution_count, success_count, error_count, \
             total_row_count FROM system.statement_summary \
             WHERE query_language = 'sql' AND query_text = $1",
            &parameters,
        )
        .unwrap();
    assert!(output.rows.len() <= 1, "{output:?}");
    output.rows.first().map(|row| {
        let int = |name: &str| match &row[name] {
            Value::Int(value) => *value,
            other => panic!("{name}: {other:?}"),
        };
        let Value::String(kind) = &row["statement_kind"] else {
            panic!("{row:?}");
        };
        (
            kind.clone(),
            int("execution_count"),
            int("success_count"),
            int("error_count"),
            int("total_row_count"),
        )
    })
}

#[test]
fn transaction_and_admitted_sql_are_recorded_like_autocommit_sql() {
    const INSERT: &str = "INSERT INTO items (id, qty) VALUES ($1, $2)";
    const TX_SELECT: &str = "SELECT id FROM items WHERE qty >= 0";
    const ADMITTED_SELECT: &str = "SELECT id, qty FROM items";
    let mut engine = HawDBEmbedded::open_in_memory_with_config(DatabaseConfig {
        slow_query_log_threshold_micros: 0,
        slow_query_log_capacity: 64,
        statement_summary_capacity: 64,
        ..DatabaseConfig::default()
    });
    engine
        .database_mut()
        .query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, qty BIGINT)")
        .unwrap();
    let slow_before = engine.database().slow_query_log_snapshot().len();

    engine.begin_transaction().unwrap();
    engine
        .transaction_query_sql_with_params(INSERT, &[Value::Int(1), Value::Int(1)])
        .unwrap();
    engine
        .transaction_query_sql_request_admitted(
            sql(INSERT).with_params(&[Value::Int(2), Value::Int(2)]),
        )
        .unwrap();
    // A refused statement is counted as an error, not as a success.
    engine
        .transaction_query_sql_with_params(INSERT, &[Value::Int(1), Value::Int(9)])
        .unwrap_err();
    let staged = engine
        .transaction_query_sql_request_admitted(sql(TX_SELECT))
        .unwrap();
    assert_eq!(staged.rows.len(), 2);
    // Unparsable text is not recorded, as in autocommit.
    engine
        .transaction_query_sql_with_params("SELEC", &[])
        .unwrap_err();
    engine.commit_transaction().unwrap();

    let admitted = engine
        .query_sql_request_admitted(sql(ADMITTED_SELECT))
        .unwrap();
    assert_eq!(admitted.rows.len(), 2);

    assert_eq!(
        statement_summary(&mut engine, INSERT),
        Some(("insert".into(), 3, 2, 1, 0))
    );
    assert_eq!(
        statement_summary(&mut engine, TX_SELECT),
        Some(("select".into(), 1, 1, 0, 2))
    );
    assert_eq!(
        statement_summary(&mut engine, ADMITTED_SELECT),
        Some(("select".into(), 1, 1, 0, 2))
    );
    assert_eq!(statement_summary(&mut engine, "SELEC"), None);
    // With a zero threshold every successful statement is slow: two
    // INSERTs and two SELECTs, plus the summary reads above.
    let slow = engine.database().slow_query_log_snapshot();
    let recorded = &slow[slow_before..];
    let count = |kind: &str| {
        recorded
            .iter()
            .filter(|record| record.query_language == "sql" && record.statement_kind == kind)
            .count()
    };
    assert_eq!(count("insert"), 2, "{recorded:?}");
    assert!(count("select") >= 2, "{recorded:?}");
    assert!(recorded.iter().all(|record| record.success));
}

#[test]
fn transaction_sql_fails_closed_on_a_poisoned_handle() {
    let mut engine = HawDBEmbedded::open_in_memory();
    engine
        .database_mut()
        .query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, qty BIGINT)")
        .unwrap();
    engine.begin_transaction().unwrap();
    engine
        .transaction_query_sql_with_params("INSERT INTO items (id, qty) VALUES (1, 1)", &[])
        .unwrap();
    engine.database().poison_storage_handle_for_test();
    assert!(engine.database().storage_handle_poisoned().unwrap());
    let poisoned = |error: &HawDBError| matches!(error, HawDBError::Storage(message) if message.contains("poisoned"));
    let read = engine
        .transaction_query_sql_with_params("SELECT id FROM items", &[])
        .unwrap_err();
    assert!(poisoned(&read), "{read:?}");
    let write = engine
        .transaction_query_sql_with_params("INSERT INTO items (id, qty) VALUES (2, 2)", &[])
        .unwrap_err();
    assert!(poisoned(&write), "{write:?}");
    match engine.transaction_query_sql_request_admitted(sql("SELECT id FROM items")) {
        Err(EmbeddedQueryError::Database(error)) => assert!(poisoned(&error), "{error:?}"),
        other => panic!("expected the poisoned handle, got {other:?}"),
    }
    engine.rollback_transaction().unwrap();
    let autocommit = engine
        .query_sql_request_admitted(sql("SELECT id FROM items"))
        .unwrap_err();
    assert!(
        matches!(&autocommit, EmbeddedQueryError::Database(error) if poisoned(error)),
        "{autocommit:?}"
    );
}

#[test]
fn read_transaction_rejects_writes() {
    let mut engine = HawDBEmbedded::open_in_memory();
    engine.query_admitted("CREATE (:Item {id: 1})").unwrap();

    let mut read = engine.begin_read_transaction().unwrap();
    let output = read.query("MATCH (i:Item) RETURN i.id AS id").unwrap();
    assert_eq!(output.rows.len(), 1);
    assert!(read.query("CREATE (:Item {id: 2})").is_err());
}

#[cfg(feature = "nowledge-integration")]
#[test]
fn query_path_readiness_rejects_raw_database_access() {
    let raw = HawDBEmbedded::raw_database_query_path_readiness();

    assert_eq!(raw.protocol, EMBEDDED_QUERY_PATH_READINESS_PROTOCOL);
    assert_eq!(raw.entrypoint, EmbeddedQueryEntrypoint::RawDatabase);
    assert!(!raw.admission_safe);
    assert!(raw.blockers.contains(&"runtime_governor_not_enforced"));
    assert!(raw
        .blockers
        .contains(&"host_equivalent_governor_not_proven"));
}

#[test]
fn admitted_sync_queries_hold_runtime_governor_permits() {
    let root = TestDir::new("embedded-admitted-query");
    let mut engine = HawDBEmbedded::open(root.join("graph")).unwrap();

    engine
        .query_admitted("CREATE (:Memory {id: 'admitted'})")
        .unwrap();
    let output = engine
        .query_admitted("MATCH (m:Memory) RETURN m.id AS id")
        .unwrap();

    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("admitted".to_string()))
    );
    let snapshot = engine.runtime_governor().snapshot();
    // Each query has a planning phase and an execution phase.
    assert_eq!(snapshot.admissions, 4);
    assert_eq!(snapshot.completions, 4);
    assert_eq!(snapshot.admitted_memory_bytes, 0);
    #[cfg(feature = "nowledge-integration")]
    assert!(engine.admitted_query_path_readiness().admission_safe);
}

#[test]
fn admitted_owned_reads_preserve_output_limits_and_release_permits() {
    // The admitted payload cap also bounds physical result capacity.
    // Repeated names reach logical refusal before the last row is retained;
    // successful collection needs room for physical ownership overhead too.
    let payload_column = "c".repeat(2048);
    let payload_boundary = 4 * (payload_column.len() + 8);
    for (row_limit, payload_limit, should_succeed, resource) in [
        (Some(1), None, false, hawdb_core::ReadBudgetResource::Rows),
        (Some(2), None, true, hawdb_core::ReadBudgetResource::Rows),
        (
            None,
            Some(payload_boundary - 1),
            false,
            hawdb_core::ReadBudgetResource::PayloadBytes,
        ),
        (
            None,
            Some(payload_boundary * 4),
            true,
            hawdb_core::ReadBudgetResource::PayloadBytes,
        ),
    ] {
        let mut engine = HawDBEmbedded::open_in_memory_with_config(DatabaseConfig {
            max_read_result_rows: row_limit,
            max_read_result_payload_bytes: payload_limit,
            ..DatabaseConfig::default()
        });
        let row_count = if payload_limit.is_some() { 4 } else { 2 };
        let column = if payload_limit.is_some() {
            payload_column.as_str()
        } else {
            "id"
        };
        for id in 1..=row_count {
            engine
                .database_mut()
                .query_with_params(
                    "CREATE (:Item {id: $id})",
                    &BTreeMap::from([("id".into(), Value::Int(id))]),
                )
                .unwrap();
        }
        let result = engine.query_admitted(&format!(
            "MATCH (n:Item) RETURN n.id AS {column} ORDER BY {column}"
        ));
        if should_succeed {
            let output = result.unwrap();
            assert_eq!(output.rows.len(), row_count as usize);
            for (index, row) in output.rows.iter().enumerate() {
                assert_eq!(row.get(column), Some(&Value::Int(index as i64 + 1)));
            }
        } else {
            let error = match result {
                Err(EmbeddedQueryError::Database(HawDBError::ReadBudgetExceeded(error))) => error,
                actual => panic!("expected a typed output budget refusal, got {actual:?}"),
            };
            assert_eq!(error.resource, resource);
            assert_eq!(error.limit, row_limit.or(payload_limit).unwrap());
        }
        let retry = engine
            .query_with_params_admitted(
                "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id",
                &BTreeMap::from([("id".into(), Value::Int(2))]),
            )
            .unwrap();
        assert_eq!(retry.rows.len(), 1);
        assert_eq!(retry.rows[0].get("id"), Some(&Value::Int(2)));
        let governor = engine.runtime_governor().snapshot();
        assert_eq!(governor.admissions, governor.completions);
        assert_eq!(governor.admitted_memory_bytes, 0);
        assert_eq!(governor.active_cpu_slots, 0);
    }
    for payload_limit in [19, 20] {
        let mut engine = HawDBEmbedded::open_in_memory_with_config(DatabaseConfig {
            max_read_result_payload_bytes: Some(payload_limit),
            ..DatabaseConfig::default()
        });
        engine
            .database_mut()
            .query("CREATE (:Item {id: 1})")
            .unwrap();
        let error = engine
            .query_admitted("MATCH (n:Item) RETURN n.id AS id")
            .unwrap_err();
        let EmbeddedQueryError::Database(HawDBError::ResourceBudgetExceeded(cause)) = &error else {
            panic!("expected a typed result-memory refusal, got {error:?}");
        };
        assert_eq!(cause.resource, crate::ResourceBudgetKind::MemoryBytes);
        assert_eq!(cause.scope, crate::ResourceBudgetScope::Account);
        assert_eq!(cause.owner, "query result");
        assert_eq!(
            cause.memory_class,
            Some(hawdb_core::MemoryClass::ResultMaterialization)
        );
        assert_eq!(cause.budget, payload_limit as u64);
        assert_eq!(
            cause.budget_option,
            hawdb_core::ResourceBudgetOption::RuntimeTaskContextMemoryReservationResultBytes
        );
        assert!(cause.requested > cause.budget.saturating_sub(cause.used));
        assert!(error.to_string().contains("result_materialization"));
        let governor = engine.runtime_governor().snapshot();
        assert_eq!(governor.admissions, governor.completions);
        assert_eq!(governor.admitted_memory_bytes, 0);
        assert_eq!(governor.active_cpu_slots, 0);
    }
}

#[test]
fn simple_scan_projection_borrows_input_and_preserves_owned_values() {
    let mut engine = HawDBEmbedded::open_in_memory();
    let nested = Value::Map(BTreeMap::from([(
        "entries".into(),
        Value::List(vec![Value::Int(7), Value::Null, Value::Bool(true)]),
    )]));
    for id in [1, 2] {
        engine
            .database_mut()
            .query_with_params(
                "CREATE (:Item {id: $id, title: $title, nested: $nested})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("title".into(), Value::String(format!("item-{id}\0"))),
                    ("nested".into(), nested.clone()),
                ]),
            )
            .unwrap();
    }
    let mut read = engine.database().begin_read_transaction().unwrap();
    let output = read.query_with_params_bounded_profile(
        "MATCH (n:Item) RETURN n.id AS id, n.title AS title, n.nested AS nested, n.optional AS optional, id(n) AS node_id, 1 AS constant ORDER BY id",
        &BTreeMap::new(),
        None,
    ).unwrap();
    assert_eq!(
        output
            .execution_profile
            .pipeline_memory_report
            .borrowed_node_projection_rows,
        2
    );
    assert_eq!(output.output.rows.len(), 2);
    for (ordinal, id) in [1, 2].into_iter().enumerate() {
        let row = &output.output.rows[ordinal];
        assert_eq!(row.get("id"), Some(&Value::Int(id)));
        assert_eq!(
            row.get("title"),
            Some(&Value::String(format!("item-{id}\0")))
        );
        assert_eq!(row.get("nested"), Some(&nested));
        assert_eq!(row.get("optional"), Some(&Value::Null));
        assert_eq!(row.get("node_id"), Some(&Value::Int(ordinal as i64)));
        assert_eq!(row.get("constant"), Some(&Value::Int(1)));
    }
    let fallback = read
        .query_with_params_bounded_profile(
            "MATCH (n:Item) RETURN n.title AS title, n.id + 1 AS next_id ORDER BY next_id",
            &BTreeMap::new(),
            None,
        )
        .unwrap();
    assert_eq!(
        fallback
            .execution_profile
            .pipeline_memory_report
            .borrowed_node_projection_rows,
        0
    );
    assert_eq!(fallback.output.rows[0].get("next_id"), Some(&Value::Int(2)));
    assert_eq!(fallback.output.rows[1].get("next_id"), Some(&Value::Int(3)));
}

#[test]
fn admitted_sync_point_reads_share_cache_and_rebind_parameters() {
    let mut engine = HawDBEmbedded::open_in_memory();
    engine.query_admitted("CREATE INDEX ON :Item(id)").unwrap();
    for id in 0..20 {
        engine
            .query_with_params_admitted(
                "CREATE (:Item {id: $id, score: $score})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("score".into(), Value::Int(id * 3)),
                ]),
            )
            .unwrap();
    }
    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id, n.score AS score";
    let before = engine.database().plan_cache_stats().unwrap();
    for (iteration, id) in [5, 17, 3].into_iter().enumerate() {
        let output = engine
            .query_with_params_admitted(query, &BTreeMap::from([("id".into(), Value::Int(id))]))
            .unwrap();
        assert_eq!(output.rows.len(), 1);
        assert_eq!(output.rows[0].get("id"), Some(&Value::Int(id)));
        assert_eq!(output.rows[0].get("score"), Some(&Value::Int(id * 3)));
        let cache = engine.database().plan_cache_stats().unwrap();
        assert_eq!(cache.misses, before.misses + 1);
        assert_eq!(cache.hits, before.hits + iteration as u64);
    }

    let mut old = engine
        .database()
        .begin_read_transaction_with_shared_plan_cache()
        .unwrap();
    engine
        .query_admitted("CREATE (:Item {id: 31, score: 93})")
        .unwrap();
    let parameters = BTreeMap::from([("id".into(), Value::Int(31))]);
    let output = engine
        .query_with_params_admitted(query, &parameters)
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(output.rows[0].get("score"), Some(&Value::Int(93)));
    assert!(old
        .query_with_params(query, &parameters)
        .unwrap()
        .rows
        .is_empty());

    engine
        .query_admitted("CREATE INDEX ON :Item(score)")
        .unwrap();
    let before_schema_read = engine.database().plan_cache_stats().unwrap();
    let output = engine
        .query_with_params_admitted(query, &parameters)
        .unwrap();
    assert_eq!(output.rows[0].get("score"), Some(&Value::Int(93)));
    let after_schema_read = engine.database().plan_cache_stats().unwrap();
    assert_eq!(after_schema_read.misses, before_schema_read.misses + 1);
    assert_eq!(after_schema_read.hits, before_schema_read.hits);
    let old_output = old
        .query_with_params(query, &BTreeMap::from([("id".into(), Value::Int(5))]))
        .unwrap();
    assert_eq!(old_output.rows[0].get("score"), Some(&Value::Int(15)));

    let governor = engine.runtime_governor().snapshot();
    assert_eq!(governor.admissions, governor.completions);
    assert_eq!(governor.admitted_memory_bytes, 0);
    assert_eq!(governor.active_cpu_slots, 0);
}

#[test]
fn admitted_sync_point_reads_honor_disabled_cache_and_parameter_errors() {
    let mut engine = HawDBEmbedded::open_in_memory_with_config(DatabaseConfig {
        max_plan_cache_entries: Some(0),
        ..DatabaseConfig::default()
    });
    engine.query_admitted("CREATE (:Item {id: 1})").unwrap();
    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id";
    let before = engine.database().plan_cache_stats().unwrap();
    let output = engine
        .query_with_params_admitted(query, &BTreeMap::from([("id".into(), Value::Int(1))]))
        .unwrap();
    assert_eq!(output.rows[0].get("id"), Some(&Value::Int(1)));
    let cache = engine.database().plan_cache_stats().unwrap();
    assert_eq!(cache.entries, 0);
    assert_eq!(cache.disabled_misses, before.disabled_misses + 1);
    assert!(matches!(
        engine.query_with_params_admitted(query, &BTreeMap::new()),
        Err(EmbeddedQueryError::Database(_))
    ));
    let governor = engine.runtime_governor().snapshot();
    assert_eq!(governor.admissions, governor.completions);
    assert_eq!(governor.admitted_memory_bytes, 0);
    assert_eq!(governor.active_cpu_slots, 0);
}

#[test]
fn admitted_sync_cache_observes_index_cost_class_changes() {
    let mut engine = HawDBEmbedded::open_in_memory();
    engine.query_admitted("CREATE INDEX ON :Item(id)").unwrap();
    for id in 0..8 {
        engine
            .query_with_params_admitted(
                "CREATE (:Item {id: $id})",
                &BTreeMap::from([("id".into(), Value::Int(id))]),
            )
            .unwrap();
    }
    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id";
    let parameters = BTreeMap::from([("id".into(), Value::Int(3))]);
    engine
        .query_with_params_admitted(query, &parameters)
        .unwrap();
    let before_growth = engine.database().plan_cache_stats().unwrap();
    engine.query_admitted("CREATE (:Item {id: 8})").unwrap();
    let output = engine
        .query_with_params_admitted(query, &parameters)
        .unwrap();
    assert_eq!(output.rows[0].get("id"), Some(&Value::Int(3)));
    let after_growth = engine.database().plan_cache_stats().unwrap();
    assert_eq!(after_growth.misses, before_growth.misses + 1);
    assert_eq!(after_growth.hits, before_growth.hits);
    let governor = engine.runtime_governor().snapshot();
    assert_eq!(governor.admissions, governor.completions);
    assert_eq!(governor.admitted_memory_bytes, 0);
}

#[test]
fn admitted_sync_queries_do_not_cache_current_timestamps() {
    let mut engine = HawDBEmbedded::open_in_memory();
    engine.query_admitted("CREATE (:Item {id: 1})").unwrap();
    let before = engine.database().plan_cache_stats().unwrap();
    for _ in 0..3 {
        let output = engine
            .query_admitted(
                "MATCH (n:Item) RETURN CASE WHEN true THEN CURRENT_TIMESTAMP() ELSE 0 END AS now",
            )
            .unwrap();
        assert!(matches!(output.rows[0].get("now"), Some(Value::Int(value)) if *value > 0));
    }
    let after = engine.database().plan_cache_stats().unwrap();
    assert_eq!(after.entries, before.entries);
    assert_eq!(after.bypasses, before.bypasses + 3);
    let governor = engine.runtime_governor().snapshot();
    assert_eq!(governor.admissions, governor.completions);
    assert_eq!(governor.admitted_memory_bytes, 0);
}

#[test]
fn sync_queries_rebuild_preparation_when_only_execution_fits() {
    for sql in [false, true] {
        let mut engine = HawDBEmbedded::open_in_memory_with_config(DatabaseConfig {
            max_read_result_payload_bytes: Some(4096),
            ..DatabaseConfig::default()
        });
        engine
            .database_mut()
            .query("CREATE (:Item {value: 7})")
            .unwrap();
        engine
            .database_mut()
            .query_sql("CREATE TABLE rows (id BIGINT PRIMARY KEY)")
            .unwrap();
        engine
            .database_mut()
            .query_sql("INSERT INTO rows (id) VALUES (7)")
            .unwrap();
        let cypher = "MATCH (n:Item) RETURN n.value AS value";
        let sql_text = "SELECT id AS value FROM rows";
        let request = if sql {
            engine
                .database
                .runtime_sql_planning_snapshot()
                .prepare(sql_text)
                .unwrap()
                .work_request(engine.admitted_result_budget_bytes())
        } else {
            engine
                .database
                .prepare_runtime_request(crate::QueryRequest::new(cypher))
                .unwrap()
                .admission()
                .runtime_work_request_for_snapshot(
                    engine.admitted_result_budget_bytes(),
                    engine.runtime_governor.snapshot(),
                )
        };
        let capacity = request.memory_bytes.max(1024 * 1024) + request.result_bytes;
        engine.runtime_governor = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(capacity),
                ..RuntimeGovernorConfig::shared_host()
            },
            engine.runtime_governor.snapshot().resources,
            hawdb_qos::IoConcurrencyBudget::new(2, 1),
        );
        engine
            .database
            .set_runtime_governor(engine.runtime_governor.clone());
        let output = if sql {
            engine.query_sql_request_admitted(crate::SqlQueryRequest::new(sql_text))
        } else {
            engine.query_admitted(cypher)
        }
        .unwrap();
        assert_eq!(output.rows[0]["value"], Value::Int(7));
        assert_eq!(engine.runtime_governor.snapshot().admitted_memory_bytes, 0);
        assert_eq!(engine.runtime_governor.snapshot().active_cpu_slots, 0);
    }
}

#[test]
fn saturated_sync_admission_rejects_before_parsing() {
    let root = TestDir::new("embedded-planning-gate");
    let mut engine = HawDBEmbedded::open(root.join("graph")).unwrap();
    let governor = engine.runtime_governor().clone();
    let busy = governor
        .try_admit(
            hawdb_qos::RuntimeWorkRequest::new(
                hawdb_qos::RuntimeWorkPriority::Foreground,
                hawdb_qos::RuntimeWorkKind::Control,
            )
            .with_cpu_slots(governor.snapshot().limits.effective_cpu_slots.get()),
        )
        .unwrap();
    let malformed = "MATCH (";
    assert!(matches!(
        engine.query_admitted(malformed),
        Err(EmbeddedQueryError::Admission(_))
    ));
    drop(busy);
    assert!(matches!(
        engine.query_admitted(malformed),
        Err(EmbeddedQueryError::Database(_))
    ));
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.admitted_memory_bytes, 0);
    assert_eq!(snapshot.active_cpu_slots, 0);
    assert_eq!(snapshot.admissions, snapshot.completions);
}

#[test]
fn admitted_sync_query_rejects_before_mutation_when_memory_is_unavailable() {
    let root = TestDir::new("embedded-admission-reject");
    let governor = RuntimeGovernorConfig {
        memory_budget_bytes: Some(1),
        ..RuntimeGovernorConfig::default()
    };
    let mut engine = HawDBEmbedded::open_with_options(
        HawDBEmbeddedOpenOptions::new(root.join("graph")).with_runtime_governor_config(governor),
    )
    .unwrap();

    let error = engine
        .query_admitted("CREATE (:Memory {id: 'rejected'})")
        .unwrap_err();

    assert!(matches!(
        error,
        EmbeddedQueryError::Admission(RuntimeAdmissionError {
            code: hawdb_qos::RuntimeAdmissionCode::MemorySaturated,
            retryable: false,
            ..
        })
    ));
    assert!(engine
        .database_mut()
        .query("MATCH (m:Memory) RETURN m.id AS id")
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn admitted_sync_query_reports_pre_execution_cancellation() {
    let root = TestDir::new("embedded-admission-cancel");
    let mut engine = HawDBEmbedded::open(root.join("graph")).unwrap();
    let cancellation = hawdb_core::RuntimeCancellationToken::new();
    cancellation.cancel();
    let context = RuntimeTaskContext::without_deadline(cancellation);

    let error = engine
        .query_with_params_admitted_context("RETURN 1", &BTreeMap::new(), &context)
        .unwrap_err();

    assert_eq!(
        error,
        EmbeddedQueryError::Stopped(RuntimeCancellationReason::Cancelled)
    );
    let snapshot = engine.runtime_governor().snapshot();
    assert_eq!(snapshot.admissions, 0);
    assert_eq!(snapshot.cancellations, 1);
}

#[test]
fn host_can_override_mobile_runtime_capabilities() {
    let options = HawDBEmbeddedOpenOptions::mobile("mobile.db").with_runtime_capabilities(
        RuntimeCapabilities::mobile_embedded().with(crate::RuntimeCapability::GraphAnalytics, true),
    );

    assert!(options.config.runtime_capabilities.graph_analytics);
    assert!(!options.config.runtime_capabilities.background_maintenance);
}

#[test]
fn explicit_storage_io_budget_overrides_profile_default() {
    let root = TestDir::new("embedded-io-budget");
    let storage_device = StorageDeviceProfile::host_provided(
        hawdb_qos::StorageMediaKind::Rotational,
        NonZeroUsize::new(1),
    );
    let options = HawDBEmbeddedOpenOptions::mobile(root.join("graph"))
        .with_storage_device_profile(storage_device)
        .with_storage_io_budget(IoConcurrencyBudget::new(7, 2));
    let engine = HawDBEmbedded::open_with_options(options).unwrap();

    assert_eq!(
        engine.deployment_profile(),
        EmbeddedDeploymentProfile::MobileEmbedded
    );
    assert_eq!(engine.runtime_resources().storage_device, storage_device);
    assert_eq!(
        engine.runtime_resources().storage_io.foreground_depth.get(),
        7
    );
    assert_eq!(
        engine.runtime_resources().storage_io.background_depth.get(),
        2
    );
    assert_eq!(
        engine
            .runtime_resources()
            .foreground_segment_read_scheduler(NonZeroU64::new(1 << 20).unwrap())
            .schedule([])
            .io_depth
            .get(),
        7
    );
    let mut search_index = SearchIndex::in_memory();
    engine.configure_search_index(&mut search_index);
    assert_eq!(
        search_index.runtime_capabilities(),
        RuntimeCapabilities::mobile_embedded()
    );
    assert_eq!(search_index.range_read_config().io_depth.get(), 7);
    assert_eq!(
        search_index.range_read_config().max_wave_bytes.get(),
        2 * 1024 * 1024
    );
}

#[test]
fn device_profile_drives_default_io_budget_without_cpu_inference() {
    let root = TestDir::new("embedded-device-profile");
    let storage_device = StorageDeviceProfile::host_provided(
        hawdb_qos::StorageMediaKind::NonRotational,
        NonZeroUsize::new(12),
    );
    let engine = HawDBEmbedded::open_with_options(
        HawDBEmbeddedOpenOptions::new(root.join("graph"))
            .with_storage_device_profile(storage_device),
    )
    .unwrap();

    assert_eq!(engine.runtime_resources().storage_device, storage_device);
    assert_eq!(
        engine.runtime_resources().storage_io,
        IoConcurrencyBudget::new(12, 3)
    );
}

#[test]
fn embedded_governor_applies_adaptive_resource_updates() {
    let root = TestDir::new("embedded-adaptive-runtime");
    let initial = RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(Some(8_u64 << 30), Some(4_u64 << 30), None, None, None),
    );
    let mut engine = HawDBEmbedded::open_with_options(
        HawDBEmbeddedOpenOptions::new(root.join("graph"))
            .with_resource_snapshot(initial)
            .with_storage_io_budget(IoConcurrencyBudget::new(8, 2)),
    )
    .unwrap();
    assert_eq!(
        engine
            .runtime_governor()
            .snapshot()
            .limits
            .effective_cpu_slots
            .get(),
        4
    );

    let constrained = RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(
            NonZeroUsize::new(8).unwrap(),
            NonZeroUsize::new(1),
            NonZeroUsize::new(2),
        ),
        RuntimeMemorySnapshot::from_limits(
            Some(8_u64 << 30),
            Some(256_u64 << 20),
            Some(1_u64 << 30),
            Some(768_u64 << 20),
            Some(600_u64 << 20),
        ),
    );
    assert!(engine.update_runtime_resources(constrained));
    let snapshot = engine.runtime_governor().snapshot();
    assert_eq!(snapshot.limits.effective_cpu_slots.get(), 1);
    assert_eq!(snapshot.resources.memory.pressure.as_str(), "elevated");
    assert_eq!(
        engine.runtime_resources().cpu.effective_parallelism.get(),
        1
    );
    assert_eq!(engine.runtime_resources().memory, constrained.memory);
    assert_eq!(snapshot.pressure_adjustments, 1);
}

#[test]
fn shared_host_and_mobile_profiles_share_storage_and_core_cypher_semantics() {
    let root = TestDir::new("embedded-profile-compatibility");
    let graph_path = root.join("graph");
    let storage_version = {
        let mut shared_host = HawDBEmbedded::open(&graph_path).unwrap();
        shared_host
            .database_mut()
            .query("CREATE NODE TABLE Memory")
            .unwrap();
        shared_host
            .database_mut()
            .query("CREATE PROPERTY ON NODE TABLE Memory(id) TYPE STRING NOT NULL")
            .unwrap();
        shared_host
            .database_mut()
            .query_with_params(
                "CREATE (:Memory {id: $id, title: $title})",
                &BTreeMap::from([
                    ("id".to_string(), Value::String("desktop".to_string())),
                    (
                        "title".to_string(),
                        Value::String("Written on desktop".to_string()),
                    ),
                ]),
            )
            .unwrap();
        shared_host.database().storage_version()
    };

    {
        let mut mobile =
            HawDBEmbedded::open_with_options(HawDBEmbeddedOpenOptions::mobile(&graph_path))
                .unwrap();
        assert_eq!(mobile.database().storage_version(), storage_version);
        let output = mobile
            .database_mut()
            .query_with_params(
                "MATCH (m:Memory) WHERE m.id = $id RETURN m.title AS title",
                &BTreeMap::from([("id".to_string(), Value::String("desktop".to_string()))]),
            )
            .unwrap();
        assert_eq!(
            output.rows[0].get("title"),
            Some(&Value::String("Written on desktop".to_string()))
        );

        let error = mobile
            .database_mut()
            .query("CALL project_graph('memory_graph', ['Memory'], [])")
            .unwrap_err();
        assert_eq!(
            error,
            HawDBError::CapabilityUnavailable {
                capability: RuntimeCapability::GraphAnalytics
            }
        );

        mobile
            .database_mut()
            .query_with_params(
                "CREATE (:Memory {id: $id, title: $title})",
                &BTreeMap::from([
                    ("id".to_string(), Value::String("mobile".to_string())),
                    (
                        "title".to_string(),
                        Value::String("Written on mobile".to_string()),
                    ),
                ]),
            )
            .unwrap();
    }

    let mut shared_host = HawDBEmbedded::open(&graph_path).unwrap();
    let output = shared_host
        .database_mut()
        .query("MATCH (m:Memory) RETURN m.id AS id ORDER BY id ASC")
        .unwrap();
    assert_eq!(
        output
            .rows
            .iter()
            .map(|row| row.get("id").cloned())
            .collect::<Vec<_>>(),
        vec![
            Some(Value::String("desktop".to_string())),
            Some(Value::String("mobile".to_string())),
        ]
    );
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn unified_elastic_v2_routes_reads_and_mutations_transparently_and_rolls_back_cleanly() {
    use crate::experimental::{ElasticMemoryError, ElasticV2Config};
    use std::num::NonZeroU64;

    let nz = |bytes| NonZeroU64::new(bytes).unwrap();
    assert_eq!(
        ElasticV2Config::new(nz(64 << 10), nz(128 << 10), nz(64 << 10)).unwrap_err(),
        ElasticMemoryError::InvalidPolicy
    );
    assert_eq!(
        ElasticV2Config::new(nz(64 << 10), nz(16 << 10), nz(128 << 10)).unwrap_err(),
        ElasticMemoryError::InvalidPolicy
    );
    assert_eq!(
        ElasticV2Config::new(nz(64 << 10), nz(16 << 10), nz(32 << 10))
            .unwrap()
            .with_cache_cooperation(nz(64 << 10), nz(4 << 10))
            .unwrap_err(),
        ElasticMemoryError::InvalidPolicy
    );

    let dir = unique_test_dir("elastic-v2-sync");
    let options =
        HawDBEmbeddedOpenOptions::new(&dir).with_runtime_governor_config(RuntimeGovernorConfig {
            memory_budget_bytes: Some(256 << 20),
            ..RuntimeGovernorConfig::shared_host()
        });
    let elastic = ElasticV2Config::new(nz(16 << 20), nz(64 << 10), nz(8 << 20)).unwrap();
    let mut engine = HawDBEmbedded::open_with_elastic_v2(options, elastic).unwrap();
    let pool = engine.elastic_v2_pool().expect("V2 pool is active");
    assert!(pool.external_graph_spill());

    // Mutations transparently fall back to fixed admission without
    // returning UnsupportedStatement.
    engine
        .query_admitted("CREATE (:Item {id: 1, name: 'alpha'}), (:Item {id: 2, name: 'beta'})")
        .unwrap();
    engine
        .query_admitted("MATCH (n:Item {id: 1}) SET n.name = 'alpha-v2'")
        .unwrap();

    // Eligible reads transparently execute through the unified V2 domain
    // and retain their result charges until dropped.
    let before_grants = pool.snapshot().grant_changes;
    let output = engine
        .query_admitted("MATCH (n:Item) RETURN n.id AS id, n.name AS name ORDER BY id ASC")
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("name"),
        Some(&Value::String("alpha-v2".into()))
    );
    assert!(
        pool.snapshot().grant_changes > before_grants,
        "read query must have executed through the unified V2 elastic pool"
    );

    // Callers providing their own memory reservation bypass elastic routing
    // without having their reservation silently replaced.
    let grants_before_foreign = pool.snapshot().grant_changes;
    let foreign_ctx = RuntimeTaskContext::default().with_memory_reservation(
        hawdb_core::RuntimeMemoryReservation::new(256 << 10, 64 << 10),
    );
    let foreign_out = engine
        .query_with_params_admitted_context(
            "MATCH (n:Item) RETURN count(n) AS total",
            &BTreeMap::new(),
            &foreign_ctx,
        )
        .unwrap();
    assert_eq!(foreign_out.rows[0].get("total"), Some(&Value::Int(2)));
    assert_eq!(
        pool.snapshot().grant_changes,
        grants_before_foreign,
        "foreign memory reservations must bypass V2 routing"
    );

    // Live rollback to fixed admission keeps retained results valid while
    // routing subsequent reads through fixed admission.
    let rolled_back_pool = engine
        .disable_elastic_v2()
        .expect("rollback returns previous pool");
    assert!(engine.elastic_v2_pool().is_none());
    let grants_after_rollback = rolled_back_pool.snapshot().grant_changes;
    let fixed_out = engine
        .query_admitted("MATCH (n:Item) RETURN count(n) AS total")
        .unwrap();
    assert_eq!(fixed_out.rows[0].get("total"), Some(&Value::Int(2)));
    assert_eq!(
        rolled_back_pool.snapshot().grant_changes,
        grants_after_rollback,
        "queries after rollback must route through fixed admission"
    );

    // Persistent segment cache attachment is one-shot per Database
    // lifetime: re-enabling with cache cooperation fails closed, while
    // re-enabling without cache cooperation succeeds cleanly.
    assert!(matches!(
        engine.enable_elastic_v2(elastic),
        Err(crate::experimental::ElasticQueryError::Memory(
            ElasticMemoryError::InvalidPolicy
        ))
    ));
    let second_pool = engine
        .enable_elastic_v2(elastic.without_cache_cooperation())
        .unwrap();
    let before_second_grants = second_pool.snapshot().grant_changes;
    let second_out = engine
        .query_admitted("MATCH (n:Item) RETURN count(n) AS total")
        .unwrap();
    assert_eq!(second_out.rows[0].get("total"), Some(&Value::Int(2)));
    assert!(second_pool.snapshot().grant_changes > before_second_grants);

    // Cancelled task context stays typed (Stopped), never remapped to OOM.
    let cancelled = RuntimeTaskContext::default();
    cancelled.cancellation().cancel();
    let mut mem_engine = HawDBEmbedded::open_in_memory_with_runtime_governor_config(
        DatabaseConfig::default(),
        Some(RuntimeGovernorConfig {
            memory_budget_bytes: Some(256 << 20),
            ..RuntimeGovernorConfig::shared_host()
        }),
    );
    mem_engine
        .enable_elastic_v2(ElasticV2Config::new(nz(8 << 20), nz(64 << 10), nz(4 << 20)).unwrap())
        .unwrap();
    let err = mem_engine
        .query_with_params_admitted_context("RETURN 1 AS one", &BTreeMap::new(), &cancelled)
        .unwrap_err();
    assert!(matches!(
        err,
        EmbeddedQueryError::Stopped(RuntimeCancellationReason::Cancelled)
    ));

    drop((
        output,
        foreign_out,
        fixed_out,
        second_out,
        engine,
        mem_engine,
    ));
    assert_eq!(rolled_back_pool.snapshot().granted_bytes, 0);
    assert_eq!(second_pool.snapshot().granted_bytes, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn unified_elastic_v2_persistent_cache_cooperation_serves_cold_and_warm_out_of_core_reads() {
    use crate::experimental::ElasticV2Config;
    use std::num::NonZeroU64;

    let nz = |bytes| NonZeroU64::new(bytes).unwrap();
    let dir = unique_test_dir("elastic-v2-cache");
    {
        let mut db = HawDBEmbedded::open(&dir).unwrap();
        for id in 0..64 {
            db.database_mut()
                .query(&format!(
                    "CREATE (:PageItem {{id: {id}, body: '{body}'}})",
                    body = "x".repeat(256)
                ))
                .unwrap();
        }
        db.database_mut().checkpoint().unwrap();
    }

    let config = DatabaseConfig {
        storage_residency_mode: crate::StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    };
    let options = HawDBEmbeddedOpenOptions::new(&dir)
        .with_config(config)
        .with_runtime_governor_config(RuntimeGovernorConfig {
            memory_budget_bytes: Some(256 << 20),
            ..RuntimeGovernorConfig::shared_host()
        });
    let elastic = ElasticV2Config::new(nz(16 << 20), nz(64 << 10), nz(8 << 20)).unwrap();
    let mut engine = HawDBEmbedded::open_with_elastic_v2(options, elastic).unwrap();
    let pool = engine.elastic_v2_pool().expect("V2 pool active");

    let cold = engine
        .query_admitted("MATCH (n:PageItem) RETURN n.id AS id ORDER BY id ASC")
        .unwrap();
    assert_eq!(cold.rows.len(), 64);
    assert_eq!(cold.rows[0].get("id"), Some(&Value::Int(0)));
    assert_eq!(cold.rows[63].get("id"), Some(&Value::Int(63)));
    let after_cold = engine.database().segment_cache_snapshot().unwrap().unwrap();
    assert!(
        after_cold.resident_bytes > 0,
        "cold out-of-core read under V2 must populate the elastic segment cache"
    );

    let warm = engine
        .query_admitted("MATCH (n:PageItem) RETURN n.id AS id ORDER BY id ASC")
        .unwrap();
    assert_eq!(warm.rows, cold.rows);
    let after_warm = engine.database().segment_cache_snapshot().unwrap().unwrap();
    assert!(
        after_warm.hit_count > after_cold.hit_count,
        "warm out-of-core read under V2 must hit the elastic segment cache"
    );

    drop((cold, warm, engine));
    assert_eq!(pool.snapshot().granted_bytes, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn unified_elastic_v2_persistent_single_owner_rejects_cache_cooperation_and_preserves_prior_state()
{
    use crate::experimental::{ElasticMemoryError, ElasticQueryError, ElasticV2Config};
    use std::num::{NonZeroU64, NonZeroUsize};

    let nz = |bytes| NonZeroU64::new(bytes).unwrap();
    let dir = unique_test_dir("elastic-v2-single-owner-sync");
    {
        let mut db = HawDBEmbedded::open(&dir).unwrap();
        for id in 0..32 {
            db.database_mut()
                .query(&format!(
                    "CREATE (:PageItem {{id: {id}, body: '{body}'}})",
                    body = "y".repeat(256)
                ))
                .unwrap();
        }
        db.database_mut().checkpoint().unwrap();
    }

    let open_options = || {
        HawDBEmbeddedOpenOptions::new(&dir)
            .with_config(DatabaseConfig {
                storage_residency_mode: crate::StorageResidencyMode::OutOfCore,
                ..DatabaseConfig::default()
            })
            .with_runtime_governor_config(RuntimeGovernorConfig {
                memory_budget_bytes: Some(256 << 20),
                ..RuntimeGovernorConfig::shared_host()
            })
    };

    let base_elastic = ElasticV2Config::new(nz(16 << 20), nz(64 << 10), nz(8 << 20)).unwrap();
    let one_owner_with_cache = base_elastic.with_max_owners(NonZeroUsize::MIN);

    let mut engine = HawDBEmbedded::open_with_options(open_options()).unwrap();
    assert!(matches!(
        engine.enable_elastic_v2(one_owner_with_cache),
        Err(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy))
    ));
    assert!(engine.elastic_v2_pool().is_none());

    // Rejected activation leaves the prior fixed route and segment cache usable.
    let prior_out = engine
        .query_admitted("MATCH (n:PageItem) RETURN n.id AS id ORDER BY id ASC")
        .unwrap();
    assert_eq!(prior_out.rows.len(), 32);
    let prior_cache = engine.database().segment_cache_snapshot().unwrap().unwrap();
    assert!(prior_cache.resident_bytes > 0);

    // Because rejection occurred before attaching the cache, a valid two-owner
    // activation (1 cache owner + 1 query owner) still attaches cleanly and serves reads.
    let two_owners = base_elastic.with_max_owners(NonZeroUsize::new(2).unwrap());
    let pool = engine.enable_elastic_v2(two_owners).unwrap();
    let cold = engine
        .query_admitted("MATCH (n:PageItem) RETURN n.id AS id ORDER BY id ASC")
        .unwrap();
    assert_eq!(cold.rows.len(), 32);
    let after_cold = engine.database().segment_cache_snapshot().unwrap().unwrap();
    assert!(after_cold.resident_bytes > 0);
    drop(cold);
    let warm = engine
        .query_admitted("MATCH (n:PageItem) RETURN n.id AS id ORDER BY id ASC")
        .unwrap();
    assert_eq!(warm.rows.len(), 32);
    let after_warm = engine.database().segment_cache_snapshot().unwrap().unwrap();
    assert!(after_warm.hit_count > after_cold.hit_count);
    drop(warm);

    // Rejecting another invalid activation while V2 is active preserves the prior V2 route.
    assert!(matches!(
        engine.enable_elastic_v2(one_owner_with_cache),
        Err(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy))
    ));
    let still_active = engine
        .query_admitted("MATCH (n:PageItem) RETURN count(n) AS total")
        .unwrap();
    assert_eq!(still_active.rows[0].get("total"), Some(&Value::Int(32)));
    drop((prior_out, still_active, engine));
    assert_eq!(pool.snapshot().granted_bytes, 0);

    // Single-owner persistent operation remains supported without cache cooperation.
    let one_owner_no_cache = one_owner_with_cache.without_cache_cooperation();
    let mut single =
        HawDBEmbedded::open_with_elastic_v2(open_options(), one_owner_no_cache).unwrap();
    let single_pool = single
        .elastic_v2_pool()
        .expect("single-owner V2 pool active");
    let grants_before = single_pool.snapshot().grant_changes;
    let single_out = single
        .query_admitted("MATCH (n:PageItem) RETURN n.id AS id ORDER BY id ASC")
        .unwrap();
    assert_eq!(single_out.rows.len(), 32);
    assert!(single_pool.snapshot().grant_changes > grants_before);
    drop((single_out, single));
    assert_eq!(single_pool.snapshot().granted_bytes, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

struct TestDir(PathBuf);

impl TestDir {
    fn new(prefix: &str) -> Self {
        Self(unique_test_dir(prefix))
    }
}

impl std::ops::Deref for TestDir {
    type Target = std::path::Path;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<std::path::Path> for TestDir {
    fn as_ref(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn unique_test_dir(prefix: &str) -> PathBuf {
    let id = TEST_COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("hawdb-{prefix}-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn critical_snapshot_from(healthy: &RuntimeResourceSnapshot) -> RuntimeResourceSnapshot {
    use crate::qos::RuntimeMemorySnapshot;
    let critical = RuntimeResourceSnapshot::from_parts(
        healthy.cpu,
        RuntimeMemorySnapshot::from_limits(
            healthy.memory.host_total_bytes,
            Some(0),
            None,
            None,
            None,
        ),
    );
    assert_eq!(
        critical.memory.pressure,
        crate::qos::RuntimeMemoryPressure::Critical
    );
    critical
}

fn is_governor_memory_pressure(
    result: &std::result::Result<crate::qos::RuntimePermit, crate::qos::RuntimeAdmissionError>,
) -> bool {
    matches!(
        result,
        Err(error) if error.code == crate::qos::RuntimeAdmissionCode::MemoryPressure
    )
}

#[test]
fn default_embedded_governor_clears_stale_critical_memory_pressure_without_explicit_refresh() {
    use crate::qos::{RuntimeMemoryPressure, RuntimeWorkRequest};
    use std::time::{Duration, Instant};

    let root = TestDir::new("embedded-stale-pressure");
    let engine = HawDBEmbedded::open(root.join("graph")).unwrap();
    let healthy = engine.runtime_governor().snapshot();
    assert!(!healthy.resources_pinned);
    if healthy.resources.memory.pressure == RuntimeMemoryPressure::Critical {
        eprintln!("skipping: test host itself is under critical memory pressure");
        return;
    }
    assert!(engine
        .runtime_governor()
        .update_resources(critical_snapshot_from(&healthy.resources)));
    let started = Instant::now();
    let mut attempts = 0;
    let mut last = engine
        .runtime_governor()
        .try_admit(RuntimeWorkRequest::background_maintenance(1));
    while is_governor_memory_pressure(&last) && started.elapsed() < Duration::from_secs(3) {
        attempts += 1;
        std::thread::sleep(Duration::from_millis(250));
        last = engine
            .runtime_governor()
            .try_admit(RuntimeWorkRequest::background_maintenance(1));
    }
    let still_refused = is_governor_memory_pressure(&last);
    if still_refused
        && RuntimeResourceSnapshot::detect().memory.pressure == RuntimeMemoryPressure::Critical
    {
        eprintln!("skipping: test host came under critical memory pressure");
        return;
    }
    assert!(
        !still_refused,
        "default HawDBEmbedded governor stayed at memory_pressure after {attempts} retries ({:?}): {last:?}",
        started.elapsed()
    );
}

#[test]
fn process_memory_policy_embedded_governor_detects_and_refreshes_host_pressure() {
    use crate::qos::{
        ProcessMemoryPolicy, ProcessMemoryPolicyConfig, RuntimeMemoryPressure, RuntimeWorkRequest,
    };
    use std::time::{Duration, Instant};

    let root = TestDir::new("embedded-policy-stale-pressure");
    let policy = ProcessMemoryPolicy::from_current_process(ProcessMemoryPolicyConfig::new(
        std::num::NonZeroU64::new(64 * 1024 * 1024 * 1024).unwrap(),
    ))
    .unwrap();
    let engine = HawDBEmbedded::open_with_process_memory_policy(
        HawDBEmbeddedOpenOptions::new(root.join("graph")),
        policy.clone(),
    )
    .unwrap();
    let healthy = engine.runtime_governor().snapshot();
    assert!(!healthy.resources_pinned);
    assert!(engine
        .runtime_governor()
        .process_memory_policy_snapshot()
        .is_some());
    if healthy.resources.memory.pressure == RuntimeMemoryPressure::Critical {
        eprintln!("skipping: test host itself is under critical memory pressure");
        return;
    }
    assert!(engine
        .runtime_governor()
        .update_resources(critical_snapshot_from(&healthy.resources)));
    let started = Instant::now();
    let mut last = engine
        .runtime_governor()
        .try_admit(RuntimeWorkRequest::background_maintenance(1));
    while is_governor_memory_pressure(&last) && started.elapsed() < Duration::from_secs(3) {
        std::thread::sleep(Duration::from_millis(250));
        last = engine
            .runtime_governor()
            .try_admit(RuntimeWorkRequest::background_maintenance(1));
    }
    let still_refused = is_governor_memory_pressure(&last);
    if still_refused
        && RuntimeResourceSnapshot::detect().memory.pressure == RuntimeMemoryPressure::Critical
    {
        eprintln!("skipping: test host came under critical memory pressure");
        return;
    }
    assert!(
        !still_refused,
        "policy-attached HawDBEmbedded governor stayed at memory_pressure: {last:?}"
    );
    assert_ne!(
        engine
            .runtime_governor()
            .snapshot()
            .resources
            .memory
            .pressure,
        RuntimeMemoryPressure::Critical
    );
}

#[test]
fn pinned_embedded_governor_keeps_explicit_snapshot_across_retries() {
    use crate::qos::{RuntimeAdmissionCode, RuntimeMemoryPressure, RuntimeWorkRequest};

    let root = TestDir::new("embedded-pinned-pressure");
    let healthy = RuntimeResourceSnapshot::detect();
    let critical = critical_snapshot_from(&healthy);
    let engine = HawDBEmbedded::open_with_options(
        HawDBEmbeddedOpenOptions::new(root.join("graph")).with_resource_snapshot(critical),
    )
    .unwrap();
    assert!(engine.runtime_governor().snapshot().resources_pinned);
    for _ in 0..3 {
        let err = engine
            .runtime_governor()
            .try_admit(RuntimeWorkRequest::background_maintenance(1))
            .expect_err("pinned critical snapshot must remain enforced");
        assert_eq!(err.code, RuntimeAdmissionCode::MemoryPressure);
    }
    assert_eq!(
        engine
            .runtime_governor()
            .snapshot()
            .resources
            .memory
            .pressure,
        RuntimeMemoryPressure::Critical
    );
}

#[test]
fn embedded_admit_query_fits_oversized_request_to_300m_cgroup_capacity() {
    use crate::qos::{
        RuntimeAdmissionCode, RuntimeMemorySnapshot, RuntimeResourceBudget,
        RuntimeResourceSnapshot, RuntimeWorkRequest,
    };
    use std::num::NonZeroUsize;

    const MIB: u64 = 1024 * 1024;
    let root = TestDir::new("embedded-300m-cgroup");
    let resources = RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(Some(300 * MIB), Some(200 * MIB), None, None, None),
    );
    let mut engine = HawDBEmbedded::open_with_options(
        HawDBEmbeddedOpenOptions::new(root.join("graph"))
            .with_config(DatabaseConfig {
                max_read_result_rows: Some(1024),
                max_read_result_payload_bytes: Some((64 * MIB) as usize),
                ..DatabaseConfig::default()
            })
            .with_resource_snapshot(resources),
    )
    .unwrap();
    let capacity = engine
        .runtime_governor()
        .snapshot()
        .limits
        .memory_capacity_bytes;
    assert_eq!(capacity, 75 * MIB);

    // Default 256 MiB query + 64 MiB result exceeds the 75 MiB capacity, yet
    // admitted Cypher, SQL, and transaction SQL all fit and succeed when idle.
    engine
        .query_request_admitted(crate::QueryRequest::new("CREATE (:Item {id: 1})"))
        .unwrap();
    let rows = engine
        .query_request_admitted(crate::QueryRequest::new("MATCH (n:Item) RETURN n.id AS id"))
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1);
    engine
        .query_sql_request_admitted(crate::SqlQueryRequest::new(
            "CREATE TABLE cgroup_items (id BIGINT PRIMARY KEY)",
        ))
        .unwrap();
    engine.begin_transaction().unwrap();
    engine
        .transaction_query_sql_request_admitted(crate::SqlQueryRequest::new(
            "INSERT INTO cgroup_items (id) VALUES (1)",
        ))
        .unwrap();
    engine.commit_transaction().unwrap();
    let sql_rows = engine
        .query_sql_request_admitted(crate::SqlQueryRequest::new("SELECT id FROM cgroup_items"))
        .unwrap()
        .rows;
    assert_eq!(sql_rows.len(), 1);

    // When capacity is already occupied by a concurrent permit, the shrunk
    // request is refused retryably rather than non-retryably.
    let held = engine
        .runtime_governor()
        .try_admit(RuntimeWorkRequest::foreground_query(capacity / 2, 0))
        .unwrap();
    let err = engine
        .query_sql_request_admitted(crate::SqlQueryRequest::new("SELECT id FROM cgroup_items"))
        .unwrap_err();
    match err {
        EmbeddedQueryError::Admission(refusal) => {
            assert_eq!(refusal.code, RuntimeAdmissionCode::MemorySaturated);
            assert!(refusal.retryable, "{refusal:?}");
        }
        other => panic!("expected retryable admission refusal, got {other:?}"),
    }
    drop(held);
}

#[test]
fn read_transaction_and_direct_admitted_read_max_size_nodes() {
    const MAX_NODE_BYTES: usize = 4 << 20;
    let mut engine = HawDBEmbedded::open_in_memory();
    let text = "t".repeat(MAX_NODE_BYTES - 133);
    let items: Vec<Value> = vec![Value::Int(7); (MAX_NODE_BYTES - 134) / 32];
    let vector: Vec<f32> = vec![0.5; (MAX_NODE_BYTES - 130) / 4];

    let mut params = BTreeMap::new();
    params.insert("text".to_string(), Value::String(text));
    engine
        .query_with_params_admitted("CREATE (:Text {id: 'x', text: $text})", &params)
        .unwrap();

    let mut params = BTreeMap::new();
    params.insert("items".to_string(), Value::List(items));
    engine
        .query_with_params_admitted("CREATE (:Items {id: 'x', items: $items})", &params)
        .unwrap();

    let mut params = BTreeMap::new();
    params.insert(
        "v".to_string(),
        Value::Vector(hawdb_core::Vector::new(&vector).unwrap()),
    );
    engine
        .query_with_params_admitted("CREATE (:Vector {id: 'x', v: $v})", &params)
        .unwrap();

    for label in ["Text", "Items", "Vector"] {
        let query = format!("MATCH (n:{label}) RETURN n");
        let direct = engine
            .query_with_params_admitted(&query, &BTreeMap::new())
            .unwrap();
        assert_eq!(direct.rows.len(), 1, "direct {label}");
        let mut snapshot = engine.begin_read_transaction_admitted().unwrap();
        let snap = snapshot
            .query_with_params_admitted(&query, &BTreeMap::new())
            .unwrap();
        assert_eq!(snap.rows.len(), 1, "snapshot {label}");
    }

    // Nested lists must not multiply child allocations exponentially (2^depth).
    let leaf = Value::List(vec![Value::Int(1); 8]);
    let nested = Value::List(vec![Value::List(vec![leaf])]);
    let flat_bytes = hawdb_core::ids::projected_value_allocation_bytes(&Value::Int(1));
    assert_eq!(
        hawdb_core::ids::projected_value_allocation_bytes(&nested),
        std::mem::size_of::<Value>() * 3 + 32 * 3 + flat_bytes * 8
    );
    // Above the decoder's 1,024-slot initial cap, only non-recursive Vec growth
    // slack for the current level is added (160 B for 131,067 elements).
    let count = (MAX_NODE_BYTES - 134) / 32;
    assert_eq!(
        hawdb_core::ids::list_container_allocation_bytes(count),
        32 + (count.next_power_of_two() - count) * std::mem::size_of::<Value>()
    );
}

#[test]
fn transaction_admitted_mutations_with_and_without_return_succeed() {
    let mut engine = HawDBEmbedded::open_in_memory();
    engine.begin_transaction().unwrap();

    // Plain CREATE without RETURN.
    engine
        .transaction_query_with_params_admitted("CREATE (:Doc {id: 'a', v: 1})", &BTreeMap::new())
        .unwrap();

    // CREATE with RETURN.
    let created = engine
        .transaction_query_with_params_admitted(
            "CREATE (d:Doc {id: 'b', v: 2}) RETURN d.id AS id",
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(created.rows.len(), 1);
    assert_eq!(created.rows[0].get("id"), Some(&Value::String("b".into())));

    // MATCH ... SET without RETURN (MatchSetExec runs internal read sub-plan;
    // previously failed with `runtime-admitted query result reservation must be non-zero`).
    engine
        .transaction_query_with_params_admitted(
            "MATCH (d:Doc {id: 'a'}) SET d.v = 10, d.flag = true",
            &BTreeMap::new(),
        )
        .unwrap();

    // MATCH ... SET with RETURN.
    let updated = engine
        .transaction_query_with_params_admitted(
            "MATCH (d:Doc {id: 'a'}) SET d.v = 11 RETURN d.v AS v",
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(updated.rows.len(), 1);
    assert_eq!(updated.rows[0].get("v"), Some(&Value::Int(11)));

    // DELETE without RETURN.
    engine
        .transaction_query_with_params_admitted(
            "MATCH (d:Doc {id: 'a'}) DELETE d",
            &BTreeMap::new(),
        )
        .unwrap();

    // Read-after-write inside the same transaction sees only 'b'.
    let remaining = engine
        .transaction_query_with_params_admitted(
            "MATCH (d:Doc) RETURN d.id AS id ORDER BY id",
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(remaining.rows.len(), 1);
    assert_eq!(
        remaining.rows[0].get("id"),
        Some(&Value::String("b".into()))
    );
    engine.commit_transaction().unwrap();

    // Autocommit MATCH ... SET also succeeds under admitted execution.
    engine
        .query_with_params_admitted("MATCH (d:Doc {id: 'b'}) SET d.v = 22", &BTreeMap::new())
        .unwrap();
    let after = engine
        .query_with_params_admitted("MATCH (d:Doc {id: 'b'}) RETURN d.v AS v", &BTreeMap::new())
        .unwrap();
    assert_eq!(after.rows[0].get("v"), Some(&Value::Int(22)));
}

#[test]
fn admitted_checkpoint_succeeds_on_exact_floor_governor() {
    let root = TestDir::new("embedded-checkpoint-exact-floor");
    let planning_bytes = crate::api::runtime_planning_request(
        "CHECKPOINT".len(),
        hawdb_qos::RuntimeWorkPriority::Foreground,
    )
    .memory_bytes;
    let mut engine = HawDBEmbedded::open_with_options(HawDBEmbeddedOpenOptions {
        path: root.join("graph"),
        durability: DurabilityPolicy::default(),
        deployment_profile: EmbeddedDeploymentProfile::SharedHost,
        storage_device: None,
        storage_io: None,
        resource_snapshot: None,
        // `try_admit_prepared` holds the ~1 MiB planning permit alongside the
        // CHECKPOINT permit; verify CHECKPOINT reserves zero result bytes on
        // top of its exact 64 MiB floor.
        runtime_governor_config: Some(RuntimeGovernorConfig {
            memory_budget_bytes: Some(
                crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES + planning_bytes,
            ),
            result_budget_bytes: 64 * 1024 * 1024,
            ..RuntimeGovernorConfig::shared_host()
        }),
        config: DatabaseConfig::default(),
    })
    .unwrap();
    let prepared = engine
        .database()
        .prepare_runtime_request(crate::QueryRequest::new("CHECKPOINT"))
        .unwrap();
    let request = prepared.admission().runtime_work_request_for_snapshot(
        engine.admitted_result_budget_bytes(),
        engine.runtime_governor().snapshot(),
    );
    assert_eq!(
        request.memory_bytes,
        crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
    );
    assert_eq!(request.result_bytes, 0);

    engine
        .query_with_params_admitted("CREATE (:Cp {id: 1})", &BTreeMap::new())
        .unwrap();
    engine.query_admitted("CHECKPOINT").unwrap();
    assert_eq!(
        engine.runtime_governor().snapshot().admitted_memory_bytes,
        0
    );
}

#[test]
fn admitted_large_mutation_keeps_full_query_memory_above_16_mib() {
    let config = DatabaseConfig {
        max_wal_record_bytes: Some(4 * 1024 * 1024),
        mutation_limits: hawdb_storage::mutation::MutationLimits {
            max_affected_rows: NonZeroUsize::new(1_000).unwrap(),
            max_operations: NonZeroUsize::new(1_000).unwrap(),
            max_result_rows: NonZeroUsize::new(1_000).unwrap(),
            max_result_payload_bytes: NonZeroUsize::new(24 * 1024 * 1024).unwrap(),
        },
        ..DatabaseConfig::default()
    };
    let expected_memory = crate::executor::estimated_mutation_memory_bytes(
        config.mutation_limits,
        config.max_wal_record_bytes,
    );
    let result_budget = 64 * 1024 * 1024;
    let governor_config = RuntimeGovernorConfig {
        memory_budget_bytes: Some(256 * 1024 * 1024),
        result_budget_bytes: result_budget,
        ..RuntimeGovernorConfig::shared_host()
    };
    let mut engine =
        HawDBEmbedded::open_in_memory_with_runtime_governor_config(config, Some(governor_config));

    let prepared = engine
        .database()
        .prepare_runtime_request(crate::QueryRequest::new("MATCH (d:Big) SET d.p = 'done'"))
        .unwrap();
    let request = prepared.admission().runtime_work_request_for_snapshot(
        engine.admitted_result_budget_bytes(),
        engine.runtime_governor().snapshot(),
    );
    assert_eq!(request.memory_bytes, expected_memory);
    assert_eq!(request.result_bytes, result_budget);
    // R4 halved ~32 MiB to ~16 MiB; verify the full estimate stays intact.
    assert!(request.memory_bytes > 32 * 1024 * 1024);

    let payload = "x".repeat(1024 * 1024);
    for i in 0..18 {
        let mut params = BTreeMap::new();
        params.insert("id".into(), Value::Int(i));
        params.insert("p".into(), Value::String(payload.clone()));
        engine
            .query_with_params_admitted("CREATE (:Big {id: $id, p: $p})", &params)
            .unwrap();
    }

    engine.begin_transaction().unwrap();
    // Holding 18 separate 1 MiB rows in `resolve_match_set` exceeds the halved
    // ~16 MiB `query_memory_bytes` cap from R4 while each update writes only a
    // tiny `'done'` string (well under the 4 MiB WAL record limit).
    engine
        .transaction_query_with_params_admitted("MATCH (d:Big) SET d.p = 'done'", &BTreeMap::new())
        .unwrap();
    engine.commit_transaction().unwrap();

    let rows = engine
        .query_with_params_admitted(
            "MATCH (d:Big) WHERE d.p = 'done' RETURN count(d) AS count",
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(rows.rows[0].get("count"), Some(&Value::Int(18)));
    assert_eq!(
        engine.runtime_governor().snapshot().admitted_memory_bytes,
        0
    );
}

#[test]
fn admitted_read_transaction_materializes_over_16_mib() {
    let result_budget = 64 * 1024 * 1024;
    let governor_config = RuntimeGovernorConfig {
        memory_budget_bytes: Some(256 * 1024 * 1024),
        result_budget_bytes: result_budget,
        ..RuntimeGovernorConfig::shared_host()
    };
    let mut engine = HawDBEmbedded::open_in_memory_with_runtime_governor_config(
        DatabaseConfig::default(),
        Some(governor_config),
    );

    let payload = "y".repeat(1024 * 1024);
    for i in 0..21 {
        let mut params = BTreeMap::new();
        params.insert("id".into(), Value::Int(i));
        params.insert("p".into(), Value::String(payload.clone()));
        engine
            .query_with_params_admitted("CREATE (:Chunk {id: $id, p: $p})", &params)
            .unwrap();
    }

    let read_cypher = "MATCH (c:Chunk) RETURN c.id AS id, c.p AS p";
    let raw_request = engine
        .database()
        .prepare_runtime_request(crate::QueryRequest::new(read_cypher))
        .unwrap()
        .admission()
        .runtime_work_request_for_snapshot(
            engine.admitted_result_budget_bytes(),
            engine.runtime_governor().snapshot(),
        );
    assert!(raw_request.memory_bytes < 21 * 1024 * 1024);

    // `EmbeddedReadTransaction` lifts lightweight read estimates up to
    // `result_budget_bytes` so >16 MiB `result_materialization` fits inside
    // `QueryMemoryLedger` without widening `enforced_query_memory_budget`.
    let mut snapshot = engine.begin_read_transaction_admitted().unwrap();
    let snap_rows = snapshot
        .query_with_params_admitted(read_cypher, &BTreeMap::new())
        .unwrap();
    assert_eq!(snap_rows.rows.len(), 21);
    drop(snapshot);

    // Symmetrically verify read-only statements inside `tx.execute`.
    engine.begin_transaction().unwrap();
    let tx_rows = engine
        .transaction_query_with_params_admitted(read_cypher, &BTreeMap::new())
        .unwrap();
    assert_eq!(tx_rows.rows.len(), 21);
    engine.commit_transaction().unwrap();

    assert_eq!(
        engine.runtime_governor().snapshot().admitted_memory_bytes,
        0
    );
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[test]
fn read_transaction_elastic_v2_routes_cypher_reads_and_respects_disable() {
    use crate::experimental::ElasticV2Config;
    use std::num::NonZeroU64;

    let nz = |bytes| NonZeroU64::new(bytes).unwrap();
    let dir = unique_test_dir("read-tx-elastic-v2");
    let options =
        HawDBEmbeddedOpenOptions::new(&dir).with_runtime_governor_config(RuntimeGovernorConfig {
            memory_budget_bytes: Some(256 << 20),
            ..RuntimeGovernorConfig::shared_host()
        });
    let elastic = ElasticV2Config::new(nz(16 << 20), nz(64 << 10), nz(8 << 20)).unwrap();
    let mut engine = HawDBEmbedded::open_with_elastic_v2(options, elastic).unwrap();
    let pool = engine.elastic_v2_pool().expect("V2 pool is active");

    engine
        .query_admitted("CREATE (:Item {id: 1, name: 'alpha'}), (:Item {id: 2, name: 'beta'})")
        .unwrap();
    engine
        .query_sql_request_admitted(crate::SqlQueryRequest::new(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT NOT NULL)",
        ))
        .unwrap();
    engine
        .query_sql_request_admitted(crate::SqlQueryRequest::new(
            "INSERT INTO items (id, label) VALUES (1, 'one'), (2, 'two')",
        ))
        .unwrap();

    // Open a pinned read transaction while V2 is active.
    let mut snapshot = engine.begin_read_transaction_admitted().unwrap();
    let before_grants = pool.snapshot().grant_changes;
    let output = snapshot
        .query_with_params_admitted(
            "MATCH (n:Item) RETURN n.id AS id, n.name AS name ORDER BY id ASC",
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("name"),
        Some(&Value::String("alpha".into()))
    );
    assert!(
        pool.snapshot().grant_changes > before_grants,
        "EmbeddedReadTransaction Cypher read must route through the V2 elastic pool"
    );

    // Unsupported mutation statements inside a read transaction keep fixed
    // admission and fail closed without leaking elastic grants.
    let before_mutation = pool.snapshot().grant_changes;
    assert!(snapshot
        .query_with_params_admitted("CREATE (:Bad {id: 3})", &BTreeMap::new())
        .is_err());
    assert_eq!(pool.snapshot().grant_changes, before_mutation);

    // SQL reads inside EmbeddedReadTransaction remain on fixed admission
    // (matching HawDBEmbedded::query_sql_request_admitted).
    let before_sql = pool.snapshot().grant_changes;
    let sql_out = snapshot
        .query_sql_with_params_admitted("SELECT id, label FROM items ORDER BY id ASC", &[])
        .unwrap();
    assert_eq!(sql_out.rows.len(), 2);
    assert_eq!(pool.snapshot().grant_changes, before_sql);
    drop(snapshot);

    // Verify snapshot isolation across an intervening write while V2 is active.
    let mut pinned = engine.begin_read_transaction_admitted().unwrap();
    engine
        .query_admitted("CREATE (:Item {id: 3, name: 'gamma'})")
        .unwrap();
    let pinned_out = pinned
        .query_with_params_admitted("MATCH (n:Item) RETURN count(n) AS total", &BTreeMap::new())
        .unwrap();
    assert_eq!(pinned_out.rows[0].get("total"), Some(&Value::Int(2)));
    drop(pinned);

    // Disabling elastic_v2 rolls subsequent read-transaction Cypher reads back
    // to fixed admission while observing the committed third row.
    let retired_pool = engine.disable_elastic_v2().expect("rollback returns pool");
    let grants_after_disable = retired_pool.snapshot().grant_changes;
    let mut fixed_snapshot = engine.begin_read_transaction_admitted().unwrap();
    let fixed_out = fixed_snapshot
        .query_with_params_admitted("MATCH (n:Item) RETURN count(n) AS total", &BTreeMap::new())
        .unwrap();
    assert_eq!(fixed_out.rows[0].get("total"), Some(&Value::Int(3)));
    assert_eq!(retired_pool.snapshot().grant_changes, grants_after_disable);
    drop(fixed_snapshot);

    let governor = engine.runtime_governor().clone();
    drop((output, sql_out, pinned_out, fixed_out, engine));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(retired_pool.snapshot().granted_bytes, 0);
    let _ = std::fs::remove_dir_all(&dir);
}
