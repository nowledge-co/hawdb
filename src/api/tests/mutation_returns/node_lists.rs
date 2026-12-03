// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Independent CREATE node patterns share one statement and commit boundary (#2120).

use super::*;

const PROBE_COUNT: &str = "MATCH (n:Probe) RETURN count(n) AS total";

fn assert_node_list_contract(
    mut execute: impl for<'a> FnMut(QueryRequest<'a>) -> crate::Result<QueryOutput>,
) {
    execute(QueryRequest::new(
        "CREATE CONSTRAINT ON :Probe(id) ASSERT UNIQUE",
    ))
    .unwrap();
    execute(QueryRequest::new("CREATE (:Probe {id: 0})")).unwrap();
    execute(QueryRequest::new(
        "CREATE (:Probe {id: 1, text: 'one,two'}),\n (:Probe {id: 2});",
    ))
    .unwrap();
    let parameters = params(&[("id", Value::Int(3))]);
    let output = execute(QueryRequest::new("CREATE (a:Probe {id: $id}), (b:Other {id: 4}), (:Third) RETURN b.id AS second, a.id AS first, a, b").with_params(&parameters)).unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows.schema().columns(),
        &["second", "first", "a", "b"]
    );
    assert_eq!(output.rows[0]["first"], Value::Int(3));
    assert_eq!(output.rows[0]["second"], Value::Int(4));
    assert_eq!(
        map(&output.rows[0]["a"])["labels"],
        Value::List(vec![string("Probe")])
    );
    assert_eq!(
        map(&output.rows[0]["b"])["labels"],
        Value::List(vec![string("Other")])
    );
    for query in [
        "CREATE (:Probe {id: 5}), (:Probe {id: 6}) RETURN count(*) AS total",
        "CREATE (a:Probe {id: 7}), (:Other {id: 8}) RETURN count(a) AS total",
    ] {
        let output = execute(
            QueryRequest::new(query).with_output_limits(QueryStreamOptions {
                max_rows: Some(1),
                max_payload_bytes: None,
            }),
        )
        .unwrap();
        assert_eq!(output.rows[0]["total"], Value::Int(1));
    }
    let output = execute(QueryRequest::new(
        "CREATE (:Other {id: 9}), (b:Probe {id: 10, value: NULL}) RETURN b.value AS value LIMIT 1",
    ))
    .unwrap();
    assert_eq!(output.rows[0]["value"], Value::Null);
    for suffix in ["SKIP 1", "LIMIT 0"] {
        let query = format!("CREATE (:Other), (:Other) RETURN count(*) AS total {suffix}");
        assert!(execute(QueryRequest::new(&query)).unwrap().rows.is_empty());
    }
    let before = execute(QueryRequest::new(PROBE_COUNT)).unwrap().rows[0]["total"].clone();
    for query in [
        "CREATE (:Probe {id: 100}), (:Probe {id: 0})",
        "CREATE (:Probe {id: 100}), (:Probe {id: 100})",
        "CREATE (a:Probe {id: 100}), (b:Probe {id: 0}) RETURN a, b",
        "CREATE (:Probe {id: 100}), (:Probe {id: $missing})",
        "CREATE (:Probe {id: 100}), (b)",
        "CREATE (:Probe {id: 100}), (:Other:Third)",
        "CREATE (a:Probe {id: 100}), (a:Other)",
        "CREATE (:Probe {id: 100}), (:Other)-[:R]->(:Other)",
        "CREATE (a:Probe {id: 100}), (:Other) RETURN unknown.id",
        "CREATE (a:Probe {id: 100}), (:Other) RETURN a.id / 0",
    ] {
        assert!(execute(QueryRequest::new(query)).is_err(), "{query}");
        assert_eq!(
            execute(QueryRequest::new(PROBE_COUNT)).unwrap().rows[0]["total"],
            before,
            "{query} left a partial write"
        );
    }
    let error = execute(
        QueryRequest::new("CREATE (a:Probe {id: 100}), (b:Probe {id: 101}) RETURN a.id, b.id")
            .with_output_limits(QueryStreamOptions {
                max_rows: None,
                max_payload_bytes: Some(1),
            }),
    )
    .unwrap_err();
    assert!(
        matches!(error, HawDBError::ReadBudgetExceeded(_)),
        "{error:?}"
    );
    assert_eq!(
        execute(QueryRequest::new(PROBE_COUNT)).unwrap().rows[0]["total"],
        before
    );
    // A failed statement restores only itself; earlier writes and later writes survive.
    execute(QueryRequest::new(
        "CREATE (:Probe {id: 200}), (:Probe {id: 201})",
    ))
    .unwrap();
    assert_eq!(
        execute(QueryRequest::new("MATCH (n:Probe {id: 200}) RETURN n.id"))
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[test]
fn create_node_lists_are_atomic_on_every_execution_surface() {
    let mut db = Database::new();
    assert_node_list_contract(|request| db.query_request(request));
    let database = ConcurrentDatabase::new(Database::new());
    assert_node_list_contract(|request| database.query_request(request));
    for commit in [false, true] {
        let mut db = Database::new();
        let mut transaction = db.begin_transaction().unwrap();
        assert_node_list_contract(|request| transaction.query_request(request));
        if commit {
            transaction.commit().unwrap();
            assert_eq!(count(&mut db, PROBE_COUNT), 10);
        } else {
            transaction.rollback();
            assert_eq!(count(&mut db, PROBE_COUNT), 0);
        }
    }
    for options in [
        ConcurrentTransactionOptions::optimistic(),
        ConcurrentTransactionOptions::default(),
    ] {
        let database = ConcurrentDatabase::new(Database::new());
        let mut transaction = database.begin_transaction(options).unwrap();
        assert_node_list_contract(|request| transaction.query_request(request));
        transaction.commit().unwrap();
        assert_eq!(
            database.query(PROBE_COUNT).unwrap().rows[0]["total"],
            Value::Int(10)
        );
    }
}

#[test]
fn create_node_lists_use_one_commit_and_recover_complete_batches() {
    let path = unique_test_dir("create_node_lists_recovery");
    {
        let mut db = Database::open(&path).unwrap();
        db.query("CREATE PROPERTY ON NODE TABLE Probe(status) TYPE STRING DEFAULT 'pending'")
            .unwrap();
        db.query("CREATE CONSTRAINT ON :Probe(id) ASSERT UNIQUE")
            .unwrap();
        let epoch = db.graph_change_commit_epoch().unwrap();
        db.query("CREATE (:Probe {id: 1}), (:Probe {id: 2})")
            .unwrap();
        assert_eq!(db.graph_change_commit_epoch().unwrap(), epoch + 1);
        let epoch = db.graph_change_commit_epoch().unwrap();
        let output = db
            .query("CREATE (a:Probe {id: 3}), (b:Probe {id: 4}) RETURN a.status, b.status")
            .unwrap();
        assert_eq!(output.rows[0]["a.status"], string("pending"));
        assert_eq!(output.rows[0]["b.status"], string("pending"));
        assert_eq!(db.graph_change_commit_epoch().unwrap(), epoch + 1);
        assert!(db
            .query("CREATE (:Probe {id: 5}), (:Probe {id: 1})")
            .is_err());
        assert_eq!(db.graph_change_commit_epoch().unwrap(), epoch + 1);
    }
    for checkpoint in [true, false] {
        let mut db = Database::open(&path).unwrap();
        let output = db
            .query("MATCH (n:Probe) RETURN n.id AS id, n.status AS status ORDER BY id")
            .unwrap();
        assert_eq!(output.rows.len(), 4);
        for (index, row) in output.rows.iter().enumerate() {
            assert_eq!(row["id"], Value::Int(index as i64 + 1));
            assert_eq!(row["status"], string("pending"));
        }
        if checkpoint {
            db.query("CHECKPOINT").unwrap();
        }
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn create_node_lists_keep_operation_affected_row_and_return_budgets() {
    use std::num::NonZeroUsize;
    for affected in [false, true] {
        let mut config = DatabaseConfig::default();
        if affected {
            config.mutation_limits.max_affected_rows = NonZeroUsize::new(1).unwrap();
        } else {
            config.mutation_limits.max_operations = NonZeroUsize::new(1).unwrap();
        }
        let mut db = Database::new_with_config(config);
        for suffix in ["", " RETURN count(*) AS total"] {
            assert!(db
                .query(&format!("CREATE (:Probe), (:Probe){suffix}"))
                .is_err());
            assert_eq!(count(&mut db, PROBE_COUNT), 0);
        }
    }
    let mut config = DatabaseConfig::default();
    config.mutation_limits.max_result_rows = NonZeroUsize::new(1).unwrap();
    let mut db = Database::new_with_config(config);
    assert!(db.query("CREATE (:Probe), (:Probe)").is_err());
    assert_eq!(count(&mut db, PROBE_COUNT), 0);
    assert_eq!(
        db.query("CREATE (:Probe), (:Probe) RETURN count(*) AS total")
            .unwrap()
            .rows[0]["total"],
        Value::Int(1)
    );
    assert_eq!(count(&mut db, PROBE_COUNT), 2);
}

#[test]
fn create_node_lists_bare_output_refusals_do_not_publish() {
    fn check(
        name: &str,
        mut execute: impl for<'a> FnMut(QueryRequest<'a>) -> crate::Result<QueryOutput>,
    ) {
        for limits in [
            QueryStreamOptions {
                max_rows: Some(0),
                ..Default::default()
            },
            QueryStreamOptions {
                max_payload_bytes: Some(1),
                ..Default::default()
            },
        ] {
            let result =
                execute(QueryRequest::new("CREATE (:Probe), (:Probe)").with_output_limits(limits));
            assert!(
                result.is_err(),
                "{name}: unexpected successful output: {result:?}"
            );
            assert_eq!(
                execute(QueryRequest::new(PROBE_COUNT)).unwrap().rows[0]["total"],
                Value::Int(0)
            );
        }
    }
    let mut db = Database::new();
    check("database", |request| db.query_request(request));
    let mut tx = db.begin_transaction().unwrap();
    check("transaction", |request| tx.query_request(request));
    tx.commit().unwrap();
    assert_eq!(count(&mut db, PROBE_COUNT), 0);
    let db = ConcurrentDatabase::new(Database::new());
    check("concurrent", |request| db.query_request(request));
    for options in [
        ConcurrentTransactionOptions::optimistic(),
        ConcurrentTransactionOptions::default(),
    ] {
        let mut tx = db.begin_transaction(options).unwrap();
        check("concurrent transaction", |request| {
            tx.query_request(request)
        });
        tx.commit().unwrap();
    }
    assert_eq!(
        db.query(PROBE_COUNT).unwrap().rows[0]["total"],
        Value::Int(0)
    );
}

#[test]
fn create_node_lists_bare_output_payload_boundaries_match_public_rows() {
    fn check(
        name: &str,
        mut execute: impl for<'a> FnMut(QueryRequest<'a>) -> crate::Result<QueryOutput>,
    ) {
        for (query, count, payload) in [
            ("CREATE (:Probe), (:Probe)", 2, 23),
            ("CREATE (:Probe), (:Probe), (:Probe)", 3, 31),
        ] {
            let before = execute(QueryRequest::new(PROBE_COUNT)).unwrap().rows[0]["total"].clone();
            let result = execute(
                QueryRequest::new(query).with_output_limits(QueryStreamOptions {
                    max_payload_bytes: Some(payload - 1),
                    ..Default::default()
                }),
            );
            assert!(
                matches!(result, Err(HawDBError::ReadBudgetExceeded(_))),
                "{name}: {result:?}"
            );
            assert_eq!(
                execute(QueryRequest::new(PROBE_COUNT)).unwrap().rows[0]["total"],
                before,
                "{name}: refused statement published nodes"
            );
            let output = execute(
                QueryRequest::new(query).with_output_limits(QueryStreamOptions {
                    max_payload_bytes: Some(payload),
                    ..Default::default()
                }),
            )
            .unwrap_or_else(|error| {
                panic!("{name}: exact {payload}-byte boundary refused: {error}")
            });
            assert_eq!(output.rows.len(), count);
            assert_eq!(output.rows.payload_bytes(), payload);
            let Value::Int(before) = before else {
                panic!("expected count")
            };
            assert_eq!(
                execute(QueryRequest::new(PROBE_COUNT)).unwrap().rows[0]["total"],
                Value::Int(before + count as i64)
            );
        }
    }
    let mut db = Database::new();
    check("database", |request| db.query_request(request));
    let mut db = Database::new();
    let mut tx = db.begin_transaction().unwrap();
    check("transaction", |request| tx.query_request(request));
    tx.commit().unwrap();
    assert_eq!(count(&mut db, PROBE_COUNT), 5);
    let db = ConcurrentDatabase::new(Database::new());
    check("concurrent", |request| db.query_request(request));
    for options in [
        ConcurrentTransactionOptions::optimistic(),
        ConcurrentTransactionOptions::default(),
    ] {
        let db = ConcurrentDatabase::new(Database::new());
        let mut tx = db.begin_transaction(options).unwrap();
        check("concurrent transaction", |request| {
            tx.query_request(request)
        });
        tx.commit().unwrap();
        assert_eq!(
            db.query(PROBE_COUNT).unwrap().rows[0]["total"],
            Value::Int(5)
        );
    }
}
