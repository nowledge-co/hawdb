// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{
    backend::{Cell, Factory},
    tpcc::Tpcc,
    workload::{Line, Outcome, Request, Scale, Workload},
};
static DIRECTORY_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
fn directory() -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "oltp-test-{}-{}-{}",
        std::process::id(),
        DIRECTORY_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&path).unwrap();
    path
}
#[test]
fn frozen_inputs_are_bounded_and_tampering_is_refused() {
    let mut m = Manifest::default();
    m.freeze().unwrap();
    m.validate().unwrap();
    let original = m.traces.clone();
    m.freeze().unwrap();
    assert_eq!(original, m.traces);
    m.traces[0].pop();
    assert!(m.validate().is_err());
    m.clients = 0;
    assert!(m.freeze().is_err());
}

#[test]
fn failed_backend_is_retained_and_the_other_backend_still_runs() {
    let root = directory();
    std::fs::write(root.join("hawdb-0"), b"owned refusal fixture").unwrap();
    let mut m = Manifest {
        scale: Scale {
            warehouses: 1,
            districts: 1,
            customers: 10,
            items: 15,
        },
        transactions: 5,
        warmup: 0,
        ..Manifest::default()
    };
    m.freeze().unwrap();
    let report = runner::compare(&m, &root, "compare", 1, backend::Settings::default()).unwrap();
    assert!(!report.verified);
    assert_eq!(report.failed_runs.len(), 1);
    assert_eq!(report.failed_runs[0].backend, "hawdb");
    assert_eq!(report.failed_runs[0].expected_requests, 5);
    assert_eq!(report.failed_runs[0].completed_requests, None);
    assert_eq!(report.runs.len(), 1);
    assert_eq!(report.runs[0].backend, "sqlite");
    assert_eq!(report.runs[0].samples.len(), 5);
    assert!(root.join("hawdb-0.failure.json").is_file());
    assert_eq!(
        std::fs::read(root.join("hawdb-0")).unwrap(),
        b"owned refusal fixture"
    );
}

#[test]
fn sqlite_parameter_positions_do_not_depend_on_sql_order_or_literals() {
    let root = directory();
    let f = Factory::open("sqlite", &root.join("db"), backend::Settings::default()).unwrap();
    let mut s = f.connect().unwrap();
    s.query(
        "CREATE TABLE positions (id BIGINT PRIMARY KEY, value TEXT)",
        &[],
    )
    .unwrap();
    s.query(
        "INSERT INTO positions VALUES ($1,$2)",
        &[1.into(), "before".into()],
    )
    .unwrap();
    s.query(
        "UPDATE positions SET value=$2 WHERE id=$1",
        &[1.into(), "after".into()],
    )
    .unwrap();
    assert_eq!(
        s.query(
            "SELECT value,'$1' AS literal FROM positions WHERE id=$1",
            &[1.into()]
        )
        .unwrap(),
        vec![vec!["after".into(), "$1".into()]]
    );
}
#[test]
fn both_adapters_business_effects_and_expected_rollback() {
    for backend in ["sqlite", "hawdb"] {
        let root = directory();
        let f = Factory::open(backend, &root.join("db"), backend::Settings::default()).unwrap();
        let mut s = f.connect().unwrap();
        let scale = Scale {
            warehouses: 2,
            districts: 1,
            customers: 10,
            items: 15,
        };
        Tpcc.load(&mut *s, &scale).unwrap();
        let before = Tpcc.validate(&mut *s, &scale, None).unwrap();
        let invalid = Request::NewOrder {
            warehouse: 1,
            district: 1,
            customer: 1,
            lines: vec![
                Line {
                    item: 1,
                    warehouse: 2,
                    quantity: 5,
                },
                Line {
                    item: 16,
                    warehouse: 1,
                    quantity: 1,
                },
            ],
        };
        s.begin(false).unwrap();
        assert_eq!(
            Tpcc.execute(&mut *s, &invalid, 1, &scale).unwrap(),
            Outcome::ExpectedRollback
        );
        s.rollback().unwrap();
        assert_eq!(before, Tpcc.validate(&mut *s, &scale, None).unwrap());
        s.begin(false).unwrap();
        let outcome = Tpcc
            .execute(
                &mut *s,
                &Request::NewOrder {
                    warehouse: 1,
                    district: 1,
                    customer: 1,
                    lines: vec![Line {
                        item: 1,
                        warehouse: 2,
                        quantity: 5,
                    }],
                },
                2,
                &scale,
            )
            .unwrap();
        assert_eq!(outcome, Outcome::Committed(vec![11.into(), 575.into()]));
        s.commit().unwrap();
        assert_eq!(s.query("SELECT ol_quantity,ol_amount,ol_supply_w_id FROM tpcc_order_line WHERE ol_w_id=1 AND ol_d_id=1 AND ol_o_id=11",&[]).unwrap(),vec![vec![Cell::Int(5),Cell::Int(505),Cell::Int(2)]]);
        assert_eq!(s.query("SELECT s_quantity,s_ytd,s_order_cnt,s_remote_cnt FROM tpcc_stock WHERE s_w_id=2 AND s_i_id=1",&[]).unwrap(),vec![vec![95.into(),5.into(),1.into(),1.into()]]);
        s.begin(false).unwrap();
        Tpcc.execute(
            &mut *s,
            &Request::Payment {
                warehouse: 1,
                district: 1,
                customer_warehouse: 2,
                customer_district: 1,
                customer: 10,
                by_name: false,
                amount: 123,
            },
            3,
            &scale,
        )
        .unwrap();
        s.commit().unwrap();
        s.begin(false).unwrap();
        Tpcc.execute(
            &mut *s,
            &Request::Delivery {
                warehouse: 1,
                carrier: 5,
            },
            4,
            &scale,
        )
        .unwrap();
        s.commit().unwrap();
        assert_eq!(s.query("SELECT c_data,c_balance,c_ytd_payment,c_payment_cnt FROM tpcc_customer WHERE c_w_id=2 AND c_d_id=1 AND c_id=10",&[]).unwrap(),vec![vec!["10 1 2 1 1 123|".into(),(-1123).into(),1123.into(),2.into()]]);
        assert_eq!(s.query("SELECT c_balance,c_delivery_cnt FROM tpcc_customer WHERE c_w_id=1 AND c_d_id=1 AND c_id=8",&[]).unwrap(),vec![vec![9000.into(),1.into()]]);
        s.query(
            "UPDATE tpcc_stock SET s_quantity=15 WHERE s_w_id=1 AND s_i_id=1",
            &[],
        )
        .unwrap();
        s.begin(true).unwrap();
        assert_eq!(
            Tpcc.execute(
                &mut *s,
                &Request::StockLevel {
                    warehouse: 1,
                    district: 1,
                    threshold: 20
                },
                5,
                &scale,
            )
            .unwrap(),
            Outcome::Committed(vec![1.into()])
        );
        assert_eq!(
            Tpcc.execute(
                &mut *s,
                &Request::OrderStatus {
                    warehouse: 1,
                    district: 1,
                    customer: 1,
                    by_name: false
                },
                6,
                &scale,
            )
            .unwrap(),
            Outcome::Committed(vec![
                (-1000).into(),
                11.into(),
                Cell::Null,
                1.into(),
                2.into(),
                5.into(),
                505.into(),
                Cell::Null
            ])
        );
        s.commit().unwrap();
        s.query(
            "UPDATE tpcc_stock SET s_quantity=100 WHERE s_w_id=1 AND s_i_id=1",
            &[],
        )
        .unwrap();
        Tpcc.validate(&mut *s, &scale, None).unwrap();
    }
    // Run after the adapter handles close. A separate parallel fixture can
    // exhaust the 256-descriptor macOS default during initial publication.
    wide_rows_survive_checkpoint_and_fresh_handles();
}

#[test]
fn both_engines_match_all_five_transactions_and_reopen() {
    let root = directory();
    let mut m = Manifest {
        scale: Scale {
            warehouses: 1,
            districts: 1,
            customers: 10,
            items: 15,
        },
        transactions: 100,
        warmup: 5,
        ..Manifest::default()
    };
    m.freeze().unwrap();
    let report = runner::compare(&m, &root, "compare", 1, backend::Settings::default()).unwrap();
    assert!(report.verified);
    diff::tests::check_report(&m, &report);
    for run in report.runs {
        if run.backend == "sqlite" {
            assert!(run
                .store_files
                .iter()
                .any(|(path, _)| path.ends_with("-wal")));
        }
        for stat in run.stats.values() {
            assert!(stat.committed + stat.expected_rollbacks > 0)
        }
        assert_eq!(run.validation_digest, run.reopen_digest);
    }
}
#[test]
fn two_clients_share_storage_without_partial_transactions() {
    let root = directory();
    let mut m = Manifest {
        scale: Scale {
            warehouses: 1,
            districts: 1,
            customers: 10,
            items: 15,
        },
        clients: 2,
        transactions: 20,
        warmup: 2,
        ..Manifest::default()
    };
    m.freeze().unwrap();
    let report = runner::compare(&m, &root, "compare", 1, backend::Settings::default()).unwrap();
    assert_eq!(report.runs.len(), 2);
    assert!(diff::compare(&m, &report, &report).is_ok());
    assert!(report.runs.iter().all(|r| r.samples.len() == 40));
}

#[test]
fn missing_valid_items_are_fatal_and_only_the_final_sentinel_can_abort() {
    for backend in ["sqlite", "hawdb"] {
        let root = directory();
        let f = Factory::open(backend, &root.join("db"), backend::Settings::default()).unwrap();
        let mut s = f.connect().unwrap();
        let scale = Scale {
            warehouses: 1,
            districts: 1,
            customers: 10,
            items: 15,
        };
        Tpcc.load(&mut *s, &scale).unwrap();
        let before = Tpcc.validate(&mut *s, &scale, None).unwrap();
        for (missing, sentinel) in [
            (Some(1), false),
            (Some(5), false),
            (Some(1), true),
            (None, true),
        ] {
            let request = Request::NewOrder {
                warehouse: 1,
                district: 1,
                customer: 1,
                lines: (1..=5)
                    .map(|item| Line {
                        item: if sentinel && item == 5 {
                            scale.items + 1
                        } else {
                            item
                        },
                        warehouse: 1,
                        quantity: 5,
                    })
                    .collect(),
            };
            request.validate(&scale).unwrap();
            s.begin(false).unwrap();
            if let Some(item) = missing {
                s.query("DELETE FROM tpcc_item WHERE i_id=$1", &[item.into()])
                    .unwrap();
            }
            let outcome = Tpcc.execute(&mut *s, &request, 1000001, &scale);
            if missing.is_some() {
                let error = outcome.unwrap_err();
                assert!(!error.retryable);
                assert!(error.to_string().contains("missing valid New-Order item"));
            } else {
                assert_eq!(outcome.unwrap(), Outcome::ExpectedRollback);
            }
            s.rollback().unwrap();
            assert_eq!(before, Tpcc.validate(&mut *s, &scale, None).unwrap());
        }
    }
}

#[test]
fn grouped_validated_runs_measure_only_post_warmup_writes() {
    let mut m = Manifest {
        scale: Scale {
            warehouses: 2,
            districts: 1,
            customers: 10,
            items: 15,
        },
        transactions: 25,
        warmup: 10,
        ..Manifest::default()
    };
    m.freeze().unwrap();
    let settings = backend::Settings {
        validated: true,
        reads: backend::ReadMode::Snapshot,
        adaptive: true,
        durability: backend::Durability::Strict,
        shared_write_retries: 0,
    };
    let report = runner::compare(&m, &directory(), "compare", 1, settings).unwrap();
    assert!(report.verified, "{:?}", report.failed_runs);
    assert!(report.durability.contains("adaptive"));
    assert!(report.durability.contains("published snapshot"));
    assert!(report.durability.contains("validated"));
    assert_eq!(
        report.durability.contains("fullfsync=ON"),
        cfg!(target_os = "macos")
    );
    let haw = &report.runs[0];
    let group = haw.group_commit.as_ref().unwrap();
    assert!(group.syncs > 0);
    assert_eq!(group.syncs, group.entries);
    assert!(group.entries <= m.transactions as u64);
    assert!(report.runs[1].group_commit.is_none());
    let baseline =
        runner::compare(&m, &directory(), "compare", 1, backend::Settings::default()).unwrap();
    assert!(baseline.verified);
    assert!(baseline.runs.iter().all(|r| r.group_commit.is_none()));
    assert_eq!(haw.validation_digest, baseline.runs[0].validation_digest);
    assert!(diff::compare(&m, &baseline, &report).is_err());
    let shared = runner::compare(
        &m,
        &directory(),
        "compare",
        1,
        backend::Settings {
            shared_write_retries: 2,
            ..settings
        },
    )
    .unwrap();
    assert!(shared.verified, "{:?}", shared.failed_runs);
    assert_eq!(haw.validation_digest, shared.runs[0].validation_digest);
    assert!(shared.durability.contains("2 shared write retries"));
    assert!(diff::compare(&m, &report, &shared).is_err());
}

#[test]
fn buffered_runs_are_explicit_and_incompatible_with_group_sync() {
    let mut settings = backend::Settings {
        durability: backend::Durability::Buffered,
        ..Default::default()
    };
    let mut m = Manifest {
        scale: Scale {
            warehouses: 1,
            districts: 1,
            customers: 10,
            items: 15,
        },
        transactions: 20,
        warmup: 2,
        ..Manifest::default()
    };
    m.freeze().unwrap();
    let report = runner::compare(&m, &directory(), "compare", 1, settings).unwrap();
    assert!(report.verified, "{:?}", report.failed_runs);
    assert!(report.durability.contains("SyncOnCheckpoint"));
    assert!(report.durability.contains("WAL/NORMAL"));
    settings.adaptive = true;
    assert!(settings.validate().is_err());
}

#[test]
fn read_only_request_pins_one_publication_and_rejects_writes() {
    let factory = Factory::open(
        "hawdb",
        &directory().join("db"),
        backend::Settings {
            reads: backend::ReadMode::Snapshot,
            ..Default::default()
        },
    )
    .unwrap();
    let mut writer = factory.connect().unwrap();
    writer
        .query(
            "CREATE TABLE counters (id BIGINT PRIMARY KEY, amount BIGINT)",
            &[],
        )
        .unwrap();
    writer
        .query("INSERT INTO counters VALUES (1, 10)", &[])
        .unwrap();
    let mut reader = factory.connect().unwrap();
    let read = "SELECT amount FROM counters WHERE id=$1";
    let update = "UPDATE counters SET amount=amount+1 WHERE id=1";
    reader.begin(true).unwrap();
    assert_eq!(
        reader.query(read, &[1.into()]).unwrap(),
        vec![vec![Cell::Int(10)]]
    );
    writer.begin(false).unwrap();
    writer.query(update, &[]).unwrap();
    writer.commit().unwrap();
    assert_eq!(
        reader.query(read, &[1.into()]).unwrap(),
        vec![vec![Cell::Int(10)]]
    );
    reader.commit().unwrap();
    reader.begin(true).unwrap();
    assert!(reader.query(update, &[]).is_err());
    reader.rollback().unwrap();
    reader.begin(true).unwrap();
    assert_eq!(
        reader.query(read, &[1.into()]).unwrap(),
        vec![vec![Cell::Int(11)]]
    );
    reader.commit().unwrap();
}

fn wide_rows_survive_checkpoint_and_fresh_handles() {
    let root = directory();
    let text = "ab".repeat(4096);
    for pass in 0..3 {
        let Factory::Hawdb(db, ..) =
            Factory::open("hawdb", &root.join("db"), backend::Settings::default()).unwrap()
        else {
            unreachable!()
        };
        if pass == 0 {
            db.query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT)")
                .unwrap();
            for i in 1..=3 {
                db.query_sql_with_params(
                    "INSERT INTO docs VALUES ($1,$2)",
                    &[hawdb::Value::Int(i), hawdb::Value::String(text.clone())],
                )
                .unwrap();
            }
        }
        let read = db.begin_read_transaction().unwrap();
        let rows = read
            .query_sql("SELECT body FROM docs WHERE id >= 1 ORDER BY id LIMIT 3")
            .unwrap();
        assert_eq!(rows.value_rows().count(), 3);
        for row in rows.value_rows() {
            assert_eq!(row[0], hawdb::Value::String(text.clone()));
        }
        drop(read);
        if pass == 1 {
            db.checkpoint().unwrap();
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn shared_admission_always_leaves_a_protected_retry() {
    let mut settings = backend::Settings {
        shared_write_retries: runner::MAX_RETRIES - 1,
        ..Default::default()
    };
    settings.validate().unwrap();
    settings.shared_write_retries += 1;
    assert!(settings.validate().is_err());
}
