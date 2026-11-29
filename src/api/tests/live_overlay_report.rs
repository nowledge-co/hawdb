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

//! `Database::live_overlay_report`: overlay occupancy grows with writes, is
//! bounded by the reported limits (the public defaults on a default
//! configuration) and empties after a checkpoint.

use super::*;
use crate::store::StorageResidencyMode;

fn durable(path: &std::path::Path, residency: StorageResidencyMode) -> Database {
    Database::open_with_config(
        path,
        DatabaseConfig {
            storage_residency_mode: residency,
            ..DatabaseConfig::default()
        },
    )
    .unwrap()
}

#[test]
fn in_memory_database_reports_no_overlay() {
    let db = Database::new();
    let report = db.live_overlay_report().unwrap();
    assert_eq!(report.row_entries, 0);
    assert_eq!(report.max_row_entries, None);
    assert_eq!(report.max_index_entries, None);
    assert_eq!(report.max_graph_delta_bytes, None);
}

#[test]
fn relational_overlays_grow_within_default_limits_and_drain_on_checkpoint() {
    let path = unique_test_dir("live_overlay_relational");
    let mut db = durable(&path, StorageResidencyMode::OutOfCore);
    db.query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.query_sql("CREATE INDEX docs_body ON docs (body)")
        .unwrap();
    db.checkpoint().unwrap();
    for id in 0..200 {
        db.query_sql(&format!("INSERT INTO docs VALUES ({id}, 'body {id}')"))
            .unwrap();
    }
    let report = db.live_overlay_report().unwrap();
    assert!(report.out_of_core);
    assert!(report.row_entries > 0, "{report:?}");
    assert_eq!(
        report.max_row_entries,
        Some(crate::DEFAULT_MAX_RELATIONAL_ROW_CHANGES as u64)
    );
    assert_eq!(
        report.max_row_resident_bytes,
        Some(crate::DEFAULT_MAX_RELATIONAL_ROW_CHANGE_BYTES as u64)
    );
    // The default `RelationalIndexMode::Materialized` keeps relational
    // indexes resident and publishes no persistent index generation, so no
    // index overlay serves and it reports no limit.
    assert_eq!(report.max_index_entries, None, "{report:?}");
    assert_eq!(report.max_index_encoded_bytes, None, "{report:?}");
    assert_eq!(report.index_entries, 0, "{report:?}");
    assert!(report.row_entries <= report.max_row_entries.unwrap());
    assert!(report.wal_bytes > 0);
    db.checkpoint().unwrap();
    let drained = db.live_overlay_report().unwrap();
    assert_eq!(drained.row_entries, 0, "{drained:?}");
    assert_eq!(drained.index_entries, 0, "{drained:?}");
    assert!(drained.wal_bytes < report.wal_bytes, "{drained:?}");
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn out_of_core_graph_delta_grows_and_drains_on_checkpoint() {
    let path = unique_test_dir("live_overlay_graph");
    let mut db = durable(&path, StorageResidencyMode::OutOfCore);
    db.query("CREATE (:Seed {id: 0})").unwrap();
    db.checkpoint().unwrap();
    let before = db.live_overlay_report().unwrap();
    for id in 1..200 {
        db.query(&format!("CREATE (:Memory {{id: {id}, body: 'text {id}'}})"))
            .unwrap();
    }
    let report = db.live_overlay_report().unwrap();
    assert!(report.out_of_core);
    assert!(
        report.graph_delta_bytes > before.graph_delta_bytes,
        "{report:?}"
    );
    assert!(report.max_graph_delta_bytes.is_some(), "{report:?}");
    db.checkpoint().unwrap();
    let drained = db.live_overlay_report().unwrap();
    assert!(
        drained.graph_delta_bytes < report.graph_delta_bytes,
        "{drained:?}"
    );
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn resident_store_reports_no_graph_delta_limit() {
    let path = unique_test_dir("live_overlay_resident");
    let mut db = durable(&path, StorageResidencyMode::Materialized);
    db.query("CREATE (:Memory {id: 1})").unwrap();
    let report = db.live_overlay_report().unwrap();
    assert!(!report.out_of_core);
    assert_eq!(report.graph_delta_bytes, 0);
    assert_eq!(report.max_graph_delta_bytes, None);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

/// With persistent relational index generations (`DemandPaged`), the index
/// overlay serves after a checkpoint publishes one: its limits are the public
/// defaults, inserts occupy it and a checkpoint drains it.
#[test]
fn index_overlay_serves_with_persistent_relational_indexes() {
    let path = unique_test_dir("live_overlay_index_demand_paged");
    let config = DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: hawdb_storage::config::RelationalIndexMode::DemandPaged,
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&path, config).unwrap();
    db.query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.query_sql("CREATE INDEX docs_body ON docs (body)")
        .unwrap();
    for id in 0..20 {
        db.query_sql(&format!("INSERT INTO docs VALUES ({id}, 'seed {id}')"))
            .unwrap();
    }
    db.checkpoint().unwrap();
    for id in 20..220 {
        db.query_sql(&format!("INSERT INTO docs VALUES ({id}, 'body {id}')"))
            .unwrap();
    }
    let report = db.live_overlay_report().unwrap();
    assert_eq!(
        report.max_index_entries,
        Some(crate::DEFAULT_MAX_RELATIONAL_INDEX_CHANGES as u64),
        "{report:?}"
    );
    assert_eq!(
        report.max_index_encoded_bytes,
        Some(crate::DEFAULT_MAX_RELATIONAL_INDEX_CHANGE_BYTES as u64)
    );
    assert!(report.index_entries > 0, "{report:?}");
    assert!(report.index_encoded_bytes > 0, "{report:?}");
    db.checkpoint().unwrap();
    let drained = db.live_overlay_report().unwrap();
    assert_eq!(drained.index_entries, 0, "{drained:?}");
    assert_eq!(drained.index_encoded_bytes, 0, "{drained:?}");
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
