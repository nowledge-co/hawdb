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

//! Out-of-core delta admission and WAL byte-limit refusals are typed
//! (`OutOfCoreDeltaLimitExceeded`, `WalLimitExceeded`), render exactly as the
//! untyped `Storage` refusals they replace, never poison the store, and are
//! retryable after a checkpoint exactly when the write alone fits (#2093).

use super::*;
use crate::storage_pressure_defer_bytes;
use crate::{
    ConcurrentDatabase, OutOfCoreDeltaLimitCause, OutOfCoreDeltaLimitError,
    StoragePressureSnapshot, WalLimitCause, WalLimitError,
};
use hawdb_storage::config::StorageResidencyMode;

const DELTA_LIMIT: u64 = 4_000;
const WAL_LIMIT: u64 = 8 * 1024;

fn create_payload(db: &mut Database, bytes: usize) -> Result<QueryOutput> {
    db.query_with_params(
        "CREATE (:Memory {payload: $payload})",
        &BTreeMap::from([("payload".to_string(), Value::String("x".repeat(bytes)))]),
    )
}

fn out_of_core(path: &std::path::Path) -> Database {
    let config = DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        max_out_of_core_delta_bytes: Some(DELTA_LIMIT),
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(path, config).unwrap();
    db.query("CREATE (:Memory)").unwrap();
    db.checkpoint().unwrap();
    assert!(db.storage_residency_report().unwrap().out_of_core);
    db
}

fn delta_limit(error: &HawDBError) -> &OutOfCoreDeltaLimitError {
    match error {
        HawDBError::OutOfCoreDeltaLimitExceeded { limit, .. } => limit,
        other => panic!("expected OutOfCoreDeltaLimitExceeded, got {other:?}"),
    }
}

fn wal_limit(error: &HawDBError) -> &WalLimitError {
    match error {
        HawDBError::WalLimitExceeded { limit, .. } => limit,
        other => panic!("expected WalLimitExceeded, got {other:?}"),
    }
}

#[test]
fn over_limit_delta_refusal_is_typed_retryable_and_succeeds_after_checkpoint() {
    let path = unique_test_dir("ooc_delta_limit_typed");
    let mut db = out_of_core(&path);
    // About 2.9 KB estimated each: the first fits under the 90% deferral
    // threshold, the second projects past the 4,000 byte limit.
    const PAYLOAD: usize = 1_400;
    create_payload(&mut db, PAYLOAD).unwrap();
    let report = db.live_overlay_report().unwrap();
    let pressure = db.storage_pressure_snapshot().unwrap();
    let residency = db.storage_residency_report().unwrap();
    let before_wal = read_test_wal(&path).unwrap();
    let before_epoch = db.commit_epoch().unwrap();

    let error = create_payload(&mut db, PAYLOAD).unwrap_err();
    let limit = delta_limit(&error);
    assert_eq!(limit.cause, OutOfCoreDeltaLimitCause::OverLimit);
    assert_eq!(limit.limit_bytes, DELTA_LIMIT);
    assert!(limit.projected_bytes > DELTA_LIMIT, "{limit:?}");
    // Below the deferral threshold on its own, so a checkpoint makes room.
    assert!(
        limit.mutation_bytes < pressure.delta_defer_bytes.unwrap(),
        "{limit:?}"
    );
    assert!(limit.fits_after_checkpoint);
    assert_eq!(
        limit.projected_bytes,
        limit.current_bytes + limit.mutation_bytes
    );
    // The read-only accessors report the estimate and limit admission used.
    assert_eq!(limit.current_bytes, report.graph_delta_bytes);
    assert_eq!(Some(limit.limit_bytes), report.max_graph_delta_bytes);
    assert_eq!(limit.current_bytes, pressure.delta_bytes);
    assert_eq!(Some(limit.limit_bytes), pressure.max_delta_bytes);
    assert_eq!(
        limit.current_bytes,
        residency.estimated_delta_resident_bytes
    );
    assert_eq!(
        Some(limit.limit_bytes),
        residency.max_out_of_core_delta_bytes
    );
    // Same text as the untyped refusal.
    assert_eq!(
        error.to_string(),
        HawDBError::Storage(format!(
            "out-of-core mutation delta admission rejected {} estimated bytes under the {} \
             byte limit; checkpoint the database or raise max_out_of_core_delta_bytes",
            limit.projected_bytes, limit.limit_bytes
        ))
        .to_string()
    );
    assert_eq!(error.code(), "out_of_core_delta_limit_exceeded");
    assert!(error.is_retryable());
    // Nothing was written and the store is not poisoned.
    assert_eq!(read_test_wal(&path).unwrap(), before_wal);
    assert_eq!(db.commit_epoch().unwrap(), before_epoch);
    assert!(!db.storage_handle_poisoned().unwrap());

    db.checkpoint().unwrap();
    assert_eq!(db.live_overlay_report().unwrap().graph_delta_bytes, 0);
    create_payload(&mut db, PAYLOAD).unwrap();
    assert_eq!(db.query("MATCH (m:Memory) RETURN m").unwrap().rows.len(), 3);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn a_mutation_larger_than_the_delta_limit_is_not_retryable() {
    let path = unique_test_dir("ooc_delta_limit_single");
    let mut db = out_of_core(&path);
    let error = create_payload(&mut db, 4_000).unwrap_err();
    let limit = delta_limit(&error);
    assert_eq!(limit.cause, OutOfCoreDeltaLimitCause::OverLimit);
    assert_eq!(limit.current_bytes, 0);
    assert!(limit.mutation_bytes > DELTA_LIMIT, "{limit:?}");
    assert!(!error.is_retryable());
    assert!(!db.storage_handle_poisoned().unwrap());
    // A checkpoint cannot make room: the same mutation is refused again.
    db.checkpoint().unwrap();
    let again = create_payload(&mut db, 4_000).unwrap_err();
    assert_eq!(again, error);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

/// One live record uses 36 bytes and admitting another estimates 64 more,
/// so the third commit projects to exactly 100 bytes: deferred under a limit
/// of 111 (threshold 100), admitted under 112 (threshold 101).
fn third_create_under(limit: u64) -> (StoragePressureSnapshot, Result<QueryOutput>) {
    let path = unique_test_dir("ooc_delta_defer_boundary");
    let config = DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        max_out_of_core_delta_bytes: Some(limit),
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&path, config).unwrap();
    db.query("CREATE (:Memory)").unwrap();
    db.checkpoint().unwrap();
    db.query("CREATE (:Memory)").unwrap();
    let snapshot = db.storage_pressure_snapshot().unwrap();
    let result = db.query("CREATE (:Memory)");
    if result.is_err() {
        assert!(!db.storage_handle_poisoned().unwrap());
        db.checkpoint().unwrap();
        db.query("CREATE (:Memory)").unwrap();
    }
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
    (snapshot, result)
}

#[test]
fn storage_pressure_deferral_is_typed_at_the_reported_threshold() {
    let (snapshot, result) = third_create_under(111);
    assert_eq!(snapshot.delta_defer_bytes, Some(100));
    assert_eq!(snapshot.delta_bytes, 36);
    let error = result.unwrap_err();
    assert_eq!(
        *delta_limit(&error),
        OutOfCoreDeltaLimitError::new(OutOfCoreDeltaLimitCause::StoragePressure, 36, 64, 111, true)
    );
    assert_eq!(
        error.to_string(),
        "storage error: out-of-core mutation deferred by storage pressure at 100 estimated \
         bytes under the 111 byte limit; checkpoint the database before retrying"
    );
    assert!(error.is_retryable());

    let (snapshot, result) = third_create_under(112);
    assert_eq!(snapshot.delta_defer_bytes, Some(101));
    result.unwrap();
}

/// What the first `CREATE` with `payload` bytes adds to an empty delta,
/// learned from a refusal under a 1 byte limit.
fn delta_mutation_bytes(path: &std::path::Path, payload: usize) -> u64 {
    let mut db = out_of_core(path);
    drop(db);
    db = Database::open_with_config(
        path,
        DatabaseConfig {
            storage_residency_mode: StorageResidencyMode::OutOfCore,
            max_out_of_core_delta_bytes: Some(1),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let error = create_payload(&mut db, payload).unwrap_err();
    let limit = delta_limit(&error);
    assert_eq!(limit.current_bytes, 0);
    limit.mutation_bytes
}

#[test]
fn a_mutation_between_the_deferral_threshold_and_the_limit_is_not_retryable() {
    let path = unique_test_dir("ooc_delta_between_threshold_and_limit");
    let mutation = delta_mutation_bytes(&path, 1_000);
    // Within the limit, but at or past the deferral threshold on its own.
    let limit = mutation + 1;
    assert!(mutation >= storage_pressure_defer_bytes(limit));
    let mut db = Database::open_with_config(
        &path,
        DatabaseConfig {
            storage_residency_mode: StorageResidencyMode::OutOfCore,
            max_out_of_core_delta_bytes: Some(limit),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let error = create_payload(&mut db, 1_000).unwrap_err();
    assert_eq!(
        *delta_limit(&error),
        OutOfCoreDeltaLimitError::new(
            OutOfCoreDeltaLimitCause::StoragePressure,
            0,
            mutation,
            limit,
            false
        )
    );
    assert!(!error.is_retryable());
    assert!(!db.storage_handle_poisoned().unwrap());
    // Indeed a checkpoint does not make room.
    db.checkpoint().unwrap();
    assert_eq!(create_payload(&mut db, 1_000).unwrap_err(), error);
    drop(db);

    // Below the threshold the same mutation is admitted.
    let limit = mutation * 2;
    assert!(mutation < storage_pressure_defer_bytes(limit));
    let mut db = Database::open_with_config(
        &path,
        DatabaseConfig {
            storage_residency_mode: StorageResidencyMode::OutOfCore,
            max_out_of_core_delta_bytes: Some(limit),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    create_payload(&mut db, 1_000).unwrap();
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

fn wal_config() -> DatabaseConfig {
    DatabaseConfig {
        max_wal_replay_bytes: Some(WAL_LIMIT),
        ..DatabaseConfig::default()
    }
}

fn concurrent_create(db: &ConcurrentDatabase, bytes: usize) -> Result<QueryOutput> {
    db.query_with_params(
        "CREATE (:Memory {payload: $payload})",
        &BTreeMap::from([("payload".to_string(), Value::String("x".repeat(bytes)))]),
    )
}

#[test]
fn wal_limit_refusal_is_typed_retryable_and_succeeds_after_checkpoint() {
    let path = unique_test_dir("wal_limit_typed");
    let db = ConcurrentDatabase::open_with_config(&path, wal_config()).unwrap();
    // Fill the WAL to a bit over half of its limit, then append a record
    // that jumps past it from below the 90% deferral threshold.
    while db.storage_pressure_snapshot().unwrap().wal_bytes < WAL_LIMIT / 2 {
        concurrent_create(&db, 256).unwrap();
    }
    let pressure = db.storage_pressure_snapshot().unwrap();
    let before_epoch = db.commit_epoch().unwrap();

    let error = concurrent_create(&db, 4_096).unwrap_err();
    let limit = wal_limit(&error);
    assert_eq!(limit.cause, WalLimitCause::OverLimit);
    assert_eq!(limit.limit_bytes, WAL_LIMIT);
    assert_eq!(limit.current_bytes, pressure.wal_bytes);
    assert_eq!(Some(limit.limit_bytes), pressure.max_wal_bytes);
    assert!(limit.append_bytes > 4_096 && limit.append_bytes <= WAL_LIMIT);
    assert!(limit.fits_after_checkpoint);
    assert_eq!(
        pressure.wal_defer_bytes,
        Some(storage_pressure_defer_bytes(WAL_LIMIT))
    );
    assert_eq!(
        limit.projected_bytes,
        limit.current_bytes + limit.append_bytes
    );
    let HawDBError::WalLimitExceeded { message, .. } = &error else {
        unreachable!()
    };
    // The untyped refusal's exact text, now carried by the typed variant.
    assert_eq!(error.to_string(), format!("storage error: {message}"));
    assert!(
        message.starts_with(&format!(
            "WAL append rejected by storage pressure: state=stop_mutation, \
             projected_wal_bytes={}, max_wal_bytes={WAL_LIMIT}, available_free_space_bytes=",
            limit.projected_bytes
        )),
        "{message}"
    );
    assert!(
        message.ends_with("reasons=wal_hard_limit; checkpoint the database before retrying"),
        "{message}"
    );
    assert_eq!(error.code(), "wal_limit_exceeded");
    assert!(error.is_retryable());
    assert_eq!(db.commit_epoch().unwrap(), before_epoch);

    db.checkpoint().unwrap();
    assert!(db.storage_pressure_snapshot().unwrap().wal_bytes < WAL_LIMIT / 2);
    concurrent_create(&db, 4_096).unwrap();
    drop(db);

    let mut reopened = Database::open_with_config(&path, wal_config()).unwrap();
    assert!(!reopened.storage_handle_poisoned().unwrap());
    let report = reopened.live_overlay_report().unwrap();
    assert_eq!(report.max_wal_bytes, Some(WAL_LIMIT));
    assert_eq!(
        report.wal_bytes,
        reopened.storage_pressure_snapshot().unwrap().wal_bytes
    );
    let rows = reopened
        .query("MATCH (m:Memory) WHERE size(m.payload) = 4096 RETURN m")
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1);
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn a_wal_append_larger_than_the_limit_is_not_retryable() {
    let path = unique_test_dir("wal_limit_single");
    let mut db = Database::open_with_config(&path, wal_config()).unwrap();
    let error = create_payload(&mut db, WAL_LIMIT as usize).unwrap_err();
    let limit = wal_limit(&error);
    assert_eq!(limit.cause, WalLimitCause::OverLimit);
    assert!(limit.append_bytes > WAL_LIMIT, "{limit:?}");
    assert!(!error.is_retryable());
    assert!(!db.storage_handle_poisoned().unwrap());
    // The store still accepts writes that fit.
    create_payload(&mut db, 16).unwrap();
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

fn open_with_wal_limit(path: &std::path::Path, limit: u64) -> Database {
    Database::open_with_config(
        path,
        DatabaseConfig {
            max_wal_replay_bytes: Some(limit),
            ..DatabaseConfig::default()
        },
    )
    .unwrap()
}

/// The smallest WAL limit whose deferral threshold is `threshold`.
fn wal_limit_with_threshold(threshold: u64) -> u64 {
    (threshold..)
        .find(|limit| storage_pressure_defer_bytes(*limit) == threshold)
        .unwrap()
}

#[test]
fn wal_deferral_threshold_bounds_admission_and_retryability() {
    const PAYLOAD: usize = 2_000;
    let path = unique_test_dir("wal_defer_threshold");
    {
        let mut db = Database::open(&path).unwrap();
        db.query("CREATE (:Memory)").unwrap();
        db.checkpoint().unwrap();
    }
    // What the write projects to on the fresh WAL a checkpoint leaves.
    let projected = {
        let mut db = open_with_wal_limit(&path, 256);
        let error = create_payload(&mut db, PAYLOAD).unwrap_err();
        wal_limit(&error).projected_bytes
    };

    // Threshold exactly at the projection: deferred, and since this is the
    // fresh-WAL size, a checkpoint cannot make room.
    let limit = wal_limit_with_threshold(projected);
    assert!(projected < limit);
    let mut db = open_with_wal_limit(&path, limit);
    let snapshot = db.storage_pressure_snapshot().unwrap();
    assert_eq!(snapshot.wal_defer_bytes, Some(projected));
    let error = create_payload(&mut db, PAYLOAD).unwrap_err();
    let refused = wal_limit(&error);
    assert_eq!(refused.cause, WalLimitCause::StoragePressure);
    assert_eq!(refused.projected_bytes, projected);
    assert_eq!(refused.current_bytes, snapshot.wal_bytes);
    assert!(!refused.fits_after_checkpoint);
    assert!(!error.is_retryable());
    assert!(!db.storage_handle_poisoned().unwrap());
    db.checkpoint().unwrap();
    let again = create_payload(&mut db, PAYLOAD).unwrap_err();
    assert_eq!(wal_limit(&again), refused);
    drop(db);

    // One byte more of headroom: the same write is admitted.
    let mut db = open_with_wal_limit(&path, wal_limit_with_threshold(projected + 1));
    assert_eq!(
        db.storage_pressure_snapshot().unwrap().wal_defer_bytes,
        Some(projected + 1)
    );
    create_payload(&mut db, PAYLOAD).unwrap();
    assert_eq!(db.storage_pressure_snapshot().unwrap().wal_bytes, projected);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

fn open_out_of_core(path: &std::path::Path, limit: Option<u64>) -> Database {
    Database::open_with_config(
        path,
        DatabaseConfig {
            storage_residency_mode: StorageResidencyMode::OutOfCore,
            max_out_of_core_delta_bytes: limit,
            ..DatabaseConfig::default()
        },
    )
    .unwrap()
}

/// A WAL whose recovered delta exceeds a smaller limit is refused at open,
/// typed and not retryable (reopening replays the same WAL); reopening with
/// a large enough limit recovers every acknowledged commit (#2093).
#[test]
fn a_replay_refusal_at_open_is_not_retryable_and_a_larger_limit_recovers() {
    let path = unique_test_dir("ooc_delta_replay_refusal");
    {
        let mut db = open_out_of_core(&path, None);
        db.query("CREATE (:Memory {id: 0})").unwrap();
        db.checkpoint().unwrap();
        // Small commits: each fits a small limit on its own, together not.
        for id in 1..=10 {
            db.query(&format!("CREATE (:Memory {{id: {id}}})")).unwrap();
        }
    }
    let limit = 200;
    for _ in 0..2 {
        let error = open_out_of_core(&path, Some(limit))
            .commit_epoch()
            .unwrap_err();
        let refused = delta_limit(&error);
        assert_eq!(refused.cause, OutOfCoreDeltaLimitCause::OverLimit);
        assert_eq!(refused.limit_bytes, limit);
        assert!(refused.projected_bytes > limit, "{refused:?}");
        // Each commit alone would fit, yet a replay refusal is not retryable.
        assert!(refused.mutation_bytes < storage_pressure_defer_bytes(limit));
        assert!(!refused.fits_after_checkpoint);
        assert!(!error.is_retryable());
        assert!(error
            .to_string()
            .starts_with("storage error: out-of-core mutation delta admission rejected"));
    }
    let mut db = open_out_of_core(&path, Some(1024 * 1024));
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(
        db.query("MATCH (m:Memory) RETURN m").unwrap().rows.len(),
        11
    );
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
