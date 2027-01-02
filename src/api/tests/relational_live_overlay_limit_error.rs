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

//! A commit the authoritative relational index overlay cannot hold is a
//! typed `LiveOverlayLimitExceeded`, rendered exactly as the untyped
//! `Storage` refusal it replaces (#2057), while the raised 64 MiB / 500K
//! defaults admit ~10 MiB multi-index batch updates cleanly.

use super::*;
use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
use hawdb_storage::relational::RelationalIndexChangeCaptureLimits;
use std::num::NonZeroUsize;

/// Rows in the table, under the 4,096-row demand read of one out-of-core
/// statement. Updating its three indexed columns changes six index entries
/// of about `KEY_BYTES` each per row: about 10 MB, which passes under the
/// 64 MiB / 500K defaults and trips a configured 8 MiB / 100K cap.
const ROWS: i64 = 4_000;
const ROWS_PER_STATEMENT: i64 = 50;
const KEY_BYTES: usize = 400;
const CONFIGURED_MAX_INDEX_ENTRIES: usize = 100_000;
const CONFIGURED_MAX_INDEX_BYTES: usize = 8 * 1024 * 1024;

fn key(prefix: &str, id: i64) -> String {
    format!("'{prefix}{id:06}{}'", "k".repeat(KEY_BYTES))
}

fn config(index: RelationalIndexMode) -> DatabaseConfig {
    DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: index,
        automatic_checkpoint_max_age: std::time::Duration::from_secs(3600),
        ..Default::default()
    }
}

fn narrow_limit_config(index: RelationalIndexMode) -> DatabaseConfig {
    DatabaseConfig {
        relational_index_live_limits: RelationalIndexChangeCaptureLimits {
            max_entries: NonZeroUsize::new(CONFIGURED_MAX_INDEX_ENTRIES).unwrap(),
            max_bytes: NonZeroUsize::new(CONFIGURED_MAX_INDEX_BYTES).unwrap(),
        },
        ..config(index)
    }
}

fn sum(db: &mut Database) -> (Option<Value>, Option<Value>) {
    let rows = db
        .query_sql("SELECT COUNT(*) AS n, MIN(a) AS a FROM wide_index")
        .unwrap()
        .rows
        .into_rows();
    (rows[0].get("n").cloned(), rows[0].get("a").cloned())
}

#[test]
fn default_authoritative_index_limits_admit_wide_batch_updates() {
    let path = unique_test_dir("relational_live_overlay_default_limits");
    {
        let mut db =
            Database::open_with_config(&path, config(RelationalIndexMode::Shadow)).unwrap();
        db.query_sql("CREATE TABLE wide_index (id BIGINT PRIMARY KEY, a TEXT, b TEXT, c TEXT)")
            .unwrap();
        for column in ["a", "b", "c"] {
            db.query_sql(&format!(
                "CREATE INDEX wide_index_{column} ON wide_index ({column})"
            ))
            .unwrap();
        }
        for start in (0..ROWS).step_by(ROWS_PER_STATEMENT as usize) {
            let values = (start..start + ROWS_PER_STATEMENT)
                .map(|id| {
                    format!(
                        "({id}, {}, {}, {})",
                        key("a", id),
                        key("b", id),
                        key("c", id)
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            db.query_sql(&format!(
                "INSERT INTO wide_index (id, a, b, c) VALUES {values}"
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
    }
    let mut db =
        Database::open_with_config(&path, config(RelationalIndexMode::Authoritative)).unwrap();
    db.query_sql(&format!(
        "UPDATE wide_index SET a = b, b = c, c = a WHERE id >= 0 AND id < {ROWS}"
    ))
    .unwrap();
    assert_eq!(sum(&mut db).0, Some(Value::Int(ROWS)));
    drop(db);
    let _ = std::fs::remove_dir_all(path);
}

#[test]
fn a_commit_beyond_the_authoritative_index_capture_limit_is_typed_and_writes_nothing() {
    let path = unique_test_dir("relational_live_overlay_limit_error");
    {
        // Authoritative indexes open from a published index generation.
        let mut db =
            Database::open_with_config(&path, narrow_limit_config(RelationalIndexMode::Shadow))
                .unwrap();
        db.query_sql("CREATE TABLE wide_index (id BIGINT PRIMARY KEY, a TEXT, b TEXT, c TEXT)")
            .unwrap();
        for column in ["a", "b", "c"] {
            db.query_sql(&format!(
                "CREATE INDEX wide_index_{column} ON wide_index ({column})"
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
    }
    let mut db = Database::open_with_config(
        &path,
        narrow_limit_config(RelationalIndexMode::Authoritative),
    )
    .unwrap();
    for start in (0..ROWS).step_by(ROWS_PER_STATEMENT as usize) {
        let values = (start..start + ROWS_PER_STATEMENT)
            .map(|id| {
                format!(
                    "({id}, {}, {}, {})",
                    key("a", id),
                    key("b", id),
                    key("c", id)
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        db.query_sql(&format!(
            "INSERT INTO wide_index (id, a, b, c) VALUES {values}"
        ))
        .unwrap();
    }
    db.checkpoint().unwrap();
    let before = sum(&mut db);
    let epoch = db.commit_epoch().unwrap();

    let error = db
        .query_sql(&format!(
            "UPDATE wide_index SET a = b, b = c, c = a WHERE id >= 0 AND id < {ROWS}"
        ))
        .unwrap_err();

    let HawDBError::LiveOverlayLimitExceeded { limit, .. } = &error else {
        panic!("expected LiveOverlayLimitExceeded: {error:?}");
    };
    assert_eq!(limit.overlay, crate::LiveOverlayKind::Index);
    assert!(limit.single_commit);
    // Index capture stops at its limit without counting the commit.
    assert_eq!((limit.commit_entries, limit.commit_bytes), (None, None));
    assert_eq!((limit.retained_entries, limit.retained_bytes), (None, None));
    assert_eq!(
        (limit.max_entries, limit.max_bytes),
        (CONFIGURED_MAX_INDEX_ENTRIES, CONFIGURED_MAX_INDEX_BYTES)
    );
    assert_eq!(error.code(), "live_overlay_limit_exceeded");
    assert!(!error.is_retryable());
    // Rendered byte for byte as the untyped `Storage` refusal it replaces.
    let message = format!(
        "relational admission failed: authoritative relational index change capture is \
         unavailable: relational index WAL delta cannot be encoded within capture limits: \
         max_entries={CONFIGURED_MAX_INDEX_ENTRIES}, \
         max_bytes={CONFIGURED_MAX_INDEX_BYTES}"
    );
    assert_eq!(
        error.to_string(),
        HawDBError::Storage(message.clone()).to_string()
    );
    assert_eq!(error.to_string(), format!("storage error: {message}"));

    // Nothing was written, the handle is not poisoned, and commits that fit
    // keep succeeding.
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert_eq!(sum(&mut db), before);
    db.query_sql("UPDATE wide_index SET a = b WHERE id = 7")
        .unwrap();
    assert_eq!(db.commit_epoch().unwrap(), epoch + 1);
    drop(db);
    let _ = std::fs::remove_dir_all(path);
}
