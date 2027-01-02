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

//! Non-store-handle paths that publish a checkpoint on a non-branch durable
//! store: opening a legacy project (its bootstrap checkpoint) and offline
//! derived-artifact repair. A failure once the manifest write has begun must
//! fail the operation, and the next attempt must see every acknowledged row.
#![cfg(feature = "test-support")]

use crate::{Database, Value};
use hawdb_storage::store::{set_checkpoint_failpoint, CheckpointPublishStage};
use std::collections::BTreeMap;
use std::path::PathBuf;

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        Self(unique_test_dir(name))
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

fn unique_test_dir(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb_ckpt_publication_{name}_{nanos}"))
}

#[derive(Clone, Copy, Debug)]
enum ManifestFailure {
    PublishedFailpoint,
    DirectorySyncAfterRename,
}

fn arm(failure: ManifestFailure) {
    match failure {
        ManifestFailure::PublishedFailpoint => {
            set_checkpoint_failpoint(Some(CheckpointPublishStage::ManifestPublished))
        }
        ManifestFailure::DirectorySyncAfterRename => {
            hawdb_storage::durable_manifest::fail_next_manifest_sync_after_rename()
        }
    }
}

fn disarm() {
    set_checkpoint_failpoint(None);
}

fn ids(db: &mut Database) -> Vec<i64> {
    db.query("MATCH (n:Memory) RETURN n.id AS id ORDER BY id")
        .unwrap()
        .rows
        .iter()
        .map(|row| match &row["id"] {
            Value::Int(id) => *id,
            other => panic!("unexpected id {other:?}"),
        })
        .collect()
}

#[test]
fn legacy_bootstrap_checkpoint_failure_after_manifest_write_fails_open_and_reopen_recovers() {
    for failure in [
        ManifestFailure::PublishedFailpoint,
        ManifestFailure::DirectorySyncAfterRename,
    ] {
        let path = TestDir::new(&format!("bootstrap_{failure:?}"));
        {
            let mut catalog = hawdb_storage::schema::Catalog::default();
            let mut legacy = hawdb_storage::store::GraphStore::open(&path, &mut catalog).unwrap();
            for id in 0..3 {
                legacy
                    .create_node(
                        &mut catalog,
                        "Memory",
                        BTreeMap::from([("id".into(), Value::Int(id))]),
                    )
                    .unwrap();
            }
        }
        arm(failure);
        let error = Database::open(&path).err();
        disarm();
        let error = error.unwrap_or_else(|| {
            panic!("{failure:?}: the bootstrap checkpoint did not reach the manifest write")
        });
        assert!(
            matches!(error, hawdb_core::error::HawDBError::StorageIntegrity(_)),
            "{failure:?}: {error:?}"
        );

        let mut db = Database::open(&path).unwrap();
        assert_eq!(ids(&mut db), vec![0, 1, 2], "{failure:?}");
        db.query("CREATE (:Memory {id: 3})").unwrap();
        db.checkpoint().unwrap();
        drop(db);
        let mut db = Database::open(&path).unwrap();
        assert_eq!(ids(&mut db), vec![0, 1, 2, 3], "{failure:?}");
    }
}
