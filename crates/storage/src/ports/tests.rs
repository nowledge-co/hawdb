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

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use hawdb_storage_contracts::{
    BlockReader, ObjectKind, ObjectReference, ObjectStorePort, ProgressStore, ProgressUpdate,
    PutCondition, StoragePortError,
};

use super::{block_object_key, LocalBlockReader, LocalObjectStorePort, LocalProgressStore};

static SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("{prefix}-{}-{nanos}-{seq}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn local_object_store_supports_conditional_writes_delete_and_reopen() {
    let dir = TempDir::new("hawdb-local-object-store");
    let store = LocalObjectStorePort::open(dir.path()).unwrap();
    assert_eq!(store.head("ns/item.bin").unwrap(), None);
    assert_eq!(store.get("ns/item.bin").unwrap(), None);

    let v1 = store.put_if_absent("ns/item.bin", b"first").unwrap();
    assert_eq!(v1.byte_length, 5);
    assert!(v1.sha256.is_some());
    assert_eq!(store.head("ns/item.bin").unwrap().as_ref(), Some(&v1));

    // Duplicate IfAbsent fails closed.
    assert!(matches!(
        store.put_if_absent("ns/item.bin", b"second"),
        Err(StoragePortError::AlreadyExists { .. })
    ));

    // CAS with wrong version fails closed without overwriting.
    let stale_version = hawdb_storage_contracts::ObjectVersion::new("stale-version");
    assert!(matches!(
        store.compare_and_swap("ns/item.bin", stale_version.clone(), b"bad"),
        Err(StoragePortError::PreconditionFailed { .. })
    ));
    assert_eq!(store.get("ns/item.bin").unwrap().unwrap().bytes, b"first");

    // CAS with exact version succeeds and updates metadata consistently across reopen.
    let v2 = store
        .compare_and_swap("ns/item.bin", v1.version.clone(), b"second-payload")
        .unwrap();
    assert_ne!(v1.version, v2.version);
    drop(store);

    let reopened = LocalObjectStorePort::open(dir.path()).unwrap();
    let got = reopened.get("ns/item.bin").unwrap().unwrap();
    assert_eq!(got.metadata, v2);
    assert_eq!(got.bytes, b"second-payload");

    // Delete with stale version fails; delete with matching version removes object.
    assert!(matches!(
        reopened.delete("ns/item.bin", Some(&v1.version)),
        Err(StoragePortError::PreconditionFailed { .. })
    ));
    reopened.delete("ns/item.bin", Some(&v2.version)).unwrap();
    assert_eq!(reopened.head("ns/item.bin").unwrap(), None);
    // Unconditional delete on absent key is idempotent.
    reopened.delete("ns/item.bin", None).unwrap();
}

#[test]
fn local_object_store_rejects_traversal_and_invalid_keys() {
    let dir = TempDir::new("hawdb-local-object-store-keys");
    let store = LocalObjectStorePort::open(dir.path()).unwrap();
    for bad in [
        "",
        "/abs",
        "trailing/",
        "a//b",
        "../escape",
        "a/../b",
        "./local",
        "a\\b",
        "a\0b",
        "c:drive",
        "bad\nkey",
    ] {
        assert!(
            matches!(
                store.put(bad, b"x", PutCondition::Unconditional),
                Err(StoragePortError::InvalidRequest(_))
            ),
            "expected InvalidRequest for key {bad:?}"
        );
        assert!(
            matches!(store.get(bad), Err(StoragePortError::InvalidRequest(_))),
            "expected InvalidRequest for get {bad:?}"
        );
    }
}

#[test]
fn local_block_reader_verifies_digests_and_rejects_tampering() {
    let dir = TempDir::new("hawdb-local-block-reader");
    let store = Arc::new(LocalObjectStorePort::open(dir.path()).unwrap());
    let reader = LocalBlockReader::new(Arc::clone(&store));

    let payload = b"immutable-block-bytes";
    let reference = ObjectReference::for_bytes(ObjectKind::CheckpointBlock, 2, payload);
    let key = block_object_key(reference);
    store.put_if_absent(&key, payload).unwrap();

    assert_eq!(reader.read_block(reference).unwrap(), payload);
    let batch = reader.read_blocks(&[reference, reference]).unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0], payload);

    // Corrupt stored bytes directly on disk -> DigestMismatch.
    let disk_path = dir.path().join(&key);
    fs::write(&disk_path, b"tampered-block-bytes").unwrap();
    assert!(matches!(
        reader.read_block(reference),
        Err(StoragePortError::DigestMismatch { .. })
    ));

    // Missing object -> NotFound.
    let missing = ObjectReference::for_bytes(ObjectKind::CheckpointBlock, 2, b"absent");
    assert!(matches!(
        reader.read_block(missing),
        Err(StoragePortError::NotFound { .. })
    ));
}

#[test]
fn local_progress_store_enforces_monotonic_cas_reopen_and_corruption_fail_closed() {
    let dir = TempDir::new("hawdb-local-progress-store");
    let store = Arc::new(LocalObjectStorePort::open(dir.path()).unwrap());
    let progress = LocalProgressStore::new(Arc::clone(&store));

    assert_eq!(progress.load_progress("consumer-a").unwrap(), None);

    // Invalid watermark ordering fails closed.
    assert!(matches!(
        progress.compare_and_swap_progress(ProgressUpdate {
            consumer_id: "consumer-a".to_owned(),
            expected_version: None,
            committed_lsn: 10,
            s3_durable_lsn: Some(11),
            checkpoint_lsn: None,
        }),
        Err(StoragePortError::InvalidRequest(_))
    ));

    let p1 = progress
        .compare_and_swap_progress(ProgressUpdate {
            consumer_id: "consumer-a".to_owned(),
            expected_version: None,
            committed_lsn: 10,
            s3_durable_lsn: Some(8),
            checkpoint_lsn: Some(5),
        })
        .unwrap();

    // Stale expected_version rejected.
    assert!(matches!(
        progress.compare_and_swap_progress(ProgressUpdate {
            consumer_id: "consumer-a".to_owned(),
            expected_version: None,
            committed_lsn: 12,
            s3_durable_lsn: Some(8),
            checkpoint_lsn: Some(5),
        }),
        Err(StoragePortError::PreconditionFailed { .. })
    ));

    // Regressing any watermark rejected even with matching version.
    assert!(matches!(
        progress.compare_and_swap_progress(ProgressUpdate {
            consumer_id: "consumer-a".to_owned(),
            expected_version: Some(p1.version.clone()),
            committed_lsn: 9,
            s3_durable_lsn: Some(8),
            checkpoint_lsn: Some(5),
        }),
        Err(StoragePortError::WatermarkRegression {
            field: "committed_lsn",
            ..
        })
    ));
    assert!(matches!(
        progress.compare_and_swap_progress(ProgressUpdate {
            consumer_id: "consumer-a".to_owned(),
            expected_version: Some(p1.version.clone()),
            committed_lsn: 12,
            s3_durable_lsn: Some(7),
            checkpoint_lsn: Some(5),
        }),
        Err(StoragePortError::WatermarkRegression {
            field: "s3_durable_lsn",
            ..
        })
    ));
    assert!(matches!(
        progress.compare_and_swap_progress(ProgressUpdate {
            consumer_id: "consumer-a".to_owned(),
            expected_version: Some(p1.version.clone()),
            committed_lsn: 12,
            s3_durable_lsn: Some(8),
            checkpoint_lsn: None,
        }),
        Err(StoragePortError::WatermarkRegression {
            field: "checkpoint_lsn",
            ..
        })
    ));

    // Monotonic advance persists across reopen.
    let p2 = progress
        .compare_and_swap_progress(ProgressUpdate {
            consumer_id: "consumer-a".to_owned(),
            expected_version: Some(p1.version),
            committed_lsn: 20,
            s3_durable_lsn: Some(15),
            checkpoint_lsn: Some(12),
        })
        .unwrap();
    drop(progress);
    drop(store);

    let reopened = LocalProgressStore::open(dir.path()).unwrap();
    assert_eq!(reopened.load_progress("consumer-a").unwrap(), Some(p2));

    // Corrupt progress file fails closed.
    let progress_dir = dir.path().join("progress");
    for entry in fs::read_dir(&progress_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) == Some("json") {
            fs::write(path, b"{not valid json").unwrap();
        }
    }
    assert!(matches!(
        reopened.load_progress("consumer-a"),
        Err(StoragePortError::Unavailable(_))
    ));
}
