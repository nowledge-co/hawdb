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

//! Local embedded filesystem adapters for Stage 2a Cloud storage port
//! contracts (Stage 2c of #2262).
//!
//! Uses `crate::durability` for same-directory temp write, `sync_all`, atomic
//! replacement, and parent-directory sync on native platforms. On
//! `wasm32-unknown-unknown`, only the pure key-formatting helper
//! [`block_object_key`] is exposed.

pub use hawdb_storage_contracts::ports::*;
use hawdb_storage_contracts::ObjectReference;

/// Returns the canonical relative object key for a content-addressed
/// [`ObjectReference`] under [`LocalObjectStorePort`].
pub fn block_object_key(reference: ObjectReference) -> String {
    format!(
        "{}/{}",
        reference.kind.directory(),
        reference.path_component()
    )
}

#[cfg(not(target_arch = "wasm32"))]
mod local {
    use std::fs::{self, OpenOptions};
    use std::io::{self, Write};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use hawdb_integrity::IntegrityHasher;
    use hawdb_storage_contracts::{
        verify_object_reference, BlockReader, ConsumerProgress, ObjectMetadata, ObjectReference,
        ObjectStorePort, ObjectValue, ObjectVersion, ProgressStore, ProgressUpdate, PutCondition,
        StoragePortError, StoragePortResult,
    };
    use serde::{Deserialize, Serialize};

    use super::block_object_key;
    use crate::durability;

    const LOCAL_OBJECT_DOMAIN: &[u8] = b"HAWDB-LOCAL-OBJECT-V1\0";
    const PROGRESS_FORMAT_VERSION: u16 = 1;

    fn io_err(context: &str, error: io::Error) -> StoragePortError {
        StoragePortError::Unavailable(format!("{context}: {error}"))
    }

    fn object_digest_and_version(bytes: &[u8]) -> (hawdb_integrity::Sha256Digest, ObjectVersion) {
        let mut hasher = IntegrityHasher::new();
        hasher.update(LOCAL_OBJECT_DOMAIN);
        hasher.update(&(bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
        let digest = hasher.finish().sha256;
        let version = ObjectVersion::new(digest.to_string());
        (digest, version)
    }

    fn validate_logical_key(key: &str) -> StoragePortResult<Vec<&str>> {
        if key.is_empty() {
            return Err(StoragePortError::InvalidRequest(
                "object key must not be empty".to_owned(),
            ));
        }
        if key.starts_with('/') || key.ends_with('/') {
            return Err(StoragePortError::InvalidRequest(format!(
                "object key must be a relative path without leading or trailing '/': {key:?}"
            )));
        }
        if key.contains('\0') || key.contains('\\') || key.contains(':') {
            return Err(StoragePortError::InvalidRequest(format!(
                "object key contains forbidden path character: {key:?}"
            )));
        }
        let mut segments = Vec::new();
        for segment in key.split('/') {
            if segment.is_empty() || segment == "." || segment == ".." {
                return Err(StoragePortError::InvalidRequest(format!(
                    "object key contains invalid path segment: {key:?}"
                )));
            }
            if segment.chars().any(char::is_control) {
                return Err(StoragePortError::InvalidRequest(format!(
                    "object key contains control character: {key:?}"
                )));
            }
            segments.push(segment);
        }
        Ok(segments)
    }

    fn resolve_key_path(root: &Path, key: &str) -> StoragePortResult<PathBuf> {
        let segments = validate_logical_key(key)?;
        let mut current = root.to_path_buf();
        for (idx, segment) in segments.iter().enumerate() {
            current.push(segment);
            match fs::symlink_metadata(&current) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        return Err(StoragePortError::InvalidRequest(format!(
                            "object key traverses symlink: {key:?}"
                        )));
                    }
                    let is_last = idx + 1 == segments.len();
                    if is_last && meta.is_dir() {
                        return Err(StoragePortError::InvalidRequest(format!(
                            "object key resolves to a directory: {key:?}"
                        )));
                    }
                    if !is_last && !meta.is_dir() {
                        return Err(StoragePortError::InvalidRequest(format!(
                            "object key parent is not a directory: {key:?}"
                        )));
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(io_err("inspect object key path", error)),
            }
        }
        Ok(current)
    }

    fn ensure_parent_dirs(root: &Path, target: &Path) -> StoragePortResult<PathBuf> {
        let parent = target.parent().ok_or_else(|| {
            StoragePortError::InvalidRequest("object key has no parent directory".to_owned())
        })?;
        if parent == root {
            return Ok(parent.to_path_buf());
        }
        let relative = parent.strip_prefix(root).map_err(|_| {
            StoragePortError::InvalidRequest("object key escapes store root".to_owned())
        })?;
        let mut cursor = root.to_path_buf();
        for component in relative.components() {
            cursor.push(component);
            match fs::symlink_metadata(&cursor) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() || !meta.is_dir() {
                        return Err(StoragePortError::InvalidRequest(format!(
                            "object parent path is not a real directory: {}",
                            cursor.display()
                        )));
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    fs::create_dir(&cursor).map_err(|e| io_err("create object dir", e))?;
                    durability::sync_directory(&cursor)
                        .map_err(|e| io_err("sync created object dir", e))?;
                    if let Some(anc) = cursor.parent() {
                        durability::sync_directory(anc)
                            .map_err(|e| io_err("sync parent object dir", e))?;
                    }
                }
                Err(error) => return Err(io_err("inspect object parent dir", error)),
            }
        }
        Ok(cursor)
    }

    fn read_file_and_metadata(path: &Path, key: &str) -> StoragePortResult<Option<ObjectValue>> {
        match fs::read(path) {
            Ok(bytes) => {
                let (sha256, version) = object_digest_and_version(&bytes);
                let byte_length = bytes.len() as u64;
                Ok(Some(ObjectValue {
                    metadata: ObjectMetadata {
                        key: key.to_owned(),
                        version,
                        byte_length,
                        sha256: Some(sha256),
                    },
                    bytes,
                }))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_err("read object file", error)),
        }
    }

    /// Filesystem-backed implementation of [`ObjectStorePort`] using
    /// same-directory temp files, `sync_all`, atomic replacement, and
    /// parent-directory sync.
    pub struct LocalObjectStorePort {
        root: PathBuf,
        write_lock: Mutex<()>,
        temp_seq: AtomicU64,
    }

    impl LocalObjectStorePort {
        /// Opens (creating if needed) a local object store rooted at `root`.
        pub fn open(root: impl Into<PathBuf>) -> StoragePortResult<Self> {
            let root = root.into();
            if root.as_os_str().is_empty() {
                return Err(StoragePortError::InvalidRequest(
                    "store root must not be empty".to_owned(),
                ));
            }
            match fs::symlink_metadata(&root) {
                Ok(meta) => {
                    if !meta.is_dir() {
                        return Err(StoragePortError::InvalidRequest(format!(
                            "store root is not a directory: {}",
                            root.display()
                        )));
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    fs::create_dir_all(&root).map_err(|e| io_err("create store root", e))?;
                    durability::sync_directory(&root).map_err(|e| io_err("sync store root", e))?;
                }
                Err(error) => return Err(io_err("inspect store root", error)),
            }
            Ok(Self {
                root,
                write_lock: Mutex::new(()),
                temp_seq: AtomicU64::new(0),
            })
        }

        pub fn root(&self) -> &Path {
            &self.root
        }

        fn write_atomic(
            &self,
            key: &str,
            path: &Path,
            bytes: &[u8],
        ) -> StoragePortResult<ObjectMetadata> {
            let parent = ensure_parent_dirs(&self.root, path)?;
            let file_name = path.file_name().and_then(|n| n.to_str()).ok_or_else(|| {
                StoragePortError::InvalidRequest("invalid object filename".to_owned())
            })?;
            let seq = self.temp_seq.fetch_add(1, Ordering::Relaxed);
            let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp_path)
                .map_err(|e| io_err("create temp object file", e))?;
            if let Err(error) = file.write_all(bytes).and_then(|()| file.sync_all()) {
                drop(file);
                let _ = fs::remove_file(&tmp_path);
                return Err(io_err("write and sync temp object file", error));
            }
            drop(file);
            if let Err(error) = durability::durable_replace_file_retrying(&tmp_path, path) {
                let _ = fs::remove_file(&tmp_path);
                return Err(io_err("atomically replace object file", error));
            }
            let (sha256, version) = object_digest_and_version(bytes);
            Ok(ObjectMetadata {
                key: key.to_owned(),
                version,
                byte_length: bytes.len() as u64,
                sha256: Some(sha256),
            })
        }
    }

    impl ObjectStorePort for LocalObjectStorePort {
        fn head(&self, key: &str) -> StoragePortResult<Option<ObjectMetadata>> {
            let path = resolve_key_path(&self.root, key)?;
            Ok(read_file_and_metadata(&path, key)?.map(|value| value.metadata))
        }

        fn get(&self, key: &str) -> StoragePortResult<Option<ObjectValue>> {
            let path = resolve_key_path(&self.root, key)?;
            read_file_and_metadata(&path, key)
        }

        fn put(
            &self,
            key: &str,
            bytes: &[u8],
            condition: PutCondition,
        ) -> StoragePortResult<ObjectMetadata> {
            let path = resolve_key_path(&self.root, key)?;
            let _guard = self.write_lock.lock().map_err(|_| {
                StoragePortError::Unavailable("object store lock poisoned".to_owned())
            })?;
            match condition {
                PutCondition::Unconditional => self.write_atomic(key, &path, bytes),
                PutCondition::IfAbsent => {
                    if read_file_and_metadata(&path, key)?.is_some() {
                        return Err(StoragePortError::AlreadyExists {
                            key: key.to_owned(),
                        });
                    }
                    self.write_atomic(key, &path, bytes)
                }
                PutCondition::IfVersionMatches(expected) => {
                    let actual = read_file_and_metadata(&path, key)?.map(|v| v.metadata.version);
                    if actual.as_ref() != Some(&expected) {
                        return Err(StoragePortError::PreconditionFailed {
                            key: key.to_owned(),
                            expected: Some(expected),
                            actual,
                        });
                    }
                    self.write_atomic(key, &path, bytes)
                }
            }
        }

        fn delete(
            &self,
            key: &str,
            expected_version: Option<&ObjectVersion>,
        ) -> StoragePortResult<()> {
            let path = resolve_key_path(&self.root, key)?;
            let _guard = self.write_lock.lock().map_err(|_| {
                StoragePortError::Unavailable("object store lock poisoned".to_owned())
            })?;
            let existing = read_file_and_metadata(&path, key)?.map(|v| v.metadata.version);
            if let Some(expected) = expected_version
                && existing.as_ref() != Some(expected)
            {
                return Err(StoragePortError::PreconditionFailed {
                    key: key.to_owned(),
                    expected: Some(expected.clone()),
                    actual: existing,
                });
            }
            if existing.is_none() {
                return Ok(());
            }
            fs::remove_file(&path).map_err(|e| io_err("remove object file", e))?;
            if let Some(parent) = path.parent() {
                durability::sync_directory(parent)
                    .map_err(|e| io_err("sync parent dir after delete", e))?;
            }
            Ok(())
        }
    }

    /// Digest-verified [`BlockReader`] layered over [`LocalObjectStorePort`].
    pub struct LocalBlockReader {
        store: Arc<LocalObjectStorePort>,
    }

    impl LocalBlockReader {
        pub fn new(store: Arc<LocalObjectStorePort>) -> Self {
            Self { store }
        }

        pub fn open(root: impl Into<PathBuf>) -> StoragePortResult<Self> {
            Ok(Self::new(Arc::new(LocalObjectStorePort::open(root)?)))
        }

        pub fn store(&self) -> &Arc<LocalObjectStorePort> {
            &self.store
        }
    }

    impl BlockReader for LocalBlockReader {
        fn read_block(&self, reference: ObjectReference) -> StoragePortResult<Vec<u8>> {
            let key = block_object_key(reference);
            let value = self
                .store
                .get(&key)?
                .ok_or(StoragePortError::NotFound { key })?;
            verify_object_reference(reference, &value.bytes)?;
            Ok(value.bytes)
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StoredProgressRecord {
        format_version: u16,
        consumer_id: String,
        committed_lsn: u64,
        s3_durable_lsn: Option<u64>,
        checkpoint_lsn: Option<u64>,
    }

    fn progress_object_key(consumer_id: &str) -> StoragePortResult<String> {
        if consumer_id.is_empty() {
            return Err(StoragePortError::InvalidRequest(
                "consumer_id must not be empty".to_owned(),
            ));
        }
        let mut encoded = String::with_capacity(consumer_id.len() * 2);
        for byte in consumer_id.as_bytes() {
            use std::fmt::Write as _;
            let _ = write!(&mut encoded, "{byte:02x}");
        }
        Ok(format!("progress/{encoded}.json"))
    }

    fn validate_watermarks(
        consumer_id: &str,
        committed_lsn: u64,
        s3_durable_lsn: Option<u64>,
        checkpoint_lsn: Option<u64>,
    ) -> StoragePortResult<()> {
        if let Some(s3) = s3_durable_lsn
            && s3 > committed_lsn
        {
            return Err(StoragePortError::InvalidRequest(format!(
                "consumer {consumer_id}: s3_durable_lsn ({s3}) exceeds committed_lsn ({committed_lsn})"
            )));
        }
        if let Some(cp) = checkpoint_lsn
            && cp > committed_lsn
        {
            return Err(StoragePortError::InvalidRequest(format!(
                "consumer {consumer_id}: checkpoint_lsn ({cp}) exceeds committed_lsn ({committed_lsn})"
            )));
        }
        Ok(())
    }

    fn check_monotonic_field(
        consumer_id: &str,
        field: &'static str,
        current: Option<u64>,
        requested: Option<u64>,
    ) -> StoragePortResult<()> {
        if let Some(cur) = current {
            match requested {
                None => {
                    return Err(StoragePortError::WatermarkRegression {
                        consumer_id: consumer_id.to_owned(),
                        field,
                        current: cur,
                        requested: 0,
                    });
                }
                Some(req) if req < cur => {
                    return Err(StoragePortError::WatermarkRegression {
                        consumer_id: consumer_id.to_owned(),
                        field,
                        current: cur,
                        requested: req,
                    });
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Durable, CAS-protected [`ProgressStore`] layered over
    /// [`LocalObjectStorePort`].
    pub struct LocalProgressStore {
        store: Arc<LocalObjectStorePort>,
        update_lock: Mutex<()>,
    }

    impl LocalProgressStore {
        pub fn new(store: Arc<LocalObjectStorePort>) -> Self {
            Self {
                store,
                update_lock: Mutex::new(()),
            }
        }

        pub fn open(root: impl Into<PathBuf>) -> StoragePortResult<Self> {
            Ok(Self::new(Arc::new(LocalObjectStorePort::open(root)?)))
        }

        pub fn store(&self) -> &Arc<LocalObjectStorePort> {
            &self.store
        }

        fn decode_progress(
            &self,
            consumer_id: &str,
            value: ObjectValue,
        ) -> StoragePortResult<ConsumerProgress> {
            let record: StoredProgressRecord =
                serde_json::from_slice(&value.bytes).map_err(|error| {
                    StoragePortError::Unavailable(format!(
                        "corrupt progress record for {consumer_id}: {error}"
                    ))
                })?;
            if record.format_version != PROGRESS_FORMAT_VERSION {
                return Err(StoragePortError::Unavailable(format!(
                    "unsupported progress record format version {} for {consumer_id}",
                    record.format_version
                )));
            }
            if record.consumer_id != consumer_id {
                return Err(StoragePortError::Unavailable(format!(
                    "progress record consumer_id mismatch: expected {consumer_id:?}, found {:?}",
                    record.consumer_id
                )));
            }
            validate_watermarks(
                consumer_id,
                record.committed_lsn,
                record.s3_durable_lsn,
                record.checkpoint_lsn,
            )
            .map_err(|error| {
                StoragePortError::Unavailable(format!(
                    "corrupt progress watermarks for {consumer_id}: {error}"
                ))
            })?;
            Ok(ConsumerProgress {
                consumer_id: record.consumer_id,
                committed_lsn: record.committed_lsn,
                s3_durable_lsn: record.s3_durable_lsn,
                checkpoint_lsn: record.checkpoint_lsn,
                version: value.metadata.version,
            })
        }
    }

    impl ProgressStore for LocalProgressStore {
        fn load_progress(&self, consumer_id: &str) -> StoragePortResult<Option<ConsumerProgress>> {
            let key = progress_object_key(consumer_id)?;
            let Some(value) = self.store.get(&key)? else {
                return Ok(None);
            };
            Ok(Some(self.decode_progress(consumer_id, value)?))
        }

        fn compare_and_swap_progress(
            &self,
            update: ProgressUpdate,
        ) -> StoragePortResult<ConsumerProgress> {
            let key = progress_object_key(&update.consumer_id)?;
            validate_watermarks(
                &update.consumer_id,
                update.committed_lsn,
                update.s3_durable_lsn,
                update.checkpoint_lsn,
            )?;
            let _guard = self.update_lock.lock().map_err(|_| {
                StoragePortError::Unavailable("progress store lock poisoned".to_owned())
            })?;
            let existing = match self.store.get(&key)? {
                Some(value) => Some(self.decode_progress(&update.consumer_id, value)?),
                None => None,
            };
            let current_version = existing.as_ref().map(|p| &p.version);
            if current_version != update.expected_version.as_ref() {
                return Err(StoragePortError::PreconditionFailed {
                    key,
                    expected: update.expected_version,
                    actual: existing.map(|p| p.version),
                });
            }
            if let Some(current) = &existing {
                if update.committed_lsn < current.committed_lsn {
                    return Err(StoragePortError::WatermarkRegression {
                        consumer_id: update.consumer_id,
                        field: "committed_lsn",
                        current: current.committed_lsn,
                        requested: update.committed_lsn,
                    });
                }
                check_monotonic_field(
                    &update.consumer_id,
                    "s3_durable_lsn",
                    current.s3_durable_lsn,
                    update.s3_durable_lsn,
                )?;
                check_monotonic_field(
                    &update.consumer_id,
                    "checkpoint_lsn",
                    current.checkpoint_lsn,
                    update.checkpoint_lsn,
                )?;
            }
            let record = StoredProgressRecord {
                format_version: PROGRESS_FORMAT_VERSION,
                consumer_id: update.consumer_id.clone(),
                committed_lsn: update.committed_lsn,
                s3_durable_lsn: update.s3_durable_lsn,
                checkpoint_lsn: update.checkpoint_lsn,
            };
            let bytes = serde_json::to_vec(&record).map_err(|error| {
                StoragePortError::Unavailable(format!("serialize progress record: {error}"))
            })?;
            let condition = match existing {
                Some(current) => PutCondition::IfVersionMatches(current.version),
                None => PutCondition::IfAbsent,
            };
            let meta = self.store.put(&key, &bytes, condition)?;
            Ok(ConsumerProgress {
                consumer_id: update.consumer_id,
                committed_lsn: update.committed_lsn,
                s3_durable_lsn: update.s3_durable_lsn,
                checkpoint_lsn: update.checkpoint_lsn,
                version: meta.version,
            })
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub use local::{LocalBlockReader, LocalObjectStorePort, LocalProgressStore};

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
