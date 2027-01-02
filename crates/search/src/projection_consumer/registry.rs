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

use super::{SearchProjectionConsumerId, SearchProjectionConsumerState};
use hawdb_core::{HawDBError, Result, Uuid};
use hawdb_integrity::IntegrityHasher;
use hawdb_storage::file_io::{File, OpenOptions};
use hawdb_storage::ports::{ObjectStorePort, ObjectVersion, PutCondition, StoragePortError};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

pub const MAX_CONSUMERS: usize = 64;
const MAX_REGISTRY_BYTES: usize = 64 * 1024;
const REGISTRY_FILE: &str = "projection_consumers.meta";
/// Logical object key matching the embedded [`REGISTRY_FILE`] envelope.
pub const REGISTRY_OBJECT_KEY: &str = REGISTRY_FILE;
const PROTOCOL: &str = "hawdb-projection-consumers-v2";

/// Outcome of loading [`ConsumerRegistry`] through an [`ObjectStorePort`].
///
/// Preserves the object's conditional-write version token even when decoding
/// fails closed so callers do not blindly overwrite an existing corrupt object
/// with `PutCondition::IfAbsent`.
#[derive(Debug)]
pub struct LoadedConsumerRegistry {
    pub registry: ConsumerRegistry,
    pub version: Option<ObjectVersion>,
}

// Declaration order is lexicographic for canonical payload serialization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub checkpoint_uuid: String,
    pub durable_complete_through_epoch: u64,
    pub expires_at_commit_epoch: u64,
    pub id: String,
    pub max_idle_commits: u64,
    pub projection_uuid: String,
    pub registration_uuid: String,
    pub snapshot_encoded_len: u64,
    pub snapshot_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    #[serde(deserialize_with = "bounded_records")]
    consumers: Vec<Record>,
    database_uuid: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    protocol: String,
    payload: Payload,
    payload_sha256: String,
}

#[derive(Debug, Default)]
pub struct ConsumerRegistry {
    /// Process-local original custody; refreshing the durable cache must not
    /// discard an unfinished preparation or cleanup operation.
    pub recovery: BTreeMap<String, crate::consumer::RegisteredConsumerRecovery>,
    pub records: BTreeMap<String, Record>,
    pub verified: BTreeMap<String, SearchProjectionConsumerState>,
    pub database_uuid: Option<Uuid>,
    pub unavailable: bool,
    pub pending: BTreeSet<String>,
    pub needs_publication: bool,
    /// Process-local: what this process saw each Consumer's reader admitted
    /// with, by Consumer name. Not persisted.
    pub reopen_memory: BTreeMap<String, u64>,
}

impl ConsumerRegistry {
    pub fn from_native(
        snapshot: hawdb_storage::consumer_allocation::ConsumerRegistrySnapshot,
        identity: Option<Uuid>,
    ) -> Result<Self> {
        if snapshot.entries.len() > MAX_CONSUMERS {
            return Err(invalid("native registry exceeds registration capacity"));
        }
        let mut registry = Self {
            database_uuid: identity,
            pending: snapshot.pending.into_iter().collect(),
            ..Self::default()
        };
        for entry in snapshot.entries {
            let binding = entry.receipt.binding();
            if Some(binding.database_uuid) != identity {
                return Err(invalid("native registry database identity differs"));
            }
            let metadata = entry.receipt.metadata_reference();
            let record = Record {
                id: binding.consumer_id.to_owned(),
                registration_uuid: binding.registration_uuid.to_string(),
                projection_uuid: binding.projection_uuid.to_string(),
                checkpoint_uuid: binding.checkpoint_uuid.to_string(),
                durable_complete_through_epoch: entry.receipt.source_epoch(),
                snapshot_encoded_len: metadata.byte_length,
                snapshot_sha256: metadata.sha256.to_string(),
                max_idle_commits: entry.policy.max_idle_commits,
                expires_at_commit_epoch: entry.policy.expires_at_commit_epoch,
            };
            registry.records.insert(record.id.clone(), record);
        }
        Ok(registry)
    }

    pub fn load(root: Option<&Path>, identity: Option<Uuid>) -> Self {
        let Some(root) = root else {
            return Self::default();
        };
        let result = (|| -> Result<Option<Payload>> {
            let file = match File::open(root.join(REGISTRY_FILE)) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            if file.metadata()?.len() > MAX_REGISTRY_BYTES as u64 {
                return Err(invalid("file exceeds byte limit"));
            }
            // Also bound a file that grows after metadata is read.
            let mut bytes = vec![0; MAX_REGISTRY_BYTES + 1];
            let mut reader = file.take((MAX_REGISTRY_BYTES + 1) as u64);
            let mut length = 0;
            while length < bytes.len() {
                let count = reader.read(&mut bytes[length..])?;
                if count == 0 {
                    break;
                }
                length += count;
            }
            bytes.truncate(length);
            decode(&bytes).map(Some)
        })();
        match result {
            Ok(Some(payload)) => Self {
                database_uuid: payload.database_uuid.parse().ok(),
                records: payload
                    .consumers
                    .into_iter()
                    .map(|record| (record.id.clone(), record))
                    .collect(),
                ..Self::default()
            },
            Ok(None) => Self {
                database_uuid: identity,
                unavailable: identity.is_some(),
                ..Self::default()
            },
            Err(_) => Self {
                database_uuid: identity,
                unavailable: true,
                ..Self::default()
            },
        }
    }

    /// Loads [`ConsumerRegistry`] from a storage-neutral [`ObjectStorePort`],
    /// preserving fail-closed semantics identical to [`Self::load`].
    pub fn load_from_port(
        port: &dyn ObjectStorePort,
        key: &str,
        identity: Option<Uuid>,
    ) -> LoadedConsumerRegistry {
        match port.get(key) {
            Ok(Some(value)) => {
                let version = Some(value.metadata.version);
                let byte_len = value.bytes.len() as u64;
                if value.metadata.byte_length != byte_len
                    || value.metadata.byte_length > MAX_REGISTRY_BYTES as u64
                    || value.bytes.len() > MAX_REGISTRY_BYTES
                {
                    return LoadedConsumerRegistry {
                        registry: Self {
                            database_uuid: identity,
                            unavailable: true,
                            ..Self::default()
                        },
                        version,
                    };
                }
                let registry = match decode(&value.bytes) {
                    Ok(payload) => Self {
                        database_uuid: payload.database_uuid.parse().ok(),
                        records: payload
                            .consumers
                            .into_iter()
                            .map(|record| (record.id.clone(), record))
                            .collect(),
                        ..Self::default()
                    },
                    Err(_) => Self {
                        database_uuid: identity,
                        unavailable: true,
                        ..Self::default()
                    },
                };
                LoadedConsumerRegistry { registry, version }
            }
            Ok(None) => LoadedConsumerRegistry {
                registry: Self {
                    database_uuid: identity,
                    unavailable: identity.is_some(),
                    ..Self::default()
                },
                version: None,
            },
            Err(_) => LoadedConsumerRegistry {
                registry: Self {
                    database_uuid: identity,
                    unavailable: true,
                    ..Self::default()
                },
                version: None,
            },
        }
    }

    /// Conditionally writes this registry envelope through `port`, using
    /// `PutCondition::IfAbsent` when `expected_version` is `None` or
    /// `PutCondition::IfVersionMatches(version)` when `Some(version)`.
    pub fn publish_to_port(
        &self,
        port: &dyn ObjectStorePort,
        key: &str,
        expected_version: Option<ObjectVersion>,
    ) -> Result<ObjectVersion> {
        let bytes = self.encoded()?;
        let condition = match expected_version {
            Some(version) => PutCondition::IfVersionMatches(version),
            None => PutCondition::IfAbsent,
        };
        let metadata = port
            .put(key, &bytes, condition)
            .map_err(port_error_to_hawdb)?;
        Ok(metadata.version)
    }

    fn encoded(&self) -> Result<Vec<u8>> {
        let identity = self
            .database_uuid
            .ok_or_else(|| invalid("missing database identity"))?;
        let payload = Payload {
            consumers: self.records.values().cloned().collect(),
            database_uuid: identity.to_string(),
        };
        validate(&payload)?;
        let canonical =
            serde_json::to_vec(&payload).map_err(|error| invalid(&error.to_string()))?;
        let envelope = Envelope {
            protocol: PROTOCOL.into(),
            payload,
            payload_sha256: digest(&canonical),
        };
        let mut bytes =
            serde_json::to_vec(&envelope).map_err(|error| invalid(&error.to_string()))?;
        bytes.push(b'\n');
        if bytes.len() > MAX_REGISTRY_BYTES {
            return Err(invalid("encoded file exceeds byte limit"));
        }
        Ok(bytes)
    }

    pub fn publish_captured<Before, After>(
        &self,
        directory: &hawdb_storage::file_io::SourceDirectory,
        before: Before,
        after: After,
    ) -> Result<()>
    where
        Before: FnOnce() -> Result<()>,
        After: FnOnce() -> Result<()>,
    {
        let bytes = self.encoded()?;
        let context = directory.operation_context();
        let name = format!(
            "projection-consumers-{}.tmp",
            hawdb_core::generate_uuidv7()?
        );
        let mut candidate = directory.create_control_candidate(&context, &name)?;
        candidate.write_all(&bytes)?;
        candidate.seal()?;
        before()?;
        candidate.replace_head(&context, REGISTRY_FILE)?;
        after()
    }

    pub fn publish<BeforeReplace, AfterReplace>(
        &self,
        root: &Path,
        before_replace: BeforeReplace,
        after_replace: AfterReplace,
    ) -> Result<()>
    where
        BeforeReplace: FnOnce() -> Result<()>,
        AfterReplace: FnOnce() -> Result<()>,
    {
        let bytes = self.encoded()?;
        let target = root.join(REGISTRY_FILE);
        let temporary = target.with_extension("meta.tmp");
        // Database writer exclusion owns this fixed temporary across restarts.
        match hawdb_storage::file_io::remove_file(&temporary) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let guard = {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            let guard = Temporary(temporary.clone());
            file.write_all(&bytes)?;
            // Consumer registry metadata must persist immediately even under a
            // live DeferredSyncScope (#2720).
            file.sync_all_forced()?;
            guard
        };
        before_replace()?;
        hawdb_storage::durability::durable_replace_file_now(&temporary, &target)?;
        drop(guard);
        after_replace()?;
        Ok(())
    }

    pub fn state(
        &self,
        record: &Record,
        identity: Option<Uuid>,
        epoch: u64,
        floor: u64,
    ) -> SearchProjectionConsumerState {
        use super::SearchProjectionConsumerRebuildReason as Reason;
        use SearchProjectionConsumerState as State;
        let reason = if self.unavailable {
            Some(Reason::RegistryUnavailable)
        } else if identity != self.database_uuid {
            Some(Reason::DatabaseIdentityMismatch)
        } else if record.durable_complete_through_epoch > epoch {
            Some(Reason::SourceRewound)
        } else if epoch >= record.expires_at_commit_epoch {
            Some(Reason::Expired {
                expires_at_commit_epoch: record.expires_at_commit_epoch,
            })
        } else if record.durable_complete_through_epoch < floor {
            Some(Reason::RetentionLimitExceeded {
                resume_floor_commit_epoch: floor,
            })
        } else {
            None
        };
        reason.map(State::RebuildRequired).unwrap_or_else(|| {
            self.verified
                .get(&record.id)
                .cloned()
                .unwrap_or(State::Unverified)
        })
    }
}

struct Temporary(PathBuf);
impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = hawdb_storage::file_io::remove_file(&self.0);
    }
}

fn decode(bytes: &[u8]) -> Result<Payload> {
    if bytes.len() > MAX_REGISTRY_BYTES {
        return Err(invalid("file exceeds byte limit"));
    }
    let mut stream = serde_json::Deserializer::from_slice(bytes).into_iter::<Envelope>();
    let envelope = stream
        .next()
        .ok_or_else(|| invalid("empty file"))?
        .map_err(|error| invalid(&error.to_string()))?;
    if &bytes[stream.byte_offset()..] != b"\n" {
        return Err(invalid("invalid trailing data"));
    }
    if envelope.protocol != PROTOCOL {
        return Err(invalid("unknown protocol"));
    }
    validate(&envelope.payload)?;
    let canonical =
        serde_json::to_vec(&envelope.payload).map_err(|error| invalid(&error.to_string()))?;
    if envelope.payload_sha256 != digest(&canonical) {
        return Err(invalid("payload digest mismatch"));
    }
    Ok(envelope.payload)
}

fn validate(payload: &Payload) -> Result<()> {
    canonical_uuid(&payload.database_uuid)?;
    if payload.consumers.len() > MAX_CONSUMERS {
        return Err(invalid("consumer limit exceeded"));
    }
    let mut previous: Option<&str> = None;
    for record in &payload.consumers {
        SearchProjectionConsumerId::new(record.id.clone())?;
        if previous.is_some_and(|id| id >= record.id.as_str()) {
            return Err(invalid("duplicate or unordered consumer"));
        }
        previous = Some(&record.id);
        canonical_uuid(&record.projection_uuid)?;
        canonical_uuid(&record.registration_uuid)?;
        canonical_uuid(&record.checkpoint_uuid)?;
        if record.snapshot_encoded_len == 0
            || record.max_idle_commits == 0
            || record.expires_at_commit_epoch <= record.durable_complete_through_epoch
            || record.snapshot_sha256.len() != 64
            || !record
                .snapshot_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(invalid("invalid receipt or epoch"));
        }
    }
    Ok(())
}

fn canonical_uuid(value: &str) -> Result<Uuid> {
    let uuid = value.parse::<Uuid>().map_err(|_| invalid("invalid UUID"))?;
    if uuid.is_nil() || uuid.to_string() != value {
        return Err(invalid("noncanonical UUID"));
    }
    Ok(uuid)
}

fn digest(bytes: &[u8]) -> String {
    let mut hasher = IntegrityHasher::new();
    hasher.update(bytes);
    hasher.finish().sha256.to_string()
}

fn invalid(detail: &str) -> HawDBError {
    HawDBError::Storage(format!("invalid projection consumer registry: {detail}"))
}

fn port_error_to_hawdb(error: StoragePortError) -> HawDBError {
    HawDBError::Storage(format!("projection consumer registry port error: {error}"))
}

fn bounded_records<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<Record>, D::Error> {
    struct Records;
    impl<'de> serde::de::Visitor<'de> for Records {
        type Value = Vec<Record>;
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("at most 64 consumers")
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut records = Vec::new();
            while let Some(record) = seq.next_element::<Record>()? {
                if records.len() == MAX_CONSUMERS {
                    return Err(serde::de::Error::custom("consumer limit exceeded"));
                }
                records.push(record);
            }
            Ok(records)
        }
    }
    deserializer.deserialize_seq(Records)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn payload() -> Payload {
        let uuid = "01950000-0000-7000-8000-000000000001".to_string();
        Payload {
            database_uuid: uuid.clone(),
            consumers: vec![Record {
                checkpoint_uuid: uuid.clone(),
                durable_complete_through_epoch: 3,
                expires_at_commit_epoch: 10,
                id: "main".into(),
                max_idle_commits: 7,
                projection_uuid: uuid.clone(),
                registration_uuid: uuid,
                snapshot_encoded_len: 500,
                snapshot_sha256: "a".repeat(64),
            }],
        }
    }
    fn encode(payload: Payload) -> Vec<u8> {
        let hash = digest(&serde_json::to_vec(&payload).unwrap());
        let mut bytes = serde_json::to_vec(&Envelope {
            protocol: PROTOCOL.into(),
            payload,
            payload_sha256: hash,
        })
        .unwrap();
        bytes.push(b'\n');
        bytes
    }
    #[test]
    fn registry_round_trip_has_canonical_payload_and_complete_file_bound() {
        let bytes = encode(payload());
        assert_eq!(encode(decode(&bytes).unwrap()), bytes);
        let text = String::from_utf8(bytes).unwrap();
        assert!(text.contains("\"payload\":{\"consumers\":[{\"checkpoint_uuid\":"));
        assert!(decode(&vec![b' '; MAX_REGISTRY_BYTES + 1]).is_err());
    }
    #[test]
    fn registry_rejects_duplicate_unknown_fields_versions_and_trailing_data() {
        let text = String::from_utf8(encode(payload())).unwrap();
        for invalid in [
            text.replacen("{", "{\"unknown\":0,", 1),
            text.replacen(
                "\"protocol\":",
                "\"protocol\":\"hawdb-projection-consumers-v1\",\"protocol\":",
                1,
            ),
            text.replacen("\"id\":", "\"id\":\"shadow\",\"id\":", 1),
            text.replacen(
                "hawdb-projection-consumers-v2",
                "hawdb-projection-consumers-v3",
                1,
            ),
            format!("{text}\n"),
            format!("{} {{}}\n", text.trim_end()),
            text.trim_end().to_string(),
        ] {
            assert!(decode(invalid.as_bytes()).is_err(), "accepted {invalid}");
        }
    }
    #[test]
    fn registry_rejects_tampered_payload_and_noncanonical_records() {
        let bytes = encode(payload());
        let altered = String::from_utf8(bytes).unwrap().replace(
            "\"durable_complete_through_epoch\":3",
            "\"durable_complete_through_epoch\":4",
        );
        assert!(decode(altered.as_bytes()).is_err());
        for field in 0..8 {
            let mut payload = payload();
            let record = &mut payload.consumers[0];
            match field {
                0 => record.id = "x".repeat(129),
                1 => record.id = "bad/id".into(),
                2 => record.snapshot_sha256 = "A".repeat(64),
                3 => record.checkpoint_uuid = "bad".into(),
                4 => record.expires_at_commit_epoch = 3,
                5 => record.max_idle_commits = 0,
                6 => record.snapshot_encoded_len = 0,
                _ => record.registration_uuid = "00000000-0000-0000-0000-000000000000".into(),
            }
            assert!(decode(&encode(payload)).is_err());
        }
    }
    #[test]
    fn registry_enforces_sixty_four_records_including_duplicates() {
        let mut payload = payload();
        let record = payload.consumers[0].clone();
        payload.consumers = (0..MAX_CONSUMERS)
            .map(|index| Record {
                id: format!("c{index:03}"),
                ..record.clone()
            })
            .collect();
        assert_eq!(
            decode(&encode(payload.clone())).unwrap().consumers.len(),
            MAX_CONSUMERS
        );
        payload.consumers.push(Record {
            id: "extra".into(),
            ..record
        });
        assert!(decode(&encode(payload.clone())).is_err());
        payload.consumers.truncate(2);
        payload.consumers[1].id = payload.consumers[0].id.clone();
        assert!(decode(&encode(payload)).is_err());
    }

    use hawdb_storage::ports::{ObjectMetadata, ObjectValue, StoragePortResult};
    use std::sync::Mutex;

    #[derive(Default)]
    struct MemoryObjectStore {
        state: Mutex<MemoryState>,
    }

    #[derive(Default)]
    struct MemoryState {
        next_version: u64,
        objects: BTreeMap<String, ObjectValue>,
        fail_get: Option<StoragePortError>,
        fail_put: Option<StoragePortError>,
    }

    impl ObjectStorePort for MemoryObjectStore {
        fn head(&self, key: &str) -> StoragePortResult<Option<ObjectMetadata>> {
            let state = self.state.lock().unwrap();
            Ok(state.objects.get(key).map(|v| v.metadata.clone()))
        }

        fn get(&self, key: &str) -> StoragePortResult<Option<ObjectValue>> {
            let state = self.state.lock().unwrap();
            if let Some(error) = &state.fail_get {
                return Err(error.clone());
            }
            Ok(state.objects.get(key).cloned())
        }

        fn put(
            &self,
            key: &str,
            bytes: &[u8],
            condition: PutCondition,
        ) -> StoragePortResult<ObjectMetadata> {
            let mut state = self.state.lock().unwrap();
            if let Some(error) = &state.fail_put {
                return Err(error.clone());
            }
            let current = state.objects.get(key).map(|v| v.metadata.version.clone());
            match condition {
                PutCondition::Unconditional => {}
                PutCondition::IfAbsent => {
                    if current.is_some() {
                        return Err(StoragePortError::AlreadyExists {
                            key: key.to_owned(),
                        });
                    }
                }
                PutCondition::IfVersionMatches(expected) => {
                    if current.as_ref() != Some(&expected) {
                        return Err(StoragePortError::PreconditionFailed {
                            key: key.to_owned(),
                            expected: Some(expected),
                            actual: current,
                        });
                    }
                }
            }
            state.next_version += 1;
            let metadata = ObjectMetadata {
                key: key.to_owned(),
                version: ObjectVersion::new(format!("v{}", state.next_version)),
                byte_length: bytes.len() as u64,
                sha256: None,
            };
            state.objects.insert(
                key.to_owned(),
                ObjectValue {
                    metadata: metadata.clone(),
                    bytes: bytes.to_vec(),
                },
            );
            Ok(metadata)
        }

        fn delete(
            &self,
            key: &str,
            expected_version: Option<&ObjectVersion>,
        ) -> StoragePortResult<()> {
            let mut state = self.state.lock().unwrap();
            let current = state.objects.get(key).map(|v| v.metadata.version.clone());
            if let Some(expected) = expected_version
                && current.as_ref() != Some(expected)
            {
                return Err(StoragePortError::PreconditionFailed {
                    key: key.to_owned(),
                    expected: Some(expected.clone()),
                    actual: current,
                });
            }
            state.objects.remove(key);
            Ok(())
        }
    }

    fn sample_registry() -> ConsumerRegistry {
        let p = payload();
        ConsumerRegistry {
            database_uuid: p.database_uuid.parse().ok(),
            records: p.consumers.into_iter().map(|r| (r.id.clone(), r)).collect(),
            ..ConsumerRegistry::default()
        }
    }

    #[test]
    fn port_round_trip_cas_and_fail_closed_errors() {
        let store = MemoryObjectStore::default();
        let mut reg = sample_registry();
        let id = reg.database_uuid;

        // Absent object matches embedded `load` semantics.
        let empty = ConsumerRegistry::load_from_port(&store, REGISTRY_OBJECT_KEY, id);
        assert!(empty.version.is_none());
        assert!(empty.registry.unavailable);
        assert!(empty.registry.records.is_empty());

        let absent_no_id = ConsumerRegistry::load_from_port(&store, REGISTRY_OBJECT_KEY, None);
        assert!(!absent_no_id.registry.unavailable);
        assert!(absent_no_id.version.is_none());

        // First publish uses IfAbsent.
        let v1 = reg
            .publish_to_port(&store, REGISTRY_OBJECT_KEY, None)
            .expect("initial IfAbsent publish");
        assert_eq!(v1, ObjectVersion::new("v1"));

        // Second IfAbsent fails without overwriting.
        let err = reg
            .publish_to_port(&store, REGISTRY_OBJECT_KEY, None)
            .unwrap_err();
        assert!(err.to_string().contains("already exists"), "{err}");

        // CAS update with current version advances to v2.
        reg.records
            .get_mut("main")
            .unwrap()
            .durable_complete_through_epoch = 4;
        let v2 = reg
            .publish_to_port(&store, REGISTRY_OBJECT_KEY, Some(v1.clone()))
            .expect("CAS update");
        assert_eq!(v2, ObjectVersion::new("v2"));

        // Stale version fails with PreconditionFailed.
        let stale = reg
            .publish_to_port(&store, REGISTRY_OBJECT_KEY, Some(v1))
            .unwrap_err();
        assert!(
            stale.to_string().contains("conditional write failed"),
            "{stale}"
        );

        let loaded = ConsumerRegistry::load_from_port(&store, REGISTRY_OBJECT_KEY, id);
        assert!(!loaded.registry.unavailable);
        assert_eq!(loaded.version, Some(v2.clone()));
        assert_eq!(
            loaded.registry.records["main"].durable_complete_through_epoch,
            4
        );

        // Tampered payload fails closed while keeping the existing version token.
        {
            let mut state = store.state.lock().unwrap();
            let obj = state.objects.get_mut(REGISTRY_OBJECT_KEY).unwrap();
            let tampered = String::from_utf8(obj.bytes.clone()).unwrap().replace(
                "\"durable_complete_through_epoch\":4",
                "\"durable_complete_through_epoch\":9",
            );
            obj.bytes = tampered.into_bytes();
            obj.metadata.byte_length = obj.bytes.len() as u64;
        }
        let corrupt = ConsumerRegistry::load_from_port(&store, REGISTRY_OBJECT_KEY, id);
        assert!(corrupt.registry.unavailable);
        assert_eq!(corrupt.version, Some(v2.clone()));

        // Metadata byte_length mismatch fails closed.
        {
            let mut state = store.state.lock().unwrap();
            let obj = state.objects.get_mut(REGISTRY_OBJECT_KEY).unwrap();
            obj.bytes = reg.encoded().unwrap();
            obj.metadata.byte_length = obj.bytes.len() as u64 + 1;
        }
        let mismatch = ConsumerRegistry::load_from_port(&store, REGISTRY_OBJECT_KEY, id);
        assert!(mismatch.registry.unavailable);
        assert_eq!(mismatch.version, Some(v2.clone()));

        // Oversize payload fails closed.
        {
            let mut state = store.state.lock().unwrap();
            let obj = state.objects.get_mut(REGISTRY_OBJECT_KEY).unwrap();
            obj.bytes = vec![b' '; MAX_REGISTRY_BYTES + 1];
            obj.metadata.byte_length = obj.bytes.len() as u64;
        }
        let oversize = ConsumerRegistry::load_from_port(&store, REGISTRY_OBJECT_KEY, id);
        assert!(oversize.registry.unavailable);
        assert_eq!(oversize.version, Some(v2));

        // Unavailable port fails closed on both get and put.
        {
            let mut state = store.state.lock().unwrap();
            state.fail_get = Some(StoragePortError::Unavailable("backend down".into()));
            state.fail_put = Some(StoragePortError::Unavailable("backend down".into()));
        }
        let down = ConsumerRegistry::load_from_port(&store, REGISTRY_OBJECT_KEY, id);
        assert!(down.registry.unavailable);
        assert!(down.version.is_none());
        let put_err = reg
            .publish_to_port(&store, REGISTRY_OBJECT_KEY, None)
            .unwrap_err();
        assert!(put_err.to_string().contains("unavailable"), "{put_err}");
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn local_object_store_port_matches_embedded_registry_bytes_and_cas() {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "hawdb_registry_port_parity_{}_{nanos}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let mut reg = sample_registry();
        let id = reg.database_uuid;
        let embedded_bytes = reg.encoded().unwrap();

        // 1. Write via embedded publish, read via LocalObjectStorePort.
        reg.publish(&dir, || Ok(()), || Ok(())).unwrap();
        let disk_after_embedded = std::fs::read(dir.join(REGISTRY_FILE)).unwrap();
        assert_eq!(disk_after_embedded, embedded_bytes);

        let port = hawdb_storage::ports::LocalObjectStorePort::open(&dir).unwrap();
        let loaded = ConsumerRegistry::load_from_port(&port, REGISTRY_OBJECT_KEY, id);
        assert!(!loaded.registry.unavailable);
        assert_eq!(loaded.registry.database_uuid, reg.database_uuid);
        assert_eq!(loaded.registry.records, reg.records);
        let v1 = loaded.version.expect("embedded file has local version");

        // 2. Advance via publish_to_port, verify byte-for-byte parity & embedded load.
        reg.records
            .get_mut("main")
            .unwrap()
            .durable_complete_through_epoch = 6;
        let expected_v2_bytes = reg.encoded().unwrap();
        let v2 = reg
            .publish_to_port(&port, REGISTRY_OBJECT_KEY, Some(v1.clone()))
            .expect("LocalObjectStorePort CAS update");
        assert_ne!(v1, v2);
        let disk_after_port = std::fs::read(dir.join(REGISTRY_FILE)).unwrap();
        assert_eq!(disk_after_port, expected_v2_bytes);

        let reloaded_embedded = ConsumerRegistry::load(Some(&dir), id);
        assert!(!reloaded_embedded.unavailable);
        assert_eq!(reloaded_embedded.database_uuid, reg.database_uuid);
        assert_eq!(reloaded_embedded.records, reg.records);

        // 3. Stale CAS rejects without modifying disk bytes.
        reg.records
            .get_mut("main")
            .unwrap()
            .durable_complete_through_epoch = 8;
        let err = reg
            .publish_to_port(&port, REGISTRY_OBJECT_KEY, Some(v1))
            .unwrap_err();
        assert!(
            err.to_string().contains("conditional write failed"),
            "{err}"
        );
        assert_eq!(
            std::fs::read(dir.join(REGISTRY_FILE)).unwrap(),
            expected_v2_bytes
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
