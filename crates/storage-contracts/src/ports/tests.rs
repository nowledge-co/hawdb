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

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use super::*;
use crate::object::ObjectKind;

#[derive(Default)]
struct InMemoryBlockReader {
    blocks: Mutex<BTreeMap<ObjectReference, Vec<u8>>>,
}

impl InMemoryBlockReader {
    fn insert(&self, reference: ObjectReference, bytes: Vec<u8>) {
        self.blocks.lock().unwrap().insert(reference, bytes);
    }
}

impl BlockReader for InMemoryBlockReader {
    fn read_block(&self, reference: ObjectReference) -> StoragePortResult<Vec<u8>> {
        let bytes = self
            .blocks
            .lock()
            .unwrap()
            .get(&reference)
            .cloned()
            .ok_or_else(|| StoragePortError::NotFound {
                key: reference.path_component(),
            })?;
        verify_object_reference(reference, &bytes)?;
        Ok(bytes)
    }
}

#[derive(Default)]
struct InMemoryObjectStoreState {
    next_version: u64,
    objects: BTreeMap<String, ObjectValue>,
}

#[derive(Default)]
struct InMemoryObjectStore {
    state: Mutex<InMemoryObjectStoreState>,
}

impl InMemoryObjectStore {
    fn next_version(state: &mut InMemoryObjectStoreState) -> ObjectVersion {
        state.next_version += 1;
        ObjectVersion::new(format!("v{}", state.next_version))
    }
}

impl ObjectStorePort for InMemoryObjectStore {
    fn head(&self, key: &str) -> StoragePortResult<Option<ObjectMetadata>> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|value| value.metadata.clone()))
    }

    fn get(&self, key: &str) -> StoragePortResult<Option<ObjectValue>> {
        Ok(self.state.lock().unwrap().objects.get(key).cloned())
    }

    fn put(
        &self,
        key: &str,
        bytes: &[u8],
        condition: PutCondition,
    ) -> StoragePortResult<ObjectMetadata> {
        let mut state = self.state.lock().unwrap();
        let existing_version = state.objects.get(key).map(|v| v.metadata.version.clone());
        match condition {
            PutCondition::Unconditional => {}
            PutCondition::IfAbsent => {
                if existing_version.is_some() {
                    return Err(StoragePortError::AlreadyExists {
                        key: key.to_owned(),
                    });
                }
            }
            PutCondition::IfVersionMatches(expected) => {
                if existing_version.as_ref() != Some(&expected) {
                    return Err(StoragePortError::PreconditionFailed {
                        key: key.to_owned(),
                        expected: Some(expected),
                        actual: existing_version,
                    });
                }
            }
        }
        let version = Self::next_version(&mut state);
        let metadata = ObjectMetadata {
            key: key.to_owned(),
            version,
            byte_length: bytes.len() as u64,
            sha256: Some(identity_digest(
                ObjectKind::CheckpointArtifact,
                ObjectKind::CheckpointArtifact.current_format_version(),
                bytes,
            )),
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

    fn delete(&self, key: &str, expected_version: Option<&ObjectVersion>) -> StoragePortResult<()> {
        let mut state = self.state.lock().unwrap();
        let existing_version = state.objects.get(key).map(|v| v.metadata.version.clone());
        if let Some(expected) = expected_version
            && existing_version.as_ref() != Some(expected)
        {
            return Err(StoragePortError::PreconditionFailed {
                key: key.to_owned(),
                expected: Some(expected.clone()),
                actual: existing_version,
            });
        }
        if state.objects.remove(key).is_none() {
            return Err(StoragePortError::NotFound {
                key: key.to_owned(),
            });
        }
        Ok(())
    }
}

#[derive(Default)]
struct InMemoryTailOverlay {
    entries: Mutex<Vec<TailDeltaEntry>>,
}

impl TailOverlay for InMemoryTailOverlay {
    fn visible_deltas(
        &self,
        snapshot: SnapshotIdentity,
        max_entries: usize,
    ) -> StoragePortResult<Vec<TailDeltaEntry>> {
        let floor = snapshot.checkpoint_lsn.unwrap_or(0);
        let entries = self.entries.lock().unwrap();
        Ok(entries
            .iter()
            .filter(|entry| entry.lsn > floor && entry.lsn <= snapshot.committed_lsn)
            .take(max_entries)
            .cloned()
            .collect())
    }

    fn append_delta(&self, entry: TailDeltaEntry) -> StoragePortResult<()> {
        let mut entries = self.entries.lock().unwrap();
        if let Some(last) = entries.last()
            && entry.lsn <= last.lsn
        {
            return Err(StoragePortError::InvalidRequest(format!(
                "tail delta LSN {} must exceed last LSN {}",
                entry.lsn, last.lsn
            )));
        }
        entries.push(entry);
        Ok(())
    }
}

#[derive(Default)]
struct LeaseSlot {
    latest_epoch: u64,
    active: Option<LeaseState>,
}

#[derive(Default)]
struct InMemoryControlPlane {
    leases: Mutex<BTreeMap<String, LeaseSlot>>,
}

impl ControlCoordinationPort for InMemoryControlPlane {
    fn acquire_lease(
        &self,
        lease_name: &str,
        holder: &str,
        now_ms: u64,
        ttl_ms: u64,
    ) -> StoragePortResult<LeaseState> {
        if ttl_ms == 0 {
            return Err(StoragePortError::InvalidRequest(
                "lease ttl_ms must be > 0".to_owned(),
            ));
        }
        let mut leases = self.leases.lock().unwrap();
        let slot = leases.entry(lease_name.to_owned()).or_default();
        if let Some(active) = &slot.active
            && active.expires_at_ms > now_ms
            && active.token.holder != holder
        {
            return Err(StoragePortError::LeaseHeld {
                lease_name: lease_name.to_owned(),
                holder: active.token.holder.clone(),
                expires_at_ms: active.expires_at_ms,
            });
        }
        slot.latest_epoch += 1;
        let state = LeaseState {
            token: FencingToken::new(lease_name, holder, slot.latest_epoch),
            expires_at_ms: now_ms.saturating_add(ttl_ms),
        };
        slot.active = Some(state.clone());
        Ok(state)
    }

    fn renew_lease(
        &self,
        token: &FencingToken,
        now_ms: u64,
        ttl_ms: u64,
    ) -> StoragePortResult<LeaseState> {
        self.validate_token(token, now_ms)?;
        let mut leases = self.leases.lock().unwrap();
        let slot = leases.get_mut(&token.lease_name).unwrap();
        let state = LeaseState {
            token: token.clone(),
            expires_at_ms: now_ms.saturating_add(ttl_ms),
        };
        slot.active = Some(state.clone());
        Ok(state)
    }

    fn release_lease(&self, token: &FencingToken) -> StoragePortResult<()> {
        let mut leases = self.leases.lock().unwrap();
        let Some(slot) = leases.get_mut(&token.lease_name) else {
            return Err(StoragePortError::FencingTokenStale {
                lease_name: token.lease_name.clone(),
                required_epoch: 1,
                presented_epoch: token.epoch,
            });
        };
        if token.epoch < slot.latest_epoch {
            return Err(StoragePortError::FencingTokenStale {
                lease_name: token.lease_name.clone(),
                required_epoch: slot.latest_epoch,
                presented_epoch: token.epoch,
            });
        }
        if let Some(active) = &slot.active
            && active.token == *token
        {
            slot.active = None;
            return Ok(());
        }
        Err(StoragePortError::FencingTokenStale {
            lease_name: token.lease_name.clone(),
            required_epoch: slot.latest_epoch,
            presented_epoch: token.epoch,
        })
    }

    fn validate_token(&self, token: &FencingToken, now_ms: u64) -> StoragePortResult<()> {
        let leases = self.leases.lock().unwrap();
        let Some(slot) = leases.get(&token.lease_name) else {
            return Err(StoragePortError::FencingTokenStale {
                lease_name: token.lease_name.clone(),
                required_epoch: 1,
                presented_epoch: token.epoch,
            });
        };
        if token.epoch < slot.latest_epoch {
            return Err(StoragePortError::FencingTokenStale {
                lease_name: token.lease_name.clone(),
                required_epoch: slot.latest_epoch,
                presented_epoch: token.epoch,
            });
        }
        let Some(active) = &slot.active else {
            return Err(StoragePortError::FencingTokenStale {
                lease_name: token.lease_name.clone(),
                required_epoch: slot.latest_epoch.saturating_add(1),
                presented_epoch: token.epoch,
            });
        };
        if active.token != *token {
            return Err(StoragePortError::FencingTokenStale {
                lease_name: token.lease_name.clone(),
                required_epoch: slot.latest_epoch,
                presented_epoch: token.epoch,
            });
        }
        if active.expires_at_ms <= now_ms {
            return Err(StoragePortError::LeaseExpired {
                lease_name: token.lease_name.clone(),
                holder: token.holder.clone(),
            });
        }
        Ok(())
    }
}

struct InMemoryCommitPublisher {
    control: Arc<InMemoryControlPlane>,
    snapshot: Mutex<SnapshotIdentity>,
    now_ms: Mutex<u64>,
}

impl CommitPublicationPort for InMemoryCommitPublisher {
    fn current_snapshot(&self) -> StoragePortResult<SnapshotIdentity> {
        Ok(*self.snapshot.lock().unwrap())
    }

    fn publish_snapshot(
        &self,
        token: &FencingToken,
        expected: SnapshotIdentity,
        next: SnapshotIdentity,
    ) -> StoragePortResult<SnapshotIdentity> {
        let now_ms = *self.now_ms.lock().unwrap();
        self.control.validate_token(token, now_ms)?;
        let mut current = self.snapshot.lock().unwrap();
        if *current != expected {
            return Err(StoragePortError::SnapshotMismatch {
                expected: Box::new(expected),
                actual: Box::new(*current),
            });
        }
        if next.committed_lsn < current.committed_lsn {
            return Err(StoragePortError::SnapshotRegression {
                current: Box::new(*current),
                requested: Box::new(next),
            });
        }
        if let Some(next_durable) = next.s3_durable_lsn {
            if next_durable > next.committed_lsn {
                return Err(StoragePortError::InvalidRequest(format!(
                    "s3_durable_lsn {next_durable} cannot exceed committed_lsn {}",
                    next.committed_lsn
                )));
            }
            if let Some(cur_durable) = current.s3_durable_lsn
                && next_durable < cur_durable
            {
                return Err(StoragePortError::SnapshotRegression {
                    current: Box::new(*current),
                    requested: Box::new(next),
                });
            }
        } else if current.s3_durable_lsn.is_some() {
            return Err(StoragePortError::SnapshotRegression {
                current: Box::new(*current),
                requested: Box::new(next),
            });
        }
        *current = next;
        Ok(next)
    }
}

#[derive(Default)]
struct InMemoryProgressStoreState {
    next_version: u64,
    rows: BTreeMap<String, ConsumerProgress>,
}

#[derive(Default)]
struct InMemoryProgressStore {
    state: Mutex<InMemoryProgressStoreState>,
}

impl ProgressStore for InMemoryProgressStore {
    fn load_progress(&self, consumer_id: &str) -> StoragePortResult<Option<ConsumerProgress>> {
        Ok(self.state.lock().unwrap().rows.get(consumer_id).cloned())
    }

    fn compare_and_swap_progress(
        &self,
        update: ProgressUpdate,
    ) -> StoragePortResult<ConsumerProgress> {
        let mut state = self.state.lock().unwrap();
        let existing = state.rows.get(&update.consumer_id).cloned();
        match (existing, update.expected_version) {
            (Some(_), None) => {
                return Err(StoragePortError::AlreadyExists {
                    key: update.consumer_id,
                });
            }
            (Some(cur), Some(expected)) if cur.version != expected => {
                return Err(StoragePortError::PreconditionFailed {
                    key: update.consumer_id,
                    expected: Some(expected),
                    actual: Some(cur.version),
                });
            }
            (None, Some(expected)) => {
                return Err(StoragePortError::PreconditionFailed {
                    key: update.consumer_id,
                    expected: Some(expected),
                    actual: None,
                });
            }
            (Some(cur), Some(_)) => {
                if update.committed_lsn < cur.committed_lsn {
                    return Err(StoragePortError::WatermarkRegression {
                        consumer_id: update.consumer_id,
                        field: "committed_lsn",
                        current: cur.committed_lsn,
                        requested: update.committed_lsn,
                    });
                }
                if let (Some(c), Some(r)) = (cur.s3_durable_lsn, update.s3_durable_lsn)
                    && r < c
                {
                    return Err(StoragePortError::WatermarkRegression {
                        consumer_id: update.consumer_id,
                        field: "s3_durable_lsn",
                        current: c,
                        requested: r,
                    });
                }
                if let (Some(c), Some(r)) = (cur.checkpoint_lsn, update.checkpoint_lsn)
                    && r < c
                {
                    return Err(StoragePortError::WatermarkRegression {
                        consumer_id: update.consumer_id,
                        field: "checkpoint_lsn",
                        current: c,
                        requested: r,
                    });
                }
            }
            (None, None) => {}
        }
        state.next_version += 1;
        let record = ConsumerProgress {
            consumer_id: update.consumer_id.clone(),
            committed_lsn: update.committed_lsn,
            s3_durable_lsn: update.s3_durable_lsn,
            checkpoint_lsn: update.checkpoint_lsn,
            version: ObjectVersion::new(format!("p{}", state.next_version)),
        };
        state.rows.insert(update.consumer_id, record.clone());
        Ok(record)
    }
}

#[test]
fn block_reader_verifies_digests_and_fails_closed_on_mismatch() {
    let store = InMemoryBlockReader::default();
    let payload_a = b"block-alpha".to_vec();
    let payload_b = b"block-beta".to_vec();
    let ref_a = ObjectReference::for_bytes(ObjectKind::CheckpointBlock, 2, &payload_a);
    let ref_b = ObjectReference::for_bytes(ObjectKind::CheckpointBlock, 2, &payload_b);
    let ref_bad = ObjectReference::for_bytes(ObjectKind::CheckpointBlock, 2, b"corrupted");
    store.insert(ref_a, payload_a.clone());
    store.insert(ref_b, payload_b.clone());
    store.insert(ref_bad, b"tampered!".to_vec());

    let reader: &dyn BlockReader = &store;
    assert_eq!(
        reader.read_blocks(&[ref_a, ref_b]).unwrap(),
        vec![payload_a, payload_b]
    );
    assert!(matches!(
        reader.read_block(ref_bad),
        Err(StoragePortError::DigestMismatch { .. })
    ));
}

#[test]
fn object_store_port_enforces_put_if_absent_and_cas_preconditions() {
    let impl_store = InMemoryObjectStore::default();
    let store: &dyn ObjectStorePort = &impl_store;

    let meta1 = store.put_if_absent("manifest/head", b"v1").unwrap();
    assert!(matches!(
        store.put_if_absent("manifest/head", b"dup"),
        Err(StoragePortError::AlreadyExists { .. })
    ));
    assert_eq!(store.head("manifest/head").unwrap().unwrap(), meta1);
    assert_eq!(
        store.get("manifest/head").unwrap().unwrap().bytes,
        b"v1".to_vec()
    );

    let stale = ObjectVersion::new("v999");
    assert!(matches!(
        store.compare_and_swap("manifest/head", stale.clone(), b"v2"),
        Err(StoragePortError::PreconditionFailed { .. })
    ));
    let meta2 = store
        .compare_and_swap("manifest/head", meta1.version.clone(), b"v2")
        .unwrap();
    assert_ne!(meta1.version, meta2.version);

    assert!(matches!(
        store.delete("manifest/head", Some(&meta1.version)),
        Err(StoragePortError::PreconditionFailed { .. })
    ));
    store.delete("manifest/head", Some(&meta2.version)).unwrap();
    assert!(store.head("manifest/head").unwrap().is_none());
}

#[test]
fn tail_overlay_respects_snapshot_bounds_and_monotonic_lsn() {
    let impl_overlay = InMemoryTailOverlay::default();
    let overlay: &dyn TailOverlay = &impl_overlay;
    for lsn in [5, 6, 7, 8] {
        overlay
            .append_delta(TailDeltaEntry {
                lsn,
                key: format!("k{lsn}"),
                payload: vec![lsn as u8],
            })
            .unwrap();
    }
    assert!(matches!(
        overlay.append_delta(TailDeltaEntry {
            lsn: 8,
            key: "dup".into(),
            payload: vec![],
        }),
        Err(StoragePortError::InvalidRequest(_))
    ));
    let snapshot = SnapshotIdentity {
        committed_lsn: 7,
        s3_durable_lsn: Some(6),
        checkpoint_lsn: Some(5),
        physical_generation: None,
        graph_generation: None,
        adjacency_generation: None,
        property_projection_generation: None,
    };
    let visible = overlay.visible_deltas(snapshot, 10).unwrap();
    assert_eq!(
        visible.iter().map(|e| e.lsn).collect::<Vec<_>>(),
        vec![6, 7]
    );
    assert_eq!(overlay.visible_deltas(snapshot, 1).unwrap().len(), 1);
}

#[test]
fn commit_publication_separates_committed_and_s3_durable_lsn_and_fences_stale_writers() {
    let control = Arc::new(InMemoryControlPlane::default());
    let publisher = InMemoryCommitPublisher {
        control: Arc::clone(&control),
        snapshot: Mutex::new(SnapshotIdentity::new(0)),
        now_ms: Mutex::new(100),
    };
    let coord: &dyn ControlCoordinationPort = control.as_ref();
    let pub_port: &dyn CommitPublicationPort = &publisher;

    let lease1 = coord.acquire_lease("writer", "node-a", 100, 1000).unwrap();
    assert_eq!(lease1.token.epoch, 1);
    assert!(matches!(
        coord.acquire_lease("writer", "node-b", 200, 1000),
        Err(StoragePortError::LeaseHeld { .. })
    ));

    // Advance committed_lsn before remote s3_durable_lsn catches up.
    let s1 = SnapshotIdentity::new(10).with_s3_durable_lsn(Some(7));
    assert!(!s1.is_s3_durable());
    let published = pub_port
        .publish_snapshot(&lease1.token, SnapshotIdentity::new(0), s1)
        .unwrap();
    assert_eq!(published, s1);

    // Reject s3_durable_lsn > committed_lsn and snapshot regression.
    assert!(matches!(
        pub_port.publish_snapshot(
            &lease1.token,
            s1,
            SnapshotIdentity::new(10).with_s3_durable_lsn(Some(11))
        ),
        Err(StoragePortError::InvalidRequest(_))
    ));
    assert!(matches!(
        pub_port.publish_snapshot(
            &lease1.token,
            s1,
            SnapshotIdentity::new(9).with_s3_durable_lsn(Some(7))
        ),
        Err(StoragePortError::SnapshotRegression { .. })
    ));

    // Lease expiry allows node-b to acquire epoch 2, fencing node-a.
    *publisher.now_ms.lock().unwrap() = 1200;
    let lease2 = coord.acquire_lease("writer", "node-b", 1200, 1000).unwrap();
    assert_eq!(lease2.token.epoch, 2);
    assert!(matches!(
        pub_port.publish_snapshot(
            &lease1.token,
            s1,
            SnapshotIdentity::new(11).with_s3_durable_lsn(Some(10))
        ),
        Err(StoragePortError::FencingTokenStale { .. })
    ));

    // node-b catches remote durability up to committed_lsn.
    let s2 = SnapshotIdentity::new(11).with_s3_durable_lsn(Some(11));
    assert!(s2.is_s3_durable());
    assert_eq!(
        pub_port.publish_snapshot(&lease2.token, s1, s2).unwrap(),
        s2
    );
    coord.release_lease(&lease2.token).unwrap();
}

#[test]
fn progress_store_enforces_cas_and_monotonic_watermarks() {
    let impl_store = InMemoryProgressStore::default();
    let store: &dyn ProgressStore = &impl_store;

    let p1 = store
        .compare_and_swap_progress(ProgressUpdate {
            consumer_id: "search".into(),
            expected_version: None,
            committed_lsn: 10,
            s3_durable_lsn: Some(8),
            checkpoint_lsn: Some(6),
        })
        .unwrap();
    assert!(matches!(
        store.compare_and_swap_progress(ProgressUpdate {
            consumer_id: "search".into(),
            expected_version: None,
            committed_lsn: 11,
            s3_durable_lsn: Some(8),
            checkpoint_lsn: Some(6),
        }),
        Err(StoragePortError::AlreadyExists { .. })
    ));
    assert!(matches!(
        store.compare_and_swap_progress(ProgressUpdate {
            consumer_id: "search".into(),
            expected_version: Some(p1.version.clone()),
            committed_lsn: 9,
            s3_durable_lsn: Some(8),
            checkpoint_lsn: Some(6),
        }),
        Err(StoragePortError::WatermarkRegression { .. })
    ));
    let p2 = store
        .compare_and_swap_progress(ProgressUpdate {
            consumer_id: "search".into(),
            expected_version: Some(p1.version.clone()),
            committed_lsn: 12,
            s3_durable_lsn: Some(12),
            checkpoint_lsn: Some(10),
        })
        .unwrap();
    assert_ne!(p1.version, p2.version);
    assert_eq!(store.load_progress("search").unwrap().unwrap(), p2);
}

#[test]
fn port_value_types_round_trip_serde_json() {
    let token = FencingToken::new("writer", "node-a", 7);
    assert_eq!(
        serde_json::from_str::<FencingToken>(&serde_json::to_string(&token).unwrap()).unwrap(),
        token
    );
    let lease = LeaseState {
        token,
        expires_at_ms: 99_000,
    };
    assert_eq!(
        serde_json::from_str::<LeaseState>(&serde_json::to_string(&lease).unwrap()).unwrap(),
        lease
    );
    let condition = PutCondition::IfVersionMatches(ObjectVersion::new("etag-3"));
    assert_eq!(
        serde_json::from_str::<PutCondition>(&serde_json::to_string(&condition).unwrap()).unwrap(),
        condition
    );
    let progress = ConsumerProgress {
        consumer_id: "idx-1".into(),
        committed_lsn: 42,
        s3_durable_lsn: Some(40),
        checkpoint_lsn: Some(36),
        version: ObjectVersion::new("p4"),
    };
    assert_eq!(
        serde_json::from_str::<ConsumerProgress>(&serde_json::to_string(&progress).unwrap())
            .unwrap(),
        progress
    );
    let meta = ObjectMetadata {
        key: "obj/a".into(),
        version: ObjectVersion::new("v1"),
        byte_length: 12,
        sha256: Some(identity_digest(ObjectKind::CheckpointArtifact, 1, b"hello")),
    };
    assert_eq!(
        serde_json::from_str::<ObjectMetadata>(&serde_json::to_string(&meta).unwrap()).unwrap(),
        meta
    );
}
