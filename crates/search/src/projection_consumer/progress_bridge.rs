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

//! Monotonic consumer watermark bridge over [`ProgressStore`] (Stage 3b of #2262).
//!
//! [`super::ConsumerRegistry`] stores the complete `projection_consumers.meta`
//! envelope (UUIDs, snapshot digest, retention policy) behind
//! [`hawdb_storage::ports::ObjectStorePort`]. This module advances individual
//! consumer monotonic watermarks (`committed_lsn`, `s3_durable_lsn`,
//! `checkpoint_lsn`) behind any [`ProgressStore`] implementation while keeping
//! `s3_durable_lsn` strictly separated from `committed_lsn` and failing closed
//! on regressions, CAS conflicts, corrupt responses, and backend unavailability.

use std::fmt;

use hawdb_core::HawDBError;
use hawdb_storage::ports::{
    ConsumerProgress, ObjectVersion, ProgressStore, ProgressUpdate, StoragePortError,
};

use super::{Record, SearchProjectionConsumerId};

/// Monotonic durability watermarks tracked for one projection consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsumerWatermark {
    pub committed_lsn: u64,
    pub s3_durable_lsn: Option<u64>,
    pub checkpoint_lsn: Option<u64>,
}

impl ConsumerWatermark {
    /// Builds a watermark from a [`Record`] without claiming S3 durability.
    pub fn from_record(record: &Record) -> Self {
        Self {
            committed_lsn: record.durable_complete_through_epoch,
            s3_durable_lsn: None,
            checkpoint_lsn: None,
        }
    }

    /// Builds a validated watermark from a [`Record`] paired with explicit
    /// remote-durability and checkpoint coordinates.
    pub fn from_record_with_watermarks(
        record: &Record,
        s3_durable_lsn: Option<u64>,
        checkpoint_lsn: Option<u64>,
    ) -> Result<Self, ProgressBridgeError> {
        let watermark = Self {
            committed_lsn: record.durable_complete_through_epoch,
            s3_durable_lsn,
            checkpoint_lsn,
        };
        validate_watermark(&record.id, watermark)?;
        Ok(watermark)
    }
}

/// Verified consumer watermark paired with its conditional-write version token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerProgressSnapshot {
    pub consumer_id: SearchProjectionConsumerId,
    pub watermark: ConsumerWatermark,
    pub version: ObjectVersion,
}

/// Fail-closed error returned by [`ConsumerProgressBridge`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProgressBridgeError {
    InvalidConsumerId(String),
    InvalidWatermark(String),
    WatermarkRegression {
        consumer_id: String,
        field: &'static str,
        current: u64,
        requested: u64,
    },
    CasConflict {
        consumer_id: String,
        expected: Option<ObjectVersion>,
        actual: Option<ObjectVersion>,
    },
    Unavailable(String),
    Port(StoragePortError),
}

impl fmt::Display for ProgressBridgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConsumerId(message) => {
                write!(f, "invalid consumer progress ID: {message}")
            }
            Self::InvalidWatermark(message) => {
                write!(f, "invalid consumer watermark: {message}")
            }
            Self::WatermarkRegression {
                consumer_id,
                field,
                current,
                requested,
            } => write!(
                f,
                "consumer progress regression for {consumer_id}.{field}: current {current}, requested {requested}"
            ),
            Self::CasConflict {
                consumer_id,
                expected,
                actual,
            } => write!(
                f,
                "consumer progress CAS conflict for {consumer_id}: expected {expected:?}, found {actual:?}"
            ),
            Self::Unavailable(message) => {
                write!(f, "consumer progress store unavailable: {message}")
            }
            Self::Port(error) => write!(f, "consumer progress port error: {error}"),
        }
    }
}

impl std::error::Error for ProgressBridgeError {}

impl From<ProgressBridgeError> for HawDBError {
    fn from(error: ProgressBridgeError) -> Self {
        HawDBError::Storage(error.to_string())
    }
}

fn validate_watermark(
    consumer_id: &str,
    watermark: ConsumerWatermark,
) -> Result<(), ProgressBridgeError> {
    if let Some(s3) = watermark.s3_durable_lsn
        && s3 > watermark.committed_lsn
    {
        return Err(ProgressBridgeError::InvalidWatermark(format!(
            "consumer {consumer_id}: s3_durable_lsn ({s3}) exceeds committed_lsn ({})",
            watermark.committed_lsn
        )));
    }
    if let Some(cp) = watermark.checkpoint_lsn
        && cp > watermark.committed_lsn
    {
        return Err(ProgressBridgeError::InvalidWatermark(format!(
            "consumer {consumer_id}: checkpoint_lsn ({cp}) exceeds committed_lsn ({})",
            watermark.committed_lsn
        )));
    }
    Ok(())
}

fn check_monotonic_advance(
    consumer_id: &str,
    current: ConsumerWatermark,
    next: ConsumerWatermark,
) -> Result<(), ProgressBridgeError> {
    if next.committed_lsn < current.committed_lsn {
        return Err(ProgressBridgeError::WatermarkRegression {
            consumer_id: consumer_id.to_owned(),
            field: "committed_lsn",
            current: current.committed_lsn,
            requested: next.committed_lsn,
        });
    }
    check_optional_monotonic(
        consumer_id,
        "s3_durable_lsn",
        current.s3_durable_lsn,
        next.s3_durable_lsn,
    )?;
    check_optional_monotonic(
        consumer_id,
        "checkpoint_lsn",
        current.checkpoint_lsn,
        next.checkpoint_lsn,
    )
}

fn check_optional_monotonic(
    consumer_id: &str,
    field: &'static str,
    current: Option<u64>,
    requested: Option<u64>,
) -> Result<(), ProgressBridgeError> {
    if let Some(cur) = current {
        match requested {
            None => {
                return Err(ProgressBridgeError::WatermarkRegression {
                    consumer_id: consumer_id.to_owned(),
                    field,
                    current: cur,
                    requested: 0,
                });
            }
            Some(req) if req < cur => {
                return Err(ProgressBridgeError::WatermarkRegression {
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

fn map_port_error(consumer_id: &str, error: StoragePortError) -> ProgressBridgeError {
    match error {
        StoragePortError::PreconditionFailed {
            expected, actual, ..
        } => ProgressBridgeError::CasConflict {
            consumer_id: consumer_id.to_owned(),
            expected,
            actual,
        },
        StoragePortError::WatermarkRegression {
            consumer_id,
            field,
            current,
            requested,
        } => ProgressBridgeError::WatermarkRegression {
            consumer_id,
            field,
            current,
            requested,
        },
        StoragePortError::InvalidRequest(message) => ProgressBridgeError::InvalidWatermark(message),
        StoragePortError::Unavailable(message) => ProgressBridgeError::Unavailable(message),
        other => ProgressBridgeError::Port(other),
    }
}

fn decode_snapshot(
    expected_id: &SearchProjectionConsumerId,
    progress: ConsumerProgress,
) -> Result<ConsumerProgressSnapshot, ProgressBridgeError> {
    if progress.consumer_id != expected_id.as_str() {
        return Err(ProgressBridgeError::Unavailable(format!(
            "progress store returned consumer_id {:?}, expected {:?}",
            progress.consumer_id,
            expected_id.as_str()
        )));
    }
    let watermark = ConsumerWatermark {
        committed_lsn: progress.committed_lsn,
        s3_durable_lsn: progress.s3_durable_lsn,
        checkpoint_lsn: progress.checkpoint_lsn,
    };
    validate_watermark(expected_id.as_str(), watermark)?;
    Ok(ConsumerProgressSnapshot {
        consumer_id: expected_id.clone(),
        watermark,
        version: progress.version,
    })
}

/// Bridge adapting [`SearchProjectionConsumerId`] / [`Record`] updates onto any
/// [`ProgressStore`] backend.
pub struct ConsumerProgressBridge<'a> {
    store: &'a dyn ProgressStore,
}

impl<'a> ConsumerProgressBridge<'a> {
    pub fn new(store: &'a dyn ProgressStore) -> Self {
        Self { store }
    }

    /// Loads and validates the consumer's durable watermark snapshot, if any.
    pub fn load(
        &self,
        consumer_id: &SearchProjectionConsumerId,
    ) -> Result<Option<ConsumerProgressSnapshot>, ProgressBridgeError> {
        let loaded = self
            .store
            .load_progress(consumer_id.as_str())
            .map_err(|error| map_port_error(consumer_id.as_str(), error))?;
        loaded
            .map(|progress| decode_snapshot(consumer_id, progress))
            .transpose()
    }

    /// Conditionally writes `next` using `expected_version` (`None` creates,
    /// `Some(v)` requires an exact version match).
    pub fn advance_cas(
        &self,
        consumer_id: &SearchProjectionConsumerId,
        expected_version: Option<ObjectVersion>,
        next: ConsumerWatermark,
    ) -> Result<ConsumerProgressSnapshot, ProgressBridgeError> {
        validate_watermark(consumer_id.as_str(), next)?;
        let saved = self
            .store
            .compare_and_swap_progress(ProgressUpdate {
                consumer_id: consumer_id.as_str().to_owned(),
                expected_version,
                committed_lsn: next.committed_lsn,
                s3_durable_lsn: next.s3_durable_lsn,
                checkpoint_lsn: next.checkpoint_lsn,
            })
            .map_err(|error| map_port_error(consumer_id.as_str(), error))?;
        let snapshot = decode_snapshot(consumer_id, saved)?;
        if snapshot.watermark != next {
            return Err(ProgressBridgeError::Unavailable(format!(
                "progress store returned watermark {:?}, expected {:?}",
                snapshot.watermark, next
            )));
        }
        Ok(snapshot)
    }

    /// Performs one monotonic load-validate-CAS step without silently retrying
    /// past a concurrent conflict. Returns the existing snapshot unchanged when
    /// `next` equals the stored watermark.
    pub fn advance_monotonic(
        &self,
        consumer_id: &SearchProjectionConsumerId,
        next: ConsumerWatermark,
    ) -> Result<ConsumerProgressSnapshot, ProgressBridgeError> {
        validate_watermark(consumer_id.as_str(), next)?;
        match self.load(consumer_id)? {
            Some(current) => {
                check_monotonic_advance(consumer_id.as_str(), current.watermark, next)?;
                if next == current.watermark {
                    return Ok(current);
                }
                self.advance_cas(consumer_id, Some(current.version), next)
            }
            None => self.advance_cas(consumer_id, None, next),
        }
    }

    /// Maps a [`ConsumerRegistry`](super::ConsumerRegistry) [`Record`] onto a
    /// conditional [`ProgressStore`] update.
    pub fn sync_from_record(
        &self,
        record: &Record,
        expected_version: Option<ObjectVersion>,
        s3_durable_lsn: Option<u64>,
        checkpoint_lsn: Option<u64>,
    ) -> Result<ConsumerProgressSnapshot, ProgressBridgeError> {
        let consumer_id = SearchProjectionConsumerId::new(record.id.clone())
            .map_err(|error| ProgressBridgeError::InvalidConsumerId(error.to_string()))?;
        let watermark =
            ConsumerWatermark::from_record_with_watermarks(record, s3_durable_lsn, checkpoint_lsn)?;
        self.advance_cas(&consumer_id, expected_version, watermark)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_storage::ports::StoragePortResult;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    #[derive(Default)]
    struct MemoryProgressStore {
        state: Mutex<MemoryState>,
    }

    #[derive(Default)]
    struct MemoryState {
        next_version: u64,
        entries: BTreeMap<String, ConsumerProgress>,
        fail_load: Option<StoragePortError>,
        fail_cas: Option<StoragePortError>,
        override_returned_id: Option<String>,
        override_returned_committed: Option<u64>,
    }

    impl ProgressStore for MemoryProgressStore {
        fn load_progress(&self, consumer_id: &str) -> StoragePortResult<Option<ConsumerProgress>> {
            let state = self.state.lock().unwrap();
            if let Some(error) = &state.fail_load {
                return Err(error.clone());
            }
            let Some(mut progress) = state.entries.get(consumer_id).cloned() else {
                return Ok(None);
            };
            if let Some(id) = &state.override_returned_id {
                progress.consumer_id = id.clone();
            }
            Ok(Some(progress))
        }

        fn compare_and_swap_progress(
            &self,
            update: ProgressUpdate,
        ) -> StoragePortResult<ConsumerProgress> {
            let mut state = self.state.lock().unwrap();
            if let Some(error) = &state.fail_cas {
                return Err(error.clone());
            }
            if let Some(s3) = update.s3_durable_lsn
                && s3 > update.committed_lsn
            {
                return Err(StoragePortError::InvalidRequest("s3 > committed".into()));
            }
            if let Some(cp) = update.checkpoint_lsn
                && cp > update.committed_lsn
            {
                return Err(StoragePortError::InvalidRequest("cp > committed".into()));
            }
            let existing = state.entries.get(&update.consumer_id).cloned();
            let current_version = existing.as_ref().map(|p| p.version.clone());
            if current_version != update.expected_version {
                return Err(StoragePortError::PreconditionFailed {
                    key: update.consumer_id,
                    expected: update.expected_version,
                    actual: current_version,
                });
            }
            if let Some(cur) = existing {
                if update.committed_lsn < cur.committed_lsn {
                    return Err(StoragePortError::WatermarkRegression {
                        consumer_id: update.consumer_id,
                        field: "committed_lsn",
                        current: cur.committed_lsn,
                        requested: update.committed_lsn,
                    });
                }
                if let Some(cur_s3) = cur.s3_durable_lsn
                    && update.s3_durable_lsn.is_none_or(|req| req < cur_s3)
                {
                    return Err(StoragePortError::WatermarkRegression {
                        consumer_id: update.consumer_id,
                        field: "s3_durable_lsn",
                        current: cur_s3,
                        requested: update.s3_durable_lsn.unwrap_or(0),
                    });
                }
                if let Some(cur_cp) = cur.checkpoint_lsn
                    && update.checkpoint_lsn.is_none_or(|req| req < cur_cp)
                {
                    return Err(StoragePortError::WatermarkRegression {
                        consumer_id: update.consumer_id,
                        field: "checkpoint_lsn",
                        current: cur_cp,
                        requested: update.checkpoint_lsn.unwrap_or(0),
                    });
                }
            }
            state.next_version += 1;
            let stored = ConsumerProgress {
                consumer_id: update.consumer_id.clone(),
                committed_lsn: update.committed_lsn,
                s3_durable_lsn: update.s3_durable_lsn,
                checkpoint_lsn: update.checkpoint_lsn,
                version: ObjectVersion::new(format!("v{}", state.next_version)),
            };
            state.entries.insert(update.consumer_id, stored.clone());
            let mut returned = stored;
            if let Some(id) = &state.override_returned_id {
                returned.consumer_id = id.clone();
            }
            if let Some(committed) = state.override_returned_committed {
                returned.committed_lsn = committed;
            }
            Ok(returned)
        }
    }

    fn sample_record(id: &str, epoch: u64) -> Record {
        let uuid = "01950000-0000-7000-8000-000000000001".to_string();
        Record {
            checkpoint_uuid: uuid.clone(),
            durable_complete_through_epoch: epoch,
            expires_at_commit_epoch: epoch + 100,
            id: id.into(),
            max_idle_commits: 10,
            projection_uuid: uuid.clone(),
            registration_uuid: uuid,
            snapshot_encoded_len: 512,
            snapshot_sha256: "a".repeat(64),
        }
    }

    #[test]
    fn memory_bridge_covers_monotonicity_cas_validation_and_fail_closed_errors() {
        let store = MemoryProgressStore::default();
        let bridge = ConsumerProgressBridge::new(&store);
        let id = SearchProjectionConsumerId::new("consumer_a").unwrap();

        assert_eq!(bridge.load(&id).unwrap(), None);

        // Initial create from ConsumerRegistry::Record does not claim S3 durability.
        let rec = sample_record("consumer_a", 10);
        let s1 = bridge.sync_from_record(&rec, None, None, Some(8)).unwrap();
        assert_eq!(
            s1.watermark,
            ConsumerWatermark {
                committed_lsn: 10,
                s3_durable_lsn: None,
                checkpoint_lsn: Some(8),
            }
        );
        assert_eq!(s1.version, ObjectVersion::new("v1"));

        // Duplicate create conflicts.
        let dup = bridge.advance_cas(&id, None, s1.watermark).unwrap_err();
        assert!(matches!(dup, ProgressBridgeError::CasConflict { .. }));

        // Invalid watermarks fail before hitting the store.
        let bad_s3 = bridge
            .advance_cas(
                &id,
                Some(s1.version.clone()),
                ConsumerWatermark {
                    committed_lsn: 10,
                    s3_durable_lsn: Some(11),
                    checkpoint_lsn: Some(8),
                },
            )
            .unwrap_err();
        assert!(matches!(bad_s3, ProgressBridgeError::InvalidWatermark(_)));
        let bad_cp = bridge
            .sync_from_record(&rec, Some(s1.version.clone()), None, Some(11))
            .unwrap_err();
        assert!(matches!(bad_cp, ProgressBridgeError::InvalidWatermark(_)));
        assert!(matches!(
            bridge
                .sync_from_record(&sample_record("bad/id", 10), None, None, None)
                .unwrap_err(),
            ProgressBridgeError::InvalidConsumerId(_)
        ));

        // Advance watermarks monotonically.
        let w2 = ConsumerWatermark {
            committed_lsn: 15,
            s3_durable_lsn: Some(12),
            checkpoint_lsn: Some(10),
        };
        let s2 = bridge
            .advance_cas(&id, Some(s1.version.clone()), w2)
            .unwrap();
        assert_eq!(s2.version, ObjectVersion::new("v2"));

        // Stale CAS conflicts without mutating stored state.
        let stale = bridge
            .advance_cas(
                &id,
                Some(s1.version),
                ConsumerWatermark {
                    committed_lsn: 20,
                    s3_durable_lsn: Some(15),
                    checkpoint_lsn: Some(12),
                },
            )
            .unwrap_err();
        assert!(matches!(stale, ProgressBridgeError::CasConflict { .. }));
        assert_eq!(bridge.load(&id).unwrap().unwrap().version, s2.version);

        // No-op monotonic advance keeps the exact version without writing.
        let same = bridge.advance_monotonic(&id, w2).unwrap();
        assert_eq!(same, s2);

        // Regressions (lower value or Some -> None) fail closed.
        for bad in [
            ConsumerWatermark {
                committed_lsn: 14,
                s3_durable_lsn: Some(12),
                checkpoint_lsn: Some(10),
            },
            ConsumerWatermark {
                committed_lsn: 15,
                s3_durable_lsn: Some(11),
                checkpoint_lsn: Some(10),
            },
            ConsumerWatermark {
                committed_lsn: 15,
                s3_durable_lsn: None,
                checkpoint_lsn: Some(10),
            },
            ConsumerWatermark {
                committed_lsn: 15,
                s3_durable_lsn: Some(12),
                checkpoint_lsn: None,
            },
        ] {
            let err = bridge.advance_monotonic(&id, bad).unwrap_err();
            assert!(
                matches!(err, ProgressBridgeError::WatermarkRegression { .. }),
                "expected regression for {bad:?}, got {err:?}"
            );
        }

        // Backend identity mismatch or altered watermark fails closed.
        store.state.lock().unwrap().override_returned_id = Some("other".into());
        assert!(matches!(
            bridge.load(&id).unwrap_err(),
            ProgressBridgeError::Unavailable(_)
        ));
        store.state.lock().unwrap().override_returned_id = None;
        store.state.lock().unwrap().override_returned_committed = Some(99);
        assert!(matches!(
            bridge
                .advance_cas(
                    &id,
                    Some(s2.version.clone()),
                    ConsumerWatermark {
                        committed_lsn: 16,
                        s3_durable_lsn: Some(12),
                        checkpoint_lsn: Some(10),
                    },
                )
                .unwrap_err(),
            ProgressBridgeError::Unavailable(_)
        ));
        store.state.lock().unwrap().override_returned_committed = None;

        // Unavailable backend fails closed on both load and CAS.
        {
            let mut state = store.state.lock().unwrap();
            state.fail_load = Some(StoragePortError::Unavailable("down".into()));
            state.fail_cas = Some(StoragePortError::Unavailable("down".into()));
        }
        assert!(matches!(
            bridge.load(&id).unwrap_err(),
            ProgressBridgeError::Unavailable(_)
        ));
        assert!(matches!(
            bridge.advance_cas(&id, Some(s2.version), w2).unwrap_err(),
            ProgressBridgeError::Unavailable(_)
        ));
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn local_progress_store_bridge_matches_direct_port_and_survives_reopen() {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "hawdb_progress_bridge_parity_{}_{nanos}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let id = SearchProjectionConsumerId::new("main_consumer").unwrap();
        let local = hawdb_storage::ports::LocalProgressStore::open(&dir).unwrap();
        let bridge = ConsumerProgressBridge::new(&local);

        assert_eq!(bridge.load(&id).unwrap(), None);

        // Initial write via sync_from_record.
        let rec = sample_record("main_consumer", 10);
        let s1 = bridge
            .sync_from_record(&rec, None, Some(5), Some(4))
            .unwrap();

        // Reopen fresh LocalProgressStore and verify parity with direct load_progress.
        let reopened = hawdb_storage::ports::LocalProgressStore::open(&dir).unwrap();
        let reopened_bridge = ConsumerProgressBridge::new(&reopened);
        let loaded = reopened_bridge.load(&id).unwrap().unwrap();
        let direct = reopened.load_progress(id.as_str()).unwrap().unwrap();
        assert_eq!(loaded, s1);
        assert_eq!(direct.committed_lsn, loaded.watermark.committed_lsn);
        assert_eq!(direct.s3_durable_lsn, loaded.watermark.s3_durable_lsn);
        assert_eq!(direct.checkpoint_lsn, loaded.watermark.checkpoint_lsn);
        assert_eq!(direct.version, loaded.version);

        // Monotonic advance, idempotent replay, stale CAS, and regression checks.
        let w2 = ConsumerWatermark {
            committed_lsn: 20,
            s3_durable_lsn: Some(15),
            checkpoint_lsn: Some(10),
        };
        let s2 = reopened_bridge.advance_monotonic(&id, w2).unwrap();
        assert_ne!(s1.version, s2.version);
        assert_eq!(reopened_bridge.advance_monotonic(&id, w2).unwrap(), s2);

        let stale = reopened_bridge
            .advance_cas(
                &id,
                Some(s1.version),
                ConsumerWatermark {
                    committed_lsn: 25,
                    s3_durable_lsn: Some(20),
                    checkpoint_lsn: Some(15),
                },
            )
            .unwrap_err();
        assert!(matches!(stale, ProgressBridgeError::CasConflict { .. }));

        let regressed = reopened_bridge
            .advance_cas(
                &id,
                Some(s2.version.clone()),
                ConsumerWatermark {
                    committed_lsn: 20,
                    s3_durable_lsn: Some(14),
                    checkpoint_lsn: Some(10),
                },
            )
            .unwrap_err();
        assert!(matches!(
            regressed,
            ProgressBridgeError::WatermarkRegression { .. }
        ));

        let cleared_s3 = reopened_bridge
            .advance_cas(
                &id,
                Some(s2.version.clone()),
                ConsumerWatermark {
                    committed_lsn: 21,
                    s3_durable_lsn: None,
                    checkpoint_lsn: Some(10),
                },
            )
            .unwrap_err();
        assert!(matches!(
            cleared_s3,
            ProgressBridgeError::WatermarkRegression { .. }
        ));

        assert_eq!(reopened_bridge.load(&id).unwrap().unwrap(), s2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
