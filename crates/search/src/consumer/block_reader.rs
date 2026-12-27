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

//! Bounded, digest-verified read-only block access over [`BlockReader`]
//! (Stage 3c of #2262).
//!
//! Complements the embedded `O_TMPFILE` / mmap paths in
//! `out_of_core::verified_body`, `lexical_projection::artifacts`, and
//! `hawdb_vector_projection::artifact` without altering them. Every read
//! enforces explicit byte bounds before invoking the backend and independently
//! re-verifies [`ObjectReference`] length and domain-separated SHA-256 on the
//! returned bytes so a faulty or dishonest backend fails closed.

use std::fmt;

use hawdb_core::HawDBError;
use hawdb_storage::immutable_object::ObjectReference;
use hawdb_storage::ports::{verify_object_reference, BlockReader, StoragePortError};

use super::generation_metadata::MetadataView;

/// Explicit read bounds enforced before and after calling [`BlockReader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockReadLimits {
    pub max_block_bytes: u64,
    pub max_total_bytes: u64,
}

impl BlockReadLimits {
    pub const fn new(max_block_bytes: u64, max_total_bytes: u64) -> Self {
        Self {
            max_block_bytes,
            max_total_bytes,
        }
    }
}

/// Fail-closed error returned by [`ConsumerBlockReader`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsumerBlockReadError {
    NotFound(ObjectReference),
    DigestMismatch {
        reference: ObjectReference,
        actual_bytes: u64,
    },
    LimitExceeded {
        requested_bytes: u64,
        limit_bytes: u64,
        scope: &'static str,
    },
    BatchLengthMismatch {
        expected: usize,
        actual: usize,
    },
    Unavailable(String),
    Port(StoragePortError),
}

impl fmt::Display for ConsumerBlockReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(reference) => write!(
                f,
                "immutable block not found: {:?}/{}",
                reference.kind,
                reference.path_component()
            ),
            Self::DigestMismatch {
                reference,
                actual_bytes,
            } => write!(
                f,
                "immutable block digest mismatch for {:?}/{}: expected {} bytes ({}), got {} bytes",
                reference.kind,
                reference.path_component(),
                reference.byte_length,
                reference.sha256,
                actual_bytes
            ),
            Self::LimitExceeded {
                requested_bytes,
                limit_bytes,
                scope,
            } => write!(
                f,
                "immutable block {scope} byte limit exceeded: {requested_bytes} > {limit_bytes}"
            ),
            Self::BatchLengthMismatch { expected, actual } => write!(
                f,
                "immutable block batch length mismatch: expected {expected}, got {actual}"
            ),
            Self::Unavailable(message) => write!(f, "block reader unavailable: {message}"),
            Self::Port(error) => write!(f, "block reader port error: {error}"),
        }
    }
}

impl std::error::Error for ConsumerBlockReadError {}

impl From<ConsumerBlockReadError> for HawDBError {
    fn from(error: ConsumerBlockReadError) -> Self {
        HawDBError::Storage(error.to_string())
    }
}

fn map_port_error(
    reference: Option<ObjectReference>,
    error: StoragePortError,
) -> ConsumerBlockReadError {
    match error {
        StoragePortError::NotFound { .. } => match reference {
            Some(reference) => ConsumerBlockReadError::NotFound(reference),
            None => ConsumerBlockReadError::Unavailable("block not found".to_owned()),
        },
        StoragePortError::DigestMismatch {
            reference,
            actual_bytes,
            ..
        } => ConsumerBlockReadError::DigestMismatch {
            reference,
            actual_bytes,
        },
        StoragePortError::Unavailable(message) => ConsumerBlockReadError::Unavailable(message),
        other => ConsumerBlockReadError::Port(other),
    }
}

fn verify_bytes(
    reference: ObjectReference,
    bytes: &[u8],
    max_block_bytes: u64,
) -> Result<(), ConsumerBlockReadError> {
    let actual_bytes = bytes.len() as u64;
    if actual_bytes > max_block_bytes {
        return Err(ConsumerBlockReadError::LimitExceeded {
            requested_bytes: actual_bytes,
            limit_bytes: max_block_bytes,
            scope: "block",
        });
    }
    verify_object_reference(reference, bytes)
        .map_err(|error| map_port_error(Some(reference), error))
}

/// Read-only, bounded, digest-verified adapter over any [`BlockReader`].
pub struct ConsumerBlockReader<'a> {
    reader: &'a dyn BlockReader,
    limits: BlockReadLimits,
}

impl<'a> ConsumerBlockReader<'a> {
    pub fn new(reader: &'a dyn BlockReader, limits: BlockReadLimits) -> Self {
        Self { reader, limits }
    }

    /// Reads and independently verifies one immutable content-addressed block.
    pub fn read_block(
        &self,
        reference: ObjectReference,
    ) -> Result<Vec<u8>, ConsumerBlockReadError> {
        if reference.byte_length > self.limits.max_block_bytes {
            return Err(ConsumerBlockReadError::LimitExceeded {
                requested_bytes: reference.byte_length,
                limit_bytes: self.limits.max_block_bytes,
                scope: "block",
            });
        }
        if reference.byte_length > self.limits.max_total_bytes {
            return Err(ConsumerBlockReadError::LimitExceeded {
                requested_bytes: reference.byte_length,
                limit_bytes: self.limits.max_total_bytes,
                scope: "total",
            });
        }
        let bytes = self
            .reader
            .read_block(reference)
            .map_err(|error| map_port_error(Some(reference), error))?;
        verify_bytes(reference, &bytes, self.limits.max_block_bytes)?;
        Ok(bytes)
    }

    /// Reads and independently verifies a batch of immutable blocks in order.
    /// Rejects per-block or cumulative limit violations before calling the
    /// underlying [`BlockReader`].
    pub fn read_blocks(
        &self,
        references: &[ObjectReference],
    ) -> Result<Vec<Vec<u8>>, ConsumerBlockReadError> {
        let mut total_bytes: u64 = 0;
        for &reference in references {
            if reference.byte_length > self.limits.max_block_bytes {
                return Err(ConsumerBlockReadError::LimitExceeded {
                    requested_bytes: reference.byte_length,
                    limit_bytes: self.limits.max_block_bytes,
                    scope: "block",
                });
            }
            total_bytes = total_bytes.checked_add(reference.byte_length).ok_or(
                ConsumerBlockReadError::LimitExceeded {
                    requested_bytes: u64::MAX,
                    limit_bytes: self.limits.max_total_bytes,
                    scope: "total",
                },
            )?;
            if total_bytes > self.limits.max_total_bytes {
                return Err(ConsumerBlockReadError::LimitExceeded {
                    requested_bytes: total_bytes,
                    limit_bytes: self.limits.max_total_bytes,
                    scope: "total",
                });
            }
        }
        if references.is_empty() {
            return Ok(Vec::new());
        }
        let blocks = self
            .reader
            .read_blocks(references)
            .map_err(|error| map_port_error(None, error))?;
        if blocks.len() != references.len() {
            return Err(ConsumerBlockReadError::BatchLengthMismatch {
                expected: references.len(),
                actual: blocks.len(),
            });
        }
        let mut verified_total: u64 = 0;
        for (&reference, bytes) in references.iter().zip(blocks.iter()) {
            verify_bytes(reference, bytes, self.limits.max_block_bytes)?;
            verified_total = verified_total.saturating_add(bytes.len() as u64);
            if verified_total > self.limits.max_total_bytes {
                return Err(ConsumerBlockReadError::LimitExceeded {
                    requested_bytes: verified_total,
                    limit_bytes: self.limits.max_total_bytes,
                    scope: "total",
                });
            }
        }
        Ok(blocks)
    }

    /// Reads and verifies the `search_manifest` block referenced by `metadata`.
    pub fn read_search_manifest(
        &self,
        metadata: &MetadataView<'_>,
    ) -> Result<Vec<u8>, ConsumerBlockReadError> {
        self.read_block(metadata.search_manifest())
    }

    /// Looks up `name` in `metadata`'s validated borrowed index and reads its
    /// verified block. Absent entries stay `Ok(None)`.
    pub fn read_named_artifact(
        &self,
        metadata: &MetadataView<'_>,
        name: &str,
    ) -> Result<Option<Vec<u8>>, ConsumerBlockReadError> {
        let Some(reference) = metadata.artifact(name) else {
            return Ok(None);
        };
        self.read_block(reference).map(Some)
    }

    /// Reads every artifact referenced by `metadata` in a single batched
    /// [`BlockReader::read_blocks`] call, preserving sorted artifact order.
    pub fn read_all_artifacts<'m>(
        &self,
        metadata: &MetadataView<'m>,
    ) -> Result<Vec<(&'m str, Vec<u8>)>, ConsumerBlockReadError> {
        let mut names = Vec::with_capacity(metadata.artifact_count());
        let mut references = Vec::with_capacity(metadata.artifact_count());
        for artifact in metadata.artifacts() {
            names.push(artifact.name);
            references.push(artifact.reference);
        }
        let blocks = self.read_blocks(&references)?;
        Ok(names.into_iter().zip(blocks).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consumer::generation_metadata::{ArtifactReference, MetadataInput, MetadataLimits};
    use crate::consumer::ConsumerBinding;
    use hawdb_core::{RuntimeTaskContext, Uuid};
    use hawdb_storage::immutable_object::{identity_digest, ObjectKind};
    use hawdb_storage::ports::StoragePortResult;
    use std::collections::BTreeMap;
    use std::num::NonZeroU64;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    fn make_ref(kind: ObjectKind, bytes: &[u8]) -> ObjectReference {
        let format_version = kind.current_format_version();
        ObjectReference {
            kind,
            format_version,
            byte_length: bytes.len() as u64,
            sha256: identity_digest(kind, format_version, bytes),
        }
    }

    fn encode_metadata(
        manifest_ref: ObjectReference,
        artifacts: &[ArtifactReference<'_>],
    ) -> Vec<u8> {
        let uuid = Uuid::parse_str("01950000-0000-7000-8000-000000000001").unwrap();
        let binding = ConsumerBinding {
            database_uuid: uuid,
            projection_uuid: uuid,
            consumer_id: "consumer_c".into(),
            registration_uuid: uuid,
            checkpoint_uuid: uuid,
        };
        let input = MetadataInput {
            binding: &binding,
            source_epoch: 7,
            target_incarnation: NonZeroU64::new(1).unwrap(),
            generation: NonZeroU64::new(2).unwrap(),
            operation: NonZeroU64::new(3).unwrap(),
            component_uuid: uuid,
            search_manifest: manifest_ref,
            artifacts,
        };
        let mut out = Vec::new();
        let limits = MetadataLimits {
            encoded_bytes: 64 * 1024,
            artifacts: 16,
            artifact_bytes: 64 * 1024,
        };
        input
            .encode_to(&mut out, limits, &RuntimeTaskContext::default())
            .unwrap();
        out
    }

    fn decode_metadata(bytes: &[u8]) -> MetadataView<'_> {
        let limits = MetadataLimits {
            encoded_bytes: 64 * 1024,
            artifacts: 16,
            artifact_bytes: 64 * 1024,
        };
        MetadataView::decode(bytes, limits, &RuntimeTaskContext::default()).unwrap()
    }

    #[derive(Default)]
    struct MemoryBlockReader {
        blocks: Mutex<BTreeMap<ObjectReference, Vec<u8>>>,
        calls: AtomicUsize,
        batch_calls: AtomicUsize,
        fail: Mutex<Option<StoragePortError>>,
        truncate_batch: Mutex<bool>,
    }

    impl BlockReader for MemoryBlockReader {
        fn read_block(&self, reference: ObjectReference) -> StoragePortResult<Vec<u8>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let fail = self.fail.lock().unwrap().clone();
            if let Some(err) = fail {
                return Err(err);
            }
            self.blocks
                .lock()
                .unwrap()
                .get(&reference)
                .cloned()
                .ok_or(StoragePortError::NotFound {
                    key: reference.path_component(),
                })
        }

        fn read_blocks(&self, references: &[ObjectReference]) -> StoragePortResult<Vec<Vec<u8>>> {
            self.batch_calls.fetch_add(1, Ordering::Relaxed);
            let fail = self.fail.lock().unwrap().clone();
            if let Some(err) = fail {
                return Err(err);
            }
            let map = self.blocks.lock().unwrap();
            let mut out = Vec::with_capacity(references.len());
            for reference in references {
                out.push(map.get(reference).cloned().ok_or_else(|| {
                    StoragePortError::NotFound {
                        key: reference.path_component(),
                    }
                })?);
            }
            if *self.truncate_batch.lock().unwrap() {
                out.pop();
            }
            Ok(out)
        }
    }

    #[test]
    fn memory_block_reader_verifies_bounds_digests_batches_and_metadata() {
        let store = MemoryBlockReader::default();
        let manifest = b"manifest-payload".to_vec();
        let art_a = b"alpha-block".to_vec();
        let art_b = b"beta-block-data".to_vec();
        let manifest_ref = make_ref(ObjectKind::CheckpointArtifact, &manifest);
        let ref_a = make_ref(ObjectKind::CheckpointArtifact, &art_a);
        let ref_b = make_ref(ObjectKind::CheckpointArtifact, &art_b);

        {
            let mut map = store.blocks.lock().unwrap();
            map.insert(manifest_ref, manifest.clone());
            map.insert(ref_a, art_a.clone());
            map.insert(ref_b, art_b.clone());
        }

        let lex_name = "search_lexical.1.hawdb";
        let vec_name = "search_rabitq.1.hawdb";
        let meta_bytes = encode_metadata(
            manifest_ref,
            &[
                ArtifactReference {
                    name: lex_name,
                    reference: ref_a,
                },
                ArtifactReference {
                    name: vec_name,
                    reference: ref_b,
                },
            ],
        );
        let view = decode_metadata(&meta_bytes);
        let reader = ConsumerBlockReader::new(&store, BlockReadLimits::new(32, 64));

        assert_eq!(reader.read_search_manifest(&view).unwrap(), manifest);
        assert_eq!(
            reader.read_named_artifact(&view, lex_name).unwrap(),
            Some(art_a.clone())
        );
        assert_eq!(reader.read_named_artifact(&view, "missing").unwrap(), None);

        // read_all_artifacts issues one batched call in sorted order.
        let before_batch = store.batch_calls.load(Ordering::Relaxed);
        let all = reader.read_all_artifacts(&view).unwrap();
        assert_eq!(store.batch_calls.load(Ordering::Relaxed), before_batch + 1);
        assert_eq!(
            all,
            vec![(lex_name, art_a.clone()), (vec_name, art_b.clone())]
        );

        // Pre-flight per-block and cumulative limits reject without calling backend.
        let tight_block = ConsumerBlockReader::new(&store, BlockReadLimits::new(8, 64));
        let calls_before = store.calls.load(Ordering::Relaxed);
        assert!(matches!(
            tight_block.read_block(manifest_ref).unwrap_err(),
            ConsumerBlockReadError::LimitExceeded { scope: "block", .. }
        ));
        assert_eq!(store.calls.load(Ordering::Relaxed), calls_before);

        let tight_total = ConsumerBlockReader::new(&store, BlockReadLimits::new(32, 20));
        let batch_before = store.batch_calls.load(Ordering::Relaxed);
        assert!(matches!(
            tight_total.read_blocks(&[ref_a, ref_b]).unwrap_err(),
            ConsumerBlockReadError::LimitExceeded { scope: "total", .. }
        ));
        assert_eq!(store.batch_calls.load(Ordering::Relaxed), batch_before);

        // Faulty backend returning wrong batch length fails closed.
        *store.truncate_batch.lock().unwrap() = true;
        assert!(matches!(
            reader.read_blocks(&[ref_a, ref_b]).unwrap_err(),
            ConsumerBlockReadError::BatchLengthMismatch {
                expected: 2,
                actual: 1
            }
        ));
        *store.truncate_batch.lock().unwrap() = false;

        // Faulty backend returning tampered bytes without verifying still fails closed.
        store
            .blocks
            .lock()
            .unwrap()
            .insert(ref_a, b"ALPHA-block".to_vec());
        assert!(matches!(
            reader.read_block(ref_a).unwrap_err(),
            ConsumerBlockReadError::DigestMismatch { .. }
        ));

        // Unavailable and NotFound map cleanly.
        *store.fail.lock().unwrap() = Some(StoragePortError::Unavailable("offline".into()));
        assert!(matches!(
            reader.read_block(manifest_ref).unwrap_err(),
            ConsumerBlockReadError::Unavailable(_)
        ));
        *store.fail.lock().unwrap() = None;
        let missing_ref = make_ref(ObjectKind::CheckpointArtifact, b"absent");
        assert!(matches!(
            reader.read_block(missing_ref).unwrap_err(),
            ConsumerBlockReadError::NotFound(_)
        ));
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn local_block_reader_parity_detects_corruption_and_missing_blocks() {
        use hawdb_storage::ports::{
            block_object_key, LocalBlockReader, LocalObjectStorePort, ObjectStorePort, PutCondition,
        };
        use std::sync::atomic::AtomicU64;
        use std::sync::Arc;

        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "hawdb_consumer_block_reader_{}_{nanos}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let store = Arc::new(LocalObjectStorePort::open(&dir).unwrap());
        let manifest = b"local-manifest-v1".to_vec();
        let seg_a = b"local-lexical-segment".to_vec();
        let seg_b = b"local-vector-segment".to_vec();
        let manifest_ref = make_ref(ObjectKind::CheckpointArtifact, &manifest);
        let ref_a = make_ref(ObjectKind::CheckpointArtifact, &seg_a);
        let ref_b = make_ref(ObjectKind::CheckpointArtifact, &seg_b);

        for (reference, bytes) in [(manifest_ref, &manifest), (ref_a, &seg_a), (ref_b, &seg_b)] {
            store
                .put(&block_object_key(reference), bytes, PutCondition::IfAbsent)
                .unwrap();
        }

        let lex_name = "search_lexical.2.hawdb";
        let vec_name = "search_rabitq.2.hawdb";
        let meta_bytes = encode_metadata(
            manifest_ref,
            &[
                ArtifactReference {
                    name: lex_name,
                    reference: ref_a,
                },
                ArtifactReference {
                    name: vec_name,
                    reference: ref_b,
                },
            ],
        );
        let view = decode_metadata(&meta_bytes);
        let local_reader = LocalBlockReader::new(Arc::clone(&store));
        let reader = ConsumerBlockReader::new(&local_reader, BlockReadLimits::new(1024, 4096));

        assert_eq!(reader.read_search_manifest(&view).unwrap(), manifest);
        assert_eq!(
            reader.read_all_artifacts(&view).unwrap(),
            vec![(lex_name, seg_a.clone()), (vec_name, seg_b.clone())]
        );
        assert_eq!(reader.read_named_artifact(&view, "unknown").unwrap(), None);

        // Corrupt one byte on disk -> DigestMismatch fail-closed.
        let path_a = dir.join(block_object_key(ref_a));
        let mut corrupted = std::fs::read(&path_a).unwrap();
        corrupted[0] ^= 0xff;
        std::fs::write(&path_a, corrupted).unwrap();
        assert!(matches!(
            reader.read_named_artifact(&view, lex_name).unwrap_err(),
            ConsumerBlockReadError::DigestMismatch { .. }
        ));

        // Remove one block on disk -> NotFound fail-closed.
        std::fs::remove_file(dir.join(block_object_key(ref_b))).unwrap();
        assert!(matches!(
            reader.read_named_artifact(&view, vec_name).unwrap_err(),
            ConsumerBlockReadError::NotFound(_)
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
