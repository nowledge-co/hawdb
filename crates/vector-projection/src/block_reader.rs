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

//! Bounded, digest-verified read-only access to immutable vector artifacts and
//! partition metadata blocks over [`BlockReader`] (Stage 3d of #2262).
//!
//! Strictly gated behind `feature = "storage-io"` so standalone
//! `hawdb-vector-projection` consumers keep zero `hawdb-storage` dependency.
//! Complements the embedded `memmap2::Mmap` / `ProjectionReadAdmission` /
//! writer paths in [`crate::artifact`] without altering them.

use std::fmt;
use std::io;

use hawdb_core::{parse_versioned_magic, StorageFormatError, VersionedMagic};
use hawdb_storage::immutable_object::ObjectReference;
use hawdb_storage::ports::{
    block_object_key, verify_object_reference, BlockReader, StoragePortError,
};

use crate::artifact::{footer_bytes, footer_magic, verify_projection_payload};
use crate::error::ProjectionError;
use crate::model::{ProjectionManifest, SegmentDescriptor};

/// Explicit read bounds enforced before and after calling [`BlockReader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VectorBlockReadLimits {
    pub max_block_bytes: u64,
    pub max_total_bytes: u64,
}

impl VectorBlockReadLimits {
    pub const fn new(max_block_bytes: u64, max_total_bytes: u64) -> Self {
        Self {
            max_block_bytes,
            max_total_bytes,
        }
    }
}

/// Fail-closed error returned by [`VectorBlockReader`] and [`VerifiedVectorArtifact`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorBlockReadError {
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
    InvalidArtifact(String),
    UnsupportedFormat(StorageFormatError),
    Port(StoragePortError),
}

impl fmt::Display for VectorBlockReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(reference) => write!(
                f,
                "immutable vector block not found: {:?}/{}",
                reference.kind,
                reference.path_component()
            ),
            Self::DigestMismatch {
                reference,
                actual_bytes,
            } => write!(
                f,
                "immutable vector block digest mismatch for {:?}/{}: expected {} bytes ({}), got {} bytes",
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
                "immutable vector block {scope} byte limit exceeded: {requested_bytes} > {limit_bytes}"
            ),
            Self::BatchLengthMismatch { expected, actual } => write!(
                f,
                "immutable vector block batch length mismatch: expected {expected}, got {actual}"
            ),
            Self::Unavailable(message) => write!(f, "vector block reader unavailable: {message}"),
            Self::InvalidArtifact(reason) => {
                write!(f, "invalid vector projection artifact: {reason}")
            }
            Self::UnsupportedFormat(error) => fmt::Display::fmt(error, f),
            Self::Port(error) => write!(f, "vector block reader port error: {error}"),
        }
    }
}

impl std::error::Error for VectorBlockReadError {}

impl From<VectorBlockReadError> for ProjectionError {
    fn from(error: VectorBlockReadError) -> Self {
        match error {
            VectorBlockReadError::UnsupportedFormat(format) => {
                ProjectionError::UnsupportedFormat(format)
            }
            VectorBlockReadError::InvalidArtifact(reason) => {
                ProjectionError::CorruptArtifact(reason)
            }
            VectorBlockReadError::DigestMismatch { .. } => {
                ProjectionError::CorruptArtifact(error.to_string())
            }
            VectorBlockReadError::LimitExceeded {
                requested_bytes,
                limit_bytes,
                ..
            } => ProjectionError::ResourceBudgetExceeded {
                required: usize::try_from(requested_bytes).unwrap_or(usize::MAX),
                available: usize::try_from(limit_bytes).unwrap_or(usize::MAX),
            },
            VectorBlockReadError::NotFound(_)
            | VectorBlockReadError::Port(StoragePortError::NotFound { .. }) => {
                ProjectionError::Io(io::Error::new(io::ErrorKind::NotFound, error.to_string()))
            }
            VectorBlockReadError::BatchLengthMismatch { .. } => ProjectionError::Io(
                io::Error::new(io::ErrorKind::InvalidData, error.to_string()),
            ),
            VectorBlockReadError::Unavailable(_) | VectorBlockReadError::Port(_) => {
                ProjectionError::Io(io::Error::other(error.to_string()))
            }
        }
    }
}

fn map_port_error(
    reference: Option<ObjectReference>,
    references: &[ObjectReference],
    error: StoragePortError,
) -> VectorBlockReadError {
    match error {
        StoragePortError::NotFound { key } => {
            if let Some(reference) = reference {
                VectorBlockReadError::NotFound(reference)
            } else if let Some(&matched) = references.iter().find(|candidate| {
                block_object_key(**candidate) == key || candidate.path_component() == key
            }) {
                VectorBlockReadError::NotFound(matched)
            } else {
                VectorBlockReadError::Port(StoragePortError::NotFound { key })
            }
        }
        StoragePortError::DigestMismatch {
            reference,
            actual_bytes,
            ..
        } => VectorBlockReadError::DigestMismatch {
            reference,
            actual_bytes,
        },
        StoragePortError::Unavailable(message) => VectorBlockReadError::Unavailable(message),
        other => VectorBlockReadError::Port(other),
    }
}

fn verify_bytes(
    reference: ObjectReference,
    bytes: &[u8],
    max_block_bytes: u64,
) -> Result<(), VectorBlockReadError> {
    let actual_bytes = bytes.len() as u64;
    if actual_bytes > max_block_bytes {
        return Err(VectorBlockReadError::LimitExceeded {
            requested_bytes: actual_bytes,
            limit_bytes: max_block_bytes,
            scope: "block",
        });
    }
    verify_object_reference(reference, bytes)
        .map_err(|error| map_port_error(Some(reference), &[], error))
}

fn checked_segment_slice<'a>(
    payload: &'a [u8],
    descriptor: &SegmentDescriptor,
) -> Result<&'a [u8], VectorBlockReadError> {
    let offset = usize::try_from(descriptor.payload_offset).map_err(|_| {
        VectorBlockReadError::InvalidArtifact(format!(
            "segment {} payload offset overflows address space",
            descriptor.index
        ))
    })?;
    let length = usize::try_from(descriptor.payload_bytes).map_err(|_| {
        VectorBlockReadError::InvalidArtifact(format!(
            "segment {} payload length overflows address space",
            descriptor.index
        ))
    })?;
    let end = offset.checked_add(length).ok_or_else(|| {
        VectorBlockReadError::InvalidArtifact(format!(
            "segment {} payload range overflows",
            descriptor.index
        ))
    })?;
    let slice = payload.get(offset..end).ok_or_else(|| {
        VectorBlockReadError::InvalidArtifact(format!(
            "segment {} payload range exceeds artifact payload",
            descriptor.index
        ))
    })?;
    if crc32fast::hash(slice) != descriptor.payload_checksum {
        return Err(VectorBlockReadError::InvalidArtifact(format!(
            "segment {} checksum mismatch",
            descriptor.index
        )));
    }
    Ok(slice)
}

/// Immutable vector projection artifact fetched and validated via
/// [`BlockReader`].
///
/// Footer magic, manifest CRC32, manifest schema validation, and payload
/// length alignment are verified at construction time. Individual segments can
/// be CRC32-verified on demand via [`Self::segment_bytes`] or eagerly via
/// [`Self::verify_all_segments`].
#[derive(Debug, Clone)]
pub struct VerifiedVectorArtifact {
    reference: ObjectReference,
    bytes: Vec<u8>,
    payload_len: usize,
    manifest: ProjectionManifest,
}

impl VerifiedVectorArtifact {
    fn decode(reference: ObjectReference, bytes: Vec<u8>) -> Result<Self, VectorBlockReadError> {
        if bytes.len() < footer_bytes() {
            return Err(VectorBlockReadError::InvalidArtifact(
                "artifact is shorter than the footer".to_owned(),
            ));
        }
        let footer_start = bytes.len() - footer_bytes();
        let footer = &bytes[footer_start..];
        let manifest_bytes =
            u64::from_le_bytes(footer[..8].try_into().expect("fixed footer length"));
        let manifest_checksum =
            u32::from_le_bytes(footer[8..12].try_into().expect("fixed footer length"));
        if let VersionedMagic::Newer(found) = parse_versioned_magic(b"SKRQBF", 2, &footer[12..], 1)
        {
            return Err(VectorBlockReadError::UnsupportedFormat(
                StorageFormatError::unsupported_version(
                    hawdb_core::VECTOR_QUANTIZATION_FORMAT,
                    found,
                    1,
                ),
            ));
        }
        if &footer[12..] != footer_magic() {
            return Err(VectorBlockReadError::InvalidArtifact(
                "footer magic mismatch".to_owned(),
            ));
        }
        let manifest_offset = (bytes.len() as u64)
            .checked_sub(footer_bytes() as u64)
            .and_then(|offset| offset.checked_sub(manifest_bytes))
            .ok_or_else(|| {
                VectorBlockReadError::InvalidArtifact("manifest length exceeds artifact".to_owned())
            })?;
        let manifest_len = usize::try_from(manifest_bytes).map_err(|_| {
            VectorBlockReadError::InvalidArtifact(
                "manifest length exceeds address space".to_owned(),
            )
        })?;
        let payload_len = usize::try_from(manifest_offset).map_err(|_| {
            VectorBlockReadError::InvalidArtifact(
                "manifest offset exceeds address space".to_owned(),
            )
        })?;
        let encoded_manifest = &bytes[payload_len..payload_len + manifest_len];
        if crc32fast::hash(encoded_manifest) != manifest_checksum {
            return Err(VectorBlockReadError::InvalidArtifact(
                "manifest checksum mismatch".to_owned(),
            ));
        }
        let manifest: ProjectionManifest = serde_json::from_slice(encoded_manifest)
            .map_err(|error| VectorBlockReadError::InvalidArtifact(error.to_string()))?;
        manifest.validate().map_err(|error| match error {
            ProjectionError::UnsupportedFormat(format) => {
                VectorBlockReadError::UnsupportedFormat(format)
            }
            other => VectorBlockReadError::InvalidArtifact(other.to_string()),
        })?;
        if manifest.payload_bytes != manifest_offset {
            return Err(VectorBlockReadError::InvalidArtifact(
                "manifest offset does not match payload length".to_owned(),
            ));
        }
        Ok(Self {
            reference,
            bytes,
            payload_len,
            manifest,
        })
    }

    pub fn reference(&self) -> ObjectReference {
        self.reference
    }

    pub fn manifest(&self) -> &ProjectionManifest {
        &self.manifest
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Returns the bounds- and CRC32-verified payload slice for one segment.
    pub fn segment_bytes(&self, segment_index: usize) -> Result<&[u8], VectorBlockReadError> {
        let descriptor = self.manifest.segments.get(segment_index).ok_or_else(|| {
            VectorBlockReadError::InvalidArtifact(format!(
                "segment index {segment_index} out of bounds (count {})",
                self.manifest.segments.len()
            ))
        })?;
        checked_segment_slice(&self.bytes[..self.payload_len], descriptor)
    }

    /// Verifies every segment CRC32, row-level payload invariants, and the full
    /// payload CRC32 against the decoded manifest.
    pub fn verify_all_segments(&self) -> Result<(), VectorBlockReadError> {
        let payload = &self.bytes[..self.payload_len];
        verify_projection_payload(payload, &self.manifest).map_err(|error| match error {
            ProjectionError::UnsupportedFormat(format) => {
                VectorBlockReadError::UnsupportedFormat(format)
            }
            other => VectorBlockReadError::InvalidArtifact(other.to_string()),
        })
    }
}

/// Read-only, bounded, digest-verified adapter over any [`BlockReader`].
pub struct VectorBlockReader<'a> {
    reader: &'a dyn BlockReader,
    limits: VectorBlockReadLimits,
}

impl<'a> VectorBlockReader<'a> {
    pub fn new(reader: &'a dyn BlockReader, limits: VectorBlockReadLimits) -> Self {
        Self { reader, limits }
    }

    /// Reads and independently verifies one immutable content-addressed block.
    pub fn read_block(&self, reference: ObjectReference) -> Result<Vec<u8>, VectorBlockReadError> {
        if reference.byte_length > self.limits.max_block_bytes {
            return Err(VectorBlockReadError::LimitExceeded {
                requested_bytes: reference.byte_length,
                limit_bytes: self.limits.max_block_bytes,
                scope: "block",
            });
        }
        if reference.byte_length > self.limits.max_total_bytes {
            return Err(VectorBlockReadError::LimitExceeded {
                requested_bytes: reference.byte_length,
                limit_bytes: self.limits.max_total_bytes,
                scope: "total",
            });
        }
        let bytes = self
            .reader
            .read_block(reference)
            .map_err(|error| map_port_error(Some(reference), &[], error))?;
        let actual_bytes = bytes.len() as u64;
        if actual_bytes > self.limits.max_block_bytes {
            return Err(VectorBlockReadError::LimitExceeded {
                requested_bytes: actual_bytes,
                limit_bytes: self.limits.max_block_bytes,
                scope: "block",
            });
        }
        if actual_bytes > self.limits.max_total_bytes {
            return Err(VectorBlockReadError::LimitExceeded {
                requested_bytes: actual_bytes,
                limit_bytes: self.limits.max_total_bytes,
                scope: "total",
            });
        }
        verify_bytes(reference, &bytes, self.limits.max_block_bytes)?;
        Ok(bytes)
    }

    /// Reads and independently verifies a batch of immutable blocks in order.
    /// Rejects per-block or cumulative limit violations before calling the
    /// underlying [`BlockReader`].
    pub fn read_blocks(
        &self,
        references: &[ObjectReference],
    ) -> Result<Vec<Vec<u8>>, VectorBlockReadError> {
        let mut total_bytes: u64 = 0;
        for &reference in references {
            if reference.byte_length > self.limits.max_block_bytes {
                return Err(VectorBlockReadError::LimitExceeded {
                    requested_bytes: reference.byte_length,
                    limit_bytes: self.limits.max_block_bytes,
                    scope: "block",
                });
            }
            total_bytes = total_bytes.checked_add(reference.byte_length).ok_or(
                VectorBlockReadError::LimitExceeded {
                    requested_bytes: u64::MAX,
                    limit_bytes: self.limits.max_total_bytes,
                    scope: "total",
                },
            )?;
            if total_bytes > self.limits.max_total_bytes {
                return Err(VectorBlockReadError::LimitExceeded {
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
            .map_err(|error| map_port_error(None, references, error))?;
        if blocks.len() != references.len() {
            return Err(VectorBlockReadError::BatchLengthMismatch {
                expected: references.len(),
                actual: blocks.len(),
            });
        }
        let mut verified_total: u64 = 0;
        for (&reference, bytes) in references.iter().zip(blocks.iter()) {
            let actual_bytes = bytes.len() as u64;
            if actual_bytes > self.limits.max_block_bytes {
                return Err(VectorBlockReadError::LimitExceeded {
                    requested_bytes: actual_bytes,
                    limit_bytes: self.limits.max_block_bytes,
                    scope: "block",
                });
            }
            verified_total = verified_total.checked_add(actual_bytes).ok_or(
                VectorBlockReadError::LimitExceeded {
                    requested_bytes: u64::MAX,
                    limit_bytes: self.limits.max_total_bytes,
                    scope: "total",
                },
            )?;
            if verified_total > self.limits.max_total_bytes {
                return Err(VectorBlockReadError::LimitExceeded {
                    requested_bytes: verified_total,
                    limit_bytes: self.limits.max_total_bytes,
                    scope: "total",
                });
            }
            verify_bytes(reference, bytes, self.limits.max_block_bytes)?;
        }
        Ok(blocks)
    }

    /// Reads and verifies a batch of immutable partition metadata blocks.
    pub fn read_partition_metadata(
        &self,
        references: &[ObjectReference],
    ) -> Result<Vec<Vec<u8>>, VectorBlockReadError> {
        self.read_blocks(references)
    }

    /// Reads a vector projection artifact block and validates its footer,
    /// manifest CRC32, manifest invariants, and payload boundary.
    pub fn read_artifact(
        &self,
        reference: ObjectReference,
    ) -> Result<VerifiedVectorArtifact, VectorBlockReadError> {
        let bytes = self.read_block(reference)?;
        VerifiedVectorArtifact::decode(reference, bytes)
    }

    /// Same as [`Self::read_artifact`], and additionally verifies every segment
    /// CRC32 and the full payload CRC32 eagerly.
    pub fn read_artifact_verified(
        &self,
        reference: ObjectReference,
    ) -> Result<VerifiedVectorArtifact, VectorBlockReadError> {
        let artifact = self.read_artifact(reference)?;
        artifact.verify_all_segments()?;
        Ok(artifact)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifact::{FileProjection, ProjectionWriter};
    use crate::model::{ProjectionBuildConfig, ProjectionIdentity, RaBitQBitWidth};
    use hawdb_storage::immutable_object::{identity_digest, ObjectKind};
    use hawdb_storage::ports::StoragePortResult;
    use std::collections::BTreeMap;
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

    fn unique_test_dir(tag: &str) -> std::path::PathBuf {
        use std::sync::atomic::AtomicU64;
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "hawdb_vector_block_reader_{tag}_{}_{nanos}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn build_sample_artifact(dir: &std::path::Path) -> (Vec<u8>, ObjectReference, FileProjection) {
        let path = dir.join("search_rabitq.1.hawdb");
        let config = ProjectionBuildConfig::new(8, ProjectionIdentity::new(1))
            .with_bit_width(RaBitQBitWidth::One)
            .with_segment_rows(2);
        let mut writer = ProjectionWriter::create(&path, config).unwrap();
        writer
            .push(10, &[1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
            .unwrap();
        writer
            .push(20, &[0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
            .unwrap();
        writer
            .push(30, &[0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0])
            .unwrap();
        writer.finish().unwrap();
        let file = hawdb_storage::file_io::File::open(&path).unwrap();
        let projection = FileProjection::open_file_with_reference(file, &path).unwrap();
        let reference = projection.object_reference().unwrap();
        let bytes = std::fs::read(&path).unwrap();
        (bytes, reference, projection)
    }

    #[test]
    fn memory_vector_block_reader_enforces_bounds_digests_and_artifact_checks() {
        let dir = unique_test_dir("mem");
        std::fs::create_dir_all(&dir).unwrap();
        let (artifact_bytes, artifact_ref, projection) = build_sample_artifact(&dir);
        let meta_a = b"partition-meta-0".to_vec();
        let meta_b = b"partition-meta-1".to_vec();
        let ref_a = make_ref(ObjectKind::CheckpointBlockManifest, &meta_a);
        let ref_b = make_ref(ObjectKind::CheckpointBlockManifest, &meta_b);

        let store = MemoryBlockReader::default();
        {
            let mut map = store.blocks.lock().unwrap();
            map.insert(artifact_ref, artifact_bytes.clone());
            map.insert(ref_a, meta_a.clone());
            map.insert(ref_b, meta_b.clone());
        }

        let reader =
            VectorBlockReader::new(&store, VectorBlockReadLimits::new(16 * 1024, 32 * 1024));
        let verified = reader.read_artifact_verified(artifact_ref).unwrap();
        assert_eq!(verified.reference(), artifact_ref);
        assert_eq!(verified.manifest(), projection.manifest());
        assert_eq!(verified.manifest().segments.len(), 2);
        assert!(verified.segment_bytes(0).is_ok());
        assert!(verified.segment_bytes(1).is_ok());
        assert!(matches!(
            verified.segment_bytes(2).unwrap_err(),
            VectorBlockReadError::InvalidArtifact(_)
        ));

        // Batched partition metadata read issues one backend call.
        let before_batch = store.batch_calls.load(Ordering::Relaxed);
        let metas = reader.read_partition_metadata(&[ref_a, ref_b]).unwrap();
        assert_eq!(store.batch_calls.load(Ordering::Relaxed), before_batch + 1);
        assert_eq!(metas, vec![meta_a.clone(), meta_b.clone()]);

        // Pre-flight per-block and cumulative limits reject without hitting backend.
        let tight_block = VectorBlockReader::new(&store, VectorBlockReadLimits::new(8, 1024));
        let calls_before = store.calls.load(Ordering::Relaxed);
        assert!(matches!(
            tight_block.read_block(ref_a).unwrap_err(),
            VectorBlockReadError::LimitExceeded { scope: "block", .. }
        ));
        assert_eq!(store.calls.load(Ordering::Relaxed), calls_before);

        let tight_total = VectorBlockReader::new(&store, VectorBlockReadLimits::new(64, 20));
        let batch_before = store.batch_calls.load(Ordering::Relaxed);
        assert!(matches!(
            tight_total
                .read_partition_metadata(&[ref_a, ref_b])
                .unwrap_err(),
            VectorBlockReadError::LimitExceeded { scope: "total", .. }
        ));
        assert_eq!(store.batch_calls.load(Ordering::Relaxed), batch_before);

        // Truncated batch response fails closed.
        *store.truncate_batch.lock().unwrap() = true;
        assert!(matches!(
            reader.read_blocks(&[ref_a, ref_b]).unwrap_err(),
            VectorBlockReadError::BatchLengthMismatch {
                expected: 2,
                actual: 1
            }
        ));
        *store.truncate_batch.lock().unwrap() = false;

        // Dishonest backend returning tampered bytes fails closed via independent digest check.
        store
            .blocks
            .lock()
            .unwrap()
            .insert(ref_a, b"PARTITION-meta-0".to_vec());
        assert!(matches!(
            reader.read_block(ref_a).unwrap_err(),
            VectorBlockReadError::DigestMismatch { .. }
        ));

        // Unavailable and NotFound map cleanly.
        *store.fail.lock().unwrap() = Some(StoragePortError::Unavailable("offline".into()));
        assert!(matches!(
            reader.read_block(artifact_ref).unwrap_err(),
            VectorBlockReadError::Unavailable(_)
        ));
        *store.fail.lock().unwrap() = None;
        let missing_ref = make_ref(ObjectKind::CheckpointArtifact, b"missing");
        assert!(matches!(
            reader.read_block(missing_ref).unwrap_err(),
            VectorBlockReadError::NotFound(_)
        ));

        // Artifact-level structural & CRC32 failures (even with matching ObjectReference).
        let short_bytes = b"too-short".to_vec();
        let short_ref = make_ref(ObjectKind::CheckpointArtifact, &short_bytes);
        store.blocks.lock().unwrap().insert(short_ref, short_bytes);
        assert!(matches!(
            reader.read_artifact(short_ref).unwrap_err(),
            VectorBlockReadError::InvalidArtifact(_)
        ));

        let mut bad_magic = artifact_bytes.clone();
        let tail = bad_magic.len() - 1;
        bad_magic[tail] = b'X';
        let bad_magic_ref = make_ref(ObjectKind::CheckpointArtifact, &bad_magic);
        store
            .blocks
            .lock()
            .unwrap()
            .insert(bad_magic_ref, bad_magic);
        assert!(matches!(
            reader.read_artifact(bad_magic_ref).unwrap_err(),
            VectorBlockReadError::InvalidArtifact(_)
        ));

        let mut newer_magic = artifact_bytes.clone();
        let magic_start = newer_magic.len() - 8;
        newer_magic[magic_start..].copy_from_slice(b"SKRQBF02");
        let newer_ref = make_ref(ObjectKind::CheckpointArtifact, &newer_magic);
        store.blocks.lock().unwrap().insert(newer_ref, newer_magic);
        assert!(matches!(
            reader.read_artifact(newer_ref).unwrap_err(),
            VectorBlockReadError::UnsupportedFormat(_)
        ));

        let mut bad_seg = artifact_bytes.clone();
        bad_seg[0] ^= 0xff;
        let bad_seg_ref = make_ref(ObjectKind::CheckpointArtifact, &bad_seg);
        store.blocks.lock().unwrap().insert(bad_seg_ref, bad_seg);
        // Lazy header decode succeeds, segment/eager verify fails closed.
        let lazy = reader.read_artifact(bad_seg_ref).unwrap();
        assert!(matches!(
            lazy.segment_bytes(0).unwrap_err(),
            VectorBlockReadError::InvalidArtifact(_)
        ));
        assert!(matches!(
            reader.read_artifact_verified(bad_seg_ref).unwrap_err(),
            VectorBlockReadError::InvalidArtifact(_)
        ));

        // SKRQBF01 footer with newer manifest.format_version preserves UnsupportedFormat.
        let mut newer_manifest = projection.manifest().clone();
        newer_manifest.format_version = crate::model::PROJECTION_FORMAT_VERSION + 1;
        let payload_len = projection.manifest().payload_bytes as usize;
        let encoded_newer_manifest = serde_json::to_vec(&newer_manifest).unwrap();
        let mut newer_manifest_artifact = artifact_bytes[..payload_len].to_vec();
        newer_manifest_artifact.extend_from_slice(&encoded_newer_manifest);
        newer_manifest_artifact
            .extend_from_slice(&(encoded_newer_manifest.len() as u64).to_le_bytes());
        newer_manifest_artifact
            .extend_from_slice(&crc32fast::hash(&encoded_newer_manifest).to_le_bytes());
        newer_manifest_artifact.extend_from_slice(footer_magic());
        let newer_manifest_ref = make_ref(ObjectKind::CheckpointArtifact, &newer_manifest_artifact);
        store
            .blocks
            .lock()
            .unwrap()
            .insert(newer_manifest_ref, newer_manifest_artifact);
        let newer_err = reader.read_artifact(newer_manifest_ref).unwrap_err();
        assert!(matches!(
            newer_err,
            VectorBlockReadError::UnsupportedFormat(_)
        ));
        assert!(matches!(
            ProjectionError::from(newer_err),
            ProjectionError::UnsupportedFormat(_)
        ));

        // Valid CRC32s but corrupted row-level invariant (non-monotonic IDs) must be
        // rejected by read_artifact_verified() for parity with FileProjection::verify.
        let mut bad_ids_payload = artifact_bytes[..payload_len].to_vec();
        // Segment 0 starts with row 0 id=10u64, row 1 id=20u64; overwrite row 1 id -> 5u64.
        bad_ids_payload[8..16].copy_from_slice(&5u64.to_le_bytes());
        let mut bad_ids_manifest = projection.manifest().clone();
        let seg0_len = bad_ids_manifest.segments[0].payload_bytes as usize;
        bad_ids_manifest.segments[0].payload_checksum =
            crc32fast::hash(&bad_ids_payload[..seg0_len]);
        bad_ids_manifest.payload_checksum = crc32fast::hash(&bad_ids_payload);
        let encoded_bad_ids_manifest = serde_json::to_vec(&bad_ids_manifest).unwrap();
        let mut bad_ids_artifact = bad_ids_payload;
        bad_ids_artifact.extend_from_slice(&encoded_bad_ids_manifest);
        bad_ids_artifact.extend_from_slice(&(encoded_bad_ids_manifest.len() as u64).to_le_bytes());
        bad_ids_artifact
            .extend_from_slice(&crc32fast::hash(&encoded_bad_ids_manifest).to_le_bytes());
        bad_ids_artifact.extend_from_slice(footer_magic());
        let bad_ids_ref = make_ref(ObjectKind::CheckpointArtifact, &bad_ids_artifact);
        store
            .blocks
            .lock()
            .unwrap()
            .insert(bad_ids_ref, bad_ids_artifact);
        assert!(matches!(
            reader.read_artifact_verified(bad_ids_ref).unwrap_err(),
            VectorBlockReadError::InvalidArtifact(_)
        ));

        // Batch read_blocks resolves missing block to NotFound(missing_ref) and ErrorKind::NotFound.
        let batch_err = reader.read_blocks(&[ref_b, missing_ref]).unwrap_err();
        assert_eq!(batch_err, VectorBlockReadError::NotFound(missing_ref));
        assert!(matches!(
            ProjectionError::from(batch_err),
            ProjectionError::Io(ref io_err) if io_err.kind() == io::ErrorKind::NotFound
        ));

        // Post-flight checks preserve block-before-total ordering (matching pre-flight
        // and read_blocks) while still catching max_total_bytes < max_block_bytes.
        store.blocks.lock().unwrap().insert(ref_b, vec![b'z'; 32]);
        let block_first_reader = VectorBlockReader::new(&store, VectorBlockReadLimits::new(20, 64));
        assert!(matches!(
            block_first_reader.read_block(ref_b).unwrap_err(),
            VectorBlockReadError::LimitExceeded { scope: "block", .. }
        ));
        let total_tight_reader = VectorBlockReader::new(&store, VectorBlockReadLimits::new(64, 20));
        assert!(matches!(
            total_tight_reader.read_block(ref_b).unwrap_err(),
            VectorBlockReadError::LimitExceeded { scope: "total", .. }
        ));
        store.blocks.lock().unwrap().insert(ref_b, meta_b);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn local_vector_block_reader_parity_with_projection_writer() {
        use hawdb_storage::ports::{
            block_object_key, LocalBlockReader, LocalObjectStorePort, ObjectStorePort, PutCondition,
        };
        use std::sync::Arc;

        let dir = unique_test_dir("local");
        let store_dir = dir.join("store");
        std::fs::create_dir_all(&store_dir).unwrap();
        let (artifact_bytes, artifact_ref, projection) = build_sample_artifact(&dir);

        let store = Arc::new(LocalObjectStorePort::open(&store_dir).unwrap());
        let key = block_object_key(artifact_ref);
        store
            .put(&key, &artifact_bytes, PutCondition::IfAbsent)
            .unwrap();

        let local_reader = LocalBlockReader::new(Arc::clone(&store));
        let reader = VectorBlockReader::new(
            &local_reader,
            VectorBlockReadLimits::new(16 * 1024, 32 * 1024),
        );
        let verified = reader.read_artifact_verified(artifact_ref).unwrap();
        assert_eq!(verified.manifest(), projection.manifest());
        for idx in 0..projection.manifest().segments.len() {
            assert!(verified.segment_bytes(idx).is_ok());
        }

        // Corrupt one byte on disk -> DigestMismatch fail-closed.
        let object_path = store_dir.join(&key);
        let mut corrupted = std::fs::read(&object_path).unwrap();
        corrupted[0] ^= 0xff;
        std::fs::write(&object_path, corrupted).unwrap();
        assert!(matches!(
            reader.read_artifact(artifact_ref).unwrap_err(),
            VectorBlockReadError::DigestMismatch { .. }
        ));

        // Remove block on disk -> NotFound fail-closed.
        std::fs::remove_file(&object_path).unwrap();
        assert!(matches!(
            reader.read_artifact(artifact_ref).unwrap_err(),
            VectorBlockReadError::NotFound(_)
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
