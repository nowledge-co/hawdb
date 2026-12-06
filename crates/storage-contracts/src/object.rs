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

//! Storage-neutral immutable object identity, batched verified block reading,
//! and conditional object-store primitives (S3 Disk Paxos / CAS boundary).

use crate::snapshot::TenantId;
use hawdb_integrity::{IntegrityHasher, Sha256Digest};
use serde::{Deserialize, Serialize};
use std::fmt::{self, Display, Formatter};

const IDENTITY_DOMAIN: &[u8] = b"HAWDB-IMMUTABLE-OBJECT-V1\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum ObjectKind {
    Checkpoint = 1,
    SealedWal = 2,
    SealedRoot = 3,
    CheckpointArtifact = 4,
    DurableManifest = 5,
    CheckpointBlock = 6,
    CheckpointBlockTable = 7,
    CheckpointBlockManifest = 8,
    CheckpointBlockDescriptor = 9,
}

impl ObjectKind {
    pub const fn current_format_version(self) -> u16 {
        match self {
            Self::SealedRoot | Self::CheckpointBlockTable | Self::CheckpointBlockManifest => 2,
            Self::Checkpoint
            | Self::SealedWal
            | Self::CheckpointArtifact
            | Self::DurableManifest
            | Self::CheckpointBlock
            | Self::CheckpointBlockDescriptor => 1,
        }
    }

    pub const fn directory(self) -> &'static str {
        match self {
            Self::Checkpoint => "checkpoint",
            Self::SealedWal => "sealed-wal",
            Self::SealedRoot => "sealed-root",
            Self::CheckpointArtifact => "checkpoint-artifact",
            Self::DurableManifest => "durable-manifest",
            Self::CheckpointBlock => "checkpoint-block",
            Self::CheckpointBlockTable => "checkpoint-block-table",
            Self::CheckpointBlockManifest => "checkpoint-block-manifest",
            Self::CheckpointBlockDescriptor => "checkpoint-block-descriptor",
        }
    }
}

/// Content-addressed immutable object reference shared between embedded and Cloud.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectReference {
    pub kind: ObjectKind,
    pub format_version: u16,
    pub byte_length: u64,
    #[serde(with = "sha256_hex")]
    pub sha256: Sha256Digest,
}

pub(crate) mod sha256_hex {
    use hawdb_integrity::Sha256Digest;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        digest: &Sha256Digest,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&digest.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Sha256Digest, D::Error> {
        let hex = String::deserialize(deserializer)?;
        hex.parse().map_err(serde::de::Error::custom)
    }
}

pub(crate) mod opt_sha256_hex {
    use hawdb_integrity::Sha256Digest;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        digest: &Option<Sha256Digest>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match digest {
            Some(digest) => serializer.serialize_some(&digest.to_string()),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Sha256Digest>, D::Error> {
        let hex = Option::<String>::deserialize(deserializer)?;
        hex.map(|value| value.parse().map_err(serde::de::Error::custom))
            .transpose()
    }
}

impl ObjectReference {
    #[inline]
    pub fn for_bytes(kind: ObjectKind, format_version: u16, bytes: &[u8]) -> Self {
        Self {
            kind,
            format_version,
            byte_length: bytes.len() as u64,
            sha256: identity_digest(kind, format_version, bytes),
        }
    }

    pub fn path_component(self) -> String {
        self.sha256.to_string()
    }
}

#[inline]
pub fn identity_hasher(kind: ObjectKind, format_version: u16, byte_length: u64) -> IntegrityHasher {
    let mut hasher = IntegrityHasher::new();
    hasher.update(IDENTITY_DOMAIN);
    hasher.update(&[kind as u8]);
    hasher.update(&format_version.to_le_bytes());
    hasher.update(&byte_length.to_le_bytes());
    hasher
}

#[inline]
pub fn identity_digest(kind: ObjectKind, format_version: u16, bytes: &[u8]) -> Sha256Digest {
    let mut hasher = identity_hasher(kind, format_version, bytes.len() as u64);
    hasher.update(bytes);
    hasher.finish().sha256
}

/// A single range-read request bound to a security domain, object identity,
/// codec version, and expected per-block content digest.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BlockRequest {
    pub tenant_id: TenantId,
    pub object: ObjectReference,
    pub byte_offset: u64,
    pub byte_length: u32,
    pub codec_version: u16,
    pub expected_block_digest: Sha256Digest,
}

impl BlockRequest {
    /// Exclusive end byte offset within the target object, or `None` on overflow.
    pub const fn end_offset(&self) -> Option<u64> {
        self.byte_offset.checked_add(self.byte_length as u64)
    }

    /// Returns `true` iff `[byte_offset, byte_offset + byte_length)` fits within
    /// `self.object.byte_length` without arithmetic overflow.
    pub const fn is_within_object_bounds(&self) -> bool {
        match self.end_offset() {
            Some(end) => end <= self.object.byte_length,
            None => false,
        }
    }
}

/// Integrity-verified block payload returned by a [`BlockReader`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedBlock {
    pub bytes: Vec<u8>,
    pub cache_hit: bool,
}

impl VerifiedBlock {
    /// Verify raw bytes against `request`'s exact length and SHA-256 digest
    /// before admitting them to callers or caches.
    pub fn verify_for_request(
        request: &BlockRequest,
        bytes: Vec<u8>,
        cache_hit: bool,
    ) -> Result<Self, BlockReaderError> {
        if bytes.len() != request.byte_length as usize {
            return Err(BlockReaderError::LengthMismatch {
                expected: request.byte_length as usize,
                actual: bytes.len(),
            });
        }
        let mut hasher = IntegrityHasher::new();
        hasher.update(&bytes);
        let actual = hasher.finish().sha256;
        if actual != request.expected_block_digest {
            return Err(BlockReaderError::DigestMismatch {
                expected: request.expected_block_digest,
                actual,
            });
        }
        Ok(Self { bytes, cache_hit })
    }
}

/// Explicit I/O and admission budget passed to batched block reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockIoBudget {
    pub max_bytes: u64,
    pub max_requests: usize,
    pub max_concurrency: usize,
}

impl BlockIoBudget {
    /// Validate that `requests` fits within both `max_requests` and `max_bytes`,
    /// returning the total requested byte count on success.
    pub fn validate_batch(&self, requests: &[BlockRequest]) -> Result<u64, BlockReaderError> {
        if requests.len() > self.max_requests {
            return Err(BlockReaderError::RequestCountExceeded {
                requested: requests.len(),
                max: self.max_requests,
            });
        }
        let mut total_bytes = 0u64;
        for request in requests {
            total_bytes = total_bytes.saturating_add(u64::from(request.byte_length));
            if total_bytes > self.max_bytes {
                return Err(BlockReaderError::BudgetExceeded {
                    requested_bytes: total_bytes,
                    max_bytes: self.max_bytes,
                });
            }
        }
        Ok(total_bytes)
    }
}

impl Default for BlockIoBudget {
    fn default() -> Self {
        Self {
            max_bytes: 64 * 1024 * 1024,
            max_requests: 256,
            max_concurrency: 16,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockReaderError {
    NotFound,
    BudgetExceeded {
        requested_bytes: u64,
        max_bytes: u64,
    },
    RequestCountExceeded {
        requested: usize,
        max: usize,
    },
    LengthMismatch {
        expected: usize,
        actual: usize,
    },
    DigestMismatch {
        expected: Sha256Digest,
        actual: Sha256Digest,
    },
    UnauthorizedTenant,
    Backend(String),
}

impl Display for BlockReaderError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => formatter.write_str("requested block object not found"),
            Self::BudgetExceeded {
                requested_bytes,
                max_bytes,
            } => write!(
                formatter,
                "block read budget exceeded: requested {requested_bytes} bytes > limit {max_bytes}"
            ),
            Self::RequestCountExceeded { requested, max } => write!(
                formatter,
                "block read request count exceeded: requested {requested} > limit {max}"
            ),
            Self::LengthMismatch { expected, actual } => write!(
                formatter,
                "block read length mismatch: expected {expected} bytes, got {actual}"
            ),
            Self::DigestMismatch { expected, actual } => write!(
                formatter,
                "block digest mismatch: expected {expected}, got {actual}"
            ),
            Self::UnauthorizedTenant => {
                formatter.write_str("block read rejected: tenant security domain mismatch")
            }
            Self::Backend(message) => write!(formatter, "block reader backend error: {message}"),
        }
    }
}

impl std::error::Error for BlockReaderError {}

/// Batched, integrity-verified block read port.
///
/// Embedded backends map this to local file range reads + local cache; Cloud
/// backends coalesce adjacent ranges, check shared NVMe caches, and issue
/// concurrent S3 range GETs while enforcing [`BlockIoBudget`].
pub trait BlockReader: Send + Sync {
    fn read_batch(
        &self,
        requests: &[BlockRequest],
        budget: &BlockIoBudget,
    ) -> Result<Vec<VerifiedBlock>, BlockReaderError>;

    /// Best-effort asynchronous pre-warming hint; failures are non-fatal.
    fn prefetch_hint(&self, _requests: &[BlockRequest], _budget: &BlockIoBudget) {}
}

/// Conditional write precondition matching S3 `If-None-Match` / `If-Match`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ConditionalPut {
    Unconditional,
    /// Write-once creation (`If-None-Match: "*"`).
    IfNoneMatch,
    /// Linearizable CAS against a previously observed ETag (`If-Match: <etag>`).
    IfMatch(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMetadata {
    pub key: String,
    pub etag: String,
    pub byte_length: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectStoreError {
    NotFound(String),
    PreconditionFailed(String),
    TimeoutAmbiguous(String),
    IntegrityFailure(String),
    Backend(String),
}

impl Display for ObjectStoreError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(key) => write!(formatter, "object not found: {key}"),
            Self::PreconditionFailed(key) => {
                write!(
                    formatter,
                    "conditional write precondition failed (412): {key}"
                )
            }
            Self::TimeoutAmbiguous(key) => {
                write!(
                    formatter,
                    "object operation timed out with ambiguous outcome: {key}"
                )
            }
            Self::IntegrityFailure(detail) => {
                write!(formatter, "object integrity check failed: {detail}")
            }
            Self::Backend(detail) => write!(formatter, "object store backend error: {detail}"),
        }
    }
}

impl std::error::Error for ObjectStoreError {}

/// Conditional object-store port used by S3-backed Disk Paxos Coordinators
/// and immutable data/manifest publishers.
pub trait ObjectStorePort: Send + Sync {
    fn put_object(
        &self,
        key: &str,
        bytes: &[u8],
        precondition: ConditionalPut,
    ) -> Result<ObjectMetadata, ObjectStoreError>;

    fn get_object(&self, key: &str) -> Result<(Vec<u8>, ObjectMetadata), ObjectStoreError>;

    fn head_object(&self, key: &str) -> Result<ObjectMetadata, ObjectStoreError>;

    fn delete_object(&self, key: &str) -> Result<(), ObjectStoreError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verified_block_rejects_corrupt_bytes_and_length_mismatch() {
        let payload = b"hello hawdb cloud block".to_vec();
        let mut hasher = IntegrityHasher::new();
        hasher.update(&payload);
        let digest = hasher.finish().sha256;

        let req = BlockRequest {
            tenant_id: TenantId(7),
            object: ObjectReference::for_bytes(ObjectKind::CheckpointBlock, 1, &payload),
            byte_offset: 0,
            byte_length: payload.len() as u32,
            codec_version: 1,
            expected_block_digest: digest,
        };

        let ok = VerifiedBlock::verify_for_request(&req, payload.clone(), true)
            .expect("matching payload verifies");
        assert!(ok.cache_hit);
        assert_eq!(ok.bytes, payload);

        let mut tampered = payload;
        tampered[0] ^= 0xff;
        assert!(matches!(
            VerifiedBlock::verify_for_request(&req, tampered, false),
            Err(BlockReaderError::DigestMismatch { .. })
        ));

        assert!(matches!(
            VerifiedBlock::verify_for_request(&req, vec![1, 2, 3], false),
            Err(BlockReaderError::LengthMismatch { .. })
        ));
    }

    #[test]
    fn block_request_bounds_budget_and_object_reference_serde_roundtrip() {
        let payload = b"0123456789abcdef";
        let obj = ObjectReference::for_bytes(ObjectKind::CheckpointBlock, 1, payload);
        let json = serde_json::to_string(&obj).expect("serialize ObjectReference");
        let parsed: ObjectReference =
            serde_json::from_str(&json).expect("deserialize ObjectReference");
        assert_eq!(parsed, obj);

        let req = BlockRequest {
            tenant_id: TenantId(1),
            object: obj,
            byte_offset: 8,
            byte_length: 8,
            codec_version: 1,
            expected_block_digest: obj.sha256,
        };
        assert_eq!(req.end_offset(), Some(16));
        assert!(req.is_within_object_bounds());

        let out_of_bounds = BlockRequest {
            byte_offset: 12,
            byte_length: 8,
            ..req.clone()
        };
        assert!(!out_of_bounds.is_within_object_bounds());

        let budget = BlockIoBudget {
            max_bytes: 12,
            max_requests: 1,
            max_concurrency: 1,
        };
        assert_eq!(budget.validate_batch(std::slice::from_ref(&req)), Ok(8));
        assert!(matches!(
            budget.validate_batch(&[req.clone(), req.clone()]),
            Err(BlockReaderError::RequestCountExceeded {
                requested: 2,
                max: 1
            })
        ));

        let byte_limited = BlockIoBudget {
            max_bytes: 7,
            max_requests: 4,
            max_concurrency: 1,
        };
        assert!(matches!(
            byte_limited.validate_batch(&[req]),
            Err(BlockReaderError::BudgetExceeded {
                requested_bytes: 8,
                max_bytes: 7
            })
        ));
    }
}
