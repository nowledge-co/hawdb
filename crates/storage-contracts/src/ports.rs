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

//! Zero-I/O, storage-neutral Cloud storage port contracts (Stage 2a of #2262).
//!
//! These object-safe traits decouple HawDB's cloud and hybrid architectures
//! from any specific filesystem, object-store SDK, or coordination backend.
//! Implementations are responsible for preserving digest verification,
//! conditional-write atomicity, monotonic fencing epochs, and the strict
//! separation between `committed_lsn` and `s3_durable_lsn` on
//! [`SnapshotIdentity`].

use std::fmt;

use hawdb_integrity::Sha256Digest;
use serde::{Deserialize, Serialize};

use crate::object::{identity_digest, ObjectReference};
use crate::snapshot::SnapshotIdentity;

#[cfg(test)]
mod tests;

/// Result type returned by all storage port operations.
pub type StoragePortResult<T> = Result<T, StoragePortError>;

/// Opaque conditional-write version token (ETag / object generation).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectVersion(pub String);

impl ObjectVersion {
    pub fn new(version: impl Into<String>) -> Self {
        Self(version.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Metadata describing an object stored behind [`ObjectStorePort`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectMetadata {
    pub key: String,
    pub version: ObjectVersion,
    pub byte_length: u64,
    #[serde(with = "opt_sha256_serde")]
    pub sha256: Option<Sha256Digest>,
}

mod opt_sha256_serde {
    use hawdb_integrity::{Sha256Digest, SHA256_BYTES};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(value: &Option<Sha256Digest>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(digest) => serializer.serialize_some(digest.as_bytes()),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Sha256Digest>, D::Error>
    where
        D: Deserializer<'de>,
    {
        Option::<[u8; SHA256_BYTES]>::deserialize(deserializer)
            .map(|opt| opt.map(Sha256Digest::from_bytes))
    }
}

/// Object payload paired with its authoritative metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectValue {
    pub metadata: ObjectMetadata,
    pub bytes: Vec<u8>,
}

/// Precondition controlling conditional object writes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PutCondition {
    /// Overwrite or create unconditionally.
    Unconditional,
    /// Create only if no object currently exists at the key.
    IfAbsent,
    /// Replace only if the current object version equals the expected token.
    IfVersionMatches(ObjectVersion),
}

/// Monotonic fencing token issued by [`ControlCoordinationPort`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FencingToken {
    pub lease_name: String,
    pub holder: String,
    pub epoch: u64,
}

impl FencingToken {
    pub fn new(lease_name: impl Into<String>, holder: impl Into<String>, epoch: u64) -> Self {
        Self {
            lease_name: lease_name.into(),
            holder: holder.into(),
            epoch,
        }
    }
}

/// Active lease record paired with its expiry timestamp in milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseState {
    pub token: FencingToken,
    pub expires_at_ms: u64,
}

/// One bounded tail-delta entry layered over a [`SnapshotIdentity`] base.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TailDeltaEntry {
    pub lsn: u64,
    pub key: String,
    pub payload: Vec<u8>,
}

/// Durable progress watermark tracked for one consumer or checkpoint stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerProgress {
    pub consumer_id: String,
    pub committed_lsn: u64,
    pub s3_durable_lsn: Option<u64>,
    pub checkpoint_lsn: Option<u64>,
    pub version: ObjectVersion,
}

/// Conditional update request for [`ProgressStore::compare_and_swap_progress`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgressUpdate {
    pub consumer_id: String,
    pub expected_version: Option<ObjectVersion>,
    pub committed_lsn: u64,
    pub s3_durable_lsn: Option<u64>,
    pub checkpoint_lsn: Option<u64>,
}

/// Storage-neutral error categories returned by port implementations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoragePortError {
    NotFound {
        key: String,
    },
    AlreadyExists {
        key: String,
    },
    PreconditionFailed {
        key: String,
        expected: Option<ObjectVersion>,
        actual: Option<ObjectVersion>,
    },
    DigestMismatch {
        reference: ObjectReference,
        actual_bytes: u64,
        actual_sha256: Sha256Digest,
    },
    FencingTokenStale {
        lease_name: String,
        required_epoch: u64,
        presented_epoch: u64,
    },
    LeaseHeld {
        lease_name: String,
        holder: String,
        expires_at_ms: u64,
    },
    LeaseExpired {
        lease_name: String,
        holder: String,
    },
    SnapshotMismatch {
        expected: Box<SnapshotIdentity>,
        actual: Box<SnapshotIdentity>,
    },
    SnapshotRegression {
        current: Box<SnapshotIdentity>,
        requested: Box<SnapshotIdentity>,
    },
    WatermarkRegression {
        consumer_id: String,
        field: &'static str,
        current: u64,
        requested: u64,
    },
    InvalidRequest(String),
    Unavailable(String),
}

impl fmt::Display for StoragePortError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound { key } => write!(f, "object not found: {key}"),
            Self::AlreadyExists { key } => write!(f, "object already exists: {key}"),
            Self::PreconditionFailed {
                key,
                expected,
                actual,
            } => write!(
                f,
                "conditional write failed for {key}: expected {expected:?}, found {actual:?}"
            ),
            Self::DigestMismatch {
                reference,
                actual_bytes,
                actual_sha256,
            } => write!(
                f,
                "block digest mismatch for {:?}/{}: expected {} bytes ({}), got {} bytes ({})",
                reference.kind,
                reference.path_component(),
                reference.byte_length,
                reference.sha256,
                actual_bytes,
                actual_sha256,
            ),
            Self::FencingTokenStale {
                lease_name,
                required_epoch,
                presented_epoch,
            } => write!(
                f,
                "stale fencing token for lease {lease_name}: required epoch >= {required_epoch}, presented {presented_epoch}"
            ),
            Self::LeaseHeld {
                lease_name,
                holder,
                expires_at_ms,
            } => write!(
                f,
                "lease {lease_name} is held by {holder} until {expires_at_ms} ms"
            ),
            Self::LeaseExpired { lease_name, holder } => {
                write!(f, "lease {lease_name} held by {holder} has expired")
            }
            Self::SnapshotMismatch { expected, actual } => write!(
                f,
                "snapshot CAS mismatch: expected committed_lsn={}, actual committed_lsn={}",
                expected.committed_lsn, actual.committed_lsn
            ),
            Self::SnapshotRegression { current, requested } => write!(
                f,
                "snapshot publication cannot regress: current committed_lsn={}/s3_durable_lsn={:?}, requested committed_lsn={}/s3_durable_lsn={:?}",
                current.committed_lsn,
                current.s3_durable_lsn,
                requested.committed_lsn,
                requested.s3_durable_lsn
            ),
            Self::WatermarkRegression {
                consumer_id,
                field,
                current,
                requested,
            } => write!(
                f,
                "progress watermark regression for {consumer_id}.{field}: current {current}, requested {requested}"
            ),
            Self::InvalidRequest(message) => write!(f, "invalid storage port request: {message}"),
            Self::Unavailable(message) => write!(f, "storage port unavailable: {message}"),
        }
    }
}

impl std::error::Error for StoragePortError {}

/// Fail-closed verification that `bytes` match `reference`'s byte length and
/// domain-separated [`Sha256Digest`].
pub fn verify_object_reference(reference: ObjectReference, bytes: &[u8]) -> StoragePortResult<()> {
    let actual_bytes = bytes.len() as u64;
    let actual_sha256 = identity_digest(reference.kind, reference.format_version, bytes);
    if actual_bytes != reference.byte_length || actual_sha256 != reference.sha256 {
        return Err(StoragePortError::DigestMismatch {
            reference,
            actual_bytes,
            actual_sha256,
        });
    }
    Ok(())
}

/// Batched, digest-verified reader for immutable content-addressed blocks.
///
/// Implementations must fail closed with [`StoragePortError::DigestMismatch`]
/// if returned bytes do not match the requested [`ObjectReference`].
pub trait BlockReader: Send + Sync {
    /// Reads and verifies one immutable block.
    fn read_block(&self, reference: ObjectReference) -> StoragePortResult<Vec<u8>>;

    /// Reads and verifies a batch of immutable blocks, preserving request order.
    fn read_blocks(&self, references: &[ObjectReference]) -> StoragePortResult<Vec<Vec<u8>>> {
        let mut blocks = Vec::with_capacity(references.len());
        for &reference in references {
            blocks.push(self.read_block(reference)?);
        }
        Ok(blocks)
    }
}

/// Conditional object-store port supporting ETag/generation preconditions.
pub trait ObjectStorePort: Send + Sync {
    /// Returns metadata for `key`, or `None` if absent.
    fn head(&self, key: &str) -> StoragePortResult<Option<ObjectMetadata>>;

    /// Reads the object and metadata at `key`, or `None` if absent.
    fn get(&self, key: &str) -> StoragePortResult<Option<ObjectValue>>;

    /// Writes `bytes` to `key` under `condition`.
    fn put(
        &self,
        key: &str,
        bytes: &[u8],
        condition: PutCondition,
    ) -> StoragePortResult<ObjectMetadata>;

    /// Deletes `key`, optionally requiring `expected_version`.
    fn delete(&self, key: &str, expected_version: Option<&ObjectVersion>) -> StoragePortResult<()>;

    /// Convenience wrapper for `put(key, bytes, PutCondition::IfAbsent)`.
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> StoragePortResult<ObjectMetadata> {
        self.put(key, bytes, PutCondition::IfAbsent)
    }

    /// Convenience wrapper for `put(key, bytes, PutCondition::IfVersionMatches(..))`.
    fn compare_and_swap(
        &self,
        key: &str,
        expected_version: ObjectVersion,
        bytes: &[u8],
    ) -> StoragePortResult<ObjectMetadata> {
        self.put(key, bytes, PutCondition::IfVersionMatches(expected_version))
    }
}

/// Bounded tail-delta overlay layered above a [`SnapshotIdentity`] base.
pub trait TailOverlay: Send + Sync {
    /// Returns entries visible above `snapshot.checkpoint_lsn` up to and
    /// including `snapshot.committed_lsn`, bounded by `max_entries`.
    fn visible_deltas(
        &self,
        snapshot: SnapshotIdentity,
        max_entries: usize,
    ) -> StoragePortResult<Vec<TailDeltaEntry>>;

    /// Appends a tail delta entry with strictly monotonic LSN.
    fn append_delta(&self, entry: TailDeltaEntry) -> StoragePortResult<()>;
}

/// Fenced atomic commit publication port advancing [`SnapshotIdentity`].
///
/// Strictly separates `committed_lsn` from `s3_durable_lsn`: a publisher may
/// advance `committed_lsn` before remote durability catches up, and must never
/// claim `s3_durable_lsn > committed_lsn`.
pub trait CommitPublicationPort: Send + Sync {
    /// Returns the currently published snapshot coordinates.
    fn current_snapshot(&self) -> StoragePortResult<SnapshotIdentity>;

    /// Atomically publishes `next` if `token` is current and the published
    /// snapshot still equals `expected`.
    fn publish_snapshot(
        &self,
        token: &FencingToken,
        expected: SnapshotIdentity,
        next: SnapshotIdentity,
    ) -> StoragePortResult<SnapshotIdentity>;
}

/// CAS-protected durable store for consumer progress and checkpoint watermarks.
pub trait ProgressStore: Send + Sync {
    /// Loads the current progress record for `consumer_id`, or `None`.
    fn load_progress(&self, consumer_id: &str) -> StoragePortResult<Option<ConsumerProgress>>;

    /// Conditionally creates or advances a consumer's monotonic watermarks.
    fn compare_and_swap_progress(
        &self,
        update: ProgressUpdate,
    ) -> StoragePortResult<ConsumerProgress>;
}

/// Single-writer lease and monotonic fencing-epoch coordination port.
pub trait ControlCoordinationPort: Send + Sync {
    /// Acquires `lease_name` for `holder`, assigning a strictly greater fencing
    /// epoch when no other unexpired holder owns the lease.
    fn acquire_lease(
        &self,
        lease_name: &str,
        holder: &str,
        now_ms: u64,
        ttl_ms: u64,
    ) -> StoragePortResult<LeaseState>;

    /// Extends an unexpired lease owned by `token`.
    fn renew_lease(
        &self,
        token: &FencingToken,
        now_ms: u64,
        ttl_ms: u64,
    ) -> StoragePortResult<LeaseState>;

    /// Releases a lease if `token` still matches the active holder and epoch.
    fn release_lease(&self, token: &FencingToken) -> StoragePortResult<()>;

    /// Validates that `token` matches the active holder, latest epoch, and is
    /// unexpired at `now_ms`.
    fn validate_token(&self, token: &FencingToken, now_ms: u64) -> StoragePortResult<()>;
}
