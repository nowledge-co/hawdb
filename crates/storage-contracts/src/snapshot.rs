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

//! Logical tenant/sharding identifiers and immutable snapshot/commit identities.
//!
//! Embedded HawDB uses default local identifiers (`TenantId(0)`, `DatabaseId(0)`)
//! with `committed_lsn == s3_durable_lsn == graph_commit_epoch`. HawDB Cloud
//! reuses the exact same identity types across `S3_STRICT`, `SSD_QUORUM_ASYNC_S3`,
//! and multi-tenant `TableGroup`/`Tablet`/`LogStream` placement.

use hawdb_integrity::Sha256Digest;
use serde::{Deserialize, Serialize};

/// Stable logical tenant identifier enforced by storage/cache security domains.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct TenantId(pub u64);

/// Stable logical database identifier independent of physical placement.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct DatabaseId(pub u64);

/// Logical co-sharding group (OceanBase-style TableGroup) binding correlated
/// tables and multi-model partitions to the same log-stream placement.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct TableGroupId(pub u64);

/// Logical data partition / storage shard identity (1:1 with a table partition).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct TabletId(pub u64);

/// Replication and WAL-ordering group identity (Vertical Paxos Log Stream).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct LogStreamId(pub u64);

/// Storage-neutral immutable snapshot identity shared by embedded and Cloud views.
///
/// Invariant: `s3_durable_lsn <= committed_lsn`.
/// - Embedded and Cloud Phase 1 (`S3_STRICT`): `committed_lsn == s3_durable_lsn`.
/// - Cloud Phase 2 (`SSD_QUORUM_ASYNC_S3`): `committed_lsn` may lead
///   `s3_durable_lsn` while the hot WAL tail awaits asynchronous object-store flush.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SnapshotIdentity {
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub graph_commit_epoch: u64,
    pub schema_version: u64,
    pub committed_lsn: u64,
    pub s3_durable_lsn: u64,
    pub manifest_version: u64,
    #[serde(with = "crate::object::opt_sha256_hex")]
    pub manifest_digest: Option<Sha256Digest>,
}

impl SnapshotIdentity {
    /// Construct a snapshot identity for a single-node embedded or `S3_STRICT`
    /// view where `committed_lsn == s3_durable_lsn`.
    pub const fn s3_strict(
        tenant_id: TenantId,
        database_id: DatabaseId,
        graph_commit_epoch: u64,
        schema_version: u64,
        lsn: u64,
        manifest_version: u64,
        manifest_digest: Option<Sha256Digest>,
    ) -> Self {
        Self {
            tenant_id,
            database_id,
            graph_commit_epoch,
            schema_version,
            committed_lsn: lsn,
            s3_durable_lsn: lsn,
            manifest_version,
            manifest_digest,
        }
    }

    /// Set both `committed_lsn` and `s3_durable_lsn` for a tiered
    /// `SSD_QUORUM_ASYNC_S3` snapshot, returning `None` if
    /// `committed_lsn < s3_durable_lsn`.
    pub const fn with_lsn_bounds(
        mut self,
        committed_lsn: u64,
        s3_durable_lsn: u64,
    ) -> Option<Self> {
        if committed_lsn < s3_durable_lsn {
            return None;
        }
        self.committed_lsn = committed_lsn;
        self.s3_durable_lsn = s3_durable_lsn;
        Some(self)
    }

    /// Returns `true` iff `s3_durable_lsn <= committed_lsn`.
    pub const fn has_valid_lsn_bounds(&self) -> bool {
        self.s3_durable_lsn <= self.committed_lsn
    }

    /// Advance `committed_lsn` ahead of `s3_durable_lsn` for tiered
    /// `SSD_QUORUM_ASYNC_S3` snapshots. Returns `None` if
    /// `committed_lsn < self.s3_durable_lsn`.
    pub const fn with_committed_lsn(mut self, committed_lsn: u64) -> Option<Self> {
        if committed_lsn < self.s3_durable_lsn {
            return None;
        }
        self.committed_lsn = committed_lsn;
        Some(self)
    }

    pub const fn is_fully_durable_in_object_store(&self) -> bool {
        self.s3_durable_lsn == self.committed_lsn
    }

    pub const fn has_unflushed_tail(&self) -> bool {
        self.committed_lsn > self.s3_durable_lsn
    }

    pub const fn unflushed_tail_len(&self) -> u64 {
        self.committed_lsn.saturating_sub(self.s3_durable_lsn)
    }
}

/// Caller-requested durability barrier for a single transaction publication.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DurabilityHint {
    /// Follow the log group's configured durability policy (`S3_STRICT` or `SSD_QUORUM`).
    #[default]
    Default,
    /// Require the transaction to reach `s3_durable_lsn` before acknowledgement,
    /// even when the log group runs in `SSD_QUORUM_ASYNC_S3` mode.
    SyncToDurableObjectStore,
}

/// Read-after-write and idempotency token returned after a durable commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CommitToken {
    pub snapshot: SnapshotIdentity,
    pub writer_generation: u64,
    pub txn_id: u128,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_identity_enforces_s3_durable_lsn_bound() {
        let strict = SnapshotIdentity::s3_strict(TenantId(1), DatabaseId(2), 10, 3, 10, 4, None);
        assert!(strict.is_fully_durable_in_object_store());
        assert!(!strict.has_unflushed_tail());
        assert_eq!(strict.unflushed_tail_len(), 0);

        let tiered = SnapshotIdentity::s3_strict(TenantId(1), DatabaseId(2), 15, 3, 10, 4, None)
            .with_committed_lsn(15)
            .expect("valid tiered lsn");
        assert!(!tiered.is_fully_durable_in_object_store());
        assert!(tiered.has_unflushed_tail());
        assert_eq!(tiered.unflushed_tail_len(), 5);

        assert!(
            SnapshotIdentity::s3_strict(TenantId(1), DatabaseId(2), 15, 3, 11, 4, None)
                .with_committed_lsn(10)
                .is_none()
        );
        assert!(strict.with_lsn_bounds(10, 11).is_none());

        let digest = crate::object::identity_digest(
            crate::object::ObjectKind::DurableManifest,
            1,
            b"manifest-payload",
        );
        let with_digest =
            SnapshotIdentity::s3_strict(TenantId(1), DatabaseId(2), 15, 3, 10, 4, Some(digest))
                .with_lsn_bounds(15, 10)
                .expect("valid tiered snapshot");
        assert!(with_digest.has_valid_lsn_bounds());
        let json = serde_json::to_string(&with_digest).expect("serialize snapshot with digest");
        let parsed: SnapshotIdentity =
            serde_json::from_str(&json).expect("deserialize snapshot with digest");
        assert_eq!(parsed, with_digest);

        let strict_json =
            serde_json::to_string(&strict).expect("serialize snapshot without digest");
        let parsed_strict: SnapshotIdentity =
            serde_json::from_str(&strict_json).expect("deserialize snapshot without digest");
        assert_eq!(parsed_strict, strict);
    }
}
