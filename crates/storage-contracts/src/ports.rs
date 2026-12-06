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

//! Core port traits decoupling HawDB execution, transactions, and projections
//! from embedded vs. Cloud deployment implementations.

use crate::snapshot::{
    CommitToken, DatabaseId, DurabilityHint, LogStreamId, SnapshotIdentity, TableGroupId, TabletId,
    TenantId,
};
use hawdb_core::Result;
use hawdb_integrity::Sha256Digest;
use serde::{Deserialize, Serialize};

/// Hot WAL tail overlay `(s3_durable_lsn, target_commit_lsn]` composed over an
/// immutable base snapshot.
///
/// Embedded HawDB and Cloud Phase 1 (`S3_STRICT`) supply [`EmptyTailOverlay`].
/// Cloud Phase 2 (`SSD_QUORUM_ASYNC_S3`) populates this overlay from committed
/// entries not yet flushed into the S3 manifest base.
pub trait TailOverlay: Send + Sync {
    fn base_durable_lsn(&self) -> u64;
    fn target_commit_lsn(&self) -> u64;

    fn is_empty(&self) -> bool {
        self.target_commit_lsn() <= self.base_durable_lsn()
    }
}

/// Zero-cost empty tail overlay for embedded and `S3_STRICT` snapshots.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EmptyTailOverlay {
    durable_lsn: u64,
}

impl EmptyTailOverlay {
    pub const fn new(durable_lsn: u64) -> Self {
        Self { durable_lsn }
    }
}

impl TailOverlay for EmptyTailOverlay {
    fn base_durable_lsn(&self) -> u64 {
        self.durable_lsn
    }

    fn target_commit_lsn(&self) -> u64 {
        self.durable_lsn
    }
}

/// Storage-neutral atomic commit payload emitted by a transaction workspace.
///
/// A single envelope binds all cross-model mutations (relational, session,
/// property graph, raw vectors, synchronous base indexes, and DDL deltas)
/// belonging to one atomic database transaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogicalCommitEnvelope {
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub log_stream_id: LogStreamId,
    pub txn_id: u128,
    pub expected_schema_version: u64,
    pub payload_format_version: u16,
    pub canonical_payload: Vec<u8>,
    #[serde(with = "crate::object::sha256_hex")]
    pub payload_digest: Sha256Digest,
}

/// Durability and publication boundary replacing direct embedded WAL writes.
pub trait CommitPublicationPort: Send + Sync {
    fn publish(
        &self,
        expected_base: SnapshotIdentity,
        envelope: LogicalCommitEnvelope,
        durability: DurabilityHint,
    ) -> Result<CommitToken>;
}

/// Durable progress watermark for an asynchronous projection consumer
/// (FTS/BM25, vector indexing, graph analytics, or CRDT sync).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionWatermark {
    pub consumer_id: String,
    pub database_id: DatabaseId,
    pub owner_generation: u64,
    pub applied_commit_epoch: u64,
    pub applied_lsn: u64,
    pub schema_version: u64,
}

/// Storage-neutral persistence boundary for projection consumer progress
/// (replacing direct filesystem registry files in Cloud deployments).
pub trait ProgressStore: Send + Sync {
    fn load_watermark(
        &self,
        database_id: DatabaseId,
        consumer_id: &str,
    ) -> Result<Option<ProjectionWatermark>>;

    fn advance_watermark(
        &self,
        expected_owner_generation: u64,
        watermark: ProjectionWatermark,
    ) -> Result<()>;
}

/// Linearizable strong-read barrier returned by the control plane.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadBarrier {
    pub snapshot: SnapshotIdentity,
    pub routing_epoch: u64,
    pub placement_epoch: u64,
    pub log_stream_id: LogStreamId,
    pub table_group_id: Option<TableGroupId>,
    pub tablet_id: Option<TabletId>,
}

/// Control-plane coordination port (local coordinator in Embedded; sharded
/// S3 Disk Paxos Coordinator in HawDB Cloud).
pub trait ControlCoordinationPort: Send + Sync {
    fn resolve_read_barrier(
        &self,
        tenant_id: TenantId,
        database_id: DatabaseId,
        tablet_id: Option<TabletId>,
    ) -> Result<ReadBarrier>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_tail_overlay_reports_empty_at_matching_lsn() {
        let overlay = EmptyTailOverlay::new(42);
        assert!(overlay.is_empty());
        assert_eq!(overlay.base_durable_lsn(), 42);
        assert_eq!(overlay.target_commit_lsn(), 42);
    }
}
