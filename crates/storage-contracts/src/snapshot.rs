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

//! Storage-neutral snapshot identity contract separating local committed state
//! from remote object-store durability.

use serde::{Deserialize, Serialize};

/// Immutable, storage-neutral coordinates of one published database snapshot.
///
/// Explicitly distinguishes the local logical committed watermark
/// (`committed_lsn`) from the remotely durable object-store watermark
/// (`s3_durable_lsn`, `None` for local-only engines or before remote
/// publication), together with the optional checkpoint and artifact generation
/// coordinates beneath that snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SnapshotIdentity {
    pub committed_lsn: u64,
    pub s3_durable_lsn: Option<u64>,
    pub checkpoint_lsn: Option<u64>,
    pub physical_generation: Option<u64>,
    pub graph_generation: Option<u64>,
    pub adjacency_generation: Option<u64>,
    pub property_projection_generation: Option<u64>,
}

impl SnapshotIdentity {
    /// Creates an identity with no remote durability watermark or checkpoint base.
    pub const fn new(committed_lsn: u64) -> Self {
        Self {
            committed_lsn,
            s3_durable_lsn: None,
            checkpoint_lsn: None,
            physical_generation: None,
            graph_generation: None,
            adjacency_generation: None,
            property_projection_generation: None,
        }
    }

    /// Sets the remotely durable object-store watermark (`s3_durable_lsn`).
    pub const fn with_s3_durable_lsn(mut self, s3_durable_lsn: Option<u64>) -> Self {
        self.s3_durable_lsn = s3_durable_lsn;
        self
    }

    /// Returns whether remote durable storage has published at least `committed_lsn`.
    pub const fn is_s3_durable(self) -> bool {
        matches!(self.s3_durable_lsn, Some(durable) if durable >= self.committed_lsn)
    }

    /// Returns whether the checkpoint base equals `committed_lsn`.
    pub const fn checkpoint_is_current(self) -> bool {
        matches!(self.checkpoint_lsn, Some(checkpoint) if checkpoint == self.committed_lsn)
    }

    /// Returns whether logical commits exist after the checkpoint base.
    pub const fn has_delta_after_checkpoint(self) -> bool {
        matches!(self.checkpoint_lsn, Some(checkpoint) if checkpoint < self.committed_lsn)
    }
}

#[cfg(test)]
mod tests {
    use super::SnapshotIdentity;

    #[test]
    fn distinguishes_committed_and_s3_durable_watermarks() {
        let local = SnapshotIdentity::new(10);
        assert_eq!(local.committed_lsn, 10);
        assert_eq!(local.s3_durable_lsn, None);
        assert!(!local.is_s3_durable());
        assert!(!local.checkpoint_is_current());
        assert!(!local.has_delta_after_checkpoint());

        let lagging = local.with_s3_durable_lsn(Some(7));
        assert!(!lagging.is_s3_durable());

        let durable = local.with_s3_durable_lsn(Some(10));
        assert!(durable.is_s3_durable());

        let ahead = local.with_s3_durable_lsn(Some(12));
        assert!(ahead.is_s3_durable());
    }

    #[test]
    fn serde_json_round_trip_preserves_all_coordinates() {
        let identity = SnapshotIdentity {
            committed_lsn: 42,
            s3_durable_lsn: Some(40),
            checkpoint_lsn: Some(38),
            physical_generation: Some(9),
            graph_generation: Some(7),
            adjacency_generation: Some(6),
            property_projection_generation: Some(8),
        };
        let encoded = serde_json::to_string(&identity).unwrap();
        let decoded: SnapshotIdentity = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, identity);

        let absent = SnapshotIdentity::new(0);
        let encoded = serde_json::to_string(&absent).unwrap();
        let decoded: SnapshotIdentity = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, absent);
    }
}
