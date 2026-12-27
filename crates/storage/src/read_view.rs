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

use crate::cache::ManifestGeneration;

pub use hawdb_storage_contracts::read_view::*;
pub use hawdb_storage_contracts::SnapshotIdentity;

/// The immutable identity of one published database read.
///
/// The logical commit epoch controls visibility. The physical generation only
/// identifies the checkpoint base beneath that logical snapshot; later commits
/// may be represented by an immutable delta without changing the base.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct PublishedReadView {
    visible_commit_epoch: u64,
    checkpoint_commit_epoch: Option<u64>,
    // Present exactly when `checkpoint_commit_epoch` is `Some`. Packing the
    // shared presence bit keeps the pin at 56 bytes on 64-bit targets.
    physical_generation: u64,
    graph_generation: u64,
    adjacency_generation: u64,
    property_projection_generation: u64,
}

/// Checkpoint, canonical graph, adjacency, and property-projection bases
/// retained by live readers. Separate families avoid retaining unrelated files
/// at an independently carried origin.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PhysicalGenerationPins {
    checkpoints: std::collections::BTreeSet<u64>,
    graphs: std::collections::BTreeSet<u64>,
    adjacencies: std::collections::BTreeSet<u64>,
    property_projections: std::collections::BTreeSet<u64>,
    branch_wals: std::collections::BTreeSet<u64>,
}

impl PhysicalGenerationPins {
    pub(crate) fn checkpoint_generations(&self) -> &std::collections::BTreeSet<u64> {
        &self.checkpoints
    }
    pub(crate) fn graph_generations(&self) -> &std::collections::BTreeSet<u64> {
        &self.graphs
    }

    pub(crate) fn adjacency_generations(&self) -> &std::collections::BTreeSet<u64> {
        &self.adjacencies
    }

    pub(crate) fn property_projection_generations(&self) -> &std::collections::BTreeSet<u64> {
        &self.property_projections
    }

    pub(crate) fn retains_branch_wal(&self, generation: u64) -> bool {
        self.checkpoints.contains(&generation) || self.branch_wals.contains(&generation)
    }

    /// Declare an explicitly owned branch-private WAL for reclamation only.
    /// This does not acquire a lease/handle or retain other artifact families.
    /// Ordinary API read snapshots own their visible tail in memory.
    #[doc(hidden)]
    pub fn with_branch_wal_generation(mut self, generation: u64) -> Self {
        self.branch_wals.insert(generation);
        self
    }

    pub fn from_views(views: impl IntoIterator<Item = PublishedReadView>) -> Self {
        let mut pins = Self::default();
        for view in views {
            pins.checkpoints
                .extend(view.physical_generation().map(|generation| generation.0));
            pins.graphs
                .extend(view.graph_generation().map(|generation| generation.0));
            pins.adjacencies
                .extend(view.adjacency_generation().map(|generation| generation.0));
            pins.property_projections.extend(
                view.property_projection_generation()
                    .map(|generation| generation.0),
            );
        }
        pins
    }
}

impl PublishedReadView {
    #[doc(hidden)]
    pub fn new(
        visible_commit_epoch: u64,
        checkpoint_commit_epoch: Option<u64>,
        physical_generation: Option<ManifestGeneration>,
    ) -> Self {
        debug_assert_eq!(
            checkpoint_commit_epoch.is_some(),
            physical_generation.is_some(),
            "checkpoint epoch and physical generation must be published together"
        );
        debug_assert!(
            checkpoint_commit_epoch.is_none_or(|epoch| epoch <= visible_commit_epoch),
            "checkpoint commit epoch must not exceed the visible commit epoch"
        );
        let generation = physical_generation.map_or(0, |generation| generation.0);
        Self {
            visible_commit_epoch,
            checkpoint_commit_epoch,
            physical_generation: generation,
            graph_generation: generation,
            adjacency_generation: generation,
            property_projection_generation: generation,
        }
    }

    #[doc(hidden)]
    pub fn with_graph_generation(mut self, generation: Option<ManifestGeneration>) -> Self {
        debug_assert_eq!(self.checkpoint_commit_epoch.is_some(), generation.is_some());
        self.graph_generation = generation.map_or(0, |generation| generation.0);
        self.adjacency_generation = self.graph_generation;
        self.property_projection_generation = self.graph_generation;
        self
    }

    #[doc(hidden)]
    pub fn with_adjacency_generation(mut self, generation: Option<ManifestGeneration>) -> Self {
        debug_assert_eq!(self.checkpoint_commit_epoch.is_some(), generation.is_some());
        self.adjacency_generation = generation.map_or(0, |generation| generation.0);
        self
    }

    #[doc(hidden)]
    pub fn with_property_projection_generation(
        mut self,
        generation: Option<ManifestGeneration>,
    ) -> Self {
        debug_assert_eq!(self.checkpoint_commit_epoch.is_some(), generation.is_some());
        self.property_projection_generation = generation.map_or(0, |generation| generation.0);
        self
    }

    /// Adjacency origin retained independently from the canonical graph bundle.
    pub const fn adjacency_generation(self) -> Option<ManifestGeneration> {
        match self.checkpoint_commit_epoch {
            Some(_) => Some(ManifestGeneration(self.adjacency_generation)),
            None => None,
        }
    }

    /// Property projection origin retained independently from canonical data.
    pub const fn property_projection_generation(self) -> Option<ManifestGeneration> {
        match self.checkpoint_commit_epoch {
            Some(_) => Some(ManifestGeneration(self.property_projection_generation)),
            None => None,
        }
    }

    /// All physical bases that must remain alive for this read.
    pub fn physical_generations(self) -> impl Iterator<Item = ManifestGeneration> {
        let physical = self.physical_generation();
        let graph = self.graph_generation();
        let adjacency = self.adjacency_generation();
        let projection = self.property_projection_generation();
        [
            physical,
            graph.filter(|generation| Some(*generation) != physical),
            adjacency
                .filter(|generation| Some(*generation) != physical && Some(*generation) != graph),
            projection.filter(|generation| {
                Some(*generation) != physical
                    && Some(*generation) != graph
                    && Some(*generation) != adjacency
            }),
        ]
        .into_iter()
        .flatten()
    }

    pub const fn visible_commit_epoch(self) -> u64 {
        self.visible_commit_epoch
    }

    pub const fn checkpoint_commit_epoch(self) -> Option<u64> {
        self.checkpoint_commit_epoch
    }

    pub const fn physical_generation(self) -> Option<ManifestGeneration> {
        match self.checkpoint_commit_epoch {
            Some(_) => Some(ManifestGeneration(self.physical_generation)),
            None => None,
        }
    }

    /// Graph bundle retained by this view, which may precede the checkpoint
    /// generation when a checkpoint carries unchanged graph artifacts.
    pub const fn graph_generation(self) -> Option<ManifestGeneration> {
        match self.checkpoint_commit_epoch {
            Some(_) => Some(ManifestGeneration(self.graph_generation)),
            None => None,
        }
    }

    pub const fn physical_base_is_current(self) -> bool {
        matches!(
            self.checkpoint_commit_epoch,
            Some(checkpoint_commit_epoch) if checkpoint_commit_epoch == self.visible_commit_epoch
        )
    }

    pub const fn has_delta_after_physical_generation(self) -> bool {
        matches!(
            self.checkpoint_commit_epoch,
            Some(checkpoint_commit_epoch) if checkpoint_commit_epoch < self.visible_commit_epoch
        )
    }

    /// Projects this local read pin into the storage-neutral
    /// [`SnapshotIdentity`] contract, separating local `committed_lsn` from
    /// remote `s3_durable_lsn`.
    pub const fn to_snapshot_identity(self, s3_durable_lsn: Option<u64>) -> SnapshotIdentity {
        let (
            physical_generation,
            graph_generation,
            adjacency_generation,
            property_projection_generation,
        ) = match self.checkpoint_commit_epoch {
            Some(_) => (
                Some(self.physical_generation),
                Some(self.graph_generation),
                Some(self.adjacency_generation),
                Some(self.property_projection_generation),
            ),
            None => (None, None, None, None),
        };
        SnapshotIdentity {
            committed_lsn: self.visible_commit_epoch,
            s3_durable_lsn,
            checkpoint_lsn: self.checkpoint_commit_epoch,
            physical_generation,
            graph_generation,
            adjacency_generation,
            property_projection_generation,
        }
    }

    /// Projects this local read pin into a [`SnapshotIdentity`] with no remote
    /// durability watermark (`s3_durable_lsn = None`).
    pub const fn to_local_snapshot_identity(self) -> SnapshotIdentity {
        self.to_snapshot_identity(None)
    }
}

// The extra family must not grow the original pin on 64-bit targets.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<PublishedReadView>() <= 56);

impl std::fmt::Debug for PublishedReadView {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PublishedReadView")
            .field("visible_commit_epoch", &self.visible_commit_epoch)
            .field("checkpoint_commit_epoch", &self.checkpoint_commit_epoch)
            .field("physical_generation", &self.physical_generation())
            .field("graph_generation", &self.graph_generation())
            .field("adjacency_generation", &self.adjacency_generation())
            .field(
                "property_projection_generation",
                &self.property_projection_generation(),
            )
            .finish()
    }
}

#[cfg(test)]
mod generation_identity_tests {
    use super::*;

    #[test]
    fn compact_origins_preserve_absent_zero_and_independent_generations() {
        let absent = PublishedReadView::new(0, None, None);
        assert_eq!(absent.graph_generation(), None);
        assert_eq!(absent.adjacency_generation(), None);
        assert_eq!(absent.physical_generations().count(), 0);
        let zero = PublishedReadView::new(0, Some(0), Some(ManifestGeneration(0)));
        assert_eq!(zero.graph_generation(), Some(ManifestGeneration(0)));
        assert_eq!(zero.adjacency_generation(), Some(ManifestGeneration(0)));
        let mixed = PublishedReadView::new(9, Some(8), Some(ManifestGeneration(7)))
            .with_graph_generation(Some(ManifestGeneration(5)))
            .with_adjacency_generation(Some(ManifestGeneration(2)))
            .with_property_projection_generation(Some(ManifestGeneration(6)));
        assert_eq!(
            mixed
                .physical_generations()
                .map(|generation| generation.0)
                .collect::<Vec<_>>(),
            vec![7, 5, 2, 6]
        );
        assert_eq!(format!("{mixed:?}"), concat!(
            "PublishedReadView { visible_commit_epoch: 9, checkpoint_commit_epoch: Some(8), ",
            "physical_generation: Some(ManifestGeneration(7)), graph_generation: Some(ManifestGeneration(5)), ",
            "adjacency_generation: Some(ManifestGeneration(2)), property_projection_generation: Some(ManifestGeneration(6)) }",
        ));
        let pins = PhysicalGenerationPins::from_views([absent, zero, mixed]);
        assert_eq!(
            pins.checkpoint_generations()
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![0, 7]
        );
        assert_eq!(
            pins.graph_generations().iter().copied().collect::<Vec<_>>(),
            vec![0, 5]
        );
        assert_eq!(
            pins.adjacency_generations()
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![0, 2]
        );
        assert_eq!(
            pins.property_projection_generations()
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![0, 6]
        );
    }

    #[test]
    fn to_snapshot_identity_preserves_absent_and_checkpointed_coordinates() {
        let no_checkpoint = PublishedReadView::new(5, None, None);
        let local = no_checkpoint.to_local_snapshot_identity();
        assert_eq!(
            local,
            SnapshotIdentity {
                committed_lsn: 5,
                s3_durable_lsn: None,
                checkpoint_lsn: None,
                physical_generation: None,
                graph_generation: None,
                adjacency_generation: None,
                property_projection_generation: None,
            }
        );
        assert!(!local.is_s3_durable());
        assert!(!local.checkpoint_is_current());
        assert!(!local.has_delta_after_checkpoint());

        let checkpointed = PublishedReadView::new(12, Some(10), Some(ManifestGeneration(7)))
            .with_graph_generation(Some(ManifestGeneration(5)))
            .with_adjacency_generation(Some(ManifestGeneration(2)))
            .with_property_projection_generation(Some(ManifestGeneration(6)));
        let lagging = checkpointed.to_snapshot_identity(Some(10));
        assert_eq!(
            lagging,
            SnapshotIdentity {
                committed_lsn: 12,
                s3_durable_lsn: Some(10),
                checkpoint_lsn: Some(10),
                physical_generation: Some(7),
                graph_generation: Some(5),
                adjacency_generation: Some(2),
                property_projection_generation: Some(6),
            }
        );
        assert!(!lagging.is_s3_durable());
        assert!(!lagging.checkpoint_is_current());
        assert!(lagging.has_delta_after_checkpoint());

        let current_durable = PublishedReadView::new(10, Some(10), Some(ManifestGeneration(7)))
            .to_snapshot_identity(Some(10));
        assert!(current_durable.is_s3_durable());
        assert!(current_durable.checkpoint_is_current());
        assert!(!current_durable.has_delta_after_checkpoint());

        let encoded = serde_json::to_string(&lagging).unwrap();
        let decoded: SnapshotIdentity = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, lagging);

        #[cfg(target_pointer_width = "64")]
        assert!(std::mem::size_of::<PublishedReadView>() <= 56);
    }
}
