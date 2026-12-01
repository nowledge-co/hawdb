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

//! Canonical segment blocks for block-level checkpoint generations.
//!
//! Each stable canonical segment is published as one immutable checkpoint
//! block. The block payload is exactly the segment's record frames, so a
//! block-backed reader can reconstruct the canonical segment by prepending
//! its header. Records use the inline-value layout: blocks do not reference
//! the monolithic property-spill artifact and can therefore be carried across
//! generations without a spill closure.

use super::*;
use crate::background::CheckpointAllocationOwner;
use crate::checkpoint_block::{self, CheckpointBlockKind, CheckpointBlockSpec};
use crate::checkpoint_block_plan::{
    CheckpointBlockPlanConfig, DEFAULT_CHECKPOINT_BLOCK_BUCKET_KEYS,
};
use crate::checkpoint_block_publication::{
    self, CheckpointBlockEntries, PublishedCheckpointBlockGeneration,
};
use crate::checkpoint_block_table::CheckpointBlockEntry;
use crate::immutable_object::{ImmutableObjectError, ImmutableObjectStore, PublishOutcome};
use crate::property_spill::{
    PersistentPropertySpillDescriptorTree, PropertySpillConfig, PropertySpillManifest,
    PropertySpillWriter,
};

/// Inputs for one canonical block generation.
pub(crate) struct BlockPreparationOptions {
    pub(crate) object_root: PathBuf,
    pub(crate) descriptor_path: PathBuf,
    pub(crate) generation: ManifestGeneration,
    pub(crate) source_commit_epoch: u64,
    pub(crate) config: CanonicalSegmentConfig,
    pub(crate) spill_path: PathBuf,
    pub(crate) spill_tree: PersistentPropertySpillDescriptorTree,
    pub(crate) work: CheckpointWorkContext,
}

/// One canonical block generation prepared from ordered records.
pub(crate) struct BlockPreparation {
    store: ImmutableObjectStore,
    generation: ManifestGeneration,
    source_commit_epoch: u64,
    descriptor_path: PathBuf,
    config: CanonicalSegmentConfig,
    kind: CanonicalSegmentKind,
    segment_id: u64,
    bucket_keys: u64,
    bucket_start: u64,
    bucket_end: u64,
    part: u32,
    accumulator: SegmentAccumulator,
    artifact_digest: IntegrityHasher,
    artifact_len: u64,
    descriptors: Vec<CanonicalSegmentDescriptor>,
    entries: CheckpointBlockEntries,
    node_count: u64,
    relationship_count: u64,
    node_segment_count: u64,
    relationship_segment_count: u64,
    work: CheckpointWorkContext,
    spill_writer: PropertySpillWriter,
    spill_path: PathBuf,
    finished: bool,
}

impl BlockPreparation {
    pub(crate) fn new(options: BlockPreparationOptions) -> Result<Self, CanonicalSegmentError> {
        let BlockPreparationOptions {
            object_root,
            descriptor_path,
            generation,
            source_commit_epoch,
            config,
            spill_path,
            spill_tree,
            work,
        } = options;
        let target = config
            .target_segment_bytes
            .get()
            .min(crate::checkpoint_block::DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES);
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(target)
                .expect("checkpoint block target size is non-zero"),
            max_record_bytes: config.max_record_bytes,
        };
        let store = ImmutableObjectStore::open(object_root)?;
        let spill_writer = PropertySpillWriter::create_checkpoint(
            spill_path.clone(),
            generation,
            source_commit_epoch,
            PropertySpillConfig::default(),
            spill_tree,
            work.clone(),
        )?;
        let mut artifact_digest = IntegrityHasher::new();
        artifact_digest.update(ARTIFACT_HEADER);
        artifact_digest.update(&generation.0.to_le_bytes());
        let bucket_keys = CheckpointBlockPlanConfig::default().bucket_keys.get();
        assert_eq!(bucket_keys, DEFAULT_CHECKPOINT_BLOCK_BUCKET_KEYS);
        let accumulator =
            SegmentAccumulator::new(CanonicalSegmentKind::Nodes, generation, 1, config);
        Ok(Self {
            store,
            generation,
            source_commit_epoch,
            descriptor_path,
            config,
            kind: CanonicalSegmentKind::Nodes,
            segment_id: 1,
            bucket_keys,
            bucket_start: 0,
            bucket_end: bucket_keys.saturating_sub(1),
            part: 0,
            accumulator,
            artifact_digest,
            artifact_len: ARTIFACT_HEADER.len() as u64 + 8,
            descriptors: Vec::new(),
            entries: CheckpointBlockEntries::new(),
            node_count: 0,
            relationship_count: 0,
            node_segment_count: 0,
            relationship_segment_count: 0,
            work,
            spill_writer,
            spill_path,
            finished: false,
        })
    }

    pub(crate) fn append_node(
        &mut self,
        node: &NodeRecord,
        work: &CheckpointWorkContext,
    ) -> Result<(), CanonicalSegmentError> {
        self.bind_attempt(work)?;
        let unit = work.start_unit()?;
        let payload = encode_node_with_property_spills(node, None, None)?;
        unit.finish();
        self.select_destination(node.id.0, payload.len())?;
        self.accumulator.add_node_properties(node, Some(work))?;
        self.accumulator.push(node.id.0, &payload, None)?;
        Ok(())
    }

    pub(crate) fn append_relationship(
        &mut self,
        relationship: &RelRecord,
        work: &CheckpointWorkContext,
    ) -> Result<(), CanonicalSegmentError> {
        self.bind_attempt(work)?;
        let unit = work.start_unit()?;
        let payload = encode_relationship_with_property_spills(relationship, None, None)?;
        unit.finish();
        self.append_record(
            relationship.id.0,
            &payload,
            Some((relationship.source.0, relationship.target.0)),
        )?;
        Ok(())
    }

    pub(crate) fn finish_nodes(
        &mut self,
        work: &CheckpointWorkContext,
    ) -> Result<(), CanonicalSegmentError> {
        self.bind_attempt(work)?;
        if self.kind == CanonicalSegmentKind::Relationships {
            return Ok(());
        }
        self.flush(work)?;
        self.kind = CanonicalSegmentKind::Relationships;
        self.part = 0;
        self.bucket_start = 0;
        self.bucket_end = self.bucket_keys.saturating_sub(1);
        self.accumulator =
            SegmentAccumulator::new(self.kind, self.generation, self.segment_id, self.config);
        Ok(())
    }

    /// Publishes the complete block generation and returns the canonical
    /// manifest that describes the reconstructed segment stream.
    pub(crate) fn finish(
        &mut self,
        work: &CheckpointWorkContext,
    ) -> Result<
        (
            CheckpointCanonicalManifest,
            PropertySpillManifest,
            PublishedCheckpointBlockGeneration,
        ),
        CanonicalSegmentError,
    > {
        self.bind_attempt(work)?;
        if self.finished {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical block preparation already consumed".into(),
            ));
        }
        self.flush(work)?;
        let mut tree = create_canonical_descriptor_tree(
            &self.descriptor_path,
            self.generation,
            self.source_commit_epoch,
            work,
            true,
        )?;
        for descriptor in &self.descriptors {
            tree.push(
                descriptor.descriptor_tree_key(),
                descriptor.encode_descriptor_tree_value()?,
            )?;
        }
        let tree = tree.finish_with_work_context(work)?;
        let mut tree = tree;
        let published_tree = tree.publish_with_work_context(work)?;
        let integrity = self.artifact_digest.clone().finish();
        let manifest = CanonicalSegmentManifest {
            generation: self.generation,
            source_commit_epoch: self.source_commit_epoch,
            artifact_id: ARTIFACT_ID,
            artifact_len: self.artifact_len,
            artifact_digest: ContentDigest(integrity.crc32c.as_u64()),
            artifact_sha256: integrity.sha256,
            node_count: self.node_count,
            relationship_count: self.relationship_count,
            segment_count: self.descriptors.len() as u64,
            node_segment_count: self.node_segment_count,
            relationship_segment_count: self.relationship_segment_count,
            descriptor_root_artifact: published_tree.root_artifact,
            property_keys: Vec::new(),
        };
        manifest.validate()?;
        let prepared_spill = self.spill_writer.finish_with_work_context(work)?;
        let mut prepared_spill = prepared_spill;
        let spill_output = prepared_spill.publish_with_work_context(&self.spill_path, work)?;
        let generation = checkpoint_block_publication::publish_checkpoint_block_generation(
            &mut self.store,
            self.generation.0,
            self.source_commit_epoch,
            std::mem::take(&mut self.entries),
        )?;
        self.finished = true;
        Ok((
            CheckpointCanonicalManifest {
                manifest,
                memory: CheckpointAllocationOwner::default(),
            },
            spill_output.manifest,
            generation,
        ))
    }

    fn bind_attempt(&mut self, work: &CheckpointWorkContext) -> Result<(), CanonicalSegmentError> {
        if self.finished {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical block preparation already consumed".into(),
            ));
        }
        self.work.rebind(work);
        Ok(())
    }

    fn append_record(
        &mut self,
        id: u64,
        payload: &[u8],
        endpoints: Option<(u64, u64)>,
    ) -> Result<(), CanonicalSegmentError> {
        self.select_destination(id, payload.len())?;
        self.accumulator.push(id, payload, endpoints)?;
        Ok(())
    }

    fn select_destination(
        &mut self,
        id: u64,
        payload_len: usize,
    ) -> Result<(), CanonicalSegmentError> {
        self.work.checkpoint()?;
        let bucket_start = id / self.bucket_keys * self.bucket_keys;
        let bucket_end = bucket_start.saturating_add(self.bucket_keys - 1);
        if !self.accumulator.is_empty()
            && (bucket_start != self.bucket_start || self.accumulator.would_exceed(id, payload_len))
        {
            let work = self.work.clone();
            let previous_bucket = self.bucket_start;
            self.flush(&work)?;
            self.part = if bucket_start == previous_bucket {
                self.part.saturating_add(1)
            } else {
                0
            };
        }
        if bucket_start != self.bucket_start {
            self.bucket_start = bucket_start;
            self.bucket_end = bucket_end;
            self.part = 0;
        }
        Ok(())
    }

    fn flush(&mut self, work: &CheckpointWorkContext) -> Result<(), CanonicalSegmentError> {
        if self.accumulator.is_empty() {
            return Ok(());
        }
        // Keep the accumulated records until the complete segment, including
        // its Bloom construction, succeeds. A work denial then resumes from
        // the same records instead of accepting the overlay cursor and
        // publishing a generation without them.
        let (bytes, mut descriptor) =
            checkpoint_flush::flush_to_bytes(&self.accumulator, Some(work))?;
        descriptor.offset = self.artifact_len;
        let next_artifact_len = self
            .artifact_len
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| {
                CanonicalSegmentError::Corrupt("canonical block artifact length overflow".into())
            })?;
        let mut next_artifact_digest = self.artifact_digest.clone();
        next_artifact_digest.update(&bytes);
        let payload = &bytes[segment_header_len()..];
        let encoded = checkpoint_block::encode(CheckpointBlockSpec {
            kind: block_kind(self.kind),
            bucket_start: self.bucket_start,
            bucket_end: self.bucket_end,
            part: self.part,
            record_count: descriptor.record_count,
            spill_namespace: None,
            payload,
        })?;
        let block = checkpoint_block::decode(&encoded)?.object_reference();
        let entry = CheckpointBlockEntry {
            kind: block_kind(self.kind),
            bucket_start: self.bucket_start,
            bucket_end: self.bucket_end,
            first_key: descriptor.min_record_id,
            last_key: descriptor.max_record_id,
            part: self.part,
            record_count: descriptor.record_count,
            block,
            spill_namespace: None,
        };
        match checkpoint_block_publication::publish_checkpoint_block_encoded(
            &mut self.store,
            &encoded,
            entry,
            &mut self.entries,
        )? {
            PublishOutcome::Published | PublishOutcome::Reused => {}
        }
        self.artifact_len = next_artifact_len;
        self.artifact_digest = next_artifact_digest;
        match self.kind {
            CanonicalSegmentKind::Nodes => {
                self.node_count = self
                    .node_count
                    .saturating_add(u64::from(descriptor.record_count));
                self.node_segment_count = self.node_segment_count.saturating_add(1);
            }
            CanonicalSegmentKind::Relationships => {
                self.relationship_count = self
                    .relationship_count
                    .saturating_add(u64::from(descriptor.record_count));
                self.relationship_segment_count = self.relationship_segment_count.saturating_add(1);
            }
        }
        self.descriptors.push(descriptor);
        self.segment_id = self.segment_id.saturating_add(1);
        self.accumulator =
            SegmentAccumulator::new(self.kind, self.generation, self.segment_id, self.config);
        Ok(())
    }
}

fn block_kind(kind: CanonicalSegmentKind) -> CheckpointBlockKind {
    match kind {
        CanonicalSegmentKind::Nodes => CheckpointBlockKind::CanonicalNodes,
        CanonicalSegmentKind::Relationships => CheckpointBlockKind::CanonicalRelationships,
    }
}

impl From<ImmutableObjectError> for CanonicalSegmentError {
    fn from(error: ImmutableObjectError) -> Self {
        CanonicalSegmentError::Io(std::io::Error::other(error))
    }
}

impl From<crate::checkpoint_block::CheckpointBlockError> for CanonicalSegmentError {
    fn from(error: crate::checkpoint_block::CheckpointBlockError) -> Self {
        CanonicalSegmentError::Corrupt(error.to_string())
    }
}

impl From<checkpoint_block_publication::CheckpointBlockPublicationError> for CanonicalSegmentError {
    fn from(error: checkpoint_block_publication::CheckpointBlockPublicationError) -> Self {
        CanonicalSegmentError::Corrupt(error.to_string())
    }
}

#[cfg(test)]
mod tests;
