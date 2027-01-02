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
use crate::background::{reserve_checkpoint_vector, CheckpointAllocationOwner};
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
use hawdb_core::RuntimeMemoryPermit;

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

#[derive(Default)]
struct BlockMemory {
    records: Option<Box<dyn RuntimeMemoryPermit>>,
    keys: [Option<Box<dyn RuntimeMemoryPermit>>; 4],
    descriptors: Option<Box<dyn RuntimeMemoryPermit>>,
    entries: Option<Box<dyn RuntimeMemoryPermit>>,
    blooms: CheckpointAllocationOwner,
    pending_bloom_bytes: usize,
    publication_bound: Option<usize>,
    publication: Option<Box<dyn RuntimeMemoryPermit>>,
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
    descriptor_tree: Option<GraphDescriptorTreeBuilder>,
    descriptor_cursor: usize,
    prepared_descriptor_tree: Option<crate::graph_descriptor_tree::PreparedGraphDescriptorTree>,
    manifest: Option<CanonicalSegmentManifest>,
    entries: CheckpointBlockEntries,
    generation_preparation: Option<checkpoint_block_publication::GenerationPreparation>,
    max_block_bytes: u64,
    node_count: u64,
    relationship_count: u64,
    node_segment_count: u64,
    relationship_segment_count: u64,
    work: CheckpointWorkContext,
    spill_writer: PropertySpillWriter,
    prepared_spill: Option<crate::property_spill::PreparedPropertySpillArtifact>,
    spill_manifest: Option<PropertySpillManifest>,
    spill_path: PathBuf,
    finished: bool,
    // All associated buffers are declared above and drop before these leases.
    memory: BlockMemory,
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
            max_record_bytes: NonZeroU64::new(
                config
                    .max_record_bytes
                    .get()
                    .min(crate::checkpoint_block_payload::MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES),
            )
            .expect("block payload ceiling is nonzero"),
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
        artifact_digest.update(ARTIFACT_MAGIC);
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
            artifact_len: ARTIFACT_MAGIC.len() as u64 + 8,
            descriptors: Vec::new(),
            descriptor_tree: None,
            descriptor_cursor: 0,
            prepared_descriptor_tree: None,
            manifest: None,
            entries: CheckpointBlockEntries::new(),
            generation_preparation: None,
            max_block_bytes: 0,
            node_count: 0,
            relationship_count: 0,
            node_segment_count: 0,
            relationship_segment_count: 0,
            work,
            spill_writer,
            prepared_spill: None,
            spill_manifest: None,
            spill_path,
            finished: false,
            memory: BlockMemory::default(),
        })
    }

    pub(crate) fn append_node(
        &mut self,
        node: &NodeRecord,
        work: &CheckpointWorkContext,
    ) -> Result<(), CanonicalSegmentError> {
        self.bind_attempt(work)?;
        let payload = super::block_encode::node(node, self.config.max_record_bytes.get(), work)?;
        self.select_destination(node.id.0, payload.len())?;
        self.reserve_record(payload.len(), false, work)?;
        let key_count = node
            .labels
            .len()
            .checked_mul(node.properties.len())
            .ok_or_else(|| {
                CanonicalSegmentError::Corrupt("node Bloom key count overflows usize".into())
            })?;
        let required = self
            .accumulator
            .node_property_keys
            .len()
            .saturating_add(key_count);
        reserve_checkpoint_vector(
            &mut self.accumulator.node_property_keys,
            required,
            &mut self.memory.keys[2],
            work,
        )?;
        let required = self
            .accumulator
            .node_label_keys
            .len()
            .saturating_add(node.labels.len());
        reserve_checkpoint_vector(
            &mut self.accumulator.node_label_keys,
            required,
            &mut self.memory.keys[3],
            work,
        )?;
        // Compute every fallible hash before mutating either the sorted label
        // synopsis or the accepted record. A stop must not remove prior labels
        // or append duplicate keys on retry.
        let mut keys = crate::background::CheckpointValues::new(key_count, work)?;
        for label in &node.labels {
            for (property, value) in &node.properties {
                let key = super::checkpoint_bloom::key(*label, property, value, Some(work))?;
                keys.push(key, work)?;
            }
        }
        let unit = work.start_unit()?;
        self.accumulator.push(node.id.0, &payload, None)?;
        for label in &node.labels {
            let key = u64::from(label.0);
            if let Err(index) = self.accumulator.node_label_keys.binary_search(&key) {
                self.accumulator.node_label_keys.insert(index, key);
            }
        }
        self.accumulator
            .node_property_keys
            .extend_from_slice(keys.as_slice());
        unit.finish();
        Ok(())
    }

    pub(crate) fn append_relationship(
        &mut self,
        relationship: &RelRecord,
        work: &CheckpointWorkContext,
    ) -> Result<(), CanonicalSegmentError> {
        self.bind_attempt(work)?;
        let payload = super::block_encode::relationship(
            relationship,
            self.config.max_record_bytes.get(),
            work,
        )?;
        self.append_record(
            relationship.id.0,
            &payload,
            Some((relationship.source.0, relationship.target.0)),
            work,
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
        self.memory.records = None;
        self.memory.keys = Default::default();
        self.memory.pending_bloom_bytes = 0;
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
        // Publication codecs retain table encodings and descriptor-page build
        // scratch. Eight entry-sized and eight wire-sized copies per entry
        // bound those temporaries; the largest data-block read and two
        // descriptor-value scratch buffers are separate simultaneous terms.
        let per_entry = 8
            * (std::mem::size_of::<CheckpointBlockEntry>()
                + crate::checkpoint_block_table::BLOCK_TABLE_ENTRY_BYTES);
        let publication_bytes = if let Some(bound) = self.memory.publication_bound {
            bound
        } else {
            let bound = self
                .entries
                .len()
                .checked_mul(per_entry)
                .and_then(|bytes| {
                    bytes.checked_add(
                        2 * crate::graph_descriptor_page::DEFAULT_GRAPH_DESCRIPTOR_VALUE_BYTES,
                    )
                })
                .and_then(|bytes| bytes.checked_add(usize::try_from(self.max_block_bytes).ok()?))
                .and_then(|bytes| bytes.checked_add(64 * 1024))
                .ok_or_else(|| {
                    CanonicalSegmentError::Corrupt(
                        "block publication memory bound overflows usize".into(),
                    )
                })?;
            self.memory.publication_bound = Some(bound);
            bound
        };
        if self.memory.publication.is_none() {
            self.memory.publication = work.reserve_memory(publication_bytes)?;
        }

        if self.manifest.is_none() {
            if self.descriptor_tree.is_none() && self.prepared_descriptor_tree.is_none() {
                self.descriptor_tree = Some(create_canonical_descriptor_tree(
                    &self.descriptor_path,
                    self.generation,
                    self.source_commit_epoch,
                    work,
                    true,
                )?);
            }
            if self.prepared_descriptor_tree.is_none() {
                let tree = self
                    .descriptor_tree
                    .as_mut()
                    .expect("owned descriptor builder");
                tree.bind_checkpoint_attempt(work);
                while self.descriptor_cursor < self.descriptors.len() {
                    let descriptor = &self.descriptors[self.descriptor_cursor];
                    tree.push(
                        descriptor.descriptor_tree_key(),
                        descriptor.encode_descriptor_tree_value()?,
                    )?;
                    self.descriptor_cursor += 1;
                }
                self.prepared_descriptor_tree = Some(tree.finish_with_work_context(work)?);
                self.descriptor_tree = None;
            }
            let published_tree = self
                .prepared_descriptor_tree
                .as_mut()
                .expect("finished descriptor tree remains owned until publication")
                .publish_with_work_context(work)?;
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
            manifest.validate_with_work_context(work)?;
            self.manifest = Some(manifest);
            self.prepared_descriptor_tree = None;
        }
        if self.prepared_spill.is_none() && self.spill_manifest.is_none() {
            self.prepared_spill = Some(self.spill_writer.finish_with_work_context(work)?);
        }
        if self.spill_manifest.is_none() {
            let output = self
                .prepared_spill
                .as_mut()
                .expect("finished spill remains owned until publication")
                .publish_with_work_context(&self.spill_path, work)?;
            self.spill_manifest = Some(output.manifest);
            self.prepared_spill = None;
        }
        if self.generation_preparation.is_none() {
            self.generation_preparation =
                Some(checkpoint_block_publication::GenerationPreparation::new(
                    self.generation.0,
                    self.source_commit_epoch,
                    std::mem::take(&mut self.entries),
                )?);
        }
        let generation = loop {
            if let Some(generation) = self
                .generation_preparation
                .as_mut()
                .expect("owned generation publication")
                .advance(&mut self.store, work)?
            {
                break generation;
            }
        };
        self.generation_preparation = None;
        // Later checkpoint stages share the same working-memory floor.
        // Release the canonical metadata buffers before returning their leases.
        self.descriptors = Vec::new();
        self.memory.descriptors = None;
        self.memory.entries = None;
        self.memory.blooms = CheckpointAllocationOwner::default();
        self.memory.publication = None;
        self.finished = true;
        Ok((
            CheckpointCanonicalManifest {
                manifest: self.manifest.take().expect("published canonical manifest"),
                memory: CheckpointAllocationOwner::default(),
            },
            self.spill_manifest
                .take()
                .expect("published spill manifest remains owned until completion"),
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
        work: &CheckpointWorkContext,
    ) -> Result<(), CanonicalSegmentError> {
        self.select_destination(id, payload.len())?;
        self.reserve_record(payload.len(), endpoints.is_some(), work)?;
        let unit = work.start_unit()?;
        self.accumulator.push(id, payload, endpoints)?;
        unit.finish();
        Ok(())
    }

    fn reserve_record(
        &mut self,
        payload_len: usize,
        endpoints: bool,
        work: &CheckpointWorkContext,
    ) -> Result<(), CanonicalSegmentError> {
        let required = self
            .accumulator
            .records
            .len()
            .saturating_add(15)
            .saturating_add(payload_len);
        reserve_checkpoint_vector(
            &mut self.accumulator.records,
            required,
            &mut self.memory.records,
            work,
        )?;
        if endpoints {
            let required = self
                .accumulator
                .source_endpoint_keys
                .len()
                .saturating_add(1);
            reserve_checkpoint_vector(
                &mut self.accumulator.source_endpoint_keys,
                required,
                &mut self.memory.keys[0],
                work,
            )?;
            let required = self
                .accumulator
                .target_endpoint_keys
                .len()
                .saturating_add(1);
            reserve_checkpoint_vector(
                &mut self.accumulator.target_endpoint_keys,
                required,
                &mut self.memory.keys[1],
                work,
            )?;
        }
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
        let keys = [
            &self.accumulator.source_endpoint_keys,
            &self.accumulator.target_endpoint_keys,
            &self.accumulator.node_property_keys,
            &self.accumulator.node_label_keys,
        ];
        let bloom_bytes = keys
            .iter()
            .map(|keys| {
                CanonicalEndpointBloom::word_count_for_keys(keys.len()) * std::mem::size_of::<u64>()
            })
            .sum::<usize>();
        if bloom_bytes > self.memory.pending_bloom_bytes {
            self.memory
                .blooms
                .reserve(bloom_bytes - self.memory.pending_bloom_bytes, work)?;
            self.memory.pending_bloom_bytes = bloom_bytes;
        }
        let required = self.descriptors.len().saturating_add(1);
        reserve_checkpoint_vector(
            &mut self.descriptors,
            required,
            &mut self.memory.descriptors,
            work,
        )?;
        self.entries
            .reserve_next_with_work(&mut self.memory.entries, work)?;
        // Segment framing and block framing coexist with the admitted input.
        let scratch = self
            .accumulator
            .records
            .len()
            .saturating_add(self.accumulator.offset_index_bytes_len())
            .saturating_add(segment_header_len())
            .saturating_mul(2)
            .saturating_add(crate::checkpoint_block::BLOCK_HEADER_BYTES)
            .saturating_add(crate::checkpoint_block::BLOCK_DIGEST_BYTES)
            .saturating_add(64 * 1024);
        let _scratch_memory = work.reserve_memory(scratch)?;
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
        self.max_block_bytes = self.max_block_bytes.max(entry.block.byte_length);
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
        self.memory.records = None;
        self.memory.keys = Default::default();
        self.memory.pending_bloom_bytes = 0;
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
        match error {
            checkpoint_block_publication::CheckpointBlockPublicationError::Work(error) => {
                Self::Work(error)
            }
            other => CanonicalSegmentError::Corrupt(other.to_string()),
        }
    }
}

#[cfg(test)]
mod tests;
