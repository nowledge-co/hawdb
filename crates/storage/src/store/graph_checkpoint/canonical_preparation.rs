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

//! Canonical record and manifest progress for one owned checkpoint generation.
use super::*;
use crate::canonical::{BlockPreparation, CanonicalPreparation, CheckpointCanonicalManifest};
use crate::graph_descriptor_tree::{GraphDescriptorTreeBuildConfig, GraphDescriptorTreePaths};
use crate::graph_overlay::CheckpointOverlayCursor;
use crate::property_spill::{
    PersistentPropertySpillDescriptorTree, PropertySpillConfig, PropertySpillManifest,
    PropertySpillWriteOptions,
};
use crate::store::durable::DurableArtifactMetadata;

enum CanonicalWriter {
    Monolithic(Box<CanonicalPreparation>),
    Block(Box<BlockPreparation>),
}

impl CanonicalWriter {
    fn append_node(
        &mut self,
        node: &NodeRecord,
        work: &crate::background::CheckpointWorkContext,
    ) -> std::result::Result<(), CanonicalSegmentError> {
        match self {
            Self::Monolithic(writer) => writer.append_node(node, work),
            Self::Block(writer) => writer.append_node(node, work),
        }
    }

    fn finish_nodes(
        &mut self,
        work: &crate::background::CheckpointWorkContext,
    ) -> std::result::Result<(), CanonicalSegmentError> {
        match self {
            Self::Monolithic(writer) => writer.finish_nodes(work),
            Self::Block(writer) => writer.finish_nodes(work),
        }
    }

    fn append_relationship(
        &mut self,
        relationship: &RelRecord,
        work: &crate::background::CheckpointWorkContext,
    ) -> std::result::Result<(), CanonicalSegmentError> {
        match self {
            Self::Monolithic(writer) => writer.append_relationship(relationship, work),
            Self::Block(writer) => writer.append_relationship(relationship, work),
        }
    }

    fn finish(
        &mut self,
        work: &crate::background::CheckpointWorkContext,
    ) -> std::result::Result<
        (
            CheckpointCanonicalManifest,
            PropertySpillManifest,
            Option<crate::immutable_object::ObjectReference>,
        ),
        CanonicalSegmentError,
    > {
        match self {
            Self::Monolithic(writer) => writer
                .finish(work)
                .map(|(canonical, spill)| (canonical, spill.manifest, None)),
            Self::Block(writer) => writer.finish(work).map(|(canonical, spill, generation)| {
                (canonical, spill, Some(generation.manifest()))
            }),
        }
    }
}

/// Retain scan cursors across caller work denials. The sizing walk computes
/// exact lengths without allocating encoded payloads; base decoding is admitted
/// by the ordinary overlay cursor.
struct BlockPreflight {
    nodes: CheckpointOverlayCursor<NodeRecord, crate::cow::CowNodeMap>,
    relationships: CheckpointOverlayCursor<RelRecord, crate::cow::CowRelMap>,
    nodes_done: bool,
}

impl BlockPreflight {
    fn advance(&mut self, work: &crate::background::CheckpointWorkContext) -> Result<bool> {
        use crate::checkpoint_block_payload::{
            CHECKPOINT_BLOCK_RECORD_PREFIX_BYTES, MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES,
        };
        let fits = |length: u64| {
            length.saturating_add(CHECKPOINT_BLOCK_RECORD_PREFIX_BYTES as u64)
                <= MAX_CHECKPOINT_BLOCK_PAYLOAD_BYTES
        };
        if !self.nodes_done {
            while let Some(node) = self
                .nodes
                .peek(work)
                .map_err(CanonicalSegmentError::into_checkpoint_read_error)?
            {
                let length = crate::canonical::block_node_payload_len(node, work)
                    .map_err(HawDBError::from_storage_error)?;
                if !fits(length) {
                    return Ok(false);
                }
                self.nodes.accept();
            }
            self.nodes_done = true;
        }
        while let Some(relationship) = self
            .relationships
            .peek(work)
            .map_err(CanonicalSegmentError::into_checkpoint_read_error)?
        {
            let length = crate::canonical::block_relationship_payload_len(relationship, work)
                .map_err(HawDBError::from_storage_error)?;
            if !fits(length) {
                return Ok(false);
            }
            self.relationships.accept();
        }
        Ok(true)
    }
}

pub(super) struct CanonicalPreparationState {
    writer: Option<CanonicalWriter>,
    preflight: Option<BlockPreflight>,
    source_commit_epoch: u64,
    nodes: CheckpointOverlayCursor<NodeRecord, crate::cow::CowNodeMap>,
    relationships: CheckpointOverlayCursor<RelRecord, crate::cow::CowRelMap>,
    phase: u8,
    manifests: Option<(CheckpointCanonicalManifest, PropertySpillManifest)>,
    encoded: Option<crate::background::CheckpointText>,
    metadata: Option<DurableArtifactMetadata>,
    canonical_published: bool,
    property_encoded: Option<String>,
    property_published: bool,
    block_manifest: Option<crate::immutable_object::ObjectReference>,
    generation: u64,
}

impl std::fmt::Debug for CanonicalPreparationState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CanonicalPreparationState")
            .field("generation", &self.generation)
            .field("phase", &self.phase)
            .finish_non_exhaustive()
    }
}

impl CanonicalPreparationState {
    pub(super) fn new(source: &GraphStore, durable: &DurableStore, generation: u64) -> Self {
        let block_mode = source.checkpoint_block_mode == crate::config::CheckpointBlockMode::Block
            || durable.checkpoint_block_manifest.is_some();
        Self {
            writer: None,
            preflight: block_mode.then(|| BlockPreflight {
                nodes: CheckpointOverlayCursor::new(
                    source.canonical_base.as_ref(),
                    &source.nodes,
                    &source.node_tombstones,
                ),
                relationships: CheckpointOverlayCursor::new(
                    source.canonical_base.as_ref(),
                    &source.relationships,
                    &source.relationship_tombstones,
                ),
                nodes_done: false,
            }),
            source_commit_epoch: source.commit_epoch,
            nodes: CheckpointOverlayCursor::new(
                source.canonical_base.as_ref(),
                &source.nodes,
                &source.node_tombstones,
            ),
            relationships: CheckpointOverlayCursor::new(
                source.canonical_base.as_ref(),
                &source.relationships,
                &source.relationship_tombstones,
            ),
            phase: 0,
            manifests: None,
            encoded: None,
            metadata: None,
            canonical_published: false,
            property_encoded: None,
            property_published: false,
            block_manifest: None,
            generation,
        }
    }

    fn create_writer(
        durable: &DurableStore,
        generation: u64,
        source_commit_epoch: u64,
        block_mode: bool,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<CanonicalWriter> {
        let path = durable
            .root_path()
            .join(canonical_artifact_generation_file(generation));
        let spill_path = durable
            .root_path()
            .join(property_spill_artifact_generation_file(generation));
        let spill_tree = PersistentPropertySpillDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                durable.root_path().join(
                    crate::property_spill::property_spill_descriptor_page_file(generation),
                ),
                durable.root_path().join(
                    crate::property_spill::property_spill_descriptor_root_file(generation),
                ),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let writer = if block_mode {
            let object_root = durable
                .branch_runtime
                .as_ref()
                .map(|branch| branch.immutable_store_root().to_path_buf())
                .unwrap_or_else(|| durable.root_path().to_path_buf());
            CanonicalWriter::Block(Box::new(
                BlockPreparation::new(crate::canonical::BlockPreparationOptions {
                    object_root,
                    descriptor_path: path,
                    generation: ManifestGeneration(generation),
                    source_commit_epoch,
                    config: crate::canonical::CanonicalSegmentConfig::default(),
                    spill_path,
                    spill_tree,
                    work: work.clone(),
                })
                .map_err(HawDBError::from_storage_error)?,
            ))
        } else {
            CanonicalWriter::Monolithic(Box::new(CanonicalPreparation::checkpoint(
                &path,
                ManifestGeneration(generation),
                PropertySpillWriteOptions {
                    artifact_path: &spill_path,
                    source_commit_epoch,
                    config: PropertySpillConfig::default(),
                    descriptor_tree: spill_tree,
                },
            )))
        };
        Ok(writer)
    }

    pub(super) fn advance(
        &mut self,
        durable: &DurableStore,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<(DurableArtifactMetadata, DurableArtifactMetadata)> {
        if self.writer.is_none() {
            let block_mode = self
                .preflight
                .as_mut()
                .map(|preflight| preflight.advance(work))
                .transpose()?
                .unwrap_or(false);
            self.writer = Some(Self::create_writer(
                durable,
                self.generation,
                self.source_commit_epoch,
                block_mode,
                work,
            )?);
            self.preflight = None;
        }
        let writer = self.writer.as_mut().expect("created canonical writer");
        if self.phase == 0 {
            while let Some(node) = self
                .nodes
                .peek(work)
                .map_err(CanonicalSegmentError::into_checkpoint_read_error)?
            {
                writer
                    .append_node(node, work)
                    .map_err(HawDBError::from_storage_error)?;
                self.nodes.accept();
            }
            writer
                .finish_nodes(work)
                .map_err(HawDBError::from_storage_error)?;
            self.phase = 1;
        }
        if self.phase == 1 {
            while let Some(relationship) = self
                .relationships
                .peek(work)
                .map_err(CanonicalSegmentError::into_checkpoint_read_error)?
            {
                writer
                    .append_relationship(relationship, work)
                    .map_err(HawDBError::from_storage_error)?;
                self.relationships.accept();
            }
            self.phase = 2;
        }
        // Manifest encoding and publication (#2081 follow-up attribution).
        let _charge = crate::background::CheckpointChargeScope::enter(
            crate::background::CheckpointChargeSource::WriterMetadata,
        );
        if self.manifests.is_none() {
            let (canonical, spill, block) = writer
                .finish(work)
                .map_err(HawDBError::from_storage_error)?;
            self.manifests = Some((canonical, spill));
            self.block_manifest = block;
        }
        let (canonical, property) = self
            .manifests
            .as_ref()
            .expect("completed canonical manifests");
        if self.encoded.is_none() {
            self.encoded = Some(
                canonical
                    .encode_with_work_context(work)
                    .map_err(HawDBError::from_storage_error)?,
            );
        }
        let encoded = self.encoded.as_ref().expect("encoded canonical manifest");
        if self.metadata.is_none() {
            let integrity = work
                .integrity(encoded.as_bytes())
                .map_err(HawDBError::from_storage_error)?;
            self.metadata = Some(DurableArtifactMetadata {
                encoded_len: encoded.len() as u64,
                encoded_checksum: integrity.crc32c.as_u64(),
                encoded_sha256: integrity.sha256,
            });
        }
        if !self.canonical_published {
            durable::artifacts::publish_checkpoint_metadata(
                &durable
                    .root_path()
                    .join(canonical_manifest_generation_file(self.generation)),
                encoded.as_bytes(),
                work,
            )?;
            self.canonical_published = true;
        }
        if self.property_encoded.is_none() {
            self.property_encoded =
                Some(property.encode().map_err(HawDBError::from_storage_error)?);
        }
        let property_encoded = self
            .property_encoded
            .as_ref()
            .expect("encoded property manifest");
        if !self.property_published {
            durable::artifacts::publish_checkpoint_metadata(
                &durable
                    .root_path()
                    .join(property_spill_manifest_generation_file(self.generation)),
                property_encoded.as_bytes(),
                work,
            )?;
            self.property_published = true;
        }
        Ok((
            self.metadata.expect("canonical metadata"),
            DurableArtifactMetadata::for_bytes(property_encoded.as_bytes()),
        ))
    }

    pub(super) fn block_manifest(&self) -> Option<crate::immutable_object::ObjectReference> {
        self.block_manifest
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::background::{CheckpointWorkContext, CheckpointWorkProbe};
    use crate::config::{CheckpointBlockMode, StorageResidencyMode, WalReplayConfig};
    use hawdb_core::{
        RuntimeMemoryController, RuntimeMemoryError, RuntimeMemoryPermit, RuntimeTaskContext,
    };
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    #[derive(Debug)]
    struct RefuseAfter(AtomicUsize);
    #[derive(Debug)]
    struct Memory(u64);
    impl RuntimeMemoryPermit for Memory {
        fn bytes(&self) -> u64 {
            self.0
        }
    }
    impl RuntimeMemoryController for RefuseAfter {
        fn reserve(
            &self,
            bytes: u64,
            _ceiling: u64,
        ) -> std::result::Result<Box<dyn RuntimeMemoryPermit>, RuntimeMemoryError> {
            if self.0.fetch_add(1, Ordering::SeqCst) >= 100 {
                return Err(RuntimeMemoryError::AdmissionDenied {
                    requested_bytes: bytes,
                    available_bytes: 0,
                    retryable: true,
                });
            }
            Ok(Box::new(Memory(bytes)))
        }
    }

    #[test]
    fn block_preflight_resumes_after_cancellation_and_memory_refusal() {
        let path = std::env::temp_dir().join(format!(
            "hawdb-block-preflight-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut catalog = Catalog::default();
        let config = WalReplayConfig {
            checkpoint_block_mode: CheckpointBlockMode::Block,
            residency_mode: StorageResidencyMode::OutOfCore,
            ..WalReplayConfig::default()
        };
        let mut source = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            Default::default(),
            config,
        )
        .unwrap();
        for _ in 0..130 {
            source
                .create_node(
                    &mut catalog,
                    "Document",
                    std::collections::BTreeMap::from([(
                        "body".into(),
                        Value::String("x".repeat(64 * 1024)),
                    )]),
                )
                .unwrap();
        }
        source.checkpoint(&catalog).unwrap();
        drop(source);
        let source = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            Default::default(),
            config,
        )
        .unwrap();
        for memory_refusal in [false, true] {
            let durable = source.durable.as_ref().unwrap();
            let mut state =
                CanonicalPreparationState::new(&source, durable, 999 + u64::from(memory_refusal));
            // Complete an admitted prefix spanning the first segment before
            // denying the next attempt, so both cases exercise retained scan
            // progress as well as an interrupted base-record decode.
            let preflight = state.preflight.as_mut().unwrap();
            for _ in 0..40 {
                let work = CheckpointWorkContext::default();
                let node = preflight.nodes.peek(&work).unwrap().unwrap();
                crate::canonical::block_node_payload_len(node, &work).unwrap();
                preflight.nodes.accept();
            }
            let probe = Arc::new(CheckpointWorkProbe::default());
            probe.cancel_after.store(500, Ordering::SeqCst);
            let work = if memory_refusal {
                CheckpointWorkContext::new(
                    RuntimeTaskContext::default()
                        .with_memory_controller(Arc::new(RefuseAfter(AtomicUsize::new(0)))),
                )
            } else {
                probe.context(hawdb_qos::LocalQosScheduler::new(Default::default()))
            };
            assert!(state.advance(durable, &work).is_err());
            assert!(
                state.writer.is_none(),
                "refusal must occur during preflight"
            );
            let preflight = state.preflight.as_mut().unwrap();
            let next = preflight
                .nodes
                .peek(&CheckpointWorkContext::default())
                .unwrap()
                .unwrap()
                .id;
            assert!(
                next.0 >= 40 && next.0 < 130,
                "scan stopped midway: {next:?}"
            );
            assert!(preflight
                .advance(&CheckpointWorkContext::default())
                .unwrap());
            // The retained cursor is exhausted; a subsequent attempt does not
            // revisit the earlier segments or encode any payload copies.
            let progress = Arc::new(std::sync::atomic::AtomicU64::new(0));
            assert!(preflight
                .advance(&CheckpointWorkContext::default().with_progress_counter(progress.clone()))
                .unwrap());
            assert!(progress.load(Ordering::SeqCst) < 4);
            state
                .advance(durable, &CheckpointWorkContext::default())
                .unwrap();
            let manifest =
                crate::canonical::CanonicalSegmentManifest::decode(state.encoded.as_ref().unwrap())
                    .unwrap();
            assert_eq!(manifest.node_count, 130);
            let objects = crate::immutable_object::ImmutableObjectStore::open(&path).unwrap();
            crate::checkpoint_block_publication::verify_checkpoint_block_generation(
                &objects,
                state.block_manifest().unwrap(),
            )
            .unwrap();
        }
        drop(source);
        std::fs::remove_dir_all(path).unwrap();
    }
}
