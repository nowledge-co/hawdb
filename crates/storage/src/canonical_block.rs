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

//! Canonical node/relationship I/O over checkpoint block generations.
//!
//! This module connects canonical record encoding to the block planner,
//! publication and descriptor reader. Block payloads carry canonical records
//! with values encoded inline; no immutable spill namespace is involved yet.
//! The writer and reader are storage-layer APIs. GraphStore selects the
//! block-backed canonical segment path with `CheckpointBlockMode::Block`;
//! the default layout and spill-dependent checkpoints remain monolithic.

use crate::canonical::{self, CanonicalSegmentError};
use crate::checkpoint_block::{self, CheckpointBlockError, CheckpointBlockKind};
use crate::checkpoint_block_descriptor::{self, CheckpointBlockDescriptorError};
use crate::checkpoint_block_manifest::CheckpointBlockDescriptorReference;
use crate::checkpoint_block_payload::{self, CheckpointBlockPayloadError, CheckpointBlockRecord};
use crate::checkpoint_block_plan::{
    CheckpointBlockPlanConfig, CheckpointBlockPlanError, CheckpointBlockPlanner,
};
use crate::checkpoint_block_publication::{
    self, CheckpointBlockEntries, CheckpointBlockPublicationError,
    PublishedCheckpointBlockGeneration,
};
use crate::checkpoint_block_table::{self, CheckpointBlockTable, CheckpointBlockTableError};
use crate::immutable_object::{ImmutableObjectError, ImmutableObjectStore, ObjectReference};
use crate::{NodeId, NodeRecord, RelId, RelRecord};
use std::fmt::{self, Display, Formatter};

#[derive(Debug)]
pub enum CanonicalBlockError {
    Plan(CheckpointBlockPlanError),
    Publication(CheckpointBlockPublicationError),
    Canonical(CanonicalSegmentError),
    Table(CheckpointBlockTableError),
    Block(CheckpointBlockError),
    Payload(CheckpointBlockPayloadError),
    Descriptor(CheckpointBlockDescriptorError),
    Object(ImmutableObjectError),
    Corrupt(&'static str),
    SpillNamespaceUnsupported,
}

impl Display for CanonicalBlockError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plan(error) => Display::fmt(error, formatter),
            Self::Publication(error) => Display::fmt(error, formatter),
            Self::Canonical(error) => Display::fmt(error, formatter),
            Self::Table(error) => Display::fmt(error, formatter),
            Self::Block(error) => Display::fmt(error, formatter),
            Self::Payload(error) => Display::fmt(error, formatter),
            Self::Descriptor(error) => Display::fmt(error, formatter),
            Self::Object(error) => Display::fmt(error, formatter),
            Self::Corrupt(message) => formatter.write_str(message),
            Self::SpillNamespaceUnsupported => formatter.write_str(
                "canonical block writing encodes values inline and does not accept a spill namespace",
            ),
        }
    }
}

impl std::error::Error for CanonicalBlockError {}

macro_rules! from_error {
    ($variant:ident, $source:ty) => {
        impl From<$source> for CanonicalBlockError {
            fn from(error: $source) -> Self {
                Self::$variant(error)
            }
        }
    };
}

from_error!(Plan, CheckpointBlockPlanError);
from_error!(Publication, CheckpointBlockPublicationError);
from_error!(Canonical, CanonicalSegmentError);
from_error!(Table, CheckpointBlockTableError);
from_error!(Block, CheckpointBlockError);
from_error!(Payload, CheckpointBlockPayloadError);
from_error!(Descriptor, CheckpointBlockDescriptorError);
from_error!(Object, ImmutableObjectError);

/// Writes one canonical block generation. Records are encoded with inline
/// values and must already be ordered by ID; the planner enforces ordering.
pub fn write_generation<N, R>(
    store: &mut ImmutableObjectStore,
    generation: u64,
    source_commit_epoch: u64,
    config: CheckpointBlockPlanConfig,
    nodes: N,
    relationships: R,
) -> Result<PublishedCheckpointBlockGeneration, CanonicalBlockError>
where
    N: IntoIterator<Item = NodeRecord>,
    R: IntoIterator<Item = RelRecord>,
{
    if config.spill_namespace.is_some() {
        return Err(CanonicalBlockError::SpillNamespaceUnsupported);
    }
    let nodes = nodes
        .into_iter()
        .map(|node| {
            canonical::encode_node_payload_for_block(&node).map(|payload| (node.id.0, payload))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let relationships = relationships
        .into_iter()
        .map(|relationship| {
            canonical::encode_relationship_payload_for_block(&relationship)
                .map(|payload| (relationship.id.0, payload))
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut entries = CheckpointBlockEntries::new();
    let node_planner = CheckpointBlockPlanner::new(
        CheckpointBlockKind::CanonicalNodes,
        nodes
            .iter()
            .map(|(key, payload)| CheckpointBlockRecord::new(*key, payload)),
        config,
    )?;
    checkpoint_block_publication::publish_checkpoint_block_plan(store, node_planner, &mut entries)?;
    let relationship_planner = CheckpointBlockPlanner::new(
        CheckpointBlockKind::CanonicalRelationships,
        relationships
            .iter()
            .map(|(key, payload)| CheckpointBlockRecord::new(*key, payload)),
        config,
    )?;
    checkpoint_block_publication::publish_checkpoint_block_plan(
        store,
        relationship_planner,
        &mut entries,
    )?;
    Ok(
        checkpoint_block_publication::publish_checkpoint_block_generation(
            store,
            generation,
            source_commit_epoch,
            entries,
        )?,
    )
}

/// Point and scan reader over one published canonical block generation.
pub struct CanonicalBlockReader<'a> {
    store: &'a ImmutableObjectStore,
    manifest: ObjectReference,
    generation: u64,
    table_reference: ObjectReference,
    table: CheckpointBlockTable,
    descriptors: Vec<CheckpointBlockDescriptorReference>,
}

impl<'a> CanonicalBlockReader<'a> {
    pub fn open(
        store: &'a ImmutableObjectStore,
        manifest: ObjectReference,
    ) -> Result<Self, CanonicalBlockError> {
        let references =
            checkpoint_block_publication::checkpoint_block_generation_references(store, manifest)?;
        let table = checkpoint_block_table::decode(&store.read(references.table())?)?;
        Ok(Self {
            store,
            manifest,
            generation: references.generation(),
            table_reference: references.table(),
            table,
            descriptors: references.descriptors().to_vec(),
        })
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn manifest(&self) -> ObjectReference {
        self.manifest
    }

    pub fn get_node(&self, id: NodeId) -> Result<Option<NodeRecord>, CanonicalBlockError> {
        let Some(bytes) = self.find_block(CheckpointBlockKind::CanonicalNodes, id.0)? else {
            return Ok(None);
        };
        let block = checkpoint_block::decode(&bytes)?;
        if block.header().kind != CheckpointBlockKind::CanonicalNodes {
            return Err(CanonicalBlockError::Corrupt(
                "canonical node block has the wrong kind",
            ));
        }
        let payload = checkpoint_block_payload::CheckpointBlockPayload::decode(
            block.payload(),
            block.header().record_count,
        )?;
        for record in payload.records() {
            if record.key() == id.0 {
                return Ok(Some(canonical::decode_node_payload_from_block(
                    id.0,
                    record.payload(),
                )?));
            }
        }
        Ok(None)
    }

    pub fn get_relationship(&self, id: RelId) -> Result<Option<RelRecord>, CanonicalBlockError> {
        let Some(bytes) = self.find_block(CheckpointBlockKind::CanonicalRelationships, id.0)?
        else {
            return Ok(None);
        };
        let block = checkpoint_block::decode(&bytes)?;
        if block.header().kind != CheckpointBlockKind::CanonicalRelationships {
            return Err(CanonicalBlockError::Corrupt(
                "canonical relationship block has the wrong kind",
            ));
        }
        let payload = checkpoint_block_payload::CheckpointBlockPayload::decode(
            block.payload(),
            block.header().record_count,
        )?;
        for record in payload.records() {
            if record.key() == id.0 {
                return Ok(Some(canonical::decode_relationship_payload_from_block(
                    id.0,
                    record.payload(),
                )?));
            }
        }
        Ok(None)
    }

    pub fn scan_nodes(
        &self,
        mut visit: impl FnMut(NodeRecord) -> Result<(), CanonicalBlockError>,
    ) -> Result<(), CanonicalBlockError> {
        self.scan_kind(CheckpointBlockKind::CanonicalNodes, |key, payload| {
            visit(canonical::decode_node_payload_from_block(key, payload)?)
        })
    }

    pub fn scan_relationships(
        &self,
        mut visit: impl FnMut(RelRecord) -> Result<(), CanonicalBlockError>,
    ) -> Result<(), CanonicalBlockError> {
        self.scan_kind(
            CheckpointBlockKind::CanonicalRelationships,
            |key, payload| {
                visit(canonical::decode_relationship_payload_from_block(
                    key, payload,
                )?)
            },
        )
    }

    fn scan_kind(
        &self,
        kind: CheckpointBlockKind,
        mut visit: impl FnMut(u64, &[u8]) -> Result<(), CanonicalBlockError>,
    ) -> Result<(), CanonicalBlockError> {
        let mut previous = None;
        for entry in self
            .table
            .entries()
            .iter()
            .filter(|entry| entry.kind == kind)
        {
            let bytes = self.store.read(entry.block)?;
            let block = checkpoint_block::decode(&bytes)?;
            if block.header().kind != kind {
                return Err(CanonicalBlockError::Corrupt(
                    "canonical scan block has the wrong kind",
                ));
            }
            let payload = checkpoint_block_payload::CheckpointBlockPayload::decode(
                block.payload(),
                block.header().record_count,
            )?;
            for record in payload.records() {
                if previous.is_some_and(|previous| record.key() <= previous) {
                    return Err(CanonicalBlockError::Corrupt(
                        "canonical block records are not strictly ordered",
                    ));
                }
                previous = Some(record.key());
                visit(record.key(), record.payload())?;
            }
        }
        Ok(())
    }

    fn find_block(
        &self,
        kind: CheckpointBlockKind,
        key: u64,
    ) -> Result<Option<Vec<u8>>, CanonicalBlockError> {
        let Some(descriptor) = self
            .descriptors
            .iter()
            .find(|descriptor| descriptor.kind() == kind)
        else {
            return Ok(None);
        };
        let Some(block) = checkpoint_block_descriptor::find(
            self.store,
            descriptor.reference(),
            self.table_reference,
            kind,
            key,
        )?
        else {
            return Ok(None);
        };
        Ok(Some(self.store.read(block)?))
    }
}

#[cfg(test)]
mod tests;
