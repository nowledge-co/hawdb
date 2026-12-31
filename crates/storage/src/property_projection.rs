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

use crate::background::{CheckpointMemoryCharge, CheckpointWorkContext, CheckpointWorkError};
use crate::canonical::{
    decode_standalone_value, encode_standalone_value, encode_standalone_value_into,
    encoded_standalone_value_len, CanonicalScanControl, CanonicalSegmentError,
};
use crate::file_io::{self as fs, File};
use crate::graph_descriptor_tree::demand::{
    GraphDescriptorTreeDemandReader, GraphDescriptorTreeReadLimits, GraphDescriptorTreeReadReport,
    GraphDescriptorTreeScanControl,
};
use crate::predicate::{comparable_value_ordering, range_bounds_match};
use crate::{
    cache::{
        content_digest, ContentDigest, ManifestGeneration, RepresentationKind, SegmentCache,
        SegmentCacheKey, StoreId,
    },
    durability::durable_replace_file,
    graph_descriptor_page::{GraphDescriptorKind, GraphDescriptorPageError},
    graph_descriptor_tree::{
        GraphDescriptorTreeArtifactMetadata, GraphDescriptorTreeBuildConfig,
        GraphDescriptorTreeBuilder, GraphDescriptorTreeError,
        GraphDescriptorTreeGenerationArtifacts, GraphDescriptorTreePaths,
        GraphDescriptorTreeRootReader, GraphDescriptorTreeWriteOutput, PreparedGraphDescriptorTree,
    },
    scan::{FileSegmentRangeReader, SegmentRangeRead, SegmentReadError, SegmentReadRange},
    NodeId, NodeRecord, RelId, RelRecord,
};
use hawdb_core::{LabelId, RelTypeId, Value};
use hawdb_integrity::{Crc32cHasher, IntegrityHasher, Sha256Digest};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

mod ordered;
pub(crate) use ordered::CompositeOrder;

const ARTIFACT_HEADER_PREFIX: &[u8; 14] = b"HAWDBPROPINDEX";
const ARTIFACT_HEADER: &[u8; 16] = b"HAWDBPROPINDEX01";
const BLOCK_HEADER_PREFIX: &[u8; 6] = b"SKNIDX";
const BLOCK_HEADER: &[u8; 8] = b"SKNIDX01";
const RUN_HEADER_PREFIX: &[u8; 7] = b"SKNIDXR";
const RUN_HEADER: &[u8; 8] = b"SKNIDXR1";
const HEADER_MAGIC_VERSION: u16 = 1;
const MANIFEST_HEADER: &str = "HAWDB_PROPERTY_PROJECTION_MANIFEST_V1";
const ARTIFACT_ID: u64 = 0x534b_5052_4944_5831;
const DESCRIPTOR_ARTIFACT_ID: u64 = 0x534b_5052_4453_4331;
const BLOCK_ID_BASE: u64 = 3 << 60;
const COMPOSITE_PROPERTY_IDENTITY_PREFIX: &str = "hawdb-composite-property-v1";
const DESCRIPTOR_VALUE_MAGIC_PREFIX: &[u8; 7] = b"SKPPDSC";
const DESCRIPTOR_VALUE_MAGIC: &[u8; 8] = b"SKPPDSC1";
const DESCRIPTOR_VALUE_VERSION: u16 = 1;
const DESCRIPTOR_VALUE_HEADER_BYTES: usize = 68;

pub fn property_projection_descriptor_page_file(generation: u64) -> String {
    format!("property-index-descriptors-{generation}.pages.hawdb")
}

pub fn property_projection_descriptor_root_file(generation: u64) -> String {
    format!("property-index-descriptors-{generation}.root.hawdb")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PersistentPropertyProjectionKind {
    Equality,
    Range,
    FullText,
    CompositeEquality,
    RelationshipEquality,
    RelationshipRange,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PersistentPropertyProjectionRecord {
    Node(NodeRecord),
    Relationship(RelRecord),
}

pub(crate) enum CheckpointPropertyProjectionRecord<'a> {
    Node(crate::graph_overlay::CheckpointRecordRef<'a, NodeRecord>),
    Relationship(crate::graph_overlay::CheckpointRecordRef<'a, RelRecord>),
}

pub(crate) trait PropertyProjectionRecord {
    fn node(&self) -> Option<&NodeRecord>;
    fn relationship(&self) -> Option<&RelRecord>;
}
impl PropertyProjectionRecord for PersistentPropertyProjectionRecord {
    fn node(&self) -> Option<&NodeRecord> {
        match self {
            Self::Node(node) => Some(node),
            Self::Relationship(_) => None,
        }
    }
    fn relationship(&self) -> Option<&RelRecord> {
        match self {
            Self::Relationship(rel) => Some(rel),
            Self::Node(_) => None,
        }
    }
}
impl PropertyProjectionRecord for CheckpointPropertyProjectionRecord<'_> {
    fn node(&self) -> Option<&NodeRecord> {
        match self {
            Self::Node(node) => Some(node),
            Self::Relationship(_) => None,
        }
    }
    fn relationship(&self) -> Option<&RelRecord> {
        match self {
            Self::Relationship(rel) => Some(rel),
            Self::Node(_) => None,
        }
    }
}

pub fn persistent_composite_property_identity(
    properties: &[String],
) -> Result<String, PersistentPropertyProjectionError> {
    composite_property_identity(properties, None)
}

pub(crate) fn persistent_composite_property_identity_with_work_context(
    properties: &[String],
    work: &crate::background::CheckpointDecodeContext,
) -> Result<String, PersistentPropertyProjectionError> {
    composite_property_identity(properties, Some(work))
}

fn composite_property_identity(
    properties: &[String],
    work: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<String, PersistentPropertyProjectionError> {
    if properties.len() < 2 {
        return Err(PersistentPropertyProjectionError::Source(
            "persistent composite property projection requires at least two properties".to_string(),
        ));
    }
    let mut capacity = COMPOSITE_PROPERTY_IDENTITY_PREFIX.len();
    for property in properties {
        let unit = work.map(|work| work.start_unit()).transpose()?;
        capacity = property
            .len()
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(1))
            .and_then(|bytes| capacity.checked_add(bytes))
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Source(
                    "persistent composite property identity size overflow".into(),
                )
            })?;
        if let Some(unit) = unit {
            unit.finish();
        }
    }
    let mut identity = if let Some(work) = work {
        work.string_capacity(capacity)?
    } else {
        String::with_capacity(capacity)
    };
    identity.push_str(COMPOSITE_PROPERTY_IDENTITY_PREFIX);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for property in properties {
        identity.push(':');
        for block in property.as_bytes().chunks(32 * 1024) {
            let unit = work.map(|work| work.start_unit()).transpose()?;
            for byte in block {
                identity.push(HEX[(byte >> 4) as usize] as char);
                identity.push(HEX[(byte & 15) as usize] as char);
            }
            if let Some(unit) = unit {
                unit.finish();
            }
        }
    }
    if let Some(work) = work {
        work.checkpoint()?;
    }
    Ok(identity)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PersistentPropertyProjectionDefinition {
    pub label_id: LabelId,
    pub property: String,
    pub kind: PersistentPropertyProjectionKind,
    pub complete: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PersistentPropertyProjectionConfig {
    pub memory_budget_bytes: NonZeroU64,
    pub max_definition_count: NonZeroUsize,
    pub max_definition_bytes: NonZeroU64,
    pub max_spill_bytes: NonZeroU64,
    pub max_spill_runs: NonZeroUsize,
    pub max_merge_fan_in: NonZeroUsize,
    pub target_block_bytes: NonZeroU64,
    pub max_index_key_bytes: NonZeroU64,
    pub max_generated_entries: NonZeroU64,
}

impl Default for PersistentPropertyProjectionConfig {
    fn default() -> Self {
        Self {
            memory_budget_bytes: NonZeroU64::new(32 * 1024 * 1024)
                .expect("default property projection memory budget is non-zero"),
            max_definition_count: NonZeroUsize::new(65_536)
                .expect("default property projection definition limit is non-zero"),
            max_definition_bytes: NonZeroU64::new(8 * 1024 * 1024)
                .expect("default property projection definition byte limit is non-zero"),
            max_spill_bytes: NonZeroU64::new(4 * 1024 * 1024 * 1024 * 1024)
                .expect("default property projection spill budget is non-zero"),
            max_spill_runs: NonZeroUsize::new(4_096)
                .expect("default property projection run budget is non-zero"),
            max_merge_fan_in: NonZeroUsize::new(32)
                .expect("default property projection merge fan-in is non-zero"),
            target_block_bytes: NonZeroU64::new(1024 * 1024)
                .expect("default property projection block size is non-zero"),
            max_index_key_bytes: NonZeroU64::new(4 * 1024)
                .expect("default property projection key limit is non-zero"),
            max_generated_entries: NonZeroU64::new(100_000_000)
                .expect("default property projection fact budget is non-zero"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PersistentPropertyProjectionDescriptorTree {
    paths: GraphDescriptorTreePaths,
    config: GraphDescriptorTreeBuildConfig,
}

impl PersistentPropertyProjectionDescriptorTree {
    pub const fn new(
        paths: GraphDescriptorTreePaths,
        config: GraphDescriptorTreeBuildConfig,
    ) -> Self {
        Self { paths, config }
    }

    fn into_parts(self) -> (GraphDescriptorTreePaths, GraphDescriptorTreeBuildConfig) {
        (self.paths, self.config)
    }
}

#[derive(Debug)]
pub enum PersistentPropertyProjectionError {
    Io(std::io::Error),
    Read(SegmentReadError),
    Canonical(CanonicalSegmentError),
    DescriptorTree(GraphDescriptorTreeError),
    Work(CheckpointWorkError),
    UnsupportedFormat(hawdb_core::StorageFormatError),
    Source(String),
    Corrupt(String),
    MemoryBudgetExceeded {
        required_bytes: u64,
        max_bytes: u64,
    },
    SpillBudgetExceeded {
        required_bytes: u64,
        max_bytes: u64,
    },
    SpillRunBudgetExceeded {
        required_runs: usize,
        max_runs: usize,
    },
    GeneratedEntryBudgetExceeded {
        required_entries: u64,
        max_entries: u64,
    },
    DefinitionCountBudgetExceeded {
        required_definitions: usize,
        max_definitions: usize,
    },
    DefinitionBytesBudgetExceeded {
        required_bytes: u64,
        max_bytes: u64,
    },
    BlockTooLarge {
        block_bytes: u64,
        max_bytes: u64,
    },
}

impl Display for PersistentPropertyProjectionError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => Display::fmt(error, formatter),
            Self::Read(error) => Display::fmt(error, formatter),
            Self::Canonical(error) => Display::fmt(error, formatter),
            Self::DescriptorTree(error) => Display::fmt(error, formatter),
            Self::Work(error) => Display::fmt(error, formatter),
            Self::UnsupportedFormat(error) => Display::fmt(error, formatter),
            Self::Source(message) | Self::Corrupt(message) => formatter.write_str(message),
            Self::MemoryBudgetExceeded {
                required_bytes,
                max_bytes,
            } => write!(
                formatter,
                "property projection build requires {required_bytes} resident bytes, exceeding {max_bytes}"
            ),
            Self::SpillBudgetExceeded {
                required_bytes,
                max_bytes,
            } => write!(
                formatter,
                "property projection build requires {required_bytes} spill bytes, exceeding {max_bytes}"
            ),
            Self::SpillRunBudgetExceeded {
                required_runs,
                max_runs,
            } => write!(
                formatter,
                "property projection build requires {required_runs} spill runs, exceeding {max_runs}"
            ),
            Self::GeneratedEntryBudgetExceeded {
                required_entries,
                max_entries,
            } => write!(
                formatter,
                "property projection build requires {required_entries} generated entries, exceeding {max_entries}"
            ),
            Self::DefinitionCountBudgetExceeded {
                required_definitions,
                max_definitions,
            } => write!(
                formatter,
                "property projection build requires {required_definitions} definitions, exceeding {max_definitions}"
            ),
            Self::DefinitionBytesBudgetExceeded {
                required_bytes,
                max_bytes,
            } => write!(
                formatter,
                "property projection definitions require {required_bytes} resident bytes, exceeding {max_bytes}"
            ),
            Self::BlockTooLarge {
                block_bytes,
                max_bytes,
            } => write!(
                formatter,
                "property projection block uses {block_bytes} bytes, exceeding {max_bytes}"
            ),
        }
    }
}

impl Error for PersistentPropertyProjectionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Read(error) => Some(error),
            Self::Canonical(error) => Some(error),
            Self::DescriptorTree(error) => Some(error),
            Self::Work(error) => Some(error),
            Self::UnsupportedFormat(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for PersistentPropertyProjectionError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<SegmentReadError> for PersistentPropertyProjectionError {
    fn from(error: SegmentReadError) -> Self {
        Self::Read(error)
    }
}

impl From<CanonicalSegmentError> for PersistentPropertyProjectionError {
    fn from(error: CanonicalSegmentError) -> Self {
        Self::Canonical(error)
    }
}

impl From<GraphDescriptorTreeError> for PersistentPropertyProjectionError {
    fn from(error: GraphDescriptorTreeError) -> Self {
        Self::DescriptorTree(error)
    }
}

impl From<CheckpointWorkError> for PersistentPropertyProjectionError {
    fn from(error: CheckpointWorkError) -> Self {
        Self::Work(error)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct PersistentPropertyProjectionDefinitionAdmission {
    max_definitions: usize,
    max_bytes: u64,
    definition_count: usize,
    resident_bytes: u64,
}

impl PersistentPropertyProjectionDefinitionAdmission {
    pub fn new(config: PersistentPropertyProjectionConfig) -> Self {
        Self {
            max_definitions: config.max_definition_count.get(),
            max_bytes: config.max_definition_bytes.get(),
            definition_count: 0,
            resident_bytes: 0,
        }
    }

    pub fn admit(
        &mut self,
        definition: &PersistentPropertyProjectionDefinition,
    ) -> Result<(), PersistentPropertyProjectionError> {
        let required_definitions = self.definition_count.saturating_add(1);
        if required_definitions > self.max_definitions {
            return Err(
                PersistentPropertyProjectionError::DefinitionCountBudgetExceeded {
                    required_definitions,
                    max_definitions: self.max_definitions,
                },
            );
        }
        let definition_bytes = (std::mem::size_of::<PersistentPropertyProjectionDefinition>()
            as u64)
            .saturating_add(definition.property.len() as u64);
        let required_bytes = self.resident_bytes.saturating_add(definition_bytes);
        if required_bytes > self.max_bytes {
            return Err(
                PersistentPropertyProjectionError::DefinitionBytesBudgetExceeded {
                    required_bytes,
                    max_bytes: self.max_bytes,
                },
            );
        }
        self.definition_count = required_definitions;
        self.resident_bytes = required_bytes;
        Ok(())
    }

    pub const fn definition_count(&self) -> usize {
        self.definition_count
    }

    pub const fn resident_bytes(&self) -> u64 {
        self.resident_bytes
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistentPropertyProjectionBlockDescriptor {
    pub block_id: u64,
    pub label_id: LabelId,
    pub property: String,
    pub kind: PersistentPropertyProjectionKind,
    pub min_key: Value,
    pub max_key: Value,
    pub offset: u64,
    pub length: NonZeroU64,
    pub content_digest: ContentDigest,
    pub entry_count: u32,
}

impl PersistentPropertyProjectionBlockDescriptor {
    pub fn descriptor_tree_key(&self) -> Vec<u8> {
        let mut key =
            property_projection_descriptor_prefix(self.kind, self.label_id, &self.property);
        key.extend_from_slice(&self.block_id.to_be_bytes());
        key
    }

    pub fn encode_descriptor_tree_value(
        &self,
    ) -> Result<Vec<u8>, PersistentPropertyProjectionError> {
        let property_len = u32::try_from(self.property.len()).map_err(|_| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor property length exceeds u32".to_string(),
            )
        })?;
        let min_key = encode_standalone_value(&self.min_key)?;
        let max_key = encode_standalone_value(&self.max_key)?;
        let min_key_len = u32::try_from(min_key.len()).map_err(|_| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor minimum key length exceeds u32".to_string(),
            )
        })?;
        let max_key_len = u32::try_from(max_key.len()).map_err(|_| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor maximum key length exceeds u32".to_string(),
            )
        })?;
        let capacity = DESCRIPTOR_VALUE_HEADER_BYTES
            .checked_add(self.property.len())
            .and_then(|bytes| bytes.checked_add(min_key.len()))
            .and_then(|bytes| bytes.checked_add(max_key.len()))
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection descriptor length overflow".to_string(),
                )
            })?;
        let mut encoded = Vec::with_capacity(capacity);
        encoded.extend_from_slice(DESCRIPTOR_VALUE_MAGIC);
        encoded.extend_from_slice(&DESCRIPTOR_VALUE_VERSION.to_le_bytes());
        encoded.extend_from_slice(&0u16.to_le_bytes());
        encoded.extend_from_slice(&self.block_id.to_le_bytes());
        encoded.push(kind_tag(self.kind));
        encoded.extend_from_slice(&[0u8; 3]);
        encoded.extend_from_slice(&self.label_id.0.to_le_bytes());
        encoded.extend_from_slice(&self.entry_count.to_le_bytes());
        encoded.extend_from_slice(&self.offset.to_le_bytes());
        encoded.extend_from_slice(&self.length.get().to_le_bytes());
        encoded.extend_from_slice(&self.content_digest.0.to_le_bytes());
        encoded.extend_from_slice(&property_len.to_le_bytes());
        encoded.extend_from_slice(&min_key_len.to_le_bytes());
        encoded.extend_from_slice(&max_key_len.to_le_bytes());
        encoded.extend_from_slice(self.property.as_bytes());
        encoded.extend_from_slice(&min_key);
        encoded.extend_from_slice(&max_key);
        debug_assert_eq!(encoded.len(), capacity);
        Ok(encoded)
    }

    pub fn decode_descriptor_tree_entry(
        key: &[u8],
        encoded: &[u8],
    ) -> Result<Self, PersistentPropertyProjectionError> {
        if let hawdb_core::VersionedMagic::Newer(found) = hawdb_core::parse_versioned_magic(
            DESCRIPTOR_VALUE_MAGIC_PREFIX,
            1,
            encoded,
            DESCRIPTOR_VALUE_VERSION,
        ) {
            return Err(PersistentPropertyProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::PROPERTY_PROJECTION_FORMAT,
                    found,
                    DESCRIPTOR_VALUE_VERSION,
                ),
            ));
        }
        if encoded.len() < DESCRIPTOR_VALUE_HEADER_BYTES || &encoded[..8] != DESCRIPTOR_VALUE_MAGIC
        {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor has an invalid header or length".to_string(),
            ));
        }
        let version = u16::from_le_bytes(encoded[8..10].try_into().expect("fixed version"));
        let flags = u16::from_le_bytes(encoded[10..12].try_into().expect("fixed flags"));
        if version > DESCRIPTOR_VALUE_VERSION {
            return Err(PersistentPropertyProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::PROPERTY_PROJECTION_FORMAT,
                    version,
                    DESCRIPTOR_VALUE_VERSION,
                ),
            ));
        }
        if version != DESCRIPTOR_VALUE_VERSION || flags != 0 || encoded[21..24] != [0u8; 3] {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "property projection descriptor has unsupported version {version}, flags {flags}, or reserved fields"
            )));
        }
        let property_len =
            u32::from_le_bytes(encoded[56..60].try_into().expect("fixed property length")) as usize;
        let min_key_len = u32::from_le_bytes(
            encoded[60..64]
                .try_into()
                .expect("fixed minimum key length"),
        ) as usize;
        let max_key_len = u32::from_le_bytes(
            encoded[64..68]
                .try_into()
                .expect("fixed maximum key length"),
        ) as usize;
        let property_end = DESCRIPTOR_VALUE_HEADER_BYTES
            .checked_add(property_len)
            .ok_or_else(|| descriptor_length_overflow("property"))?;
        let min_key_end = property_end
            .checked_add(min_key_len)
            .ok_or_else(|| descriptor_length_overflow("minimum key"))?;
        let max_key_end = min_key_end
            .checked_add(max_key_len)
            .ok_or_else(|| descriptor_length_overflow("maximum key"))?;
        if max_key_end != encoded.len() {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor field lengths do not match its encoded length"
                    .to_string(),
            ));
        }
        let property = std::str::from_utf8(&encoded[DESCRIPTOR_VALUE_HEADER_BYTES..property_end])
            .map_err(|error| {
                PersistentPropertyProjectionError::Corrupt(format!(
                    "property projection descriptor property is not UTF-8: {error}"
                ))
            })?
            .to_string();
        let length = NonZeroU64::new(u64::from_le_bytes(
            encoded[40..48].try_into().expect("fixed block length"),
        ))
        .ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor block length is zero".to_string(),
            )
        })?;
        let descriptor = Self {
            block_id: u64::from_le_bytes(encoded[12..20].try_into().expect("fixed block id")),
            kind: kind_from_tag(encoded[20])?,
            label_id: LabelId(u32::from_le_bytes(
                encoded[24..28].try_into().expect("fixed label id"),
            )),
            entry_count: u32::from_le_bytes(encoded[28..32].try_into().expect("fixed entry count")),
            offset: u64::from_le_bytes(encoded[32..40].try_into().expect("fixed offset")),
            length,
            content_digest: ContentDigest(u64::from_le_bytes(
                encoded[48..56].try_into().expect("fixed content digest"),
            )),
            property,
            min_key: decode_standalone_value(&encoded[property_end..min_key_end])?,
            max_key: decode_standalone_value(&encoded[min_key_end..max_key_end])?,
        };
        if descriptor.block_id < BLOCK_ID_BASE
            || descriptor.entry_count == 0
            || descriptor.min_key > descriptor.max_key
            || descriptor.descriptor_tree_key() != key
        {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor identity or bounds are inconsistent".to_string(),
            ));
        }
        if descriptor.kind == PersistentPropertyProjectionKind::CompositeEquality {
            let arity = decode_composite_property_identity(&descriptor.property)?.len();
            if !composite_key_has_arity(&descriptor.min_key, arity)
                || !composite_key_has_arity(&descriptor.max_key, arity)
            {
                return Err(PersistentPropertyProjectionError::Corrupt(
                    "property projection composite descriptor has invalid key arity".to_string(),
                ));
            }
        }
        Ok(descriptor)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistentPropertyProjectionManifest {
    pub generation: ManifestGeneration,
    pub source_commit_epoch: u64,
    pub artifact_id: u64,
    pub artifact_len: u64,
    pub artifact_digest: ContentDigest,
    pub artifact_sha256: Sha256Digest,
    pub entry_count: u64,
    pub block_count: u64,
    pub definitions: Vec<PersistentPropertyProjectionDefinition>,
    pub descriptor_root_artifact: GraphDescriptorTreeArtifactMetadata,
}

impl PersistentPropertyProjectionManifest {
    pub const fn descriptor_generation_artifacts(&self) -> GraphDescriptorTreeGenerationArtifacts {
        GraphDescriptorTreeGenerationArtifacts {
            kind: GraphDescriptorKind::PropertyProjection,
            generation: self.generation.0,
            source_commit_epoch: self.source_commit_epoch,
            root_artifact: self.descriptor_root_artifact,
        }
    }

    pub fn validate(&self) -> Result<(), PersistentPropertyProjectionError> {
        if self.artifact_id != ARTIFACT_ID {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection manifest has an unsupported artifact id".to_string(),
            ));
        }
        if self.artifact_len < ARTIFACT_HEADER.len() as u64 + 8 {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection artifact is shorter than its header".to_string(),
            ));
        }
        if !self
            .definitions
            .windows(2)
            .all(|pair| definition_key(&pair[0]) < definition_key(&pair[1]))
        {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection definitions are not strictly ordered".to_string(),
            ));
        }
        for definition in &self.definitions {
            if definition.kind == PersistentPropertyProjectionKind::CompositeEquality {
                decode_composite_property_identity(&definition.property)?;
            }
        }
        if (self.entry_count == 0) != (self.block_count == 0) {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection entry and block emptiness are inconsistent".to_string(),
            ));
        }
        if self.descriptor_root_artifact.encoded_len == 0 {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor root artifact is empty".to_string(),
            ));
        }
        Ok(())
    }

    pub fn supports(
        &self,
        label_id: LabelId,
        property: &str,
        kind: PersistentPropertyProjectionKind,
    ) -> bool {
        self.definitions
            .binary_search_by(|definition| {
                definition_key(definition).cmp(&(kind, label_id, property))
            })
            .ok()
            .is_some_and(|index| self.definitions[index].complete)
    }

    pub fn supports_composite_equality(&self, label_id: LabelId, properties: &[String]) -> bool {
        persistent_composite_property_identity(properties)
            .ok()
            .is_some_and(|identity| {
                self.supports(
                    label_id,
                    &identity,
                    PersistentPropertyProjectionKind::CompositeEquality,
                )
            })
    }

    pub fn supports_relationship(
        &self,
        rel_type: RelTypeId,
        property: &str,
        kind: PersistentPropertyProjectionKind,
    ) -> bool {
        let label_id = LabelId(rel_type.0);
        match kind {
            PersistentPropertyProjectionKind::RelationshipEquality => {
                self.supports(label_id, property, kind)
            }
            PersistentPropertyProjectionKind::RelationshipRange => {
                self.supports(label_id, property, kind)
                    || self.supports(
                        label_id,
                        property,
                        PersistentPropertyProjectionKind::RelationshipEquality,
                    )
            }
            _ => false,
        }
    }

    pub fn encode(&self) -> Result<String, PersistentPropertyProjectionError> {
        self.validate()?;
        let mut body = format!(
            "{MANIFEST_HEADER}\ngeneration\t{}\nsource_commit_epoch\t{}\nartifact_id\t{}\nartifact_len\t{}\nartifact_digest\t{}\nartifact_sha256\t{}\nentry_count\t{}\nblock_count\t{}\ndescriptor_root_len\t{}\ndescriptor_root_crc32c\t{}\ndescriptor_root_sha256\t{}\n",
            self.generation.0,
            self.source_commit_epoch,
            self.artifact_id,
            self.artifact_len,
            self.artifact_digest.0,
            self.artifact_sha256,
            self.entry_count,
            self.block_count,
            self.descriptor_root_artifact.encoded_len,
            self.descriptor_root_artifact.encoded_crc32c,
            self.descriptor_root_artifact.encoded_sha256
        );
        for definition in &self.definitions {
            body.push_str(&format!(
                "definition\t{}\t{}\t{}\t{}\n",
                kind_tag(definition.kind),
                definition.label_id.0,
                encode_hex(definition.property.as_bytes()),
                u8::from(definition.complete)
            ));
        }
        let checksum = content_digest(body.as_bytes()).0;
        Ok(format!("{body}checksum\t{checksum}\n"))
    }

    pub fn decode(encoded: &str) -> Result<Self, PersistentPropertyProjectionError> {
        let marker = "checksum\t";
        let checksum_offset = encoded.rfind(marker).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection manifest is missing checksum".to_string(),
            )
        })?;
        let body = &encoded[..checksum_offset];
        let checksum_line = encoded[checksum_offset..].trim_end();
        if checksum_line.contains('\n') {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection manifest has data after checksum".to_string(),
            ));
        }
        let expected = parse_u64(
            checksum_line.strip_prefix(marker).unwrap_or_default(),
            "manifest checksum",
        )?;
        let actual = content_digest(body.as_bytes()).0;
        if expected != actual {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "property projection manifest checksum mismatch: expected {expected}, got {actual}"
            )));
        }
        let mut generation = None;
        let mut source_commit_epoch = None;
        let mut artifact_id = None;
        let mut artifact_len = None;
        let mut artifact_digest = None;
        let mut artifact_sha256 = None;
        let mut entry_count = None;
        let mut block_count = None;
        let mut descriptor_root_len = None;
        let mut descriptor_root_crc32c = None;
        let mut descriptor_root_sha256 = None;
        let mut definitions = Vec::new();
        let mut saw_header = false;
        for line in body.lines() {
            if line == MANIFEST_HEADER {
                saw_header = true;
                continue;
            }
            let fields = line.split('\t').collect::<Vec<_>>();
            match fields.as_slice() {
                ["generation", value] => generation = Some(parse_u64(value, "generation")?),
                ["source_commit_epoch", value] => {
                    source_commit_epoch = Some(parse_u64(value, "source commit epoch")?)
                }
                ["artifact_id", value] => artifact_id = Some(parse_u64(value, "artifact id")?),
                ["artifact_len", value] => {
                    artifact_len = Some(parse_u64(value, "artifact length")?)
                }
                ["artifact_digest", value] => {
                    artifact_digest = Some(parse_u64(value, "artifact digest")?)
                }
                ["artifact_sha256", value] => {
                    artifact_sha256 = Some(value.parse().map_err(|error| {
                        PersistentPropertyProjectionError::Corrupt(format!(
                            "invalid artifact SHA-256 digest: {error}"
                        ))
                    })?)
                }
                ["entry_count", value] => entry_count = Some(parse_u64(value, "entry count")?),
                ["block_count", value] => block_count = Some(parse_u64(value, "block count")?),
                ["descriptor_root_len", value] => {
                    descriptor_root_len = Some(parse_u64(value, "descriptor root length")?)
                }
                ["descriptor_root_crc32c", value] => {
                    descriptor_root_crc32c = Some(parse_u32(value, "descriptor root CRC32C")?)
                }
                ["descriptor_root_sha256", value] => {
                    descriptor_root_sha256 = Some(value.parse().map_err(|error| {
                        PersistentPropertyProjectionError::Corrupt(format!(
                            "invalid descriptor root SHA-256 digest: {error}"
                        ))
                    })?)
                }
                ["definition", kind, label, property, complete] => {
                    definitions.push(PersistentPropertyProjectionDefinition {
                        label_id: LabelId(parse_u32(label, "definition label")?),
                        property: decode_utf8_hex(property, "definition property")?,
                        kind: kind_from_tag(parse_u8(kind, "definition kind")?)?,
                        complete: match parse_u8(complete, "definition completeness")? {
                            0 => false,
                            1 => true,
                            value => {
                                return Err(PersistentPropertyProjectionError::Corrupt(format!(
                                    "invalid property projection completeness {value}"
                                )));
                            }
                        },
                    });
                }
                [""] => {}
                _ => {
                    return Err(PersistentPropertyProjectionError::Corrupt(format!(
                        "invalid property projection manifest line: {line}"
                    )));
                }
            }
        }
        if !saw_header {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection manifest has an invalid header".to_string(),
            ));
        }
        let manifest = Self {
            generation: ManifestGeneration(required(generation, "generation")?),
            source_commit_epoch: required(source_commit_epoch, "source commit epoch")?,
            artifact_id: required(artifact_id, "artifact id")?,
            artifact_len: required(artifact_len, "artifact length")?,
            artifact_digest: ContentDigest(required(artifact_digest, "artifact digest")?),
            artifact_sha256: required(artifact_sha256, "artifact SHA-256 digest")?,
            entry_count: required(entry_count, "entry count")?,
            block_count: required(block_count, "block count")?,
            definitions,
            descriptor_root_artifact: GraphDescriptorTreeArtifactMetadata {
                encoded_len: required(descriptor_root_len, "descriptor root length")?,
                encoded_crc32c: required(descriptor_root_crc32c, "descriptor root CRC32C")?,
                encoded_sha256: required(descriptor_root_sha256, "descriptor root SHA-256 digest")?,
            },
        };
        manifest.validate()?;
        Ok(manifest)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PersistentPropertyProjectionBuildReport {
    pub definition_count: usize,
    pub definition_bytes: u64,
    pub input_record_count: u64,
    pub generated_entry_count: u64,
    pub persisted_entry_count: u64,
    pub block_count: u64,
    pub spill_run_count: usize,
    pub spill_bytes: u64,
    pub peak_resident_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct PersistentPropertyProjectionWriteOutput {
    pub manifest: PersistentPropertyProjectionManifest,
    pub report: PersistentPropertyProjectionBuildReport,
    pub descriptor_tree: GraphDescriptorTreeWriteOutput,
}

struct PreparedPropertyProjectionArtifact {
    artifact_len: u64,
    artifact_digest: ContentDigest,
    artifact_sha256: Sha256Digest,
    entry_count: u64,
    block_count: u64,
    definitions: Vec<PersistentPropertyProjectionDefinition>,
    descriptor_tree: PreparedGraphDescriptorTree,
    report: PersistentPropertyProjectionBuildReport,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct EntryKey {
    kind: PersistentPropertyProjectionKind,
    label_id: LabelId,
    property: String,
    value: Value,
    node_id: NodeId,
}

impl EntryKey {
    fn encoded_len(&self) -> Result<u64, PersistentPropertyProjectionError> {
        Ok(1u64
            .saturating_add(4)
            .saturating_add(4)
            .saturating_add(self.property.len() as u64)
            .saturating_add(4)
            .saturating_add(encoded_standalone_value_len(&self.value)?)
            .saturating_add(8))
    }

    fn resident_bytes(&self) -> Result<u64, PersistentPropertyProjectionError> {
        Ok(self
            .encoded_len()?
            .saturating_add(std::mem::size_of::<Self>() as u64))
    }
}

mod definition_plan;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod definition_writer_memory_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod memory_test_support;

pub(crate) struct PersistentPropertyProjectionReuse<'a> {
    pub(crate) previous: &'a PersistentPropertyProjectionReader,
    pub(crate) reusable_definitions: BTreeSet<(PersistentPropertyProjectionKind, LabelId, String)>,
}

pub(crate) struct ResidentPropertyProjectionIndexes<'a> {
    pub(crate) property_index: &'a crate::graph_index::NodePropertyIndex,
    pub(crate) composite_property_index: &'a crate::graph_index::CompositePropertyIndex,
    pub(crate) full_text_property_index: &'a crate::graph_index::FullTextPropertyIndex,
    pub(crate) relationship_property_index: &'a crate::graph_index::RelationshipPropertyIndex,
    pub(crate) input_record_count: u64,
}

struct PreparedReuseDefinitions<'a> {
    previous: &'a PersistentPropertyProjectionReader,
    reusable_indices: BTreeSet<usize>,
    has_non_empty_blocks: bool,
    total_entries: u64,
}

pub struct PersistentPropertyProjectionWriter {
    source_admits: bool,
    config: PersistentPropertyProjectionConfig,
    work: Option<CheckpointWorkContext>,
}

struct TemporaryProjectionArtifact(PathBuf);

impl Drop for TemporaryProjectionArtifact {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

impl PersistentPropertyProjectionWriter {
    pub const fn new(config: PersistentPropertyProjectionConfig) -> Self {
        Self {
            config,
            work: None,
            source_admits: false,
        }
    }

    #[doc(hidden)]
    pub fn with_work_context(mut self, work: CheckpointWorkContext) -> Self {
        self.work = Some(work);
        self
    }

    pub fn write_fallible<N>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        definitions: Vec<PersistentPropertyProjectionDefinition>,
        nodes: N,
        descriptor_tree: PersistentPropertyProjectionDescriptorTree,
    ) -> Result<PersistentPropertyProjectionWriteOutput, PersistentPropertyProjectionError>
    where
        N: IntoIterator<
            Item = Result<PersistentPropertyProjectionRecord, PersistentPropertyProjectionError>,
        >,
    {
        self.write_fallible_inner(
            path,
            generation,
            source_commit_epoch,
            definitions,
            nodes.into_iter().map(|record| record.map(Some)),
            descriptor_tree,
            None,
        )
    }

    #[doc(hidden)]
    pub fn write_fallible_steps<N>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        definitions: Vec<PersistentPropertyProjectionDefinition>,
        nodes: N,
        descriptor_tree: PersistentPropertyProjectionDescriptorTree,
    ) -> Result<PersistentPropertyProjectionWriteOutput, PersistentPropertyProjectionError>
    where
        N: IntoIterator<
            Item = Result<
                Option<PersistentPropertyProjectionRecord>,
                PersistentPropertyProjectionError,
            >,
        >,
    {
        self.write_borrowed_steps(
            path,
            generation,
            source_commit_epoch,
            definitions,
            nodes,
            descriptor_tree,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write_checkpoint_steps_with_reuse<N, T>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        definitions: Vec<PersistentPropertyProjectionDefinition>,
        nodes: N,
        descriptor_tree: PersistentPropertyProjectionDescriptorTree,
        reuse: Option<&PersistentPropertyProjectionReuse<'_>>,
    ) -> Result<PersistentPropertyProjectionWriteOutput, PersistentPropertyProjectionError>
    where
        N: IntoIterator<Item = Result<Option<T>, PersistentPropertyProjectionError>>,
        T: PropertyProjectionRecord,
    {
        let writer = Self {
            config: self.config,
            work: self.work.clone(),
            source_admits: true,
        };
        writer.write_borrowed_steps(
            path,
            generation,
            source_commit_epoch,
            definitions,
            nodes,
            descriptor_tree,
            reuse,
        )
    }

    /// Streams V1 projection blocks directly from already-sorted resident
    /// in-memory graph property indexes, avoiding full node/relationship scans,
    /// in-memory chunk sorts, and external spill runs.
    pub(crate) fn write_from_resident_indexes(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        mut definitions: Vec<PersistentPropertyProjectionDefinition>,
        indexes: ResidentPropertyProjectionIndexes<'_>,
        descriptor_tree: PersistentPropertyProjectionDescriptorTree,
    ) -> Result<PersistentPropertyProjectionWriteOutput, PersistentPropertyProjectionError> {
        use std::ops::Bound;

        let (descriptor_paths, descriptor_config) = descriptor_tree.into_parts();
        let work = self.work.clone().unwrap_or_default();
        self.check_artifacts_absent(path, &descriptor_paths, &work)?;
        let (definition_count, definition_bytes) =
            self.normalize_and_admit_definitions(&mut definitions, &work)?;
        for definition in &mut definitions {
            let unit = work.start_unit()?;
            definition.complete = true;
            unit.finish();
        }
        let tmp_path = path.with_extension("hawdb.tmp");
        let _temporary_artifact = TemporaryProjectionArtifact(tmp_path.clone());
        let inputs = ProjectionBuildInputs {
            generation,
            source_commit_epoch,
            definitions: definitions.clone(),
            definition_count,
            definition_bytes,
            input_records: indexes.input_record_count,
            generated_entries: 0,
            peak_resident_bytes: 0,
            descriptor_paths,
            descriptor_config,
        };
        let (mut artifact, mut metrics) = self.create_artifact_builder(&tmp_path, inputs, &work)?;
        let mut generated_entries = 0u64;
        let max_key_bytes = self.config.max_index_key_bytes.get();
        let max_entries = self.config.max_generated_entries.get();

        let mut push_entry = |artifact: &mut ProjectionArtifactBuilder,
                              kind: PersistentPropertyProjectionKind,
                              label_id: LabelId,
                              property: &str,
                              value: &Value,
                              node_id: NodeId|
         -> Result<(), PersistentPropertyProjectionError> {
            let unit = work.start_unit()?;
            let required_entries = generated_entries.saturating_add(1);
            if required_entries > max_entries {
                return Err(
                    PersistentPropertyProjectionError::GeneratedEntryBudgetExceeded {
                        required_entries,
                        max_entries,
                    },
                );
            }
            generated_entries = required_entries;
            artifact.push_borrowed(kind, label_id, property, value, node_id)?;
            unit.finish();
            Ok(())
        };

        for (def_idx, definition) in definitions.iter().enumerate() {
            work.checkpoint()?;
            match definition.kind {
                PersistentPropertyProjectionKind::Equality
                | PersistentPropertyProjectionKind::Range => {
                    let is_range = definition.kind == PersistentPropertyProjectionKind::Range;
                    let mut upper_prop = String::with_capacity(definition.property.len() + 1);
                    upper_prop.push_str(&definition.property);
                    upper_prop.push('\0');
                    let first = (
                        definition.label_id,
                        Arc::<str>::from(definition.property.as_str()),
                        Value::Null,
                    );
                    let last = (
                        definition.label_id,
                        Arc::<str>::from(upper_prop),
                        Value::Null,
                    );
                    for ((_, _, value), posting) in indexes
                        .property_index
                        .range_bounds(Bound::Included(&first), Bound::Excluded(&last))
                    {
                        if is_range && !is_range_value(value) {
                            continue;
                        }
                        if encoded_standalone_value_len(value)? > max_key_bytes {
                            artifact.mark_definition_incomplete(def_idx);
                            continue;
                        }
                        for node_id in posting.iter_copied() {
                            push_entry(
                                &mut artifact,
                                definition.kind,
                                definition.label_id,
                                &definition.property,
                                value,
                                node_id,
                            )?;
                        }
                    }
                }
                PersistentPropertyProjectionKind::FullText => {
                    let mut upper_prop = String::with_capacity(definition.property.len() + 1);
                    upper_prop.push_str(&definition.property);
                    upper_prop.push('\0');
                    let first = (
                        definition.label_id,
                        Arc::<str>::from(definition.property.as_str()),
                        String::new(),
                    );
                    let last = (
                        definition.label_id,
                        Arc::<str>::from(upper_prop),
                        String::new(),
                    );
                    for ((_, _, token), posting) in indexes
                        .full_text_property_index
                        .range_bounds(Bound::Included(&first), Bound::Excluded(&last))
                    {
                        let value = Value::String(token.clone());
                        for node_id in posting.iter_copied() {
                            push_entry(
                                &mut artifact,
                                definition.kind,
                                definition.label_id,
                                &definition.property,
                                &value,
                                node_id,
                            )?;
                        }
                    }
                }
                PersistentPropertyProjectionKind::CompositeEquality => {
                    let composite_properties =
                        decode_composite_property_identity_inner(&definition.property, None)?;
                    if composite_properties.is_empty() {
                        continue;
                    }
                    let (first, last) = crate::statistics::composite_property_index_schema_bounds(
                        definition.label_id,
                        Arc::from(composite_properties),
                    );
                    for ((_, key), posting) in indexes
                        .composite_property_index
                        .range_bounds(Bound::Included(&first), Bound::Excluded(&last))
                    {
                        let value = Value::List(key.values.clone());
                        if encoded_standalone_value_len(&value)? > max_key_bytes {
                            artifact.mark_definition_incomplete(def_idx);
                            continue;
                        }
                        for node_id in posting.iter_copied() {
                            push_entry(
                                &mut artifact,
                                definition.kind,
                                definition.label_id,
                                &definition.property,
                                &value,
                                node_id,
                            )?;
                        }
                    }
                }
                PersistentPropertyProjectionKind::RelationshipEquality
                | PersistentPropertyProjectionKind::RelationshipRange => {
                    let is_range =
                        definition.kind == PersistentPropertyProjectionKind::RelationshipRange;
                    let rel_type = RelTypeId(definition.label_id.0);
                    let mut upper_prop = String::with_capacity(definition.property.len() + 1);
                    upper_prop.push_str(&definition.property);
                    upper_prop.push('\0');
                    let first = (
                        rel_type,
                        Arc::<str>::from(definition.property.as_str()),
                        Value::Null,
                    );
                    let last = (rel_type, Arc::<str>::from(upper_prop), Value::Null);
                    for ((_, _, value), posting) in indexes
                        .relationship_property_index
                        .range_bounds(Bound::Included(&first), Bound::Excluded(&last))
                    {
                        if is_range && !is_range_value(value) {
                            continue;
                        }
                        if encoded_standalone_value_len(value)? > max_key_bytes {
                            artifact.mark_definition_incomplete(def_idx);
                            continue;
                        }
                        for rel_id in posting.iter_copied() {
                            push_entry(
                                &mut artifact,
                                definition.kind,
                                definition.label_id,
                                &definition.property,
                                value,
                                NodeId(rel_id.0),
                            )?;
                        }
                    }
                }
            }
        }
        metrics.generated_entries = generated_entries;
        let runs = ProjectionSpillRuns::new(path, generation, self.config, work.clone());
        let mut prepared = artifact.finish()?;
        prepared.report = metrics.into_report(&prepared, &runs);
        self.publish_prepared_artifact(
            path,
            &tmp_path,
            generation,
            source_commit_epoch,
            prepared,
            &work,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn write_borrowed_steps<N, T>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        definitions: Vec<PersistentPropertyProjectionDefinition>,
        nodes: N,
        descriptor_tree: PersistentPropertyProjectionDescriptorTree,
        reuse: Option<&PersistentPropertyProjectionReuse<'_>>,
    ) -> Result<PersistentPropertyProjectionWriteOutput, PersistentPropertyProjectionError>
    where
        N: IntoIterator<Item = Result<Option<T>, PersistentPropertyProjectionError>>,
        T: PropertyProjectionRecord,
    {
        self.write_fallible_inner(
            path,
            generation,
            source_commit_epoch,
            definitions,
            nodes,
            descriptor_tree,
            reuse,
        )
    }

    fn check_artifacts_absent(
        &self,
        path: &Path,
        descriptor_paths: &GraphDescriptorTreePaths,
        work: &CheckpointWorkContext,
    ) -> Result<(), PersistentPropertyProjectionError> {
        let unit = work.start_unit()?;
        let _wave = work.io_wave()?;
        for artifact in [
            path,
            &descriptor_paths.page_artifact,
            &descriptor_paths.root_manifest,
        ] {
            if artifact.exists() {
                return Err(PersistentPropertyProjectionError::Io(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!(
                        "immutable property projection artifact {} already exists",
                        artifact.display()
                    ),
                )));
            }
        }
        unit.finish();
        Ok(())
    }

    fn normalize_and_admit_definitions(
        &self,
        definitions: &mut Vec<PersistentPropertyProjectionDefinition>,
        work: &CheckpointWorkContext,
    ) -> Result<(usize, u64), PersistentPropertyProjectionError> {
        if self.work.is_some() {
            // Bound the controlled sort before starting it. Automatic callers
            // already validate these definitions while collecting them.
            let mut input_admission =
                PersistentPropertyProjectionDefinitionAdmission::new(self.config);
            for definition in definitions.iter() {
                let unit = work.start_unit()?;
                input_admission.admit(definition)?;
                unit.finish();
            }
        }
        {
            let unit = work.start_unit()?;
            // Equal definitions are deduplicated and completeness is reset
            // below. Their input order is immaterial; an in-place sort avoids
            // allocating scratch space for stable sorting.
            definitions
                .sort_unstable_by(|left, right| definition_key(left).cmp(&definition_key(right)));
            definitions.dedup_by(|left, right| {
                left.label_id == right.label_id
                    && left.property == right.property
                    && left.kind == right.kind
            });
            unit.finish();
        }
        let mut definition_admission =
            PersistentPropertyProjectionDefinitionAdmission::new(self.config);
        for definition in definitions.iter() {
            let unit = work.start_unit()?;
            definition_admission.admit(definition)?;
            unit.finish();
        }
        Ok((
            definition_admission.definition_count(),
            definition_admission.resident_bytes(),
        ))
    }

    fn publish_prepared_artifact(
        &self,
        path: &Path,
        tmp_path: &Path,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        prepared: PreparedPropertyProjectionArtifact,
        work: &CheckpointWorkContext,
    ) -> Result<PersistentPropertyProjectionWriteOutput, PersistentPropertyProjectionError> {
        {
            let unit = work.start_unit()?;
            let _wave = work.io_wave()?;
            durable_replace_file(tmp_path, path)?;
            unit.finish();
        }
        let descriptor_tree = prepared.descriptor_tree.publish()?;
        if descriptor_tree.root.kind != GraphDescriptorKind::PropertyProjection
            || descriptor_tree.root.generation != generation.0
            || descriptor_tree.root.source_commit_epoch != source_commit_epoch
            || descriptor_tree.root.descriptor_count != prepared.block_count
        {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor root identity is inconsistent".to_string(),
            ));
        }
        let manifest = PersistentPropertyProjectionManifest {
            generation,
            source_commit_epoch,
            artifact_id: ARTIFACT_ID,
            artifact_len: prepared.artifact_len,
            artifact_digest: prepared.artifact_digest,
            artifact_sha256: prepared.artifact_sha256,
            entry_count: prepared.entry_count,
            block_count: prepared.block_count,
            definitions: prepared.definitions,
            descriptor_root_artifact: descriptor_tree.root_artifact,
        };
        let unit = work.start_unit()?;
        manifest.validate()?;
        unit.finish();
        Ok(PersistentPropertyProjectionWriteOutput {
            manifest,
            report: prepared.report,
            descriptor_tree,
        })
    }

    fn prepare_reuse_definitions<'a>(
        &self,
        definitions: &[PersistentPropertyProjectionDefinition],
        reuse: &'a PersistentPropertyProjectionReuse<'a>,
        work: &CheckpointWorkContext,
    ) -> Result<Option<PreparedReuseDefinitions<'a>>, PersistentPropertyProjectionError> {
        if reuse.reusable_definitions.is_empty() || reuse.previous.is_poisoned() {
            return Ok(None);
        }
        let max_entries = self.config.max_generated_entries.get();
        let max_key_bytes = self.config.max_index_key_bytes.get();
        let mut reusable_indices = BTreeSet::new();
        let mut has_non_empty_blocks = false;
        let mut total_entries = 0u64;
        let mut prev_file: Option<File> = None;
        for (def_idx, definition) in definitions.iter().enumerate() {
            let unit = work.start_unit()?;
            let key = (
                definition.kind,
                definition.label_id,
                definition.property.clone(),
            );
            let eligible = reuse.reusable_definitions.contains(&key)
                && reuse.previous.manifest().supports(
                    definition.label_id,
                    &definition.property,
                    definition.kind,
                );
            unit.finish();
            if !eligible {
                continue;
            }
            let header_bytes = 8u64
                .saturating_add(8)
                .saturating_add(8)
                .saturating_add(1)
                .saturating_add(4)
                .saturating_add(4)
                .saturating_add(definition.property.len() as u64)
                .saturating_add(4);
            let hard_max = self.config.target_block_bytes.get().max(
                max_key_bytes
                    .saturating_add(header_bytes)
                    .saturating_add(16),
            );
            let prefix = property_projection_descriptor_prefix(
                definition.kind,
                definition.label_id,
                &definition.property,
            );
            let mut compatible = true;
            let mut def_has_blocks = false;
            let mut running_entries = total_entries;
            let mut scan_error = None;
            let scan_result = reuse.previous.descriptor_reader.scan_prefix(
                &prefix,
                GraphDescriptorTreeReadLimits::default(),
                |entry_key, entry_value| {
                    let step = (|| -> Result<
                        GraphDescriptorTreeScanControl,
                        PersistentPropertyProjectionError,
                    > {
                        let unit = work.start_unit()?;
                        let block =
                            PersistentPropertyProjectionBlockDescriptor::decode_descriptor_tree_entry(
                                entry_key,
                                entry_value,
                            )?;
                        if block.length.get() < 24
                            || block.length.get() > hard_max
                            || encoded_standalone_value_len(&block.min_key)? > max_key_bytes
                            || encoded_standalone_value_len(&block.max_key)? > max_key_bytes
                        {
                            compatible = false;
                            unit.finish();
                            return Ok(GraphDescriptorTreeScanControl::Stop);
                        }
                        let max_possible_key_len = block
                            .length
                            .get()
                            .saturating_sub(header_bytes)
                            .saturating_sub(u64::from(block.entry_count).saturating_mul(12));
                        if block.entry_count > 2
                            && max_possible_key_len > max_key_bytes
                            && !reuse_block_keys_within_limit(
                                &mut prev_file,
                                reuse.previous,
                                &block,
                                header_bytes,
                                max_key_bytes,
                                work,
                            )?
                        {
                            compatible = false;
                            unit.finish();
                            return Ok(GraphDescriptorTreeScanControl::Stop);
                        }
                        let required_entries =
                            running_entries.saturating_add(u64::from(block.entry_count));
                        if required_entries > max_entries {
                            unit.finish();
                            return Err(
                                PersistentPropertyProjectionError::GeneratedEntryBudgetExceeded {
                                    required_entries,
                                    max_entries,
                                },
                            );
                        }
                        running_entries = required_entries;
                        def_has_blocks = true;
                        unit.finish();
                        Ok(GraphDescriptorTreeScanControl::Continue)
                    })();
                    match step {
                        Ok(control) => Ok(control),
                        Err(error) => {
                            scan_error = Some(error);
                            Ok(GraphDescriptorTreeScanControl::Stop)
                        }
                    }
                },
            );
            if let Some(error) = scan_error {
                return Err(error);
            }
            match scan_result {
                Ok(_) => {}
                Err(GraphDescriptorTreeError::Admission(_)) => {
                    compatible = false;
                }
                Err(error) => return Err(error.into()),
            }
            if compatible {
                total_entries = running_entries;
                has_non_empty_blocks |= def_has_blocks;
                reusable_indices.insert(def_idx);
            }
        }
        if reusable_indices.is_empty() {
            Ok(None)
        } else {
            Ok(Some(PreparedReuseDefinitions {
                previous: reuse.previous,
                reusable_indices,
                has_non_empty_blocks,
                total_entries,
            }))
        }
    }
}

fn reuse_block_keys_within_limit(
    prev_file: &mut Option<File>,
    previous: &PersistentPropertyProjectionReader,
    block: &PersistentPropertyProjectionBlockDescriptor,
    header_bytes: u64,
    max_key_bytes: u64,
    work: &CheckpointWorkContext,
) -> Result<bool, PersistentPropertyProjectionError> {
    if prev_file.is_none() {
        *prev_file = Some(File::open(&previous.path)?);
    }
    let file = prev_file.as_mut().expect("previous projection file opened");
    let encoded = {
        let _wave = work.io_wave()?;
        read_projection_block_uncached(file, block, previous.max_block_bytes)?
    };
    let mut cursor = usize::try_from(header_bytes).map_err(|_| {
        PersistentPropertyProjectionError::Corrupt(
            "property projection block header size overflows usize".to_string(),
        )
    })?;
    if cursor > encoded.len() {
        return Ok(false);
    }
    for _ in 0..block.entry_count {
        let Some(len_end) = cursor.checked_add(4) else {
            return Ok(false);
        };
        if len_end > encoded.len() {
            return Ok(false);
        }
        let value_len = u64::from(u32::from_le_bytes(
            encoded[cursor..len_end].try_into().expect("u32"),
        ));
        if value_len > max_key_bytes {
            return Ok(false);
        }
        let Some(next) = usize::try_from(value_len)
            .ok()
            .and_then(|len| len_end.checked_add(len))
            .and_then(|end| end.checked_add(8))
        else {
            return Ok(false);
        };
        if next > encoded.len() {
            return Ok(false);
        }
        cursor = next;
    }
    Ok(cursor == encoded.len())
}

impl PersistentPropertyProjectionWriter {
    #[allow(clippy::too_many_arguments)]
    fn write_fallible_inner<N, T>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        mut definitions: Vec<PersistentPropertyProjectionDefinition>,
        nodes: N,
        descriptor_tree: PersistentPropertyProjectionDescriptorTree,
        reuse: Option<&PersistentPropertyProjectionReuse<'_>>,
    ) -> Result<PersistentPropertyProjectionWriteOutput, PersistentPropertyProjectionError>
    where
        N: IntoIterator<Item = Result<Option<T>, PersistentPropertyProjectionError>>,
        T: PropertyProjectionRecord,
    {
        let (descriptor_paths, descriptor_config) = descriptor_tree.into_parts();
        let work = self.work.clone().unwrap_or_default();
        self.check_artifacts_absent(path, &descriptor_paths, &work)?;
        let (definition_count, definition_bytes) =
            self.normalize_and_admit_definitions(&mut definitions, &work)?;
        let prepared_reuse = match reuse {
            Some(reuse) => self.prepare_reuse_definitions(&definitions, reuse, &work)?,
            None => None,
        };
        let skip_indices: BTreeSet<usize> = prepared_reuse
            .as_ref()
            .map(|prepared| prepared.reusable_indices.clone())
            .unwrap_or_default();
        let all_definitions_reused =
            !definitions.is_empty() && skip_indices.len() == definitions.len();
        let by_subject = definition_plan::prepare_filtered(&definitions, &skip_indices, &work)?;
        for definition in &mut definitions {
            let unit = work.start_unit()?;
            definition.complete = true;
            unit.finish();
        }
        let mut runs = ProjectionSpillRuns::new(path, generation, self.config, work.clone());
        let mut chunk = ProjectionChunk::new(
            &work,
            usize::try_from(self.config.memory_budget_bytes.get()).unwrap_or(usize::MAX),
        );
        let mut generated_entries = prepared_reuse
            .as_ref()
            .map_or(0u64, |prepared| prepared.total_entries);
        let mut input_records = 0u64;
        let mut peak_resident_bytes = 0u64;
        if !all_definitions_reused {
            let mut records = nodes.into_iter();
            loop {
                let (record, unit) = work.next_input(&mut records, self.source_admits)?;
                let Some(record) = record else {
                    unit.finish();
                    break;
                };
                let Some(record) = record? else {
                    unit.finish();
                    continue;
                };
                work.checkpoint()?;
                input_records = input_records.saturating_add(1);
                let (labels, rel_type, properties, entity_id) = if let Some(node) = record.node() {
                    (
                        Some(&node.labels),
                        None,
                        &node.properties,
                        NodeId(node.id.0),
                    )
                } else {
                    let relationship = record
                        .relationship()
                        .expect("projection record has one kind");
                    (
                        None,
                        Some(relationship.rel_type),
                        &relationship.properties,
                        NodeId(relationship.id.0),
                    )
                };
                let subjects = labels
                    .into_iter()
                    .flatten()
                    .copied()
                    .map(ProjectionSubject::Node)
                    .chain(rel_type.into_iter().map(ProjectionSubject::Relationship));
                unit.finish();
                for subject in subjects {
                    work.checkpoint()?;
                    let Some(indexes) = by_subject.get(&subject) else {
                        continue;
                    };
                    for prepared in indexes {
                        let unit = work.start_unit()?;
                        let definition_index = prepared.definition_index;
                        let definition = &definitions[definition_index];
                        unit.finish();
                        match definition.kind {
                            PersistentPropertyProjectionKind::Equality
                            | PersistentPropertyProjectionKind::RelationshipEquality => {
                                let Some(value) = properties.get(&definition.property) else {
                                    continue;
                                };
                                let unit = work.start_unit()?;
                                if encoded_standalone_value_len(value)?
                                    > self.config.max_index_key_bytes.get()
                                {
                                    definitions[definition_index].complete = false;
                                    unit.finish();
                                    continue;
                                }
                                self.emit(
                                    EntryKey {
                                        kind: definition.kind,
                                        label_id: definition.label_id,
                                        property: definition.property.clone(),
                                        value: value.clone(),
                                        node_id: entity_id,
                                    },
                                    &mut runs,
                                    &mut chunk,
                                    &mut generated_entries,
                                    &mut peak_resident_bytes,
                                )?;
                                unit.finish();
                            }
                            PersistentPropertyProjectionKind::Range
                            | PersistentPropertyProjectionKind::RelationshipRange => {
                                let Some(value) = properties.get(&definition.property) else {
                                    continue;
                                };
                                if !is_range_value(value) {
                                    continue;
                                }
                                let unit = work.start_unit()?;
                                if encoded_standalone_value_len(value)?
                                    > self.config.max_index_key_bytes.get()
                                {
                                    definitions[definition_index].complete = false;
                                    unit.finish();
                                    continue;
                                }
                                self.emit(
                                    EntryKey {
                                        kind: definition.kind,
                                        label_id: definition.label_id,
                                        property: definition.property.clone(),
                                        value: value.clone(),
                                        node_id: entity_id,
                                    },
                                    &mut runs,
                                    &mut chunk,
                                    &mut generated_entries,
                                    &mut peak_resident_bytes,
                                )?;
                                unit.finish();
                            }
                            PersistentPropertyProjectionKind::FullText => {
                                let Some(value) = properties.get(&definition.property) else {
                                    continue;
                                };
                                let Value::String(value) = value else {
                                    continue;
                                };
                                let mut tokens = full_text_tokens_streaming(value);
                                loop {
                                    let unit = work.start_unit()?;
                                    let Some(token) = tokens.next() else {
                                        unit.finish();
                                        break;
                                    };
                                    self.emit(
                                        EntryKey {
                                            kind: definition.kind,
                                            label_id: definition.label_id,
                                            property: definition.property.clone(),
                                            value: Value::String(token),
                                            node_id: entity_id,
                                        },
                                        &mut runs,
                                        &mut chunk,
                                        &mut generated_entries,
                                        &mut peak_resident_bytes,
                                    )?;
                                    unit.finish();
                                }
                            }
                            PersistentPropertyProjectionKind::CompositeEquality => {
                                let unit = work.start_unit()?;
                                let ProjectionValueSource::Composite(composite_properties) =
                                    &prepared.value_source
                                else {
                                    return Err(PersistentPropertyProjectionError::Corrupt(
                                        "composite property projection has a scalar value source"
                                            .to_string(),
                                    ));
                                };
                                let Some(values) = composite_properties
                                    .iter()
                                    .map(|property| properties.get(property).cloned())
                                    .collect::<Option<Vec<_>>>()
                                else {
                                    unit.finish();
                                    continue;
                                };
                                let value = Value::List(values);
                                if encoded_standalone_value_len(&value)?
                                    > self.config.max_index_key_bytes.get()
                                {
                                    definitions[definition_index].complete = false;
                                    unit.finish();
                                    continue;
                                }
                                self.emit(
                                    EntryKey {
                                        kind: definition.kind,
                                        label_id: definition.label_id,
                                        property: definition.property.clone(),
                                        value,
                                        node_id: entity_id,
                                    },
                                    &mut runs,
                                    &mut chunk,
                                    &mut generated_entries,
                                    &mut peak_resident_bytes,
                                )?;
                                unit.finish();
                            }
                        }
                    }
                }
            }
        }
        let tmp_path = path.with_extension("hawdb.tmp");
        let _temporary_artifact = TemporaryProjectionArtifact(tmp_path.clone());
        let inputs = ProjectionBuildInputs {
            generation,
            source_commit_epoch,
            definitions,
            definition_count,
            definition_bytes,
            input_records,
            generated_entries,
            peak_resident_bytes,
            descriptor_paths,
            descriptor_config,
        };
        let prepared = if runs.paths.is_empty() {
            // Everything fit in memory without spilling: sort and deduplicate
            // in-place and write blocks directly without temp run I/O (#2204).
            let prepared = self.write_in_memory_chunk(
                &tmp_path,
                inputs,
                &mut chunk.entries,
                &runs,
                prepared_reuse.as_ref(),
            )?;
            drop(chunk);
            prepared
        } else {
            if !chunk.entries.is_empty() {
                runs.spill(&mut chunk.entries)?;
            }
            drop(chunk);
            runs.compact()?;
            self.merge_runs(&tmp_path, inputs, &runs, prepared_reuse.as_ref())?
        };
        self.publish_prepared_artifact(
            path,
            &tmp_path,
            generation,
            source_commit_epoch,
            prepared,
            &work,
        )
    }

    fn emit(
        &self,
        entry: EntryKey,
        runs: &mut ProjectionSpillRuns,
        chunk: &mut ProjectionChunk,
        generated_entries: &mut u64,
        peak_resident_bytes: &mut u64,
    ) -> Result<(), PersistentPropertyProjectionError> {
        let unit = runs.work.start_unit()?;
        let required_entries = generated_entries.saturating_add(1);
        if required_entries > self.config.max_generated_entries.get() {
            return Err(
                PersistentPropertyProjectionError::GeneratedEntryBudgetExceeded {
                    required_entries,
                    max_entries: self.config.max_generated_entries.get(),
                },
            );
        }
        let entry_bytes = entry.resident_bytes()?;
        if entry_bytes > self.config.memory_budget_bytes.get() {
            return Err(PersistentPropertyProjectionError::MemoryBudgetExceeded {
                required_bytes: entry_bytes,
                max_bytes: self.config.memory_budget_bytes.get(),
            });
        }
        if !chunk.entries.is_empty()
            && chunk.bytes.saturating_add(entry_bytes) > self.config.memory_budget_bytes.get()
        {
            runs.spill(&mut chunk.entries)?;
            chunk.bytes = 0;
        }
        let next_chunk_bytes = chunk.bytes.saturating_add(entry_bytes);
        let next_len = chunk.entries.len().saturating_add(1);
        let next_cap = if next_len <= chunk.entries.capacity() {
            chunk.entries.capacity()
        } else {
            next_len.max(chunk.entries.capacity().saturating_mul(2))
        };
        let extra_cap_bytes = next_cap
            .saturating_sub(next_len)
            .saturating_mul(std::mem::size_of::<EntryKey>());
        chunk.memory.charge_to(
            usize::try_from(next_chunk_bytes)
                .unwrap_or(usize::MAX)
                .saturating_add(extra_cap_bytes),
        )?;
        chunk.bytes = next_chunk_bytes;
        *peak_resident_bytes = (*peak_resident_bytes).max(chunk.bytes);
        *generated_entries = required_entries;
        chunk.entries.push(entry);
        unit.finish();
        Ok(())
    }

    fn create_artifact_builder(
        &self,
        path: &Path,
        inputs: ProjectionBuildInputs,
        work: &CheckpointWorkContext,
    ) -> Result<
        (ProjectionArtifactBuilder, ProjectionBuildMetrics),
        PersistentPropertyProjectionError,
    > {
        let ProjectionBuildInputs {
            generation,
            source_commit_epoch,
            definitions,
            definition_count,
            definition_bytes,
            input_records,
            generated_entries,
            peak_resident_bytes,
            descriptor_paths,
            descriptor_config,
        } = inputs;
        let file = {
            let unit = work.start_unit()?;
            let _wave = work.io_wave()?;
            let file = File::create(path)?;
            unit.finish();
            file
        };
        let descriptor_tree = GraphDescriptorTreeBuilder::create_with_work_context(
            descriptor_paths,
            GraphDescriptorKind::PropertyProjection,
            generation.0,
            source_commit_epoch,
            DESCRIPTOR_ARTIFACT_ID,
            descriptor_config,
            work.clone(),
        )?;
        let builder = ProjectionArtifactBuilder::new(
            file,
            generation,
            definitions,
            self.config,
            descriptor_tree,
            work.clone(),
        )?;
        Ok((
            builder,
            ProjectionBuildMetrics {
                definition_count,
                definition_bytes,
                input_records,
                generated_entries,
                peak_resident_bytes,
            },
        ))
    }

    fn write_in_memory_chunk(
        &self,
        path: &Path,
        inputs: ProjectionBuildInputs,
        chunk: &mut Vec<EntryKey>,
        runs: &ProjectionSpillRuns,
        reuse: Option<&PreparedReuseDefinitions<'_>>,
    ) -> Result<PreparedPropertyProjectionArtifact, PersistentPropertyProjectionError> {
        let work = &runs.work;
        if !chunk.is_empty() {
            let unit = work.start_unit()?;
            chunk.sort_unstable();
            chunk.dedup();
            unit.finish();
        }
        let definitions = inputs.definitions.clone();
        let (mut artifact, metrics) = self.create_artifact_builder(path, inputs, work)?;
        emit_sorted_entries_with_reuse(
            &mut artifact,
            &definitions,
            chunk.drain(..).map(Ok),
            reuse,
            work,
        )?;
        let mut prepared = artifact.finish()?;
        prepared.report = metrics.into_report(&prepared, runs);
        Ok(prepared)
    }

    fn merge_runs(
        &self,
        path: &Path,
        inputs: ProjectionBuildInputs,
        runs: &ProjectionSpillRuns,
        reuse: Option<&PreparedReuseDefinitions<'_>>,
    ) -> Result<PreparedPropertyProjectionArtifact, PersistentPropertyProjectionError> {
        let work = &runs.work;
        let mut merge_memory = CheckpointMemoryCharge::new(
            work,
            usize::try_from(self.config.memory_budget_bytes.get()).unwrap_or(usize::MAX),
        );
        let merge_bytes = runs
            .paths
            .len()
            .saturating_mul(8 * 1024 + std::mem::size_of::<Reverse<(EntryKey, usize)>>());
        merge_memory.charge_to(merge_bytes)?;
        let mut readers = runs
            .paths
            .iter()
            .map(|path| {
                let unit = work.start_unit()?;
                let _wave = work.io_wave()?;
                let reader = ProjectionRunReader::open(path, self.config.max_index_key_bytes)?;
                unit.finish();
                Ok::<_, PersistentPropertyProjectionError>(reader)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut heap = BinaryHeap::with_capacity(readers.len());
        for (index, reader) in readers.iter_mut().enumerate() {
            let unit = work.start_unit()?;
            let _wave = work.io_wave()?;
            if let Some(key) = reader.next_key()? {
                heap.push(Reverse((key, index)));
            }
            unit.finish();
        }
        let definitions = inputs.definitions.clone();
        let (mut artifact, metrics) = self.create_artifact_builder(path, inputs, work)?;
        let mut previous: Option<EntryKey> = None;
        let merged_iter = std::iter::from_fn(|| {
            while let Some(Reverse((key, run_index))) = heap.pop() {
                let next = {
                    let _wave = match work.io_wave() {
                        Ok(wave) => wave,
                        Err(error) => {
                            return Some(Err(PersistentPropertyProjectionError::Work(error)))
                        }
                    };
                    match readers[run_index].next_key() {
                        Ok(next) => next,
                        Err(error) => return Some(Err(error)),
                    }
                };
                if let Some(next) = next {
                    heap.push(Reverse((next, run_index)));
                }
                if record_unique_entry_key(&mut previous, &key) {
                    return Some(Ok(key));
                }
            }
            None
        });
        emit_sorted_entries_with_reuse(&mut artifact, &definitions, merged_iter, reuse, work)?;
        let mut prepared = artifact.finish()?;
        prepared.report = metrics.into_report(&prepared, runs);
        Ok(prepared)
    }
}

fn clone_value_into(dst: &mut Value, src: &Value) {
    match (dst, src) {
        (Value::String(dst), Value::String(src)) => dst.clone_from(src),
        (Value::Binary(dst), Value::Binary(src)) => dst.clone_from(src),
        (Value::List(dst), Value::List(src)) => {
            let shared = dst.len().min(src.len());
            for (d, s) in dst[..shared].iter_mut().zip(&src[..shared]) {
                clone_value_into(d, s);
            }
            if src.len() > shared {
                dst.extend(src[shared..].iter().cloned());
            } else {
                dst.truncate(shared);
            }
        }
        (dst, src) => *dst = src.clone(),
    }
}

fn clone_entry_key_into(dst: &mut EntryKey, src: &EntryKey) {
    dst.kind = src.kind;
    dst.label_id = src.label_id;
    dst.property.clone_from(&src.property);
    clone_value_into(&mut dst.value, &src.value);
    dst.node_id = src.node_id;
}

fn record_unique_entry_key(previous: &mut Option<EntryKey>, key: &EntryKey) -> bool {
    if previous.as_ref() == Some(key) {
        return false;
    }
    if let Some(prev) = previous.as_mut() {
        clone_entry_key_into(prev, key);
    } else {
        *previous = Some(key.clone());
    }
    true
}

fn emit_sorted_entries_with_reuse<I>(
    artifact: &mut ProjectionArtifactBuilder,
    definitions: &[PersistentPropertyProjectionDefinition],
    mut sorted_entries: I,
    reuse: Option<&PreparedReuseDefinitions<'_>>,
    work: &CheckpointWorkContext,
) -> Result<(), PersistentPropertyProjectionError>
where
    I: Iterator<Item = Result<EntryKey, PersistentPropertyProjectionError>>,
{
    let mut prev_file = match reuse {
        Some(reuse) if reuse.has_non_empty_blocks => {
            let unit = work.start_unit()?;
            let _wave = work.io_wave()?;
            let file = File::open(reuse.previous.path())?;
            unit.finish();
            Some(file)
        }
        _ => None,
    };
    let mut peeked = sorted_entries.next().transpose()?;
    for (def_idx, definition) in definitions.iter().enumerate() {
        work.checkpoint()?;
        if let Some(reuse) = reuse
            && reuse.reusable_indices.contains(&def_idx)
        {
            if let Some(file) = prev_file.as_mut() {
                let prev_generation = reuse.previous.manifest().generation;
                let max_block_bytes = reuse.previous.max_block_bytes;
                let prefix = property_projection_descriptor_prefix(
                    definition.kind,
                    definition.label_id,
                    &definition.property,
                );
                let mut stream_error = None;
                let scan_result = reuse.previous.descriptor_reader.scan_prefix(
                    &prefix,
                    GraphDescriptorTreeReadLimits::default(),
                    |entry_key, entry_value| {
                        let step = PersistentPropertyProjectionBlockDescriptor::decode_descriptor_tree_entry(
                            entry_key,
                            entry_value,
                        )
                        .and_then(|block| {
                            artifact.push_reused_block(file, prev_generation, &block, max_block_bytes)
                        });
                        match step {
                            Ok(()) => Ok(GraphDescriptorTreeScanControl::Continue),
                            Err(error) => {
                                stream_error = Some(error);
                                Ok(GraphDescriptorTreeScanControl::Stop)
                            }
                        }
                    },
                );
                if let Some(error) = stream_error {
                    return Err(error);
                }
                scan_result?;
            }
            continue;
        }
        let target = definition_key(definition);
        while let Some(entry) = peeked.as_ref() {
            let entry_group = (entry.kind, entry.label_id, entry.property.as_str());
            if entry_group != target {
                break;
            }
            let entry = peeked.take().expect("peeked entry must exist");
            let unit = work.start_unit()?;
            artifact.push(entry)?;
            unit.finish();
            peeked = sorted_entries.next().transpose()?;
        }
    }
    debug_assert!(
        peeked.is_none(),
        "all emitted property projection entries must match a non-reused definition"
    );
    Ok(())
}

struct ProjectionBuildMetrics {
    definition_count: usize,
    definition_bytes: u64,
    input_records: u64,
    generated_entries: u64,
    peak_resident_bytes: u64,
}

impl ProjectionBuildMetrics {
    fn into_report(
        self,
        prepared: &PreparedPropertyProjectionArtifact,
        runs: &ProjectionSpillRuns,
    ) -> PersistentPropertyProjectionBuildReport {
        PersistentPropertyProjectionBuildReport {
            definition_count: self.definition_count,
            definition_bytes: self.definition_bytes,
            input_record_count: self.input_records,
            generated_entry_count: self.generated_entries,
            persisted_entry_count: prepared.entry_count,
            block_count: prepared.block_count,
            spill_run_count: runs.next_run_sequence,
            spill_bytes: runs.spill_bytes,
            peak_resident_bytes: self.peak_resident_bytes,
        }
    }
}

struct ProjectionBuildInputs {
    generation: ManifestGeneration,
    source_commit_epoch: u64,
    definitions: Vec<PersistentPropertyProjectionDefinition>,
    definition_count: usize,
    definition_bytes: u64,
    input_records: u64,
    generated_entries: u64,
    peak_resident_bytes: u64,
    descriptor_paths: GraphDescriptorTreePaths,
    descriptor_config: GraphDescriptorTreeBuildConfig,
}

struct PreparedProjectionDefinition {
    definition_index: usize,
    value_source: ProjectionValueSource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ProjectionSubject {
    Node(LabelId),
    Relationship(RelTypeId),
}

enum ProjectionValueSource {
    Scalar,
    Composite(Vec<String>),
}

struct ProjectionChunk {
    entries: Vec<EntryKey>,
    memory: CheckpointMemoryCharge,
    bytes: u64,
}

impl ProjectionChunk {
    fn new(work: &CheckpointWorkContext, cap: usize) -> Self {
        Self {
            entries: Vec::new(),
            memory: CheckpointMemoryCharge::new(work, cap),
            bytes: 0,
        }
    }
}

struct ProjectionSpillRuns {
    work: CheckpointWorkContext,
    prefix: PathBuf,
    generation: ManifestGeneration,
    config: PersistentPropertyProjectionConfig,
    paths: Vec<PathBuf>,
    spill_bytes: u64,
    next_run_sequence: usize,
    temporary_files: BTreeSet<PathBuf>,
}

impl ProjectionSpillRuns {
    fn new(
        path: &Path,
        generation: ManifestGeneration,
        config: PersistentPropertyProjectionConfig,
        work: CheckpointWorkContext,
    ) -> Self {
        Self {
            work,
            prefix: path.to_path_buf(),
            generation,
            config,
            paths: Vec::new(),
            spill_bytes: 0,
            next_run_sequence: 0,
            temporary_files: BTreeSet::new(),
        }
    }

    fn spill(
        &mut self,
        entries: &mut Vec<EntryKey>,
    ) -> Result<(), PersistentPropertyProjectionError> {
        let unit = self.work.start_unit()?;
        let required_runs = self.paths.len().saturating_add(1);
        if required_runs > self.config.max_spill_runs.get() {
            return Err(PersistentPropertyProjectionError::SpillRunBudgetExceeded {
                required_runs,
                max_runs: self.config.max_spill_runs.get(),
            });
        }
        entries.sort_unstable();
        entries.dedup();
        let run_bytes = entries
            .iter()
            .try_fold(RUN_HEADER.len() as u64, |bytes, entry| {
                entry
                    .encoded_len()
                    .map(|entry_bytes| bytes.saturating_add(entry_bytes))
            })?;
        let required_bytes = self.spill_bytes.saturating_add(run_bytes);
        if required_bytes > self.config.max_spill_bytes.get() {
            return Err(PersistentPropertyProjectionError::SpillBudgetExceeded {
                required_bytes,
                max_bytes: self.config.max_spill_bytes.get(),
            });
        }
        let path = self.next_path()?;
        unit.finish();
        let mut writer = {
            let unit = self.work.start_unit()?;
            let _wave = self.work.io_wave()?;
            let mut writer = BufWriter::new(File::create(&path)?);
            writer.write_all(RUN_HEADER)?;
            unit.finish();
            writer
        };
        let mut encode_scratch = Vec::new();
        let mut scratch_memory = CheckpointMemoryCharge::new(
            &self.work,
            usize::try_from(self.config.max_index_key_bytes.get()).unwrap_or(usize::MAX),
        );
        for entry in entries.iter() {
            let unit = self.work.start_unit()?;
            let _wave = self.work.io_wave()?;
            let encoded_len = entry.encoded_len()?;
            scratch_memory.charge_to(usize::try_from(encoded_len).unwrap_or(usize::MAX))?;
            write_entry_key(&mut writer, entry, &mut encode_scratch)?;
            unit.finish();
        }
        let unit = self.work.start_unit()?;
        {
            let _wave = self.work.io_wave()?;
            writer.flush()?;
        }
        self.paths.push(path);
        self.spill_bytes = required_bytes;
        entries.clear();
        unit.finish();
        Ok(())
    }

    fn compact(&mut self) -> Result<(), PersistentPropertyProjectionError> {
        let fan_in = self.config.max_merge_fan_in.get();
        if fan_in < 2 {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection merge fan-in must be at least two".to_string(),
            ));
        }
        while self.paths.len() > fan_in {
            self.work.checkpoint()?;
            let old_paths = std::mem::take(&mut self.paths);
            let mut merged_paths = Vec::with_capacity(old_paths.len().div_ceil(fan_in));
            for group in old_paths.chunks(fan_in) {
                let path = self.next_path()?;
                let bytes = match merge_projection_run_group(group, &path, self.config, &self.work)
                {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        let _ = fs::remove_file(&path);
                        for stale in old_paths.iter().chain(merged_paths.iter()) {
                            let _ = fs::remove_file(stale);
                        }
                        return Err(error);
                    }
                };
                let required_bytes = self.spill_bytes.saturating_add(bytes);
                if required_bytes > self.config.max_spill_bytes.get() {
                    let _ = fs::remove_file(&path);
                    for stale in old_paths.iter().chain(merged_paths.iter()) {
                        let _ = fs::remove_file(stale);
                    }
                    return Err(PersistentPropertyProjectionError::SpillBudgetExceeded {
                        required_bytes,
                        max_bytes: self.config.max_spill_bytes.get(),
                    });
                }
                self.spill_bytes = required_bytes;
                merged_paths.push(path);
                let unit = self.work.start_unit()?;
                let _wave = self.work.io_wave()?;
                for source in group {
                    fs::remove_file(source)?;
                    self.temporary_files.remove(source);
                }
                unit.finish();
            }
            self.paths = merged_paths;
        }
        Ok(())
    }

    fn next_path(&mut self) -> Result<PathBuf, PersistentPropertyProjectionError> {
        let required_runs = self.next_run_sequence.saturating_add(1);
        if required_runs > self.config.max_spill_runs.get() {
            return Err(PersistentPropertyProjectionError::SpillRunBudgetExceeded {
                required_runs,
                max_runs: self.config.max_spill_runs.get(),
            });
        }
        let sequence = self.next_run_sequence;
        self.next_run_sequence = self.next_run_sequence.saturating_add(1);
        let path = self.prefix.with_file_name(format!(
            ".property-index.{}.run.{sequence}.tmp",
            self.generation.0
        ));
        self.temporary_files.insert(path.clone());
        Ok(path)
    }
}

impl Drop for ProjectionSpillRuns {
    fn drop(&mut self) {
        for path in &self.temporary_files {
            let _ = fs::remove_file(path);
        }
    }
}

struct ProjectionRunReader {
    reader: BufReader<File>,
    max_key_bytes: NonZeroU64,
}

impl ProjectionRunReader {
    fn open(
        path: &Path,
        max_key_bytes: NonZeroU64,
    ) -> Result<Self, PersistentPropertyProjectionError> {
        let mut reader = BufReader::new(File::open(path)?);
        let mut header = [0u8; 8];
        reader.read_exact(&mut header)?;
        if let hawdb_core::VersionedMagic::Newer(found) =
            hawdb_core::parse_versioned_magic(RUN_HEADER_PREFIX, 1, &header, HEADER_MAGIC_VERSION)
        {
            return Err(PersistentPropertyProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::PROPERTY_PROJECTION_FORMAT,
                    found,
                    HEADER_MAGIC_VERSION,
                ),
            ));
        }
        if &header != RUN_HEADER {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection spill run has an invalid header".to_string(),
            ));
        }
        Ok(Self {
            reader,
            max_key_bytes,
        })
    }

    fn next_key(&mut self) -> Result<Option<EntryKey>, PersistentPropertyProjectionError> {
        let mut kind = [0u8; 1];
        match self.reader.read(&mut kind)? {
            0 => return Ok(None),
            1 => {}
            _ => unreachable!("one byte read buffer"),
        }
        let label_id = LabelId(read_u32(&mut self.reader)?);
        let property = read_bounded_string(&mut self.reader, self.max_key_bytes.get())?;
        let value_len = read_u32(&mut self.reader)? as usize;
        if value_len as u64 > self.max_key_bytes.get() {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "property projection spill key uses {value_len} bytes, exceeding {}",
                self.max_key_bytes
            )));
        }
        let mut value = vec![0u8; value_len];
        self.reader.read_exact(&mut value)?;
        Ok(Some(EntryKey {
            kind: kind_from_tag(kind[0])?,
            label_id,
            property,
            value: decode_standalone_value(&value)?,
            node_id: NodeId(read_u64(&mut self.reader)?),
        }))
    }
}

fn merge_projection_run_group(
    sources: &[PathBuf],
    destination: &Path,
    config: PersistentPropertyProjectionConfig,
    work: &CheckpointWorkContext,
) -> Result<u64, PersistentPropertyProjectionError> {
    let mut readers = sources
        .iter()
        .map(|path| {
            let unit = work.start_unit()?;
            let _wave = work.io_wave()?;
            let reader = ProjectionRunReader::open(path, config.max_index_key_bytes)?;
            unit.finish();
            Ok::<_, PersistentPropertyProjectionError>(reader)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut heap = BinaryHeap::with_capacity(readers.len());
    for (index, reader) in readers.iter_mut().enumerate() {
        let unit = work.start_unit()?;
        let _wave = work.io_wave()?;
        if let Some(key) = reader.next_key()? {
            heap.push(Reverse((key, index)));
        }
        unit.finish();
    }
    let mut writer = {
        let unit = work.start_unit()?;
        let _wave = work.io_wave()?;
        let mut writer = BufWriter::new(File::create(destination)?);
        writer.write_all(RUN_HEADER)?;
        unit.finish();
        writer
    };
    let mut bytes = RUN_HEADER.len() as u64;
    let mut previous: Option<EntryKey> = None;
    let mut encode_scratch = Vec::new();
    while let Some(Reverse((key, run_index))) = heap.pop() {
        let unit = work.start_unit()?;
        let _wave = work.io_wave()?;
        if previous.as_ref() != Some(&key) {
            let written = write_entry_key(&mut writer, &key, &mut encode_scratch)?;
            bytes = bytes.saturating_add(written);
            previous = Some(key);
        }
        if let Some(next) = readers[run_index].next_key()? {
            heap.push(Reverse((next, run_index)));
        }
        unit.finish();
    }
    {
        let unit = work.start_unit()?;
        let _wave = work.io_wave()?;
        writer.flush()?;
        unit.finish();
    }
    Ok(bytes)
}

struct PendingProjectionBlock {
    kind: PersistentPropertyProjectionKind,
    label_id: LabelId,
    property: String,
    min_key: Value,
    max_key: Value,
    entry_count: u32,
}

struct ProjectionArtifactBuilder {
    work: CheckpointWorkContext,
    writer: BufWriter<File>,
    artifact_digest: IntegrityHasher,
    generation: ManifestGeneration,
    definitions: Vec<PersistentPropertyProjectionDefinition>,
    config: PersistentPropertyProjectionConfig,
    artifact_len: u64,
    next_block_id: u64,
    entry_count: u64,
    block_count: u64,
    pending_block: Option<PendingProjectionBlock>,
    pending_encoded: Vec<u8>,
    last_encoded_value: std::ops::Range<usize>,
    pending_memory: CheckpointMemoryCharge,
    pending_bytes: u64,
    pending_resident_bytes: u64,
    encode_scratch: Vec<u8>,
    descriptor_tree: GraphDescriptorTreeBuilder,
}

impl ProjectionArtifactBuilder {
    fn new(
        file: File,
        generation: ManifestGeneration,
        definitions: Vec<PersistentPropertyProjectionDefinition>,
        config: PersistentPropertyProjectionConfig,
        descriptor_tree: GraphDescriptorTreeBuilder,
        work: CheckpointWorkContext,
    ) -> Result<Self, PersistentPropertyProjectionError> {
        let unit = work.start_unit()?;
        let _wave = work.io_wave()?;
        let mut writer = BufWriter::new(file);
        let mut artifact_digest = IntegrityHasher::new();
        write_hashed(&mut writer, &mut artifact_digest, ARTIFACT_HEADER)?;
        write_hashed(
            &mut writer,
            &mut artifact_digest,
            &generation.0.to_le_bytes(),
        )?;
        unit.finish();
        Ok(Self {
            work: work.clone(),
            writer,
            artifact_digest,
            generation,
            definitions,
            config,
            artifact_len: ARTIFACT_HEADER.len() as u64 + 8,
            next_block_id: BLOCK_ID_BASE,
            entry_count: 0,
            block_count: 0,
            pending_block: None,
            pending_encoded: Vec::new(),
            last_encoded_value: 0..0,
            pending_memory: CheckpointMemoryCharge::new(
                &work,
                usize::try_from(config.memory_budget_bytes.get()).unwrap_or(usize::MAX),
            ),
            pending_bytes: 0,
            pending_resident_bytes: 0,
            encode_scratch: Vec::new(),
            descriptor_tree,
        })
    }

    fn mark_definition_incomplete(&mut self, definition_index: usize) {
        if let Some(definition) = self.definitions.get_mut(definition_index) {
            definition.complete = false;
        }
    }

    fn push_reused_block(
        &mut self,
        source_file: &mut File,
        previous_generation: ManifestGeneration,
        block: &PersistentPropertyProjectionBlockDescriptor,
        max_block_bytes: NonZeroU64,
    ) -> Result<(), PersistentPropertyProjectionError> {
        self.flush_block()?;
        let unit = self.work.start_unit()?;
        let mut encoded = {
            let _wave = self.work.io_wave()?;
            read_projection_block_uncached(source_file, block, max_block_bytes)?
        };
        if let hawdb_core::VersionedMagic::Newer(found) = hawdb_core::parse_versioned_magic(
            BLOCK_HEADER_PREFIX,
            2,
            &encoded,
            HEADER_MAGIC_VERSION,
        ) {
            return Err(PersistentPropertyProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::PROPERTY_PROJECTION_FORMAT,
                    found,
                    HEADER_MAGIC_VERSION,
                ),
            ));
        }
        if encoded.len() < 24 || &encoded[..8] != BLOCK_HEADER {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "reused property projection block {} has an invalid header",
                block.block_id
            )));
        }
        let stored_generation = u64::from_le_bytes(encoded[8..16].try_into().expect("u64"));
        let stored_block_id = u64::from_le_bytes(encoded[16..24].try_into().expect("u64"));
        if stored_generation != previous_generation.0 || stored_block_id != block.block_id {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "reused property projection block {} header identity mismatch",
                block.block_id
            )));
        }
        encoded[8..16].copy_from_slice(&self.generation.0.to_le_bytes());
        encoded[16..24].copy_from_slice(&self.next_block_id.to_le_bytes());
        let new_digest = content_digest(&encoded);
        {
            let _wave = self.work.io_wave()?;
            write_hashed(&mut self.writer, &mut self.artifact_digest, &encoded)?;
        }
        let descriptor = PersistentPropertyProjectionBlockDescriptor {
            block_id: self.next_block_id,
            label_id: block.label_id,
            property: block.property.clone(),
            kind: block.kind,
            min_key: block.min_key.clone(),
            max_key: block.max_key.clone(),
            offset: self.artifact_len,
            length: block.length,
            content_digest: new_digest,
            entry_count: block.entry_count,
        };
        self.descriptor_tree.push(
            descriptor.descriptor_tree_key(),
            descriptor.encode_descriptor_tree_value()?,
        )?;
        self.artifact_len = self
            .artifact_len
            .checked_add(block.length.get())
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection artifact length overflows u64".to_string(),
                )
            })?;
        self.next_block_id = self.next_block_id.checked_add(1).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection block id overflows u64".to_string(),
            )
        })?;
        self.entry_count = self
            .entry_count
            .checked_add(u64::from(block.entry_count))
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection entry count overflows u64".to_string(),
                )
            })?;
        self.block_count = self.block_count.checked_add(1).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection block count overflows u64".to_string(),
            )
        })?;
        unit.finish();
        Ok(())
    }

    fn push(&mut self, entry: EntryKey) -> Result<(), PersistentPropertyProjectionError> {
        self.push_borrowed(
            entry.kind,
            entry.label_id,
            &entry.property,
            &entry.value,
            entry.node_id,
        )
    }

    fn push_borrowed(
        &mut self,
        kind: PersistentPropertyProjectionKind,
        label_id: LabelId,
        property: &str,
        value: &Value,
        node_id: NodeId,
    ) -> Result<(), PersistentPropertyProjectionError> {
        self.work.checkpoint()?;
        encode_standalone_value_into(value, &mut self.encode_scratch)?;
        let value_len = self.encode_scratch.len() as u64;
        let value_len_u32 = u32::try_from(value_len).map_err(|_| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection encoded value exceeds u32".to_string(),
            )
        })?;
        let entry_bytes = 4u64.saturating_add(value_len).saturating_add(8);
        let group_changed = self.pending_block.as_ref().is_some_and(|block| {
            block.kind != kind || block.label_id != label_id || block.property != property
        });
        let projected_header = 8u64
            .saturating_add(8)
            .saturating_add(8)
            .saturating_add(1)
            .saturating_add(4)
            .saturating_add(4)
            .saturating_add(property.len() as u64)
            .saturating_add(4);
        let entry_resident_bytes = 1u64
            .saturating_add(4)
            .saturating_add(4)
            .saturating_add(property.len() as u64)
            .saturating_add(4)
            .saturating_add(value_len)
            .saturating_add(8)
            .saturating_add(std::mem::size_of::<EntryKey>() as u64);
        if entry_resident_bytes > self.config.memory_budget_bytes.get() {
            return Err(PersistentPropertyProjectionError::MemoryBudgetExceeded {
                required_bytes: entry_resident_bytes,
                max_bytes: self.config.memory_budget_bytes.get(),
            });
        }
        if self.pending_block.is_some()
            && (group_changed
                || projected_header
                    .saturating_add(self.pending_bytes)
                    .saturating_add(entry_bytes)
                    > self.config.target_block_bytes.get()
                || self
                    .pending_resident_bytes
                    .saturating_add(entry_resident_bytes)
                    > self.config.memory_budget_bytes.get())
        {
            self.flush_block()?;
        }
        let next_pending_resident = self
            .pending_resident_bytes
            .saturating_add(entry_resident_bytes);
        let entry_bytes_usize = usize::try_from(entry_bytes).unwrap_or(usize::MAX);
        let next_encoded_len = self.pending_encoded.len().saturating_add(entry_bytes_usize);
        let next_encoded_cap = if next_encoded_len <= self.pending_encoded.capacity() {
            self.pending_encoded.capacity()
        } else {
            next_encoded_len.max(self.pending_encoded.capacity().saturating_mul(2))
        };
        let extra_cap_bytes = next_encoded_cap.saturating_sub(next_encoded_len);
        self.pending_memory.charge_to(
            usize::try_from(next_pending_resident)
                .unwrap_or(usize::MAX)
                .saturating_add(extra_cap_bytes),
        )?;
        if let Some(block) = self.pending_block.as_mut() {
            block.entry_count = block.entry_count.checked_add(1).ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection block count exceeds u32".to_string(),
                )
            })?;
            // Compare canonical encoded bytes so -0.0/+0.0, NaN, and Int/Float
            // retain exact last-entry min_key/max_key semantics.
            if self.pending_encoded[self.last_encoded_value.clone()] != self.encode_scratch[..] {
                clone_value_into(&mut block.max_key, value);
            }
        } else {
            self.pending_block = Some(PendingProjectionBlock {
                kind,
                label_id,
                property: property.to_owned(),
                min_key: value.clone(),
                max_key: value.clone(),
                entry_count: 1,
            });
        }
        let value_start = self.pending_encoded.len().saturating_add(4);
        let value_end = value_start.saturating_add(self.encode_scratch.len());
        self.pending_encoded
            .extend_from_slice(&value_len_u32.to_le_bytes());
        self.pending_encoded.extend_from_slice(&self.encode_scratch);
        self.pending_encoded
            .extend_from_slice(&node_id.0.to_le_bytes());
        self.last_encoded_value = value_start..value_end;
        self.pending_bytes = self.pending_bytes.saturating_add(entry_bytes);
        self.pending_resident_bytes = next_pending_resident;
        Ok(())
    }

    fn flush_block(&mut self) -> Result<(), PersistentPropertyProjectionError> {
        let Some(block) = self.pending_block.take() else {
            return Ok(());
        };
        let unit = self.work.start_unit()?;
        let property_len = u32::try_from(block.property.len()).map_err(|_| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection property name exceeds u32".to_string(),
            )
        })?;
        let entry_count = block.entry_count;
        let header_bytes = 8u64
            .saturating_add(8)
            .saturating_add(8)
            .saturating_add(1)
            .saturating_add(4)
            .saturating_add(4)
            .saturating_add(block.property.len() as u64)
            .saturating_add(4);
        let block_bytes = header_bytes.saturating_add(self.pending_bytes);
        let hard_max = self.config.target_block_bytes.get().max(
            self.config
                .max_index_key_bytes
                .get()
                .saturating_add(header_bytes)
                .saturating_add(16),
        );
        if block_bytes > hard_max {
            return Err(PersistentPropertyProjectionError::BlockTooLarge {
                block_bytes,
                max_bytes: hard_max,
            });
        }
        let mut block_digest = Crc32cHasher::new();
        let wave = self.work.io_wave()?;
        for bytes in [
            BLOCK_HEADER.as_slice(),
            &self.generation.0.to_le_bytes(),
            &self.next_block_id.to_le_bytes(),
            &[kind_tag(block.kind)],
            &block.label_id.0.to_le_bytes(),
            &property_len.to_le_bytes(),
            block.property.as_bytes(),
            &entry_count.to_le_bytes(),
            self.pending_encoded.as_slice(),
        ] {
            write_double_hashed(
                &mut self.writer,
                &mut self.artifact_digest,
                &mut block_digest,
                bytes,
            )?;
        }
        let length = NonZeroU64::new(block_bytes).expect("projection block is non-empty");
        let descriptor = PersistentPropertyProjectionBlockDescriptor {
            block_id: self.next_block_id,
            label_id: block.label_id,
            property: block.property,
            kind: block.kind,
            min_key: block.min_key,
            max_key: block.max_key,
            offset: self.artifact_len,
            length,
            content_digest: ContentDigest(block_digest.finish()),
            entry_count,
        };
        drop(wave);
        self.descriptor_tree.push(
            descriptor.descriptor_tree_key(),
            descriptor.encode_descriptor_tree_value()?,
        )?;
        self.artifact_len = self.artifact_len.checked_add(block_bytes).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection artifact length overflows u64".to_string(),
            )
        })?;
        self.next_block_id = self.next_block_id.checked_add(1).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection block id overflows u64".to_string(),
            )
        })?;
        self.entry_count = self
            .entry_count
            .checked_add(u64::from(entry_count))
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection entry count overflows u64".to_string(),
                )
            })?;
        self.block_count = self.block_count.checked_add(1).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection block count overflows u64".to_string(),
            )
        })?;
        self.pending_encoded.clear();
        self.last_encoded_value = 0..0;
        let max_retained_encoded = usize::try_from(
            self.config
                .target_block_bytes
                .get()
                .min(self.config.memory_budget_bytes.get()),
        )
        .unwrap_or(usize::MAX);
        if self.pending_encoded.capacity() > max_retained_encoded {
            self.pending_encoded = Vec::new();
        }
        self.pending_bytes = 0;
        self.pending_resident_bytes = 0;
        unit.finish();
        Ok(())
    }

    fn finish(
        mut self,
    ) -> Result<PreparedPropertyProjectionArtifact, PersistentPropertyProjectionError> {
        self.flush_block()?;
        {
            let unit = self.work.start_unit()?;
            let _wave = self.work.io_wave()?;
            self.writer.flush()?;
            self.writer.get_ref().sync_all()?;
            unit.finish();
        }
        let artifact_integrity = self.artifact_digest.finish();
        let descriptor_tree = self.descriptor_tree.finish()?;
        Ok(PreparedPropertyProjectionArtifact {
            artifact_len: self.artifact_len,
            artifact_digest: ContentDigest(artifact_integrity.crc32c.as_u64()),
            artifact_sha256: artifact_integrity.sha256,
            entry_count: self.entry_count,
            block_count: self.block_count,
            definitions: self.definitions,
            descriptor_tree,
            report: PersistentPropertyProjectionBuildReport::default(),
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PersistentPropertyProjectionReadReport {
    pub descriptor_pages_visited: u64,
    pub descriptor_page_bytes_decoded: u64,
    pub descriptor_storage_bytes_read: u64,
    pub descriptors_examined: u64,
    pub descriptor_cache_hits: u64,
    pub descriptor_cache_misses: u64,
    pub descriptor_cache_admission_rejections: u64,
    pub blocks_considered: u64,
    pub blocks_pruned: u64,
    pub blocks_read: u64,
    pub bytes_read: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub entries_decoded: u64,
    pub candidates_returned: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PersistentPropertyProjectionScrubReport {
    pub descriptor_pages_checked: u64,
    pub descriptors_checked: u64,
    pub descriptor_bytes_checked: u64,
    pub projection_blocks_checked: u64,
    pub projection_entries_checked: u64,
    pub projection_bytes_hashed: u64,
}

// Stamps 0 and 1 are reserved by GraphStore for no canonical base and canonical
// base without a property projection.
static NEXT_PROJECTION_CAPABILITY_STAMP: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(2);

#[derive(Debug, Clone)]
pub struct PersistentPropertyProjectionReader {
    path: PathBuf,
    manifest: Arc<PersistentPropertyProjectionManifest>,
    descriptor_reader: GraphDescriptorTreeDemandReader,
    range_reader: FileSegmentRangeReader,
    ordered_cache: Arc<SegmentCache>,
    store_id: StoreId,
    max_block_bytes: NonZeroU64,
    poisoned: Arc<AtomicBool>,
    capability_stamp: u64,
}

impl PersistentPropertyProjectionReader {
    pub fn open(
        path: impl Into<PathBuf>,
        manifest: PersistentPropertyProjectionManifest,
        descriptor_tree: PersistentPropertyProjectionDescriptorTree,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
        max_block_bytes: NonZeroU64,
    ) -> Result<Self, PersistentPropertyProjectionError> {
        manifest.validate()?;
        let (descriptor_paths, descriptor_config) = descriptor_tree.into_parts();
        let path = path.into();
        let metadata = fs::metadata(&path)?;
        if metadata.len() != manifest.artifact_len {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "property projection artifact length mismatch: expected {}, got {}",
                manifest.artifact_len,
                metadata.len()
            )));
        }
        let mut header = [0u8; 24];
        File::open(&path)?.read_exact(&mut header)?;
        if let hawdb_core::VersionedMagic::Newer(found) = hawdb_core::parse_versioned_magic(
            ARTIFACT_HEADER_PREFIX,
            2,
            &header,
            HEADER_MAGIC_VERSION,
        ) {
            return Err(PersistentPropertyProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::PROPERTY_PROJECTION_FORMAT,
                    found,
                    HEADER_MAGIC_VERSION,
                ),
            ));
        }
        if &header[..16] != ARTIFACT_HEADER {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection artifact has an invalid header".to_string(),
            ));
        }
        let generation = u64::from_le_bytes(header[16..24].try_into().expect("fixed header"));
        if generation != manifest.generation.0 {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "property projection artifact generation {generation} does not match manifest generation {}",
                manifest.generation.0
            )));
        }
        let root_reader = GraphDescriptorTreeRootReader::open_bound(
            descriptor_paths,
            manifest.descriptor_generation_artifacts(),
            descriptor_config,
        )?;
        let root = root_reader.root();
        if root.kind != GraphDescriptorKind::PropertyProjection
            || root.generation != manifest.generation.0
            || root.source_commit_epoch != manifest.source_commit_epoch
            || root.page_artifact_id != DESCRIPTOR_ARTIFACT_ID
            || root.descriptor_count != manifest.block_count
            || root.root.is_some() != (manifest.block_count != 0)
        {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor root does not match its compact manifest"
                    .to_string(),
            ));
        }
        let descriptor_reader = GraphDescriptorTreeDemandReader::open(
            root_reader,
            descriptor_config,
            Arc::clone(&cache),
            store_id,
        )?;
        let mut range_reader = FileSegmentRangeReader::new().with_cache(
            Arc::clone(&cache),
            store_id,
            manifest.generation,
        );
        range_reader.register(manifest.artifact_id, path.clone());
        Ok(Self {
            path,
            manifest: Arc::new(manifest),
            descriptor_reader,
            range_reader,
            ordered_cache: cache,
            store_id,
            max_block_bytes,
            poisoned: Arc::new(AtomicBool::new(false)),
            capability_stamp: NEXT_PROJECTION_CAPABILITY_STAMP.fetch_add(1, Ordering::Relaxed),
        })
    }

    pub fn capability_stamp(&self) -> u64 {
        self.capability_stamp
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn manifest(&self) -> &PersistentPropertyProjectionManifest {
        &self.manifest
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire) || self.descriptor_reader.is_poisoned()
    }

    pub fn scan_range_candidates(
        &self,
        label_id: LabelId,
        property: &str,
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
        mut consumer: impl FnMut(
            NodeId,
        )
            -> Result<CanonicalScanControl, PersistentPropertyProjectionError>,
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        self.scan_candidates(
            label_id,
            property,
            PersistentPropertyProjectionKind::Range,
            |value| range_bounds_match(value, lower, upper),
            |block| range_block_match(block, lower, upper),
            &mut consumer,
        )
    }

    pub fn scan_equality_candidates(
        &self,
        label_id: LabelId,
        property: &str,
        value: &Value,
        mut consumer: impl FnMut(
            NodeId,
        )
            -> Result<CanonicalScanControl, PersistentPropertyProjectionError>,
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        self.scan_entries_controlled(
            label_id,
            property,
            PersistentPropertyProjectionKind::Equality,
            |block| equality_block_match(block, value),
            EntryPredicate::<fn(&Value) -> bool>::Equality(value),
            (&mut |_, id| consumer(id), &mut || Ok(())),
        )
    }

    pub fn scan_composite_equality_candidates(
        &self,
        label_id: LabelId,
        properties: &[String],
        values: &[&Value],
        mut consumer: impl FnMut(
            NodeId,
        )
            -> Result<CanonicalScanControl, PersistentPropertyProjectionError>,
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        if properties.len() != values.len() {
            return Err(PersistentPropertyProjectionError::Source(
                "composite property projection key arity does not match its definition".to_string(),
            ));
        }
        let identity = persistent_composite_property_identity(properties)?;
        self.scan_candidates(
            label_id,
            &identity,
            PersistentPropertyProjectionKind::CompositeEquality,
            |candidate| {
                composite_key_ordering(candidate, values).is_some_and(|order| order.is_eq())
            },
            |block| composite_equality_block_match(block, values),
            &mut consumer,
        )
    }

    pub fn scan_composite_range_candidates(
        &self,
        label_id: LabelId,
        index_properties: &[String],
        equality_values: &[&Value],
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
        mut consumer: impl FnMut(
            NodeId,
        )
            -> Result<CanonicalScanControl, PersistentPropertyProjectionError>,
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        if equality_values.is_empty() || equality_values.len() >= index_properties.len() {
            return Err(PersistentPropertyProjectionError::Source(
                "composite range projection requires a non-empty leading equality prefix"
                    .to_string(),
            ));
        }
        if lower.is_none() && upper.is_none() {
            return Err(PersistentPropertyProjectionError::Source(
                "composite range projection requires at least one range bound".to_string(),
            ));
        }
        let identity = persistent_composite_property_identity(index_properties)?;
        self.scan_candidates(
            label_id,
            &identity,
            PersistentPropertyProjectionKind::CompositeEquality,
            |candidate| composite_range_key_matches(candidate, equality_values, lower, upper),
            |block| {
                composite_range_block_match(
                    &block.min_key,
                    &block.max_key,
                    equality_values,
                    lower,
                    upper,
                )
            },
            &mut consumer,
        )
    }

    pub fn scan_relationship_equality_candidates(
        &self,
        rel_type: RelTypeId,
        property: &str,
        value: &Value,
        mut consumer: impl FnMut(
            RelId,
        )
            -> Result<CanonicalScanControl, PersistentPropertyProjectionError>,
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        self.scan_entries_controlled(
            LabelId(rel_type.0),
            property,
            PersistentPropertyProjectionKind::RelationshipEquality,
            |block| equality_block_match(block, value),
            EntryPredicate::<fn(&Value) -> bool>::Equality(value),
            (&mut |_, id| consumer(RelId(id.0)), &mut || Ok(())),
        )
    }

    fn resolve_relationship_range_kind(
        &self,
        rel_type: RelTypeId,
        property: &str,
    ) -> PersistentPropertyProjectionKind {
        if self.manifest.supports(
            LabelId(rel_type.0),
            property,
            PersistentPropertyProjectionKind::RelationshipRange,
        ) {
            PersistentPropertyProjectionKind::RelationshipRange
        } else {
            PersistentPropertyProjectionKind::RelationshipEquality
        }
    }

    pub fn scan_relationship_range_candidates(
        &self,
        rel_type: RelTypeId,
        property: &str,
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
        mut consumer: impl FnMut(
            RelId,
        )
            -> Result<CanonicalScanControl, PersistentPropertyProjectionError>,
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        let kind = self.resolve_relationship_range_kind(rel_type, property);
        self.scan_candidates(
            LabelId(rel_type.0),
            property,
            kind,
            |value| is_range_value(value) && range_bounds_match(value, lower, upper),
            |block| range_block_match(block, lower, upper),
            &mut |id| consumer(RelId(id.0)),
        )
    }

    pub fn estimate_relationship_equality_entries(
        &self,
        rel_type: RelTypeId,
        property: &str,
        value: &Value,
    ) -> Result<(u64, PersistentPropertyProjectionReadReport), PersistentPropertyProjectionError>
    {
        self.estimate_matching_entries(
            PersistentPropertyProjectionKind::RelationshipEquality,
            LabelId(rel_type.0),
            property,
            |block| equality_block_match(block, value),
        )
    }

    pub fn estimate_relationship_range_entries(
        &self,
        rel_type: RelTypeId,
        property: &str,
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
    ) -> Result<(u64, PersistentPropertyProjectionReadReport), PersistentPropertyProjectionError>
    {
        let kind = self.resolve_relationship_range_kind(rel_type, property);
        self.estimate_matching_entries(kind, LabelId(rel_type.0), property, |block| {
            range_block_match(block, lower, upper)
        })
    }

    pub fn scan_full_text_token_candidates(
        &self,
        label_id: LabelId,
        property: &str,
        token: &str,
        mut consumer: impl FnMut(
            NodeId,
        )
            -> Result<CanonicalScanControl, PersistentPropertyProjectionError>,
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        let token = Value::String(token.to_string());
        self.scan_candidates(
            label_id,
            property,
            PersistentPropertyProjectionKind::FullText,
            |value| value == &token,
            |block| equality_block_match(block, &token),
            &mut consumer,
        )
    }

    pub fn estimate_full_text_token_entries(
        &self,
        label_id: LabelId,
        property: &str,
        token: &str,
    ) -> Result<(u64, PersistentPropertyProjectionReadReport), PersistentPropertyProjectionError>
    {
        let token = Value::String(token.to_string());
        self.estimate_matching_entries(
            PersistentPropertyProjectionKind::FullText,
            label_id,
            property,
            |block| equality_block_match(block, &token),
        )
    }

    fn scan_candidates(
        &self,
        label_id: LabelId,
        property: &str,
        kind: PersistentPropertyProjectionKind,
        value_matches: impl FnMut(&Value) -> bool,
        block_matches: impl FnMut(&PersistentPropertyProjectionBlockDescriptor) -> BlockMatch,
        consumer: &mut impl FnMut(
            NodeId,
        )
            -> Result<CanonicalScanControl, PersistentPropertyProjectionError>,
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        self.scan_entries(
            label_id,
            property,
            kind,
            value_matches,
            block_matches,
            &mut |_, id| consumer(id),
        )
    }

    /// Streams complete range entries in `(Value::cmp, NodeId)` order.
    pub(crate) fn scan_range_entries_controlled(
        &self,
        label_id: LabelId,
        property: &str,
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
        control: &mut impl FnMut() -> Result<(), PersistentPropertyProjectionError>,
        consumer: &mut impl FnMut(
            &Value,
            NodeId,
        )
            -> Result<CanonicalScanControl, PersistentPropertyProjectionError>,
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        self.scan_entries_controlled(
            label_id,
            property,
            PersistentPropertyProjectionKind::Range,
            |block| range_block_match(block, lower, upper),
            EntryPredicate::Filter(|value: &Value| range_bounds_match(value, lower, upper)),
            (consumer, control),
        )
    }

    fn scan_entries(
        &self,
        label_id: LabelId,
        property: &str,
        kind: PersistentPropertyProjectionKind,
        value_matches: impl FnMut(&Value) -> bool,
        block_matches: impl FnMut(&PersistentPropertyProjectionBlockDescriptor) -> BlockMatch,
        consumer: &mut impl FnMut(
            &Value,
            NodeId,
        )
            -> Result<CanonicalScanControl, PersistentPropertyProjectionError>,
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        self.scan_entries_controlled(
            label_id,
            property,
            kind,
            block_matches,
            EntryPredicate::Filter(value_matches),
            (consumer, &mut || Ok(())),
        )
    }

    fn scan_entries_controlled<F: FnMut(&Value) -> bool>(
        &self,
        label_id: LabelId,
        property: &str,
        kind: PersistentPropertyProjectionKind,
        mut block_matches: impl FnMut(&PersistentPropertyProjectionBlockDescriptor) -> BlockMatch,
        mut predicate: EntryPredicate<'_, F>,
        (consumer, control): (
            &mut ProjectionConsumer<'_>,
            &mut impl FnMut() -> Result<(), PersistentPropertyProjectionError>,
        ),
    ) -> Result<
        (PersistentPropertyProjectionReadReport, CanonicalScanControl),
        PersistentPropertyProjectionError,
    > {
        control()?;
        self.ensure_healthy()?;
        if !self.manifest.supports(label_id, property, kind) {
            return Err(PersistentPropertyProjectionError::Source(
                "requested persistent property projection is unavailable or incomplete".to_string(),
            ));
        }
        let mut report = PersistentPropertyProjectionReadReport::default();
        let prefix = property_projection_descriptor_prefix(kind, label_id, property);
        let mut scan_control = CanonicalScanControl::Continue;
        let mut scan_error = None;
        let descriptor_result = self.descriptor_reader.scan_prefix(
            &prefix,
            GraphDescriptorTreeReadLimits::default(),
            |key, value| {
                if let Err(error) = control() {
                    scan_error = Some(error);
                    return Ok(GraphDescriptorTreeScanControl::Stop);
                }
                let step =
                    PersistentPropertyProjectionBlockDescriptor::decode_descriptor_tree_entry(
                        key, value,
                    )
                    .and_then(|block| {
                        self.validate_selected_descriptor(&block, kind, label_id, property)?;
                        report.blocks_considered =
                            report.blocks_considered.checked_add(1).ok_or_else(|| {
                                PersistentPropertyProjectionError::Corrupt(
                                    "property projection block accounting overflow".to_string(),
                                )
                            })?;
                        match block_matches(&block) {
                            BlockMatch::Before => {
                                report.blocks_pruned =
                                    report.blocks_pruned.checked_add(1).ok_or_else(|| {
                                        PersistentPropertyProjectionError::Corrupt(
                                            "property projection prune accounting overflow"
                                                .to_string(),
                                        )
                                    })?;
                                Ok((
                                    CanonicalScanControl::Continue,
                                    GraphDescriptorTreeScanControl::Continue,
                                ))
                            }
                            BlockMatch::PastUpperBound => {
                                report.blocks_pruned =
                                    report.blocks_pruned.checked_add(1).ok_or_else(|| {
                                        PersistentPropertyProjectionError::Corrupt(
                                            "property projection prune accounting overflow"
                                                .to_string(),
                                        )
                                    })?;
                                Ok((
                                    CanonicalScanControl::Continue,
                                    GraphDescriptorTreeScanControl::Stop,
                                ))
                            }
                            BlockMatch::Match => {
                                let next = match &mut predicate {
                                    EntryPredicate::Equality(target) => self.scan_equality_block(
                                        &block,
                                        target,
                                        &mut report,
                                        consumer,
                                        control,
                                    )?,
                                    EntryPredicate::Filter(value_matches) => self.scan_one_block(
                                        &block,
                                        &mut report,
                                        value_matches,
                                        consumer,
                                        control,
                                    )?,
                                };
                                let tree_control = if next == CanonicalScanControl::Stop {
                                    GraphDescriptorTreeScanControl::Stop
                                } else {
                                    GraphDescriptorTreeScanControl::Continue
                                };
                                Ok((next, tree_control))
                            }
                        }
                    });
                match step {
                    Ok((next_scan, tree_control)) => {
                        scan_control = next_scan;
                        Ok(tree_control)
                    }
                    Err(error) => {
                        scan_error = Some(error);
                        Ok(GraphDescriptorTreeScanControl::Stop)
                    }
                }
            },
        );
        let result = match (descriptor_result, scan_error) {
            (_, Some(error)) => Err(error),
            (Err(error), None) => Err(error.into()),
            (Ok((descriptor_report, _)), None) => {
                report.record_descriptor_read(descriptor_report);
                Ok((report, scan_control))
            }
        };
        self.poison_on_physical_failure(&result);
        result
    }

    fn estimate_matching_entries(
        &self,
        kind: PersistentPropertyProjectionKind,
        label_id: LabelId,
        property: &str,
        mut block_matches: impl FnMut(&PersistentPropertyProjectionBlockDescriptor) -> BlockMatch,
    ) -> Result<(u64, PersistentPropertyProjectionReadReport), PersistentPropertyProjectionError>
    {
        self.ensure_healthy()?;
        if !self.manifest.supports(label_id, property, kind) {
            return Err(PersistentPropertyProjectionError::Source(
                "requested persistent property projection is unavailable or incomplete".to_string(),
            ));
        }
        let prefix = property_projection_descriptor_prefix(kind, label_id, property);
        let mut estimate = 0u64;
        let mut report = PersistentPropertyProjectionReadReport::default();
        let mut scan_error = None;
        let descriptor_result = self.descriptor_reader.scan_prefix(
            &prefix,
            GraphDescriptorTreeReadLimits::default(),
            |key, value| {
                let step =
                    PersistentPropertyProjectionBlockDescriptor::decode_descriptor_tree_entry(
                        key, value,
                    )
                    .and_then(|block| {
                        self.validate_selected_descriptor(&block, kind, label_id, property)?;
                        report.blocks_considered =
                            report.blocks_considered.checked_add(1).ok_or_else(|| {
                                PersistentPropertyProjectionError::Corrupt(
                                    "property projection estimate block accounting overflow"
                                        .to_string(),
                                )
                            })?;
                        match block_matches(&block) {
                            BlockMatch::Match => {
                                estimate = estimate
                                    .checked_add(u64::from(block.entry_count))
                                    .ok_or_else(|| {
                                        PersistentPropertyProjectionError::Corrupt(
                                            "property projection estimate overflows u64"
                                                .to_string(),
                                        )
                                    })?;
                                Ok(GraphDescriptorTreeScanControl::Continue)
                            }
                            BlockMatch::Before => {
                                report.blocks_pruned =
                                    report.blocks_pruned.checked_add(1).ok_or_else(|| {
                                        PersistentPropertyProjectionError::Corrupt(
                                            "property projection estimate prune accounting overflow"
                                                .to_string(),
                                        )
                                    })?;
                                Ok(GraphDescriptorTreeScanControl::Continue)
                            }
                            BlockMatch::PastUpperBound => {
                                report.blocks_pruned =
                                    report.blocks_pruned.checked_add(1).ok_or_else(|| {
                                        PersistentPropertyProjectionError::Corrupt(
                                            "property projection estimate prune accounting overflow"
                                                .to_string(),
                                        )
                                    })?;
                                Ok(GraphDescriptorTreeScanControl::Stop)
                            }
                        }
                    });
                match step {
                    Ok(control) => Ok(control),
                    Err(error) => {
                        scan_error = Some(error);
                        Ok(GraphDescriptorTreeScanControl::Stop)
                    }
                }
            },
        );
        let result = match (descriptor_result, scan_error) {
            (_, Some(error)) => Err(error),
            (Err(error), None) => Err(error.into()),
            (Ok((descriptor_report, _)), None) => {
                report.record_descriptor_read(descriptor_report);
                Ok((estimate, report))
            }
        };
        self.poison_on_physical_failure(&result);
        result
    }

    fn scan_one_block(
        &self,
        block: &PersistentPropertyProjectionBlockDescriptor,
        report: &mut PersistentPropertyProjectionReadReport,
        value_matches: &mut impl FnMut(&Value) -> bool,
        consumer: &mut ProjectionConsumer<'_>,
        checkpoint: &mut impl FnMut() -> Result<(), PersistentPropertyProjectionError>,
    ) -> Result<CanonicalScanControl, PersistentPropertyProjectionError> {
        checkpoint()?;
        let read = self.read_block(block)?;
        report.blocks_read = report.blocks_read.checked_add(1).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection read block accounting overflow".to_string(),
            )
        })?;
        report.bytes_read = report
            .bytes_read
            .checked_add(read.payload.len() as u64)
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection read byte accounting overflow".to_string(),
                )
            })?;
        report.cache_hits = report
            .cache_hits
            .checked_add(u64::from(read.cache_hit))
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection cache hit accounting overflow".to_string(),
                )
            })?;
        report.cache_misses = report
            .cache_misses
            .checked_add(u64::from(read.cache_miss))
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection cache miss accounting overflow".to_string(),
                )
            })?;
        let mut control = CanonicalScanControl::Continue;
        decode_projection_block_controlled(
            &read.payload,
            self.manifest.generation,
            block,
            checkpoint,
            |value, node_id| {
                report.entries_decoded =
                    report.entries_decoded.checked_add(1).ok_or_else(|| {
                        PersistentPropertyProjectionError::Corrupt(
                            "property projection decoded entry accounting overflow".to_string(),
                        )
                    })?;
                if control == CanonicalScanControl::Continue && value_matches(value) {
                    report.candidates_returned =
                        report.candidates_returned.checked_add(1).ok_or_else(|| {
                            PersistentPropertyProjectionError::Corrupt(
                                "property projection candidate accounting overflow".to_string(),
                            )
                        })?;
                    control = consumer(value, node_id)?;
                }
                Ok(())
            },
        )?;
        Ok(control)
    }

    /// Equality scan over one block using a cached sparse offset directory
    /// for blocks with more than `PROJECTION_BLOCK_DIRECTORY_STRIDE` entries
    /// (#2041). Cold reads perform the full structural validation pass and
    /// populate the directory cache; warm reads binary-search the directory
    /// and walk only the covering stride until `value > target`.
    fn scan_equality_block(
        &self,
        block: &PersistentPropertyProjectionBlockDescriptor,
        target: &Value,
        report: &mut PersistentPropertyProjectionReadReport,
        consumer: &mut ProjectionConsumer<'_>,
        checkpoint: &mut impl FnMut() -> Result<(), PersistentPropertyProjectionError>,
    ) -> Result<CanonicalScanControl, PersistentPropertyProjectionError> {
        checkpoint()?;
        let read = self.read_block(block)?;
        report.blocks_read = report.blocks_read.checked_add(1).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection read block accounting overflow".to_string(),
            )
        })?;
        report.bytes_read = report
            .bytes_read
            .checked_add(read.payload.len() as u64)
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection read byte accounting overflow".to_string(),
                )
            })?;
        report.cache_hits = report
            .cache_hits
            .checked_add(u64::from(read.cache_hit))
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection cache hit accounting overflow".to_string(),
                )
            })?;
        report.cache_misses = report
            .cache_misses
            .checked_add(u64::from(read.cache_miss))
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection cache miss accounting overflow".to_string(),
                )
            })?;

        if block.entry_count <= PROJECTION_BLOCK_DIRECTORY_STRIDE
            || read.payload.len() > u32::MAX as usize
        {
            let mut control = CanonicalScanControl::Continue;
            decode_projection_block_controlled(
                &read.payload,
                self.manifest.generation,
                block,
                checkpoint,
                |value, node_id| {
                    report.entries_decoded =
                        report.entries_decoded.checked_add(1).ok_or_else(|| {
                            PersistentPropertyProjectionError::Corrupt(
                                "property projection decoded entry accounting overflow".to_string(),
                            )
                        })?;
                    if control == CanonicalScanControl::Continue && value == target {
                        report.candidates_returned =
                            report.candidates_returned.checked_add(1).ok_or_else(|| {
                                PersistentPropertyProjectionError::Corrupt(
                                    "property projection candidate accounting overflow".to_string(),
                                )
                            })?;
                        control = consumer(value, node_id)?;
                    }
                    Ok(())
                },
            )?;
            return Ok(control);
        }

        let cache_key = SegmentCacheKey {
            store_id: self.store_id,
            manifest_generation: self.manifest.generation,
            segment_id: block.block_id,
            content_digest: block.content_digest,
            representation: RepresentationKind::PropertyProjectionBlockDirectory,
        };
        let tag = projection_block_directory_tag(self.manifest.generation, block);
        if let Some(lease) = self.ordered_cache.get_verified(&cache_key, tag) {
            let directory = lease.into_bytes();
            return scan_block_with_directory(
                DirectoryScan {
                    bytes: &read.payload,
                    directory: &directory,
                    generation: self.manifest.generation,
                    descriptor: block,
                },
                target,
                report,
                consumer,
                checkpoint,
            );
        }

        // Cold read: validate the entire block once, build the sparse offset
        // directory, cache it if it fits, and emit matching candidates.
        let expected_strides =
            (block.entry_count as usize).div_ceil(PROJECTION_BLOCK_DIRECTORY_STRIDE as usize);
        let mut offsets = Vec::with_capacity(expected_strides);
        let mut control = CanonicalScanControl::Continue;
        decode_projection_block_controlled_with_offsets(
            &read.payload,
            self.manifest.generation,
            block,
            checkpoint,
            |index, offset| {
                if index % PROJECTION_BLOCK_DIRECTORY_STRIDE == 0 {
                    offsets.push(offset as u32);
                }
            },
            |value, node_id| {
                report.entries_decoded =
                    report.entries_decoded.checked_add(1).ok_or_else(|| {
                        PersistentPropertyProjectionError::Corrupt(
                            "property projection decoded entry accounting overflow".to_string(),
                        )
                    })?;
                if control == CanonicalScanControl::Continue && value == target {
                    report.candidates_returned =
                        report.candidates_returned.checked_add(1).ok_or_else(|| {
                            PersistentPropertyProjectionError::Corrupt(
                                "property projection candidate accounting overflow".to_string(),
                            )
                        })?;
                    control = consumer(value, node_id)?;
                }
                Ok(())
            },
        )?;
        let encoded_dir = encode_projection_block_directory(&offsets);
        if let Ok(mut memory) = self.ordered_cache.reserve_read_buffer(encoded_dir.len()) {
            let _ = self.ordered_cache.insert_verified_admitted(
                cache_key,
                tag,
                encoded_dir,
                &mut memory,
            );
        }
        Ok(control)
    }

    fn validate_selected_descriptor(
        &self,
        block: &PersistentPropertyProjectionBlockDescriptor,
        kind: PersistentPropertyProjectionKind,
        label_id: LabelId,
        property: &str,
    ) -> Result<(), PersistentPropertyProjectionError> {
        if block.kind != kind || block.label_id != label_id || block.property != property {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection descriptor escaped its selected prefix".to_string(),
            ));
        }
        if !self
            .manifest
            .supports(block.label_id, &block.property, block.kind)
        {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "property projection block {} has no complete definition",
                block.block_id
            )));
        }
        let minimum_offset = (ARTIFACT_HEADER.len() + 8) as u64;
        let end = block
            .offset
            .checked_add(block.length.get())
            .ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection block range overflows u64".to_string(),
                )
            })?;
        if block.offset < minimum_offset || end > self.manifest.artifact_len {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "property projection block {} is outside its selected artifact",
                block.block_id
            )));
        }
        if block.length.get() > self.max_block_bytes.get() {
            return Err(PersistentPropertyProjectionError::BlockTooLarge {
                block_bytes: block.length.get(),
                max_bytes: self.max_block_bytes.get(),
            });
        }
        Ok(())
    }

    fn read_block(
        &self,
        block: &PersistentPropertyProjectionBlockDescriptor,
    ) -> Result<SegmentRangeRead, PersistentPropertyProjectionError> {
        if block.length.get() > self.max_block_bytes.get() {
            return Err(PersistentPropertyProjectionError::BlockTooLarge {
                block_bytes: block.length.get(),
                max_bytes: self.max_block_bytes.get(),
            });
        }
        Ok(self
            .range_reader
            .read_range_with_report(&SegmentReadRange {
                artifact_id: self.manifest.artifact_id,
                segment_ids: vec![block.block_id],
                offset: block.offset,
                length: block.length,
                content_digest: Some(block.content_digest),
            })?)
    }

    pub fn deep_scrub(
        &self,
    ) -> Result<PersistentPropertyProjectionScrubReport, PersistentPropertyProjectionError> {
        self.ensure_healthy()?;
        let result = self.deep_scrub_inner();
        self.poison_on_physical_failure(&result);
        result
    }

    fn deep_scrub_inner(
        &self,
    ) -> Result<PersistentPropertyProjectionScrubReport, PersistentPropertyProjectionError> {
        let projection_bytes_hashed = self.verify_whole_artifact()?;
        let mut artifact = File::open(&self.path)?;
        let mut expected_offset = (ARTIFACT_HEADER.len() + 8) as u64;
        let mut expected_block_id = BLOCK_ID_BASE;
        let mut blocks_checked = 0u64;
        let mut entries_checked = 0u64;
        let mut visit_error = None;
        let scrub = self.descriptor_reader.deep_visit(|key, value| {
            let step = PersistentPropertyProjectionBlockDescriptor::decode_descriptor_tree_entry(
                key, value,
            )
            .and_then(|block| {
                if block.offset != expected_offset || block.block_id != expected_block_id {
                    return Err(PersistentPropertyProjectionError::Corrupt(format!(
                        "property projection descriptor closure is not contiguous at block {}",
                        block.block_id
                    )));
                }
                if !self
                    .manifest
                    .supports(block.label_id, &block.property, block.kind)
                {
                    return Err(PersistentPropertyProjectionError::Corrupt(format!(
                        "property projection block {} has no complete definition",
                        block.block_id
                    )));
                }
                let encoded =
                    read_projection_block_uncached(&mut artifact, &block, self.max_block_bytes)?;
                let mut decoded = 0u64;
                decode_projection_block(&encoded, self.manifest.generation, &block, |_, _| {
                    decoded = decoded.checked_add(1).ok_or_else(|| {
                        PersistentPropertyProjectionError::Corrupt(
                            "property projection scrub entry count overflow".to_string(),
                        )
                    })?;
                    Ok(())
                })?;
                entries_checked = entries_checked.checked_add(decoded).ok_or_else(|| {
                    PersistentPropertyProjectionError::Corrupt(
                        "property projection scrub total entry count overflow".to_string(),
                    )
                })?;
                blocks_checked = blocks_checked.checked_add(1).ok_or_else(|| {
                    PersistentPropertyProjectionError::Corrupt(
                        "property projection scrub block count overflow".to_string(),
                    )
                })?;
                expected_offset =
                    expected_offset
                        .checked_add(block.length.get())
                        .ok_or_else(|| {
                            PersistentPropertyProjectionError::Corrupt(
                                "property projection scrub offset overflow".to_string(),
                            )
                        })?;
                expected_block_id = expected_block_id.checked_add(1).ok_or_else(|| {
                    PersistentPropertyProjectionError::Corrupt(
                        "property projection scrub block id overflow".to_string(),
                    )
                })?;
                Ok(())
            });
            match step {
                Ok(()) => Ok(GraphDescriptorTreeScanControl::Continue),
                Err(error) => {
                    visit_error = Some(error);
                    Ok(GraphDescriptorTreeScanControl::Stop)
                }
            }
        });
        let scrub = match (scrub, visit_error) {
            (_, Some(error)) => return Err(error),
            (Err(error), None) => return Err(error.into()),
            (Ok(report), None) => report,
        };
        if expected_offset != self.manifest.artifact_len
            || blocks_checked != self.manifest.block_count
            || entries_checked != self.manifest.entry_count
            || scrub.checked_descriptors != self.manifest.block_count
        {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "property projection scrub closure bytes/blocks/entries {expected_offset}/{blocks_checked}/{entries_checked} do not match {}/{}/{}",
                self.manifest.artifact_len,
                self.manifest.block_count,
                self.manifest.entry_count
            )));
        }
        Ok(PersistentPropertyProjectionScrubReport {
            descriptor_pages_checked: scrub.checked_pages,
            descriptors_checked: scrub.checked_descriptors,
            descriptor_bytes_checked: scrub.page_bytes_decoded,
            projection_blocks_checked: blocks_checked,
            projection_entries_checked: entries_checked,
            projection_bytes_hashed,
        })
    }

    fn verify_whole_artifact(&self) -> Result<u64, PersistentPropertyProjectionError> {
        let mut file = File::open(&self.path)?;
        if file.metadata()?.len() != self.manifest.artifact_len {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection artifact length changed after open".to_string(),
            ));
        }
        let mut hasher = IntegrityHasher::new();
        let mut buffer = vec![0u8; 64 * 1024];
        let mut total = 0u64;
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
            total = total.checked_add(read as u64).ok_or_else(|| {
                PersistentPropertyProjectionError::Corrupt(
                    "property projection scrub byte count overflow".to_string(),
                )
            })?;
        }
        let digest = hasher.finish();
        if digest.crc32c.as_u64() != self.manifest.artifact_digest.0
            || digest.sha256 != self.manifest.artifact_sha256
        {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection artifact checksum mismatch during scrub".to_string(),
            ));
        }
        Ok(total)
    }

    fn ensure_healthy(&self) -> Result<(), PersistentPropertyProjectionError> {
        if self.is_poisoned() {
            return Err(PersistentPropertyProjectionError::Corrupt(
                "property projection reader is poisoned by an earlier physical failure".to_string(),
            ));
        }
        Ok(())
    }

    fn poison_on_physical_failure<T>(&self, result: &Result<T, PersistentPropertyProjectionError>) {
        if result
            .as_ref()
            .is_err_and(property_projection_error_requires_poison)
        {
            self.poisoned.store(true, Ordering::Release);
        }
    }
}

impl PersistentPropertyProjectionReadReport {
    fn record_descriptor_read(&mut self, report: GraphDescriptorTreeReadReport) {
        self.descriptor_pages_visited = report.pages_visited;
        self.descriptor_page_bytes_decoded = report.page_bytes_decoded;
        self.descriptor_storage_bytes_read = report.storage_bytes_read;
        self.descriptors_examined = report.descriptors_emitted;
        self.descriptor_cache_hits = report.cache_hits;
        self.descriptor_cache_misses = report.cache_misses;
        self.descriptor_cache_admission_rejections = report.cache_admission_rejections;
    }
}

fn read_projection_block_uncached(
    file: &mut File,
    block: &PersistentPropertyProjectionBlockDescriptor,
    max_block_bytes: NonZeroU64,
) -> Result<Vec<u8>, PersistentPropertyProjectionError> {
    if block.length.get() > max_block_bytes.get() {
        return Err(PersistentPropertyProjectionError::BlockTooLarge {
            block_bytes: block.length.get(),
            max_bytes: max_block_bytes.get(),
        });
    }
    let length = usize::try_from(block.length.get()).map_err(|_| {
        PersistentPropertyProjectionError::BlockTooLarge {
            block_bytes: block.length.get(),
            max_bytes: usize::MAX as u64,
        }
    })?;
    file.seek(SeekFrom::Start(block.offset))?;
    let mut encoded = vec![0u8; length];
    file.read_exact(&mut encoded)?;
    if content_digest(&encoded) != block.content_digest {
        return Err(PersistentPropertyProjectionError::Corrupt(format!(
            "property projection block {} failed content digest verification",
            block.block_id
        )));
    }
    Ok(encoded)
}

fn property_projection_error_requires_poison(error: &PersistentPropertyProjectionError) -> bool {
    if crate::reader_failure::is_admission_or_cancellation(error) {
        return false;
    }
    match error {
        PersistentPropertyProjectionError::Io(_)
        | PersistentPropertyProjectionError::Read(_)
        | PersistentPropertyProjectionError::Corrupt(_) => true,
        PersistentPropertyProjectionError::DescriptorTree(error) => matches!(
            error,
            GraphDescriptorTreeError::Io(_)
                | GraphDescriptorTreeError::Page(GraphDescriptorPageError::Corrupt(_))
                | GraphDescriptorTreeError::Corrupt(_)
        ),
        PersistentPropertyProjectionError::Canonical(_)
        | PersistentPropertyProjectionError::UnsupportedFormat(_)
        | PersistentPropertyProjectionError::Work(_)
        | PersistentPropertyProjectionError::Source(_)
        | PersistentPropertyProjectionError::MemoryBudgetExceeded { .. }
        | PersistentPropertyProjectionError::SpillBudgetExceeded { .. }
        | PersistentPropertyProjectionError::SpillRunBudgetExceeded { .. }
        | PersistentPropertyProjectionError::GeneratedEntryBudgetExceeded { .. }
        | PersistentPropertyProjectionError::DefinitionCountBudgetExceeded { .. }
        | PersistentPropertyProjectionError::DefinitionBytesBudgetExceeded { .. }
        | PersistentPropertyProjectionError::BlockTooLarge { .. } => false,
    }
}

fn decode_projection_block(
    bytes: &[u8],
    generation: ManifestGeneration,
    descriptor: &PersistentPropertyProjectionBlockDescriptor,
    mut consumer: impl FnMut(&Value, NodeId) -> Result<(), PersistentPropertyProjectionError>,
) -> Result<(), PersistentPropertyProjectionError> {
    decode_projection_block_controlled(
        bytes,
        generation,
        descriptor,
        &mut || Ok(()),
        |value, node_id| consumer(value, node_id),
    )
}

const PROJECTION_BLOCK_DIRECTORY_STRIDE: u32 = 64;

fn projection_block_directory_tag(
    generation: ManifestGeneration,
    block: &PersistentPropertyProjectionBlockDescriptor,
) -> [u8; 32] {
    let mut hasher = IntegrityHasher::new();
    hasher.update(b"hawdb-proj-block-dir-v1");
    hasher.update(&generation.0.to_le_bytes());
    hasher.update(&block.block_id.to_le_bytes());
    hasher.update(&[kind_tag(block.kind)]);
    hasher.update(&block.label_id.0.to_le_bytes());
    hasher.update(&block.entry_count.to_le_bytes());
    hasher.update(&block.offset.to_le_bytes());
    hasher.update(&block.length.get().to_le_bytes());
    hasher.update(&block.content_digest.0.to_le_bytes());
    hasher.update(&PROJECTION_BLOCK_DIRECTORY_STRIDE.to_le_bytes());
    hasher.update(&(block.property.len() as u32).to_le_bytes());
    hasher.update(block.property.as_bytes());
    *hasher.finish().sha256.as_bytes()
}

fn encode_projection_block_directory(offsets: &[u32]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(4 + offsets.len() * 4);
    encoded.extend_from_slice(&(offsets.len() as u32).to_le_bytes());
    for &offset in offsets {
        encoded.extend_from_slice(&offset.to_le_bytes());
    }
    encoded
}

fn read_directory_offset(
    directory: &[u8],
    stride_index: usize,
) -> Result<usize, PersistentPropertyProjectionError> {
    let pos = 4usize
        .checked_add(stride_index.checked_mul(4).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection directory offset overflow".to_string(),
            )
        })?)
        .ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection directory offset overflow".to_string(),
            )
        })?;
    let bytes = directory.get(pos..pos + 4).ok_or_else(|| {
        PersistentPropertyProjectionError::Corrupt(
            "property projection directory entry out of bounds".to_string(),
        )
    })?;
    Ok(u32::from_le_bytes(bytes.try_into().expect("fixed u32")) as usize)
}

fn validate_projection_block_header(
    bytes: &[u8],
    generation: ManifestGeneration,
    descriptor: &PersistentPropertyProjectionBlockDescriptor,
) -> Result<(usize, Option<usize>), PersistentPropertyProjectionError> {
    if let hawdb_core::VersionedMagic::Newer(found) =
        hawdb_core::parse_versioned_magic(BLOCK_HEADER_PREFIX, 2, bytes, HEADER_MAGIC_VERSION)
    {
        return Err(PersistentPropertyProjectionError::UnsupportedFormat(
            hawdb_core::StorageFormatError::unsupported_version(
                hawdb_core::PROPERTY_PROJECTION_FORMAT,
                found,
                HEADER_MAGIC_VERSION,
            ),
        ));
    }
    let mut cursor = Cursor::new(bytes);
    if cursor.read_exact(8)? != BLOCK_HEADER {
        return Err(PersistentPropertyProjectionError::Corrupt(format!(
            "property projection block {} has an invalid header",
            descriptor.block_id
        )));
    }
    let stored_generation = cursor.read_u64()?;
    let block_id = cursor.read_u64()?;
    let kind = kind_from_tag(cursor.read_u8()?)?;
    let label_id = LabelId(cursor.read_u32()?);
    let property = cursor.read_string()?;
    let entry_count = cursor.read_u32()?;
    if stored_generation != generation.0
        || block_id != descriptor.block_id
        || kind != descriptor.kind
        || label_id != descriptor.label_id
        || property != descriptor.property
        || entry_count != descriptor.entry_count
    {
        return Err(PersistentPropertyProjectionError::Corrupt(format!(
            "property projection block {} metadata does not match its manifest",
            descriptor.block_id
        )));
    }
    let composite_arity = if kind == PersistentPropertyProjectionKind::CompositeEquality {
        Some(decode_composite_property_identity(&property)?.len())
    } else {
        None
    };
    Ok((cursor.offset, composite_arity))
}

struct DirectoryScan<'a> {
    bytes: &'a [u8],
    directory: &'a [u8],
    generation: ManifestGeneration,
    descriptor: &'a PersistentPropertyProjectionBlockDescriptor,
}

fn scan_block_with_directory(
    scan: DirectoryScan<'_>,
    target: &Value,
    report: &mut PersistentPropertyProjectionReadReport,
    consumer: &mut ProjectionConsumer<'_>,
    checkpoint: &mut impl FnMut() -> Result<(), PersistentPropertyProjectionError>,
) -> Result<CanonicalScanControl, PersistentPropertyProjectionError> {
    let DirectoryScan {
        bytes,
        directory,
        generation,
        descriptor,
    } = scan;
    let (data_start, _) = validate_projection_block_header(bytes, generation, descriptor)?;
    if directory.len() < 4 {
        return Err(PersistentPropertyProjectionError::Corrupt(
            "property projection directory is truncated".to_string(),
        ));
    }
    let stride_count = u32::from_le_bytes(directory[..4].try_into().expect("fixed u32")) as usize;
    let expected_strides =
        (descriptor.entry_count as usize).div_ceil(PROJECTION_BLOCK_DIRECTORY_STRIDE as usize);
    if stride_count != expected_strides || directory.len() != 4 + stride_count * 4 {
        return Err(PersistentPropertyProjectionError::Corrupt(
            "property projection directory size disagrees with block descriptor".to_string(),
        ));
    }

    let read_at = |byte_offset: usize,
                   report: &mut PersistentPropertyProjectionReadReport|
     -> Result<(Value, NodeId, usize), PersistentPropertyProjectionError> {
        let slice = bytes.get(byte_offset..).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection directory offset out of bounds".to_string(),
            )
        })?;
        let mut cursor = Cursor::new(slice);
        let value_len = cursor.read_u32()? as usize;
        let value = decode_standalone_value(cursor.read_exact(value_len)?)?;
        let node_id = NodeId(cursor.read_u64()?);
        report.entries_decoded = report.entries_decoded.checked_add(1).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection decoded entry accounting overflow".to_string(),
            )
        })?;
        Ok((value, node_id, byte_offset + cursor.offset))
    };

    // Selection metadata remains authoritative on warm directory hits.
    let first_offset = read_directory_offset(directory, 0)?;
    if first_offset != data_start {
        return Err(PersistentPropertyProjectionError::Corrupt(
            "property projection directory start disagrees with block header".to_string(),
        ));
    }
    let (first_value, _, _) = read_at(first_offset, report)?;
    if first_value != descriptor.min_key {
        return Err(PersistentPropertyProjectionError::Corrupt(
            "property projection warm block bounds disagree with descriptor".to_string(),
        ));
    }

    // Binary search for the first stride whose value is >= target, then start
    // walking from the preceding stride so duplicate keys spanning a stride
    // boundary are never skipped.
    let mut low = 0usize;
    let mut high = stride_count;
    while low < high {
        checkpoint()?;
        let mid = low + (high - low) / 2;
        let offset = read_directory_offset(directory, mid)?;
        let (value, _, _) = read_at(offset, report)?;
        if value < *target {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    let start_stride = low.saturating_sub(1);
    let mut offset = read_directory_offset(directory, start_stride)?;
    let start_index = start_stride.saturating_mul(PROJECTION_BLOCK_DIRECTORY_STRIDE as usize);
    let total_entries = descriptor.entry_count as usize;
    let mut control = CanonicalScanControl::Continue;
    for _ in start_index..total_entries {
        checkpoint()?;
        let (value, node_id, next_offset) = read_at(offset, report)?;
        offset = next_offset;
        match value.cmp(target) {
            std::cmp::Ordering::Less => continue,
            std::cmp::Ordering::Greater => break,
            std::cmp::Ordering::Equal => {
                report.candidates_returned =
                    report.candidates_returned.checked_add(1).ok_or_else(|| {
                        PersistentPropertyProjectionError::Corrupt(
                            "property projection candidate accounting overflow".to_string(),
                        )
                    })?;
                control = consumer(&value, node_id)?;
                if control == CanonicalScanControl::Stop {
                    return Ok(CanonicalScanControl::Stop);
                }
            }
        }
    }
    Ok(control)
}

fn decode_projection_block_controlled(
    bytes: &[u8],
    generation: ManifestGeneration,
    descriptor: &PersistentPropertyProjectionBlockDescriptor,
    control: &mut impl FnMut() -> Result<(), PersistentPropertyProjectionError>,
    consumer: impl FnMut(&Value, NodeId) -> Result<(), PersistentPropertyProjectionError>,
) -> Result<(), PersistentPropertyProjectionError> {
    decode_projection_block_controlled_with_offsets(
        bytes,
        generation,
        descriptor,
        control,
        |_, _| {},
        consumer,
    )
}

fn decode_projection_block_controlled_with_offsets(
    bytes: &[u8],
    generation: ManifestGeneration,
    descriptor: &PersistentPropertyProjectionBlockDescriptor,
    control: &mut impl FnMut() -> Result<(), PersistentPropertyProjectionError>,
    mut on_entry_offset: impl FnMut(u32, usize),
    mut consumer: impl FnMut(&Value, NodeId) -> Result<(), PersistentPropertyProjectionError>,
) -> Result<(), PersistentPropertyProjectionError> {
    control()?;
    let (data_start, composite_arity) =
        validate_projection_block_header(bytes, generation, descriptor)?;
    let mut cursor = Cursor::new(&bytes[data_start..]);
    let mut previous: Option<(Value, NodeId)> = None;
    for index in 0..descriptor.entry_count {
        control()?;
        on_entry_offset(index, data_start + cursor.offset);
        let value_len = cursor.read_u32()? as usize;
        let value = decode_standalone_value(cursor.read_exact(value_len)?)?;
        if composite_arity.is_some_and(|arity| !composite_key_has_arity(&value, arity)) {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "composite property projection block {} contains a key with invalid arity",
                descriptor.block_id
            )));
        }
        let node_id = NodeId(cursor.read_u64()?);
        if index == 0 && value != descriptor.min_key {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "property projection block {} payload bounds are inconsistent",
                descriptor.block_id
            )));
        }
        if previous
            .as_ref()
            .is_some_and(|(prev_val, prev_id)| (prev_val, *prev_id) >= (&value, node_id))
        {
            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                "property projection block {} entries are not strictly ordered",
                descriptor.block_id
            )));
        }
        consumer(&value, node_id)?;
        previous = Some((value, node_id));
    }
    if !cursor.is_empty() || previous.as_ref().map(|(value, _)| value) != Some(&descriptor.max_key)
    {
        return Err(PersistentPropertyProjectionError::Corrupt(format!(
            "property projection block {} payload bounds are inconsistent",
            descriptor.block_id
        )));
    }
    Ok(())
}

fn write_entry_key(
    writer: &mut impl Write,
    entry: &EntryKey,
    encode_scratch: &mut Vec<u8>,
) -> Result<u64, PersistentPropertyProjectionError> {
    writer.write_all(&[kind_tag(entry.kind)])?;
    writer.write_all(&entry.label_id.0.to_le_bytes())?;
    write_string(writer, &entry.property)?;
    encode_standalone_value_into(&entry.value, encode_scratch)?;
    writer.write_all(&(encode_scratch.len() as u32).to_le_bytes())?;
    writer.write_all(encode_scratch)?;
    writer.write_all(&entry.node_id.0.to_le_bytes())?;
    Ok(1u64
        .saturating_add(4)
        .saturating_add(4)
        .saturating_add(entry.property.len() as u64)
        .saturating_add(4)
        .saturating_add(encode_scratch.len() as u64)
        .saturating_add(8))
}

fn full_text_tokens_streaming(value: &str) -> impl Iterator<Item = String> + '_ {
    let mut window = VecDeque::with_capacity(3);
    value
        .chars()
        .flat_map(char::to_lowercase)
        .flat_map(move |ch| {
            if window.len() == 3 {
                window.pop_front();
            }
            window.push_back(ch);
            let chars = window.iter().copied().collect::<Vec<_>>();
            (1..=chars.len())
                .rev()
                .filter_map(|width| {
                    let token = chars[chars.len() - width..].iter().collect::<String>();
                    (!token.chars().all(char::is_whitespace)).then_some(token)
                })
                .collect::<Vec<_>>()
        })
}

/// Values whose predicate order ([`comparable_value_ordering`]) agrees with
/// `Value::cmp` within their kind. Temporal instants are range-indexed;
/// durations are not ordered by Cypher comparisons and stay out.
fn is_range_value(value: &Value) -> bool {
    matches!(
        value,
        Value::Int(_)
            | Value::Float(_)
            | Value::Decimal(_)
            | Value::String(_)
            | Value::Date(_)
            | Value::LocalTime(_)
            | Value::LocalDateTime(_)
            | Value::DateTime(_)
    )
}

fn composite_key_has_arity(value: &Value, arity: usize) -> bool {
    matches!(value, Value::List(values) if values.len() == arity)
}

fn composite_key_ordering(value: &Value, expected: &[&Value]) -> Option<std::cmp::Ordering> {
    let Value::List(values) = value else {
        return None;
    };
    for (left, right) in values.iter().zip(expected) {
        let ordering = left.cmp(right);
        if !ordering.is_eq() {
            return Some(ordering);
        }
    }
    Some(values.len().cmp(&expected.len()))
}

fn composite_range_key_matches(
    value: &Value,
    equality_values: &[&Value],
    lower: Option<&(Value, bool)>,
    upper: Option<&(Value, bool)>,
) -> bool {
    let Value::List(values) = value else {
        return false;
    };
    if values.len() <= equality_values.len()
        || !values
            .iter()
            .zip(equality_values)
            .all(|(candidate, expected)| candidate == *expected)
    {
        return false;
    }
    range_bounds_match(&values[equality_values.len()], lower, upper)
}

// Specialize the value predicate, but share the scan loop across result consumers.
type ProjectionConsumer<'a> = dyn FnMut(&Value, NodeId) -> Result<CanonicalScanControl, PersistentPropertyProjectionError>
    + 'a;

enum EntryPredicate<'a, F> {
    Filter(F),
    Equality(&'a Value),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockMatch {
    Before,
    Match,
    PastUpperBound,
}

fn equality_block_match(
    block: &PersistentPropertyProjectionBlockDescriptor,
    target: &Value,
) -> BlockMatch {
    if block.min_key > *target {
        BlockMatch::PastUpperBound
    } else if block.max_key < *target {
        BlockMatch::Before
    } else {
        BlockMatch::Match
    }
}

fn composite_equality_block_match(
    block: &PersistentPropertyProjectionBlockDescriptor,
    values: &[&Value],
) -> BlockMatch {
    if composite_key_ordering(&block.min_key, values).is_some_and(|order| order.is_gt()) {
        BlockMatch::PastUpperBound
    } else if composite_key_ordering(&block.max_key, values).is_some_and(|order| order.is_lt()) {
        BlockMatch::Before
    } else if composite_key_ordering(&block.min_key, values).is_some_and(|order| order.is_le())
        && composite_key_ordering(&block.max_key, values).is_some_and(|order| order.is_ge())
    {
        BlockMatch::Match
    } else {
        BlockMatch::Before
    }
}

fn composite_range_block_match(
    min_key: &Value,
    max_key: &Value,
    equality_values: &[&Value],
    lower: Option<&(Value, bool)>,
    upper: Option<&(Value, bool)>,
) -> BlockMatch {
    let (Value::List(min_values), Value::List(max_values)) = (min_key, max_key) else {
        return BlockMatch::Before;
    };
    let prefix_len = equality_values.len();
    if min_values.len() <= prefix_len || max_values.len() <= prefix_len {
        return BlockMatch::Before;
    }
    let Some(min_order) = composite_prefix_ordering(min_values, equality_values) else {
        return BlockMatch::Before;
    };
    let Some(max_order) = composite_prefix_ordering(max_values, equality_values) else {
        return BlockMatch::Before;
    };
    if min_order.is_gt() {
        return BlockMatch::PastUpperBound;
    }
    if max_order.is_lt() {
        return BlockMatch::Before;
    }
    if min_order.is_eq() {
        let min_tail = &min_values[prefix_len];
        if let Some((upper_val, inclusive)) = upper {
            let upper_is_numeric = upper_val
                .logical_type()
                .is_some_and(|kind| kind.is_numeric());
            if !upper_is_numeric {
                match min_tail.cmp(upper_val) {
                    std::cmp::Ordering::Greater => return BlockMatch::PastUpperBound,
                    std::cmp::Ordering::Equal if !inclusive => return BlockMatch::PastUpperBound,
                    _ => {}
                }
            } else if matches!(min_tail, Value::Decimal(_))
                && let Some(ordering) = comparable_value_ordering(min_tail, upper_val)
                && (ordering.is_gt() || (ordering.is_eq() && !inclusive))
            {
                return BlockMatch::PastUpperBound;
            }
        }
    }
    if range_key_bounds_might_match(
        min_order.is_eq().then_some(&min_values[prefix_len]),
        max_order.is_eq().then_some(&max_values[prefix_len]),
        lower,
        upper,
    ) {
        BlockMatch::Match
    } else {
        BlockMatch::Before
    }
}

#[cfg(test)]
fn composite_range_block_might_match(
    min_key: &Value,
    max_key: &Value,
    equality_values: &[&Value],
    lower: Option<&(Value, bool)>,
    upper: Option<&(Value, bool)>,
) -> bool {
    composite_range_block_match(min_key, max_key, equality_values, lower, upper)
        == BlockMatch::Match
}

fn composite_prefix_ordering(values: &[Value], expected: &[&Value]) -> Option<std::cmp::Ordering> {
    if values.len() < expected.len() {
        return None;
    }
    for (candidate, expected) in values.iter().zip(expected) {
        let ordering = candidate.cmp(expected);
        if !ordering.is_eq() {
            return Some(ordering);
        }
    }
    Some(std::cmp::Ordering::Equal)
}

fn range_block_match(
    block: &PersistentPropertyProjectionBlockDescriptor,
    lower: Option<&(Value, bool)>,
    upper: Option<&(Value, bool)>,
) -> BlockMatch {
    // Numeric predicates can compare across Int/Float/Decimal, where Decimal
    // sits at the highest Value::Ord rank (15). For non-numeric bounds,
    // comparable_value_ordering never crosses Value variants, so any block
    // whose min_key is strictly beyond the bound proves no later block matches.
    if let Some((upper_val, inclusive)) = upper {
        let upper_is_numeric = upper_val
            .logical_type()
            .is_some_and(|kind| kind.is_numeric());
        if !upper_is_numeric {
            match block.min_key.cmp(upper_val) {
                std::cmp::Ordering::Greater => return BlockMatch::PastUpperBound,
                std::cmp::Ordering::Equal if !inclusive => return BlockMatch::PastUpperBound,
                _ => {}
            }
        } else if matches!(block.min_key, Value::Decimal(_))
            && let Some(ordering) = comparable_value_ordering(&block.min_key, upper_val)
            && (ordering.is_gt() || (ordering.is_eq() && !inclusive))
        {
            return BlockMatch::PastUpperBound;
        }
    } else if let Some((lower_val, _)) = lower {
        let lower_is_numeric = lower_val
            .logical_type()
            .is_some_and(|kind| kind.is_numeric());
        if !lower_is_numeric
            && block.min_key > *lower_val
            && comparable_value_ordering(&block.min_key, lower_val).is_none()
        {
            return BlockMatch::PastUpperBound;
        }
    }
    if range_key_bounds_might_match(Some(&block.min_key), Some(&block.max_key), lower, upper) {
        BlockMatch::Match
    } else {
        BlockMatch::Before
    }
}

fn range_key_bounds_might_match(
    minimum: Option<&Value>,
    maximum: Option<&Value>,
    lower: Option<&(Value, bool)>,
    upper: Option<&(Value, bool)>,
) -> bool {
    // Keys group numeric kinds, while predicates can compare across kinds.
    // A numeric endpoint bounds a block only when both endpoints prove that
    // every value belongs to that kind, including clipped composite prefixes.
    let homogeneous_numeric = matches!(
        (minimum, maximum),
        (Some(Value::Int(_)), Some(Value::Int(_)))
            | (Some(Value::Float(_)), Some(Value::Float(_)))
            | (Some(Value::Decimal(_)), Some(Value::Decimal(_)))
    );
    if let Some((lower, inclusive)) = lower
        && let Some(maximum) = maximum
        && (!maximum
            .as_ref()
            .logical_type()
            .is_some_and(|kind| kind.is_numeric())
            || homogeneous_numeric)
        && let Some(ordering) = comparable_value_ordering(maximum, lower)
        && (ordering.is_lt() || (ordering.is_eq() && !inclusive))
    {
        return false;
    }
    if let Some((upper, inclusive)) = upper
        && let Some(minimum) = minimum
        && (!minimum
            .as_ref()
            .logical_type()
            .is_some_and(|kind| kind.is_numeric())
            || homogeneous_numeric)
        && let Some(ordering) = comparable_value_ordering(minimum, upper)
        && (ordering.is_gt() || (ordering.is_eq() && !inclusive))
    {
        return false;
    }
    true
}

fn definition_key(
    definition: &PersistentPropertyProjectionDefinition,
) -> (PersistentPropertyProjectionKind, LabelId, &str) {
    (definition.kind, definition.label_id, &definition.property)
}

fn definition_subject(definition: &PersistentPropertyProjectionDefinition) -> ProjectionSubject {
    match definition.kind {
        PersistentPropertyProjectionKind::RelationshipEquality
        | PersistentPropertyProjectionKind::RelationshipRange => {
            ProjectionSubject::Relationship(RelTypeId(definition.label_id.0))
        }
        PersistentPropertyProjectionKind::Equality
        | PersistentPropertyProjectionKind::Range
        | PersistentPropertyProjectionKind::FullText
        | PersistentPropertyProjectionKind::CompositeEquality => {
            ProjectionSubject::Node(definition.label_id)
        }
    }
}

fn kind_tag(kind: PersistentPropertyProjectionKind) -> u8 {
    match kind {
        PersistentPropertyProjectionKind::Equality => 3,
        PersistentPropertyProjectionKind::Range => 1,
        PersistentPropertyProjectionKind::FullText => 2,
        PersistentPropertyProjectionKind::CompositeEquality => 4,
        PersistentPropertyProjectionKind::RelationshipEquality => 5,
        PersistentPropertyProjectionKind::RelationshipRange => 6,
    }
}

fn kind_order_tag(kind: PersistentPropertyProjectionKind) -> u8 {
    match kind {
        PersistentPropertyProjectionKind::Equality => 1,
        PersistentPropertyProjectionKind::Range => 2,
        PersistentPropertyProjectionKind::FullText => 3,
        PersistentPropertyProjectionKind::CompositeEquality => 4,
        PersistentPropertyProjectionKind::RelationshipEquality => 5,
        PersistentPropertyProjectionKind::RelationshipRange => 6,
    }
}

fn property_projection_descriptor_prefix(
    kind: PersistentPropertyProjectionKind,
    label_id: LabelId,
    property: &str,
) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(7usize.saturating_add(property.len()));
    encoded.push(kind_order_tag(kind));
    encoded.extend_from_slice(&label_id.0.to_be_bytes());
    for byte in property.as_bytes() {
        if *byte == 0 {
            encoded.extend_from_slice(&[0, 1]);
        } else {
            encoded.push(*byte);
        }
    }
    encoded.extend_from_slice(&[0, 0]);
    encoded
}

fn descriptor_length_overflow(field: &str) -> PersistentPropertyProjectionError {
    PersistentPropertyProjectionError::Corrupt(format!(
        "property projection descriptor {field} length overflows usize"
    ))
}

fn kind_from_tag(
    tag: u8,
) -> Result<PersistentPropertyProjectionKind, PersistentPropertyProjectionError> {
    match tag {
        1 => Ok(PersistentPropertyProjectionKind::Range),
        2 => Ok(PersistentPropertyProjectionKind::FullText),
        3 => Ok(PersistentPropertyProjectionKind::Equality),
        4 => Ok(PersistentPropertyProjectionKind::CompositeEquality),
        5 => Ok(PersistentPropertyProjectionKind::RelationshipEquality),
        6 => Ok(PersistentPropertyProjectionKind::RelationshipRange),
        _ => Err(PersistentPropertyProjectionError::Corrupt(format!(
            "invalid property projection kind {tag}"
        ))),
    }
}

fn decode_composite_property_identity(
    identity: &str,
) -> Result<Vec<String>, PersistentPropertyProjectionError> {
    decode_composite_property_identity_inner(identity, None)
}

fn decode_composite_property_identity_inner(
    identity: &str,
    work: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<Vec<String>, PersistentPropertyProjectionError> {
    let encoded = identity
        .strip_prefix(COMPOSITE_PROPERTY_IDENTITY_PREFIX)
        .and_then(|suffix| suffix.strip_prefix(':'))
        .ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "composite property projection has an invalid identity prefix".to_string(),
            )
        })?;
    let mut properties = Vec::new();
    for property in encoded.split(':') {
        let property = decode_utf8_hex_inner(property, "composite property identity", work)?;
        if let Some(work) = work {
            work.push(&mut properties, property)
                .map_err(|error| PersistentPropertyProjectionError::Source(error.to_string()))?;
        } else {
            properties.push(property);
        }
    }
    if properties.len() < 2 {
        return Err(PersistentPropertyProjectionError::Corrupt(
            "composite property projection identity has fewer than two properties".to_string(),
        ));
    }
    Ok(properties)
}

fn write_string(
    writer: &mut impl Write,
    value: &str,
) -> Result<(), PersistentPropertyProjectionError> {
    let length = u32::try_from(value.len()).map_err(|_| {
        PersistentPropertyProjectionError::Corrupt(
            "property projection string exceeds u32".to_string(),
        )
    })?;
    writer.write_all(&length.to_le_bytes())?;
    writer.write_all(value.as_bytes())?;
    Ok(())
}

fn read_bounded_string(
    reader: &mut impl Read,
    max_bytes: u64,
) -> Result<String, PersistentPropertyProjectionError> {
    let length = read_u32(reader)? as usize;
    if length as u64 > max_bytes {
        return Err(PersistentPropertyProjectionError::Corrupt(format!(
            "property projection spill string uses {length} bytes, exceeding {max_bytes}"
        )));
    }
    let mut bytes = vec![0u8; length];
    reader.read_exact(&mut bytes)?;
    String::from_utf8(bytes).map_err(|error| {
        PersistentPropertyProjectionError::Corrupt(format!(
            "property projection spill string is not UTF-8: {error}"
        ))
    })
}

fn encode_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn decode_hex(value: &str, name: &str) -> Result<Vec<u8>, PersistentPropertyProjectionError> {
    decode_hex_inner(value, name, None)
}

fn decode_hex_inner(
    value: &str,
    name: &str,
    work: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<Vec<u8>, PersistentPropertyProjectionError> {
    if !value.len().is_multiple_of(2) {
        return Err(PersistentPropertyProjectionError::Corrupt(format!(
            "property projection {name} has an invalid hexadecimal length"
        )));
    }
    let capacity = value.len() / 2;
    let mut bytes = if let Some(work) = work {
        let token = work.memory.borrow_mut().reserve(capacity, work)?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(capacity).map_err(|error| {
            work.record_failure(CheckpointWorkError::Allocation {
                bytes: capacity as u64,
                reason: error.to_string(),
            })
        })?;
        if bytes.capacity() != capacity {
            return Err(work
                .record_failure(CheckpointWorkError::Allocation {
                    bytes: capacity as u64,
                    reason: "property projection hex capacity differs from admission".into(),
                })
                .into());
        }
        token.address(bytes.as_ptr() as usize);
        bytes
    } else {
        Vec::with_capacity(capacity)
    };
    // One unit decodes at most 64 KiB. UTF-8 conversion below moves this same
    // admitted allocation into the final string rather than making a copy.
    for start in (0..value.len()).step_by(128 * 1024) {
        let unit = work.map(|work| work.start_unit()).transpose()?;
        for offset in (start..value.len().min(start.saturating_add(128 * 1024))).step_by(2) {
            let byte = value
                .get(offset..offset + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| {
                    PersistentPropertyProjectionError::Corrupt(format!(
                        "property projection {name} has invalid hexadecimal data"
                    ))
                })?;
            bytes.push(byte);
        }
        if let Some(unit) = unit {
            unit.finish();
        }
    }
    if let Some(work) = work {
        work.checkpoint()?;
    }
    Ok(bytes)
}

fn decode_utf8_hex(value: &str, name: &str) -> Result<String, PersistentPropertyProjectionError> {
    decode_utf8_hex_inner(value, name, None)
}

fn decode_utf8_hex_inner(
    value: &str,
    name: &str,
    work: Option<&crate::background::CheckpointDecodeContext>,
) -> Result<String, PersistentPropertyProjectionError> {
    let bytes = match work {
        Some(_) => decode_hex_inner(value, name, work)?,
        None => decode_hex(value, name)?,
    };
    String::from_utf8(bytes).map_err(|error| {
        PersistentPropertyProjectionError::Corrupt(format!(
            "property projection {name} is not UTF-8: {error}"
        ))
    })
}

fn parse_u8(value: &str, name: &str) -> Result<u8, PersistentPropertyProjectionError> {
    value.parse().map_err(|_| {
        PersistentPropertyProjectionError::Corrupt(format!(
            "property projection manifest has invalid {name}: {value}"
        ))
    })
}

fn parse_u32(value: &str, name: &str) -> Result<u32, PersistentPropertyProjectionError> {
    value.parse().map_err(|_| {
        PersistentPropertyProjectionError::Corrupt(format!(
            "property projection manifest has invalid {name}: {value}"
        ))
    })
}

fn parse_u64(value: &str, name: &str) -> Result<u64, PersistentPropertyProjectionError> {
    value.parse().map_err(|_| {
        PersistentPropertyProjectionError::Corrupt(format!(
            "property projection manifest has invalid {name}: {value}"
        ))
    })
}

fn required<T>(value: Option<T>, name: &str) -> Result<T, PersistentPropertyProjectionError> {
    value.ok_or_else(|| {
        PersistentPropertyProjectionError::Corrupt(format!(
            "property projection manifest is missing {name}"
        ))
    })
}

fn read_u32(reader: &mut impl Read) -> Result<u32, PersistentPropertyProjectionError> {
    let mut bytes = [0u8; 4];
    reader.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
}

fn read_u64(reader: &mut impl Read) -> Result<u64, PersistentPropertyProjectionError> {
    let mut bytes = [0u8; 8];
    reader.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn read_exact(&mut self, length: usize) -> Result<&'a [u8], PersistentPropertyProjectionError> {
        let end = self.offset.checked_add(length).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection cursor offset overflow".to_string(),
            )
        })?;
        let bytes = self.bytes.get(self.offset..end).ok_or_else(|| {
            PersistentPropertyProjectionError::Corrupt(
                "property projection block ended before its declared length".to_string(),
            )
        })?;
        self.offset = end;
        Ok(bytes)
    }

    fn read_u8(&mut self) -> Result<u8, PersistentPropertyProjectionError> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32, PersistentPropertyProjectionError> {
        Ok(u32::from_le_bytes(
            self.read_exact(4)?.try_into().expect("fixed-width u32"),
        ))
    }

    fn read_u64(&mut self) -> Result<u64, PersistentPropertyProjectionError> {
        Ok(u64::from_le_bytes(
            self.read_exact(8)?.try_into().expect("fixed-width u64"),
        ))
    }

    fn read_string(&mut self) -> Result<String, PersistentPropertyProjectionError> {
        let length = self.read_u32()? as usize;
        String::from_utf8(self.read_exact(length)?.to_vec()).map_err(|error| {
            PersistentPropertyProjectionError::Corrupt(format!(
                "property projection block string is not UTF-8: {error}"
            ))
        })
    }

    fn is_empty(&self) -> bool {
        self.offset == self.bytes.len()
    }
}

fn write_hashed(
    writer: &mut impl Write,
    digest: &mut IntegrityHasher,
    bytes: &[u8],
) -> Result<(), PersistentPropertyProjectionError> {
    writer.write_all(bytes)?;
    digest.update(bytes);
    Ok(())
}

fn write_double_hashed(
    writer: &mut impl Write,
    artifact_digest: &mut IntegrityHasher,
    block_digest: &mut Crc32cHasher,
    bytes: &[u8],
) -> Result<(), PersistentPropertyProjectionError> {
    writer.write_all(bytes)?;
    artifact_digest.update(bytes);
    block_digest.update(bytes);
    Ok(())
}

#[cfg(test)]
mod hex_tests;

#[cfg(test)]
mod tests {

    #[test]
    fn nested_resource_and_cancellation_refusals_do_not_poison() {
        for error in crate::reader_failure::tests::refusals() {
            assert!(!super::property_projection_error_requires_poison(
                &super::PersistentPropertyProjectionError::Io(error)
            ));
        }
        assert!(super::property_projection_error_requires_poison(
            &super::PersistentPropertyProjectionError::Io(std::io::Error::from(
                std::io::ErrorKind::UnexpectedEof
            ),)
        ));
        assert!(super::property_projection_error_requires_poison(
            &super::PersistentPropertyProjectionError::Corrupt("damaged bytes".into())
        ));
    }
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn node(id: u64, rank: i64, text: &str) -> NodeRecord {
        NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([
                ("rank".to_string(), Value::Int(rank)),
                ("text".to_string(), Value::String(text.to_string())),
            ]),
        }
    }

    fn relationship(id: u64, rank: i64) -> RelRecord {
        RelRecord {
            id: RelId(id),
            source: NodeId(1),
            target: NodeId(2),
            rel_type: RelTypeId(1),
            properties: BTreeMap::from([("rank".to_string(), Value::Int(rank))]),
        }
    }

    fn test_descriptor_paths(root: &Path, stem: &str) -> GraphDescriptorTreePaths {
        GraphDescriptorTreePaths::new(
            root.join(format!("{stem}-descriptors.pages.hawdb")),
            root.join(format!("{stem}-descriptors.root.hawdb")),
        )
    }

    fn checkpoint_unit_definitions() -> Vec<PersistentPropertyProjectionDefinition> {
        [
            (
                PersistentPropertyProjectionKind::Equality,
                "rank".to_string(),
            ),
            (PersistentPropertyProjectionKind::Range, "rank".to_string()),
            (
                PersistentPropertyProjectionKind::FullText,
                "text".to_string(),
            ),
            (
                PersistentPropertyProjectionKind::CompositeEquality,
                persistent_composite_property_identity(&["rank".to_string(), "text".to_string()])
                    .unwrap(),
            ),
            (
                PersistentPropertyProjectionKind::RelationshipEquality,
                "rank".to_string(),
            ),
            (
                PersistentPropertyProjectionKind::RelationshipRange,
                "rank".to_string(),
            ),
        ]
        .into_iter()
        .map(|(kind, property)| PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property,
            kind,
            complete: false,
        })
        .collect()
    }

    fn checkpoint_unit_scheduler() -> hawdb_qos::LocalQosScheduler {
        hawdb_qos::LocalQosScheduler::new(hawdb_qos::LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(4),
            ..hawdb_qos::LocalQosPolicy::default()
        })
    }

    fn checkpoint_unit_directory() -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "hawdb-property-checkpoint-units-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        fs::create_dir(&path).unwrap();
        path
    }

    fn assert_checkpoint_unit_cancellation(error: &PersistentPropertyProjectionError) {
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
        while let Some(error) = source {
            if let Some(work) = error.downcast_ref::<CheckpointWorkError>() {
                assert!(matches!(
                    work,
                    CheckpointWorkError::Stopped(_)
                        | CheckpointWorkError::Io(hawdb_core::RuntimeIoWaveError::Stopped(_))
                ));
                return;
            }
            source = error.source();
        }
        panic!("expected typed checkpoint cancellation: {error}");
    }

    #[test]
    fn checkpoint_units_property_projection_reopens_all_six_kinds() {
        use crate::background::CheckpointWorkProbe;
        use std::sync::atomic::Ordering;

        let root = checkpoint_unit_directory();
        let path = root.join("projection.hawdb");
        let descriptor_paths = test_descriptor_paths(&root, "projection");
        let config = PersistentPropertyProjectionConfig {
            memory_budget_bytes: NonZeroU64::new(4096).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
            target_block_bytes: NonZeroU64::new(256).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let scheduler = checkpoint_unit_scheduler();
        let probe = Arc::new(CheckpointWorkProbe::default());
        let work = probe.context(scheduler.clone());
        let records = (0..2000u64).rev().flat_map(|index| {
            assert!(probe.active_units.load(Ordering::SeqCst) > 0);
            [
                Ok(PersistentPropertyProjectionRecord::Node(node(
                    index + 1,
                    index as i64,
                    "ab",
                ))),
                Ok(PersistentPropertyProjectionRecord::Relationship(
                    relationship(index + 10000, index as i64),
                )),
            ]
        });
        let output = PersistentPropertyProjectionWriter::new(config)
            .with_work_context(work)
            .write_fallible(
                &path,
                ManifestGeneration(61),
                4000,
                checkpoint_unit_definitions(),
                records,
                PersistentPropertyProjectionDescriptorTree::new(
                    descriptor_paths.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap();
        assert_eq!(output.report.input_record_count, 4000);
        assert_eq!(output.manifest.entry_count, 16000);
        assert!(output
            .manifest
            .definitions
            .iter()
            .all(|definition| definition.complete));
        assert!(output.report.spill_run_count > 4);
        assert!(probe.completed.load(Ordering::SeqCst) > 16000);
        assert!(probe.peak_units.load(Ordering::SeqCst) <= 4);
        probe.assert_released(&scheduler);
        let manifest =
            PersistentPropertyProjectionManifest::decode(&output.manifest.encode().unwrap())
                .unwrap();
        let reader = PersistentPropertyProjectionReader::open(
            &path,
            manifest,
            PersistentPropertyProjectionDescriptorTree::new(
                descriptor_paths,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(61),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();
        for index in 0..2000u64 {
            let mut ids = Vec::new();
            reader
                .scan_equality_candidates(LabelId(1), "rank", &Value::Int(index as i64), |id| {
                    ids.push(id.0);
                    Ok(CanonicalScanControl::Continue)
                })
                .unwrap();
            assert_eq!(ids, vec![index + 1]);
            ids.clear();
            reader
                .scan_composite_equality_candidates(
                    LabelId(1),
                    &["rank".to_string(), "text".to_string()],
                    &[&Value::Int(index as i64), &Value::String("ab".to_string())],
                    |id| {
                        ids.push(id.0);
                        Ok(CanonicalScanControl::Continue)
                    },
                )
                .unwrap();
            assert_eq!(ids, vec![index + 1]);
            ids.clear();
            reader
                .scan_relationship_equality_candidates(
                    RelTypeId(1),
                    "rank",
                    &Value::Int(index as i64),
                    |id| {
                        ids.push(id.0);
                        Ok(CanonicalScanControl::Continue)
                    },
                )
                .unwrap();
            assert_eq!(ids, vec![index + 10000]);
        }
        let mut node_ids = Vec::new();
        reader
            .scan_range_candidates(LabelId(1), "rank", None, None, |id| {
                node_ids.push(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(node_ids, (1..=2000).collect::<Vec<_>>());
        let mut relationship_ids = Vec::new();
        reader
            .scan_relationship_range_candidates(RelTypeId(1), "rank", None, None, |id| {
                relationship_ids.push(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(relationship_ids, (10000..12000).collect::<Vec<_>>());
        for token in ["a", "ab", "b"] {
            let mut ids = Vec::new();
            reader
                .scan_full_text_token_candidates(LabelId(1), "text", token, |id| {
                    ids.push(id.0);
                    Ok(CanonicalScanControl::Continue)
                })
                .unwrap();
            assert_eq!(ids, (1..=2000).collect::<Vec<_>>());
        }
        assert_eq!(
            reader.deep_scrub().unwrap().projection_entries_checked,
            16000
        );
        assert!(fs::read_dir(&root).unwrap().all(|entry| !entry
            .unwrap()
            .path()
            .extension()
            .is_some_and(|extension| extension == "tmp")));
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn checkpoint_units_property_projection_cancel_inside_spill_merge() {
        use crate::background::CheckpointWorkProbe;
        use std::sync::atomic::{AtomicBool, Ordering};

        let root = checkpoint_unit_directory();
        let scheduler = checkpoint_unit_scheduler();
        let probe = Arc::new(CheckpointWorkProbe::default());
        let work = probe.context(scheduler.clone());
        let mut records = (0..128u64).rev();
        let consumed = AtomicBool::new(false);
        let records = std::iter::from_fn(|| {
            if let Some(index) = records.next() {
                return Some(Ok(PersistentPropertyProjectionRecord::Node(node(
                    index + 1,
                    index as i64,
                    "",
                ))));
            }
            consumed.store(true, Ordering::SeqCst);
            // The final source chunk has fewer than four entries; the next
            // 32 completed units reach a multi-level spill merge.
            probe.cancel_after.store(
                probe.completed.load(Ordering::SeqCst) + 32,
                Ordering::SeqCst,
            );
            None
        });
        let config = PersistentPropertyProjectionConfig {
            memory_budget_bytes: NonZeroU64::new(512).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let error = PersistentPropertyProjectionWriter::new(config)
            .with_work_context(work)
            .write_fallible(
                &root.join("projection.hawdb"),
                ManifestGeneration(62),
                128,
                vec![checkpoint_unit_definitions().remove(0)],
                records,
                PersistentPropertyProjectionDescriptorTree::new(
                    test_descriptor_paths(&root, "projection"),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap_err();
        assert!(consumed.load(Ordering::SeqCst));
        assert_checkpoint_unit_cancellation(&error);
        probe.assert_released(&scheduler);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn checkpoint_units_property_projection_bounds_raw_definition_sort_input() {
        use crate::background::CheckpointWorkProbe;

        let root = checkpoint_unit_directory();
        let scheduler = checkpoint_unit_scheduler();
        let probe = Arc::new(CheckpointWorkProbe::default());
        let work = probe.context(scheduler.clone());
        let config = PersistentPropertyProjectionConfig {
            max_definition_count: NonZeroUsize::new(2).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let definition = checkpoint_unit_definitions().remove(0);
        let records = std::iter::from_fn(|| -> Option<Result<PersistentPropertyProjectionRecord, PersistentPropertyProjectionError>> {
            panic!("denied definitions must not hydrate source records")
        });
        let error = PersistentPropertyProjectionWriter::new(config)
            .with_work_context(work)
            .write_fallible(
                &root.join("projection.hawdb"),
                ManifestGeneration(64),
                1,
                vec![definition.clone(), definition.clone(), definition],
                records,
                PersistentPropertyProjectionDescriptorTree::new(
                    test_descriptor_paths(&root, "projection"),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap_err();
        assert!(matches!(
            error,
            PersistentPropertyProjectionError::DefinitionCountBudgetExceeded {
                required_definitions: 3,
                max_definitions: 2
            }
        ));
        probe.assert_released(&scheduler);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn checkpoint_units_property_projection_cancel_at_every_io_admission() {
        use crate::background::CheckpointWorkProbe;
        use std::sync::atomic::Ordering;

        let mut waves = 0;
        let mut boundary = 0;
        loop {
            let root = checkpoint_unit_directory();
            let scheduler = checkpoint_unit_scheduler();
            let probe = Arc::new(CheckpointWorkProbe::default());
            probe.cancel_on_io_wave.store(boundary, Ordering::SeqCst);
            let work = probe.context(scheduler.clone());
            let config = PersistentPropertyProjectionConfig {
                memory_budget_bytes: NonZeroU64::new(256).unwrap(),
                max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
                target_block_bytes: NonZeroU64::new(256).unwrap(),
                ..PersistentPropertyProjectionConfig::default()
            };
            let result = PersistentPropertyProjectionWriter::new(config)
                .with_work_context(work)
                .write_fallible(
                    &root.join("projection.hawdb"),
                    ManifestGeneration(63),
                    2,
                    checkpoint_unit_definitions(),
                    [
                        Ok(PersistentPropertyProjectionRecord::Node(node(1, 1, "ab"))),
                        Ok(PersistentPropertyProjectionRecord::Relationship(
                            relationship(2, 2),
                        )),
                    ],
                    PersistentPropertyProjectionDescriptorTree::new(
                        test_descriptor_paths(&root, "projection"),
                        GraphDescriptorTreeBuildConfig::default(),
                    ),
                );
            if boundary == 0 {
                result.unwrap();
                waves = probe.io_waves.load(Ordering::SeqCst);
                assert!(waves > 10);
            } else {
                assert_checkpoint_unit_cancellation(&result.unwrap_err());
            }
            probe.assert_released(&scheduler);
            assert!(fs::read_dir(&root).unwrap().all(|entry| !entry
                .unwrap()
                .path()
                .extension()
                .is_some_and(|extension| extension == "tmp")));
            fs::remove_dir_all(root).unwrap();
            boundary += 1;
            if boundary > waves {
                break;
            }
        }
    }

    fn descriptor(
        block_id: u64,
        kind: PersistentPropertyProjectionKind,
        label_id: u32,
        property: &str,
        min_key: Value,
        max_key: Value,
    ) -> PersistentPropertyProjectionBlockDescriptor {
        PersistentPropertyProjectionBlockDescriptor {
            block_id,
            label_id: LabelId(label_id),
            property: property.to_string(),
            kind,
            min_key,
            max_key,
            offset: 24,
            length: NonZeroU64::new(128).unwrap(),
            content_digest: ContentDigest(91),
            entry_count: 3,
        }
    }

    #[test]
    fn descriptor_tree_entry_codec_is_order_preserving_and_symmetric() {
        let descriptors = [
            descriptor(
                BLOCK_ID_BASE,
                PersistentPropertyProjectionKind::Equality,
                1,
                "a",
                Value::Int(1),
                Value::Int(4),
            ),
            descriptor(
                BLOCK_ID_BASE + 1,
                PersistentPropertyProjectionKind::Equality,
                1,
                "a\0b",
                Value::Int(5),
                Value::Int(8),
            ),
            descriptor(
                BLOCK_ID_BASE + 2,
                PersistentPropertyProjectionKind::Range,
                1,
                "a",
                Value::Int(1),
                Value::Int(8),
            ),
        ];
        let keys = descriptors
            .iter()
            .map(PersistentPropertyProjectionBlockDescriptor::descriptor_tree_key)
            .collect::<Vec<_>>();
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        for (descriptor, key) in descriptors.iter().zip(&keys) {
            let encoded = descriptor.encode_descriptor_tree_value().unwrap();
            assert_eq!(
                PersistentPropertyProjectionBlockDescriptor::decode_descriptor_tree_entry(
                    key, &encoded,
                )
                .unwrap(),
                *descriptor
            );
            let mut mismatched_key = key.clone();
            *mismatched_key.last_mut().unwrap() ^= 1;
            assert!(
                PersistentPropertyProjectionBlockDescriptor::decode_descriptor_tree_entry(
                    &mismatched_key,
                    &encoded,
                )
                .is_err()
            );
        }
    }

    #[test]
    fn external_projection_round_trips_node_composite_and_relationship_candidates() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "hawdb-property-projection-{}-{nonce}",
            std::process::id(),
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let path = root.join("projection.hawdb");
        let descriptor_paths = GraphDescriptorTreePaths::new(
            root.join("projection-descriptors.pages.hawdb"),
            root.join("projection-descriptors.root.hawdb"),
        );
        let config = PersistentPropertyProjectionConfig {
            memory_budget_bytes: NonZeroU64::new(256).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
            target_block_bytes: NonZeroU64::new(128).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let composite_properties = vec!["rank".to_string(), "text".to_string()];
        let definitions = vec![
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "rank".to_string(),
                kind: PersistentPropertyProjectionKind::Equality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "rank".to_string(),
                kind: PersistentPropertyProjectionKind::Range,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "text".to_string(),
                kind: PersistentPropertyProjectionKind::FullText,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: persistent_composite_property_identity(&composite_properties).unwrap(),
                kind: PersistentPropertyProjectionKind::CompositeEquality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "rank".to_string(),
                kind: PersistentPropertyProjectionKind::RelationshipEquality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "rank".to_string(),
                kind: PersistentPropertyProjectionKind::RelationshipRange,
                complete: false,
            },
        ];
        let output = PersistentPropertyProjectionWriter::new(config)
            .write_fallible(
                &path,
                ManifestGeneration(2),
                11,
                definitions.clone(),
                vec![
                    Ok(PersistentPropertyProjectionRecord::Node(node(
                        1,
                        10,
                        "Graph Memory",
                    ))),
                    Ok(PersistentPropertyProjectionRecord::Node(node(
                        2, 20, "Other",
                    ))),
                    Ok(PersistentPropertyProjectionRecord::Node(node(
                        3,
                        30,
                        "Memory Graph",
                    ))),
                    Ok(PersistentPropertyProjectionRecord::Relationship(
                        relationship(7, 20),
                    )),
                ],
                PersistentPropertyProjectionDescriptorTree::new(
                    descriptor_paths.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap();
        assert!(output.report.spill_run_count > 1);
        let descriptor_tree = &output.descriptor_tree;
        assert_eq!(
            descriptor_tree.root.kind,
            GraphDescriptorKind::PropertyProjection
        );
        assert_eq!(
            descriptor_tree.root.descriptor_count,
            output.report.block_count
        );
        let reopened_descriptor_root =
            crate::graph_descriptor_tree::GraphDescriptorTreeRootReader::open_bound(
                descriptor_paths.clone(),
                output.manifest.descriptor_generation_artifacts(),
                GraphDescriptorTreeBuildConfig::default(),
            )
            .unwrap();
        assert_eq!(reopened_descriptor_root.root(), &descriptor_tree.root);
        let data_before = fs::read(&path).unwrap();
        let pages_before = fs::read(&descriptor_paths.page_artifact).unwrap();
        let root_before = fs::read(&descriptor_paths.root_manifest).unwrap();
        let overwrite = PersistentPropertyProjectionWriter::new(config)
            .write_fallible(
                &path,
                ManifestGeneration(2),
                11,
                definitions,
                vec![Ok(PersistentPropertyProjectionRecord::Node(node(
                    9,
                    90,
                    "replacement",
                )))],
                PersistentPropertyProjectionDescriptorTree::new(
                    descriptor_paths.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .expect_err("same-generation descriptor artifacts are immutable");
        assert!(overwrite.to_string().contains("already exists"));
        assert_eq!(fs::read(&path).unwrap(), data_before);
        assert_eq!(
            fs::read(&descriptor_paths.page_artifact).unwrap(),
            pages_before
        );
        assert_eq!(
            fs::read(&descriptor_paths.root_manifest).unwrap(),
            root_before
        );
        let encoded_manifest = output.manifest.encode().unwrap();
        assert!(!encoded_manifest
            .lines()
            .any(|line| line.starts_with("block\t")));
        assert!(output.manifest.block_count >= 8);
        assert!(encoded_manifest.len() < 4 * 1024);
        let manifest = PersistentPropertyProjectionManifest::decode(&encoded_manifest).unwrap();
        let block_count = manifest.block_count;
        let cache = Arc::new(SegmentCache::new(1024 * 1024));
        let reader = PersistentPropertyProjectionReader::open(
            &path,
            manifest,
            PersistentPropertyProjectionDescriptorTree::new(
                descriptor_paths,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::clone(&cache),
            StoreId(4),
            NonZeroU64::new(1024 * 1024).unwrap(),
        )
        .unwrap();
        assert_eq!(cache.snapshot().resident_bytes, 0);
        let mut equality = Vec::new();
        let (equality_report, _) = reader
            .scan_equality_candidates(LabelId(1), "rank", &Value::Int(20), |id| {
                equality.push(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(equality, vec![2]);
        assert_eq!(equality_report.blocks_read, 1);
        assert!(equality_report.blocks_considered < block_count);
        assert!(equality_report.blocks_read < block_count);
        assert!(equality_report.descriptor_pages_visited > 0);
        assert!(cache.snapshot().entry_count >= 2);
        equality.clear();
        let (warm_equality_report, _) = reader
            .scan_equality_candidates(LabelId(1), "rank", &Value::Int(20), |id| {
                equality.push(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(equality, vec![2]);
        assert!(warm_equality_report.descriptor_cache_hits > 0);
        assert_eq!(warm_equality_report.descriptor_storage_bytes_read, 0);
        assert_eq!(warm_equality_report.cache_hits, 1);
        let mut range = Vec::new();
        reader
            .scan_range_candidates(
                LabelId(1),
                "rank",
                Some(&(Value::Int(15), true)),
                Some(&(Value::Int(30), false)),
                |id| {
                    range.push(id.0);
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(range, vec![2]);
        let mut text = Vec::new();
        reader
            .scan_full_text_token_candidates(LabelId(1), "text", "mem", |id| {
                text.push(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(text, vec![1, 3]);
        assert!(reader
            .manifest()
            .supports_composite_equality(LabelId(1), &composite_properties));
        let mut composite = Vec::new();
        let (composite_report, _) = reader
            .scan_composite_equality_candidates(
                LabelId(1),
                &composite_properties,
                &[&Value::Int(20), &Value::String("Other".to_string())],
                |id| {
                    composite.push(id.0);
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(composite, vec![2]);
        assert_eq!(composite_report.candidates_returned, 1);

        composite.clear();
        reader
            .scan_composite_equality_candidates(
                LabelId(1),
                &composite_properties,
                &[&Value::Int(20), &Value::String("Graph Memory".to_string())],
                |id| {
                    composite.push(id.0);
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();
        assert!(composite.is_empty());
        let mut relationships = Vec::new();
        reader
            .scan_relationship_equality_candidates(RelTypeId(1), "rank", &Value::Int(20), |id| {
                relationships.push(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(relationships, vec![7]);
        relationships.clear();
        reader
            .scan_relationship_range_candidates(
                RelTypeId(1),
                "rank",
                Some(&(Value::Int(15), true)),
                Some(&(Value::Int(25), true)),
                |id| {
                    relationships.push(id.0);
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(relationships, vec![7]);
        let scrub = reader.deep_scrub().unwrap();
        assert_eq!(scrub.descriptors_checked, block_count);
        assert_eq!(scrub.projection_blocks_checked, block_count);
        assert_eq!(
            scrub.projection_entries_checked,
            reader.manifest().entry_count
        );
        assert_eq!(
            scrub.projection_bytes_hashed,
            reader.manifest().artifact_len
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn deep_scrub_finds_cold_block_corruption_and_poisons_the_reader() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "hawdb-property-projection-scrub-{}-{nonce}",
            std::process::id(),
        ));
        fs::create_dir_all(&root).unwrap();
        let path = root.join("projection.hawdb");
        let descriptor_paths = test_descriptor_paths(&root, "projection");
        let definitions = vec![
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "rank".to_string(),
                kind: PersistentPropertyProjectionKind::Equality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "rank".to_string(),
                kind: PersistentPropertyProjectionKind::Range,
                complete: false,
            },
        ];
        let output =
            PersistentPropertyProjectionWriter::new(PersistentPropertyProjectionConfig::default())
                .write_fallible(
                    &path,
                    ManifestGeneration(8),
                    21,
                    definitions,
                    (0..64).map(|id| {
                        Ok(PersistentPropertyProjectionRecord::Node(node(
                            id + 1,
                            id as i64,
                            "payload",
                        )))
                    }),
                    PersistentPropertyProjectionDescriptorTree::new(
                        descriptor_paths.clone(),
                        GraphDescriptorTreeBuildConfig::default(),
                    ),
                )
                .unwrap();
        let cache = Arc::new(SegmentCache::new(1024 * 1024));
        let reader = PersistentPropertyProjectionReader::open(
            &path,
            output.manifest.clone(),
            PersistentPropertyProjectionDescriptorTree::new(
                descriptor_paths.clone(),
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::clone(&cache),
            StoreId(17),
            NonZeroU64::new(1024 * 1024).unwrap(),
        )
        .unwrap();
        reader
            .scan_equality_candidates(LabelId(1), "rank", &Value::Int(7), |_| {
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();

        let root_reader = GraphDescriptorTreeRootReader::open_bound(
            descriptor_paths,
            output.manifest.descriptor_generation_artifacts(),
            GraphDescriptorTreeBuildConfig::default(),
        )
        .unwrap();
        let descriptor_reader = GraphDescriptorTreeDemandReader::open(
            root_reader,
            GraphDescriptorTreeBuildConfig::default(),
            Arc::new(SegmentCache::new(0)),
            StoreId(18),
        )
        .unwrap();
        let mut cold_block = None;
        descriptor_reader
            .scan_prefix(
                &property_projection_descriptor_prefix(
                    PersistentPropertyProjectionKind::Range,
                    LabelId(1),
                    "rank",
                ),
                GraphDescriptorTreeReadLimits::default(),
                |key, value| {
                    cold_block = Some(
                        PersistentPropertyProjectionBlockDescriptor::decode_descriptor_tree_entry(
                            key, value,
                        )
                        .unwrap(),
                    );
                    Ok(GraphDescriptorTreeScanControl::Stop)
                },
            )
            .unwrap();
        let cold_block = cold_block.expect("range descriptor exists");
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.seek(SeekFrom::Start(cold_block.offset + 25)).unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_all().unwrap();

        let error = reader.deep_scrub().unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"));
        assert!(reader.is_poisoned());
        let poisoned = reader
            .scan_equality_candidates(LabelId(1), "rank", &Value::Int(7), |_| {
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap_err();
        assert!(poisoned.to_string().contains("poisoned"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn composite_property_identity_is_unambiguous_and_validated() {
        let properties = vec!["a:b".to_string(), "".to_string(), "\u{1f9f5}".to_string()];
        let identity = persistent_composite_property_identity(&properties).unwrap();
        assert_eq!(
            decode_composite_property_identity(&identity).unwrap(),
            properties
        );

        let error = persistent_composite_property_identity(&["only".to_string()]).unwrap_err();
        assert!(error.to_string().contains("at least two properties"));
        let error =
            decode_composite_property_identity("hawdb-composite-property-v1:zz:61").unwrap_err();
        assert!(error.to_string().contains("invalid hexadecimal data"));
    }

    fn mixed_range_values() -> Vec<Value> {
        let mut values = vec![
            Value::Null,
            Value::Bool(false),
            Value::Int(i64::MIN),
            Value::Int(-100),
            Value::Int(0),
            Value::Int(100),
            Value::Int(i64::MAX),
            Value::Float(f64::NEG_INFINITY),
            Value::Float(-1000.0),
            Value::Float(-0.0),
            Value::Float(1.5),
            Value::Float(1000.0),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NAN),
            Value::String("a".into()),
            Value::String("z".into()),
            Value::Decimal("-1000.01".parse().unwrap()),
            Value::Decimal("1.50".parse().unwrap()),
            Value::Decimal("9007199254740993.01".parse().unwrap()),
        ];
        values.sort();
        values
    }

    #[test]
    fn mixed_numeric_range_envelopes_never_prune_a_matching_value() {
        let values = mixed_range_values();
        let bounds = std::iter::once(None)
            .chain(
                values
                    .iter()
                    .flat_map(|value| [Some((value.clone(), false)), Some((value.clone(), true))]),
            )
            .collect::<Vec<_>>();
        for start in 0..values.len() {
            for end in start..values.len() {
                for lower in &bounds {
                    for upper in &bounds {
                        if values[start..=end]
                            .iter()
                            .any(|value| range_bounds_match(value, lower.as_ref(), upper.as_ref()))
                        {
                            assert!(
                                range_key_bounds_might_match(
                                    Some(&values[start]),
                                    Some(&values[end]),
                                    lower.as_ref(),
                                    upper.as_ref()
                                ),
                                "{start}..={end}: {lower:?} {upper:?}"
                            );
                        }
                    }
                }
            }
        }
        for (minimum, maximum) in [
            (Value::Int(100), Value::Int(200)),
            (Value::Float(100.0), Value::Float(200.0)),
        ] {
            assert!(!range_key_bounds_might_match(
                Some(&minimum),
                Some(&maximum),
                None,
                Some(&(Value::Int(10), true))
            ));
            assert!(!range_key_bounds_might_match(
                Some(&minimum),
                Some(&maximum),
                Some(&(Value::Int(300), true)),
                None
            ));
        }
    }

    #[test]
    fn composite_numeric_range_envelopes_preserve_clipped_prefixes() {
        let values = mixed_range_values();
        let keys = [-1, 0, 1]
            .into_iter()
            .flat_map(|prefix| {
                values
                    .iter()
                    .map(move |value| Value::List(vec![Value::Int(prefix), value.clone()]))
            })
            .collect::<Vec<_>>();
        let bounds = [
            None,
            Some((Value::Int(0), false)),
            Some((Value::Int(10), true)),
            Some((Value::Float(1000.0), false)),
        ];
        for start in 0..keys.len() {
            for end in start..keys.len() {
                for prefix in [-1, 0, 1] {
                    let equality = Value::Int(prefix);
                    for lower in &bounds {
                        for upper in &bounds {
                            if keys[start..=end].iter().any(|key| {
                                composite_range_key_matches(
                                    key,
                                    &[&equality],
                                    lower.as_ref(),
                                    upper.as_ref(),
                                )
                            }) {
                                assert!(
                                    composite_range_block_might_match(
                                        &keys[start],
                                        &keys[end],
                                        &[&equality],
                                        lower.as_ref(),
                                        upper.as_ref()
                                    ),
                                    "{start}..={end}, prefix={prefix}: {lower:?} {upper:?}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn mixed_numeric_projection_ranges_match_the_full_predicate_domain() {
        let root = checkpoint_unit_directory();
        let path = root.join("mixed-ranges.hawdb");
        let descriptor_paths = test_descriptor_paths(&root, "mixed-ranges");
        let properties = vec!["text".to_string(), "rank".to_string()];
        let definitions = [
            (PersistentPropertyProjectionKind::Range, "rank".to_string()),
            (
                PersistentPropertyProjectionKind::RelationshipRange,
                "rank".to_string(),
            ),
            (
                PersistentPropertyProjectionKind::CompositeEquality,
                persistent_composite_property_identity(&properties).unwrap(),
            ),
        ]
        .into_iter()
        .map(|(kind, property)| PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property,
            kind,
            complete: false,
        })
        .collect();
        let values = [
            Value::Int(100),
            Value::Int(101),
            Value::Float(1.5),
            Value::Float(2.0),
        ];
        let mut records = Vec::new();
        for (index, value) in values.iter().enumerate() {
            let id = index as u64 + 1;
            let mut record = node(id, 0, "note");
            record.properties.insert("rank".into(), value.clone());
            records.push(PersistentPropertyProjectionRecord::Node(record));
            let mut record = relationship(id, 0);
            record.properties.insert("rank".into(), value.clone());
            records.push(PersistentPropertyProjectionRecord::Relationship(record));
        }
        let output =
            PersistentPropertyProjectionWriter::new(PersistentPropertyProjectionConfig::default())
                .write_fallible(
                    &path,
                    ManifestGeneration(9),
                    31,
                    definitions,
                    records.into_iter().map(Ok),
                    PersistentPropertyProjectionDescriptorTree::new(
                        descriptor_paths.clone(),
                        GraphDescriptorTreeBuildConfig::default(),
                    ),
                )
                .unwrap();
        // One mixed block per definition makes unsafe extrema pruning observable.
        assert_eq!(output.manifest.block_count, 3);
        let reader = PersistentPropertyProjectionReader::open(
            &path,
            output.manifest,
            PersistentPropertyProjectionDescriptorTree::new(
                descriptor_paths,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(23),
            NonZeroU64::new(1024 * 1024).unwrap(),
        )
        .unwrap();
        for (lower, upper) in [
            (None, Some((Value::Int(10), false))),
            (Some((Value::Int(90), false)), None),
            (
                Some((Value::Float(1.5), true)),
                Some((Value::Int(100), true)),
            ),
            (
                Some((Value::Int(2), false)),
                Some((Value::Float(101.0), false)),
            ),
        ] {
            let mut expected = values
                .iter()
                .enumerate()
                .filter(|(_, value)| range_bounds_match(value, lower.as_ref(), upper.as_ref()))
                .map(|(index, _)| index as u64 + 1)
                .collect::<Vec<_>>();
            expected.sort_unstable();
            for kind in 0..3 {
                let mut actual = Vec::new();
                let mut accept = |id: NodeId| {
                    actual.push(id.0);
                    Ok(CanonicalScanControl::Continue)
                };
                let (report, _) = match kind {
                    0 => reader.scan_range_candidates(
                        LabelId(1),
                        "rank",
                        lower.as_ref(),
                        upper.as_ref(),
                        &mut accept,
                    ),
                    1 => reader.scan_relationship_range_candidates(
                        RelTypeId(1),
                        "rank",
                        lower.as_ref(),
                        upper.as_ref(),
                        |id| accept(NodeId(id.0)),
                    ),
                    _ => reader.scan_composite_range_candidates(
                        LabelId(1),
                        &properties,
                        &[&Value::String("note".into())],
                        lower.as_ref(),
                        upper.as_ref(),
                        &mut accept,
                    ),
                }
                .unwrap();
                actual.sort_unstable();
                assert_eq!(actual, expected, "kind={kind}: {lower:?} {upper:?}");
                assert_eq!(report.blocks_read, 1);
                assert_eq!(report.candidates_returned, expected.len() as u64);
            }
            let (estimate, _) = reader
                .estimate_relationship_range_entries(
                    RelTypeId(1),
                    "rank",
                    lower.as_ref(),
                    upper.as_ref(),
                )
                .unwrap();
            assert!(estimate >= expected.len() as u64);
        }
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn composite_range_projection_prunes_blocks_and_preserves_bound_semantics() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "hawdb-composite-range-projection-{}-{nonce}",
            std::process::id(),
        ));
        fs::create_dir_all(&root).unwrap();
        let path = root.join("projection.hawdb");
        let descriptor_paths = test_descriptor_paths(&root, "projection");
        let properties = vec!["rank".to_string(), "text".to_string()];
        let definition = PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property: persistent_composite_property_identity(&properties).unwrap(),
            kind: PersistentPropertyProjectionKind::CompositeEquality,
            complete: false,
        };
        let output = PersistentPropertyProjectionWriter::new(PersistentPropertyProjectionConfig {
            memory_budget_bytes: NonZeroU64::new(512).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
            target_block_bytes: NonZeroU64::new(128).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        })
        .write_fallible(
            &path,
            ManifestGeneration(9),
            31,
            vec![definition],
            (0..96).map(|index| {
                Ok(PersistentPropertyProjectionRecord::Node(node(
                    index + 1,
                    (index / 32) as i64,
                    &format!("item-{index:03}"),
                )))
            }),
            PersistentPropertyProjectionDescriptorTree::new(
                descriptor_paths.clone(),
                GraphDescriptorTreeBuildConfig::default(),
            ),
        )
        .unwrap();
        assert!(output.manifest.block_count > 8);

        let reader = PersistentPropertyProjectionReader::open(
            &path,
            output.manifest,
            PersistentPropertyProjectionDescriptorTree::new(
                descriptor_paths,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(23),
            NonZeroU64::new(1024 * 1024).unwrap(),
        )
        .unwrap();
        let lower = (Value::String("item-040".to_string()), false);
        let upper = (Value::String("item-048".to_string()), false);
        let mut candidates = Vec::new();
        let (report, _) = reader
            .scan_composite_range_candidates(
                LabelId(1),
                &properties,
                &[&Value::Int(1)],
                Some(&lower),
                Some(&upper),
                |id| {
                    candidates.push(id.0);
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();

        assert_eq!(candidates, (42..=48).collect::<Vec<_>>());
        assert!(report.blocks_pruned > 0);
        assert!(report.blocks_read < report.blocks_considered);
        assert_eq!(report.candidates_returned, 7);

        let no_prefix = reader
            .scan_composite_range_candidates(
                LabelId(1),
                &properties,
                &[],
                Some(&lower),
                None,
                |_| Ok(CanonicalScanControl::Continue),
            )
            .unwrap_err();
        assert!(no_prefix.to_string().contains("leading equality prefix"));
        let no_bound = reader
            .scan_composite_range_candidates(
                LabelId(1),
                &properties,
                &[&Value::Int(1)],
                None,
                None,
                |_| Ok(CanonicalScanControl::Continue),
            )
            .unwrap_err();
        assert!(no_bound.to_string().contains("at least one range bound"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn oversized_composite_key_disables_the_projection_without_partial_coverage() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "hawdb-oversized-composite-projection-{}-{nonce}",
            std::process::id(),
        ));
        fs::create_dir_all(&root).unwrap();
        let path = root.join("projection.hawdb");
        let descriptor_paths = test_descriptor_paths(&root, "projection");
        let properties = vec!["rank".to_string(), "text".to_string()];
        let definition = PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property: persistent_composite_property_identity(&properties).unwrap(),
            kind: PersistentPropertyProjectionKind::CompositeEquality,
            complete: false,
        };
        let output = PersistentPropertyProjectionWriter::new(PersistentPropertyProjectionConfig {
            max_index_key_bytes: NonZeroU64::new(8).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        })
        .write_fallible(
            &path,
            ManifestGeneration(3),
            12,
            vec![definition],
            vec![Ok(PersistentPropertyProjectionRecord::Node(node(
                1,
                10,
                "long composite value",
            )))],
            PersistentPropertyProjectionDescriptorTree::new(
                descriptor_paths.clone(),
                GraphDescriptorTreeBuildConfig::default(),
            ),
        )
        .unwrap();

        assert_eq!(output.manifest.entry_count, 0);
        assert!(!output
            .manifest
            .supports_composite_equality(LabelId(1), &properties));
        let reader = PersistentPropertyProjectionReader::open(
            &path,
            output.manifest,
            PersistentPropertyProjectionDescriptorTree::new(
                descriptor_paths,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(1024)),
            StoreId(5),
            NonZeroU64::new(1024).unwrap(),
        )
        .unwrap();
        let error = reader
            .scan_composite_equality_candidates(
                LabelId(1),
                &properties,
                &[
                    &Value::Int(10),
                    &Value::String("long composite value".to_string()),
                ],
                |_| Ok(CanonicalScanControl::Continue),
            )
            .unwrap_err();
        assert!(error.to_string().contains("unavailable or incomplete"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn definition_admission_rejects_before_artifact_creation() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "hawdb-property-projection-definition-budget-{}-{nonce}",
            std::process::id(),
        ));
        fs::create_dir_all(&root).unwrap();
        let definitions = vec![
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "rank".to_string(),
                kind: PersistentPropertyProjectionKind::RelationshipEquality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "rank".to_string(),
                kind: PersistentPropertyProjectionKind::RelationshipRange,
                complete: false,
            },
        ];
        let count_path = root.join("count.hawdb");
        let count_descriptor_paths = test_descriptor_paths(&root, "count");
        let count_error =
            PersistentPropertyProjectionWriter::new(PersistentPropertyProjectionConfig {
                max_definition_count: NonZeroUsize::new(1).unwrap(),
                ..PersistentPropertyProjectionConfig::default()
            })
            .write_fallible(
                &count_path,
                ManifestGeneration(1),
                1,
                definitions.clone(),
                Vec::<Result<_, PersistentPropertyProjectionError>>::new(),
                PersistentPropertyProjectionDescriptorTree::new(
                    count_descriptor_paths,
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap_err();
        assert!(matches!(
            count_error,
            PersistentPropertyProjectionError::DefinitionCountBudgetExceeded {
                required_definitions: 2,
                max_definitions: 1,
            }
        ));
        assert!(!count_path.exists());

        let bytes_path = root.join("bytes.hawdb");
        let bytes_descriptor_paths = test_descriptor_paths(&root, "bytes");
        let bytes_error =
            PersistentPropertyProjectionWriter::new(PersistentPropertyProjectionConfig {
                max_definition_bytes: NonZeroU64::new(1).unwrap(),
                ..PersistentPropertyProjectionConfig::default()
            })
            .write_fallible(
                &bytes_path,
                ManifestGeneration(1),
                1,
                definitions,
                Vec::<Result<_, PersistentPropertyProjectionError>>::new(),
                PersistentPropertyProjectionDescriptorTree::new(
                    bytes_descriptor_paths,
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap_err();
        assert!(matches!(
            bytes_error,
            PersistentPropertyProjectionError::DefinitionBytesBudgetExceeded { max_bytes: 1, .. }
        ));
        assert!(!bytes_path.exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn early_stop_scan_fails_closed_on_corrupt_later_entry_and_max_bound() {
        use std::io::{Seek, SeekFrom};

        let root = checkpoint_unit_directory();
        let path = root.join("projection.hawdb");
        let descriptor_paths = test_descriptor_paths(&root, "early-stop-corrupt");
        let definitions = vec![PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property: "rank".to_string(),
            kind: PersistentPropertyProjectionKind::Range,
            complete: true,
        }];
        let entries = vec![
            Ok(PersistentPropertyProjectionRecord::Node(node(1, 10, "a"))),
            Ok(PersistentPropertyProjectionRecord::Node(node(2, 20, "b"))),
            Ok(PersistentPropertyProjectionRecord::Node(node(3, 30, "c"))),
        ];
        let output =
            PersistentPropertyProjectionWriter::new(PersistentPropertyProjectionConfig::default())
                .write_fallible(
                    &path,
                    ManifestGeneration(1),
                    1,
                    definitions,
                    entries,
                    PersistentPropertyProjectionDescriptorTree::new(
                        descriptor_paths.clone(),
                        GraphDescriptorTreeBuildConfig::default(),
                    ),
                )
                .unwrap();

        let open_fresh_reader = |manifest: &PersistentPropertyProjectionManifest| {
            PersistentPropertyProjectionReader::open(
                &path,
                manifest.clone(),
                PersistentPropertyProjectionDescriptorTree::new(
                    descriptor_paths.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
                Arc::new(SegmentCache::new(1024 * 1024)),
                StoreId(1),
                NonZeroU64::new(1024 * 1024).unwrap(),
            )
            .unwrap()
        };
        let reader = open_fresh_reader(&output.manifest);
        let mut blocks = Vec::new();
        let descriptor_prefix = property_projection_descriptor_prefix(
            PersistentPropertyProjectionKind::Range,
            LabelId(1),
            "rank",
        );
        reader
            .descriptor_reader
            .scan_prefix(
                &descriptor_prefix,
                GraphDescriptorTreeReadLimits::default(),
                |key, value| {
                    blocks.push(
                        PersistentPropertyProjectionBlockDescriptor::decode_descriptor_tree_entry(
                            key, value,
                        )
                        .unwrap(),
                    );
                    Ok(GraphDescriptorTreeScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(blocks.len(), 1);
        let original_block = blocks[0].clone();
        let original_bytes = reader.read_block(&original_block).unwrap().payload;

        // Sanity check: clean block stops delivery after first match while still
        // decoding/validating all 3 entries in the selected block.
        let mut clean_hits = Vec::new();
        let mut clean_report = PersistentPropertyProjectionReadReport::default();
        let control = reader
            .scan_one_block(
                &original_block,
                &mut clean_report,
                &mut |_| true,
                &mut |_, node_id| {
                    clean_hits.push(node_id);
                    Ok(CanonicalScanControl::Stop)
                },
                &mut || Ok(()),
            )
            .unwrap();
        assert_eq!(control, CanonicalScanControl::Stop);
        assert_eq!(clean_hits, vec![NodeId(1)]);
        assert_eq!(clean_report.entries_decoded, 3);
        assert_eq!(clean_report.candidates_returned, 1);
        drop(reader);

        // Helper to write mutated block bytes into the artifact and return a
        // descriptor with matching recomputed outer content digest.
        let write_mutated_block = |payload: &[u8], max_key: Value| {
            let mut file = fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(original_block.offset)).unwrap();
            file.write_all(payload).unwrap();
            file.sync_data().unwrap();
            PersistentPropertyProjectionBlockDescriptor {
                content_digest: crate::cache::content_digest(payload),
                max_key,
                ..original_block.clone()
            }
        };

        // Case 1: valid outer checksum, valid first entry (triggers consumer Stop),
        // but final entry is out of order (value=5 < 20).
        let mut out_of_order = original_bytes.to_vec();
        {
            let mut cur = Cursor::new(&original_bytes);
            let _ = cur.read_exact(8).unwrap();
            let _ = cur.read_u64().unwrap();
            let _ = cur.read_u64().unwrap();
            let _ = cur.read_u8().unwrap();
            let _ = cur.read_u32().unwrap();
            let _ = cur.read_string().unwrap();
            let _ = cur.read_u32().unwrap();
            // Skip entry 0 and entry 1 to locate entry 2's value payload.
            for _ in 0..2 {
                let len = cur.read_u32().unwrap() as usize;
                let _ = cur.read_exact(len).unwrap();
                let _ = cur.read_u64().unwrap();
            }
            let entry2_len = cur.read_u32().unwrap() as usize;
            let entry2_val_start = cur.offset;
            let replacement = encode_standalone_value(&Value::Int(5)).unwrap();
            assert_eq!(replacement.len(), entry2_len);
            out_of_order[entry2_val_start..entry2_val_start + entry2_len]
                .copy_from_slice(&replacement);
        }
        let corrupt_order_desc = write_mutated_block(&out_of_order, Value::Int(5));
        let reader1 = open_fresh_reader(&output.manifest);
        let mut report = PersistentPropertyProjectionReadReport::default();
        let err = reader1
            .scan_one_block(
                &corrupt_order_desc,
                &mut report,
                &mut |_| true,
                &mut |_, _| Ok(CanonicalScanControl::Stop),
                &mut || Ok(()),
            )
            .unwrap_err();
        assert!(
            matches!(err, PersistentPropertyProjectionError::Corrupt(ref msg) if msg.contains("strictly ordered")),
            "expected strict-ordering corruption error after early Stop, got {err:?}"
        );
        drop(reader1);

        // Case 2: valid outer checksum and valid entries, early match triggers
        // consumer Stop, but descriptor.max_key disagrees with the final entry.
        let corrupt_bound_desc = write_mutated_block(&original_bytes, Value::Int(999));
        let reader2 = open_fresh_reader(&output.manifest);
        let mut report = PersistentPropertyProjectionReadReport::default();
        let err = reader2
            .scan_one_block(
                &corrupt_bound_desc,
                &mut report,
                &mut |_| true,
                &mut |_, _| Ok(CanonicalScanControl::Stop),
                &mut || Ok(()),
            )
            .unwrap_err();
        assert!(
            matches!(err, PersistentPropertyProjectionError::Corrupt(ref msg) if msg.contains("payload bounds are inconsistent")),
            "expected max_key bound corruption error after early Stop, got {err:?}"
        );

        drop(reader2);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn resident_sorted_index_streaming_matches_record_build_with_zero_spill_and_passes_scrub() {
        let root = checkpoint_unit_directory();
        let composite_props = vec!["space".to_string(), "rank".to_string()];
        let composite_identity = persistent_composite_property_identity(&composite_props).unwrap();
        let definitions = vec![
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "space".to_string(),
                kind: PersistentPropertyProjectionKind::Equality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "rank".to_string(),
                kind: PersistentPropertyProjectionKind::Range,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "body".to_string(),
                kind: PersistentPropertyProjectionKind::FullText,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: composite_identity.clone(),
                kind: PersistentPropertyProjectionKind::CompositeEquality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(2),
                property: "weight".to_string(),
                kind: PersistentPropertyProjectionKind::RelationshipEquality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(2),
                property: "weight".to_string(),
                kind: PersistentPropertyProjectionKind::RelationshipRange,
                complete: false,
            },
        ];

        let mut property_index = crate::graph_index::NodePropertyIndex::default();
        let mut composite_property_index = crate::graph_index::CompositePropertyIndex::default();
        let composite_schema: Arc<[String]> = Arc::from(["space".to_string(), "rank".to_string()]);
        let mut full_text_property_index = crate::graph_index::FullTextPropertyIndex::default();
        let mut relationship_property_index =
            crate::graph_index::RelationshipPropertyIndex::default();
        let mut records = Vec::new();
        for idx in 1..=40u64 {
            let space = if idx % 2 == 0 { "default" } else { "team" };
            let rank = if idx == 40 {
                Value::Null
            } else {
                Value::Int((idx % 10) as i64)
            };
            let body = format!("doc{idx} alpha");
            let mut props = BTreeMap::new();
            props.insert("space".to_string(), Value::String(space.to_string()));
            props.insert("rank".to_string(), rank.clone());
            props.insert("body".to_string(), Value::String(body.clone()));
            let node_id = NodeId(idx);
            property_index
                .entry_or_default((
                    LabelId(1),
                    Arc::<str>::from("space"),
                    Value::String(space.to_string()),
                ))
                .insert(node_id);
            property_index
                .entry_or_default((LabelId(1), Arc::<str>::from("rank"), rank.clone()))
                .insert(node_id);
            for token in crate::statistics::full_text_index_tokens(&body) {
                full_text_property_index
                    .entry_or_default((LabelId(1), Arc::<str>::from("body"), token))
                    .insert(node_id);
            }
            composite_property_index
                .entry_or_default((
                    LabelId(1),
                    crate::graph_index::CompositePropertyKey::new(
                        Arc::clone(&composite_schema),
                        vec![Value::String(space.to_string()), rank.clone()],
                    ),
                ))
                .insert(node_id);
            records.push(PersistentPropertyProjectionRecord::Node(NodeRecord {
                id: node_id,
                labels: BTreeSet::from([LabelId(1)]),
                properties: props,
            }));

            let rel_id = RelId(idx);
            let weight = Value::Int((idx % 5) as i64);
            relationship_property_index
                .entry_or_default((RelTypeId(2), Arc::<str>::from("weight"), weight.clone()))
                .insert(rel_id);
            records.push(PersistentPropertyProjectionRecord::Relationship(
                RelRecord {
                    id: rel_id,
                    source: node_id,
                    target: node_id,
                    rel_type: RelTypeId(2),
                    properties: BTreeMap::from([("weight".to_string(), weight)]),
                },
            ));
        }

        // Small memory budget forces the record-based path to spill, whereas
        // direct resident-index streaming writes directly with zero spill runs.
        let config = PersistentPropertyProjectionConfig {
            target_block_bytes: NonZeroU64::new(1024).unwrap(),
            memory_budget_bytes: NonZeroU64::new(4 * 1024).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let writer = PersistentPropertyProjectionWriter::new(config);
        let ref_path = root.join("ref-1.hawdb");
        let ref_tree = PersistentPropertyProjectionDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                root.join("ref-desc-1.pages.hawdb"),
                root.join("ref-desc-1.root.hawdb"),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let reference = writer
            .write_fallible(
                &ref_path,
                ManifestGeneration(1),
                10,
                definitions.clone(),
                records.into_iter().map(Ok),
                ref_tree,
            )
            .unwrap();
        assert!(reference.report.spill_run_count > 0);

        let stream_path = root.join("stream-1.hawdb");
        let stream_tree = PersistentPropertyProjectionDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                root.join("stream-desc-1.pages.hawdb"),
                root.join("stream-desc-1.root.hawdb"),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let streamed = writer
            .write_from_resident_indexes(
                &stream_path,
                ManifestGeneration(1),
                10,
                definitions,
                ResidentPropertyProjectionIndexes {
                    property_index: &property_index,
                    composite_property_index: &composite_property_index,
                    full_text_property_index: &full_text_property_index,
                    relationship_property_index: &relationship_property_index,
                    input_record_count: 80,
                },
                stream_tree.clone(),
            )
            .unwrap();
        assert_eq!(streamed.report.spill_run_count, 0);
        assert_eq!(
            streamed.manifest.entry_count,
            reference.manifest.entry_count
        );
        assert_eq!(
            streamed.manifest.block_count,
            reference.manifest.block_count
        );
        assert_eq!(
            streamed.manifest.definitions,
            reference.manifest.definitions
        );
        assert_eq!(
            streamed.manifest.artifact_sha256,
            reference.manifest.artifact_sha256
        );

        let cache = Arc::new(SegmentCache::new(1024 * 1024));
        let reader = PersistentPropertyProjectionReader::open(
            &stream_path,
            streamed.manifest,
            stream_tree,
            cache,
            StoreId(1),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();
        let scrub = reader.deep_scrub().unwrap();
        assert_eq!(
            scrub.projection_entries_checked,
            reference.manifest.entry_count
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn incremental_reuse_copies_clean_blocks_skips_all_clean_scan_and_fails_closed_on_corruption() {
        let root = checkpoint_unit_directory();
        let definitions = vec![
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "k".to_string(),
                kind: PersistentPropertyProjectionKind::Equality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(2),
                property: "doc_k".to_string(),
                kind: PersistentPropertyProjectionKind::Equality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(3),
                property: "w".to_string(),
                kind: PersistentPropertyProjectionKind::RelationshipRange,
                complete: false,
            },
        ];
        let mut gen1_records = Vec::new();
        for idx in 1..=20u64 {
            gen1_records.push(PersistentPropertyProjectionRecord::Node(NodeRecord {
                id: NodeId(idx),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("k".to_string(), Value::Int(idx as i64))]),
            }));
            gen1_records.push(PersistentPropertyProjectionRecord::Node(NodeRecord {
                id: NodeId(100 + idx),
                labels: BTreeSet::from([LabelId(2)]),
                properties: BTreeMap::from([("doc_k".to_string(), Value::Int(idx as i64))]),
            }));
            gen1_records.push(PersistentPropertyProjectionRecord::Relationship(
                RelRecord {
                    id: RelId(idx),
                    source: NodeId(idx),
                    target: NodeId(100 + idx),
                    rel_type: RelTypeId(3),
                    properties: BTreeMap::from([("w".to_string(), Value::Int((idx * 10) as i64))]),
                },
            ));
        }

        let config = PersistentPropertyProjectionConfig {
            target_block_bytes: NonZeroU64::new(512).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let writer = PersistentPropertyProjectionWriter::new(config);
        let gen1_path = root.join("gen-1.hawdb");
        let gen1_tree = PersistentPropertyProjectionDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                root.join("desc-1.pages.hawdb"),
                root.join("desc-1.root.hawdb"),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let gen1 = writer
            .write_fallible(
                &gen1_path,
                ManifestGeneration(1),
                1,
                definitions.clone(),
                gen1_records.clone().into_iter().map(Ok),
                gen1_tree.clone(),
            )
            .unwrap();
        let cache = Arc::new(SegmentCache::new(1024 * 1024));
        let gen1_reader = PersistentPropertyProjectionReader::open(
            &gen1_path,
            gen1.manifest.clone(),
            gen1_tree,
            Arc::clone(&cache),
            StoreId(1),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();

        // Gen 2: mutate LabelId(1), reuse LabelId(2) and RelTypeId(3).
        let mut gen2_records = gen1_records;
        gen2_records.push(PersistentPropertyProjectionRecord::Node(NodeRecord {
            id: NodeId(999),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([("k".to_string(), Value::Int(999))]),
        }));
        let reuse_partial = PersistentPropertyProjectionReuse {
            previous: &gen1_reader,
            reusable_definitions: BTreeSet::from([
                (
                    PersistentPropertyProjectionKind::Equality,
                    LabelId(2),
                    "doc_k".to_string(),
                ),
                (
                    PersistentPropertyProjectionKind::RelationshipRange,
                    LabelId(3),
                    "w".to_string(),
                ),
            ]),
        };
        let gen2_path = root.join("gen-2.hawdb");
        let gen2_tree = PersistentPropertyProjectionDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                root.join("desc-2.pages.hawdb"),
                root.join("desc-2.root.hawdb"),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let gen2 = writer
            .write_checkpoint_steps_with_reuse(
                &gen2_path,
                ManifestGeneration(2),
                2,
                definitions.clone(),
                gen2_records.into_iter().map(|r| Ok(Some(r))),
                gen2_tree.clone(),
                Some(&reuse_partial),
            )
            .unwrap();
        assert_eq!(gen2.manifest.entry_count, 61);
        let gen2_reader = PersistentPropertyProjectionReader::open(
            &gen2_path,
            gen2.manifest.clone(),
            gen2_tree,
            Arc::clone(&cache),
            StoreId(2),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();
        gen2_reader.deep_scrub().unwrap();
        let mut hits = Vec::new();
        gen2_reader
            .scan_equality_candidates(LabelId(1), "k", &Value::Int(999), |id| {
                hits.push(id);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(hits, vec![NodeId(999)]);
        let mut doc_hits = Vec::new();
        gen2_reader
            .scan_equality_candidates(LabelId(2), "doc_k", &Value::Int(7), |id| {
                doc_hits.push(id);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(doc_hits, vec![NodeId(107)]);

        // Gen 3: all definitions reusable -> input iterator is never polled.
        let reuse_all = PersistentPropertyProjectionReuse {
            previous: &gen2_reader,
            reusable_definitions: BTreeSet::from([
                (
                    PersistentPropertyProjectionKind::Equality,
                    LabelId(1),
                    "k".to_string(),
                ),
                (
                    PersistentPropertyProjectionKind::Equality,
                    LabelId(2),
                    "doc_k".to_string(),
                ),
                (
                    PersistentPropertyProjectionKind::RelationshipRange,
                    LabelId(3),
                    "w".to_string(),
                ),
            ]),
        };
        let gen3_path = root.join("gen-3.hawdb");
        let gen3_tree = PersistentPropertyProjectionDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                root.join("desc-3.pages.hawdb"),
                root.join("desc-3.root.hawdb"),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let panicked_iter = std::iter::from_fn(
            || -> Option<Result<Option<PersistentPropertyProjectionRecord>, PersistentPropertyProjectionError>> {
                panic!("all-clean reuse must not scan source records")
            },
        );
        let gen3 = writer
            .write_checkpoint_steps_with_reuse(
                &gen3_path,
                ManifestGeneration(3),
                3,
                definitions.clone(),
                panicked_iter,
                gen3_tree.clone(),
                Some(&reuse_all),
            )
            .unwrap();
        assert_eq!(gen3.report.input_record_count, 0);
        assert_eq!(gen3.manifest.entry_count, 61);
        let gen3_reader = PersistentPropertyProjectionReader::open(
            &gen3_path,
            gen3.manifest,
            gen3_tree,
            Arc::clone(&cache),
            StoreId(3),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();
        gen3_reader.deep_scrub().unwrap();

        // Corrupt a reused block in gen 1 and verify reuse fails closed.
        let mut corrupt_file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&gen1_path)
            .unwrap();
        let file_len = corrupt_file.metadata().unwrap().len();
        let corrupt_pos = file_len - 1;
        corrupt_file.seek(SeekFrom::Start(corrupt_pos)).unwrap();
        let mut byte = [0u8; 1];
        corrupt_file.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xff;
        corrupt_file.seek(SeekFrom::Start(corrupt_pos)).unwrap();
        corrupt_file.write_all(&byte).unwrap();
        corrupt_file.sync_all().unwrap();

        let gen4_path = root.join("gen-4.hawdb");
        let gen4_tree = PersistentPropertyProjectionDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                root.join("desc-4.pages.hawdb"),
                root.join("desc-4.root.hawdb"),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let err = writer
            .write_checkpoint_steps_with_reuse(
                &gen4_path,
                ManifestGeneration(4),
                4,
                definitions,
                std::iter::empty::<
                    Result<
                        Option<PersistentPropertyProjectionRecord>,
                        PersistentPropertyProjectionError,
                    >,
                >(),
                gen4_tree,
                Some(&reuse_partial),
            )
            .unwrap_err();
        assert!(
            matches!(err, PersistentPropertyProjectionError::Corrupt(_)),
            "expected Corrupt when reused block fails checksum, got {err:?}"
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn incremental_reuse_streams_many_small_blocks_under_tiny_budget_and_cancels_cleanly() {
        use crate::background::CheckpointWorkProbe;
        use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};

        let root = checkpoint_unit_directory();
        let definitions = vec![
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(1),
                property: "dirty_k".to_string(),
                kind: PersistentPropertyProjectionKind::Equality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(2),
                property: "clean_k".to_string(),
                kind: PersistentPropertyProjectionKind::Equality,
                complete: false,
            },
        ];

        // Generate 160 clean records with tiny target_block_bytes (128B) -> dozens of small blocks.
        let mut gen1_records = Vec::new();
        for idx in 1..=160u64 {
            gen1_records.push(PersistentPropertyProjectionRecord::Node(NodeRecord {
                id: NodeId(1000 + idx),
                labels: BTreeSet::from([LabelId(2)]),
                properties: BTreeMap::from([(
                    "clean_k".to_string(),
                    Value::String(format!("clean-value-{idx:04}")),
                )]),
            }));
        }
        gen1_records.push(PersistentPropertyProjectionRecord::Node(NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([("dirty_k".to_string(), Value::Int(1))]),
        }));

        let tiny_config = PersistentPropertyProjectionConfig {
            target_block_bytes: NonZeroU64::new(128).unwrap(),
            memory_budget_bytes: NonZeroU64::new(1024).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let writer = PersistentPropertyProjectionWriter::new(tiny_config);
        let gen1_path = root.join("tiny-gen-1.hawdb");
        let gen1_tree = PersistentPropertyProjectionDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                root.join("tiny-desc-1.pages.hawdb"),
                root.join("tiny-desc-1.root.hawdb"),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let gen1 = writer
            .write_fallible(
                &gen1_path,
                ManifestGeneration(1),
                1,
                definitions.clone(),
                gen1_records.clone().into_iter().map(Ok),
                gen1_tree.clone(),
            )
            .unwrap();
        assert!(
            gen1.manifest.block_count >= 40,
            "expected many small blocks (>= 40), got {}",
            gen1.manifest.block_count
        );

        let cache = Arc::new(SegmentCache::new(1024 * 1024));
        let gen1_reader = PersistentPropertyProjectionReader::open(
            &gen1_path,
            gen1.manifest.clone(),
            gen1_tree,
            Arc::clone(&cache),
            StoreId(1),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();

        // Gen 2: add one dirty node on LabelId(1), reuse all >=40 clean blocks on LabelId(2).
        let mut gen2_records = gen1_records;
        gen2_records.push(PersistentPropertyProjectionRecord::Node(NodeRecord {
            id: NodeId(2),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([("dirty_k".to_string(), Value::Int(2))]),
        }));
        let reuse = PersistentPropertyProjectionReuse {
            previous: &gen1_reader,
            reusable_definitions: BTreeSet::from([(
                PersistentPropertyProjectionKind::Equality,
                LabelId(2),
                "clean_k".to_string(),
            )]),
        };

        // Reference full rebuild for gen 2.
        let ref_path = root.join("tiny-ref-2.hawdb");
        let ref_tree = PersistentPropertyProjectionDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                root.join("tiny-ref-desc-2.pages.hawdb"),
                root.join("tiny-ref-desc-2.root.hawdb"),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let reference = writer
            .write_fallible(
                &ref_path,
                ManifestGeneration(2),
                2,
                definitions.clone(),
                gen2_records.clone().into_iter().map(Ok),
                ref_tree,
            )
            .unwrap();

        // Exercise mid-scan cancellation during both prepare_reuse_definitions and emission,
        // asserting exact stop unit and zero partial artifact/descriptor publication.
        let scheduler = LocalQosScheduler::new(LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(4),
            ..LocalQosPolicy::default()
        });
        for (attempt, limit) in [10usize, 25, 220].into_iter().enumerate() {
            let probe = Arc::new(CheckpointWorkProbe::default());
            probe.cancel_after.store(limit, Ordering::SeqCst);
            let cancel_path = root.join(format!("tiny-cancel-{attempt}.hawdb"));
            let cancel_pages = root.join(format!("tiny-cancel-{attempt}.pages.hawdb"));
            let cancel_root = root.join(format!("tiny-cancel-{attempt}.root.hawdb"));
            let cancel_tree = PersistentPropertyProjectionDescriptorTree::new(
                GraphDescriptorTreePaths::new(cancel_pages.clone(), cancel_root.clone()),
                GraphDescriptorTreeBuildConfig::default(),
            );
            let err = PersistentPropertyProjectionWriter::new(tiny_config)
                .with_work_context(probe.context(scheduler.clone()))
                .write_checkpoint_steps_with_reuse(
                    &cancel_path,
                    ManifestGeneration(2),
                    2,
                    definitions.clone(),
                    gen2_records.clone().into_iter().map(|r| Ok(Some(r))),
                    cancel_tree,
                    Some(&reuse),
                )
                .unwrap_err();
            assert!(
                matches!(err, PersistentPropertyProjectionError::Work(_)),
                "attempt {attempt} (limit {limit}) expected cancellation error, got {err:?}"
            );
            assert_eq!(probe.completed.load(Ordering::SeqCst), limit);
            assert!(!cancel_path.exists());
            assert!(!cancel_path.with_extension("hawdb.tmp").exists());
            assert!(!cancel_pages.exists());
            assert!(!cancel_root.exists());
            probe.assert_released(&scheduler);
        }

        // Retry completes under the tiny budget and matches the full rebuild byte-for-byte.
        let probe = Arc::new(CheckpointWorkProbe::default());
        let reused_path = root.join("tiny-reused-2.hawdb");
        let reused_tree = PersistentPropertyProjectionDescriptorTree::new(
            GraphDescriptorTreePaths::new(
                root.join("tiny-reused-desc-2.pages.hawdb"),
                root.join("tiny-reused-desc-2.root.hawdb"),
            ),
            GraphDescriptorTreeBuildConfig::default(),
        );
        let reused = PersistentPropertyProjectionWriter::new(tiny_config)
            .with_work_context(probe.context(scheduler.clone()))
            .write_checkpoint_steps_with_reuse(
                &reused_path,
                ManifestGeneration(2),
                2,
                definitions,
                gen2_records.into_iter().map(|r| Ok(Some(r))),
                reused_tree.clone(),
                Some(&reuse),
            )
            .unwrap();
        probe.assert_released(&scheduler);
        assert_eq!(reused.manifest.entry_count, reference.manifest.entry_count);
        assert_eq!(reused.manifest.block_count, reference.manifest.block_count);
        assert_eq!(reused.manifest.definitions, reference.manifest.definitions);
        assert_eq!(
            reused.manifest.artifact_sha256,
            reference.manifest.artifact_sha256
        );

        let reused_reader = PersistentPropertyProjectionReader::open(
            &reused_path,
            reused.manifest,
            reused_tree,
            cache,
            StoreId(2),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();
        reused_reader.deep_scrub().unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn writer_refuses_tight_checkpoint_memory_budget_and_releases_permits() {
        use crate::background::checkpoint_charge_tests::BudgetController;
        use std::sync::atomic::Ordering;

        let root = checkpoint_unit_directory();
        let path = root.join("projection.hawdb");
        let config = PersistentPropertyProjectionConfig {
            memory_budget_bytes: NonZeroU64::new(4096).unwrap(),
            target_block_bytes: NonZeroU64::new(512).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let definitions = vec![checkpoint_unit_definitions().remove(0)];
        let records = (0..128u64).map(|index| {
            Ok(PersistentPropertyProjectionRecord::Node(node(
                index + 1,
                index as i64,
                "",
            )))
        });

        let tight = BudgetController::new(64);
        let error = PersistentPropertyProjectionWriter::new(config)
            .with_work_context(tight.work())
            .write_fallible(
                &path,
                ManifestGeneration(1),
                1,
                definitions.clone(),
                records.clone(),
                PersistentPropertyProjectionDescriptorTree::new(
                    test_descriptor_paths(&root, "projection"),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap_err();
        assert!(
            matches!(
                error,
                PersistentPropertyProjectionError::Work(CheckpointWorkError::Memory(_))
            ),
            "expected typed checkpoint memory error, got {error:?}"
        );
        assert!(tight.denials.load(Ordering::SeqCst) >= 1);
        assert_eq!(tight.live.load(Ordering::SeqCst), 0);
        assert!(!path.exists());
        assert!(!path.with_extension("hawdb.tmp").exists());

        let ample = BudgetController::new(u64::MAX);
        let output = PersistentPropertyProjectionWriter::new(config)
            .with_work_context(ample.work())
            .write_fallible(
                &path,
                ManifestGeneration(1),
                1,
                definitions,
                records,
                PersistentPropertyProjectionDescriptorTree::new(
                    test_descriptor_paths(&root, "projection-ok"),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap();
        assert_eq!(output.report.input_record_count, 128);
        assert!(ample.peak.load(Ordering::SeqCst) > 0);
        assert_eq!(ample.live.load(Ordering::SeqCst), 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn equality_seek_uses_sparse_block_directory_and_handles_stride_boundary_duplicates() {
        let root = checkpoint_unit_directory();
        let path = root.join("projection.hawdb");
        let desc = test_descriptor_paths(&root, "projection");
        let definitions = vec![PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property: "k".to_string(),
            kind: PersistentPropertyProjectionKind::Equality,
            complete: true,
        }];
        let config = PersistentPropertyProjectionConfig {
            target_block_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        // 512 entries in one block (8 strides of 64), with a duplicate run
        // spanning stride boundary 63..=65 and a missing gap key (105).
        let records = (0..512u64).map(|i| {
            let key = if (62..=66).contains(&i) {
                100
            } else if i > 66 {
                (i as i64) * 2
            } else {
                i as i64
            };
            Ok(PersistentPropertyProjectionRecord::Node(NodeRecord {
                id: NodeId(i + 1),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("k".to_string(), Value::Int(key))]),
            }))
        });
        let output = PersistentPropertyProjectionWriter::new(config)
            .write_fallible(
                &path,
                ManifestGeneration(1),
                1,
                definitions,
                records,
                PersistentPropertyProjectionDescriptorTree::new(
                    desc.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap();
        assert_eq!(output.manifest.block_count, 1);
        let reader = PersistentPropertyProjectionReader::open(
            &path,
            output.manifest,
            PersistentPropertyProjectionDescriptorTree::new(
                desc,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(2041),
            NonZeroU64::new(1024 * 1024).unwrap(),
        )
        .unwrap();

        // Cold read performs full validation and populates the directory cache.
        let mut cold_hits = Vec::new();
        let (cold_report, _) = reader
            .scan_equality_candidates(LabelId(1), "k", &Value::Int(0), |id| {
                cold_hits.push(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(cold_hits, vec![1]);
        assert_eq!(cold_report.entries_decoded, 512);

        // Warm duplicate run spanning stride boundary 63..=65.
        let mut dup_hits = Vec::new();
        let (dup_report, _) = reader
            .scan_equality_candidates(LabelId(1), "k", &Value::Int(100), |id| {
                dup_hits.push(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(dup_hits, vec![63, 64, 65, 66, 67]);
        assert!(
            dup_report.entries_decoded < 100,
            "expected sparse directory seek, decoded {}",
            dup_report.entries_decoded
        );

        // Warm Stop mid-duplicate-run returns only the first match and exits early.
        let mut stop_hits = Vec::new();
        let (stop_report, stop_control) = reader
            .scan_equality_candidates(LabelId(1), "k", &Value::Int(100), |id| {
                stop_hits.push(id.0);
                Ok(CanonicalScanControl::Stop)
            })
            .unwrap();
        assert_eq!(stop_control, CanonicalScanControl::Stop);
        assert_eq!(stop_hits, vec![63]);
        assert!(stop_report.entries_decoded < 100);

        // Warm miss strictly inside [min_key, max_key].
        let mut miss_hits = Vec::new();
        let (miss_report, _) = reader
            .scan_equality_candidates(LabelId(1), "k", &Value::Int(105), |id| {
                miss_hits.push(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert!(miss_hits.is_empty());
        assert!(miss_report.entries_decoded < 100);

        // Warm last entry.
        let mut last_hits = Vec::new();
        let (last_report, _) = reader
            .scan_equality_candidates(LabelId(1), "k", &Value::Int(511 * 2), |id| {
                last_hits.push(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(last_hits, vec![512]);
        assert!(last_report.entries_decoded < 100);

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn newer_property_projection_magics_return_typed_unsupported_format() {
        let descriptor_error =
            PersistentPropertyProjectionBlockDescriptor::decode_descriptor_tree_entry(
                b"",
                b"SKPPDSC2",
            )
            .expect_err("SKPPDSC2 must refuse");
        assert!(matches!(
            descriptor_error,
            PersistentPropertyProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::PROPERTY_PROJECTION_FORMAT,
                    found: 2,
                    supported: 1,
                }
            )
        ));
        let descriptor = PersistentPropertyProjectionBlockDescriptor {
            block_id: 1,
            kind: PersistentPropertyProjectionKind::Equality,
            label_id: LabelId(1),
            property: "name".to_string(),
            offset: 0,
            length: NonZeroU64::new(1).unwrap(),
            entry_count: 0,
            min_key: Value::Null,
            max_key: Value::Null,
            content_digest: content_digest(b""),
        };
        let block_error =
            validate_projection_block_header(b"SKNIDX02", ManifestGeneration(1), &descriptor)
                .expect_err("SKNIDX02 must refuse");
        assert!(matches!(
            block_error,
            PersistentPropertyProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::PROPERTY_PROJECTION_FORMAT,
                    found: 2,
                    supported: 1,
                }
            )
        ));
        let dir = std::env::temp_dir().join(format!("hawdb-sknidxr-v2-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let run_path = dir.join("run.bin");
        fs::write(&run_path, b"SKNIDXR2").unwrap();
        let run_error = ProjectionRunReader::open(&run_path, NonZeroU64::new(64).unwrap())
            .err()
            .expect("SKNIDXR2 must refuse");
        assert!(matches!(
            run_error,
            PersistentPropertyProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::PROPERTY_PROJECTION_FORMAT,
                    found: 2,
                    supported: 1,
                }
            )
        ));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn relationship_equality_mixed_variants_serve_range_queries_without_false_pruning() {
        let root = checkpoint_unit_directory();
        let path = root.join("mixed-rel-eq.hawdb");
        let descriptor_paths = test_descriptor_paths(&root, "mixed-rel-eq");
        let definitions = vec![PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property: "v".to_string(),
            kind: PersistentPropertyProjectionKind::RelationshipEquality,
            complete: false,
        }];
        let parse_temporal = |tag: &str, text: &str| {
            hawdb_core::temporal::from_json_tag(tag, text)
                .unwrap()
                .unwrap()
        };
        let values = vec![
            Value::Null,
            Value::Bool(false),
            Value::Bool(true),
            Value::Int(-10),
            Value::Int(5),
            Value::Int(20),
            Value::Float(-0.5),
            Value::Float(5.0),
            Value::Float(20.5),
            Value::String("a".to_string()),
            Value::String("m".to_string()),
            Value::String("z".to_string()),
            Value::Binary(vec![1, 2, 3]),
            Value::List(vec![Value::Int(1), Value::Int(2)]),
            Value::Map(BTreeMap::from([("k".to_string(), Value::Int(1))])),
            parse_temporal("$date", "2024-01-10"),
            parse_temporal("$date", "2024-06-15"),
            parse_temporal("$localtime", "08:30:00"),
            parse_temporal("$localdatetime", "2024-06-15T08:30:00"),
            parse_temporal("$datetime", "2024-01-10T00:00:00Z"),
            parse_temporal("$datetime", "2024-06-15T12:00:00Z"),
            parse_temporal("$duration", "P1DT2H"),
            Value::Decimal("-100.50".parse().unwrap()),
            Value::Decimal("5.00".parse().unwrap()),
            Value::Decimal("9007199254740993.01".parse().unwrap()),
        ];
        let records = values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let mut rel = relationship(index as u64 + 1, 0);
                rel.properties.insert("v".to_string(), value.clone());
                PersistentPropertyProjectionRecord::Relationship(rel)
            })
            .collect::<Vec<_>>();
        let config = PersistentPropertyProjectionConfig {
            target_block_bytes: NonZeroU64::new(256).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let output = PersistentPropertyProjectionWriter::new(config)
            .write_fallible(
                &path,
                ManifestGeneration(1),
                1,
                definitions,
                records.into_iter().map(Ok),
                PersistentPropertyProjectionDescriptorTree::new(
                    descriptor_paths.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap();
        assert!(
            output.manifest.block_count >= 3,
            "expected mixed variants to span multiple blocks, got {}",
            output.manifest.block_count
        );
        assert!(output
            .manifest
            .definitions
            .iter()
            .all(|d| d.kind == PersistentPropertyProjectionKind::RelationshipEquality));
        assert!(output.manifest.supports_relationship(
            RelTypeId(1),
            "v",
            PersistentPropertyProjectionKind::RelationshipEquality,
        ));
        assert!(output.manifest.supports_relationship(
            RelTypeId(1),
            "v",
            PersistentPropertyProjectionKind::RelationshipRange,
        ));

        let reader = PersistentPropertyProjectionReader::open(
            &path,
            output.manifest,
            PersistentPropertyProjectionDescriptorTree::new(
                descriptor_paths,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(91),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();

        let queries = [
            // Cross-numeric ranges (Int / Float / Decimal)
            (Some((Value::Int(5), true)), Some((Value::Int(20), true))),
            (
                Some((Value::Int(5), false)),
                Some((Value::Float(20.5), true)),
            ),
            (
                Some((Value::Decimal("-100.50".parse().unwrap()), true)),
                Some((Value::Float(5.0), true)),
            ),
            (Some((Value::Int(100), false)), None),
            (None, Some((Value::Float(-0.5), false))),
            // String ranges (including below-min / above-max pruning)
            (
                Some((Value::String("b".to_string()), true)),
                Some((Value::String("y".to_string()), true)),
            ),
            (None, Some((Value::String("0".to_string()), true))),
            (Some((Value::String("zz".to_string()), true)), None),
            // Temporal ranges
            (
                Some((parse_temporal("$date", "2024-01-10"), false)),
                Some((parse_temporal("$date", "2024-12-31"), true)),
            ),
            (
                Some((parse_temporal("$datetime", "2024-01-01T00:00:00Z"), true)),
                Some((parse_temporal("$datetime", "2024-06-15T12:00:00Z"), false)),
            ),
            // Non-range bounds must return empty without leaking non-range variants
            (
                Some((Value::Bool(false), true)),
                Some((Value::Bool(true), true)),
            ),
            (
                Some((parse_temporal("$duration", "PT1S"), true)),
                Some((parse_temporal("$duration", "P10D"), true)),
            ),
        ];
        let mut saw_pruned_block = false;
        for (lower, upper) in queries {
            let mut expected = values
                .iter()
                .enumerate()
                .filter(|(_, value)| {
                    is_range_value(value)
                        && range_bounds_match(value, lower.as_ref(), upper.as_ref())
                })
                .map(|(index, _)| index as u64 + 1)
                .collect::<Vec<_>>();
            expected.sort_unstable();

            let mut actual = Vec::new();
            let (report, _) = reader
                .scan_relationship_range_candidates(
                    RelTypeId(1),
                    "v",
                    lower.as_ref(),
                    upper.as_ref(),
                    |id| {
                        actual.push(id.0);
                        Ok(CanonicalScanControl::Continue)
                    },
                )
                .unwrap();
            actual.sort_unstable();
            assert_eq!(actual, expected, "range {lower:?}..{upper:?}");
            assert_eq!(report.candidates_returned, expected.len() as u64);
            if report.blocks_pruned > 0 {
                saw_pruned_block = true;
            }

            let (estimate, estimate_report) = reader
                .estimate_relationship_range_entries(
                    RelTypeId(1),
                    "v",
                    lower.as_ref(),
                    upper.as_ref(),
                )
                .unwrap();
            assert!(
                estimate >= expected.len() as u64,
                "estimate {estimate} < exact {} for {lower:?}..{upper:?}",
                expected.len()
            );
            assert!(estimate <= values.len() as u64);
            assert_eq!(estimate_report.blocks_pruned, report.blocks_pruned);
        }
        assert!(
            saw_pruned_block,
            "expected at least one out-of-range query to prune blocks in kind 5"
        );
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn relationship_range_prefers_legacy_kind_6_and_reads_legacy_only_artifacts() {
        let root = checkpoint_unit_directory();
        // Part A: Artifact with legacy kind=6 only (no kind=5).
        let legacy_path = root.join("legacy-only.hawdb");
        let legacy_desc = test_descriptor_paths(&root, "legacy-only");
        let legacy_defs = vec![PersistentPropertyProjectionDefinition {
            label_id: LabelId(2),
            property: "w".to_string(),
            kind: PersistentPropertyProjectionKind::RelationshipRange,
            complete: false,
        }];
        let legacy_records = (1..=3u64)
            .map(|id| {
                let mut rel = relationship(id + 200, 0);
                rel.rel_type = RelTypeId(2);
                rel.properties
                    .insert("w".to_string(), Value::Int((id * 10) as i64));
                PersistentPropertyProjectionRecord::Relationship(rel)
            })
            .collect::<Vec<_>>();
        let legacy_out =
            PersistentPropertyProjectionWriter::new(PersistentPropertyProjectionConfig::default())
                .write_fallible(
                    &legacy_path,
                    ManifestGeneration(1),
                    1,
                    legacy_defs,
                    legacy_records.into_iter().map(Ok),
                    PersistentPropertyProjectionDescriptorTree::new(
                        legacy_desc.clone(),
                        GraphDescriptorTreeBuildConfig::default(),
                    ),
                )
                .unwrap();
        assert!(legacy_out.manifest.supports_relationship(
            RelTypeId(2),
            "w",
            PersistentPropertyProjectionKind::RelationshipRange,
        ));
        assert!(!legacy_out.manifest.supports_relationship(
            RelTypeId(2),
            "w",
            PersistentPropertyProjectionKind::RelationshipEquality,
        ));
        let legacy_reader = PersistentPropertyProjectionReader::open(
            &legacy_path,
            legacy_out.manifest,
            PersistentPropertyProjectionDescriptorTree::new(
                legacy_desc,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(92),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();
        let mut legacy_hits = Vec::new();
        legacy_reader
            .scan_relationship_range_candidates(
                RelTypeId(2),
                "w",
                Some(&(Value::Int(15), true)),
                Some(&(Value::Int(30), true)),
                |id| {
                    legacy_hits.push(id.0);
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(legacy_hits, vec![202, 203]);
        let (legacy_estimate, _) = legacy_reader
            .estimate_relationship_range_entries(
                RelTypeId(2),
                "w",
                Some(&(Value::Int(15), true)),
                Some(&(Value::Int(30), true)),
            )
            .unwrap();
        assert_eq!(legacy_estimate, 3);
        drop(legacy_reader);

        // Part B: Artifact with both kind=5 and kind=6 where kind=6 has a distinct
        // block count / entry set (via a non-range value excluded from kind=6).
        // Verify range scans & estimates select kind=6 over kind=5.
        let both_path = root.join("both-kinds.hawdb");
        let both_desc = test_descriptor_paths(&root, "both-kinds");
        let both_defs = vec![
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(3),
                property: "w".to_string(),
                kind: PersistentPropertyProjectionKind::RelationshipEquality,
                complete: false,
            },
            PersistentPropertyProjectionDefinition {
                label_id: LabelId(3),
                property: "w".to_string(),
                kind: PersistentPropertyProjectionKind::RelationshipRange,
                complete: false,
            },
        ];
        let mut both_records = Vec::new();
        for (id, value) in [
            (301, Value::Null),
            (302, Value::Bool(true)),
            (303, Value::Int(10)),
            (304, Value::Int(20)),
        ] {
            let mut rel = relationship(id, 0);
            rel.rel_type = RelTypeId(3);
            rel.properties.insert("w".to_string(), value);
            both_records.push(PersistentPropertyProjectionRecord::Relationship(rel));
        }
        let both_out =
            PersistentPropertyProjectionWriter::new(PersistentPropertyProjectionConfig::default())
                .write_fallible(
                    &both_path,
                    ManifestGeneration(2),
                    2,
                    both_defs,
                    both_records.into_iter().map(Ok),
                    PersistentPropertyProjectionDescriptorTree::new(
                        both_desc.clone(),
                        GraphDescriptorTreeBuildConfig::default(),
                    ),
                )
                .unwrap();
        let both_reader = PersistentPropertyProjectionReader::open(
            &both_path,
            both_out.manifest,
            PersistentPropertyProjectionDescriptorTree::new(
                both_desc,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(93),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();
        assert_eq!(
            both_reader.resolve_relationship_range_kind(RelTypeId(3), "w"),
            PersistentPropertyProjectionKind::RelationshipRange
        );
        let (both_estimate, _) = both_reader
            .estimate_relationship_range_entries(
                RelTypeId(3),
                "w",
                Some(&(Value::Int(10), true)),
                Some(&(Value::Int(20), true)),
            )
            .unwrap();
        // kind=6 excludes Null and Bool(true), so it holds only the 2 Int entries.
        assert_eq!(both_estimate, 2);
        let mut both_hits = Vec::new();
        both_reader
            .scan_relationship_range_candidates(
                RelTypeId(3),
                "w",
                Some(&(Value::Int(10), true)),
                Some(&(Value::Int(20), true)),
                |id| {
                    both_hits.push(id.0);
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(both_hits, vec![303, 304]);
        drop(both_reader);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn borrowed_resident_writer_matches_owned_artifact_bytes_and_signed_zero_bounds() {
        let root = std::env::temp_dir().join(format!(
            "hawdb_borrowed_resident_writer_parity_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let defs = vec![PersistentPropertyProjectionDefinition {
            kind: PersistentPropertyProjectionKind::Equality,
            label_id: LabelId(1),
            property: "v".to_string(),
            complete: true,
        }];
        let mut prop_index = crate::graph_index::NodePropertyIndex::default();
        let values = [
            Value::Float(-0.0),
            Value::Float(0.0),
            Value::Int(1),
            Value::Int(1),
            Value::Float(1.0),
            Value::String("hello".to_string()),
        ];
        let mut records = Vec::new();
        for (idx, value) in values.into_iter().enumerate() {
            let id = NodeId(idx as u64 + 1);
            prop_index
                .entry_or_default((LabelId(1), Arc::<str>::from("v"), value.clone()))
                .insert(id);
            let mut n = node(id.0, 1, "");
            n.labels = BTreeSet::from([LabelId(1)]);
            n.properties.insert("v".to_string(), value);
            records.push(PersistentPropertyProjectionRecord::Node(n));
        }

        let config = PersistentPropertyProjectionConfig {
            target_block_bytes: NonZeroU64::new(96).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let owned_path = root.join("owned.hawdb");
        let owned_desc = test_descriptor_paths(&root, "owned");
        let owned_out = PersistentPropertyProjectionWriter::new(config)
            .write_fallible(
                &owned_path,
                ManifestGeneration(1),
                1,
                defs.clone(),
                records.into_iter().map(Ok),
                PersistentPropertyProjectionDescriptorTree::new(
                    owned_desc.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap();

        let res_path = root.join("resident.hawdb");
        let res_desc = test_descriptor_paths(&root, "resident");
        let empty_comp = crate::graph_index::CompositePropertyIndex::default();
        let empty_ft = crate::graph_index::FullTextPropertyIndex::default();
        let empty_rel = crate::graph_index::RelationshipPropertyIndex::default();
        let res_out = PersistentPropertyProjectionWriter::new(config)
            .write_from_resident_indexes(
                &res_path,
                ManifestGeneration(1),
                1,
                defs,
                ResidentPropertyProjectionIndexes {
                    property_index: &prop_index,
                    composite_property_index: &empty_comp,
                    full_text_property_index: &empty_ft,
                    relationship_property_index: &empty_rel,
                    input_record_count: 6,
                },
                PersistentPropertyProjectionDescriptorTree::new(
                    res_desc.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap();

        assert_eq!(fs::read(&owned_path).unwrap(), fs::read(&res_path).unwrap());
        assert_eq!(
            fs::read(&owned_desc.page_artifact).unwrap(),
            fs::read(&res_desc.page_artifact).unwrap()
        );
        assert_eq!(
            owned_out.manifest.artifact_sha256,
            res_out.manifest.artifact_sha256
        );
        assert_eq!(owned_out.manifest.entry_count, res_out.manifest.entry_count);
        assert_eq!(owned_out.manifest.block_count, res_out.manifest.block_count);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn entry_key_and_value_reuse_preserves_dedup_and_artifact_bytes() {
        // 1) Dedup + variant switching (-0.0 vs +0.0, String/Binary/List/scalar).
        let mk = |value: Value, id: u64| EntryKey {
            kind: PersistentPropertyProjectionKind::Equality,
            label_id: LabelId(1),
            property: "prop".to_string(),
            value,
            node_id: NodeId(id),
        };
        let sequence = vec![
            mk(Value::String("a".to_string()), 1),
            mk(Value::String("a".to_string()), 1), // dup
            mk(Value::String("b".to_string()), 2),
            mk(Value::Binary(vec![1, 2]), 3),
            mk(Value::Binary(vec![1, 2]), 3), // dup
            mk(Value::Binary(vec![1, 3]), 4),
            mk(
                Value::List(vec![Value::Int(1), Value::String("x".into())]),
                5,
            ),
            mk(
                Value::List(vec![Value::Int(1), Value::String("x".into())]),
                5,
            ), // dup
            mk(
                Value::List(vec![Value::Int(2), Value::String("y".into())]),
                6,
            ),
            mk(Value::List(vec![Value::Int(3)]), 7), // shorter list
            mk(Value::Int(9), 8),
            mk(Value::Float(-0.0), 9),
            mk(Value::Float(0.0), 10),
        ];
        let mut previous = None;
        let mut kept = Vec::new();
        for key in &sequence {
            if record_unique_entry_key(&mut previous, key) {
                kept.push(key.node_id.0);
            }
        }
        assert_eq!(kept, vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

        // 2) Fixed-width String dedup: exactly 2 allocations (property + value) across 500 keys.
        let str_keys: Vec<EntryKey> = (0..500)
            .map(|i| EntryKey {
                kind: PersistentPropertyProjectionKind::Equality,
                label_id: LabelId(1),
                property: "content".to_string(),
                value: Value::String(format!("entry-{i:08}-{}", "x".repeat(40))),
                node_id: NodeId(i as u64 + 1),
            })
            .collect();
        let mut prev_str = None;
        let obs = crate::test_allocator::AllocationObservation::start_all();
        for key in &str_keys {
            assert!(record_unique_entry_key(&mut prev_str, key));
        }
        let stats = obs.finish_stats();
        assert_eq!(
            stats.allocations, 2,
            "expected only 2 allocations (property + String value) for 500 fixed-width String keys"
        );

        // 3) Fixed-width Binary dedup: exactly 2 allocations across 500 keys.
        let bin_keys: Vec<EntryKey> = (0..500)
            .map(|i| {
                let mut bytes = vec![b'b'; 48];
                bytes[..8].copy_from_slice(&(i as u64).to_be_bytes());
                EntryKey {
                    kind: PersistentPropertyProjectionKind::Equality,
                    label_id: LabelId(1),
                    property: "payload".to_string(),
                    value: Value::Binary(bytes),
                    node_id: NodeId(i as u64 + 1),
                }
            })
            .collect();
        let mut prev_bin = None;
        let obs = crate::test_allocator::AllocationObservation::start_all();
        for key in &bin_keys {
            assert!(record_unique_entry_key(&mut prev_bin, key));
        }
        let stats = obs.finish_stats();
        assert_eq!(
            stats.allocations, 2,
            "expected only 2 allocations (property + Binary value) for 500 fixed-width Binary keys"
        );

        // 4) Fixed-width List([Int, String]) dedup: exactly 4 allocations (property + Vec + elem String + nothing else).
        let list_keys: Vec<EntryKey> = (0..500)
            .map(|i| EntryKey {
                kind: PersistentPropertyProjectionKind::CompositeEquality,
                label_id: LabelId(1),
                property: "composite".to_string(),
                value: Value::List(vec![
                    Value::Int(i as i64),
                    Value::String(format!("tag-{i:08}-{}", "z".repeat(20))),
                ]),
                node_id: NodeId(i as u64 + 1),
            })
            .collect();
        let mut prev_list = None;
        let obs = crate::test_allocator::AllocationObservation::start_all();
        for key in &list_keys {
            assert!(record_unique_entry_key(&mut prev_list, key));
        }
        let stats = obs.finish_stats();
        assert_eq!(
            stats.allocations, 3,
            "expected 3 allocations (property + List Vec + inner String) for 500 fixed-width List keys"
        );

        // 5) Artifact builder reuses block.max_key String buffer across 500 ascending String entries.
        let root = std::env::temp_dir().join(format!(
            "hawdb-prop-proj-reuse-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&root).unwrap();
        let defs = vec![PersistentPropertyProjectionDefinition {
            kind: PersistentPropertyProjectionKind::Equality,
            label_id: LabelId(1),
            property: "content".to_string(),
            complete: true,
        }];
        let config = PersistentPropertyProjectionConfig {
            target_block_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
            ..PersistentPropertyProjectionConfig::default()
        };
        let work = CheckpointWorkContext::default();
        let tree = GraphDescriptorTreeBuilder::create_with_work_context(
            test_descriptor_paths(&root, "t"),
            GraphDescriptorKind::PropertyProjection,
            1,
            1,
            DESCRIPTOR_ARTIFACT_ID,
            GraphDescriptorTreeBuildConfig::default(),
            work.clone(),
        )
        .unwrap();
        let file = File::create(root.join("t.hawdb")).unwrap();
        let mut builder =
            ProjectionArtifactBuilder::new(file, ManifestGeneration(1), defs, config, tree, work)
                .unwrap();
        let obs = crate::test_allocator::AllocationObservation::start_all();
        for key in &str_keys {
            builder
                .push_borrowed(
                    key.kind,
                    key.label_id,
                    &key.property,
                    &key.value,
                    key.node_id,
                )
                .unwrap();
        }
        let stats = obs.finish_stats();
        let prepared = builder.finish().unwrap();
        assert_eq!(prepared.entry_count, 500);
        assert!(
            stats.allocations <= 32,
            "expected reused max_key & scratch buffers to stay <= 32 allocs, got {}",
            stats.allocations
        );
        let _ = fs::remove_dir_all(&root);
    }
}
