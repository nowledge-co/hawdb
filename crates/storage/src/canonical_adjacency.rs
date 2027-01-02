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
use crate::canonical::CanonicalScanControl;
use crate::file_io::{self as fs, File};
use crate::graph_descriptor_tree::demand::{
    GraphDescriptorTreeDemandReader, GraphDescriptorTreeReadLimits, GraphDescriptorTreeReadReport,
    GraphDescriptorTreeScanControl,
};
use crate::{
    adjacency::{AdjacencyDirection, AdjacencyLayout},
    cache::{content_digest, ContentDigest, ManifestGeneration, SegmentCache, StoreId},
    durability::durable_replace_file,
    graph_descriptor_page::{GraphDescriptorKind, GraphDescriptorPageError},
    graph_descriptor_tree::{
        GraphDescriptorTreeArtifactMetadata, GraphDescriptorTreeBuildConfig,
        GraphDescriptorTreeBuilder, GraphDescriptorTreeError, GraphDescriptorTreePaths,
        GraphDescriptorTreeRootReader, GraphDescriptorTreeWriteOutput, PreparedGraphDescriptorTree,
    },
    scan::{FileSegmentRangeReader, SegmentRangeRead, SegmentReadError, SegmentReadRange},
    NodeId, RelRecord,
};
use hawdb_core::{RelTypeId, StorageFormatError, CANONICAL_ADJACENCY_FORMAT};
use hawdb_integrity::{Crc32cHasher, IntegrityHasher, Sha256Digest};
use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const ARTIFACT_MAGIC: &[u8; 16] = b"HAWDBADJACENCY02";
const ARTIFACT_FORMAT_VERSION: u16 = 2;
const BLOCK_MAGIC: &[u8; 8] = b"SKNADJ02";
const BLOCK_FORMAT_VERSION: u16 = 2;
const RUN_HEADER: &[u8; 8] = b"SKNADJR2";
const MANIFEST_FORMAT: &str = "HAWDB_CANONICAL_ADJACENCY_MANIFEST_V2";
const MANIFEST_FORMAT_VERSION: u16 = 2;
const ARTIFACT_ID: u64 = 0x534b_4144_4a41_4331;
pub const CANONICAL_ADJACENCY_DESCRIPTOR_ARTIFACT_ID: u64 = 0x534b_4744_4144_4a31;
const BLOCK_ID_BASE: u64 = 1 << 63;
const SPILL_ENTRY_BYTES: u64 = 1 + 8 + 4 + 8 + 8;
const BLOCK_HEADER_BYTES: usize = 44;
const SKIP_INTERVAL_RUNS: usize = 16;
const SKIP_ENTRY_BYTES: usize = 16;
const DESCRIPTOR_VALUE_MAGIC: &[u8; 8] = b"SKADDS02";
const DESCRIPTOR_VALUE_VERSION: u16 = 2;
const DESCRIPTOR_KEY_BYTES: usize = 29;
const DESCRIPTOR_VALUE_BYTES: usize = 96;

pub fn canonical_adjacency_descriptor_page_file(generation: u64) -> String {
    format!("adjacency-descriptors-{generation}.pages.hawdb")
}

pub fn canonical_adjacency_descriptor_root_file(generation: u64) -> String {
    format!("adjacency-descriptors-{generation}.root.hawdb")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanonicalAdjacencyConfig {
    pub memory_budget_bytes: NonZeroU64,
    pub max_spill_bytes: NonZeroU64,
    pub max_spill_runs: NonZeroUsize,
    pub max_merge_fan_in: NonZeroUsize,
    pub target_block_bytes: NonZeroU64,
    pub max_record_bytes: NonZeroU64,
    pub dense_degree_threshold: NonZeroUsize,
}

impl Default for CanonicalAdjacencyConfig {
    fn default() -> Self {
        Self {
            memory_budget_bytes: NonZeroU64::new(32 * 1024 * 1024)
                .expect("default adjacency memory budget is non-zero"),
            max_spill_bytes: NonZeroU64::new(4 * 1024 * 1024 * 1024 * 1024)
                .expect("default adjacency spill budget is non-zero"),
            max_spill_runs: NonZeroUsize::new(4_096)
                .expect("default adjacency run budget is non-zero"),
            max_merge_fan_in: NonZeroUsize::new(32)
                .expect("default adjacency merge fan-in is non-zero"),
            target_block_bytes: NonZeroU64::new(16 * 1024)
                .expect("default adjacency block size is non-zero"),
            max_record_bytes: NonZeroU64::new(16 * 1024 * 1024)
                .expect("default adjacency record size is non-zero"),
            dense_degree_threshold: NonZeroUsize::new(4_096)
                .expect("default dense degree threshold is non-zero"),
        }
    }
}

#[derive(Debug)]
pub enum CanonicalAdjacencyError {
    Io(std::io::Error),
    Read(SegmentReadError),
    DescriptorTree(GraphDescriptorTreeError),
    Work(CheckpointWorkError),
    UnsupportedFormat(StorageFormatError),
    Source(String),
    Corrupt(String),
    RecordTooLarge {
        record_bytes: u64,
        max_bytes: u64,
    },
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
    BlockTooLarge {
        block_bytes: u64,
        max_bytes: u64,
    },
}

impl Display for CanonicalAdjacencyError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => Display::fmt(error, formatter),
            Self::Read(error) => Display::fmt(error, formatter),
            Self::DescriptorTree(error) => Display::fmt(error, formatter),
            Self::Work(error) => Display::fmt(error, formatter),
            Self::UnsupportedFormat(error) => Display::fmt(error, formatter),
            Self::Source(message) | Self::Corrupt(message) => formatter.write_str(message),
            Self::RecordTooLarge {
                record_bytes,
                max_bytes,
            } => write!(
                formatter,
                "canonical adjacency record uses {record_bytes} bytes, exceeding {max_bytes}"
            ),
            Self::MemoryBudgetExceeded {
                required_bytes,
                max_bytes,
            } => write!(
                formatter,
                "canonical adjacency build requires {required_bytes} resident bytes, exceeding {max_bytes}"
            ),
            Self::SpillBudgetExceeded {
                required_bytes,
                max_bytes,
            } => write!(
                formatter,
                "canonical adjacency build requires {required_bytes} spill bytes, exceeding {max_bytes}"
            ),
            Self::SpillRunBudgetExceeded {
                required_runs,
                max_runs,
            } => write!(
                formatter,
                "canonical adjacency build requires {required_runs} spill runs, exceeding {max_runs}"
            ),
            Self::BlockTooLarge {
                block_bytes,
                max_bytes,
            } => write!(
                formatter,
                "canonical adjacency block uses {block_bytes} bytes, exceeding {max_bytes}"
            ),
        }
    }
}

impl Error for CanonicalAdjacencyError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Read(error) => Some(error),
            Self::DescriptorTree(error) => Some(error),
            Self::Work(error) => Some(error),
            Self::UnsupportedFormat(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for CanonicalAdjacencyError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<SegmentReadError> for CanonicalAdjacencyError {
    fn from(error: SegmentReadError) -> Self {
        Self::Read(error)
    }
}

impl From<GraphDescriptorTreeError> for CanonicalAdjacencyError {
    fn from(error: GraphDescriptorTreeError) -> Self {
        Self::DescriptorTree(error)
    }
}

impl From<CheckpointWorkError> for CanonicalAdjacencyError {
    fn from(error: CheckpointWorkError) -> Self {
        Self::Work(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalAdjacencyBlockDescriptor {
    pub block_id: u64,
    pub direction: AdjacencyDirection,
    pub layout: AdjacencyLayout,
    pub first_endpoint: NodeId,
    pub first_rel_type: RelTypeId,
    pub first_neighbor: NodeId,
    pub last_endpoint: NodeId,
    pub last_rel_type: RelTypeId,
    pub last_neighbor: NodeId,
    pub run_count: u32,
    pub offset: u64,
    pub length: NonZeroU64,
    pub content_digest: ContentDigest,
    pub record_count: u32,
}

impl CanonicalAdjacencyBlockDescriptor {
    pub fn descriptor_tree_key(&self) -> [u8; DESCRIPTOR_KEY_BYTES] {
        make_descriptor_key(
            self.direction,
            self.last_endpoint,
            self.last_rel_type,
            self.last_neighbor,
            self.block_id,
        )
    }

    pub(crate) const fn first_run_key(&self) -> (NodeId, RelTypeId) {
        (self.first_endpoint, self.first_rel_type)
    }

    pub(crate) const fn last_run_key(&self) -> (NodeId, RelTypeId) {
        (self.last_endpoint, self.last_rel_type)
    }

    fn validate_bounds(&self) -> Result<(), CanonicalAdjacencyError> {
        let first_triple = (
            self.first_endpoint,
            self.first_rel_type,
            self.first_neighbor,
        );
        let last_triple = (self.last_endpoint, self.last_rel_type, self.last_neighbor);
        let single_run_bounds_ok = if self.run_count == 1 {
            self.first_endpoint == self.last_endpoint
                && self.first_rel_type == self.last_rel_type
                && self.first_neighbor <= self.last_neighbor
        } else {
            self.layout == AdjacencyLayout::Sparse && self.first_run_key() < self.last_run_key()
        };
        if self.block_id < BLOCK_ID_BASE
            || self.run_count == 0
            || self.record_count < self.run_count
            || first_triple > last_triple
            || !single_run_bounds_ok
        {
            return Err(CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency block {} has invalid bounds or cardinality",
                self.block_id
            )));
        }
        self.offset.checked_add(self.length.get()).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency descriptor block range overflows u64".to_string(),
            )
        })?;
        Ok(())
    }

    pub fn encode_descriptor_tree_value(&self) -> [u8; DESCRIPTOR_VALUE_BYTES] {
        let mut encoded = [0u8; DESCRIPTOR_VALUE_BYTES];
        encoded[..8].copy_from_slice(DESCRIPTOR_VALUE_MAGIC);
        encoded[8..10].copy_from_slice(&DESCRIPTOR_VALUE_VERSION.to_le_bytes());
        encoded[12..20].copy_from_slice(&self.block_id.to_le_bytes());
        encoded[20] = direction_tag(self.direction);
        encoded[21] = layout_tag(self.layout);
        encoded[24..32].copy_from_slice(&self.first_endpoint.0.to_le_bytes());
        encoded[32..36].copy_from_slice(&self.first_rel_type.0.to_le_bytes());
        encoded[36..44].copy_from_slice(&self.first_neighbor.0.to_le_bytes());
        encoded[44..52].copy_from_slice(&self.last_endpoint.0.to_le_bytes());
        encoded[52..56].copy_from_slice(&self.last_rel_type.0.to_le_bytes());
        encoded[56..64].copy_from_slice(&self.last_neighbor.0.to_le_bytes());
        encoded[64..68].copy_from_slice(&self.run_count.to_le_bytes());
        encoded[68..72].copy_from_slice(&self.record_count.to_le_bytes());
        encoded[72..80].copy_from_slice(&self.offset.to_le_bytes());
        encoded[80..88].copy_from_slice(&self.length.get().to_le_bytes());
        encoded[88..96].copy_from_slice(&self.content_digest.0.to_le_bytes());
        encoded
    }

    pub fn decode_descriptor_tree_entry(
        key: &[u8],
        encoded: &[u8],
    ) -> Result<Self, CanonicalAdjacencyError> {
        if encoded.len() >= 8 && &encoded[..8] != DESCRIPTOR_VALUE_MAGIC {
            if let Some(found) = parse_prefixed_u16_magic(&encoded[..8], b"SKADDS") {
                return Err(unsupported_adjacency_version(
                    found,
                    DESCRIPTOR_VALUE_VERSION,
                ));
            }
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency descriptor tree entry has an invalid header".to_string(),
            ));
        }
        if key.len() != DESCRIPTOR_KEY_BYTES || encoded.len() != DESCRIPTOR_VALUE_BYTES {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency descriptor tree entry has an invalid length".to_string(),
            ));
        }
        let version = u16::from_le_bytes(encoded[8..10].try_into().expect("fixed version"));
        if version != DESCRIPTOR_VALUE_VERSION {
            return Err(unsupported_adjacency_version(
                version,
                DESCRIPTOR_VALUE_VERSION,
            ));
        }
        let flags = u16::from_le_bytes(encoded[10..12].try_into().expect("fixed flags"));
        if flags != 0 || encoded[22..24] != [0u8; 2] {
            return Err(CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency descriptor tree entry has unsupported flags {flags} or reserved fields"
            )));
        }
        let descriptor = Self {
            block_id: u64::from_le_bytes(encoded[12..20].try_into().expect("fixed block id")),
            direction: direction_from_tag(encoded[20])?,
            layout: layout_from_tag(encoded[21])?,
            first_endpoint: NodeId(u64::from_le_bytes(
                encoded[24..32].try_into().expect("fixed first endpoint"),
            )),
            first_rel_type: RelTypeId(u32::from_le_bytes(
                encoded[32..36].try_into().expect("fixed first rel type"),
            )),
            first_neighbor: NodeId(u64::from_le_bytes(
                encoded[36..44].try_into().expect("fixed first neighbor"),
            )),
            last_endpoint: NodeId(u64::from_le_bytes(
                encoded[44..52].try_into().expect("fixed last endpoint"),
            )),
            last_rel_type: RelTypeId(u32::from_le_bytes(
                encoded[52..56].try_into().expect("fixed last rel type"),
            )),
            last_neighbor: NodeId(u64::from_le_bytes(
                encoded[56..64].try_into().expect("fixed last neighbor"),
            )),
            run_count: u32::from_le_bytes(encoded[64..68].try_into().expect("fixed run count")),
            record_count: u32::from_le_bytes(
                encoded[68..72].try_into().expect("fixed record count"),
            ),
            offset: u64::from_le_bytes(encoded[72..80].try_into().expect("fixed offset")),
            length: NonZeroU64::new(u64::from_le_bytes(
                encoded[80..88].try_into().expect("fixed length"),
            ))
            .ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency descriptor tree block length is zero".to_string(),
                )
            })?,
            content_digest: ContentDigest(u64::from_le_bytes(
                encoded[88..96].try_into().expect("fixed digest"),
            )),
        };
        descriptor.validate_bounds()?;
        if descriptor.descriptor_tree_key().as_slice() != key {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency descriptor tree key and value are inconsistent".to_string(),
            ));
        }
        Ok(descriptor)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalAdjacencyManifest {
    pub generation: ManifestGeneration,
    pub artifact_id: u64,
    pub artifact_len: u64,
    pub artifact_digest: ContentDigest,
    pub artifact_sha256: Sha256Digest,
    pub relationship_count: u64,
    pub entry_count: u64,
    pub blocks: Vec<CanonicalAdjacencyBlockDescriptor>,
}

impl CanonicalAdjacencyManifest {
    pub fn validate(&self) -> Result<(), CanonicalAdjacencyError> {
        if self.artifact_id != ARTIFACT_ID {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency manifest has an unsupported artifact id".to_string(),
            ));
        }
        if self.artifact_len < ARTIFACT_MAGIC.len() as u64 + 8 {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency artifact is shorter than its header".to_string(),
            ));
        }
        if self.entry_count != self.relationship_count.saturating_mul(2) {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency entry count is not twice its relationship count".to_string(),
            ));
        }
        let mut previous_end = ARTIFACT_MAGIC.len() as u64 + 8;
        let mut previous_key = None;
        let mut total_entries = 0u64;
        for block in &self.blocks {
            block.validate_bounds()?;
            if block.offset < previous_end {
                return Err(CanonicalAdjacencyError::Corrupt(format!(
                    "canonical adjacency block {} has overlapping offset",
                    block.block_id
                )));
            }
            let key = block.descriptor_tree_key();
            if previous_key.is_some_and(|previous| previous >= key) {
                return Err(CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency blocks are not strictly ordered".to_string(),
                ));
            }
            previous_key = Some(key);
            previous_end = block
                .offset
                .checked_add(block.length.get())
                .ok_or_else(|| {
                    CanonicalAdjacencyError::Corrupt(
                        "canonical adjacency block range overflows u64".to_string(),
                    )
                })?;
            if previous_end > self.artifact_len {
                return Err(CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency block exceeds its artifact".to_string(),
                ));
            }
            total_entries = total_entries.saturating_add(u64::from(block.record_count));
        }
        if total_entries != self.entry_count {
            return Err(CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency manifest counts {total_entries} entries but declares {}",
                self.entry_count
            )));
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<String, CanonicalAdjacencyError> {
        self.validate()?;
        let mut output = format!(
            "{MANIFEST_FORMAT}\ngeneration\t{}\nartifact_id\t{}\nartifact_len\t{}\nartifact_digest\t{}\nartifact_sha256\t{}\nrelationship_count\t{}\nentry_count\t{}\n",
            self.generation.0,
            self.artifact_id,
            self.artifact_len,
            self.artifact_digest.0,
            self.artifact_sha256,
            self.relationship_count,
            self.entry_count
        );
        for block in &self.blocks {
            output.push_str(&format!(
                "block\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                block.block_id,
                direction_tag(block.direction),
                layout_tag(block.layout),
                block.first_endpoint.0,
                block.first_rel_type.0,
                block.first_neighbor.0,
                block.last_endpoint.0,
                block.last_rel_type.0,
                block.last_neighbor.0,
                block.run_count,
                block.offset,
                block.length.get(),
                block.content_digest.0,
                block.record_count
            ));
        }
        Ok(output)
    }

    pub fn decode(encoded: &str) -> Result<Self, CanonicalAdjacencyError> {
        let mut generation = None;
        let mut artifact_id = None;
        let mut artifact_len = None;
        let mut artifact_digest = None;
        let mut artifact_sha256 = None;
        let mut relationship_count = None;
        let mut entry_count = None;
        let mut blocks = Vec::new();
        for (line_number, line) in encoded.lines().enumerate() {
            if line_number == 0 {
                if line != MANIFEST_FORMAT {
                    if let Some(found) = line
                        .strip_prefix("HAWDB_CANONICAL_ADJACENCY_MANIFEST_V")
                        .filter(|digits| {
                            !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
                        })
                        .and_then(|digits| digits.parse::<u16>().ok())
                    {
                        return Err(unsupported_adjacency_version(
                            found,
                            MANIFEST_FORMAT_VERSION,
                        ));
                    }
                    return Err(CanonicalAdjacencyError::Corrupt(
                        "canonical adjacency manifest has an invalid header".to_string(),
                    ));
                }
                continue;
            }
            let fields = line.split('\t').collect::<Vec<_>>();
            match fields.as_slice() {
                ["generation", value] => generation = Some(parse_u64(value, "generation")?),
                ["artifact_id", value] => artifact_id = Some(parse_u64(value, "artifact id")?),
                ["artifact_len", value] => {
                    artifact_len = Some(parse_u64(value, "artifact length")?)
                }
                ["artifact_digest", value] => {
                    artifact_digest = Some(parse_u64(value, "artifact digest")?)
                }
                ["artifact_sha256", value] => {
                    artifact_sha256 = Some(value.parse().map_err(|error| {
                        CanonicalAdjacencyError::Corrupt(format!(
                            "invalid artifact SHA-256 digest: {error}"
                        ))
                    })?)
                }
                ["relationship_count", value] => {
                    relationship_count = Some(parse_u64(value, "relationship count")?)
                }
                ["entry_count", value] => entry_count = Some(parse_u64(value, "entry count")?),
                ["block", block_id, direction, layout, first_endpoint, first_rel_type, first_neighbor, last_endpoint, last_rel_type, last_neighbor, run_count, offset, length, digest, record_count] => {
                    blocks.push(CanonicalAdjacencyBlockDescriptor {
                        block_id: parse_u64(block_id, "block id")?,
                        direction: direction_from_tag(parse_u64(direction, "direction")? as u8)?,
                        layout: layout_from_tag(parse_u64(layout, "layout")? as u8)?,
                        first_endpoint: NodeId(parse_u64(first_endpoint, "first endpoint")?),
                        first_rel_type: RelTypeId(parse_u32(
                            first_rel_type,
                            "first relationship type",
                        )?),
                        first_neighbor: NodeId(parse_u64(first_neighbor, "first neighbor")?),
                        last_endpoint: NodeId(parse_u64(last_endpoint, "last endpoint")?),
                        last_rel_type: RelTypeId(parse_u32(
                            last_rel_type,
                            "last relationship type",
                        )?),
                        last_neighbor: NodeId(parse_u64(last_neighbor, "last neighbor")?),
                        run_count: parse_u32(run_count, "block run count")?,
                        offset: parse_u64(offset, "block offset")?,
                        length: NonZeroU64::new(parse_u64(length, "block length")?).ok_or_else(
                            || {
                                CanonicalAdjacencyError::Corrupt(
                                    "canonical adjacency block length is zero".to_string(),
                                )
                            },
                        )?,
                        content_digest: ContentDigest(parse_u64(digest, "block digest")?),
                        record_count: parse_u32(record_count, "block record count")?,
                    })
                }
                _ => {
                    return Err(CanonicalAdjacencyError::Corrupt(format!(
                        "invalid canonical adjacency manifest line: {line}"
                    )));
                }
            }
        }
        let manifest = Self {
            generation: ManifestGeneration(required(generation, "generation")?),
            artifact_id: required(artifact_id, "artifact id")?,
            artifact_len: required(artifact_len, "artifact length")?,
            artifact_digest: ContentDigest(required(artifact_digest, "artifact digest")?),
            artifact_sha256: required(artifact_sha256, "artifact SHA-256 digest")?,
            relationship_count: required(relationship_count, "relationship count")?,
            entry_count: required(entry_count, "entry count")?,
            blocks,
        };
        manifest.validate()?;
        Ok(manifest)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CanonicalAdjacencyBuildReport {
    pub relationship_count: u64,
    pub entry_count: u64,
    pub sparse_block_count: u64,
    pub dense_block_count: u64,
    pub spill_run_count: usize,
    pub spill_bytes: u64,
    pub peak_resident_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct CanonicalAdjacencyWriteOutput {
    pub generation: ManifestGeneration,
    pub artifact: CanonicalAdjacencyArtifactMetadata,
    pub resident_manifest: Option<CanonicalAdjacencyManifest>,
    pub report: CanonicalAdjacencyBuildReport,
    pub descriptor_tree: Option<GraphDescriptorTreeWriteOutput>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanonicalAdjacencyArtifactMetadata {
    pub encoded_len: u64,
    pub encoded_crc32c: u64,
    pub encoded_sha256: Sha256Digest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanonicalAdjacencyGenerationArtifacts {
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub relationship_count: u64,
    pub entry_count: u64,
    pub adjacency_artifact: CanonicalAdjacencyArtifactMetadata,
    pub descriptor_root_artifact: GraphDescriptorTreeArtifactMetadata,
}

impl CanonicalAdjacencyWriteOutput {
    pub fn generation_artifacts(&self) -> Option<CanonicalAdjacencyGenerationArtifacts> {
        let descriptor_tree = self.descriptor_tree.as_ref()?;
        Some(CanonicalAdjacencyGenerationArtifacts {
            generation: self.generation.0,
            source_commit_epoch: descriptor_tree.root.source_commit_epoch,
            relationship_count: self.report.relationship_count,
            entry_count: self.report.entry_count,
            adjacency_artifact: self.artifact,
            descriptor_root_artifact: descriptor_tree.root_artifact,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum CanonicalAdjacencyEntry {
    Inline(RelRecord),
    CanonicalReference { relationship_id: crate::RelId },
}

/// A validated adjacency entry key yielded during a scan.
#[doc(hidden)]
pub struct CanonicalAdjacencyInput<'a> {
    pub relationship_id: crate::RelId,
    pub neighbor_id: NodeId,
    pub rel_type: RelTypeId,
    _marker: std::marker::PhantomData<&'a [u8]>,
}

impl CanonicalAdjacencyInput<'_> {
    /// Returns the canonical reference encoded by this v10 CSR adjacency entry.
    pub fn into_entry(self) -> Result<CanonicalAdjacencyEntry, CanonicalAdjacencyError> {
        Ok(self.decode())
    }

    const fn decode(self) -> CanonicalAdjacencyEntry {
        CanonicalAdjacencyEntry::CanonicalReference {
            relationship_id: self.relationship_id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct EntryKey {
    direction: u8,
    endpoint: u64,
    rel_type: u32,
    neighbor: u64,
    rel_id: u64,
}

impl EntryKey {
    const fn resident_bytes() -> u64 {
        std::mem::size_of::<Self>() as u64
    }
}

pub struct CanonicalAdjacencyWriter {
    source_admits: bool,
    config: CanonicalAdjacencyConfig,
    work: Option<CheckpointWorkContext>,
}

struct TemporaryAdjacencyArtifact(PathBuf);

impl Drop for TemporaryAdjacencyArtifact {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

impl CanonicalAdjacencyWriter {
    pub const fn new(config: CanonicalAdjacencyConfig) -> Self {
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

    pub fn write_fallible<R>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        relationships: R,
    ) -> Result<CanonicalAdjacencyWriteOutput, CanonicalAdjacencyError>
    where
        R: IntoIterator<Item = Result<RelRecord, CanonicalAdjacencyError>>,
    {
        self.write_fallible_internal(
            path,
            generation,
            None,
            relationships.into_iter().map(|record| record.map(Some)),
        )
    }

    pub fn write_fallible_with_descriptor_tree<R>(
        &self,
        path: &Path,
        descriptor_paths: GraphDescriptorTreePaths,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        descriptor_config: GraphDescriptorTreeBuildConfig,
        relationships: R,
    ) -> Result<CanonicalAdjacencyWriteOutput, CanonicalAdjacencyError>
    where
        R: IntoIterator<Item = Result<RelRecord, CanonicalAdjacencyError>>,
    {
        self.write_fallible_internal(
            path,
            generation,
            Some((descriptor_paths, source_commit_epoch, descriptor_config)),
            relationships.into_iter().map(|record| record.map(Some)),
        )
    }

    #[doc(hidden)]
    pub fn write_fallible_with_descriptor_tree_steps<R>(
        &self,
        path: &Path,
        descriptor_paths: GraphDescriptorTreePaths,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        descriptor_config: GraphDescriptorTreeBuildConfig,
        relationships: R,
    ) -> Result<CanonicalAdjacencyWriteOutput, CanonicalAdjacencyError>
    where
        R: IntoIterator<Item = Result<Option<RelRecord>, CanonicalAdjacencyError>>,
    {
        self.write_borrowed_steps(
            path,
            descriptor_paths,
            generation,
            source_commit_epoch,
            descriptor_config,
            relationships,
        )
    }

    pub(crate) fn write_checkpoint_steps<R, T>(
        &self,
        path: &Path,
        descriptor_paths: GraphDescriptorTreePaths,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        descriptor_config: GraphDescriptorTreeBuildConfig,
        relationships: R,
    ) -> Result<CanonicalAdjacencyWriteOutput, CanonicalAdjacencyError>
    where
        R: IntoIterator<Item = Result<Option<T>, CanonicalAdjacencyError>>,
        T: std::borrow::Borrow<RelRecord>,
    {
        let writer = Self {
            config: self.config,
            work: self.work.clone(),
            source_admits: true,
        };
        writer.write_borrowed_steps(
            path,
            descriptor_paths,
            generation,
            source_commit_epoch,
            descriptor_config,
            relationships,
        )
    }

    fn write_borrowed_steps<R, T>(
        &self,
        path: &Path,
        descriptor_paths: GraphDescriptorTreePaths,
        generation: ManifestGeneration,
        source_commit_epoch: u64,
        descriptor_config: GraphDescriptorTreeBuildConfig,
        relationships: R,
    ) -> Result<CanonicalAdjacencyWriteOutput, CanonicalAdjacencyError>
    where
        R: IntoIterator<Item = Result<Option<T>, CanonicalAdjacencyError>>,
        T: std::borrow::Borrow<RelRecord>,
    {
        self.write_fallible_internal(
            path,
            generation,
            Some((descriptor_paths, source_commit_epoch, descriptor_config)),
            relationships,
        )
    }

    fn write_fallible_internal<R, T>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        descriptor_tree: Option<(
            GraphDescriptorTreePaths,
            u64,
            GraphDescriptorTreeBuildConfig,
        )>,
        relationships: R,
    ) -> Result<CanonicalAdjacencyWriteOutput, CanonicalAdjacencyError>
    where
        R: IntoIterator<Item = Result<Option<T>, CanonicalAdjacencyError>>,
        T: std::borrow::Borrow<RelRecord>,
    {
        let work = self.work.clone().unwrap_or_default();
        {
            let unit = work.start_unit()?;
            let _wave = work.io_wave()?;
            reject_existing_immutable_artifact(path, "canonical adjacency data")?;
            if let Some((paths, _, _)) = &descriptor_tree {
                reject_existing_immutable_artifact(
                    &paths.page_artifact,
                    "canonical adjacency descriptor pages",
                )?;
                reject_existing_immutable_artifact(
                    &paths.root_manifest,
                    "canonical adjacency descriptor root",
                )?;
            }
            unit.finish();
        }
        let mut runs = SpillRuns::new(path, generation, self.config, work.clone());
        let mut chunk = Vec::new();
        let mut chunk_memory = CheckpointMemoryCharge::new(
            &work,
            usize::try_from(self.config.memory_budget_bytes.get()).unwrap_or(usize::MAX),
        );
        let mut chunk_bytes = 0u64;
        let mut relationship_count = 0u64;
        let mut peak_resident_bytes = 0u64;
        let mut relationships = relationships.into_iter();
        let entry_bytes = EntryKey::resident_bytes();
        loop {
            let (relationship, unit) = work.next_input(&mut relationships, self.source_admits)?;
            let Some(relationship) = relationship else {
                unit.finish();
                break;
            };
            let Some(relationship) = relationship? else {
                unit.finish();
                continue;
            };
            let relationship = relationship.borrow();
            work.checkpoint()?;
            let outgoing = EntryKey {
                direction: direction_tag(AdjacencyDirection::Outgoing),
                endpoint: relationship.source.0,
                rel_type: relationship.rel_type.0,
                neighbor: relationship.target.0,
                rel_id: relationship.id.0,
            };
            let incoming = EntryKey {
                direction: direction_tag(AdjacencyDirection::Incoming),
                endpoint: relationship.target.0,
                rel_type: relationship.rel_type.0,
                neighbor: relationship.source.0,
                rel_id: relationship.id.0,
            };
            for entry in [outgoing, incoming] {
                if entry_bytes > self.config.memory_budget_bytes.get() {
                    return Err(CanonicalAdjacencyError::MemoryBudgetExceeded {
                        required_bytes: entry_bytes,
                        max_bytes: self.config.memory_budget_bytes.get(),
                    });
                }
                if !chunk.is_empty()
                    && chunk_bytes.saturating_add(entry_bytes)
                        > self.config.memory_budget_bytes.get()
                {
                    runs.spill(&mut chunk)?;
                    chunk_bytes = 0;
                }
                let next_len = chunk.len().saturating_add(1);
                let next_cap = if next_len <= chunk.capacity() {
                    chunk.capacity()
                } else {
                    next_len.max(chunk.capacity().saturating_mul(2))
                };
                chunk_memory.charge_to(next_cap.saturating_mul(std::mem::size_of::<EntryKey>()))?;
                chunk_bytes = chunk_bytes.saturating_add(entry_bytes);
                peak_resident_bytes = peak_resident_bytes.max(chunk_bytes);
                chunk.push(entry);
            }
            relationship_count = relationship_count.checked_add(1).ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency relationship count overflow".to_string(),
                )
            })?;
            unit.finish();
        }
        if !chunk.is_empty() {
            runs.spill(&mut chunk)?;
        }
        drop(chunk);
        drop(chunk_memory);
        runs.compact()?;

        let tmp_path = path.with_extension("hawdb.tmp");
        let _temporary_artifact = TemporaryAdjacencyArtifact(tmp_path.clone());
        let (mut output, prepared_descriptor_tree) = self.merge_runs(
            &tmp_path,
            generation,
            relationship_count,
            peak_resident_bytes,
            &runs,
            descriptor_tree,
        )?;
        {
            let unit = work.start_unit()?;
            let _wave = work.io_wave()?;
            durable_replace_file(&tmp_path, path)?;
            unit.finish();
        }
        if let Some(prepared) = prepared_descriptor_tree {
            output.descriptor_tree = Some(prepared.publish()?);
        }
        Ok(output)
    }

    fn merge_runs(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        relationship_count: u64,
        peak_resident_bytes: u64,
        runs: &SpillRuns,
        descriptor_tree: Option<(
            GraphDescriptorTreePaths,
            u64,
            GraphDescriptorTreeBuildConfig,
        )>,
    ) -> Result<
        (
            CanonicalAdjacencyWriteOutput,
            Option<PreparedGraphDescriptorTree>,
        ),
        CanonicalAdjacencyError,
    > {
        let work = &runs.work;
        let file = {
            let unit = work.start_unit()?;
            let _wave = work.io_wave()?;
            let file = File::create(path)?;
            unit.finish();
            file
        };
        let descriptor_tree = descriptor_tree
            .map(|(paths, source_commit_epoch, config)| {
                GraphDescriptorTreeBuilder::create_with_work_context(
                    paths,
                    GraphDescriptorKind::CanonicalAdjacency,
                    generation.0,
                    source_commit_epoch,
                    CANONICAL_ADJACENCY_DESCRIPTOR_ARTIFACT_ID,
                    config,
                    work.clone(),
                )
            })
            .transpose()?;
        let mut artifact =
            ArtifactBuilder::new(file, generation, self.config, descriptor_tree, work.clone())?;
        let mut merge_memory = CheckpointMemoryCharge::new(
            work,
            usize::try_from(self.config.memory_budget_bytes.get()).unwrap_or(usize::MAX),
        );
        let merge_bytes = runs.paths.len().saturating_mul(
            8 * 1024
                + std::mem::size_of::<Option<EntryKey>>()
                + std::mem::size_of::<Reverse<(EntryKey, usize)>>(),
        );
        merge_memory.charge_to(merge_bytes)?;
        let mut readers = runs
            .paths
            .iter()
            .map(|path| {
                let unit = work.start_unit()?;
                let _wave = work.io_wave()?;
                let reader = RunReader::open(path)?;
                unit.finish();
                Ok::<_, CanonicalAdjacencyError>(reader)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut current = Vec::with_capacity(readers.len());
        let mut heap = BinaryHeap::new();
        for (index, reader) in readers.iter_mut().enumerate() {
            let unit = work.start_unit()?;
            let _wave = work.io_wave()?;
            let key = reader.next_key()?;
            if let Some(key) = key {
                heap.push(Reverse((key, index)));
            }
            current.push(key);
            unit.finish();
        }
        let mut previous_key = None;
        while let Some(Reverse((key, run_index))) = heap.pop() {
            let unit = work.start_unit()?;
            if previous_key.is_some_and(|previous| previous >= key) {
                return Err(CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency spill merge encountered duplicate or unordered keys"
                        .to_string(),
                ));
            }
            if current[run_index] != Some(key) {
                return Err(CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency spill heap does not match its reader".to_string(),
                ));
            }
            artifact.push(key)?;
            previous_key = Some(key);
            current[run_index] = {
                let _wave = work.io_wave()?;
                readers[run_index].next_key()?
            };
            if let Some(next) = current[run_index] {
                heap.push(Reverse((next, run_index)));
            }
            unit.finish();
        }
        let FinishedArtifact {
            artifact,
            entry_count,
            resident_manifest,
            sparse_block_count,
            dense_block_count,
            descriptor_tree: prepared_descriptor_tree,
        } = artifact.finish(relationship_count)?;
        Ok((
            CanonicalAdjacencyWriteOutput {
                generation,
                artifact,
                resident_manifest,
                report: CanonicalAdjacencyBuildReport {
                    relationship_count,
                    entry_count,
                    sparse_block_count,
                    dense_block_count,
                    spill_run_count: runs.next_run_sequence,
                    spill_bytes: runs.spill_bytes,
                    peak_resident_bytes,
                },
                descriptor_tree: None,
            },
            prepared_descriptor_tree,
        ))
    }
}

struct SpillRuns {
    work: CheckpointWorkContext,
    prefix: PathBuf,
    generation: ManifestGeneration,
    config: CanonicalAdjacencyConfig,
    paths: Vec<PathBuf>,
    spill_bytes: u64,
    next_run_sequence: usize,
    temporary_files: BTreeSet<PathBuf>,
}

impl SpillRuns {
    fn new(
        path: &Path,
        generation: ManifestGeneration,
        config: CanonicalAdjacencyConfig,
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

    fn spill(&mut self, entries: &mut Vec<EntryKey>) -> Result<(), CanonicalAdjacencyError> {
        let unit = self.work.start_unit()?;
        let required_runs = self.paths.len().saturating_add(1);
        if required_runs > self.config.max_spill_runs.get() {
            return Err(CanonicalAdjacencyError::SpillRunBudgetExceeded {
                required_runs,
                max_runs: self.config.max_spill_runs.get(),
            });
        }
        entries.sort_unstable();
        let run_bytes =
            RUN_HEADER.len() as u64 + (entries.len() as u64).saturating_mul(SPILL_ENTRY_BYTES);
        let required_bytes = self.spill_bytes.saturating_add(run_bytes);
        if required_bytes > self.config.max_spill_bytes.get() {
            return Err(CanonicalAdjacencyError::SpillBudgetExceeded {
                required_bytes,
                max_bytes: self.config.max_spill_bytes.get(),
            });
        }
        let path = self.next_path();
        unit.finish();
        let mut writer = {
            let unit = self.work.start_unit()?;
            let _wave = self.work.io_wave()?;
            let mut writer = BufWriter::new(File::create(&path)?);
            writer.write_all(RUN_HEADER)?;
            unit.finish();
            writer
        };
        for entry in entries.iter() {
            let unit = self.work.start_unit()?;
            let _wave = self.work.io_wave()?;
            write_spill_entry(&mut writer, *entry)?;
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

    fn compact(&mut self) -> Result<(), CanonicalAdjacencyError> {
        let fan_in = self.config.max_merge_fan_in.get();
        if fan_in < 2 {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency merge fan-in must be at least two".to_string(),
            ));
        }
        while self.paths.len() > fan_in {
            self.work.checkpoint()?;
            let old_paths = std::mem::take(&mut self.paths);
            let mut merged_paths = Vec::with_capacity(old_paths.len().div_ceil(fan_in));
            for group in old_paths.chunks(fan_in) {
                let path = self.next_path();
                let bytes = match merge_run_group(group, &path, &self.work) {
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
                    return Err(CanonicalAdjacencyError::SpillBudgetExceeded {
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

    fn next_path(&mut self) -> PathBuf {
        let sequence = self.next_run_sequence;
        self.next_run_sequence = self.next_run_sequence.saturating_add(1);
        let path = self.prefix.with_file_name(format!(
            ".adjacency.{}.run.{sequence}.tmp",
            self.generation.0
        ));
        self.temporary_files.insert(path.clone());
        path
    }
}

impl Drop for SpillRuns {
    fn drop(&mut self) {
        for path in &self.temporary_files {
            let _ = fs::remove_file(path);
        }
    }
}

struct RunReader {
    reader: BufReader<File>,
}

impl RunReader {
    fn open(path: &Path) -> Result<Self, CanonicalAdjacencyError> {
        let mut reader = BufReader::new(File::open(path)?);
        let mut header = [0u8; 8];
        reader.read_exact(&mut header)?;
        if &header != RUN_HEADER {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency spill run has an invalid header".to_string(),
            ));
        }
        Ok(Self { reader })
    }

    fn next_key(&mut self) -> Result<Option<EntryKey>, CanonicalAdjacencyError> {
        let mut direction = [0u8; 1];
        match self.reader.read(&mut direction)? {
            0 => return Ok(None),
            1 => {}
            _ => unreachable!("one byte read buffer"),
        }
        let endpoint = read_u64(&mut self.reader)?;
        let rel_type = read_u32(&mut self.reader)?;
        let neighbor = read_u64(&mut self.reader)?;
        let rel_id = read_u64(&mut self.reader)?;
        Ok(Some(EntryKey {
            direction: direction[0],
            endpoint,
            rel_type,
            neighbor,
            rel_id,
        }))
    }
}

fn merge_run_group(
    sources: &[PathBuf],
    destination: &Path,
    work: &CheckpointWorkContext,
) -> Result<u64, CanonicalAdjacencyError> {
    let mut readers = sources
        .iter()
        .map(|path| {
            let unit = work.start_unit()?;
            let _wave = work.io_wave()?;
            let reader = RunReader::open(path)?;
            unit.finish();
            Ok::<_, CanonicalAdjacencyError>(reader)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut current = Vec::with_capacity(readers.len());
    let mut heap = BinaryHeap::new();
    for (index, reader) in readers.iter_mut().enumerate() {
        let unit = work.start_unit()?;
        let _wave = work.io_wave()?;
        let key = reader.next_key()?;
        if let Some(key) = key {
            heap.push(Reverse((key, index)));
        }
        current.push(key);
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
    let mut previous_key = None;
    while let Some(Reverse((key, run_index))) = heap.pop() {
        let unit = work.start_unit()?;
        let _wave = work.io_wave()?;
        if current[run_index] != Some(key) || previous_key.is_some_and(|previous| previous >= key) {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency spill compaction encountered unordered keys".to_string(),
            ));
        }
        write_spill_entry(&mut writer, key)?;
        bytes = bytes.saturating_add(SPILL_ENTRY_BYTES);
        previous_key = Some(key);
        current[run_index] = readers[run_index].next_key()?;
        if let Some(next) = current[run_index] {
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

#[derive(Debug, Clone, Copy)]
struct SkipEntry {
    endpoint: u64,
    rel_type: u32,
    run_offset: u32,
}

struct PendingCsrBlock {
    direction: Option<AdjacencyDirection>,
    first_endpoint: NodeId,
    first_rel_type: RelTypeId,
    first_neighbor: NodeId,
    last_endpoint: NodeId,
    last_rel_type: RelTypeId,
    last_neighbor: NodeId,
    run_count: u32,
    entry_count: u32,
    skip_entries: Vec<SkipEntry>,
    runs_buf: Vec<u8>,
}

impl Default for PendingCsrBlock {
    fn default() -> Self {
        Self {
            direction: None,
            first_endpoint: NodeId(0),
            first_rel_type: RelTypeId(0),
            first_neighbor: NodeId(0),
            last_endpoint: NodeId(0),
            last_rel_type: RelTypeId(0),
            last_neighbor: NodeId(0),
            run_count: 0,
            entry_count: 0,
            skip_entries: Vec::new(),
            runs_buf: Vec::new(),
        }
    }
}

impl PendingCsrBlock {
    fn is_empty(&self) -> bool {
        self.run_count == 0
    }

    fn clear(&mut self) {
        self.direction = None;
        self.run_count = 0;
        self.entry_count = 0;
        self.skip_entries.clear();
        self.runs_buf.clear();
    }

    fn encoded_bytes_with_run(
        &self,
        endpoint: NodeId,
        rel_type: RelTypeId,
        entries: &[(u64, u64)],
    ) -> usize {
        let run_index = self.run_count as usize;
        let prev_endpoint = if run_index.is_multiple_of(SKIP_INTERVAL_RUNS) {
            0
        } else {
            self.last_endpoint.0
        };
        let adds_skip = run_index > 0 && run_index.is_multiple_of(SKIP_INTERVAL_RUNS);
        let skip_bytes = (self.skip_entries.len() + usize::from(adds_skip)) * SKIP_ENTRY_BYTES;
        let run_bytes = encoded_run_len(prev_endpoint, endpoint.0, rel_type.0, entries);
        BLOCK_HEADER_BYTES + skip_bytes + self.runs_buf.len() + run_bytes
    }

    fn append_run(
        &mut self,
        direction: AdjacencyDirection,
        endpoint: NodeId,
        rel_type: RelTypeId,
        entries: &[(u64, u64)],
    ) -> Result<(), CanonicalAdjacencyError> {
        let count = u32::try_from(entries.len()).map_err(|_| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency run entry count exceeds u32".to_string(),
            )
        })?;
        let new_entry_count = self.entry_count.checked_add(count).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency block entry count exceeds u32".to_string(),
            )
        })?;
        let new_run_count = self.run_count.checked_add(1).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency block run count exceeds u32".to_string(),
            )
        })?;
        let run_index = self.run_count as usize;
        let prev_endpoint = if run_index.is_multiple_of(SKIP_INTERVAL_RUNS) {
            if run_index > 0 {
                let run_offset = u32::try_from(self.runs_buf.len()).map_err(|_| {
                    CanonicalAdjacencyError::Corrupt(
                        "canonical adjacency skip offset exceeds u32".to_string(),
                    )
                })?;
                self.skip_entries.push(SkipEntry {
                    endpoint: endpoint.0,
                    rel_type: rel_type.0,
                    run_offset,
                });
            }
            0
        } else {
            self.last_endpoint.0
        };
        let endpoint_delta = endpoint.0.checked_sub(prev_endpoint).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency runs are not ordered by endpoint".to_string(),
            )
        })?;
        let entries_byte_len = u32::try_from(encoded_run_entries_len(entries)).map_err(|_| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency run byte length exceeds u32".to_string(),
            )
        })?;
        encode_varint_u64(endpoint_delta, &mut self.runs_buf);
        encode_varint_u32(rel_type.0, &mut self.runs_buf);
        encode_varint_u32(count, &mut self.runs_buf);
        encode_varint_u32(entries_byte_len, &mut self.runs_buf);
        let mut prev_neighbor = 0u64;
        let mut prev_rel_id = 0u64;
        for &(neighbor, rel_id) in entries {
            let neighbor_delta = neighbor.checked_sub(prev_neighbor).ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency run entries are not ordered by neighbor".to_string(),
                )
            })?;
            encode_varint_u64(neighbor_delta, &mut self.runs_buf);
            let rel_id_delta = rel_id.wrapping_sub(prev_rel_id) as i64;
            encode_varint_u64(zigzag_encode_i64(rel_id_delta), &mut self.runs_buf);
            prev_neighbor = neighbor;
            prev_rel_id = rel_id;
        }
        let first_neighbor = NodeId(entries[0].0);
        let last_neighbor = NodeId(entries[entries.len() - 1].0);
        if self.run_count == 0 {
            self.direction = Some(direction);
            self.first_endpoint = endpoint;
            self.first_rel_type = rel_type;
            self.first_neighbor = first_neighbor;
        }
        self.last_endpoint = endpoint;
        self.last_rel_type = rel_type;
        self.last_neighbor = last_neighbor;
        self.run_count = new_run_count;
        self.entry_count = new_entry_count;
        Ok(())
    }
}

/// Upper bound on retained per-group scratch buffers reused across
/// consecutive adjacency groups in `ArtifactBuilder` (#2161).
const MAX_RETAINED_GROUP_BYTES: usize = 64 * 1024;

struct ArtifactBuilder {
    work: CheckpointWorkContext,
    writer: BufWriter<File>,
    digest: IntegrityHasher,
    generation: ManifestGeneration,
    config: CanonicalAdjacencyConfig,
    artifact_len: u64,
    resident_blocks: Option<Vec<CanonicalAdjacencyBlockDescriptor>>,
    group: Option<PendingGroup>,
    reused_buffer: Vec<(u64, u64)>,
    reused_dense_entries: Vec<(u64, u64)>,
    group_memory: CheckpointMemoryCharge,
    sparse_block: PendingCsrBlock,
    next_block_id: u64,
    entry_count: u64,
    sparse_block_count: u64,
    dense_block_count: u64,
    descriptor_tree: Option<GraphDescriptorTreeBuilder>,
}

struct FinishedArtifact {
    artifact: CanonicalAdjacencyArtifactMetadata,
    entry_count: u64,
    resident_manifest: Option<CanonicalAdjacencyManifest>,
    sparse_block_count: u64,
    dense_block_count: u64,
    descriptor_tree: Option<PreparedGraphDescriptorTree>,
}

impl ArtifactBuilder {
    fn new(
        file: File,
        generation: ManifestGeneration,
        config: CanonicalAdjacencyConfig,
        descriptor_tree: Option<GraphDescriptorTreeBuilder>,
        work: CheckpointWorkContext,
    ) -> Result<Self, CanonicalAdjacencyError> {
        let unit = work.start_unit()?;
        let _wave = work.io_wave()?;
        let mut writer = BufWriter::new(file);
        let mut digest = IntegrityHasher::new();
        write_hashed(&mut writer, &mut digest, ARTIFACT_MAGIC)?;
        write_hashed(&mut writer, &mut digest, &generation.0.to_le_bytes())?;
        let collect_resident_manifest = descriptor_tree.is_none();
        unit.finish();
        Ok(Self {
            work: work.clone(),
            writer,
            digest,
            generation,
            config,
            artifact_len: ARTIFACT_MAGIC.len() as u64 + 8,
            resident_blocks: collect_resident_manifest.then(Vec::new),
            group: None,
            reused_buffer: Vec::new(),
            reused_dense_entries: Vec::new(),
            group_memory: CheckpointMemoryCharge::new(
                &work,
                usize::try_from(config.memory_budget_bytes.get()).unwrap_or(usize::MAX),
            ),
            sparse_block: PendingCsrBlock::default(),
            next_block_id: BLOCK_ID_BASE,
            entry_count: 0,
            sparse_block_count: 0,
            dense_block_count: 0,
            descriptor_tree,
        })
    }

    fn target_block_bytes(&self) -> u64 {
        self.config
            .target_block_bytes
            .get()
            .min(self.config.memory_budget_bytes.get())
    }

    fn retained_group_cap_bytes(&self) -> usize {
        MAX_RETAINED_GROUP_BYTES
            .min(usize::try_from(self.config.memory_budget_bytes.get()).unwrap_or(usize::MAX))
    }

    fn recycle_group_vec(slot: &mut Vec<(u64, u64)>, mut vec: Vec<(u64, u64)>, cap_bytes: usize) {
        vec.clear();
        if vec
            .capacity()
            .saturating_mul(std::mem::size_of::<(u64, u64)>())
            <= cap_bytes
            && vec.capacity() > slot.capacity()
        {
            *slot = vec;
        }
    }

    fn push(&mut self, entry: EntryKey) -> Result<(), CanonicalAdjacencyError> {
        self.work.checkpoint()?;
        let key = GroupKey::from_entry(entry)?;
        if self.group.as_ref().is_some_and(|group| group.key != key) {
            self.finish_group()?;
        }
        if self.group.is_none() {
            let mut buffer = std::mem::take(&mut self.reused_buffer);
            buffer.clear();
            let mut dense_entries = std::mem::take(&mut self.reused_dense_entries);
            dense_entries.clear();
            self.group = Some(PendingGroup {
                key,
                dense: false,
                buffer,
                buffer_bytes: 0,
                dense_entries,
                dense_entries_encoded_bytes: 0,
            });
        }
        let cap_bytes = self.retained_group_cap_bytes();
        let threshold = self.config.dense_degree_threshold.get();
        let pair = (entry.neighbor, entry.rel_id);
        let pair_size = std::mem::size_of::<(u64, u64)>();
        let pair_resident = pair_size as u64;
        let mut group = self.group.take().expect("adjacency group was initialized");
        if !group.dense {
            let exceeds_group_budget = !group.buffer.is_empty()
                && group.buffer_bytes.saturating_add(pair_resident)
                    > self.config.memory_budget_bytes.get();
            if exceeds_group_budget {
                self.flush_sparse_block()?;
                group.dense = true;
                let mut buffered = std::mem::take(&mut group.buffer);
                let buffered_cap = buffered.capacity();
                for buffered_pair in buffered.drain(..) {
                    self.work.checkpoint()?;
                    self.push_dense_pair(&mut group, buffered_pair, buffered_cap)?;
                }
                Self::recycle_group_vec(&mut self.reused_buffer, buffered, cap_bytes);
                group.buffer_bytes = 0;
                self.push_dense_pair(&mut group, pair, self.reused_buffer.capacity())?;
            } else {
                let next_len = group.buffer.len().saturating_add(1);
                let next_cap = if next_len <= group.buffer.capacity() {
                    group.buffer.capacity()
                } else {
                    next_len.max(group.buffer.capacity().saturating_mul(2))
                };
                if next_cap
                    .saturating_add(group.dense_entries.capacity())
                    .saturating_mul(pair_size)
                    > cap_bytes
                {
                    group.dense_entries = Vec::new();
                }
                self.group_memory.charge_to(
                    next_cap
                        .saturating_add(group.dense_entries.capacity())
                        .saturating_mul(pair_size),
                )?;
                group.buffer_bytes = group.buffer_bytes.saturating_add(pair_resident);
                group.buffer.push(pair);
                if group.buffer.len() >= threshold {
                    self.flush_sparse_block()?;
                    group.dense = true;
                    let mut buffered = std::mem::take(&mut group.buffer);
                    let buffered_cap = buffered.capacity();
                    for buffered_pair in buffered.drain(..) {
                        self.work.checkpoint()?;
                        self.push_dense_pair(&mut group, buffered_pair, buffered_cap)?;
                    }
                    Self::recycle_group_vec(&mut self.reused_buffer, buffered, cap_bytes);
                    group.buffer_bytes = 0;
                }
            }
        } else {
            self.push_dense_pair(&mut group, pair, self.reused_buffer.capacity())?;
        }
        self.group = Some(group);
        self.entry_count = self.entry_count.checked_add(1).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt("canonical adjacency entry count overflow".to_string())
        })?;
        Ok(())
    }

    fn push_dense_pair(
        &mut self,
        group: &mut PendingGroup,
        pair: (u64, u64),
        live_sparse_cap: usize,
    ) -> Result<(), CanonicalAdjacencyError> {
        let target = self.target_block_bytes();
        let (prev_neighbor, prev_rel_id) = group.dense_entries.last().copied().unwrap_or((0, 0));
        let delta_bytes = varint_u64_len(pair.0.saturating_sub(prev_neighbor))
            + varint_u64_len(zigzag_encode_i64(pair.1.wrapping_sub(prev_rel_id) as i64));
        let next_count = (group.dense_entries.len() + 1) as u32;
        let next_entries_bytes = group.dense_entries_encoded_bytes + delta_bytes;
        let header_len = varint_u64_len(group.key.endpoint.0)
            + varint_u32_len(group.key.rel_type.0)
            + varint_u32_len(next_count)
            + varint_u32_len(next_entries_bytes as u32);
        let prospective = (BLOCK_HEADER_BYTES + header_len + next_entries_bytes) as u64;
        if !group.dense_entries.is_empty() && prospective > target {
            self.flush_single_run_block(group.key, &group.dense_entries, AdjacencyLayout::Dense)?;
            group.dense_entries.clear();
            group.dense_entries_encoded_bytes = 0;
        }
        let (prev_neighbor, prev_rel_id) = group.dense_entries.last().copied().unwrap_or((0, 0));
        let entry_encoded_bytes = varint_u64_len(pair.0.saturating_sub(prev_neighbor))
            + varint_u64_len(zigzag_encode_i64(pair.1.wrapping_sub(prev_rel_id) as i64));
        let next_len = group.dense_entries.len().saturating_add(1);
        let next_cap = if next_len <= group.dense_entries.capacity() {
            group.dense_entries.capacity()
        } else {
            next_len.max(group.dense_entries.capacity().saturating_mul(2))
        };
        let pair_size = std::mem::size_of::<(u64, u64)>();
        let cap_bytes = self.retained_group_cap_bytes();
        let charged_sparse_cap = if self.reused_buffer.capacity() > 0
            && next_cap
                .saturating_add(live_sparse_cap)
                .saturating_mul(pair_size)
                > cap_bytes
        {
            self.reused_buffer = Vec::new();
            0
        } else {
            live_sparse_cap
        };
        self.group_memory.charge_to(
            next_cap
                .saturating_add(charged_sparse_cap)
                .saturating_mul(pair_size),
        )?;
        group.dense_entries_encoded_bytes += entry_encoded_bytes;
        group.dense_entries.push(pair);
        Ok(())
    }

    fn finish_group(&mut self) -> Result<(), CanonicalAdjacencyError> {
        let Some(mut group) = self.group.take() else {
            return Ok(());
        };
        if group.dense {
            if !group.dense_entries.is_empty() {
                self.flush_single_run_block(
                    group.key,
                    &group.dense_entries,
                    AdjacencyLayout::Dense,
                )?;
                group.dense_entries.clear();
                group.dense_entries_encoded_bytes = 0;
            }
        } else if !group.buffer.is_empty() {
            self.push_sparse_run(group.key, &group.buffer)?;
        }
        let pair_size = std::mem::size_of::<(u64, u64)>();
        let cap_bytes = self.retained_group_cap_bytes();
        Self::recycle_group_vec(&mut self.reused_buffer, group.buffer, cap_bytes);
        Self::recycle_group_vec(
            &mut self.reused_dense_entries,
            group.dense_entries,
            cap_bytes,
        );
        if self
            .reused_buffer
            .capacity()
            .saturating_add(self.reused_dense_entries.capacity())
            .saturating_mul(pair_size)
            > cap_bytes
        {
            self.reused_dense_entries = Vec::new();
        }
        let retained_bytes = self
            .reused_buffer
            .capacity()
            .saturating_add(self.reused_dense_entries.capacity())
            .saturating_mul(pair_size);
        if self.group_memory.charge_to(retained_bytes).is_err() {
            self.reused_buffer = Vec::new();
            self.reused_dense_entries = Vec::new();
            let _ = self.group_memory.charge_to(0);
        }
        Ok(())
    }

    fn push_sparse_run(
        &mut self,
        key: GroupKey,
        entries: &[(u64, u64)],
    ) -> Result<(), CanonicalAdjacencyError> {
        let target = self.target_block_bytes();
        if !self.sparse_block.is_empty() {
            let direction_changed = self.sparse_block.direction != Some(key.direction);
            let prospective =
                self.sparse_block
                    .encoded_bytes_with_run(key.endpoint, key.rel_type, entries)
                    as u64;
            if direction_changed || prospective > target {
                self.flush_sparse_block()?;
            }
        }
        let single_run_bytes = (BLOCK_HEADER_BYTES
            + encoded_run_len(0, key.endpoint.0, key.rel_type.0, entries))
            as u64;
        if single_run_bytes > target && entries.len() > 1 {
            // Even a single sparse run can exceed a tiny synthetic test target:
            // split cleanly across single-run Sparse blocks.
            let mut slice_start = 0usize;
            while slice_start < entries.len() {
                let mut slice_end = slice_start + 1;
                let mut prev_n = entries[slice_start].0;
                let mut prev_r = entries[slice_start].1;
                let mut entries_bytes =
                    varint_u64_len(prev_n) + varint_u64_len(zigzag_encode_i64(prev_r as i64));
                while slice_end < entries.len() {
                    let (n, r) = entries[slice_end];
                    let add = varint_u64_len(n.saturating_sub(prev_n))
                        + varint_u64_len(zigzag_encode_i64(r.wrapping_sub(prev_r) as i64));
                    let next_count = (slice_end - slice_start + 1) as u32;
                    let header_len = varint_u64_len(key.endpoint.0)
                        + varint_u32_len(key.rel_type.0)
                        + varint_u32_len(next_count);
                    if (BLOCK_HEADER_BYTES + header_len + entries_bytes + add) as u64 > target {
                        break;
                    }
                    entries_bytes += add;
                    prev_n = n;
                    prev_r = r;
                    slice_end += 1;
                }
                self.flush_single_run_block(
                    key,
                    &entries[slice_start..slice_end],
                    AdjacencyLayout::Sparse,
                )?;
                slice_start = slice_end;
            }
            return Ok(());
        }
        self.sparse_block
            .append_run(key.direction, key.endpoint, key.rel_type, entries)
    }

    fn flush_single_run_block(
        &mut self,
        key: GroupKey,
        entries: &[(u64, u64)],
        layout: AdjacencyLayout,
    ) -> Result<(), CanonicalAdjacencyError> {
        let mut block = PendingCsrBlock::default();
        block.append_run(key.direction, key.endpoint, key.rel_type, entries)?;
        self.write_csr_block(&block, layout)
    }

    fn flush_sparse_block(&mut self) -> Result<(), CanonicalAdjacencyError> {
        if self.sparse_block.is_empty() {
            return Ok(());
        }
        let block = std::mem::take(&mut self.sparse_block);
        let result = self.write_csr_block(&block, AdjacencyLayout::Sparse);
        self.sparse_block = block;
        self.sparse_block.clear();
        result
    }

    fn write_csr_block(
        &mut self,
        block: &PendingCsrBlock,
        layout: AdjacencyLayout,
    ) -> Result<(), CanonicalAdjacencyError> {
        if block.is_empty() {
            return Ok(());
        }
        let unit = self.work.start_unit()?;
        let direction = block
            .direction
            .expect("non-empty CSR block has a direction");
        let skip_bytes_len = block
            .skip_entries
            .len()
            .checked_mul(SKIP_ENTRY_BYTES)
            .ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency skip table size overflow".to_string(),
                )
            })?;
        let body_len_usize = skip_bytes_len
            .checked_add(block.runs_buf.len())
            .ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency block body length overflow".to_string(),
                )
            })?;
        let body_len =
            u32::try_from(body_len_usize).map_err(|_| CanonicalAdjacencyError::BlockTooLarge {
                block_bytes: (BLOCK_HEADER_BYTES + body_len_usize) as u64,
                max_bytes: u64::from(u32::MAX),
            })?;
        let block_bytes = (BLOCK_HEADER_BYTES as u64).saturating_add(u64::from(body_len));
        let hard_max = self.config.target_block_bytes.get().max(
            self.config
                .max_record_bytes
                .get()
                .saturating_add(BLOCK_HEADER_BYTES as u64),
        );
        if block_bytes > hard_max {
            return Err(CanonicalAdjacencyError::BlockTooLarge {
                block_bytes,
                max_bytes: hard_max,
            });
        }
        let length = NonZeroU64::new(block_bytes).expect("canonical adjacency block is non-empty");
        let mut header = [0u8; BLOCK_HEADER_BYTES];
        header[..8].copy_from_slice(BLOCK_MAGIC);
        header[8..10].copy_from_slice(&BLOCK_FORMAT_VERSION.to_le_bytes());
        header[10] = direction_tag(direction);
        header[11] = layout_tag(layout);
        header[12..20].copy_from_slice(&self.generation.0.to_le_bytes());
        header[20..28].copy_from_slice(&self.next_block_id.to_le_bytes());
        header[28..32].copy_from_slice(&block.run_count.to_le_bytes());
        header[32..36].copy_from_slice(&block.entry_count.to_le_bytes());
        header[36..40].copy_from_slice(&body_len.to_le_bytes());

        let mut body_crc = Crc32cHasher::new();
        body_crc.update(&header[..40]);
        let mut skip_buf = Vec::with_capacity(skip_bytes_len);
        for skip in &block.skip_entries {
            skip_buf.extend_from_slice(&skip.endpoint.to_le_bytes());
            skip_buf.extend_from_slice(&skip.rel_type.to_le_bytes());
            skip_buf.extend_from_slice(&skip.run_offset.to_le_bytes());
        }
        body_crc.update(&skip_buf);
        body_crc.update(&block.runs_buf);
        header[40..44].copy_from_slice(&body_crc.finish_u32().to_le_bytes());

        let mut block_digest = Crc32cHasher::new();
        let _wave = self.work.io_wave()?;
        write_double_hashed(
            &mut self.writer,
            &mut self.digest,
            &mut block_digest,
            &header,
        )?;
        if !skip_buf.is_empty() {
            write_double_hashed(
                &mut self.writer,
                &mut self.digest,
                &mut block_digest,
                &skip_buf,
            )?;
        }
        write_double_hashed(
            &mut self.writer,
            &mut self.digest,
            &mut block_digest,
            &block.runs_buf,
        )?;
        let descriptor = CanonicalAdjacencyBlockDescriptor {
            block_id: self.next_block_id,
            direction,
            layout,
            first_endpoint: block.first_endpoint,
            first_rel_type: block.first_rel_type,
            first_neighbor: block.first_neighbor,
            last_endpoint: block.last_endpoint,
            last_rel_type: block.last_rel_type,
            last_neighbor: block.last_neighbor,
            run_count: block.run_count,
            offset: self.artifact_len,
            length,
            content_digest: ContentDigest(block_digest.finish()),
            record_count: block.entry_count,
        };
        self.artifact_len = self.artifact_len.checked_add(length.get()).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency artifact length overflow".to_string(),
            )
        })?;
        self.next_block_id = self.next_block_id.checked_add(1).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt("canonical adjacency block id overflow".to_string())
        })?;
        match layout {
            AdjacencyLayout::Sparse => {
                self.sparse_block_count =
                    self.sparse_block_count.checked_add(1).ok_or_else(|| {
                        CanonicalAdjacencyError::Corrupt(
                            "canonical adjacency sparse block count overflow".to_string(),
                        )
                    })?;
            }
            AdjacencyLayout::Dense => {
                self.dense_block_count =
                    self.dense_block_count.checked_add(1).ok_or_else(|| {
                        CanonicalAdjacencyError::Corrupt(
                            "canonical adjacency dense block count overflow".to_string(),
                        )
                    })?;
            }
        }
        drop(_wave);
        if let Some(descriptor_tree) = &mut self.descriptor_tree {
            descriptor_tree.push(
                descriptor.descriptor_tree_key().to_vec(),
                descriptor.encode_descriptor_tree_value().to_vec(),
            )?;
        }
        if let Some(blocks) = &mut self.resident_blocks {
            blocks.push(descriptor);
        }
        unit.finish();
        Ok(())
    }

    fn finish(
        mut self,
        relationship_count: u64,
    ) -> Result<FinishedArtifact, CanonicalAdjacencyError> {
        self.finish_group()?;
        self.reused_buffer = Vec::new();
        self.reused_dense_entries = Vec::new();
        let _ = self.group_memory.charge_to(0);
        self.flush_sparse_block()?;
        {
            let unit = self.work.start_unit()?;
            let _wave = self.work.io_wave()?;
            self.writer.flush()?;
            self.writer.get_ref().sync_all()?;
            unit.finish();
        }
        let artifact_integrity = self.digest.finish();
        let artifact = CanonicalAdjacencyArtifactMetadata {
            encoded_len: self.artifact_len,
            encoded_crc32c: artifact_integrity.crc32c.as_u64(),
            encoded_sha256: artifact_integrity.sha256,
        };
        let resident_manifest =
            self.resident_blocks
                .take()
                .map(|blocks| CanonicalAdjacencyManifest {
                    generation: self.generation,
                    artifact_id: ARTIFACT_ID,
                    artifact_len: artifact.encoded_len,
                    artifact_digest: ContentDigest(artifact.encoded_crc32c),
                    artifact_sha256: artifact.encoded_sha256,
                    relationship_count,
                    entry_count: self.entry_count,
                    blocks,
                });
        if let Some(manifest) = &resident_manifest {
            manifest.validate()?;
        }
        let expected_entries = relationship_count.checked_mul(2).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency relationship count overflow".to_string(),
            )
        })?;
        if self.entry_count != expected_entries {
            return Err(CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency wrote {} entries for {relationship_count} relationships",
                self.entry_count
            )));
        }
        let descriptor_tree = self
            .descriptor_tree
            .take()
            .map(GraphDescriptorTreeBuilder::finish)
            .transpose()?;
        Ok(FinishedArtifact {
            artifact,
            entry_count: self.entry_count,
            resident_manifest,
            sparse_block_count: self.sparse_block_count,
            dense_block_count: self.dense_block_count,
            descriptor_tree,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GroupKey {
    direction: AdjacencyDirection,
    endpoint: NodeId,
    rel_type: RelTypeId,
}

impl GroupKey {
    fn from_entry(entry: EntryKey) -> Result<Self, CanonicalAdjacencyError> {
        Ok(Self {
            direction: direction_from_tag(entry.direction)?,
            endpoint: NodeId(entry.endpoint),
            rel_type: RelTypeId(entry.rel_type),
        })
    }
}

struct PendingGroup {
    key: GroupKey,
    dense: bool,
    buffer: Vec<(u64, u64)>,
    buffer_bytes: u64,
    dense_entries: Vec<(u64, u64)>,
    dense_entries_encoded_bytes: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CanonicalAdjacencyReadReport {
    pub generation: u64,
    pub descriptor_pages_visited: u64,
    pub descriptor_page_bytes_decoded: u64,
    pub descriptor_storage_bytes_read: u64,
    pub descriptors_examined: u64,
    pub descriptor_cache_hits: u64,
    pub descriptor_cache_misses: u64,
    pub descriptor_cache_admission_rejections: u64,
    /// Endpoint scans answered from a leaf retained by an open
    /// `DescriptorLeafScope` instead of a descriptor root traversal (#1615).
    pub descriptor_retained_leaf_hits: u64,
    pub blocks_considered: u64,
    pub blocks_read: u64,
    pub bytes_read: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub records_decoded: u64,
    pub sparse_blocks_read: u64,
    pub dense_blocks_read: u64,
    /// Reference entries resolved through a canonical relationship lookup
    /// (#2161). Counted by the caller that performs the lookup, through
    /// `record_canonical_resolve`; key-only scans resolve nothing.
    pub canonical_resolves: u64,
    /// Canonical segment and descriptor bytes read by those lookups.
    pub canonical_resolve_bytes_read: u64,
    /// Canonical segment and descriptor cache hits of those lookups.
    pub canonical_resolve_cache_hits: u64,
    /// Canonical segment and descriptor cache misses of those lookups.
    pub canonical_resolve_cache_misses: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CanonicalAdjacencyScrubReport {
    pub descriptor_pages_checked: u64,
    pub descriptors_checked: u64,
    pub descriptor_bytes_checked: u64,
    pub adjacency_blocks_checked: u64,
    pub adjacency_records_checked: u64,
    pub adjacency_bytes_hashed: u64,
}

#[derive(Debug, Clone)]
enum CanonicalAdjacencyDescriptorBackend {
    Resident(Arc<CanonicalAdjacencyManifest>),
    Demand(GraphDescriptorTreeDemandReader),
}

#[derive(Debug, Clone)]
pub struct CanonicalAdjacencyReader {
    path: PathBuf,
    generation: ManifestGeneration,
    artifact_len: u64,
    artifact_digest: ContentDigest,
    artifact_sha256: Sha256Digest,
    relationship_count: u64,
    entry_count: u64,
    descriptors: CanonicalAdjacencyDescriptorBackend,
    range_reader: FileSegmentRangeReader,
    max_block_bytes: NonZeroU64,
    poisoned: Arc<AtomicBool>,
}

type ScanAdjacencyBlock<'a> = dyn FnMut(
        &CanonicalAdjacencyBlockDescriptor,
        &mut CanonicalAdjacencyReadReport,
    ) -> Result<CanonicalScanControl, CanonicalAdjacencyError>
    + 'a;

impl CanonicalAdjacencyReader {
    pub fn open(
        path: impl Into<PathBuf>,
        manifest: CanonicalAdjacencyManifest,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
        max_block_bytes: NonZeroU64,
    ) -> Result<Self, CanonicalAdjacencyError> {
        manifest.validate()?;
        let path = path.into();
        validate_artifact_header(&path, manifest.generation.0, manifest.artifact_len)?;
        for block in &manifest.blocks {
            if block.length.get() > max_block_bytes.get() {
                return Err(CanonicalAdjacencyError::BlockTooLarge {
                    block_bytes: block.length.get(),
                    max_bytes: max_block_bytes.get(),
                });
            }
        }
        let mut range_reader =
            FileSegmentRangeReader::new().with_cache(cache, store_id, manifest.generation);
        range_reader.register(manifest.artifact_id, path.clone());
        Ok(Self {
            path,
            generation: manifest.generation,
            artifact_len: manifest.artifact_len,
            artifact_digest: manifest.artifact_digest,
            artifact_sha256: manifest.artifact_sha256,
            relationship_count: manifest.relationship_count,
            entry_count: manifest.entry_count,
            descriptors: CanonicalAdjacencyDescriptorBackend::Resident(Arc::new(manifest)),
            range_reader,
            max_block_bytes,
            poisoned: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn open_demand_paged(
        path: impl Into<PathBuf>,
        binding: CanonicalAdjacencyGenerationArtifacts,
        root_reader: GraphDescriptorTreeRootReader,
        descriptor_config: GraphDescriptorTreeBuildConfig,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
        max_block_bytes: NonZeroU64,
    ) -> Result<Self, CanonicalAdjacencyError> {
        if binding.generation == 0
            || binding.adjacency_artifact.encoded_len < ARTIFACT_MAGIC.len() as u64 + 8
            || binding.entry_count
                != binding.relationship_count.checked_mul(2).ok_or_else(|| {
                    CanonicalAdjacencyError::Corrupt(
                        "canonical adjacency relationship count overflow".to_string(),
                    )
                })?
        {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency generation binding has invalid counts or artifact length"
                    .to_string(),
            ));
        }
        let root = root_reader.root();
        if root.kind != GraphDescriptorKind::CanonicalAdjacency
            || root.generation != binding.generation
            || root.source_commit_epoch != binding.source_commit_epoch
            || root.page_artifact_id != CANONICAL_ADJACENCY_DESCRIPTOR_ARTIFACT_ID
            || root.root.is_some() != (binding.entry_count != 0)
        {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency descriptor root does not match its generation binding"
                    .to_string(),
            ));
        }
        let path = path.into();
        validate_artifact_header(
            &path,
            binding.generation,
            binding.adjacency_artifact.encoded_len,
        )?;
        let demand = GraphDescriptorTreeDemandReader::open(
            root_reader,
            descriptor_config,
            Arc::clone(&cache),
            store_id,
        )?;
        let mut range_reader = FileSegmentRangeReader::new().with_cache(
            cache,
            store_id,
            ManifestGeneration(binding.generation),
        );
        range_reader.register(ARTIFACT_ID, path.clone());
        Ok(Self {
            path,
            generation: ManifestGeneration(binding.generation),
            artifact_len: binding.adjacency_artifact.encoded_len,
            artifact_digest: ContentDigest(binding.adjacency_artifact.encoded_crc32c),
            artifact_sha256: binding.adjacency_artifact.encoded_sha256,
            relationship_count: binding.relationship_count,
            entry_count: binding.entry_count,
            descriptors: CanonicalAdjacencyDescriptorBackend::Demand(demand),
            range_reader,
            max_block_bytes,
            poisoned: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub const fn generation(&self) -> ManifestGeneration {
        self.generation
    }

    pub const fn artifact_len(&self) -> u64 {
        self.artifact_len
    }

    pub const fn relationship_count(&self) -> u64 {
        self.relationship_count
    }

    pub const fn entry_count(&self) -> u64 {
        self.entry_count
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    pub fn estimate_endpoint_entries(
        &self,
        endpoint: NodeId,
        direction: AdjacencyDirection,
        rel_type: Option<RelTypeId>,
    ) -> Result<u64, CanonicalAdjacencyError> {
        self.ensure_healthy()?;
        let (lower_bound, upper_bound, upper_run_key) =
            descriptor_query_bounds(endpoint, direction, rel_type);
        let estimate_for_block = |block: &CanonicalAdjacencyBlockDescriptor| -> u64 {
            if block.run_count == 1 {
                u64::from(block.record_count)
            } else {
                u64::from(block.record_count.div_ceil(block.run_count))
            }
        };
        match &self.descriptors {
            CanonicalAdjacencyDescriptorBackend::Resident(manifest) => {
                let start = manifest
                    .blocks
                    .partition_point(|block| block.descriptor_tree_key() < lower_bound);
                let mut count = 0u64;
                for block in &manifest.blocks[start..] {
                    if block.direction != direction || block.first_run_key() > upper_run_key {
                        break;
                    }
                    count = count
                        .checked_add(estimate_for_block(block))
                        .ok_or_else(|| {
                            CanonicalAdjacencyError::Corrupt(
                                "canonical adjacency estimate overflow".to_string(),
                            )
                        })?;
                    if block.descriptor_tree_key() > upper_bound {
                        break;
                    }
                }
                Ok(count)
            }
            CanonicalAdjacencyDescriptorBackend::Demand(demand) => {
                let mut count = 0u64;
                let mut decode_error = None;
                let result = demand.scan_from(
                    &lower_bound,
                    GraphDescriptorTreeReadLimits::default(),
                    |key, value| {
                        match CanonicalAdjacencyBlockDescriptor::decode_descriptor_tree_entry(
                            key, value,
                        ) {
                            Ok(block) => {
                                if block.direction != direction
                                    || block.first_run_key() > upper_run_key
                                {
                                    return Ok(GraphDescriptorTreeScanControl::Stop);
                                }
                                count = match count.checked_add(estimate_for_block(&block)) {
                                    Some(count) => count,
                                    None => {
                                        decode_error = Some(CanonicalAdjacencyError::Corrupt(
                                            "canonical adjacency estimate overflow".to_string(),
                                        ));
                                        return Ok(GraphDescriptorTreeScanControl::Stop);
                                    }
                                };
                                if block.descriptor_tree_key() > upper_bound {
                                    Ok(GraphDescriptorTreeScanControl::Stop)
                                } else {
                                    Ok(GraphDescriptorTreeScanControl::Continue)
                                }
                            }
                            Err(error) => {
                                decode_error = Some(error);
                                Ok(GraphDescriptorTreeScanControl::Stop)
                            }
                        }
                    },
                );
                let result = match (result, decode_error) {
                    (_, Some(error)) => Err(error),
                    (Err(error), None) => Err(error.into()),
                    (Ok(_), None) => Ok(count),
                };
                self.poison_on_physical_failure(&result);
                result
            }
        }
    }

    /// Visits the inline relationship records of an endpoint's entries.
    ///
    /// Deprecated, and breaking since 0.45.0 (#2161): v10 adjacency entries
    /// are references without inline records, and this reader has no canonical
    /// segment reader to resolve them. The first reference entry ends the scan
    /// with `CanonicalAdjacencyError::Source` naming the relationship id; that
    /// error does not poison the reader.
    ///
    /// Migration: call [`Self::scan_endpoint_entries_control`] and resolve
    /// each `CanonicalAdjacencyEntry::CanonicalReference` with
    /// `CanonicalSegmentReader::get_relationship` from the same generation.
    #[deprecated(
        since = "0.45.0",
        note = "reference entries need canonical resolution; use scan_endpoint_entries_control and CanonicalSegmentReader::get_relationship (#2161)"
    )]
    pub fn scan_endpoint_control(
        &self,
        endpoint: NodeId,
        direction: AdjacencyDirection,
        rel_type: Option<RelTypeId>,
        mut consumer: impl FnMut(RelRecord) -> Result<CanonicalScanControl, CanonicalAdjacencyError>,
    ) -> Result<(CanonicalAdjacencyReadReport, CanonicalScanControl), CanonicalAdjacencyError> {
        self.scan_endpoint_entries_control(endpoint, direction, rel_type, |entry| match entry {
            CanonicalAdjacencyEntry::Inline(relationship) => consumer(relationship),
            CanonicalAdjacencyEntry::CanonicalReference { relationship_id } => {
                Err(CanonicalAdjacencyError::Source(format!(
                    "canonical adjacency relationship {} is a reference entry, which the deprecated scan_endpoint_control cannot return (#2161); use scan_endpoint_entries_control and resolve it with CanonicalSegmentReader::get_relationship from the same generation",
                    relationship_id.0
                )))
            }
        })
    }

    pub fn scan_endpoint_entries_control(
        &self,
        endpoint: NodeId,
        direction: AdjacencyDirection,
        rel_type: Option<RelTypeId>,
        mut consumer: impl FnMut(
            CanonicalAdjacencyEntry,
        ) -> Result<CanonicalScanControl, CanonicalAdjacencyError>,
    ) -> Result<(CanonicalAdjacencyReadReport, CanonicalScanControl), CanonicalAdjacencyError> {
        self.scan_endpoint_inputs_control(endpoint, direction, rel_type, |input| {
            consumer(input.decode())
        })
    }

    /// Key inspection validates encoded values without constructing a RelRecord.
    #[doc(hidden)]
    pub fn scan_endpoint_inputs_control(
        &self,
        endpoint: NodeId,
        direction: AdjacencyDirection,
        rel_type: Option<RelTypeId>,
        mut consumer: impl FnMut(
            CanonicalAdjacencyInput<'_>,
        ) -> Result<CanonicalScanControl, CanonicalAdjacencyError>,
    ) -> Result<(CanonicalAdjacencyReadReport, CanonicalScanControl), CanonicalAdjacencyError> {
        self.scan_endpoint_blocks_control(endpoint, direction, rel_type, &mut |block, report| {
            let read = self.read_accounted_block(block, report)?;
            scan_block_for_endpoint(
                &read.payload,
                self.generation,
                block,
                endpoint,
                rel_type,
                |input| {
                    let control = consumer(input)?;
                    report.records_decoded = report.records_decoded.saturating_add(1);
                    Ok(control)
                },
            )
        })
    }

    // Share descriptor traversal across callers. Dispatch once per block,
    // keeping the per-record consumer statically dispatched inside the block.
    fn scan_endpoint_blocks_control(
        &self,
        endpoint: NodeId,
        direction: AdjacencyDirection,
        rel_type: Option<RelTypeId>,
        scan_block: &mut ScanAdjacencyBlock<'_>,
    ) -> Result<(CanonicalAdjacencyReadReport, CanonicalScanControl), CanonicalAdjacencyError> {
        self.ensure_healthy()?;
        let (lower_bound, upper_bound, upper_run_key) =
            descriptor_query_bounds(endpoint, direction, rel_type);
        let result = match &self.descriptors {
            CanonicalAdjacencyDescriptorBackend::Resident(manifest) => {
                let start = manifest
                    .blocks
                    .partition_point(|block| block.descriptor_tree_key() < lower_bound);
                let mut report = CanonicalAdjacencyReadReport {
                    generation: self.generation.0,
                    ..Default::default()
                };
                let mut control = CanonicalScanControl::Continue;
                for block in &manifest.blocks[start..] {
                    if block.direction != direction || block.first_run_key() > upper_run_key {
                        break;
                    }
                    report.blocks_considered = report.blocks_considered.saturating_add(1);
                    control = scan_block(block, &mut report)?;
                    if control == CanonicalScanControl::Stop
                        || block.descriptor_tree_key() > upper_bound
                    {
                        break;
                    }
                }
                Ok((report, control))
            }
            CanonicalAdjacencyDescriptorBackend::Demand(demand) => {
                let mut report = CanonicalAdjacencyReadReport {
                    generation: self.generation.0,
                    ..CanonicalAdjacencyReadReport::default()
                };
                let mut scan_control = CanonicalScanControl::Continue;
                let mut scan_error = None;
                let descriptor_result = demand.scan_from_retained(
                    &lower_bound,
                    &upper_bound,
                    GraphDescriptorTreeReadLimits::default(),
                    |key, value| {
                        let block =
                            match CanonicalAdjacencyBlockDescriptor::decode_descriptor_tree_entry(
                                key, value,
                            ) {
                                Ok(block) => block,
                                Err(error) => {
                                    scan_error = Some(error);
                                    return Ok(GraphDescriptorTreeScanControl::Stop);
                                }
                            };
                        if block.direction != direction || block.first_run_key() > upper_run_key {
                            return Ok(GraphDescriptorTreeScanControl::Stop);
                        }
                        let past_upper = block.descriptor_tree_key() > upper_bound;
                        report.blocks_considered = match report.blocks_considered.checked_add(1) {
                            Some(count) => count,
                            None => {
                                scan_error = Some(CanonicalAdjacencyError::Corrupt(
                                    "canonical adjacency block accounting overflow".to_string(),
                                ));
                                return Ok(GraphDescriptorTreeScanControl::Stop);
                            }
                        };
                        match scan_block(&block, &mut report) {
                            Ok(control) => {
                                scan_control = control;
                                Ok(if control == CanonicalScanControl::Stop || past_upper {
                                    GraphDescriptorTreeScanControl::Stop
                                } else {
                                    GraphDescriptorTreeScanControl::Continue
                                })
                            }
                            Err(error) => {
                                scan_error = Some(error);
                                Ok(GraphDescriptorTreeScanControl::Stop)
                            }
                        }
                    },
                );
                match (descriptor_result, scan_error) {
                    (_, Some(error)) => Err(error),
                    (Err(error), None) => Err(error.into()),
                    (Ok((descriptor_report, _)), None) => {
                        report.record_descriptor_read(descriptor_report);
                        Ok((report, scan_control))
                    }
                }
            }
        };
        self.poison_on_physical_failure(&result);
        result
    }

    fn read_accounted_block(
        &self,
        block: &CanonicalAdjacencyBlockDescriptor,
        report: &mut CanonicalAdjacencyReadReport,
    ) -> Result<SegmentRangeRead, CanonicalAdjacencyError> {
        let read = self.read_block(block)?;
        if read.cache_miss {
            verify_csr_block_crc(&read.payload)?;
        }
        report.blocks_read = report.blocks_read.saturating_add(1);
        report.bytes_read = report.bytes_read.saturating_add(read.payload.len() as u64);
        report.cache_hits = report.cache_hits.saturating_add(u64::from(read.cache_hit));
        report.cache_misses = report
            .cache_misses
            .saturating_add(u64::from(read.cache_miss));
        match block.layout {
            AdjacencyLayout::Sparse => {
                report.sparse_blocks_read = report.sparse_blocks_read.saturating_add(1)
            }
            AdjacencyLayout::Dense => {
                report.dense_blocks_read = report.dense_blocks_read.saturating_add(1)
            }
        }
        Ok(read)
    }

    fn read_block(
        &self,
        block: &CanonicalAdjacencyBlockDescriptor,
    ) -> Result<SegmentRangeRead, CanonicalAdjacencyError> {
        if block.length.get() > self.max_block_bytes.get() {
            return Err(CanonicalAdjacencyError::BlockTooLarge {
                block_bytes: block.length.get(),
                max_bytes: self.max_block_bytes.get(),
            });
        }
        self.range_reader
            .read_range_with_report(&SegmentReadRange {
                artifact_id: ARTIFACT_ID,
                segment_ids: vec![block.block_id],
                offset: block.offset,
                length: block.length,
                content_digest: Some(block.content_digest),
            })
            .map_err(CanonicalAdjacencyError::from)
    }

    pub fn deep_scrub(&self) -> Result<CanonicalAdjacencyScrubReport, CanonicalAdjacencyError> {
        self.ensure_healthy()?;
        let result = self.deep_scrub_inner();
        self.poison_on_physical_failure(&result);
        result
    }

    fn deep_scrub_inner(&self) -> Result<CanonicalAdjacencyScrubReport, CanonicalAdjacencyError> {
        let adjacency_bytes_hashed = self.verify_whole_artifact()?;
        let mut artifact = File::open(&self.path)?;
        let mut expected_offset = (ARTIFACT_MAGIC.len() + 8) as u64;
        let mut expected_block_id = BLOCK_ID_BASE;
        let mut blocks_checked = 0u64;
        let mut records_checked = 0u64;
        let mut visit_block = |block: &CanonicalAdjacencyBlockDescriptor| {
            if block.offset != expected_offset || block.block_id != expected_block_id {
                return Err(CanonicalAdjacencyError::Corrupt(format!(
                    "canonical adjacency descriptor closure is not contiguous at block {}",
                    block.block_id
                )));
            }
            let encoded = read_block_uncached(&mut artifact, block, self.max_block_bytes)?;
            let decoded = verify_csr_block_full(&encoded, self.generation, block)?;
            records_checked = records_checked.checked_add(decoded).ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency scrub total record count overflow".to_string(),
                )
            })?;
            blocks_checked = blocks_checked.checked_add(1).ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency scrub block count overflow".to_string(),
                )
            })?;
            expected_offset = expected_offset
                .checked_add(block.length.get())
                .ok_or_else(|| {
                    CanonicalAdjacencyError::Corrupt(
                        "canonical adjacency scrub artifact offset overflow".to_string(),
                    )
                })?;
            expected_block_id = expected_block_id.checked_add(1).ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency scrub block id overflow".to_string(),
                )
            })?;
            Ok(())
        };

        let (descriptor_pages_checked, descriptors_checked, descriptor_bytes_checked) = match &self
            .descriptors
        {
            CanonicalAdjacencyDescriptorBackend::Resident(manifest) => {
                for block in &manifest.blocks {
                    visit_block(block)?;
                }
                (0, manifest.blocks.len() as u64, 0)
            }
            CanonicalAdjacencyDescriptorBackend::Demand(demand) => {
                let mut visit_error = None;
                let scrub = demand.deep_visit(|key, value| {
                    let result =
                        CanonicalAdjacencyBlockDescriptor::decode_descriptor_tree_entry(key, value)
                            .and_then(|block| visit_block(&block));
                    match result {
                        Ok(()) => Ok(GraphDescriptorTreeScanControl::Continue),
                        Err(error) => {
                            visit_error = Some(error);
                            Ok(GraphDescriptorTreeScanControl::Stop)
                        }
                    }
                });
                match (scrub, visit_error) {
                    (_, Some(error)) => return Err(error),
                    (Err(error), None) => return Err(error.into()),
                    (Ok(report), None) => (
                        report.checked_pages,
                        report.checked_descriptors,
                        report.page_bytes_decoded,
                    ),
                }
            }
        };
        if expected_offset != self.artifact_len
            || records_checked != self.entry_count
            || blocks_checked != descriptors_checked
        {
            return Err(CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency scrub closure bytes/records/blocks {expected_offset}/{records_checked}/{blocks_checked} do not match {}/{}/{}",
                self.artifact_len, self.entry_count, descriptors_checked
            )));
        }
        Ok(CanonicalAdjacencyScrubReport {
            descriptor_pages_checked,
            descriptors_checked,
            descriptor_bytes_checked,
            adjacency_blocks_checked: blocks_checked,
            adjacency_records_checked: records_checked,
            adjacency_bytes_hashed,
        })
    }

    fn verify_whole_artifact(&self) -> Result<u64, CanonicalAdjacencyError> {
        let mut file = File::open(&self.path)?;
        if file.metadata()?.len() != self.artifact_len {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency artifact length changed after open".to_string(),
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
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency scrub byte count overflow".to_string(),
                )
            })?;
        }
        let digest = hasher.finish();
        if digest.crc32c.as_u64() != self.artifact_digest.0 || digest.sha256 != self.artifact_sha256
        {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency artifact checksum mismatch during scrub".to_string(),
            ));
        }
        Ok(total)
    }

    fn ensure_healthy(&self) -> Result<(), CanonicalAdjacencyError> {
        if self.is_poisoned() {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency reader is poisoned by an earlier physical failure".to_string(),
            ));
        }
        Ok(())
    }

    fn poison_on_physical_failure<T>(&self, result: &Result<T, CanonicalAdjacencyError>) {
        if result.as_ref().is_err_and(error_requires_poison) {
            self.poisoned.store(true, Ordering::Release);
        }
    }
}

impl CanonicalAdjacencyReadReport {
    /// Charges one canonical relationship lookup that resolved a
    /// `CanonicalAdjacencyEntry::CanonicalReference` (#2161).
    pub fn record_canonical_resolve(&mut self, read: &crate::canonical::CanonicalReadReport) {
        self.canonical_resolves = self.canonical_resolves.saturating_add(1);
        let segment_bytes = if read.cache_misses > 0 {
            read.bytes_read
        } else {
            0
        };
        self.canonical_resolve_bytes_read = self
            .canonical_resolve_bytes_read
            .saturating_add(segment_bytes.saturating_add(read.descriptor_storage_bytes_read));
        self.canonical_resolve_cache_hits = self
            .canonical_resolve_cache_hits
            .saturating_add(read.cache_hits.saturating_add(read.descriptor_cache_hits));
        self.canonical_resolve_cache_misses = self.canonical_resolve_cache_misses.saturating_add(
            read.cache_misses
                .saturating_add(read.descriptor_cache_misses),
        );
    }

    /// Adds the canonical lookups charged to `resolves`, which a caller
    /// accumulates while the scan that returns `self` is running.
    pub fn add_canonical_resolves(&mut self, resolves: &Self) {
        self.canonical_resolves = self
            .canonical_resolves
            .saturating_add(resolves.canonical_resolves);
        self.canonical_resolve_bytes_read = self
            .canonical_resolve_bytes_read
            .saturating_add(resolves.canonical_resolve_bytes_read);
        self.canonical_resolve_cache_hits = self
            .canonical_resolve_cache_hits
            .saturating_add(resolves.canonical_resolve_cache_hits);
        self.canonical_resolve_cache_misses = self
            .canonical_resolve_cache_misses
            .saturating_add(resolves.canonical_resolve_cache_misses);
    }

    fn record_descriptor_read(&mut self, report: GraphDescriptorTreeReadReport) {
        self.descriptor_pages_visited = report.pages_visited;
        self.descriptor_page_bytes_decoded = report.page_bytes_decoded;
        self.descriptor_storage_bytes_read = report.storage_bytes_read;
        self.descriptors_examined = report.descriptors_emitted;
        self.descriptor_cache_hits = report.cache_hits;
        self.descriptor_cache_misses = report.cache_misses;
        self.descriptor_cache_admission_rejections = report.cache_admission_rejections;
        self.descriptor_retained_leaf_hits = report.retained_leaf_hits;
    }
}

fn make_descriptor_key(
    direction: AdjacencyDirection,
    endpoint: NodeId,
    rel_type: RelTypeId,
    neighbor: NodeId,
    block_id: u64,
) -> [u8; DESCRIPTOR_KEY_BYTES] {
    let mut key = [0u8; DESCRIPTOR_KEY_BYTES];
    key[0] = direction_tag(direction);
    key[1..9].copy_from_slice(&endpoint.0.to_be_bytes());
    key[9..13].copy_from_slice(&rel_type.0.to_be_bytes());
    key[13..21].copy_from_slice(&neighbor.0.to_be_bytes());
    key[21..29].copy_from_slice(&block_id.to_be_bytes());
    key
}

fn descriptor_query_bounds(
    endpoint: NodeId,
    direction: AdjacencyDirection,
    rel_type: Option<RelTypeId>,
) -> (
    [u8; DESCRIPTOR_KEY_BYTES],
    [u8; DESCRIPTOR_KEY_BYTES],
    (NodeId, RelTypeId),
) {
    let lower_rel_type = rel_type.unwrap_or(RelTypeId(0));
    let upper_rel_type = rel_type.unwrap_or(RelTypeId(u32::MAX));
    let lower = make_descriptor_key(direction, endpoint, lower_rel_type, NodeId(0), 0);
    let upper = make_descriptor_key(
        direction,
        endpoint,
        upper_rel_type,
        NodeId(u64::MAX),
        u64::MAX,
    );
    (lower, upper, (endpoint, upper_rel_type))
}

fn parse_prefixed_u16_magic(actual: &[u8], prefix: &[u8]) -> Option<u16> {
    if actual.len() != prefix.len() + 2 {
        return None;
    }
    match hawdb_core::parse_versioned_magic(prefix, 2, actual, u16::MAX) {
        hawdb_core::VersionedMagic::Known(version) | hawdb_core::VersionedMagic::Newer(version) => {
            Some(version)
        }
        hawdb_core::VersionedMagic::Malformed => {
            if &actual[..prefix.len()] == prefix
                && actual[prefix.len()] == b'0'
                && actual[prefix.len() + 1] == b'0'
            {
                Some(0)
            } else {
                None
            }
        }
    }
}

const fn unsupported_adjacency_version(found: u16, supported: u16) -> CanonicalAdjacencyError {
    CanonicalAdjacencyError::UnsupportedFormat(StorageFormatError::UnsupportedVersion {
        format: CANONICAL_ADJACENCY_FORMAT,
        found,
        supported,
    })
}

fn validate_artifact_header(
    path: &Path,
    generation: u64,
    expected_len: u64,
) -> Result<(), CanonicalAdjacencyError> {
    let metadata = fs::metadata(path)?;
    if metadata.len() != expected_len {
        return Err(CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency artifact length mismatch: expected {expected_len}, got {}",
            metadata.len()
        )));
    }
    let mut header = [0u8; 24];
    File::open(path)?.read_exact(&mut header)?;
    if &header[..16] != ARTIFACT_MAGIC {
        if let Some(found) = parse_prefixed_u16_magic(&header[..16], b"HAWDBADJACENCY") {
            return Err(unsupported_adjacency_version(
                found,
                ARTIFACT_FORMAT_VERSION,
            ));
        }
        return Err(CanonicalAdjacencyError::Corrupt(
            "canonical adjacency artifact has an invalid header".to_string(),
        ));
    }
    let stored_generation = u64::from_le_bytes(header[16..24].try_into().expect("fixed header"));
    if stored_generation != generation {
        return Err(CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency artifact generation {stored_generation} does not match binding {generation}"
        )));
    }
    Ok(())
}

fn read_block_uncached(
    file: &mut File,
    block: &CanonicalAdjacencyBlockDescriptor,
    max_block_bytes: NonZeroU64,
) -> Result<Vec<u8>, CanonicalAdjacencyError> {
    if block.length.get() > max_block_bytes.get() {
        return Err(CanonicalAdjacencyError::BlockTooLarge {
            block_bytes: block.length.get(),
            max_bytes: max_block_bytes.get(),
        });
    }
    let length = usize::try_from(block.length.get()).map_err(|_| {
        CanonicalAdjacencyError::BlockTooLarge {
            block_bytes: block.length.get(),
            max_bytes: usize::MAX as u64,
        }
    })?;
    file.seek(SeekFrom::Start(block.offset))?;
    let mut encoded = vec![0u8; length];
    file.read_exact(&mut encoded)?;
    if content_digest(&encoded) != block.content_digest {
        return Err(CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency block {} failed content digest verification",
            block.block_id
        )));
    }
    Ok(encoded)
}

fn error_requires_poison(error: &CanonicalAdjacencyError) -> bool {
    // Resource refusal and cancellation do not imply damaged bytes.
    if crate::reader_failure::is_admission_or_cancellation(error) {
        return false;
    }
    match error {
        CanonicalAdjacencyError::Io(_)
        | CanonicalAdjacencyError::Read(_)
        | CanonicalAdjacencyError::Corrupt(_) => true,
        CanonicalAdjacencyError::DescriptorTree(error) => matches!(
            error,
            GraphDescriptorTreeError::Io(_)
                | GraphDescriptorTreeError::Page(GraphDescriptorPageError::Corrupt(_))
                | GraphDescriptorTreeError::Corrupt(_)
        ),
        CanonicalAdjacencyError::Work(_)
        | CanonicalAdjacencyError::UnsupportedFormat(_)
        | CanonicalAdjacencyError::Source(_)
        | CanonicalAdjacencyError::RecordTooLarge { .. }
        | CanonicalAdjacencyError::MemoryBudgetExceeded { .. }
        | CanonicalAdjacencyError::SpillBudgetExceeded { .. }
        | CanonicalAdjacencyError::SpillRunBudgetExceeded { .. }
        | CanonicalAdjacencyError::BlockTooLarge { .. } => false,
    }
}

fn reject_existing_immutable_artifact(
    path: &Path,
    artifact: &str,
) -> Result<(), CanonicalAdjacencyError> {
    if path.exists() {
        return Err(CanonicalAdjacencyError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "immutable {artifact} artifact {} already exists",
                path.display()
            ),
        )));
    }
    Ok(())
}

struct ParsedCsrBlockHeader<'a> {
    direction: AdjacencyDirection,
    layout: AdjacencyLayout,
    generation: u64,
    block_id: u64,
    run_count: u32,
    entry_count: u32,
    body_crc32c: u32,
    skip_table: &'a [u8],
    skip_count: usize,
    runs_data: &'a [u8],
}

fn parse_csr_block_header(
    bytes: &[u8],
) -> Result<ParsedCsrBlockHeader<'_>, CanonicalAdjacencyError> {
    if bytes.len() >= 8 && &bytes[..8] != BLOCK_MAGIC {
        if let Some(found) = parse_prefixed_u16_magic(&bytes[..8], b"SKNADJ") {
            return Err(unsupported_adjacency_version(found, BLOCK_FORMAT_VERSION));
        }
        return Err(CanonicalAdjacencyError::Corrupt(
            "canonical adjacency block has an invalid magic".to_string(),
        ));
    }
    if bytes.len() < BLOCK_HEADER_BYTES {
        return Err(CanonicalAdjacencyError::Corrupt(
            "canonical adjacency block is shorter than its header".to_string(),
        ));
    }
    let version = u16::from_le_bytes(bytes[8..10].try_into().expect("fixed version"));
    if version != BLOCK_FORMAT_VERSION {
        return Err(unsupported_adjacency_version(version, BLOCK_FORMAT_VERSION));
    }
    let direction = direction_from_tag(bytes[10])?;
    let layout = layout_from_tag(bytes[11])?;
    let generation = u64::from_le_bytes(bytes[12..20].try_into().expect("fixed generation"));
    let block_id = u64::from_le_bytes(bytes[20..28].try_into().expect("fixed block id"));
    let run_count = u32::from_le_bytes(bytes[28..32].try_into().expect("fixed run count"));
    let entry_count = u32::from_le_bytes(bytes[32..36].try_into().expect("fixed entry count"));
    let body_len = u32::from_le_bytes(bytes[36..40].try_into().expect("fixed body len")) as usize;
    let body_crc32c = u32::from_le_bytes(bytes[40..44].try_into().expect("fixed body crc"));
    if run_count == 0
        || entry_count < run_count
        || (layout == AdjacencyLayout::Dense && run_count != 1)
    {
        return Err(CanonicalAdjacencyError::Corrupt(
            "canonical adjacency block has invalid run or entry counts".to_string(),
        ));
    }
    let expected_len = BLOCK_HEADER_BYTES.checked_add(body_len).ok_or_else(|| {
        CanonicalAdjacencyError::Corrupt("canonical adjacency block length overflow".to_string())
    })?;
    if bytes.len() != expected_len {
        return Err(CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency block length {} does not match header body length {body_len}",
            bytes.len()
        )));
    }
    let skip_count = (run_count as usize - 1) / SKIP_INTERVAL_RUNS;
    let skip_bytes = skip_count.checked_mul(SKIP_ENTRY_BYTES).ok_or_else(|| {
        CanonicalAdjacencyError::Corrupt(
            "canonical adjacency block skip table length overflow".to_string(),
        )
    })?;
    if skip_bytes > body_len {
        return Err(CanonicalAdjacencyError::Corrupt(
            "canonical adjacency block skip table exceeds body length".to_string(),
        ));
    }
    let body = &bytes[BLOCK_HEADER_BYTES..];
    Ok(ParsedCsrBlockHeader {
        direction,
        layout,
        generation,
        block_id,
        run_count,
        entry_count,
        body_crc32c,
        skip_table: &body[..skip_bytes],
        skip_count,
        runs_data: &body[skip_bytes..],
    })
}

fn verify_csr_block_crc(bytes: &[u8]) -> Result<(), CanonicalAdjacencyError> {
    let parsed = parse_csr_block_header(bytes)?;
    let mut crc = Crc32cHasher::new();
    crc.update(&bytes[..40]);
    crc.update(&bytes[BLOCK_HEADER_BYTES..]);
    if crc.finish_u32() != parsed.body_crc32c {
        return Err(CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency block {} failed CRC32C verification",
            parsed.block_id
        )));
    }
    Ok(())
}

fn read_skip_entry(skip_table: &[u8], index: usize) -> SkipEntry {
    let base = index * SKIP_ENTRY_BYTES;
    SkipEntry {
        endpoint: u64::from_le_bytes(
            skip_table[base..base + 8]
                .try_into()
                .expect("fixed skip endpoint"),
        ),
        rel_type: u32::from_le_bytes(
            skip_table[base + 8..base + 12]
                .try_into()
                .expect("fixed skip rel_type"),
        ),
        run_offset: u32::from_le_bytes(
            skip_table[base + 12..base + 16]
                .try_into()
                .expect("fixed skip run_offset"),
        ),
    }
}

fn scan_block_for_endpoint(
    bytes: &[u8],
    generation: ManifestGeneration,
    descriptor: &CanonicalAdjacencyBlockDescriptor,
    target_endpoint: NodeId,
    target_rel_type: Option<RelTypeId>,
    mut consumer: impl FnMut(
        CanonicalAdjacencyInput<'_>,
    ) -> Result<CanonicalScanControl, CanonicalAdjacencyError>,
) -> Result<CanonicalScanControl, CanonicalAdjacencyError> {
    let parsed = parse_csr_block_header(bytes)?;
    if parsed.generation != generation.0
        || parsed.block_id != descriptor.block_id
        || parsed.direction != descriptor.direction
        || parsed.layout != descriptor.layout
        || parsed.run_count != descriptor.run_count
        || parsed.entry_count != descriptor.record_count
    {
        return Err(CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency block {} metadata does not match its descriptor",
            descriptor.block_id
        )));
    }
    let target_key = (target_endpoint.0, target_rel_type.map_or(0, |t| t.0));
    let mut lo = 0usize;
    let mut hi = parsed.skip_count;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let skip = read_skip_entry(parsed.skip_table, mid);
        if (skip.endpoint, skip.rel_type) <= target_key {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let (start_run, start_offset, expected_skip) = if lo == 0 {
        (0usize, 0usize, None)
    } else {
        let skip_idx = lo - 1;
        let skip = read_skip_entry(parsed.skip_table, skip_idx);
        let offset = skip.run_offset as usize;
        if offset >= parsed.runs_data.len() {
            return Err(CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency block {} skip offset {offset} is out of bounds",
                descriptor.block_id
            )));
        }
        if lo < parsed.skip_count {
            let next_skip = read_skip_entry(parsed.skip_table, lo);
            if skip.run_offset >= next_skip.run_offset
                || (skip.endpoint, skip.rel_type) >= (next_skip.endpoint, next_skip.rel_type)
            {
                return Err(CanonicalAdjacencyError::Corrupt(format!(
                    "canonical adjacency block {} skip entries are not strictly ordered",
                    descriptor.block_id
                )));
            }
        }
        (
            (skip_idx + 1) * SKIP_INTERVAL_RUNS,
            offset,
            Some((skip.endpoint, skip.rel_type)),
        )
    };

    let mut cursor = Cursor::new(&parsed.runs_data[start_offset..]);
    let mut prev_endpoint = 0u64;
    let mut prev_run_key: Option<(u64, u32)> = None;
    for run_idx in start_run..parsed.run_count as usize {
        if run_idx.is_multiple_of(SKIP_INTERVAL_RUNS) {
            prev_endpoint = 0;
        }
        let endpoint_delta = cursor.read_varint_u64()?;
        let run_endpoint = prev_endpoint.checked_add(endpoint_delta).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency block {} endpoint delta overflow",
                descriptor.block_id
            ))
        })?;
        let run_rel_type = cursor.read_varint_u32()?;
        let count = cursor.read_varint_u32()?;
        let run_entries_len = cursor.read_varint_u32()? as usize;
        if count == 0 {
            return Err(CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency block {} contains an empty run",
                descriptor.block_id
            )));
        }
        if run_idx == start_run
            && let Some(expected) = expected_skip
            && (run_endpoint, run_rel_type) != expected
        {
            return Err(CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency block {} skip target does not match decoded run",
                descriptor.block_id
            )));
        }
        let run_key = (run_endpoint, run_rel_type);
        if prev_run_key.is_some_and(|prev| prev >= run_key) {
            return Err(CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency block {} runs are not strictly ordered",
                descriptor.block_id
            )));
        }
        prev_endpoint = run_endpoint;
        prev_run_key = Some(run_key);

        if run_endpoint > target_endpoint.0 {
            break;
        }
        if run_endpoint == target_endpoint.0 {
            if let Some(expected_rt) = target_rel_type {
                if run_rel_type > expected_rt.0 {
                    break;
                }
                if run_rel_type == expected_rt.0 {
                    let expected_end = cursor
                        .offset
                        .checked_add(run_entries_len)
                        .filter(|&end| end <= cursor.bytes.len())
                        .ok_or_else(|| {
                            CanonicalAdjacencyError::Corrupt(format!(
                                "canonical adjacency block {} run byte length is out of bounds",
                                descriptor.block_id
                            ))
                        })?;
                    let control = decode_matching_run(
                        &mut cursor,
                        count,
                        RelTypeId(run_rel_type),
                        descriptor.block_id,
                        &mut consumer,
                    )?;
                    if control == CanonicalScanControl::Continue && cursor.offset != expected_end {
                        return Err(CanonicalAdjacencyError::Corrupt(format!(
                            "canonical adjacency block {} run byte length disagrees with decoded entries",
                            descriptor.block_id
                        )));
                    }
                    return Ok(control);
                }
            } else {
                let expected_end = cursor
                    .offset
                    .checked_add(run_entries_len)
                    .filter(|&end| end <= cursor.bytes.len())
                    .ok_or_else(|| {
                        CanonicalAdjacencyError::Corrupt(format!(
                            "canonical adjacency block {} run byte length is out of bounds",
                            descriptor.block_id
                        ))
                    })?;
                let control = decode_matching_run(
                    &mut cursor,
                    count,
                    RelTypeId(run_rel_type),
                    descriptor.block_id,
                    &mut consumer,
                )?;
                if control == CanonicalScanControl::Stop {
                    return Ok(CanonicalScanControl::Stop);
                }
                if cursor.offset != expected_end {
                    return Err(CanonicalAdjacencyError::Corrupt(format!(
                        "canonical adjacency block {} run byte length disagrees with decoded entries",
                        descriptor.block_id
                    )));
                }
                continue;
            }
        }
        cursor.skip_exact(run_entries_len)?;
    }
    Ok(CanonicalScanControl::Continue)
}

fn decode_matching_run(
    cursor: &mut Cursor<'_>,
    count: u32,
    rel_type: RelTypeId,
    block_id: u64,
    consumer: &mut impl FnMut(
        CanonicalAdjacencyInput<'_>,
    ) -> Result<CanonicalScanControl, CanonicalAdjacencyError>,
) -> Result<CanonicalScanControl, CanonicalAdjacencyError> {
    let mut prev_neighbor = 0u64;
    let mut prev_rel_id = 0u64;
    let mut prev_pair: Option<(u64, u64)> = None;
    for _ in 0..count {
        let neighbor_delta = cursor.read_varint_u64()?;
        let neighbor = prev_neighbor.checked_add(neighbor_delta).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency block {block_id} neighbor delta overflow"
            ))
        })?;
        let rel_id_zigzag = cursor.read_varint_u64()?;
        let rel_id_delta = zigzag_decode_i64(rel_id_zigzag) as u64;
        let rel_id = prev_rel_id.wrapping_add(rel_id_delta);
        let pair = (neighbor, rel_id);
        if prev_pair.is_some_and(|prev| prev >= pair) {
            return Err(CanonicalAdjacencyError::Corrupt(format!(
                "canonical adjacency block {block_id} entries are not strictly ordered"
            )));
        }
        prev_neighbor = neighbor;
        prev_rel_id = rel_id;
        prev_pair = Some(pair);
        let control = consumer(CanonicalAdjacencyInput {
            relationship_id: crate::RelId(rel_id),
            neighbor_id: NodeId(neighbor),
            rel_type,
            _marker: std::marker::PhantomData,
        })?;
        if control == CanonicalScanControl::Stop {
            return Ok(CanonicalScanControl::Stop);
        }
    }
    Ok(CanonicalScanControl::Continue)
}

fn verify_csr_block_full(
    bytes: &[u8],
    generation: ManifestGeneration,
    descriptor: &CanonicalAdjacencyBlockDescriptor,
) -> Result<u64, CanonicalAdjacencyError> {
    let parsed = parse_csr_block_header(bytes)?;
    if parsed.generation != generation.0
        || parsed.block_id != descriptor.block_id
        || parsed.direction != descriptor.direction
        || parsed.layout != descriptor.layout
        || parsed.run_count != descriptor.run_count
        || parsed.entry_count != descriptor.record_count
    {
        return Err(CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency block {} metadata does not match its descriptor",
            descriptor.block_id
        )));
    }
    let summary = decode_and_verify_csr_block_body(bytes, &parsed)?;
    if summary.first_triple
        != (
            descriptor.first_endpoint,
            descriptor.first_rel_type,
            descriptor.first_neighbor,
        )
        || summary.last_triple
            != (
                descriptor.last_endpoint,
                descriptor.last_rel_type,
                descriptor.last_neighbor,
            )
    {
        return Err(CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency block {} bounds do not match its descriptor",
            descriptor.block_id
        )));
    }
    Ok(summary.entry_count)
}

struct VerifiedCsrBlockSummary {
    entry_count: u64,
    first_triple: (NodeId, RelTypeId, NodeId),
    last_triple: (NodeId, RelTypeId, NodeId),
}

fn decode_and_verify_csr_block_body(
    bytes: &[u8],
    parsed: &ParsedCsrBlockHeader<'_>,
) -> Result<VerifiedCsrBlockSummary, CanonicalAdjacencyError> {
    let mut crc = Crc32cHasher::new();
    crc.update(&bytes[..40]);
    crc.update(&bytes[BLOCK_HEADER_BYTES..]);
    if crc.finish_u32() != parsed.body_crc32c {
        return Err(CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency block {} failed CRC32C verification",
            parsed.block_id
        )));
    }
    let mut prev_skip: Option<SkipEntry> = None;
    for index in 0..parsed.skip_count {
        let entry = read_skip_entry(parsed.skip_table, index);
        if (entry.run_offset as usize) >= parsed.runs_data.len() {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency block skip offset exceeds runs payload".to_string(),
            ));
        }
        if let Some(prev) = prev_skip
            && ((prev.endpoint, prev.rel_type) >= (entry.endpoint, entry.rel_type)
                || prev.run_offset >= entry.run_offset)
        {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency block skip table is not strictly ordered".to_string(),
            ));
        }
        prev_skip = Some(entry);
    }

    let mut cursor = Cursor::new(parsed.runs_data);
    let mut prev_endpoint = 0u64;
    let mut prev_run_key: Option<(u64, u32)> = None;
    let mut total_entries = 0u64;
    let mut first_triple = None;
    let mut last_triple = None;
    for run_idx in 0..parsed.run_count as usize {
        let run_start_offset = cursor.offset;
        if run_idx.is_multiple_of(SKIP_INTERVAL_RUNS) {
            prev_endpoint = 0;
        }
        let endpoint_delta = cursor.read_varint_u64()?;
        let run_endpoint = prev_endpoint.checked_add(endpoint_delta).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency block endpoint delta overflow".to_string(),
            )
        })?;
        let run_rel_type = cursor.read_varint_u32()?;
        let count = cursor.read_varint_u32()?;
        let run_entries_len = cursor.read_varint_u32()? as usize;
        if count == 0 {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency block contains an empty run".to_string(),
            ));
        }
        if run_idx > 0 && run_idx.is_multiple_of(SKIP_INTERVAL_RUNS) {
            let skip = read_skip_entry(parsed.skip_table, run_idx / SKIP_INTERVAL_RUNS - 1);
            if skip.endpoint != run_endpoint
                || skip.rel_type != run_rel_type
                || skip.run_offset as usize != run_start_offset
            {
                return Err(CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency block skip entry does not match its run".to_string(),
                ));
            }
        }
        let run_key = (run_endpoint, run_rel_type);
        if prev_run_key.is_some_and(|prev| prev >= run_key) {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency block runs are not strictly ordered".to_string(),
            ));
        }
        prev_endpoint = run_endpoint;
        prev_run_key = Some(run_key);

        let entries_start = cursor.offset;
        let mut prev_neighbor = 0u64;
        let mut prev_rel_id = 0u64;
        let mut prev_pair: Option<(u64, u64)> = None;
        for _ in 0..count {
            let neighbor_delta = cursor.read_varint_u64()?;
            let neighbor = prev_neighbor.checked_add(neighbor_delta).ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency block neighbor delta overflow".to_string(),
                )
            })?;
            let rel_id_zigzag = cursor.read_varint_u64()?;
            let rel_id = prev_rel_id.wrapping_add(zigzag_decode_i64(rel_id_zigzag) as u64);
            let pair = (neighbor, rel_id);
            if prev_pair.is_some_and(|prev| prev >= pair) {
                return Err(CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency block entries are not strictly ordered".to_string(),
                ));
            }
            prev_neighbor = neighbor;
            prev_rel_id = rel_id;
            prev_pair = Some(pair);
            let triple = (
                NodeId(run_endpoint),
                RelTypeId(run_rel_type),
                NodeId(neighbor),
            );
            if first_triple.is_none() {
                first_triple = Some(triple);
            }
            last_triple = Some(triple);
            total_entries = total_entries.checked_add(1).ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency block entry count overflow".to_string(),
                )
            })?;
        }
        if cursor.offset.saturating_sub(entries_start) != run_entries_len {
            return Err(CanonicalAdjacencyError::Corrupt(
                "canonical adjacency block run byte length disagrees with decoded entries"
                    .to_string(),
            ));
        }
    }
    if !cursor.is_empty() || total_entries != u64::from(parsed.entry_count) {
        return Err(CanonicalAdjacencyError::Corrupt(
            "canonical adjacency block trailing bytes or entry count mismatch".to_string(),
        ));
    }
    Ok(VerifiedCsrBlockSummary {
        entry_count: total_entries,
        first_triple: first_triple.expect("validated non-empty CSR block has first entry"),
        last_triple: last_triple.expect("validated non-empty CSR block has last entry"),
    })
}

/// Fuzzing and standalone verification entry point for raw CSR adjacency block bytes.
/// Must return `Err` on malformed input and never panic or read out of bounds.
#[doc(hidden)]
pub fn decode_csr_block_for_fuzz(bytes: &[u8]) -> Result<u64, CanonicalAdjacencyError> {
    let parsed = parse_csr_block_header(bytes)?;
    let summary = decode_and_verify_csr_block_body(bytes, &parsed)?;
    Ok(summary.entry_count)
}

const fn zigzag_encode_i64(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

const fn zigzag_decode_i64(encoded: u64) -> i64 {
    ((encoded >> 1) as i64) ^ (-((encoded & 1) as i64))
}

const fn varint_u64_len(value: u64) -> usize {
    if value == 0 {
        1
    } else {
        ((64 - value.leading_zeros()) as usize).div_ceil(7)
    }
}

const fn varint_u32_len(value: u32) -> usize {
    if value == 0 {
        1
    } else {
        ((32 - value.leading_zeros()) as usize).div_ceil(7)
    }
}

fn encode_varint_u64(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn encode_varint_u32(mut value: u32, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn encoded_run_entries_len(entries: &[(u64, u64)]) -> usize {
    let mut len = 0usize;
    let mut prev_neighbor = 0u64;
    let mut prev_rel_id = 0u64;
    for &(neighbor, rel_id) in entries {
        len += varint_u64_len(neighbor.saturating_sub(prev_neighbor));
        len += varint_u64_len(zigzag_encode_i64(rel_id.wrapping_sub(prev_rel_id) as i64));
        prev_neighbor = neighbor;
        prev_rel_id = rel_id;
    }
    len
}

fn encoded_run_len(
    prev_endpoint: u64,
    endpoint: u64,
    rel_type: u32,
    entries: &[(u64, u64)],
) -> usize {
    let entries_len = encoded_run_entries_len(entries);
    varint_u64_len(endpoint.saturating_sub(prev_endpoint))
        + varint_u32_len(rel_type)
        + varint_u32_len(entries.len() as u32)
        + varint_u32_len(entries_len as u32)
        + entries_len
}

fn write_spill_entry(
    writer: &mut impl Write,
    entry: EntryKey,
) -> Result<(), CanonicalAdjacencyError> {
    writer.write_all(&[entry.direction])?;
    writer.write_all(&entry.endpoint.to_le_bytes())?;
    writer.write_all(&entry.rel_type.to_le_bytes())?;
    writer.write_all(&entry.neighbor.to_le_bytes())?;
    writer.write_all(&entry.rel_id.to_le_bytes())?;
    Ok(())
}

fn direction_tag(direction: AdjacencyDirection) -> u8 {
    match direction {
        AdjacencyDirection::Outgoing => 1,
        AdjacencyDirection::Incoming => 2,
    }
}

fn direction_from_tag(tag: u8) -> Result<AdjacencyDirection, CanonicalAdjacencyError> {
    match tag {
        1 => Ok(AdjacencyDirection::Outgoing),
        2 => Ok(AdjacencyDirection::Incoming),
        _ => Err(CanonicalAdjacencyError::Corrupt(format!(
            "invalid canonical adjacency direction {tag}"
        ))),
    }
}

fn layout_tag(layout: AdjacencyLayout) -> u8 {
    match layout {
        AdjacencyLayout::Sparse => 1,
        AdjacencyLayout::Dense => 2,
    }
}

fn layout_from_tag(tag: u8) -> Result<AdjacencyLayout, CanonicalAdjacencyError> {
    match tag {
        1 => Ok(AdjacencyLayout::Sparse),
        2 => Ok(AdjacencyLayout::Dense),
        _ => Err(CanonicalAdjacencyError::Corrupt(format!(
            "invalid canonical adjacency layout {tag}"
        ))),
    }
}

fn parse_u64(value: &str, name: &str) -> Result<u64, CanonicalAdjacencyError> {
    value.parse().map_err(|_| {
        CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency manifest has an invalid {name}: {value}"
        ))
    })
}

fn parse_u32(value: &str, name: &str) -> Result<u32, CanonicalAdjacencyError> {
    value.parse().map_err(|_| {
        CanonicalAdjacencyError::Corrupt(format!(
            "canonical adjacency manifest has an invalid {name}: {value}"
        ))
    })
}

fn required<T>(value: Option<T>, name: &str) -> Result<T, CanonicalAdjacencyError> {
    value.ok_or_else(|| {
        CanonicalAdjacencyError::Corrupt(format!("canonical adjacency manifest is missing {name}"))
    })
}

fn read_u32(reader: &mut impl Read) -> Result<u32, CanonicalAdjacencyError> {
    let mut bytes = [0u8; 4];
    reader.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
}

fn read_u64(reader: &mut impl Read) -> Result<u64, CanonicalAdjacencyError> {
    let mut bytes = [0u8; 8];
    reader.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    #[inline(always)]
    fn read_varint_u64(&mut self) -> Result<u64, CanonicalAdjacencyError> {
        let bytes = self.bytes;
        let offset = self.offset;
        if let Some(&first) = bytes.get(offset) {
            if first < 0x80 {
                self.offset = offset + 1;
                return Ok(u64::from(first));
            }
            if let Some(&second) = bytes.get(offset + 1)
                && second < 0x80
            {
                self.offset = offset + 2;
                return Ok(u64::from(first & 0x7f) | (u64::from(second) << 7));
            }
        }
        self.read_varint_u64_slow()
    }

    #[cold]
    #[inline(never)]
    fn read_varint_u64_slow(&mut self) -> Result<u64, CanonicalAdjacencyError> {
        let first = *self.bytes.get(self.offset).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency block ended inside varint".to_string(),
            )
        })?;
        self.offset += 1;
        if first < 0x80 {
            return Ok(u64::from(first));
        }
        let mut value = u64::from(first & 0x7f);
        let mut shift = 7u32;
        loop {
            let byte = *self.bytes.get(self.offset).ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency block ended inside varint".to_string(),
                )
            })?;
            self.offset += 1;
            if shift == 63 {
                if byte > 1 {
                    return Err(CanonicalAdjacencyError::Corrupt(
                        "canonical adjacency u64 varint overflow".to_string(),
                    ));
                }
                return Ok(value | (u64::from(byte) << 63));
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
            shift += 7;
        }
    }

    #[inline(always)]
    fn read_varint_u32(&mut self) -> Result<u32, CanonicalAdjacencyError> {
        let bytes = self.bytes;
        let offset = self.offset;
        if let Some(&first) = bytes.get(offset)
            && first < 0x80
        {
            self.offset = offset + 1;
            return Ok(u32::from(first));
        }
        self.read_varint_u32_slow()
    }

    #[cold]
    #[inline(never)]
    fn read_varint_u32_slow(&mut self) -> Result<u32, CanonicalAdjacencyError> {
        let first = *self.bytes.get(self.offset).ok_or_else(|| {
            CanonicalAdjacencyError::Corrupt(
                "canonical adjacency block ended inside u32 varint".to_string(),
            )
        })?;
        self.offset += 1;
        if first < 0x80 {
            return Ok(u32::from(first));
        }
        let mut value = u32::from(first & 0x7f);
        let mut shift = 7u32;
        loop {
            let byte = *self.bytes.get(self.offset).ok_or_else(|| {
                CanonicalAdjacencyError::Corrupt(
                    "canonical adjacency block ended inside u32 varint".to_string(),
                )
            })?;
            self.offset += 1;
            if shift == 28 {
                if byte > 0x0f {
                    return Err(CanonicalAdjacencyError::Corrupt(
                        "canonical adjacency u32 varint overflow".to_string(),
                    ));
                }
                return Ok(value | (u32::from(byte) << 28));
            }
            value |= u32::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
            shift += 7;
        }
    }

    #[inline(always)]
    fn skip_exact(&mut self, len: usize) -> Result<(), CanonicalAdjacencyError> {
        if let Some(end) = self.offset.checked_add(len)
            && end <= self.bytes.len()
        {
            self.offset = end;
            return Ok(());
        }
        Self::corrupt_truncated_run()
    }

    #[cold]
    #[inline(never)]
    fn corrupt_truncated_run() -> Result<(), CanonicalAdjacencyError> {
        Err(CanonicalAdjacencyError::Corrupt(
            "canonical adjacency block run byte length exceeds block bounds".to_string(),
        ))
    }

    const fn is_empty(&self) -> bool {
        self.offset == self.bytes.len()
    }
}

fn write_hashed(
    writer: &mut impl Write,
    digest: &mut IntegrityHasher,
    bytes: &[u8],
) -> Result<(), CanonicalAdjacencyError> {
    writer.write_all(bytes)?;
    digest.update(bytes);
    Ok(())
}

fn write_double_hashed(
    writer: &mut impl Write,
    artifact_digest: &mut IntegrityHasher,
    block_digest: &mut Crc32cHasher,
    bytes: &[u8],
) -> Result<(), CanonicalAdjacencyError> {
    writer.write_all(bytes)?;
    artifact_digest.update(bytes);
    block_digest.update(bytes);
    Ok(())
}

#[cfg(test)]
mod tests {

    #[test]
    fn nested_resource_and_cancellation_refusals_do_not_poison() {
        for error in crate::reader_failure::tests::refusals() {
            assert!(!super::error_requires_poison(
                &super::CanonicalAdjacencyError::Io(error)
            ));
        }
        assert!(super::error_requires_poison(
            &super::CanonicalAdjacencyError::Io(std::io::Error::from(
                std::io::ErrorKind::UnexpectedEof
            ),)
        ));
        assert!(super::error_requires_poison(
            &super::CanonicalAdjacencyError::Corrupt("damaged bytes".into())
        ));
    }
    use super::*;
    use crate::RelId;
    use std::collections::BTreeMap;

    fn test_path(name: &str) -> PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "hawdb-canonical-adjacency-{name}-{}-{nonce}",
            std::process::id(),
        ))
    }

    /// #2161: v10 CSR adjacency entries are canonical references without inline
    /// payloads; the deprecated record scan refuses reference entries without
    /// poisoning the reader, and v9 adjacency files/manifests/descriptors/blocks
    /// return a typed `UnsupportedFormat` error.
    #[test]
    fn v10_reference_entries_and_deprecated_scan_refusal() {
        let root = test_path("v10-reference");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let relationships = (1..=6u64).map(|id| {
            let mut record = relationship(id, 1, 10 + id, 2);
            record
                .properties
                .insert("since".into(), hawdb_core::Value::Int(id as i64));
            Ok::<_, CanonicalAdjacencyError>(record)
        });
        let path = root.join("adjacency.hawdb");
        let output = CanonicalAdjacencyWriter::new(CanonicalAdjacencyConfig::default())
            .write_fallible(&path, ManifestGeneration(1), relationships)
            .unwrap();
        let manifest = CanonicalAdjacencyManifest::decode(
            &output.resident_manifest.as_ref().unwrap().encode().unwrap(),
        )
        .unwrap();
        let reader = CanonicalAdjacencyReader::open(
            &path,
            manifest,
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(1),
            NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        )
        .unwrap();
        let mut entries = Vec::new();
        reader
            .scan_endpoint_entries_control(
                NodeId(1),
                AdjacencyDirection::Outgoing,
                Some(RelTypeId(2)),
                |entry| {
                    let CanonicalAdjacencyEntry::CanonicalReference { relationship_id } = entry
                    else {
                        panic!("v10 adjacency must emit reference entries");
                    };
                    entries.push(relationship_id);
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();
        let mut keys = Vec::new();
        reader
            .scan_endpoint_inputs_control(
                NodeId(1),
                AdjacencyDirection::Outgoing,
                Some(RelTypeId(2)),
                |input| {
                    keys.push((input.relationship_id, input.neighbor_id));
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(entries, (1..=6).map(RelId).collect::<Vec<_>>());
        assert_eq!(
            keys,
            (1..=6)
                .map(|id| (RelId(id), NodeId(10 + id)))
                .collect::<Vec<_>>()
        );
        let mut records = Vec::new();
        #[allow(deprecated)]
        let deprecated = reader.scan_endpoint_control(
            NodeId(1),
            AdjacencyDirection::Outgoing,
            Some(RelTypeId(2)),
            |record| {
                records.push(record.id);
                Ok(CanonicalScanControl::Continue)
            },
        );
        let error = deprecated.unwrap_err();
        assert!(
            matches!(&error, CanonicalAdjacencyError::Source(message) if message.contains("reference entry") && message.contains("scan_endpoint_entries_control")),
            "{error}"
        );
        assert!(records.is_empty());
        assert!(!reader.poisoned.load(Ordering::Acquire));
        reader
            .scan_endpoint_inputs_control(
                NodeId(1),
                AdjacencyDirection::Outgoing,
                Some(RelTypeId(2)),
                |_| Ok(CanonicalScanControl::Continue),
            )
            .unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn v9_adjacency_surfaces_return_typed_unsupported_format() {
        let root = test_path("v9-typed-refusal");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        // 1. v9 artifact header (`HAWDBADJACENCY01`)
        let v9_artifact = root.join("adjacency.1.hawdb");
        let mut header = Vec::new();
        header.extend_from_slice(b"HAWDBADJACENCY01");
        header.extend_from_slice(&1u64.to_le_bytes());
        fs::write(&v9_artifact, &header).unwrap();
        let err = validate_artifact_header(&v9_artifact, 1, header.len() as u64).unwrap_err();
        assert!(
            matches!(
                err,
                CanonicalAdjacencyError::UnsupportedFormat(
                    StorageFormatError::UnsupportedVersion {
                        format,
                        found: 1,
                        supported: 2,
                    }
                ) if format == CANONICAL_ADJACENCY_FORMAT
            ),
            "unexpected artifact error: {err:?}"
        );
        assert!(!error_requires_poison(&err));
        assert_eq!(
            hawdb_core::HawDBError::from_storage_error(err),
            hawdb_core::HawDBError::UnsupportedStorageFormat(
                StorageFormatError::UnsupportedVersion {
                    format: CANONICAL_ADJACENCY_FORMAT,
                    found: 1,
                    supported: 2,
                }
            )
        );

        // 2. v9 manifest header (`HAWDB_CANONICAL_ADJACENCY_MANIFEST_V1`)
        let manifest_err =
            CanonicalAdjacencyManifest::decode("HAWDB_CANONICAL_ADJACENCY_MANIFEST_V1\n")
                .unwrap_err();
        assert!(matches!(
            manifest_err,
            CanonicalAdjacencyError::UnsupportedFormat(StorageFormatError::UnsupportedVersion {
                format,
                found: 1,
                supported: 2,
            }) if format == CANONICAL_ADJACENCY_FORMAT
        ));

        // 3. v9 descriptor value (`SKADDS01`, 80 bytes)
        let mut v9_desc = vec![0u8; 80];
        v9_desc[..8].copy_from_slice(b"SKADDS01");
        v9_desc[8..10].copy_from_slice(&1u16.to_le_bytes());
        let desc_err = CanonicalAdjacencyBlockDescriptor::decode_descriptor_tree_entry(
            &[0u8; DESCRIPTOR_KEY_BYTES],
            &v9_desc,
        )
        .unwrap_err();
        assert!(matches!(
            desc_err,
            CanonicalAdjacencyError::UnsupportedFormat(StorageFormatError::UnsupportedVersion {
                format,
                found: 1,
                supported: 2,
            }) if format == CANONICAL_ADJACENCY_FORMAT
        ));

        // 4. v9 block header (`SKNADJ01`)
        let mut v9_block = vec![0u8; 44];
        v9_block[..8].copy_from_slice(b"SKNADJ01");
        let block_err = decode_csr_block_for_fuzz(&v9_block).unwrap_err();
        assert!(matches!(
            block_err,
            CanonicalAdjacencyError::UnsupportedFormat(StorageFormatError::UnsupportedVersion {
                format,
                found: 1,
                supported: 2,
            }) if format == CANONICAL_ADJACENCY_FORMAT
        ));

        fs::remove_dir_all(root).unwrap();
    }

    fn relationship(id: u64, source: u64, target: u64, rel_type: u32) -> RelRecord {
        RelRecord {
            id: RelId(id),
            source: NodeId(source),
            target: NodeId(target),
            rel_type: RelTypeId(rel_type),
            properties: BTreeMap::new(),
        }
    }

    fn assert_cancelled_checkpoint(error: &CanonicalAdjacencyError) {
        let mut source: &(dyn Error + 'static) = error;
        let mut stopped = false;
        loop {
            if let Some(work) = source.downcast_ref::<CheckpointWorkError>() {
                stopped |= matches!(
                    work,
                    CheckpointWorkError::Stopped(_)
                        | CheckpointWorkError::Io(hawdb_core::RuntimeIoWaveError::Stopped(_))
                );
            }
            let Some(next) = source.source() else { break };
            source = next;
        }
        assert!(stopped, "{error}");
    }

    #[test]
    fn checkpoint_units_adjacency_external_sort_reopens_every_direction() {
        use crate::background::CheckpointWorkProbe;
        use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};

        let root = test_path("checkpoint-external-sort");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("adjacency.hawdb");
        let descriptor_paths = GraphDescriptorTreePaths::new(
            root.join("descriptors.pages.hawdb"),
            root.join("descriptors.root.hawdb"),
        );
        let scheduler = LocalQosScheduler::new(LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(4),
            ..LocalQosPolicy::default()
        });
        let probe = Arc::new(CheckpointWorkProbe::default());
        let records = (0..2_000u64).rev().map(|index| {
            assert!(scheduler.state().running_background_operations > 0);
            Ok(relationship(index + 1, 1, index + 10, (index % 3) as u32))
        });
        let descriptor_config = GraphDescriptorTreeBuildConfig::default();
        let output = CanonicalAdjacencyWriter::new(CanonicalAdjacencyConfig {
            memory_budget_bytes: NonZeroU64::new(2048).unwrap(),
            target_block_bytes: NonZeroU64::new(256).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
            dense_degree_threshold: NonZeroUsize::new(4).unwrap(),
            ..CanonicalAdjacencyConfig::default()
        })
        .with_work_context(probe.context(scheduler.clone()))
        .write_fallible_with_descriptor_tree(
            &path,
            descriptor_paths.clone(),
            ManifestGeneration(51),
            51,
            descriptor_config,
            records,
        )
        .unwrap();
        probe.assert_released(&scheduler);
        assert_eq!(output.report.relationship_count, 2_000);
        assert_eq!(output.report.entry_count, 4_000);
        assert!(output.report.spill_run_count > 4);
        assert!(probe.completed.load(Ordering::SeqCst) > 2_000);
        assert!(probe.peak_units.load(Ordering::SeqCst) <= 4);
        let root_reader = GraphDescriptorTreeRootReader::open_bound(
            descriptor_paths,
            output
                .descriptor_tree
                .as_ref()
                .unwrap()
                .generation_artifacts(),
            descriptor_config,
        )
        .unwrap();
        let reader = CanonicalAdjacencyReader::open_demand_paged(
            &path,
            output.generation_artifacts().unwrap(),
            root_reader,
            descriptor_config,
            Arc::new(SegmentCache::new(128 * 1024)),
            StoreId(51),
            NonZeroU64::new(4096).unwrap(),
        )
        .unwrap();
        for rel_type in 0..3 {
            let mut ids = Vec::new();
            reader
                .scan_endpoint_inputs_control(
                    NodeId(1),
                    AdjacencyDirection::Outgoing,
                    Some(RelTypeId(rel_type)),
                    |input| {
                        assert_eq!(input.neighbor_id, NodeId(input.relationship_id.0 + 9));
                        ids.push(input.relationship_id.0);
                        Ok(CanonicalScanControl::Continue)
                    },
                )
                .unwrap();
            assert_eq!(
                ids,
                (0..2_000u64)
                    .filter(|index| index % 3 == u64::from(rel_type))
                    .map(|index| index + 1)
                    .collect::<Vec<_>>()
            );
        }
        for index in 0..2_000u64 {
            let mut ids = Vec::new();
            reader
                .scan_endpoint_inputs_control(
                    NodeId(index + 10),
                    AdjacencyDirection::Incoming,
                    Some(RelTypeId((index % 3) as u32)),
                    |input| {
                        assert_eq!(input.neighbor_id, NodeId(1));
                        ids.push(input.relationship_id.0);
                        Ok(CanonicalScanControl::Continue)
                    },
                )
                .unwrap();
            assert_eq!(ids, vec![index + 1]);
        }
        assert!(fs::read_dir(&root).unwrap().all(|entry| !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".tmp")));
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn checkpoint_units_adjacency_cancel_inside_merge_releases_all_runs() {
        use crate::background::CheckpointWorkProbe;
        use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};

        let root = test_path("checkpoint-merge-cancel");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("adjacency.hawdb");
        let scheduler = LocalQosScheduler::new(LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(4),
            ..LocalQosPolicy::default()
        });
        let probe = Arc::new(CheckpointWorkProbe::default());
        let mut records = (0..128u64)
            .rev()
            .map(|index| Ok(relationship(index + 1, 1, index + 10, 1)));
        let exhausted = std::cell::Cell::new(false);
        let records = std::iter::from_fn(|| {
            let next = records.next();
            if next.is_none() {
                exhausted.set(true);
                // At most four entries remain in the final bounded chunk.
                // Sixty-four more units necessarily enter run compaction,
                // before its multiple levels can reach the final artifact.
                probe.cancel_after.store(
                    probe.completed.load(Ordering::SeqCst) + 64,
                    Ordering::SeqCst,
                );
            }
            next
        });
        let error = CanonicalAdjacencyWriter::new(CanonicalAdjacencyConfig {
            memory_budget_bytes: NonZeroU64::new(512).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
            ..CanonicalAdjacencyConfig::default()
        })
        .with_work_context(probe.context(scheduler.clone()))
        .write_fallible(&path, ManifestGeneration(52), records)
        .unwrap_err();
        assert!(exhausted.get());
        assert_cancelled_checkpoint(&error);
        probe.assert_released(&scheduler);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn checkpoint_units_adjacency_cancel_at_every_io_admission_cleans_temporary_files() {
        use crate::background::CheckpointWorkProbe;
        use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};

        let mut successful_waves = 0;
        let mut cancel_at = 0;
        loop {
            let root = test_path("checkpoint-io-cancel");
            fs::create_dir_all(&root).unwrap();
            let path = root.join("adjacency.hawdb");
            let scheduler = LocalQosScheduler::new(LocalQosPolicy {
                max_background_operations: Some(1),
                max_total_background_operations: Some(4),
                ..LocalQosPolicy::default()
            });
            let probe = Arc::new(CheckpointWorkProbe::default());
            probe.cancel_on_io_wave.store(cancel_at, Ordering::SeqCst);
            let result = CanonicalAdjacencyWriter::new(CanonicalAdjacencyConfig {
                memory_budget_bytes: NonZeroU64::new(192).unwrap(),
                target_block_bytes: NonZeroU64::new(256).unwrap(),
                max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
                ..CanonicalAdjacencyConfig::default()
            })
            .with_work_context(probe.context(scheduler.clone()))
            .write_fallible_with_descriptor_tree(
                &path,
                GraphDescriptorTreePaths::new(
                    root.join("descriptors.pages.hawdb"),
                    root.join("descriptors.root.hawdb"),
                ),
                ManifestGeneration(53),
                53,
                GraphDescriptorTreeBuildConfig::default(),
                (0..3u64)
                    .rev()
                    .map(|index| Ok(relationship(index + 1, 1, index + 10, 1))),
            );
            if cancel_at == 0 {
                assert_eq!(result.unwrap().report.entry_count, 6);
                successful_waves = probe.io_waves.load(Ordering::SeqCst);
                assert!(successful_waves > 20);
            } else {
                assert_cancelled_checkpoint(&result.unwrap_err());
            }
            probe.assert_released(&scheduler);
            for entry in fs::read_dir(&root).unwrap() {
                let path = entry.unwrap().path();
                assert_ne!(
                    path.extension().and_then(|extension| extension.to_str()),
                    Some("tmp"),
                    "wave {cancel_at} leaked {}",
                    path.display()
                );
            }
            fs::remove_dir_all(root).unwrap();
            cancel_at += 1;
            if cancel_at > successful_waves {
                break;
            }
        }
    }

    #[test]
    fn checkpoint_units_adjacency_rejects_corrupt_spill_header_and_truncated_entry() {
        let root = test_path("checkpoint-spill-bound");
        fs::create_dir_all(&root).unwrap();
        let bad_header = root.join("bad-header.tmp");
        fs::write(&bad_header, b"BADHDR00").unwrap();
        assert!(matches!(
            RunReader::open(&bad_header),
            Err(CanonicalAdjacencyError::Corrupt(_))
        ));

        let truncated = root.join("truncated.tmp");
        {
            let mut file = File::create(&truncated).unwrap();
            file.write_all(RUN_HEADER).unwrap();
            file.write_all(&[direction_tag(AdjacencyDirection::Outgoing), 1, 2, 3])
                .unwrap();
        }
        let mut reader = RunReader::open(&truncated).unwrap();
        assert!(matches!(
            reader.next_key(),
            Err(CanonicalAdjacencyError::Io(_))
        ));
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn external_sort_builds_sparse_and_dense_endpoint_blocks() {
        let root = test_path("sparse-dense");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let path = root.join("adjacency.hawdb");
        let config = CanonicalAdjacencyConfig {
            memory_budget_bytes: NonZeroU64::new(128).unwrap(),
            target_block_bytes: NonZeroU64::new(60).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
            dense_degree_threshold: NonZeroUsize::new(4).unwrap(),
            ..CanonicalAdjacencyConfig::default()
        };
        let relationships = vec![
            relationship(7, 1, 1700, 3),
            relationship(2, 1, 1200, 3),
            relationship(9, 2, 1900, 3),
            relationship(1, 1, 1100, 3),
            relationship(5, 1, 1500, 3),
            relationship(8, 1, 1800, 3),
            relationship(6, 1, 1600, 3),
        ];
        let output = CanonicalAdjacencyWriter::new(config)
            .write_fallible(
                &path,
                ManifestGeneration(4),
                relationships.into_iter().map(Ok),
            )
            .unwrap();
        assert!(output.descriptor_tree.is_none());
        assert!(output.report.spill_run_count > 1);
        // Endpoint 1 outgoing is dense (>= 4) and splits across multiple blocks;
        // sparse runs pack into CSR blocks (fewer than 1 block per run).
        assert!(output.report.sparse_block_count >= 2);
        assert!(output.report.sparse_block_count < 8);
        assert!(output.report.dense_block_count >= 2);
        let resident_manifest = output
            .resident_manifest
            .as_ref()
            .expect("resident writer emits a manifest for codec tests");
        let manifest =
            CanonicalAdjacencyManifest::decode(&resident_manifest.encode().unwrap()).unwrap();
        let cache = Arc::new(SegmentCache::new(1024 * 1024));
        let reader = CanonicalAdjacencyReader::open(
            &path,
            manifest,
            cache,
            StoreId(1),
            NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        )
        .unwrap();
        let mut ids = Vec::new();
        let (report, control) = reader
            .scan_endpoint_inputs_control(
                NodeId(1),
                AdjacencyDirection::Outgoing,
                Some(RelTypeId(3)),
                |input| {
                    ids.push(input.relationship_id.0);
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(control, CanonicalScanControl::Continue);
        assert_eq!(ids, vec![1, 2, 5, 6, 7, 8]);
        assert_eq!(report.records_decoded, 6);
        assert_eq!(report.blocks_read, output.report.dense_block_count);
        assert_eq!(report.dense_blocks_read, output.report.dense_block_count);
        assert!(fs::read_dir(&root).unwrap().all(|entry| !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .contains(".run.")));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn descriptor_tree_entry_codec_is_order_preserving_and_symmetric() {
        let first = CanonicalAdjacencyBlockDescriptor {
            block_id: BLOCK_ID_BASE,
            direction: AdjacencyDirection::Outgoing,
            layout: AdjacencyLayout::Sparse,
            first_endpoint: NodeId(9),
            first_rel_type: RelTypeId(3),
            first_neighbor: NodeId(10),
            last_endpoint: NodeId(12),
            last_rel_type: RelTypeId(4),
            last_neighbor: NodeId(20),
            run_count: 3,
            offset: 48,
            length: NonZeroU64::new(512).unwrap(),
            content_digest: ContentDigest(17),
            record_count: 7,
        };
        let mut second = first.clone();
        second.block_id += 1;
        second.first_endpoint = NodeId(13);
        second.last_endpoint = NodeId(15);
        second.first_neighbor = NodeId(21);
        second.last_neighbor = NodeId(30);
        assert!(first.descriptor_tree_key() < second.descriptor_tree_key());
        assert_eq!(
            CanonicalAdjacencyBlockDescriptor::decode_descriptor_tree_entry(
                &first.descriptor_tree_key(),
                &first.encode_descriptor_tree_value(),
            )
            .unwrap(),
            first
        );

        let mut drifted_key = first.descriptor_tree_key();
        drifted_key[20] ^= 1;
        assert!(
            CanonicalAdjacencyBlockDescriptor::decode_descriptor_tree_entry(
                &drifted_key,
                &first.encode_descriptor_tree_value(),
            )
            .is_err()
        );
    }

    #[test]
    fn writer_publishes_descriptor_root_after_adjacency_artifact() {
        let root = test_path("descriptor-root");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let adjacency_path = root.join("adjacency.7.hawdb");
        let descriptor_paths = GraphDescriptorTreePaths::new(
            root.join(canonical_adjacency_descriptor_page_file(7)),
            root.join(canonical_adjacency_descriptor_root_file(7)),
        );
        let descriptor_config = GraphDescriptorTreeBuildConfig {
            page_limits: crate::graph_descriptor_page::GraphDescriptorPageLimits {
                max_page_bytes: NonZeroUsize::new(512).unwrap(),
                max_entries: NonZeroUsize::new(4).unwrap(),
                max_key_bytes: NonZeroUsize::new(64).unwrap(),
                max_value_bytes: NonZeroUsize::new(128).unwrap(),
            },
            max_root_bytes: NonZeroUsize::new(4096).unwrap(),
            max_page_count: NonZeroU64::new(4096).unwrap(),
            max_page_artifact_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
            max_intermediate_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
        };
        let relationships = (0..128).map(|index| {
            Ok(relationship(
                index + 1,
                index % 11 + 1,
                index + 100,
                (index % 3 + 1) as u32,
            ))
        });
        let output = CanonicalAdjacencyWriter::new(CanonicalAdjacencyConfig::default())
            .write_fallible_with_descriptor_tree(
                &adjacency_path,
                descriptor_paths.clone(),
                ManifestGeneration(7),
                29,
                descriptor_config,
                relationships,
            )
            .unwrap();
        let descriptor_tree = output
            .descriptor_tree
            .expect("descriptor tree is published");
        assert_eq!(
            descriptor_tree.root.descriptor_count,
            output
                .report
                .sparse_block_count
                .checked_add(output.report.dense_block_count)
                .unwrap()
        );
        assert!(adjacency_path.exists());
        let reader = crate::graph_descriptor_tree::GraphDescriptorTreeRootReader::open(
            descriptor_paths,
            descriptor_config,
        )
        .unwrap();
        assert_eq!(reader.root(), &descriptor_tree.root);
        assert_eq!(reader.report().page_payload_bytes_read, 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn writer_refuses_to_replace_an_existing_adjacency_generation() {
        let root = test_path("immutable-generation");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let adjacency_path = root.join("adjacency.7.hawdb");
        let descriptor_paths = GraphDescriptorTreePaths::new(
            root.join(canonical_adjacency_descriptor_page_file(7)),
            root.join(canonical_adjacency_descriptor_root_file(7)),
        );
        let writer = CanonicalAdjacencyWriter::new(CanonicalAdjacencyConfig::default());
        writer
            .write_fallible_with_descriptor_tree(
                &adjacency_path,
                descriptor_paths.clone(),
                ManifestGeneration(7),
                29,
                GraphDescriptorTreeBuildConfig::default(),
                [Ok(relationship(1, 1, 2, 3))],
            )
            .unwrap();
        let adjacency_before = fs::read(&adjacency_path).unwrap();
        let pages_before = fs::read(&descriptor_paths.page_artifact).unwrap();
        let root_before = fs::read(&descriptor_paths.root_manifest).unwrap();

        let error = writer
            .write_fallible_with_descriptor_tree(
                &adjacency_path,
                descriptor_paths.clone(),
                ManifestGeneration(7),
                30,
                GraphDescriptorTreeBuildConfig::default(),
                [Ok(relationship(2, 3, 4, 3))],
            )
            .expect_err("an existing adjacency generation must be immutable");
        assert_eq!(
            error.to_string(),
            format!(
                "immutable canonical adjacency data artifact {} already exists",
                adjacency_path.display()
            )
        );
        assert_eq!(fs::read(&adjacency_path).unwrap(), adjacency_before);
        assert_eq!(
            fs::read(&descriptor_paths.page_artifact).unwrap(),
            pages_before
        );
        assert_eq!(
            fs::read(&descriptor_paths.root_manifest).unwrap(),
            root_before
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn demand_reader_matches_resident_manifest_and_scrubs_without_cache_warming() {
        let root = test_path("demand-reader");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let adjacency_path = root.join("adjacency.7.hawdb");
        let descriptor_paths = GraphDescriptorTreePaths::new(
            root.join(canonical_adjacency_descriptor_page_file(7)),
            root.join(canonical_adjacency_descriptor_root_file(7)),
        );
        let descriptor_config = GraphDescriptorTreeBuildConfig {
            page_limits: crate::graph_descriptor_page::GraphDescriptorPageLimits {
                max_page_bytes: NonZeroUsize::new(512).unwrap(),
                max_entries: NonZeroUsize::new(4).unwrap(),
                max_key_bytes: NonZeroUsize::new(64).unwrap(),
                max_value_bytes: NonZeroUsize::new(128).unwrap(),
            },
            max_root_bytes: NonZeroUsize::new(4096).unwrap(),
            max_page_count: NonZeroU64::new(4096).unwrap(),
            max_page_artifact_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
            max_intermediate_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
        };
        let relationships = (0..256)
            .map(|index| {
                relationship(
                    index + 1,
                    index % 7 + 1,
                    index + 100,
                    (index % 3 + 1) as u32,
                )
            })
            .collect::<Vec<_>>();
        let expected_ids = relationships
            .iter()
            .filter(|relationship| {
                relationship.source == NodeId(1) && relationship.rel_type == RelTypeId(1)
            })
            .map(|relationship| relationship.id)
            .collect::<Vec<_>>();
        let output = CanonicalAdjacencyWriter::new(CanonicalAdjacencyConfig {
            target_block_bytes: NonZeroU64::new(256).unwrap(),
            dense_degree_threshold: NonZeroUsize::new(4).unwrap(),
            ..CanonicalAdjacencyConfig::default()
        })
        .write_fallible_with_descriptor_tree(
            &adjacency_path,
            descriptor_paths.clone(),
            ManifestGeneration(7),
            29,
            descriptor_config,
            relationships.clone().into_iter().map(Ok),
        )
        .unwrap();
        let binding = output.generation_artifacts().unwrap();
        let max_block_bytes = NonZeroU64::new(16 * 1024 * 1024).unwrap();
        assert!(output.resident_manifest.is_none());
        let cache = Arc::new(SegmentCache::new(128 * 1024));
        let root_reader = GraphDescriptorTreeRootReader::open_bound(
            descriptor_paths.clone(),
            output
                .descriptor_tree
                .as_ref()
                .unwrap()
                .generation_artifacts(),
            descriptor_config,
        )
        .unwrap();
        let demand = CanonicalAdjacencyReader::open_demand_paged(
            &adjacency_path,
            binding,
            root_reader,
            descriptor_config,
            Arc::clone(&cache),
            StoreId(41),
            max_block_bytes,
        )
        .unwrap();

        let collect = |reader: &CanonicalAdjacencyReader| {
            let mut ids = Vec::new();
            let (report, control) = reader
                .scan_endpoint_inputs_control(
                    NodeId(1),
                    AdjacencyDirection::Outgoing,
                    Some(RelTypeId(1)),
                    |input| {
                        ids.push(input.relationship_id);
                        Ok(CanonicalScanControl::Continue)
                    },
                )
                .unwrap();
            assert_eq!(control, CanonicalScanControl::Continue);
            (ids, report)
        };
        let (cold_ids, cold) = collect(&demand);
        assert_eq!(cold_ids, expected_ids);
        assert_eq!(cold.generation, 7);
        assert!(cold.descriptor_pages_visited > 0);
        assert!(cold.descriptor_page_bytes_decoded > 0);
        assert!(cold.descriptor_storage_bytes_read > 0);
        assert!(cold.descriptor_cache_misses > 0);
        assert_eq!(
            demand
                .estimate_endpoint_entries(
                    NodeId(1),
                    AdjacencyDirection::Outgoing,
                    Some(RelTypeId(1)),
                )
                .unwrap(),
            expected_ids.len() as u64
        );

        let (_, warm) = collect(&demand);
        assert!(warm.descriptor_cache_hits > 0);
        assert_eq!(
            warm.descriptor_page_bytes_decoded,
            cold.descriptor_page_bytes_decoded
        );
        assert_eq!(warm.descriptor_storage_bytes_read, 0);
        let mut stopped_ids = Vec::new();
        let (stopped, control) = demand
            .scan_endpoint_inputs_control(
                NodeId(1),
                AdjacencyDirection::Outgoing,
                Some(RelTypeId(1)),
                |input| {
                    stopped_ids.push(input.relationship_id);
                    Ok(CanonicalScanControl::Stop)
                },
            )
            .unwrap();
        assert_eq!(control, CanonicalScanControl::Stop);
        assert_eq!(stopped_ids.len(), 1);
        assert_eq!(stopped.records_decoded, 1);

        let cache_before_scrub = cache.snapshot();
        let scrub = demand.deep_scrub().unwrap();
        assert_eq!(
            scrub.descriptors_checked,
            output
                .report
                .sparse_block_count
                .checked_add(output.report.dense_block_count)
                .unwrap()
        );
        assert_eq!(scrub.adjacency_records_checked, binding.entry_count);
        assert_eq!(
            scrub.adjacency_bytes_hashed,
            binding.adjacency_artifact.encoded_len
        );
        assert_eq!(cache.snapshot(), cache_before_scrub);

        let admission_root = GraphDescriptorTreeRootReader::open_bound(
            descriptor_paths,
            output
                .descriptor_tree
                .as_ref()
                .unwrap()
                .generation_artifacts(),
            descriptor_config,
        )
        .unwrap();
        let admission_reader = CanonicalAdjacencyReader::open_demand_paged(
            &adjacency_path,
            binding,
            admission_root,
            descriptor_config,
            Arc::new(SegmentCache::new(128 * 1024)),
            StoreId(42),
            NonZeroU64::new(1).unwrap(),
        )
        .unwrap();
        let error = admission_reader
            .scan_endpoint_inputs_control(
                NodeId(1),
                AdjacencyDirection::Outgoing,
                Some(RelTypeId(1)),
                |_| Ok(CanonicalScanControl::Continue),
            )
            .expect_err("block byte admission must reject before allocation");
        assert!(matches!(
            error,
            CanonicalAdjacencyError::BlockTooLarge { .. }
        ));
        assert!(!admission_reader.is_poisoned());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn csr_round_trip_property_random_graphs_hubs_u64_max_and_skip_boundaries() {
        let root = test_path("csr-round-trip");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next_u64 = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        // Build a rich graph:
        // - 250 sparse endpoints crossing multiple 32-run skip boundaries inside 16 KiB blocks
        // - a dense hub (NodeId(500)) with 240 outgoing edges across 2 rel types
        // - extreme u64 boundaries: NodeId(0), NodeId(u64::MAX), RelId(0), RelId(u64::MAX), parallel edges
        let mut rels = Vec::new();
        let mut next_rel_id = 1u64;
        for ep in 1..=250u64 {
            let deg = (next_u64() % 4) + 1;
            for _ in 0..deg {
                let target = (next_u64() % 300) + 1;
                let rel_type = (next_u64() % 5) as u32;
                rels.push(relationship(next_rel_id, ep, target, rel_type));
                next_rel_id += 1;
            }
        }
        // Dense hub
        for idx in 0..240u64 {
            rels.push(relationship(
                next_rel_id + idx,
                500,
                1_000 + (idx % 180), // includes parallel edges to same neighbor
                (idx % 2) as u32,
            ));
        }
        // Extreme u64 boundary ids
        rels.push(relationship(0, 0, u64::MAX, 0));
        rels.push(relationship(u64::MAX, u64::MAX, 0, u32::MAX));
        rels.push(relationship(u64::MAX - 1, u64::MAX, u64::MAX, 7));

        // Build expected map for both directions
        type ExpectedAdj = BTreeMap<(u8, u64), Vec<(u32, u64, u64)>>;
        let mut expected: ExpectedAdj = BTreeMap::new();
        for rel in &rels {
            expected
                .entry((direction_tag(AdjacencyDirection::Outgoing), rel.source.0))
                .or_default()
                .push((rel.rel_type.0, rel.target.0, rel.id.0));
            expected
                .entry((direction_tag(AdjacencyDirection::Incoming), rel.target.0))
                .or_default()
                .push((rel.rel_type.0, rel.source.0, rel.id.0));
        }
        for list in expected.values_mut() {
            list.sort();
        }

        let config = CanonicalAdjacencyConfig {
            target_block_bytes: NonZeroU64::new(1024).unwrap(),
            dense_degree_threshold: NonZeroUsize::new(64).unwrap(),
            ..CanonicalAdjacencyConfig::default()
        };
        let resident_path = root.join("resident.hawdb");
        let resident_out = CanonicalAdjacencyWriter::new(config)
            .write_fallible(
                &resident_path,
                ManifestGeneration(11),
                rels.iter().cloned().map(Ok),
            )
            .unwrap();
        assert!(resident_out.report.dense_block_count >= 2);
        assert!(resident_out.report.sparse_block_count >= 2);
        let manifest = CanonicalAdjacencyManifest::decode(
            &resident_out
                .resident_manifest
                .as_ref()
                .unwrap()
                .encode()
                .unwrap(),
        )
        .unwrap();
        let resident_reader = CanonicalAdjacencyReader::open(
            &resident_path,
            manifest,
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(11),
            NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        )
        .unwrap();

        let demand_path = root.join("demand.hawdb");
        let descriptor_paths = GraphDescriptorTreePaths::new(
            root.join("desc.pages.hawdb"),
            root.join("desc.root.hawdb"),
        );
        let descriptor_config = GraphDescriptorTreeBuildConfig::default();
        let demand_out = CanonicalAdjacencyWriter::new(config)
            .write_fallible_with_descriptor_tree(
                &demand_path,
                descriptor_paths.clone(),
                ManifestGeneration(11),
                11,
                descriptor_config,
                rels.iter().cloned().map(Ok),
            )
            .unwrap();
        let root_reader = GraphDescriptorTreeRootReader::open_bound(
            descriptor_paths,
            demand_out
                .descriptor_tree
                .as_ref()
                .unwrap()
                .generation_artifacts(),
            descriptor_config,
        )
        .unwrap();
        let demand_reader = CanonicalAdjacencyReader::open_demand_paged(
            &demand_path,
            demand_out.generation_artifacts().unwrap(),
            root_reader,
            descriptor_config,
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(12),
            NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        )
        .unwrap();

        // Verify every endpoint (present and absent) across both readers,
        // both with rel_type=None and rel_type=Some(_), inside DescriptorLeafScope.
        let _leaf_scope = crate::graph_descriptor_tree::DescriptorLeafScope::enter();
        let mut retained_hits = 0u64;
        let test_nodes: Vec<u64> = (0..=260)
            .chain([499, 500, 501, 1_000, 1_050, u64::MAX - 1, u64::MAX])
            .collect();
        for direction in [AdjacencyDirection::Outgoing, AdjacencyDirection::Incoming] {
            let dir_tag = direction_tag(direction);
            for &node in &test_nodes {
                let want = expected.get(&(dir_tag, node)).cloned().unwrap_or_default();
                let mut got_resident = Vec::new();
                resident_reader
                    .scan_endpoint_inputs_control(NodeId(node), direction, None, |input| {
                        got_resident.push((
                            input.rel_type.0,
                            input.neighbor_id.0,
                            input.relationship_id.0,
                        ));
                        Ok(CanonicalScanControl::Continue)
                    })
                    .unwrap();
                assert_eq!(
                    got_resident, want,
                    "resident mismatch dir={dir_tag} node={node}"
                );

                let mut got_demand = Vec::new();
                let (report, _) = demand_reader
                    .scan_endpoint_inputs_control(NodeId(node), direction, None, |input| {
                        got_demand.push((
                            input.rel_type.0,
                            input.neighbor_id.0,
                            input.relationship_id.0,
                        ));
                        Ok(CanonicalScanControl::Continue)
                    })
                    .unwrap();
                assert_eq!(
                    got_demand, want,
                    "demand mismatch dir={dir_tag} node={node}"
                );
                retained_hits += report.descriptor_retained_leaf_hits;

                // Also verify filtered rel_type queries
                for rt in [0u32, 1, 2, 4, 7, u32::MAX] {
                    let want_rt: Vec<_> =
                        want.iter().copied().filter(|(r, _, _)| *r == rt).collect();
                    let mut got_rt = Vec::new();
                    demand_reader
                        .scan_endpoint_inputs_control(
                            NodeId(node),
                            direction,
                            Some(RelTypeId(rt)),
                            |input| {
                                got_rt.push((
                                    input.rel_type.0,
                                    input.neighbor_id.0,
                                    input.relationship_id.0,
                                ));
                                Ok(CanonicalScanControl::Continue)
                            },
                        )
                        .unwrap();
                    assert_eq!(
                        got_rt, want_rt,
                        "filtered mismatch dir={dir_tag} node={node} rt={rt}"
                    );
                }
            }
        }
        assert!(
            retained_hits > 100,
            "sequential CSR scans inside DescriptorLeafScope must retain leaves: {retained_hits}"
        );
        resident_reader.deep_scrub().unwrap();
        demand_reader.deep_scrub().unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn csr_corruption_and_decoder_fuzz_fail_closed_without_panic() {
        fn build_sample_csr_block() -> Vec<u8> {
            let mut pending = PendingCsrBlock::default();
            for ep in 1..=96u64 {
                pending
                    .append_run(
                        AdjacencyDirection::Outgoing,
                        NodeId(ep * 3),
                        RelTypeId((ep % 4) as u32),
                        &[(ep * 10, ep * 100), (ep * 10 + 5, ep * 100 + 7)],
                    )
                    .unwrap();
            }
            let mut skip_buf = Vec::with_capacity(pending.skip_entries.len() * SKIP_ENTRY_BYTES);
            for skip in &pending.skip_entries {
                skip_buf.extend_from_slice(&skip.endpoint.to_le_bytes());
                skip_buf.extend_from_slice(&skip.rel_type.to_le_bytes());
                skip_buf.extend_from_slice(&skip.run_offset.to_le_bytes());
            }
            let body_len = (skip_buf.len() + pending.runs_buf.len()) as u32;
            let mut block = Vec::with_capacity(BLOCK_HEADER_BYTES + body_len as usize);
            block.extend_from_slice(BLOCK_MAGIC);
            block.extend_from_slice(&BLOCK_FORMAT_VERSION.to_le_bytes());
            block.push(direction_tag(AdjacencyDirection::Outgoing));
            block.push(layout_tag(AdjacencyLayout::Sparse));
            block.extend_from_slice(&1u64.to_le_bytes());
            block.extend_from_slice(&BLOCK_ID_BASE.to_le_bytes());
            block.extend_from_slice(&pending.run_count.to_le_bytes());
            block.extend_from_slice(&pending.entry_count.to_le_bytes());
            block.extend_from_slice(&body_len.to_le_bytes());
            let mut crc = Crc32cHasher::new();
            crc.update(&block[..40]);
            crc.update(&skip_buf);
            crc.update(&pending.runs_buf);
            block.extend_from_slice(&crc.finish_u32().to_le_bytes());
            block.extend_from_slice(&skip_buf);
            block.extend_from_slice(&pending.runs_buf);
            block
        }

        fn recompute_crc(block: &mut [u8]) {
            if block.len() >= BLOCK_HEADER_BYTES {
                let mut crc = Crc32cHasher::new();
                crc.update(&block[..40]);
                crc.update(&block[BLOCK_HEADER_BYTES..]);
                block[40..44].copy_from_slice(&crc.finish_u32().to_le_bytes());
            }
        }

        let valid = build_sample_csr_block();
        assert_eq!(decode_csr_block_for_fuzz(&valid).unwrap(), 192);

        // 1. Every truncation prefix must fail closed.
        for len in 0..valid.len() {
            assert!(
                decode_csr_block_for_fuzz(&valid[..len]).is_err(),
                "truncated length {len} unexpectedly accepted"
            );
        }

        // 2. Single-bit flip at every byte offset must fail closed (CRC or header).
        for offset in 0..valid.len() {
            let mut mutated = valid.clone();
            mutated[offset] ^= 0x01;
            assert!(
                decode_csr_block_for_fuzz(&mutated).is_err(),
                "bitflip at offset {offset} unexpectedly accepted"
            );
        }

        // 3. Bad skip offset with recomputed valid CRC must fail closed.
        let mut bad_skip = valid.clone();
        bad_skip[BLOCK_HEADER_BYTES + 12..BLOCK_HEADER_BYTES + 16]
            .copy_from_slice(&u32::MAX.to_le_bytes());
        recompute_crc(&mut bad_skip);
        assert!(decode_csr_block_for_fuzz(&bad_skip).is_err());

        // 4. Trailing byte with updated body_len and valid CRC must fail closed.
        let mut trailing = valid.clone();
        trailing.push(0x00);
        let new_body_len = (trailing.len() - BLOCK_HEADER_BYTES) as u32;
        trailing[36..40].copy_from_slice(&new_body_len.to_le_bytes());
        recompute_crc(&mut trailing);
        assert!(decode_csr_block_for_fuzz(&trailing).is_err());

        // 5. Bounded arbitrary-bytes + valid-CRC mutated-body fuzzing: must never panic.
        let mut rng = 0xd1b5_4a32_d192_ed03u64;
        let mut next_u64 = || {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            rng
        };
        for _ in 0..1_500 {
            let len = (next_u64() % 256) as usize;
            let mut buf = vec![0u8; len];
            for byte in &mut buf {
                *byte = (next_u64() >> 56) as u8;
            }
            let _ = decode_csr_block_for_fuzz(&buf);
        }
        for _ in 0..1_000 {
            let mut mutated = valid.clone();
            let edits = (next_u64() % 4) + 1;
            for _ in 0..edits {
                let idx = BLOCK_HEADER_BYTES
                    + (next_u64() as usize % (mutated.len() - BLOCK_HEADER_BYTES));
                mutated[idx] ^= ((next_u64() >> 56) as u8) | 1;
            }
            recompute_crc(&mut mutated);
            let _ = decode_csr_block_for_fuzz(&mutated);
        }
    }

    #[test]
    fn writer_refuses_tight_checkpoint_memory_budget_and_releases_permits() {
        use crate::background::checkpoint_charge_tests::BudgetController;
        use std::sync::atomic::Ordering;

        let root = test_path("tight-work-memory");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("adjacency.hawdb");
        let descriptor_paths = GraphDescriptorTreePaths::new(
            root.join("descriptors.pages.hawdb"),
            root.join("descriptors.root.hawdb"),
        );
        let config = CanonicalAdjacencyConfig {
            memory_budget_bytes: NonZeroU64::new(4096).unwrap(),
            target_block_bytes: NonZeroU64::new(512).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
            dense_degree_threshold: NonZeroUsize::new(4).unwrap(),
            ..CanonicalAdjacencyConfig::default()
        };
        let records = (0..128u64).map(|index| relationship(index + 1, 1, index + 10, 0));

        let tight = BudgetController::new(64);
        let error = CanonicalAdjacencyWriter::new(config)
            .with_work_context(tight.work())
            .write_fallible_with_descriptor_tree(
                &path,
                descriptor_paths.clone(),
                ManifestGeneration(1),
                1,
                GraphDescriptorTreeBuildConfig::default(),
                records.clone().map(Ok),
            )
            .unwrap_err();
        assert!(
            matches!(
                error,
                CanonicalAdjacencyError::Work(CheckpointWorkError::Memory(_))
            ),
            "expected typed checkpoint memory error, got {error:?}"
        );
        assert!(tight.denials.load(Ordering::SeqCst) >= 1);
        assert_eq!(tight.live.load(Ordering::SeqCst), 0);
        assert!(!path.exists());
        assert!(!path.with_extension("hawdb.tmp").exists());

        let ample = BudgetController::new(u64::MAX);
        let output = CanonicalAdjacencyWriter::new(config)
            .with_work_context(ample.work())
            .write_fallible_with_descriptor_tree(
                &path,
                descriptor_paths,
                ManifestGeneration(1),
                1,
                GraphDescriptorTreeBuildConfig::default(),
                records.map(Ok),
            )
            .unwrap();
        assert_eq!(output.report.relationship_count, 128);
        assert!(ample.peak.load(Ordering::SeqCst) > 0);
        assert_eq!(ample.live.load(Ordering::SeqCst), 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn artifact_builder_reuses_bounded_group_buffers_across_sparse_and_dense_groups() {
        use crate::background::checkpoint_charge_tests::BudgetController;

        let root = std::env::temp_dir().join(format!(
            "hawdb_canonical_adj_group_reuse_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        let path = root.join("reuse.hawdb");
        let file = File::create(&path).unwrap();
        let config = CanonicalAdjacencyConfig {
            dense_degree_threshold: NonZeroUsize::new(4).unwrap(),
            memory_budget_bytes: NonZeroU64::new(4096).unwrap(),
            ..CanonicalAdjacencyConfig::default()
        };
        let controller = BudgetController::new(u64::MAX);
        let mut builder =
            ArtifactBuilder::new(file, ManifestGeneration(1), config, None, controller.work())
                .unwrap();

        // Feed 16 alternating sparse (degree 2) and dense (degree 6) groups in
        // both directions so `entry_count == 2 * relationship_count`.
        let mut total_rels = 0u64;
        for direction in [AdjacencyDirection::Outgoing, AdjacencyDirection::Incoming] {
            let mut rel_id = 1u64;
            for ep in 1..=16u64 {
                let deg = if ep % 2 == 0 { 6u64 } else { 2u64 };
                for n in 1..=deg {
                    builder
                        .push(EntryKey {
                            direction: direction_tag(direction),
                            endpoint: ep,
                            rel_type: 1,
                            neighbor: n * 10,
                            rel_id,
                        })
                        .unwrap();
                    rel_id += 1;
                    if direction == AdjacencyDirection::Outgoing {
                        total_rels += 1;
                    }
                }
                if direction == AdjacencyDirection::Outgoing && ep == 2 {
                    // First dense group warms both reused buffers; later groups
                    // must reuse them without growing capacity past the cap.
                    builder.finish_group().unwrap();
                    assert!(builder.reused_buffer.capacity() >= 4);
                    assert!(builder.reused_dense_entries.capacity() >= 6);
                    let cap_bytes = builder.retained_group_cap_bytes();
                    assert!(
                        builder
                            .reused_buffer
                            .capacity()
                            .saturating_add(builder.reused_dense_entries.capacity())
                            .saturating_mul(std::mem::size_of::<(u64, u64)>())
                            <= cap_bytes
                    );
                }
            }
        }
        let finished = builder.finish(total_rels).unwrap();
        assert_eq!(finished.entry_count, total_rels * 2);
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
        assert!(finished.artifact.encoded_len > 0);
        fs::remove_dir_all(root).unwrap();
    }
}
