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

use crate::background::{CheckpointWorkContext, CheckpointWorkError};

#[cfg(test)]
mod checkpoint_accumulator_memory_tests;

mod checkpoint_bloom;
#[cfg(test)]
mod checkpoint_bloom_memory_tests;
mod checkpoint_decode;
#[cfg(test)]
mod checkpoint_descriptor_memory_tests;
mod record_decode;

mod block_encode;
mod block_reader;
mod block_writer;
#[cfg(test)]
mod checkpoint_descriptor_tree_memory_tests;
mod checkpoint_flush;
#[cfg(test)]
mod checkpoint_flush_memory_tests;
#[cfg(test)]
mod checkpoint_manifest_memory_related_tests;
#[cfg(test)]
mod checkpoint_manifest_memory_tests;
#[cfg(test)]
mod checkpoint_metadata_tests;
mod checkpoint_point;
#[cfg(test)]
mod checkpoint_record_memory_tests;
mod checkpoint_scan;
mod checkpoint_validation;
mod checkpoint_writer;
mod write_preparation;

pub(crate) use write_preparation::Preparation as CanonicalPreparation;
#[cfg(test)]
mod checkpoint_validation_memory_tests;
#[cfg(test)]
mod checkpoint_writer_memory_tests;
#[cfg(test)]
mod temporal_value_tests;

#[cfg(test)]
mod decimal_value_tests;
pub(crate) use checkpoint_scan::{
    CheckpointCanonicalCursor, CheckpointCanonicalIterator, CheckpointCanonicalRecord,
};
mod checkpoint_floor;
#[doc(hidden)]
pub use checkpoint_floor::{
    CanonicalCheckpointWriterFloor, MIN_CANONICAL_RELATIONSHIP_RECORD_BYTES,
};
mod node_label_cursor;
pub(crate) mod point_directory;
mod point_read_scope;
#[cfg(test)]
mod point_read_scope_tests;
pub(crate) use node_label_cursor::{CanonicalLabelAction, CanonicalNodeLabelCursor};
#[cfg(any(test, feature = "test-support"))]
pub use point_read_scope::point_descriptor_seeks_for_test;
pub use point_read_scope::CanonicalPointReadScope;
use point_read_scope::PointSegment;

use crate::file_io::{self as fs, File};
use crate::graph_descriptor_tree::demand::{
    GraphDescriptorTreeDemandReader, GraphDescriptorTreeReadLimits, GraphDescriptorTreeReadReport,
    GraphDescriptorTreeScanControl,
};
use crate::{
    cache::{content_digest, ContentDigest, ManifestGeneration, SegmentCache, StoreId},
    durability::durable_replace_file,
    graph_descriptor_page::{GraphDescriptorKind, GraphDescriptorPageError},
    graph_descriptor_tree::{
        GraphDescriptorTreeArtifactMetadata, GraphDescriptorTreeBuildConfig,
        GraphDescriptorTreeBuilder, GraphDescriptorTreeError,
        GraphDescriptorTreeGenerationArtifacts, GraphDescriptorTreePaths,
        GraphDescriptorTreeRootReader, PreparedGraphDescriptorTree,
    },
    property_spill::{
        PropertySpillError, PropertySpillManifest, PropertySpillReader, PropertySpillWriteOptions,
        PropertySpillWriteOutput, PropertySpillWriter,
    },
    scan::{FileSegmentRangeReader, SegmentRangeRead, SegmentReadError, SegmentReadRange},
    wire, NodeId, NodeRecord, ProjectedNodeRecord, RelId, RelRecord,
};
use block_reader::BlockSegmentSource;
pub(crate) use block_writer::{BlockPreparation, BlockPreparationOptions};
pub(crate) use checkpoint_decode::CheckpointRecord;
pub(crate) use checkpoint_writer::CheckpointCanonicalManifest;
use hawdb_core::{LabelId, RelTypeId, Value};
use hawdb_integrity::{IntegrityHasher, Sha256Digest};
use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::io::{Read, Seek, SeekFrom, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const ARTIFACT_MAGIC: &[u8; 16] = b"HAWDBCANONICAL02";
const ARTIFACT_FORMAT_VERSION: u16 = 2;
const MANIFEST_FORMAT: &str = "HAWDB_CANONICAL_MANIFEST_V2";
const MANIFEST_FORMAT_VERSION: u16 = 2;
const SEGMENT_MAGIC: &[u8; 8] = b"SKNSEG02";
const SEGMENT_FORMAT_VERSION: u16 = 2;
pub(crate) const SEGMENT_OFFSET_INDEX_STRIDE: u32 = 64;
const ARTIFACT_ID: u64 = 0x534b_4341_4e4f_4e31;
pub(crate) const MAX_VALUE_DEPTH: usize = 32;
const DECIMAL_VALUE_TAG: u8 = 16;
/// Compact DateTime with non-zero sub-microsecond nanoseconds (1..=999).
const DATETIME_NANO_VALUE_TAG: u8 = 17;
/// Canonical value tags 11..=15 hold temporal values: Date (11) and DateTime (14)
/// use compact zigzag-varint payloads in v10; LocalTime (12), LocalDateTime (13),
/// and Duration (15) keep fixed-width `hawdb_core::temporal::codec` payloads.
const TEMPORAL_VALUE_TAGS: [(u8, hawdb_core::temporal::codec::TemporalValueKind); 5] = [
    (11, hawdb_core::temporal::codec::TemporalValueKind::Date),
    (
        12,
        hawdb_core::temporal::codec::TemporalValueKind::LocalTime,
    ),
    (
        13,
        hawdb_core::temporal::codec::TemporalValueKind::LocalDateTime,
    ),
    (14, hawdb_core::temporal::codec::TemporalValueKind::DateTime),
    (15, hawdb_core::temporal::codec::TemporalValueKind::Duration),
];

fn canonical_temporal_kind(tag: u8) -> Option<hawdb_core::temporal::codec::TemporalValueKind> {
    TEMPORAL_VALUE_TAGS
        .iter()
        .find(|(candidate, _)| *candidate == tag)
        .map(|(_, kind)| *kind)
}

fn read_decimal_value(
    cursor: &mut SliceCursor<'_>,
) -> Result<hawdb_core::Decimal, CanonicalSegmentError> {
    hawdb_core::Decimal::from_le_bytes(
        cursor
            .read_exact(hawdb_core::Decimal::ENCODED_LEN)?
            .try_into()
            .expect("fixed Decimal length"),
    )
    .map_err(|error| CanonicalSegmentError::Corrupt(error.to_string()))
}

fn canonical_temporal_tag(kind: hawdb_core::temporal::codec::TemporalValueKind) -> u8 {
    TEMPORAL_VALUE_TAGS
        .iter()
        .find(|(_, candidate)| *candidate == kind)
        .map(|(tag, _)| *tag)
        .expect("every temporal kind has a canonical tag")
}

/// Appends a temporal value in its compact v10 canonical representation.
fn encode_temporal_value(value: &Value, output: &mut Vec<u8>) {
    match value {
        Value::Date(date) => {
            output.push(11);
            let days = hawdb_core::temporal::codec::unix_days(*date);
            encode_varint_u64(zigzag_encode_i32(days), output);
        }
        Value::DateTime(dt) => {
            let (epoch_micros, sub_micro_nanos, offset_seconds) =
                hawdb_core::temporal::codec::datetime_parts(*dt);
            if sub_micro_nanos == 0 {
                output.push(14);
                encode_varint_u64(zigzag_encode_i64(epoch_micros), output);
                encode_varint_u64(zigzag_encode_i32(offset_seconds), output);
            } else {
                output.push(DATETIME_NANO_VALUE_TAG);
                encode_varint_u64(zigzag_encode_i64(epoch_micros), output);
                encode_varint_u32(sub_micro_nanos, output);
                encode_varint_u64(zigzag_encode_i32(offset_seconds), output);
            }
        }
        _ => {
            let tag_at = output.len();
            output.push(0);
            let kind = hawdb_core::temporal::codec::encode_payload(value, output)
                .expect("temporal values have a payload");
            output[tag_at] = canonical_temporal_tag(kind);
        }
    }
}

fn encoded_temporal_value_len(value: &Value) -> u64 {
    match value {
        Value::Date(date) => {
            let days = hawdb_core::temporal::codec::unix_days(*date);
            1 + varint_u64_len(zigzag_encode_i32(days)) as u64
        }
        Value::DateTime(dt) => {
            let (epoch_micros, sub_micro_nanos, offset_seconds) =
                hawdb_core::temporal::codec::datetime_parts(*dt);
            if sub_micro_nanos == 0 {
                1 + varint_u64_len(zigzag_encode_i64(epoch_micros)) as u64
                    + varint_u64_len(zigzag_encode_i32(offset_seconds)) as u64
            } else {
                1 + varint_u64_len(zigzag_encode_i64(epoch_micros)) as u64
                    + varint_u32_len(sub_micro_nanos) as u64
                    + varint_u64_len(zigzag_encode_i32(offset_seconds)) as u64
            }
        }
        _ => {
            1 + hawdb_core::temporal::codec::TemporalValueKind::of(value)
                .expect("temporal value")
                .payload_len() as u64
        }
    }
}

/// Reads and validates a temporal payload after its tag.
fn read_temporal_value(
    cursor: &mut SliceCursor<'_>,
    kind: hawdb_core::temporal::codec::TemporalValueKind,
) -> Result<Value, CanonicalSegmentError> {
    match kind {
        hawdb_core::temporal::codec::TemporalValueKind::Date => {
            let days = cursor.read_zigzag_i32()?;
            hawdb_core::temporal::codec::date_from_unix_days(days)
                .map(Value::Date)
                .map_err(|error| CanonicalSegmentError::Corrupt(error.to_string()))
        }
        hawdb_core::temporal::codec::TemporalValueKind::DateTime => {
            let epoch_micros = cursor.read_zigzag_i64()?;
            let offset_seconds = cursor.read_zigzag_i32()?;
            hawdb_core::temporal::codec::datetime_from_parts(epoch_micros, 0, offset_seconds)
                .map(Value::DateTime)
                .map_err(|error| CanonicalSegmentError::Corrupt(error.to_string()))
        }
        _ => hawdb_core::temporal::codec::decode_payload(
            kind,
            cursor.read_exact(kind.payload_len())?,
        )
        .map_err(|error| CanonicalSegmentError::Corrupt(error.to_string())),
    }
}

fn read_datetime_nano_value(cursor: &mut SliceCursor<'_>) -> Result<Value, CanonicalSegmentError> {
    let epoch_micros = cursor.read_zigzag_i64()?;
    let sub_micro_nanos = cursor.read_varint_u32()?;
    if sub_micro_nanos == 0 {
        return Err(CanonicalSegmentError::Corrupt(
            "canonical nanosecond datetime must have non-zero sub-microsecond nanoseconds"
                .to_string(),
        ));
    }
    let offset_seconds = cursor.read_zigzag_i32()?;
    hawdb_core::temporal::codec::datetime_from_parts(epoch_micros, sub_micro_nanos, offset_seconds)
        .map(Value::DateTime)
        .map_err(|error| CanonicalSegmentError::Corrupt(error.to_string()))
}
const BLOOM_MIN_WORDS: usize = 4;
pub(crate) const BLOOM_MAX_WORDS: usize = 16 * 1024;
const BLOOM_BITS_PER_ITEM: usize = 10;
const BLOOM_HASHES: u8 = 7;
const DESCRIPTOR_VALUE_MAGIC: &[u8; 8] = b"SKCNSDS2";
const DESCRIPTOR_VALUE_VERSION: u16 = 3;
const DESCRIPTOR_VALUE_FIXED_BYTES: usize = 84;
const DESCRIPTOR_KEY_BYTES: usize = 17;
const DESCRIPTOR_SCAN_BATCH: u64 = 256;
pub const CANONICAL_SEGMENT_DESCRIPTOR_ARTIFACT_ID: u64 = 0x534b_4341_4e44_5331;

pub fn canonical_segment_descriptor_page_file(generation: u64) -> String {
    format!("canonical-segment-descriptors-{generation}.pages.hawdb")
}

pub fn canonical_segment_descriptor_root_file(generation: u64) -> String {
    format!("canonical-segment-descriptors-{generation}.root.hawdb")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CanonicalSegmentKind {
    Nodes,
    Relationships,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CanonicalScanControl {
    Continue,
    Stop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CanonicalEndpointDirection {
    Source,
    Target,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalEndpointBloom {
    words: Box<[u64]>,
    hash_count: u8,
}

impl Default for CanonicalEndpointBloom {
    fn default() -> Self {
        Self {
            words: vec![0; BLOOM_MIN_WORDS].into_boxed_slice(),
            hash_count: BLOOM_HASHES,
        }
    }
}

impl CanonicalEndpointBloom {
    /// Zero-allocation placeholder returned when a descriptor seek skips
    /// loading blooms. Callers must not consult it for pruning or persist it.
    fn placeholder() -> Self {
        Self {
            words: Box::default(),
            hash_count: 0,
        }
    }

    fn from_keys(keys: &[u64]) -> Self {
        if keys.is_empty() {
            return Self::default();
        }
        let word_count = Self::word_count_for_keys(keys.len());
        let mut bloom = Self {
            words: vec![0; word_count].into_boxed_slice(),
            hash_count: BLOOM_HASHES,
        };
        for key in keys {
            bloom.insert(*key);
        }
        bloom
    }

    fn word_count_for_keys(count: usize) -> usize {
        count
            .saturating_mul(BLOOM_BITS_PER_ITEM)
            .div_ceil(u64::BITS as usize)
            .clamp(BLOOM_MIN_WORDS, BLOOM_MAX_WORDS)
    }

    fn insert(&mut self, id: u64) {
        for seed in 0..u64::from(self.hash_count) {
            let bit =
                endpoint_bloom_hash(id, seed) as usize % (self.words.len() * u64::BITS as usize);
            self.words[bit / u64::BITS as usize] |= 1u64 << (bit % u64::BITS as usize);
        }
    }

    pub fn might_contain(&self, id: u64) -> bool {
        (0..u64::from(self.hash_count)).all(|seed| {
            let bit =
                endpoint_bloom_hash(id, seed) as usize % (self.words.len() * u64::BITS as usize);
            self.words[bit / u64::BITS as usize] & (1u64 << (bit % u64::BITS as usize)) != 0
        })
    }

    pub fn bit_len(&self) -> usize {
        self.words.len().saturating_mul(u64::BITS as usize)
    }

    pub fn estimated_false_positive_rate(&self) -> f64 {
        let set_bits = self
            .words
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum::<usize>();
        if set_bits == 0 {
            return 0.0;
        }
        (set_bits as f64 / self.bit_len() as f64).powi(i32::from(self.hash_count))
    }

    fn encode_descriptor_bytes(&self) -> Result<Vec<u8>, CanonicalSegmentError> {
        let word_count = u32::try_from(self.words.len()).map_err(|_| {
            CanonicalSegmentError::Corrupt(
                "canonical endpoint bloom word count exceeds u32".to_string(),
            )
        })?;
        let mut encoded = Vec::with_capacity(8usize.saturating_add(self.words.len() * 8));
        encoded.push(self.hash_count);
        encoded.extend_from_slice(&[0u8; 3]);
        encoded.extend_from_slice(&word_count.to_le_bytes());
        for word in &self.words {
            encoded.extend_from_slice(&word.to_le_bytes());
        }
        Ok(encoded)
    }

    fn decode_descriptor_bytes(encoded: &[u8]) -> Result<Self, CanonicalSegmentError> {
        let hash_count = Self::validate_descriptor_bytes(encoded)?;
        let words = encoded[8..]
            .as_chunks::<8>()
            .0
            .iter()
            .map(|word| u64::from_le_bytes(*word))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(Self { words, hash_count })
    }

    /// Checks the encoded bloom framing and returns its hash count.
    fn validate_descriptor_bytes(encoded: &[u8]) -> Result<u8, CanonicalSegmentError> {
        if encoded.len() < 8 || encoded[1..4] != [0u8; 3] {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical descriptor bloom has an invalid header".to_string(),
            ));
        }
        let hash_count = encoded[0];
        let word_count = u32::from_le_bytes(
            encoded[4..8]
                .try_into()
                .expect("canonical descriptor bloom has a fixed header"),
        ) as usize;
        let expected_len = 8usize
            .checked_add(word_count.checked_mul(8).ok_or_else(|| {
                CanonicalSegmentError::Corrupt(
                    "canonical descriptor bloom length overflow".to_string(),
                )
            })?)
            .ok_or_else(|| {
                CanonicalSegmentError::Corrupt(
                    "canonical descriptor bloom length overflow".to_string(),
                )
            })?;
        if hash_count == 0
            || word_count == 0
            || word_count > BLOOM_MAX_WORDS
            || encoded.len() != expected_len
        {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical descriptor bloom exceeds its format bounds".to_string(),
            ));
        }
        Ok(hash_count)
    }
}

impl CanonicalSegmentKind {
    const fn tag(self) -> u8 {
        match self {
            Self::Nodes => 1,
            Self::Relationships => 2,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, CanonicalSegmentError> {
        match tag {
            1 => Ok(Self::Nodes),
            2 => Ok(Self::Relationships),
            _ => Err(CanonicalSegmentError::Corrupt(format!(
                "unknown canonical segment kind {tag}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalSegmentDescriptor {
    pub segment_id: u64,
    pub kind: CanonicalSegmentKind,
    pub offset: u64,
    pub length: NonZeroU64,
    pub content_digest: ContentDigest,
    pub min_record_id: u64,
    pub max_record_id: u64,
    pub record_count: u32,
    pub source_endpoint_bloom: CanonicalEndpointBloom,
    pub target_endpoint_bloom: CanonicalEndpointBloom,
    pub node_property_bloom: CanonicalEndpointBloom,
    /// Complete label membership synopsis for node segments.
    pub node_label_bloom: CanonicalEndpointBloom,
}

impl CanonicalSegmentDescriptor {
    pub fn descriptor_tree_key(&self) -> Vec<u8> {
        self.descriptor_tree_key_bytes().to_vec()
    }

    pub(crate) fn descriptor_tree_key_bytes(&self) -> [u8; DESCRIPTOR_KEY_BYTES] {
        let mut key = [0u8; DESCRIPTOR_KEY_BYTES];
        key[0] = self.kind.tag();
        key[1..9].copy_from_slice(&self.max_record_id.to_be_bytes());
        key[9..17].copy_from_slice(&self.segment_id.to_be_bytes());
        key
    }

    pub fn encode_descriptor_tree_value(&self) -> Result<Vec<u8>, CanonicalSegmentError> {
        self.validate_identity()?;
        let source_bloom = self.source_endpoint_bloom.encode_descriptor_bytes()?;
        let target_bloom = self.target_endpoint_bloom.encode_descriptor_bytes()?;
        let property_bloom = self.node_property_bloom.encode_descriptor_bytes()?;
        let label_bloom = self.node_label_bloom.encode_descriptor_bytes()?;
        let source_len = u32_len(source_bloom.len(), "canonical source bloom")?;
        let target_len = u32_len(target_bloom.len(), "canonical target bloom")?;
        let property_len = u32_len(property_bloom.len(), "canonical property bloom")?;
        let label_len = u32_len(label_bloom.len(), "canonical label bloom")?;
        let capacity = DESCRIPTOR_VALUE_FIXED_BYTES
            .checked_add(source_bloom.len())
            .and_then(|value| value.checked_add(target_bloom.len()))
            .and_then(|value| value.checked_add(property_bloom.len()))
            .and_then(|value| value.checked_add(label_bloom.len()))
            .ok_or_else(|| {
                CanonicalSegmentError::Corrupt(
                    "canonical descriptor value length overflow".to_string(),
                )
            })?;
        let mut encoded = Vec::with_capacity(capacity);
        encoded.extend_from_slice(DESCRIPTOR_VALUE_MAGIC);
        encoded.extend_from_slice(&DESCRIPTOR_VALUE_VERSION.to_le_bytes());
        encoded.extend_from_slice(&0u16.to_le_bytes());
        encoded.extend_from_slice(&self.segment_id.to_le_bytes());
        encoded.push(self.kind.tag());
        encoded.extend_from_slice(&[0u8; 3]);
        encoded.extend_from_slice(&self.offset.to_le_bytes());
        encoded.extend_from_slice(&self.length.get().to_le_bytes());
        encoded.extend_from_slice(&self.content_digest.0.to_le_bytes());
        encoded.extend_from_slice(&self.min_record_id.to_le_bytes());
        encoded.extend_from_slice(&self.max_record_id.to_le_bytes());
        encoded.extend_from_slice(&self.record_count.to_le_bytes());
        encoded.extend_from_slice(&source_len.to_le_bytes());
        encoded.extend_from_slice(&target_len.to_le_bytes());
        encoded.extend_from_slice(&property_len.to_le_bytes());
        encoded.extend_from_slice(&label_len.to_le_bytes());
        debug_assert_eq!(encoded.len(), DESCRIPTOR_VALUE_FIXED_BYTES);
        encoded.extend_from_slice(&source_bloom);
        encoded.extend_from_slice(&target_bloom);
        encoded.extend_from_slice(&property_bloom);
        encoded.extend_from_slice(&label_bloom);
        Ok(encoded)
    }

    pub fn decode_descriptor_tree_entry(
        key: &[u8],
        encoded: &[u8],
    ) -> Result<Self, CanonicalSegmentError> {
        Self::decode_descriptor_tree_entry_selected(key, encoded, true)
    }

    /// Point reads only locate one record and never consult a segment's
    /// pruning blooms. Validating bloom framing without copying the words
    /// keeps a descriptor seek from allocating every bloom of a large segment.
    /// The returned blooms are empty placeholders and must not be used.
    fn decode_descriptor_tree_entry_selected(
        key: &[u8],
        encoded: &[u8],
        with_blooms: bool,
    ) -> Result<Self, CanonicalSegmentError> {
        let bloom = |encoded: &[u8]| {
            if with_blooms {
                CanonicalEndpointBloom::decode_descriptor_bytes(encoded)
            } else {
                CanonicalEndpointBloom::validate_descriptor_bytes(encoded)
                    .map(|_| CanonicalEndpointBloom::placeholder())
            }
        };
        if encoded.len() >= 8 && &encoded[..8] != DESCRIPTOR_VALUE_MAGIC {
            if let Some(found) = parse_canonical_single_digit_magic(&encoded[..8], b"SKCNSDS") {
                return Err(unsupported_canonical_version(
                    found,
                    DESCRIPTOR_VALUE_VERSION,
                ));
            }
            return Err(CanonicalSegmentError::Corrupt(
                "canonical descriptor tree entry has an invalid header".to_string(),
            ));
        }
        if key.len() != DESCRIPTOR_KEY_BYTES || encoded.len() < DESCRIPTOR_VALUE_FIXED_BYTES {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical descriptor tree entry has an invalid length".to_string(),
            ));
        }
        let version = u16::from_le_bytes(encoded[8..10].try_into().expect("fixed version"));
        if version != DESCRIPTOR_VALUE_VERSION {
            return Err(unsupported_canonical_version(
                version,
                DESCRIPTOR_VALUE_VERSION,
            ));
        }
        let flags = u16::from_le_bytes(encoded[10..12].try_into().expect("fixed flags"));
        if flags != 0 || encoded[21..24] != [0u8; 3] {
            return Err(CanonicalSegmentError::Corrupt(format!(
                "canonical descriptor has unsupported flags {flags} or reserved fields"
            )));
        }
        let source_len = read_u32_at(encoded, 68) as usize;
        let target_len = read_u32_at(encoded, 72) as usize;
        let property_len = read_u32_at(encoded, 76) as usize;
        let label_len = read_u32_at(encoded, 80) as usize;
        let source_end = DESCRIPTOR_VALUE_FIXED_BYTES
            .checked_add(source_len)
            .ok_or_else(descriptor_length_overflow)?;
        let target_end = source_end
            .checked_add(target_len)
            .ok_or_else(descriptor_length_overflow)?;
        let property_end = target_end
            .checked_add(property_len)
            .ok_or_else(descriptor_length_overflow)?;
        let label_end = property_end
            .checked_add(label_len)
            .ok_or_else(descriptor_length_overflow)?;
        if label_end != encoded.len() {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical descriptor bloom lengths do not match its value".to_string(),
            ));
        }
        let descriptor = Self {
            segment_id: read_u64_at(encoded, 12),
            kind: CanonicalSegmentKind::from_tag(encoded[20])?,
            offset: read_u64_at(encoded, 24),
            length: NonZeroU64::new(read_u64_at(encoded, 32)).ok_or_else(|| {
                CanonicalSegmentError::Corrupt(
                    "canonical descriptor segment length is zero".to_string(),
                )
            })?,
            content_digest: ContentDigest(read_u64_at(encoded, 40)),
            min_record_id: read_u64_at(encoded, 48),
            max_record_id: read_u64_at(encoded, 56),
            record_count: read_u32_at(encoded, 64),
            source_endpoint_bloom: bloom(&encoded[DESCRIPTOR_VALUE_FIXED_BYTES..source_end])?,
            target_endpoint_bloom: bloom(&encoded[source_end..target_end])?,
            node_property_bloom: bloom(&encoded[target_end..property_end])?,
            node_label_bloom: bloom(&encoded[property_end..label_end])?,
        };
        descriptor.validate_identity()?;
        if key != descriptor.descriptor_tree_key_bytes().as_slice() {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical descriptor tree key does not match its value".to_string(),
            ));
        }
        Ok(descriptor)
    }

    fn validate_identity(&self) -> Result<(), CanonicalSegmentError> {
        if self.segment_id == 0
            || self.record_count == 0
            || self.min_record_id > self.max_record_id
            || self.content_digest.0 > u64::from(u32::MAX)
            || self.offset.checked_add(self.length.get()).is_none()
        {
            return Err(CanonicalSegmentError::Corrupt(format!(
                "canonical segment {} has invalid descriptor identity",
                self.segment_id
            )));
        }
        Ok(())
    }
}

fn descriptor_length_overflow() -> CanonicalSegmentError {
    CanonicalSegmentError::Corrupt("canonical descriptor value length overflow".to_string())
}

#[derive(Debug, Clone)]
pub struct PersistentCanonicalSegmentDescriptorTree {
    paths: GraphDescriptorTreePaths,
    config: GraphDescriptorTreeBuildConfig,
}

impl PersistentCanonicalSegmentDescriptorTree {
    pub const fn new(
        paths: GraphDescriptorTreePaths,
        config: GraphDescriptorTreeBuildConfig,
    ) -> Self {
        Self { paths, config }
    }

    pub fn for_artifact(path: &Path, generation: ManifestGeneration) -> Self {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        let durable_name = format!("canonical.{}.hawdb", generation.0);
        let (page_artifact, root_manifest) = if path
            .file_name()
            .is_some_and(|name| name == durable_name.as_str())
        {
            (
                parent.join(canonical_segment_descriptor_page_file(generation.0)),
                parent.join(canonical_segment_descriptor_root_file(generation.0)),
            )
        } else {
            (
                path.with_extension("descriptors.pages.hawdb"),
                path.with_extension("descriptors.root.hawdb"),
            )
        };
        Self::new(
            GraphDescriptorTreePaths::new(page_artifact, root_manifest),
            GraphDescriptorTreeBuildConfig::default(),
        )
    }

    fn into_parts(self) -> (GraphDescriptorTreePaths, GraphDescriptorTreeBuildConfig) {
        (self.paths, self.config)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalSegmentManifest {
    pub generation: ManifestGeneration,
    pub source_commit_epoch: u64,
    pub artifact_id: u64,
    pub artifact_len: u64,
    pub artifact_digest: ContentDigest,
    pub artifact_sha256: Sha256Digest,
    pub node_count: u64,
    pub relationship_count: u64,
    pub segment_count: u64,
    pub node_segment_count: u64,
    pub relationship_segment_count: u64,
    pub descriptor_root_artifact: GraphDescriptorTreeArtifactMetadata,
    /// The record property key table. Record payloads encode `u32` ids into
    /// this manifest-owned table; no inline-key compatibility layout exists.
    pub property_keys: Vec<String>,
}

impl CanonicalSegmentManifest {
    pub const fn descriptor_generation_artifacts(&self) -> GraphDescriptorTreeGenerationArtifacts {
        GraphDescriptorTreeGenerationArtifacts {
            kind: GraphDescriptorKind::CanonicalSegment,
            generation: self.generation.0,
            source_commit_epoch: self.source_commit_epoch,
            root_artifact: self.descriptor_root_artifact,
        }
    }

    pub const fn segment_count_for_kind(&self, kind: CanonicalSegmentKind) -> u64 {
        match kind {
            CanonicalSegmentKind::Nodes => self.node_segment_count,
            CanonicalSegmentKind::Relationships => self.relationship_segment_count,
        }
    }

    pub fn validate(&self) -> Result<(), CanonicalSegmentError> {
        self.validate_with_work_context(&CheckpointWorkContext::default())
    }

    fn validate_with_work_context(
        &self,
        work: &CheckpointWorkContext,
    ) -> Result<(), CanonicalSegmentError> {
        work.checkpoint()?;
        if self.artifact_id != ARTIFACT_ID {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical manifest has an unsupported artifact id".to_string(),
            ));
        }
        u32_len(self.property_keys.len(), "canonical property key table")?;
        let declared_segment_count = self
            .node_segment_count
            .checked_add(self.relationship_segment_count)
            .ok_or_else(|| {
                CanonicalSegmentError::Corrupt(
                    "canonical manifest segment count overflows u64".to_string(),
                )
            })?;
        if self.artifact_len < ARTIFACT_MAGIC.len() as u64 + 8
            || self.segment_count != declared_segment_count
            || self.node_segment_count > self.node_count
            || self.relationship_segment_count > self.relationship_count
            || (self.node_count == 0) != (self.node_segment_count == 0)
            || (self.relationship_count == 0) != (self.relationship_segment_count == 0)
            || self.descriptor_root_artifact.encoded_len == 0
        {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical manifest descriptor count or root binding is inconsistent".to_string(),
            ));
        }
        checkpoint_validation::validate(&self.property_keys, work)
    }

    pub fn encode(&self) -> Result<String, CanonicalSegmentError> {
        self.encode_with_work_context(&CheckpointWorkContext::default())
            .map(crate::background::CheckpointText::into_unadmitted)
    }

    #[doc(hidden)]
    pub fn encode_with_work_context(
        &self,
        work: &CheckpointWorkContext,
    ) -> Result<crate::background::CheckpointText, CanonicalSegmentError> {
        work.classify(|work| {
            self.validate_with_work_context(work)?;
            let mut body = crate::background::CheckpointText::new();
            let source =
                |error: hawdb_core::HawDBError| CanonicalSegmentError::Source(error.to_string());
            body.append(MANIFEST_FORMAT, work).map_err(source)?;
            body.append("\nrecord_layout\tproperty_key_ids\n", work)
                .map_err(source)?;
            for (name, value) in [
                ("generation", self.generation.0),
                ("source_commit_epoch", self.source_commit_epoch),
                ("artifact_id", self.artifact_id),
                ("artifact_len", self.artifact_len),
                ("artifact_digest", self.artifact_digest.0),
            ] {
                body.fields(format_args!("{name}\t{value}\n"), work)
                    .map_err(source)?;
            }
            body.append("artifact_sha256\t", work).map_err(source)?;
            body.fields(format_args!("{}", self.artifact_sha256), work)
                .map_err(source)?;
            body.append("\n", work).map_err(source)?;
            for (name, value) in [
                ("node_count", self.node_count),
                ("relationship_count", self.relationship_count),
                ("segment_count", self.segment_count),
                ("node_segment_count", self.node_segment_count),
                (
                    "relationship_segment_count",
                    self.relationship_segment_count,
                ),
                (
                    "descriptor_root_len",
                    self.descriptor_root_artifact.encoded_len,
                ),
                (
                    "descriptor_root_crc32c",
                    u64::from(self.descriptor_root_artifact.encoded_crc32c),
                ),
            ] {
                body.fields(format_args!("{name}\t{value}\n"), work)
                    .map_err(source)?;
            }
            body.append("descriptor_root_sha256\t", work)
                .map_err(source)?;
            body.fields(
                format_args!("{}", self.descriptor_root_artifact.encoded_sha256),
                work,
            )
            .map_err(source)?;
            body.append("\n", work).map_err(source)?;
            for (id, key) in self.property_keys.iter().enumerate() {
                body.fields(format_args!("property_key\t{id}\t"), work)
                    .map_err(source)?;
                body.hex(key, work).map_err(source)?;
                body.append("\n", work).map_err(source)?;
            }
            let checksum = work.integrity(body.as_bytes())?.crc32c.as_u64();
            body.fields(format_args!("checksum\t{checksum}\n"), work)
                .map_err(source)?;
            work.checkpoint()?;
            Ok(body)
        })
        .map_err(|error| match error {
            crate::background::CheckpointOperationError::Work(error) => {
                CanonicalSegmentError::Work(error)
            }
            crate::background::CheckpointOperationError::Operation(error) => error,
        })
    }

    pub fn decode(text: &str) -> Result<Self, CanonicalSegmentError> {
        let marker = "checksum\t";
        let checksum_offset = text.rfind(marker).ok_or_else(|| {
            CanonicalSegmentError::Corrupt("canonical manifest is missing its checksum".to_string())
        })?;
        let body = &text[..checksum_offset];
        let checksum_line = text[checksum_offset..].trim_end();
        if checksum_line.contains('\n') {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical manifest has data after its checksum".to_string(),
            ));
        }
        let expected = parse_u64(
            checksum_line.strip_prefix(marker).unwrap_or_default(),
            "canonical manifest checksum",
        )?;
        let actual = content_digest(body.as_bytes()).0;
        if actual != expected {
            return Err(CanonicalSegmentError::Corrupt(format!(
                "canonical manifest checksum mismatch: expected {expected}, got {actual}"
            )));
        }

        let mut generation = None;
        let mut source_commit_epoch = None;
        let mut artifact_id = None;
        let mut artifact_len = None;
        let mut artifact_digest = None;
        let mut artifact_sha256 = None;
        let mut node_count = None;
        let mut relationship_count = None;
        let mut segment_count = None;
        let mut node_segment_count = None;
        let mut relationship_segment_count = None;
        let mut descriptor_root_len = None;
        let mut descriptor_root_crc32c = None;
        let mut descriptor_root_sha256 = None;
        let mut property_keys = Vec::new();
        let mut saw_header = false;
        let mut saw_record_layout = false;
        for line in body.lines() {
            if line == MANIFEST_FORMAT {
                if saw_header {
                    return Err(CanonicalSegmentError::Corrupt(
                        "canonical manifest has a duplicate format header".to_string(),
                    ));
                }
                saw_header = true;
                continue;
            }
            if !saw_header
                && let Some(found) = line
                    .strip_prefix("HAWDB_CANONICAL_MANIFEST_V")
                    .filter(|digits| {
                        !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
                    })
                    .and_then(|digits| digits.parse::<u16>().ok())
            {
                return Err(unsupported_canonical_version(
                    found,
                    MANIFEST_FORMAT_VERSION,
                ));
            }
            let fields = line.split('\t').collect::<Vec<_>>();
            match fields.as_slice() {
                ["record_layout", "property_key_ids"] => {
                    if saw_record_layout {
                        return Err(CanonicalSegmentError::Corrupt(
                            "canonical manifest has a duplicate record layout".to_string(),
                        ));
                    }
                    saw_record_layout = true;
                }
                ["generation", value] => set_once(
                    &mut generation,
                    parse_u64(value, "generation")?,
                    "generation",
                )?,
                ["source_commit_epoch", value] => set_once(
                    &mut source_commit_epoch,
                    parse_u64(value, "source commit epoch")?,
                    "source commit epoch",
                )?,
                ["artifact_id", value] => set_once(
                    &mut artifact_id,
                    parse_u64(value, "artifact id")?,
                    "artifact id",
                )?,
                ["artifact_len", value] => set_once(
                    &mut artifact_len,
                    parse_u64(value, "artifact length")?,
                    "artifact length",
                )?,
                ["artifact_digest", value] => set_once(
                    &mut artifact_digest,
                    parse_u64(value, "artifact digest")?,
                    "artifact digest",
                )?,
                ["artifact_sha256", value] => set_once(
                    &mut artifact_sha256,
                    value.parse().map_err(|error| {
                        CanonicalSegmentError::Corrupt(format!(
                            "invalid artifact SHA-256 digest: {error}"
                        ))
                    })?,
                    "artifact SHA-256 digest",
                )?,
                ["node_count", value] => set_once(
                    &mut node_count,
                    parse_u64(value, "node count")?,
                    "node count",
                )?,
                ["relationship_count", value] => set_once(
                    &mut relationship_count,
                    parse_u64(value, "relationship count")?,
                    "relationship count",
                )?,
                ["segment_count", value] => set_once(
                    &mut segment_count,
                    parse_u64(value, "segment count")?,
                    "segment count",
                )?,
                ["node_segment_count", value] => set_once(
                    &mut node_segment_count,
                    parse_u64(value, "node segment count")?,
                    "node segment count",
                )?,
                ["relationship_segment_count", value] => set_once(
                    &mut relationship_segment_count,
                    parse_u64(value, "relationship segment count")?,
                    "relationship segment count",
                )?,
                ["descriptor_root_len", value] => set_once(
                    &mut descriptor_root_len,
                    parse_u64(value, "descriptor root length")?,
                    "descriptor root length",
                )?,
                ["descriptor_root_crc32c", value] => set_once(
                    &mut descriptor_root_crc32c,
                    parse_u32(value, "descriptor root CRC32C")?,
                    "descriptor root CRC32C",
                )?,
                ["descriptor_root_sha256", value] => set_once(
                    &mut descriptor_root_sha256,
                    value.parse().map_err(|error| {
                        CanonicalSegmentError::Corrupt(format!(
                            "invalid descriptor root SHA-256 digest: {error}"
                        ))
                    })?,
                    "descriptor root SHA-256 digest",
                )?,
                ["property_key", id, key] => {
                    if parse_u32(id, "property key id")? as usize != property_keys.len() {
                        return Err(CanonicalSegmentError::Corrupt(
                            "canonical manifest property key ids are not contiguous".to_string(),
                        ));
                    }
                    property_keys.push(decode_property_key_hex(key)?);
                }
                [""] => {}
                _ => {
                    return Err(CanonicalSegmentError::Corrupt(format!(
                        "invalid canonical manifest line: {line}"
                    )));
                }
            }
        }
        if !saw_header {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical manifest is missing its format header".to_string(),
            ));
        }
        if !saw_record_layout {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical manifest is missing its property-key-id record layout".to_string(),
            ));
        }
        let manifest = Self {
            generation: ManifestGeneration(required(generation, "generation")?),
            source_commit_epoch: required(source_commit_epoch, "source commit epoch")?,
            artifact_id: required(artifact_id, "artifact id")?,
            artifact_len: required(artifact_len, "artifact length")?,
            artifact_digest: ContentDigest(required(artifact_digest, "artifact digest")?),
            artifact_sha256: required(artifact_sha256, "artifact SHA-256 digest")?,
            node_count: required(node_count, "node count")?,
            relationship_count: required(relationship_count, "relationship count")?,
            segment_count: required(segment_count, "segment count")?,
            node_segment_count: required(node_segment_count, "node segment count")?,
            relationship_segment_count: required(
                relationship_segment_count,
                "relationship segment count",
            )?,
            descriptor_root_artifact: GraphDescriptorTreeArtifactMetadata {
                encoded_len: required(descriptor_root_len, "descriptor root length")?,
                encoded_crc32c: required(descriptor_root_crc32c, "descriptor root CRC32C")?,
                encoded_sha256: required(descriptor_root_sha256, "descriptor root SHA-256 digest")?,
            },
            property_keys,
        };
        manifest.validate()?;
        Ok(manifest)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanonicalSegmentConfig {
    pub target_segment_bytes: NonZeroU64,
    pub max_record_bytes: NonZeroU64,
}

impl CanonicalSegmentConfig {
    /// The default configuration, usable in constant expressions.
    pub const DEFAULT: Self = Self {
        target_segment_bytes: NonZeroU64::new(4 * 1024 * 1024)
            .expect("default canonical segment size is non-zero"),
        max_record_bytes: NonZeroU64::new(16 * 1024 * 1024)
            .expect("default canonical record size is non-zero"),
    };
}

impl Default for CanonicalSegmentConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CanonicalReadReport {
    pub generation: u64,
    pub descriptor_pages_visited: u64,
    pub descriptor_page_bytes_decoded: u64,
    pub descriptor_storage_bytes_read: u64,
    pub descriptors_examined: u64,
    pub descriptor_cache_hits: u64,
    pub descriptor_cache_misses: u64,
    pub descriptor_cache_admission_rejections: u64,
    pub segments_considered: u64,
    pub segments_pruned: u64,
    pub segments_read: u64,
    pub bytes_read: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub records_decoded: u64,
    pub peak_segment_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CanonicalSegmentScrubReport {
    pub descriptor_pages_checked: u64,
    pub descriptors_checked: u64,
    pub descriptor_bytes_checked: u64,
    pub segments_checked: u64,
    pub records_checked: u64,
    pub canonical_bytes_hashed: u64,
}

#[derive(Debug)]
pub enum CanonicalSegmentError {
    Io(std::io::Error),
    Read(SegmentReadError),
    DescriptorTree(GraphDescriptorTreeError),
    PropertySpill(PropertySpillError),
    Work(CheckpointWorkError),
    UnsupportedFormat(hawdb_core::StorageFormatError),
    RecordTooLarge { record_bytes: u64, max_bytes: u64 },
    SegmentTooLarge { segment_bytes: u64, max_bytes: u64 },
    Source(String),
    Corrupt(String),
}

impl CanonicalSegmentError {
    /// Canonical reads keep work refusal resumable, while an unreadable or
    /// corrupt source must invalidate every snapshot sharing its live handle.
    pub(crate) fn into_checkpoint_read_error(self) -> hawdb_core::HawDBError {
        match self {
            Self::Work(error) => hawdb_core::HawDBError::from_storage_error(error),
            Self::UnsupportedFormat(error) => {
                hawdb_core::HawDBError::UnsupportedStorageFormat(error)
            }
            error => hawdb_core::HawDBError::StorageIntegrity(error.to_string()),
        }
    }
}

impl Display for CanonicalSegmentError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => Display::fmt(error, formatter),
            Self::Read(error) => Display::fmt(error, formatter),
            Self::DescriptorTree(error) => Display::fmt(error, formatter),
            Self::PropertySpill(error) => Display::fmt(error, formatter),
            Self::Work(error) => Display::fmt(error, formatter),
            Self::UnsupportedFormat(error) => Display::fmt(error, formatter),
            Self::RecordTooLarge {
                record_bytes,
                max_bytes,
            } => write!(
                formatter,
                "canonical record uses {record_bytes} bytes, exceeding {max_bytes}"
            ),
            Self::SegmentTooLarge {
                segment_bytes,
                max_bytes,
            } => write!(
                formatter,
                "canonical segment uses {segment_bytes} bytes, exceeding {max_bytes}"
            ),
            Self::Source(message) | Self::Corrupt(message) => formatter.write_str(message),
        }
    }
}

impl Error for CanonicalSegmentError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Read(error) => Some(error),
            Self::DescriptorTree(error) => Some(error),
            Self::PropertySpill(error) => Some(error),
            Self::Work(error) => Some(error),
            Self::UnsupportedFormat(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for CanonicalSegmentError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<SegmentReadError> for CanonicalSegmentError {
    fn from(error: SegmentReadError) -> Self {
        Self::Read(error)
    }
}

impl From<GraphDescriptorTreeError> for CanonicalSegmentError {
    fn from(error: GraphDescriptorTreeError) -> Self {
        Self::DescriptorTree(error)
    }
}

impl From<PropertySpillError> for CanonicalSegmentError {
    fn from(error: PropertySpillError) -> Self {
        Self::PropertySpill(error)
    }
}

impl From<CheckpointWorkError> for CanonicalSegmentError {
    fn from(error: CheckpointWorkError) -> Self {
        Self::Work(error)
    }
}

pub struct CanonicalSegmentWriter {
    source_admits: bool,
    config: CanonicalSegmentConfig,
    work: Option<CheckpointWorkContext>,
}

/// Own only unpublished data paths. Final artifacts can be recovery evidence
/// after an uncertain rename and must not be removed by this guard.
struct CanonicalTemporaryData {
    canonical: PathBuf,
    property_spill: Option<PathBuf>,
}

impl Drop for CanonicalTemporaryData {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.canonical);
        if let Some(path) = &self.property_spill {
            let _ = fs::remove_file(path);
        }
    }
}

impl CanonicalSegmentWriter {
    pub const fn new(config: CanonicalSegmentConfig) -> Self {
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

    pub fn write<N, R>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        nodes: N,
        relationships: R,
    ) -> Result<CanonicalSegmentManifest, CanonicalSegmentError>
    where
        N: IntoIterator,
        N::Item: Borrow<NodeRecord>,
        R: IntoIterator,
        R::Item: Borrow<RelRecord>,
    {
        self.write_fallible(
            path,
            generation,
            nodes.into_iter().map(|node| Ok(node.borrow().clone())),
            relationships
                .into_iter()
                .map(|relationship| Ok(relationship.borrow().clone())),
        )
    }

    pub fn write_fallible<N, R>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        nodes: N,
        relationships: R,
    ) -> Result<CanonicalSegmentManifest, CanonicalSegmentError>
    where
        N: IntoIterator<Item = Result<NodeRecord, CanonicalSegmentError>>,
        R: IntoIterator<Item = Result<RelRecord, CanonicalSegmentError>>,
    {
        let work = self.work.clone().unwrap_or_default();
        work.checkpoint()?;
        let tmp_path = path.with_extension("hawdb.tmp");
        let source_commit_epoch = generation.0;
        let descriptor_tree = create_canonical_descriptor_tree(
            path,
            generation,
            source_commit_epoch,
            &work,
            self.source_admits,
        )?;
        let _temporary_data = CanonicalTemporaryData {
            canonical: tmp_path.clone(),
            property_spill: None,
        };
        let prepared = self.write_inner(
            &tmp_path,
            CanonicalWriteIdentity {
                generation,
                source_commit_epoch,
            },
            nodes.into_iter().map(|record| record.map(Some)),
            relationships.into_iter().map(|record| record.map(Some)),
            None,
            descriptor_tree,
        )?;
        {
            let _wave = work.io_wave()?;
            durable_replace_file(&tmp_path, path)?;
        }
        prepared
            .publish_descriptor_tree()
            .map(CheckpointCanonicalManifest::into_unadmitted)
    }

    pub fn write_fallible_with_property_spills<N, R>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        nodes: N,
        relationships: R,
        property_spill: PropertySpillWriteOptions<'_>,
    ) -> Result<(CanonicalSegmentManifest, PropertySpillWriteOutput), CanonicalSegmentError>
    where
        N: IntoIterator<Item = Result<NodeRecord, CanonicalSegmentError>>,
        R: IntoIterator<Item = Result<RelRecord, CanonicalSegmentError>>,
    {
        self.write_fallible_with_property_spills_steps(
            path,
            generation,
            nodes.into_iter().map(|record| record.map(Some)),
            relationships.into_iter().map(|record| record.map(Some)),
            property_spill,
        )
    }

    #[doc(hidden)]
    pub fn write_fallible_with_property_spills_steps<N, R>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        nodes: N,
        relationships: R,
        property_spill: PropertySpillWriteOptions<'_>,
    ) -> Result<(CanonicalSegmentManifest, PropertySpillWriteOutput), CanonicalSegmentError>
    where
        N: IntoIterator<Item = Result<Option<NodeRecord>, CanonicalSegmentError>>,
        R: IntoIterator<Item = Result<Option<RelRecord>, CanonicalSegmentError>>,
    {
        self.write_borrowed_steps_owned(path, generation, nodes, relationships, property_spill)
            .map(|(manifest, spills)| (manifest.into_unadmitted(), spills))
    }

    #[cfg(test)]
    pub(crate) fn write_checkpoint_steps<N, R, NT, RT>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        nodes: N,
        relationships: R,
        property_spill: PropertySpillWriteOptions<'_>,
    ) -> Result<(CheckpointCanonicalManifest, PropertySpillWriteOutput), CanonicalSegmentError>
    where
        N: IntoIterator<Item = Result<Option<NT>, CanonicalSegmentError>>,
        R: IntoIterator<Item = Result<Option<RT>, CanonicalSegmentError>>,
        NT: Borrow<NodeRecord>,
        RT: Borrow<RelRecord>,
    {
        let writer = Self {
            config: self.config,
            work: self.work.clone(),
            source_admits: true,
        };
        writer.write_borrowed_steps_owned(path, generation, nodes, relationships, property_spill)
    }

    fn write_borrowed_steps_owned<N, R, NT, RT>(
        &self,
        path: &Path,
        generation: ManifestGeneration,
        nodes: N,
        relationships: R,
        property_spill: PropertySpillWriteOptions<'_>,
    ) -> Result<(CheckpointCanonicalManifest, PropertySpillWriteOutput), CanonicalSegmentError>
    where
        N: IntoIterator<Item = Result<Option<NT>, CanonicalSegmentError>>,
        R: IntoIterator<Item = Result<Option<RT>, CanonicalSegmentError>>,
        NT: Borrow<NodeRecord>,
        RT: Borrow<RelRecord>,
    {
        let work = self.work.clone().unwrap_or_default();
        let mut preparation =
            write_preparation::Preparation::new(self, path, generation, property_spill);
        preparation.initialize(&work)?;
        self.append_inputs(
            preparation
                .state
                .as_mut()
                .expect("initialized canonical writer"),
            nodes,
            relationships,
            preparation.spill_writer.as_mut(),
        )?;
        preparation.finish(&work)
    }

    fn write_inner<N, R, NT, RT>(
        &self,
        path: &Path,
        identity: CanonicalWriteIdentity,
        nodes: N,
        relationships: R,
        property_spills: Option<&mut PropertySpillWriter>,
        descriptor_tree: GraphDescriptorTreeBuilder,
    ) -> Result<PreparedCanonicalSegmentArtifact, CanonicalSegmentError>
    where
        N: IntoIterator<Item = Result<Option<NT>, CanonicalSegmentError>>,
        R: IntoIterator<Item = Result<Option<RT>, CanonicalSegmentError>>,
        NT: Borrow<NodeRecord>,
        RT: Borrow<RelRecord>,
    {
        let mut state =
            checkpoint_writer::state::State::create(self, path, identity, descriptor_tree)?;
        self.append_inputs(&mut state, nodes, relationships, property_spills)?;
        state.finish()
    }

    fn append_inputs<N, R, NT, RT>(
        &self,
        state: &mut checkpoint_writer::state::State,
        nodes: N,
        relationships: R,
        mut property_spills: Option<&mut PropertySpillWriter>,
    ) -> Result<(), CanonicalSegmentError>
    where
        N: IntoIterator<Item = Result<Option<NT>, CanonicalSegmentError>>,
        R: IntoIterator<Item = Result<Option<RT>, CanonicalSegmentError>>,
        NT: Borrow<NodeRecord>,
        RT: Borrow<RelRecord>,
    {
        let work = self.work.clone().unwrap_or_default();
        let mut nodes = nodes.into_iter();
        loop {
            let (node, unit) = work.next_input(&mut nodes, self.source_admits)?;
            let Some(node) = node else {
                unit.finish();
                break;
            };
            let Some(node) = node? else {
                unit.finish();
                continue;
            };
            let node = node.borrow();
            work.checkpoint()?;
            let unit = if self.source_admits {
                unit.finish();
                None
            } else {
                Some(unit)
            };
            state.encode_node(node, property_spills.as_deref_mut(), &work)?;
            if let Some(unit) = unit {
                unit.finish();
            }
            state.append_node(node)?;
        }
        state.finish_nodes()?;
        let mut relationships = relationships.into_iter();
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
            let unit = if self.source_admits {
                unit.finish();
                None
            } else {
                Some(unit)
            };
            state.encode_relationship(relationship, property_spills.as_deref_mut(), &work)?;
            if let Some(unit) = unit {
                unit.finish();
            }
            state.append_relationship(relationship)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct CanonicalWriteIdentity {
    generation: ManifestGeneration,
    source_commit_epoch: u64,
}

fn create_canonical_descriptor_tree(
    path: &Path,
    generation: ManifestGeneration,
    source_commit_epoch: u64,
    work: &CheckpointWorkContext,
    checkpoint_buffers: bool,
) -> Result<GraphDescriptorTreeBuilder, CanonicalSegmentError> {
    let descriptor_tree = PersistentCanonicalSegmentDescriptorTree::for_artifact(path, generation);
    let (paths, config) = descriptor_tree.into_parts();
    let create = if checkpoint_buffers {
        GraphDescriptorTreeBuilder::create_checkpoint
    } else {
        GraphDescriptorTreeBuilder::create_with_work_context
    };
    create(
        paths,
        GraphDescriptorKind::CanonicalSegment,
        generation.0,
        source_commit_epoch,
        CANONICAL_SEGMENT_DESCRIPTOR_ARTIFACT_ID,
        config,
        work.clone(),
    )
    .map_err(Into::into)
}

struct PreparedCanonicalSegmentArtifact {
    work: CheckpointWorkContext,
    generation: ManifestGeneration,
    source_commit_epoch: u64,
    artifact_id: u64,
    artifact_len: u64,
    artifact_digest: ContentDigest,
    artifact_sha256: Sha256Digest,
    node_count: u64,
    relationship_count: u64,
    node_segment_count: u64,
    relationship_segment_count: u64,
    property_keys: checkpoint_writer::Keys,
    manifest: Option<CheckpointCanonicalManifest>,
    manifest_consumed: bool,
    descriptor_tree: PreparedGraphDescriptorTree,
}

impl PreparedCanonicalSegmentArtifact {
    fn publish_descriptor_tree(
        mut self,
    ) -> Result<CheckpointCanonicalManifest, CanonicalSegmentError> {
        let work = self.work.clone();
        self.publish_descriptor_tree_with_work_context(&work)
    }

    fn publish_descriptor_tree_with_work_context(
        &mut self,
        work: &CheckpointWorkContext,
    ) -> Result<CheckpointCanonicalManifest, CanonicalSegmentError> {
        if self.manifest_consumed {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical manifest already consumed".into(),
            ));
        }
        work.checkpoint()?;
        self.work = work.clone();
        if self.manifest.is_none() {
            let segment_count = self
                .node_segment_count
                .checked_add(self.relationship_segment_count)
                .ok_or_else(|| {
                    CanonicalSegmentError::Corrupt(
                        "canonical descriptor count overflows u64".into(),
                    )
                })?;
            let descriptor_tree = self.descriptor_tree.publish_with_work_context(work)?;
            if descriptor_tree.root.kind != GraphDescriptorKind::CanonicalSegment
                || descriptor_tree.root.generation != self.generation.0
                || descriptor_tree.root.source_commit_epoch != self.source_commit_epoch
                || descriptor_tree.root.descriptor_count != segment_count
            {
                return Err(CanonicalSegmentError::Corrupt(
                    "canonical descriptor root does not match its data artifact".into(),
                ));
            }
            let property_keys = std::mem::take(&mut self.property_keys);
            self.manifest = Some(CheckpointCanonicalManifest {
                manifest: CanonicalSegmentManifest {
                    generation: self.generation,
                    source_commit_epoch: self.source_commit_epoch,
                    artifact_id: self.artifact_id,
                    artifact_len: self.artifact_len,
                    artifact_digest: self.artifact_digest,
                    artifact_sha256: self.artifact_sha256,
                    node_count: self.node_count,
                    relationship_count: self.relationship_count,
                    segment_count,
                    node_segment_count: self.node_segment_count,
                    relationship_segment_count: self.relationship_segment_count,
                    descriptor_root_artifact: descriptor_tree.root_artifact,
                    property_keys: property_keys.values,
                },
                memory: property_keys.memory,
            });
        }
        work.checkpoint()?;
        self.manifest
            .as_ref()
            .expect("cached canonical manifest")
            .manifest
            .validate_with_work_context(work)?;
        self.manifest_consumed = true;
        Ok(self.manifest.take().expect("completed canonical manifest"))
    }
}

struct SegmentAccumulator {
    kind: CanonicalSegmentKind,
    generation: ManifestGeneration,
    segment_id: u64,
    config: CanonicalSegmentConfig,
    records: Vec<u8>,
    /// Persisted relative byte offsets in `records` for records `64, 128, 192, ...`.
    offset_index: Vec<u32>,
    min_record_id: Option<u64>,
    max_record_id: u64,
    record_count: u32,
    source_endpoint_keys: Vec<u64>,
    target_endpoint_keys: Vec<u64>,
    node_property_keys: Vec<u64>,
    // Sorted distinct labels; repeated nodes do not enlarge the label synopsis.
    node_label_keys: Vec<u64>,
}

impl SegmentAccumulator {
    fn new(
        kind: CanonicalSegmentKind,
        generation: ManifestGeneration,
        segment_id: u64,
        config: CanonicalSegmentConfig,
    ) -> Self {
        Self {
            kind,
            generation,
            segment_id,
            config,
            records: Vec::new(),
            offset_index: Vec::new(),
            min_record_id: None,
            max_record_id: 0,
            record_count: 0,
            source_endpoint_keys: Vec::new(),
            target_endpoint_keys: Vec::new(),
            node_property_keys: Vec::new(),
            node_label_keys: Vec::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.record_count == 0
    }

    fn offset_index_bytes_len(&self) -> usize {
        self.offset_index.len().saturating_mul(4)
    }

    fn encoded_frame_id(&self, record_id: u64) -> Result<u64, CanonicalSegmentError> {
        if self
            .record_count
            .is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE)
        {
            Ok(record_id)
        } else {
            if record_id <= self.max_record_id {
                return Err(CanonicalSegmentError::Corrupt(
                    "canonical records must be strictly ordered by id".to_string(),
                ));
            }
            Ok(record_id - self.max_record_id)
        }
    }

    fn would_exceed(&self, record_id: u64, payload_bytes: usize) -> bool {
        let encoded_id = if self
            .record_count
            .is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE)
        {
            record_id
        } else {
            record_id.saturating_sub(self.max_record_id)
        };
        let frame_header = varint_u64_len(encoded_id)
            + varint_u32_len(u32::try_from(payload_bytes).unwrap_or(u32::MAX));
        let adds_index_entry = self.record_count > 0
            && self
                .record_count
                .is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE);
        segment_header_len()
            .saturating_add(self.records.len())
            .saturating_add(self.offset_index_bytes_len())
            .saturating_add(frame_header)
            .saturating_add(payload_bytes)
            .saturating_add(if adds_index_entry { 4 } else { 0 })
            > usize::try_from(self.config.target_segment_bytes.get()).unwrap_or(usize::MAX)
    }

    fn push(
        &mut self,
        record_id: u64,
        payload: &[u8],
        endpoints: Option<(u64, u64)>,
    ) -> Result<(), CanonicalSegmentError> {
        let payload_len = u32_len(payload.len(), "canonical record")?;
        if self.record_count > 0 && record_id <= self.max_record_id {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical records must be strictly ordered by id".to_string(),
            ));
        }
        let encoded_id = self.encoded_frame_id(record_id)?;
        let frame_header_len = (varint_u64_len(encoded_id) + varint_u32_len(payload_len)) as u64;
        let record_bytes = frame_header_len.saturating_add(payload.len() as u64);
        if record_bytes > self.config.max_record_bytes.get() {
            return Err(CanonicalSegmentError::RecordTooLarge {
                record_bytes,
                max_bytes: self.config.max_record_bytes.get(),
            });
        }
        let next_count = self.record_count.checked_add(1).ok_or_else(|| {
            CanonicalSegmentError::Corrupt("canonical segment record count overflow".to_string())
        })?;
        if self.record_count > 0
            && self
                .record_count
                .is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE)
        {
            let offset = u32_len(self.records.len(), "canonical segment offset index")?;
            self.offset_index.push(offset);
        }
        encode_varint_u64(encoded_id, &mut self.records);
        encode_varint_u32(payload_len, &mut self.records);
        self.records.extend_from_slice(payload);
        self.min_record_id.get_or_insert(record_id);
        self.max_record_id = record_id;
        if let Some((source, target)) = endpoints {
            self.source_endpoint_keys.push(source);
            self.target_endpoint_keys.push(target);
        }
        self.record_count = next_count;
        Ok(())
    }

    fn add_node_properties(
        &mut self,
        node: &NodeRecord,
        work: Option<&CheckpointWorkContext>,
    ) -> Result<(), CanonicalSegmentError> {
        for label in &node.labels {
            let unit = work.map(CheckpointWorkContext::start_unit).transpose()?;
            let key = u64::from(label.0);
            if let Err(index) = self.node_label_keys.binary_search(&key) {
                self.node_label_keys.insert(index, key);
            }
            if let Some(unit) = unit {
                unit.finish();
            }
            for (property, value) in &node.properties {
                let key = checkpoint_bloom::key(*label, property, value, work)?;
                let unit = work.map(CheckpointWorkContext::start_unit).transpose()?;
                self.node_property_keys.push(key);
                if let Some(unit) = unit {
                    unit.finish();
                }
            }
        }
        Ok(())
    }

    fn flush(
        self,
        file: &mut File,
        artifact_digest: &mut IntegrityHasher,
        offset: u64,
    ) -> Result<CanonicalSegmentDescriptor, CanonicalSegmentError> {
        checkpoint_flush::flush(self, file, artifact_digest, offset, None)
    }

    fn flush_with_work_context(
        self,
        file: &mut File,
        artifact_digest: &mut IntegrityHasher,
        offset: u64,
        work: Option<&CheckpointWorkContext>,
    ) -> Result<CanonicalSegmentDescriptor, CanonicalSegmentError> {
        match work {
            Some(work) => checkpoint_flush::flush(self, file, artifact_digest, offset, Some(work)),
            None => self.flush(file, artifact_digest, offset),
        }
    }
}

type CanonicalDescriptorSelection = Option<(Vec<u8>, CanonicalSegmentDescriptor)>;
type CanonicalDescriptorSeekResult =
    Result<(CanonicalDescriptorSelection, GraphDescriptorTreeReadReport), CanonicalSegmentError>;

/// Record property layout used by an opened canonical generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CanonicalRecordLayout {
    /// Property names are interned in the canonical manifest.
    PropertyKeyIds,
    /// Property names and values are encoded inline in each record.
    InlineKeys,
}

#[derive(Debug, Clone)]
pub struct CanonicalSegmentReader {
    path: PathBuf,
    // Captured readers retain immutable metadata without copying its dictionary.
    manifest: Arc<CanonicalSegmentManifest>,
    range_reader: FileSegmentRangeReader,
    blocks: Option<Arc<BlockSegmentSource>>,
    record_layout: CanonicalRecordLayout,
    descriptor_reader: GraphDescriptorTreeDemandReader,
    property_spills: Option<PropertySpillReader>,
    max_segment_bytes: NonZeroU64,
    poisoned: Arc<AtomicBool>,
    // Identifies this opened reader (shared by its clones) to point-read scopes.
    point_read_identity: u64,
}

/// Source of [`CanonicalSegmentReader::point_read_identity`]; never reused.
static NEXT_POINT_READ_IDENTITY: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(1);

/// Reuses the last resolved segment descriptor, payload bytes, and sparse
/// point directory across sequential canonical node lookups (#2041).
#[derive(Default)]
pub(crate) struct NodeLookupCursor {
    segment: Option<(
        CanonicalSegmentDescriptor,
        crate::cache::SegmentBytes,
        Option<crate::cache::SegmentBytes>,
    )>,
}

impl CanonicalSegmentReader {
    pub fn open(
        path: impl Into<PathBuf>,
        manifest: CanonicalSegmentManifest,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
        max_segment_bytes: NonZeroU64,
    ) -> Result<Self, CanonicalSegmentError> {
        Self::open_inner(
            path.into(),
            manifest,
            cache,
            store_id,
            max_segment_bytes,
            None,
        )
    }

    pub fn open_with_property_spills(
        path: impl Into<PathBuf>,
        manifest: CanonicalSegmentManifest,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
        max_segment_bytes: NonZeroU64,
        property_spills: PropertySpillReader,
    ) -> Result<Self, CanonicalSegmentError> {
        Self::open_inner(
            path.into(),
            manifest,
            cache,
            store_id,
            max_segment_bytes,
            Some(property_spills),
        )
    }

    fn open_inner(
        path: PathBuf,
        manifest: CanonicalSegmentManifest,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
        max_segment_bytes: NonZeroU64,
        property_spills: Option<PropertySpillReader>,
    ) -> Result<Self, CanonicalSegmentError> {
        manifest.validate()?;
        if let Some(property_spills) = &property_spills
            && (property_spills.manifest().generation != manifest.generation
                || property_spills.manifest().source_commit_epoch != manifest.source_commit_epoch)
        {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical and property spill artifacts do not share one generation and source epoch"
                    .to_string(),
            ));
        }
        let descriptor_tree =
            PersistentCanonicalSegmentDescriptorTree::for_artifact(&path, manifest.generation);
        let (descriptor_paths, descriptor_config) = descriptor_tree.into_parts();
        let descriptor_root = GraphDescriptorTreeRootReader::open_bound(
            descriptor_paths,
            manifest.descriptor_generation_artifacts(),
            descriptor_config,
        )?;
        if descriptor_root.root().descriptor_count != manifest.segment_count {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical descriptor root count does not match its manifest".to_string(),
            ));
        }
        let descriptor_reader = GraphDescriptorTreeDemandReader::open(
            descriptor_root,
            descriptor_config,
            Arc::clone(&cache),
            store_id,
        )?;
        let metadata = fs::metadata(&path)?;
        if metadata.len() != manifest.artifact_len {
            return Err(CanonicalSegmentError::Corrupt(format!(
                "canonical artifact length mismatch: expected {}, got {}",
                manifest.artifact_len,
                metadata.len()
            )));
        }
        let mut header = [0u8; 24];
        File::open(&path)?.read_exact(&mut header)?;
        if &header[..16] != ARTIFACT_MAGIC {
            if let Some(found) = parse_canonical_u16_magic(&header[..16], b"HAWDBCANONICAL") {
                return Err(unsupported_canonical_version(
                    found,
                    ARTIFACT_FORMAT_VERSION,
                ));
            }
            return Err(CanonicalSegmentError::Corrupt(
                "canonical artifact has an invalid header".to_string(),
            ));
        }
        let generation = u64::from_le_bytes(header[16..24].try_into().expect("fixed header"));
        if generation != manifest.generation.0 {
            return Err(CanonicalSegmentError::Corrupt(format!(
                "canonical artifact generation {generation} does not match manifest generation {}",
                manifest.generation.0
            )));
        }
        let mut range_reader =
            FileSegmentRangeReader::new().with_cache(cache, store_id, manifest.generation);
        range_reader.register(manifest.artifact_id, path.clone());
        Ok(Self {
            path,
            manifest: Arc::new(manifest),
            range_reader,
            blocks: None,
            record_layout: CanonicalRecordLayout::PropertyKeyIds,
            descriptor_reader,
            property_spills,
            max_segment_bytes,
            poisoned: Arc::new(AtomicBool::new(false)),
            point_read_identity: NEXT_POINT_READ_IDENTITY.fetch_add(1, Ordering::Relaxed),
        })
    }

    /// Opens a canonical generation whose data segments are immutable
    /// checkpoint blocks. Descriptor pages are the ordinary canonical
    /// descriptor artifacts written beside the generation; block payloads use
    /// the inline record layout and therefore never reference a spill artifact.
    pub fn open_blocks(
        path: impl Into<PathBuf>,
        manifest: CanonicalSegmentManifest,
        object_store: crate::immutable_object::ImmutableObjectStore,
        table: &crate::checkpoint_block_table::CheckpointBlockTable,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
        max_segment_bytes: NonZeroU64,
    ) -> Result<Self, CanonicalSegmentError> {
        manifest.validate()?;
        if !manifest.property_keys.is_empty() {
            return Err(CanonicalSegmentError::Corrupt(
                "block-backed canonical generation must use the inline record layout".into(),
            ));
        }
        if table.len() as u64 != manifest.segment_count {
            return Err(CanonicalSegmentError::Corrupt(
                "block-backed canonical table does not match its segment count".into(),
            ));
        }
        let path = path.into();
        let descriptor_tree =
            PersistentCanonicalSegmentDescriptorTree::for_artifact(&path, manifest.generation);
        let (descriptor_paths, descriptor_config) = descriptor_tree.into_parts();
        let descriptor_root = GraphDescriptorTreeRootReader::open_bound(
            descriptor_paths,
            manifest.descriptor_generation_artifacts(),
            descriptor_config,
        )?;
        if descriptor_root.root().descriptor_count != manifest.segment_count {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical descriptor root count does not match its manifest".into(),
            ));
        }
        let descriptor_reader = GraphDescriptorTreeDemandReader::open(
            descriptor_root,
            descriptor_config,
            Arc::clone(&cache),
            store_id,
        )?;
        let generation = manifest.generation;
        Ok(Self {
            path,
            manifest: Arc::new(manifest),
            range_reader: FileSegmentRangeReader::new().with_cache(cache, store_id, generation),
            blocks: Some(Arc::new(BlockSegmentSource::new(
                object_store,
                generation.0,
                table,
            ))),
            record_layout: CanonicalRecordLayout::InlineKeys,
            descriptor_reader,
            property_spills: None,
            max_segment_bytes,
            poisoned: Arc::new(AtomicBool::new(false)),
            point_read_identity: NEXT_POINT_READ_IDENTITY.fetch_add(1, Ordering::Relaxed),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn manifest(&self) -> &CanonicalSegmentManifest {
        &self.manifest
    }

    pub fn property_spill_manifest(&self) -> Option<&PropertySpillManifest> {
        self.property_spills
            .as_ref()
            .map(PropertySpillReader::manifest)
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
            || self.descriptor_reader.is_poisoned()
            || self
                .property_spills
                .as_ref()
                .is_some_and(PropertySpillReader::is_poisoned)
    }

    pub fn deep_scrub(&self) -> Result<CanonicalSegmentScrubReport, CanonicalSegmentError> {
        self.ensure_healthy()?;
        let result = self.deep_scrub_inner();
        self.poison_on_physical_failure(&result);
        result
    }

    fn deep_scrub_inner(&self) -> Result<CanonicalSegmentScrubReport, CanonicalSegmentError> {
        if let Some(property_spills) = &self.property_spills {
            property_spills.deep_scrub()?;
        }
        let mut block_hasher = self.blocks.as_ref().map(|_| {
            let mut hasher = IntegrityHasher::new();
            hasher.update(ARTIFACT_MAGIC);
            hasher.update(&self.manifest.generation.0.to_le_bytes());
            hasher
        });
        let mut block_bytes_hashed = (ARTIFACT_MAGIC.len() + 8) as u64;
        let mut file_bytes_hashed = None;
        let mut artifact = if self.blocks.is_some() {
            None
        } else {
            file_bytes_hashed = Some(self.verify_whole_artifact()?);
            Some(File::open(&self.path)?)
        };
        let mut expected_offset = (ARTIFACT_MAGIC.len() + 8) as u64;
        let mut expected_segment_id = 1u64;
        let mut previous_kind = None;
        let mut previous_node_max = None;
        let mut previous_relationship_max = None;
        let mut node_segments = 0u64;
        let mut relationship_segments = 0u64;
        let mut nodes = 0u64;
        let mut relationships = 0u64;
        let mut visit_error = None;
        let scrub = self.descriptor_reader.deep_visit(|key, value| {
            let step = CanonicalSegmentDescriptor::decode_descriptor_tree_entry(key, value)
                .and_then(|descriptor| {
                    self.validate_selected_descriptor(&descriptor)?;
                    if descriptor.offset != expected_offset
                        || descriptor.segment_id != expected_segment_id
                        || previous_kind.is_some_and(|kind| descriptor.kind < kind)
                    {
                        return Err(CanonicalSegmentError::Corrupt(format!(
                            "canonical descriptor closure is not contiguous at segment {}",
                            descriptor.segment_id
                        )));
                    }
                    let (segment_count, record_count, previous_max) = match descriptor.kind {
                        CanonicalSegmentKind::Nodes => {
                            (&mut node_segments, &mut nodes, &mut previous_node_max)
                        }
                        CanonicalSegmentKind::Relationships => (
                            &mut relationship_segments,
                            &mut relationships,
                            &mut previous_relationship_max,
                        ),
                    };
                    if previous_max.is_some_and(|maximum| descriptor.min_record_id <= maximum) {
                        return Err(CanonicalSegmentError::Corrupt(format!(
                            "canonical segment {} record ranges overlap or are out of order",
                            descriptor.segment_id
                        )));
                    }
                    let encoded = if let Some(blocks) = &self.blocks {
                        let read = blocks.read_segment(self.manifest.artifact_id, &descriptor)?;
                        block_bytes_hashed = block_bytes_hashed
                            .checked_add(read.payload.len() as u64)
                            .ok_or_else(|| {
                                CanonicalSegmentError::Corrupt(
                                    "canonical scrub byte count overflow".to_string(),
                                )
                            })?;
                        block_hasher
                            .as_mut()
                            .expect("block scrub owns its hasher")
                            .update(&read.payload);
                        read.payload.to_vec()
                    } else {
                        read_canonical_segment_uncached(
                            artifact.as_mut().expect("file scrub opened its artifact"),
                            &descriptor,
                            self.max_segment_bytes,
                        )?
                    };
                    let mut decoded = 0u64;
                    decode_segment_records(
                        &encoded,
                        self.manifest.generation,
                        &descriptor,
                        |_, payload| {
                            validate_canonical_record_payload(
                                descriptor.kind,
                                payload,
                                self.record_property_keys(),
                                self.property_spill_manifest()
                                    .map(|manifest| manifest.value_count),
                            )?;
                            decoded = decoded.checked_add(1).ok_or_else(|| {
                                CanonicalSegmentError::Corrupt(
                                    "canonical scrub record count overflow".to_string(),
                                )
                            })?;
                            Ok(())
                        },
                    )?;
                    if decoded != u64::from(descriptor.record_count) {
                        return Err(CanonicalSegmentError::Corrupt(format!(
                            "canonical segment {} decoded record count is inconsistent",
                            descriptor.segment_id
                        )));
                    }
                    *segment_count = segment_count.checked_add(1).ok_or_else(|| {
                        CanonicalSegmentError::Corrupt(
                            "canonical scrub segment count overflow".to_string(),
                        )
                    })?;
                    *record_count = record_count.checked_add(decoded).ok_or_else(|| {
                        CanonicalSegmentError::Corrupt(
                            "canonical scrub total record count overflow".to_string(),
                        )
                    })?;
                    *previous_max = Some(descriptor.max_record_id);
                    previous_kind = Some(descriptor.kind);
                    expected_offset = expected_offset
                        .checked_add(descriptor.length.get())
                        .ok_or_else(|| {
                            CanonicalSegmentError::Corrupt(
                                "canonical scrub artifact offset overflow".to_string(),
                            )
                        })?;
                    expected_segment_id = expected_segment_id.checked_add(1).ok_or_else(|| {
                        CanonicalSegmentError::Corrupt(
                            "canonical scrub segment id overflow".to_string(),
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
            || node_segments != self.manifest.node_segment_count
            || relationship_segments != self.manifest.relationship_segment_count
            || nodes != self.manifest.node_count
            || relationships != self.manifest.relationship_count
            || scrub.checked_descriptors != self.manifest.segment_count
        {
            return Err(CanonicalSegmentError::Corrupt(format!(
                "canonical scrub closure bytes/segments/records {expected_offset}/{node_segments}/{relationship_segments}/{nodes}/{relationships} do not match {}/{}/{}/{}/{}",
                self.manifest.artifact_len,
                self.manifest.node_segment_count,
                self.manifest.relationship_segment_count,
                self.manifest.node_count,
                self.manifest.relationship_count
            )));
        }
        let canonical_bytes_hashed = if let Some(hasher) = block_hasher {
            let digest = hasher.finish();
            if digest.crc32c.as_u64() != self.manifest.artifact_digest.0
                || digest.sha256 != self.manifest.artifact_sha256
                || block_bytes_hashed != self.manifest.artifact_len
            {
                return Err(CanonicalSegmentError::Corrupt(
                    "block-backed canonical artifact checksum mismatch during scrub".to_string(),
                ));
            }
            block_bytes_hashed
        } else {
            file_bytes_hashed.expect("file scrub hashed its artifact")
        };
        Ok(CanonicalSegmentScrubReport {
            descriptor_pages_checked: scrub.checked_pages,
            descriptors_checked: scrub.checked_descriptors,
            descriptor_bytes_checked: scrub.page_bytes_decoded,
            segments_checked: node_segments.saturating_add(relationship_segments),
            records_checked: nodes.saturating_add(relationships),
            canonical_bytes_hashed,
        })
    }

    fn verify_whole_artifact(&self) -> Result<u64, CanonicalSegmentError> {
        let mut file = File::open(&self.path)?;
        if file.metadata()?.len() != self.manifest.artifact_len {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical artifact length changed after open".to_string(),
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
                CanonicalSegmentError::Corrupt("canonical scrub byte count overflow".to_string())
            })?;
        }
        let digest = hasher.finish();
        if digest.crc32c.as_u64() != self.manifest.artifact_digest.0
            || digest.sha256 != self.manifest.artifact_sha256
        {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical artifact checksum mismatch during scrub".to_string(),
            ));
        }
        Ok(total)
    }

    fn property_keys(&self) -> &[String] {
        &self.manifest.property_keys
    }

    fn record_property_keys(&self) -> Option<&[String]> {
        match self.record_layout {
            CanonicalRecordLayout::PropertyKeyIds => Some(&self.manifest.property_keys),
            CanonicalRecordLayout::InlineKeys => None,
        }
    }

    fn record_property_spills(&self) -> Option<&PropertySpillReader> {
        match self.record_layout {
            CanonicalRecordLayout::PropertyKeyIds => self.property_spills.as_ref(),
            CanonicalRecordLayout::InlineKeys => None,
        }
    }

    pub fn get_node(&self, id: NodeId) -> Result<Option<NodeRecord>, CanonicalSegmentError> {
        self.get_node_with_report(id).map(|(node, _)| node)
    }

    /// Reuses the last resolved segment descriptor, payload bytes, and sparse
    /// point directory across sequential node lookups in ascending id order
    /// (#2041).
    pub(crate) fn get_node_with_cursor(
        &self,
        id: NodeId,
        cursor: &mut NodeLookupCursor,
    ) -> Result<Option<NodeRecord>, CanonicalSegmentError> {
        self.ensure_healthy()?;
        let result = (|| {
            let needs_reload = !cursor.segment.as_ref().is_some_and(|(segment, _, _)| {
                segment.min_record_id <= id.0 && id.0 <= segment.max_record_id
            });
            if needs_reload {
                let (segment, _) =
                    self.find_descriptor_for_id(CanonicalSegmentKind::Nodes, id.0)?;
                let Some(segment) = segment else {
                    return Ok(None);
                };
                let read = self.read_segment_with_report(&segment)?;
                let directory = self.point_directory_for(&segment, &read.payload)?;
                cursor.segment = Some((segment, read.payload, directory));
            }
            let (segment, payload, directory) = cursor
                .segment
                .as_ref()
                .expect("reloaded cursor holds segment");
            point_directory::locate_point_frame(
                self.manifest.generation,
                segment,
                payload,
                directory.as_deref(),
                id.0,
            )?
            .map(|frame| {
                decode_node_with_property_spills(
                    frame.id,
                    &payload[frame.payload_start..frame.payload_end],
                    self.record_property_spills(),
                    self.record_property_keys(),
                )
            })
            .transpose()
        })();
        self.poison_on_physical_failure(&result);
        result
    }

    pub fn get_node_with_report(
        &self,
        id: NodeId,
    ) -> Result<(Option<NodeRecord>, CanonicalReadReport), CanonicalSegmentError> {
        self.ensure_healthy()?;
        let result = (|| {
            let mut report = self.empty_read_report();
            let (segment, descriptor_report) =
                self.find_descriptor_for_id(CanonicalSegmentKind::Nodes, id.0)?;
            report.record_descriptor_read(descriptor_report);
            let Some(segment) = segment else {
                return Ok((None, report));
            };
            report.segments_considered = 1;
            let read = self.read_segment_with_report(&segment)?;
            update_report_for_segment(&mut report, &read);
            let node = self
                .point_frame(&segment, &read.payload, id.0)?
                .map(|frame| {
                    decode_node_with_property_spills(
                        frame.id,
                        &read.payload[frame.payload_start..frame.payload_end],
                        self.record_property_spills(),
                        self.record_property_keys(),
                    )
                })
                .transpose()?;
            report.records_decoded = u64::from(node.is_some());
            Ok((node, report))
        })();
        self.poison_on_physical_failure(&result);
        result
    }

    pub fn get_projected_node(
        &self,
        id: NodeId,
        required_properties: &BTreeSet<String>,
    ) -> Result<Option<ProjectedNodeRecord>, CanonicalSegmentError> {
        self.with_point_record(
            CanonicalSegmentKind::Nodes,
            id.0,
            |payload, values_validated| {
                decode_projected_node_with_property_spills(
                    id.0,
                    payload,
                    self.record_property_spills(),
                    self.record_property_keys(),
                    required_properties,
                    values_validated,
                )
            },
        )
    }

    /// Preflight selected owned-value allocations without decoding a Value.
    /// Segment/spill reads retain the storage cache's existing I/O accounting.
    pub fn projected_node_allocation_bytes(
        &self,
        id: NodeId,
        required_properties: &BTreeSet<String>,
    ) -> Result<Option<usize>, CanonicalSegmentError> {
        self.selected_node_allocation_bytes(id, Some(required_properties), None)
    }

    /// Full point-read ownership bound, with an optional borrowed label filter
    /// evaluated from the encoded header before any property is owned.
    pub fn node_allocation_bytes(
        &self,
        id: NodeId,
        label_ids: Option<&[LabelId]>,
    ) -> Result<Option<usize>, CanonicalSegmentError> {
        self.selected_node_allocation_bytes(id, None, label_ids)
    }

    fn selected_node_allocation_bytes(
        &self,
        id: NodeId,
        required_properties: Option<&BTreeSet<String>>,
        label_ids: Option<&[LabelId]>,
    ) -> Result<Option<usize>, CanonicalSegmentError> {
        self.point_allocation_bytes(
            CanonicalSegmentKind::Nodes,
            id.0,
            |payload, values_validated| {
                let input = CanonicalNodeInput {
                    id,
                    payload,
                    property_keys: self.record_property_keys(),
                    property_spills: self.record_property_spills(),
                    values_validated,
                };
                if let Some(labels) = label_ids {
                    let mut matches = false;
                    for &label in labels {
                        matches |= input.has_label(label)?;
                    }
                    if !matches {
                        return Ok(None);
                    }
                }
                node_payload_allocation_bytes(
                    payload,
                    self.record_property_keys(),
                    self.record_property_spills(),
                    required_properties,
                    values_validated,
                )
                .map(Some)
            },
        )
    }

    /// Bound full relationship ownership from encoded properties before decode.
    pub fn relationship_allocation_bytes(
        &self,
        id: RelId,
    ) -> Result<Option<usize>, CanonicalSegmentError> {
        self.point_allocation_bytes(CanonicalSegmentKind::Relationships, id.0, |payload, _| {
            relationship_payload_layout(
                payload,
                self.record_property_keys(),
                self.record_property_spills(),
            )
            .map(|layout| Some(layout.allocation_bytes))
        })
    }

    pub(crate) fn with_node_input<T>(
        &self,
        id: NodeId,
        mut consume: impl FnMut(CanonicalNodeInput<'_>) -> Result<T, CanonicalSegmentError>,
    ) -> Result<Option<T>, CanonicalSegmentError> {
        self.with_point_record(
            CanonicalSegmentKind::Nodes,
            id.0,
            |payload, values_validated| {
                consume(CanonicalNodeInput {
                    id,
                    payload,
                    property_keys: self.record_property_keys(),
                    property_spills: self.record_property_spills(),
                    values_validated,
                })
            },
        )
    }

    /// Visits one relationship's payload with its allocation bound, limited
    /// to `required_properties` when they are given.
    pub(crate) fn visit_relationship_payload(
        &self,
        id: RelId,
        required_properties: Option<&BTreeSet<String>>,
        mut consumer: impl FnMut(
            CanonicalRelationshipLayout,
            &[u8],
        ) -> Result<(), CanonicalSegmentError>,
    ) -> Result<(), CanonicalSegmentError> {
        self.point_allocation_bytes(CanonicalSegmentKind::Relationships, id.0, |payload, _| {
            let layout = selected_relationship_payload_layout(
                payload,
                self.record_property_keys(),
                self.record_property_spills(),
                required_properties,
            )?;
            consumer(layout, payload)?;
            Ok(None)
        })?;
        Ok(())
    }

    fn point_allocation_bytes(
        &self,
        kind: CanonicalSegmentKind,
        id: u64,
        measure: impl FnMut(&[u8], bool) -> Result<Option<usize>, CanonicalSegmentError>,
    ) -> Result<Option<usize>, CanonicalSegmentError> {
        self.with_point_record(kind, id, measure)
            .map(Option::flatten)
    }

    /// Runs `consume` on the payload of record `id` and whether its segment's
    /// records were all validated when its point directory was built. Inside
    /// a [`CanonicalPointReadScope`] a segment selected by an earlier read of
    /// this reader is reused without another descriptor seek or cache lookup.
    fn with_point_record<T>(
        &self,
        kind: CanonicalSegmentKind,
        id: u64,
        mut consume: impl FnMut(&[u8], bool) -> Result<T, CanonicalSegmentError>,
    ) -> Result<Option<T>, CanonicalSegmentError> {
        self.ensure_healthy()?;
        let result = (|| {
            if !point_read_scope::is_open() {
                let (descriptor, _) = self.find_descriptor_for_id(kind, id)?;
                let Some(descriptor) = descriptor else {
                    return Ok(None);
                };
                let read = self.read_segment_with_report(&descriptor)?;
                let directory = self.point_directory_for(&descriptor, &read.payload)?;
                let values_validated = directory.is_some();
                return point_directory::locate_point_frame(
                    self.manifest.generation,
                    &descriptor,
                    &read.payload,
                    directory.as_deref(),
                    id,
                )?
                .map(|frame| {
                    consume(
                        &read.payload[frame.payload_start..frame.payload_end],
                        values_validated,
                    )
                })
                .transpose();
            }
            let segment =
                match point_read_scope::retained_segment(self.point_read_identity, kind, id) {
                    Some(segment) => segment,
                    None => {
                        let (descriptor, _) = self.find_descriptor_for_id(kind, id)?;
                        let Some(descriptor) = descriptor else {
                            return Ok(None);
                        };
                        let read = self.read_segment_with_report(&descriptor)?;
                        let directory = self.point_directory_for(&descriptor, &read.payload)?;
                        let segment = std::rc::Rc::new(PointSegment {
                            descriptor,
                            bytes: read.payload,
                            directory,
                        });
                        if let Some((cache, _, _)) = self.range_reader.cache_identity() {
                            point_read_scope::retain_segment(
                                self.point_read_identity,
                                &segment,
                                cache.capacity_bytes(),
                            );
                        }
                        segment
                    }
                };
            let values_validated = segment.directory.is_some();
            point_directory::locate_point_frame(
                self.manifest.generation,
                &segment.descriptor,
                &segment.bytes,
                segment.directory.as_deref(),
                id,
            )?
            .map(|frame| {
                consume(
                    &segment.bytes[frame.payload_start..frame.payload_end],
                    values_validated,
                )
            })
            .transpose()
        })();
        self.poison_on_physical_failure(&result);
        result
    }

    /// Validates encoded relationship metadata without constructing properties.
    #[doc(hidden)]
    pub fn relationship_identity(
        &self,
        id: RelId,
    ) -> Result<Option<(NodeId, NodeId, RelTypeId)>, CanonicalSegmentError> {
        self.with_point_record(CanonicalSegmentKind::Relationships, id.0, |payload, _| {
            let layout = relationship_payload_layout(
                payload,
                self.record_property_keys(),
                self.record_property_spills(),
            )?;
            Ok((layout.source, layout.target, layout.rel_type))
        })
    }

    pub fn get_relationship(&self, id: RelId) -> Result<Option<RelRecord>, CanonicalSegmentError> {
        self.get_relationship_with_report(id)
            .map(|(relationship, _)| relationship)
    }

    pub fn get_relationship_with_report(
        &self,
        id: RelId,
    ) -> Result<(Option<RelRecord>, CanonicalReadReport), CanonicalSegmentError> {
        self.ensure_healthy()?;
        let result = (|| {
            let mut report = self.empty_read_report();
            let (segment, descriptor_report) =
                self.find_descriptor_for_id(CanonicalSegmentKind::Relationships, id.0)?;
            report.record_descriptor_read(descriptor_report);
            let Some(segment) = segment else {
                return Ok((None, report));
            };
            report.segments_considered = 1;
            let read = self.read_segment_with_report(&segment)?;
            update_report_for_segment(&mut report, &read);
            let relationship = self
                .point_frame(&segment, &read.payload, id.0)?
                .map(|frame| {
                    decode_relationship_with_property_spills(
                        frame.id,
                        &read.payload[frame.payload_start..frame.payload_end],
                        self.record_property_spills(),
                        self.record_property_keys(),
                    )
                })
                .transpose()?;
            report.records_decoded = u64::from(relationship.is_some());
            Ok((relationship, report))
        })();
        self.poison_on_physical_failure(&result);
        result
    }

    pub fn node_records(&self) -> CanonicalNodeIterator {
        CanonicalNodeIterator::new(self.clone())
    }

    pub fn relationship_records(&self) -> CanonicalRelationshipIterator {
        CanonicalRelationshipIterator::new(self.clone())
    }

    pub fn scan_nodes(
        &self,
        mut consumer: impl FnMut(NodeRecord) -> Result<(), CanonicalSegmentError>,
    ) -> Result<CanonicalReadReport, CanonicalSegmentError> {
        self.scan_nodes_control(|node| {
            consumer(node)?;
            Ok(CanonicalScanControl::Continue)
        })
        .map(|(report, _)| report)
    }

    pub fn scan_nodes_control(
        &self,
        mut consumer: impl FnMut(NodeRecord) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.ensure_healthy()?;
        let mut report = self.empty_read_report();
        let result = self.scan_descriptor_kind(CanonicalSegmentKind::Nodes, &mut |descriptor| {
            report.segments_considered = report.segments_considered.saturating_add(1);
            let read = self.read_segment_with_report(descriptor)?;
            update_report_for_segment(&mut report, &read);
            decode_segment_records_control(
                &read.payload,
                self.manifest.generation,
                descriptor,
                |id, payload| {
                    let control = consumer(decode_node_with_property_spills(
                        id,
                        payload,
                        self.record_property_spills(),
                        self.record_property_keys(),
                    )?)?;
                    report.records_decoded = report.records_decoded.saturating_add(1);
                    Ok(control)
                },
            )
        });
        let result = result.map(|(descriptor_report, control)| {
            report.record_descriptor_read(descriptor_report);
            (report, control)
        });
        self.poison_on_physical_failure(&result);
        result
    }

    /// Scans canonical node ids while validating every record's framing, labels,
    /// property keys/values, spill references, and trailing bytes without
    /// allocating `BTreeSet<LabelId>` or per-node admission permits (#2161).
    pub(crate) fn scan_node_ids_control(
        &self,
        mut consumer: impl FnMut(NodeId) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.ensure_healthy()?;
        let mut report = self.empty_read_report();
        let property_keys = self.record_property_keys();
        let property_spill_count = self
            .record_property_spills()
            .map(|reader| reader.manifest().value_count);
        let result = self.scan_descriptor_kind(CanonicalSegmentKind::Nodes, &mut |descriptor| {
            report.segments_considered = report.segments_considered.saturating_add(1);
            let read = self.read_segment_with_report(descriptor)?;
            update_report_for_segment(&mut report, &read);
            decode_segment_records_control(
                &read.payload,
                self.manifest.generation,
                descriptor,
                |id, payload| {
                    validate_canonical_record_payload(
                        CanonicalSegmentKind::Nodes,
                        payload,
                        property_keys,
                        property_spill_count,
                    )?;
                    let control = consumer(NodeId(id))?;
                    report.records_decoded = report.records_decoded.saturating_add(1);
                    Ok(control)
                },
            )
        });
        let result = result.map(|(descriptor_report, control)| {
            report.record_descriptor_read(descriptor_report);
            (report, control)
        });
        self.poison_on_physical_failure(&result);
        result
    }

    pub fn scan_projected_nodes_control(
        &self,
        required_properties: &BTreeSet<String>,
        mut consumer: impl FnMut(
            ProjectedNodeRecord,
        ) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.scan_node_inputs_control(|input| {
            let (node, ()) = input.decode_selected(required_properties, |_| Ok(()))?;
            consumer(node)
        })
    }

    /// Visits encoded inputs before allocating their labels or selected values.
    /// The callback controls whether a visible input is decoded and admitted.
    #[doc(hidden)]
    pub fn scan_node_inputs_control(
        &self,
        consumer: impl FnMut(
            CanonicalNodeInput<'_>,
        ) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.scan_node_inputs_with_bloom(None, consumer)
    }

    #[doc(hidden)]
    pub fn scan_node_inputs_by_property_control(
        &self,
        label: LabelId,
        property: &str,
        value: &Value,
        consumer: impl FnMut(
            CanonicalNodeInput<'_>,
        ) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.scan_node_inputs_with_bloom(
            Some(node_property_bloom_key(label, property, value)?),
            consumer,
        )
    }

    fn scan_node_inputs_with_bloom(
        &self,
        bloom_key: Option<u64>,
        mut consumer: impl FnMut(
            CanonicalNodeInput<'_>,
        ) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.ensure_healthy()?;
        let mut report = self.empty_read_report();
        let result = self.scan_descriptor_kind(CanonicalSegmentKind::Nodes, &mut |descriptor| {
            report.segments_considered = report.segments_considered.saturating_add(1);
            if bloom_key.is_some_and(|key| !descriptor.node_property_bloom.might_contain(key)) {
                report.segments_pruned = report.segments_pruned.saturating_add(1);
                return Ok(CanonicalScanControl::Continue);
            }
            let read = self.read_segment_with_report(descriptor)?;
            update_report_for_segment(&mut report, &read);
            decode_segment_records_control(
                &read.payload,
                self.manifest.generation,
                descriptor,
                |id, payload| {
                    let control = consumer(CanonicalNodeInput {
                        id: NodeId(id),
                        payload,
                        property_spills: self.record_property_spills(),
                        property_keys: self.record_property_keys(),
                        // Scans validate each record they decode.
                        values_validated: false,
                    })?;
                    // Record envelopes are decoded even when overlay visibility
                    // allows the callback to leave property values encoded.
                    report.records_decoded = report.records_decoded.saturating_add(1);
                    Ok(control)
                },
            )
        });
        let result = result.map(|(descriptor_report, control)| {
            report.record_descriptor_read(descriptor_report);
            (report, control)
        });
        self.poison_on_physical_failure(&result);
        result
    }

    pub fn scan_relationships(
        &self,
        mut consumer: impl FnMut(RelRecord) -> Result<(), CanonicalSegmentError>,
    ) -> Result<CanonicalReadReport, CanonicalSegmentError> {
        self.scan_relationships_control(|relationship| {
            consumer(relationship)?;
            Ok(CanonicalScanControl::Continue)
        })
        .map(|(report, _)| report)
    }

    pub fn scan_relationships_control(
        &self,
        mut consumer: impl FnMut(RelRecord) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.scan_relationship_payloads_control(|id, payload| {
            consumer(decode_relationship_with_property_spills(
                id.0,
                payload,
                self.record_property_spills(),
                self.record_property_keys(),
            )?)
        })
    }

    /// Borrow each encoded relationship once so callers can admit ownership
    /// before decoding without repeating a point lookup inside the scan.
    pub(crate) fn scan_relationship_inputs_control(
        &self,
        mut consumer: impl FnMut(
            CanonicalRelationshipInput<'_>,
        ) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.scan_relationship_payloads_control(|id, payload| {
            consumer(CanonicalRelationshipInput {
                id,
                layout: relationship_payload_layout(
                    payload,
                    self.record_property_keys(),
                    self.record_property_spills(),
                )?,
                payload,
                property_keys: self.record_property_keys(),
                property_spills: self.record_property_spills(),
            })
        })
    }

    /// Like [`Self::scan_relationship_inputs_control`], except each layout's
    /// allocation bound covers only `required_properties`.
    pub(crate) fn scan_projected_relationship_inputs_control(
        &self,
        required_properties: &BTreeSet<String>,
        mut consumer: impl FnMut(
            CanonicalRelationshipInput<'_>,
        ) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.scan_relationship_payloads_control(|id, payload| {
            consumer(CanonicalRelationshipInput {
                id,
                layout: selected_relationship_payload_layout(
                    payload,
                    self.record_property_keys(),
                    self.record_property_spills(),
                    Some(required_properties),
                )?,
                payload,
                property_keys: self.record_property_keys(),
                property_spills: self.record_property_spills(),
            })
        })
    }

    pub(crate) fn scan_relationship_layouts_control(
        &self,
        mut consumer: impl FnMut(
            RelId,
            CanonicalRelationshipLayout,
        ) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.scan_relationship_payloads_control(|id, payload| {
            consumer(
                id,
                relationship_payload_layout(
                    payload,
                    self.record_property_keys(),
                    self.record_property_spills(),
                )?,
            )
        })
    }

    pub(crate) fn decode_scanned_relationship(
        &self,
        id: RelId,
        payload: &[u8],
    ) -> Result<RelRecord, CanonicalSegmentError> {
        self.ensure_healthy()?;
        let result = decode_relationship_with_property_spills(
            id.0,
            payload,
            self.record_property_spills(),
            self.record_property_keys(),
        );
        self.poison_on_physical_failure(&result);
        result
    }

    /// Decodes the endpoints, type and only `required_properties` of one
    /// relationship payload; unrequested values are validated and skipped.
    pub(crate) fn decode_scanned_projected_relationship(
        &self,
        id: RelId,
        payload: &[u8],
        required_properties: &BTreeSet<String>,
    ) -> Result<RelRecord, CanonicalSegmentError> {
        self.ensure_healthy()?;
        let result = (|| {
            let mut cursor = SliceCursor::new(payload);
            let source = NodeId(cursor.read_varint_u64()?);
            let target = NodeId(cursor.read_varint_u64()?);
            let rel_type = RelTypeId(cursor.read_varint_u32()?);
            let properties = decode_projected_record_properties(
                &mut cursor,
                self.record_property_spills(),
                self.record_property_keys(),
                required_properties,
                false,
            )?;
            if !cursor.is_empty() {
                return Err(CanonicalSegmentError::Corrupt(
                    "projected relationship record has trailing bytes".to_string(),
                ));
            }
            Ok(RelRecord {
                id,
                source,
                target,
                rel_type,
                properties,
            })
        })();
        self.poison_on_physical_failure(&result);
        result
    }

    fn scan_relationship_payloads_control(
        &self,
        mut consumer: impl FnMut(RelId, &[u8]) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.ensure_healthy()?;
        let mut report = self.empty_read_report();
        let result =
            self.scan_descriptor_kind(CanonicalSegmentKind::Relationships, &mut |descriptor| {
                report.segments_considered = report.segments_considered.saturating_add(1);
                let read = self.read_segment_with_report(descriptor)?;
                update_report_for_segment(&mut report, &read);
                decode_segment_records_control(
                    &read.payload,
                    self.manifest.generation,
                    descriptor,
                    |id, payload| {
                        let control = consumer(RelId(id), payload)?;
                        report.records_decoded = report.records_decoded.saturating_add(1);
                        Ok(control)
                    },
                )
            });
        let result = result.map(|(descriptor_report, control)| {
            report.record_descriptor_read(descriptor_report);
            (report, control)
        });
        self.poison_on_physical_failure(&result);
        result
    }

    pub fn scan_relationships_for_endpoint_control(
        &self,
        node_id: NodeId,
        direction: CanonicalEndpointDirection,
        rel_type: Option<RelTypeId>,
        mut consumer: impl FnMut(RelRecord) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.ensure_healthy()?;
        let mut report = self.empty_read_report();
        let result =
            self.scan_descriptor_kind(CanonicalSegmentKind::Relationships, &mut |descriptor| {
                report.segments_considered = report.segments_considered.saturating_add(1);
                let might_contain = match direction {
                    CanonicalEndpointDirection::Source => &descriptor.source_endpoint_bloom,
                    CanonicalEndpointDirection::Target => &descriptor.target_endpoint_bloom,
                }
                .might_contain(node_id.0);
                if !might_contain {
                    report.segments_pruned = report.segments_pruned.saturating_add(1);
                    return Ok(CanonicalScanControl::Continue);
                }
                let read = self.read_segment_with_report(descriptor)?;
                update_report_for_segment(&mut report, &read);
                let mut control = CanonicalScanControl::Continue;
                decode_segment_records(
                    &read.payload,
                    self.manifest.generation,
                    descriptor,
                    |id, payload| {
                        if control == CanonicalScanControl::Stop {
                            return Ok(());
                        }
                        let relationship = decode_relationship_with_property_spills(
                            id,
                            payload,
                            self.record_property_spills(),
                            self.record_property_keys(),
                        )?;
                        report.records_decoded = report.records_decoded.saturating_add(1);
                        let endpoint_matches = match direction {
                            CanonicalEndpointDirection::Source => relationship.source == node_id,
                            CanonicalEndpointDirection::Target => relationship.target == node_id,
                        };
                        if endpoint_matches
                            && rel_type.is_none_or(|rel_type| relationship.rel_type == rel_type)
                        {
                            control = consumer(relationship)?;
                        }
                        Ok(())
                    },
                )?;
                Ok(control)
            });
        let result = result.map(|(descriptor_report, control)| {
            report.record_descriptor_read(descriptor_report);
            (report, control)
        });
        self.poison_on_physical_failure(&result);
        result
    }

    pub fn scan_nodes_by_property_control(
        &self,
        label_id: LabelId,
        property: &str,
        value: &Value,
        mut consumer: impl FnMut(NodeRecord) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(CanonicalReadReport, CanonicalScanControl), CanonicalSegmentError> {
        self.ensure_healthy()?;
        let bloom_key = node_property_bloom_key(label_id, property, value)?;
        let property_keys = self.record_property_keys();
        let property_spills = self.record_property_spills();
        let target_key_id = property_keys.map(|keys| {
            keys.iter()
                .position(|key| key == property)
                .map(|i| i as u32)
        });
        let mut target_encoded = Vec::new();
        let needs_decoded_eq = matches!(
            value,
            Value::Decimal(_) | Value::DateTime(_) | Value::List(_) | Value::Map(_)
        );
        if !needs_decoded_eq {
            encode_standalone_value_into(value, &mut target_encoded)?;
        }
        let filter = NodePropertyFilter {
            label_id,
            property,
            target_key_id,
            value,
            encoded: &target_encoded,
            needs_decoded_eq,
            property_spills,
            property_keys,
        };
        let mut report = self.empty_read_report();
        let result = self.scan_descriptor_kind(CanonicalSegmentKind::Nodes, &mut |descriptor| {
            report.segments_considered = report.segments_considered.saturating_add(1);
            if !descriptor.node_property_bloom.might_contain(bloom_key) {
                report.segments_pruned = report.segments_pruned.saturating_add(1);
                return Ok(CanonicalScanControl::Continue);
            }
            let read = self.read_segment_with_report(descriptor)?;
            update_report_for_segment(&mut report, &read);
            decode_segment_records_control(
                &read.payload,
                self.manifest.generation,
                descriptor,
                |id, payload| {
                    if !node_payload_matches_property(payload, &filter)? {
                        return Ok(CanonicalScanControl::Continue);
                    }
                    let node = decode_node_with_property_spills(
                        id,
                        payload,
                        property_spills,
                        property_keys,
                    )?;
                    report.records_decoded = report.records_decoded.saturating_add(1);
                    if node.labels.contains(&label_id)
                        && node.properties.get(property) == Some(value)
                    {
                        return consumer(node);
                    }
                    Ok(CanonicalScanControl::Continue)
                },
            )
        });
        let result = result.map(|(descriptor_report, control)| {
            report.record_descriptor_read(descriptor_report);
            (report, control)
        });
        self.poison_on_physical_failure(&result);
        result
    }

    // Share descriptor decoding, validation and batching across all scan consumers.
    fn scan_descriptor_kind(
        &self,
        kind: CanonicalSegmentKind,
        consumer: &mut dyn FnMut(
            &CanonicalSegmentDescriptor,
        ) -> Result<CanonicalScanControl, CanonicalSegmentError>,
    ) -> Result<(GraphDescriptorTreeReadReport, CanonicalScanControl), CanonicalSegmentError> {
        let expected = self.manifest.segment_count_for_kind(kind);
        let mut emitted = 0u64;
        let mut lower_bound = vec![kind.tag()];
        let mut aggregate = GraphDescriptorTreeReadReport::default();
        loop {
            let mut batch_emitted = 0u64;
            let mut last_key = None;
            let mut reached_kind_end = false;
            let mut control = CanonicalScanControl::Continue;
            let mut scan_error = None;
            let descriptor_result = self.descriptor_reader.scan_from(
                &lower_bound,
                GraphDescriptorTreeReadLimits {
                    max_descriptors: NonZeroU64::new(DESCRIPTOR_SCAN_BATCH + 1)
                        .expect("canonical descriptor batch limit is non-zero"),
                    ..GraphDescriptorTreeReadLimits::default()
                },
                |key, value| {
                    let step = CanonicalSegmentDescriptor::decode_descriptor_tree_entry(key, value)
                        .and_then(|descriptor| {
                            if descriptor.kind > kind {
                                reached_kind_end = true;
                                return Ok(CanonicalScanControl::Stop);
                            }
                            if descriptor.kind < kind {
                                return Err(CanonicalSegmentError::Corrupt(
                                    "canonical descriptor scan moved backwards across kinds"
                                        .to_string(),
                                ));
                            }
                            emitted = emitted.checked_add(1).ok_or_else(|| {
                                CanonicalSegmentError::Corrupt(
                                    "canonical descriptor scan count overflow".to_string(),
                                )
                            })?;
                            batch_emitted = batch_emitted.checked_add(1).ok_or_else(|| {
                                CanonicalSegmentError::Corrupt(
                                    "canonical descriptor batch count overflow".to_string(),
                                )
                            })?;
                            if emitted > expected {
                                return Err(CanonicalSegmentError::Corrupt(format!(
                                    "canonical descriptor kind {:?} contains more than the declared {expected} segments",
                                    kind
                                )));
                            }
                            self.validate_selected_descriptor(&descriptor)?;
                            last_key = Some(key.to_vec());
                            consumer(&descriptor)
                        });
                    match step {
                        Ok(next) => {
                            control = next;
                            Ok(if next == CanonicalScanControl::Stop
                                || batch_emitted == DESCRIPTOR_SCAN_BATCH
                            {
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
            let (batch_report, tree_control) = match (descriptor_result, scan_error) {
                (_, Some(error)) => return Err(error),
                (Err(error), None) => return Err(error.into()),
                (Ok(result), None) => result,
            };
            aggregate_descriptor_report(&mut aggregate, batch_report);
            if control == CanonicalScanControl::Stop && !reached_kind_end {
                return Ok((aggregate, control));
            }
            if reached_kind_end || tree_control == GraphDescriptorTreeScanControl::Continue {
                if emitted != expected {
                    return Err(CanonicalSegmentError::Corrupt(format!(
                        "canonical descriptor kind {:?} contains {emitted} segments, expected {expected}",
                        kind
                    )));
                }
                return Ok((aggregate, CanonicalScanControl::Continue));
            }
            let key = last_key.ok_or_else(|| {
                CanonicalSegmentError::Corrupt(
                    "canonical descriptor batch stopped without a selected key".to_string(),
                )
            })?;
            let Some(next) = lexicographic_successor(&key) else {
                if emitted != expected {
                    return Err(CanonicalSegmentError::Corrupt(format!(
                        "canonical descriptor key space ended after {emitted} of {expected} entries"
                    )));
                }
                return Ok((aggregate, CanonicalScanControl::Continue));
            };
            lower_bound = next;
        }
    }

    /// The selected descriptor carries placeholder blooms; callers only use
    /// its identity, extent and id range.
    fn find_descriptor_for_id(
        &self,
        kind: CanonicalSegmentKind,
        id: u64,
    ) -> Result<
        (
            Option<CanonicalSegmentDescriptor>,
            GraphDescriptorTreeReadReport,
        ),
        CanonicalSegmentError,
    > {
        point_read_scope::record_descriptor_seek();
        let mut lower_bound = [0u8; 9];
        lower_bound[0] = kind.tag();
        lower_bound[1..].copy_from_slice(&id.to_be_bytes());
        // Point reads select a segment by id range only; skip bloom and key copies.
        let (selected, report) =
            self.next_descriptor_from_selected(kind, &lower_bound, false, false)?;
        let descriptor = selected.and_then(|(_, descriptor)| {
            (descriptor.min_record_id <= id && id <= descriptor.max_record_id).then_some(descriptor)
        });
        Ok((descriptor, report))
    }

    fn next_descriptor_from(
        &self,
        kind: CanonicalSegmentKind,
        lower_bound: &[u8],
    ) -> CanonicalDescriptorSeekResult {
        self.next_descriptor_from_selected(kind, lower_bound, true, true)
    }

    fn next_descriptor_from_selected(
        &self,
        kind: CanonicalSegmentKind,
        lower_bound: &[u8],
        with_blooms: bool,
        keep_key: bool,
    ) -> CanonicalDescriptorSeekResult {
        let limits = GraphDescriptorTreeReadLimits {
            max_descriptors: NonZeroU64::new(1)
                .expect("canonical descriptor seek emits at most one segment"),
            ..GraphDescriptorTreeReadLimits::default()
        };
        let mut selected = None;
        let mut decode_error = None;
        let descriptor_result =
            self.descriptor_reader
                .scan_from(lower_bound, limits, |key, value| {
                    match CanonicalSegmentDescriptor::decode_descriptor_tree_entry_selected(
                        key,
                        value,
                        with_blooms,
                    ) {
                        Ok(descriptor) => {
                            let retained_key = if keep_key { key.to_vec() } else { Vec::new() };
                            selected = Some((retained_key, descriptor));
                        }
                        Err(error) => decode_error = Some(error),
                    }
                    Ok(GraphDescriptorTreeScanControl::Stop)
                });
        let report = match (descriptor_result, decode_error) {
            (_, Some(error)) => return Err(error),
            (Err(error), None) => return Err(error.into()),
            (Ok((report, _)), None) => report,
        };
        let selected = match selected {
            Some((key, descriptor)) if descriptor.kind == kind => {
                self.validate_selected_descriptor(&descriptor)?;
                Some((key, descriptor))
            }
            Some((_, descriptor)) if descriptor.kind < kind => {
                return Err(CanonicalSegmentError::Corrupt(
                    "canonical descriptor seek moved backwards across kinds".to_string(),
                ));
            }
            Some(_) | None => None,
        };
        Ok((selected, report))
    }

    fn validate_selected_descriptor(
        &self,
        descriptor: &CanonicalSegmentDescriptor,
    ) -> Result<(), CanonicalSegmentError> {
        descriptor.validate_identity()?;
        let minimum_offset = (ARTIFACT_MAGIC.len() + 8) as u64;
        let end = descriptor
            .offset
            .checked_add(descriptor.length.get())
            .ok_or_else(|| {
                CanonicalSegmentError::Corrupt(
                    "canonical descriptor range overflows u64".to_string(),
                )
            })?;
        if descriptor.segment_id > self.manifest.segment_count
            || descriptor.offset < minimum_offset
            || end > self.manifest.artifact_len
        {
            return Err(CanonicalSegmentError::Corrupt(format!(
                "canonical segment {} is outside its selected artifact",
                descriptor.segment_id
            )));
        }
        if descriptor.length.get() > self.max_segment_bytes.get() {
            return Err(CanonicalSegmentError::SegmentTooLarge {
                segment_bytes: descriptor.length.get(),
                max_bytes: self.max_segment_bytes.get(),
            });
        }
        Ok(())
    }

    /// Reads one segment for a checkpoint-owned scan. Block-backed sources
    /// synthesize the canonical segment directly; file sources use the
    /// admitted checkpoint range reader.
    pub(crate) fn checkpoint_segment_bytes(
        &self,
        descriptor: &CanonicalSegmentDescriptor,
    ) -> Result<crate::cache::SegmentBytes, CanonicalSegmentError> {
        self.validate_selected_descriptor(descriptor)?;
        if let Some(blocks) = &self.blocks {
            return blocks
                .read_segment(self.manifest.artifact_id, descriptor)
                .map(|read| read.payload)
                .map_err(Into::into);
        }
        Err(CanonicalSegmentError::Corrupt(
            "checkpoint segment read requires a block-backed source".into(),
        ))
    }

    fn empty_read_report(&self) -> CanonicalReadReport {
        CanonicalReadReport {
            generation: self.manifest.generation.0,
            ..CanonicalReadReport::default()
        }
    }

    fn read_segment(
        &self,
        descriptor: &CanonicalSegmentDescriptor,
    ) -> Result<crate::cache::SegmentBytes, CanonicalSegmentError> {
        self.read_segment_with_report(descriptor)
            .map(|read| read.payload)
    }

    fn read_segment_with_report(
        &self,
        descriptor: &CanonicalSegmentDescriptor,
    ) -> Result<SegmentRangeRead, CanonicalSegmentError> {
        self.validate_selected_descriptor(descriptor)?;
        if let Some(blocks) = &self.blocks {
            return blocks
                .read_segment_cached(
                    self.manifest.artifact_id,
                    descriptor,
                    self.range_reader.cache_identity(),
                )
                .map_err(Into::into);
        }
        self.range_reader
            .read_range_with_report(
                &SegmentReadRange::new(
                    self.manifest.artifact_id,
                    descriptor.segment_id,
                    descriptor.offset,
                    descriptor.length,
                )
                .with_content_digest(descriptor.content_digest),
            )
            .map_err(Into::into)
    }

    fn ensure_healthy(&self) -> Result<(), CanonicalSegmentError> {
        if self.is_poisoned() {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical segment reader is poisoned by an earlier physical failure".to_string(),
            ));
        }
        Ok(())
    }

    fn poison_on_physical_failure<T>(&self, result: &Result<T, CanonicalSegmentError>) {
        if result.as_ref().is_err_and(canonical_error_requires_poison) {
            self.poisoned.store(true, Ordering::Release);
        }
    }

    fn poison_error(&self, error: &CanonicalSegmentError) {
        if canonical_error_requires_poison(error) {
            self.poisoned.store(true, Ordering::Release);
        }
    }
}

pub struct CanonicalNodeIterator {
    reader: CanonicalSegmentReader,
    cursor: CanonicalDescriptorCursor,
    current: std::vec::IntoIter<NodeRecord>,
    failed: bool,
}

impl CanonicalNodeIterator {
    fn new(reader: CanonicalSegmentReader) -> Self {
        let expected = reader
            .manifest
            .segment_count_for_kind(CanonicalSegmentKind::Nodes);
        Self {
            reader,
            cursor: CanonicalDescriptorCursor::new(CanonicalSegmentKind::Nodes, expected),
            current: Vec::new().into_iter(),
            failed: false,
        }
    }
}

impl Iterator for CanonicalNodeIterator {
    type Item = Result<NodeRecord, CanonicalSegmentError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(node) = self.current.next() {
                return Some(Ok(node));
            }
            if self.failed {
                return None;
            }
            let descriptor = match self.cursor.next(&self.reader) {
                Ok(Some(descriptor)) => descriptor,
                Ok(None) => return None,
                Err(error) => {
                    self.reader.poison_error(&error);
                    self.failed = true;
                    return Some(Err(error));
                }
            };
            let bytes = match self.reader.read_segment(&descriptor) {
                Ok(bytes) => bytes,
                Err(error) => {
                    self.reader.poison_error(&error);
                    self.failed = true;
                    return Some(Err(error));
                }
            };
            let mut records = Vec::with_capacity(descriptor.record_count as usize);
            if let Err(error) = decode_segment_records(
                &bytes,
                self.reader.manifest.generation,
                &descriptor,
                |id, payload| {
                    records.push(decode_node_with_property_spills(
                        id,
                        payload,
                        self.reader.property_spills.as_ref(),
                        Some(self.reader.property_keys()),
                    )?);
                    Ok(())
                },
            ) {
                self.reader.poison_error(&error);
                self.failed = true;
                return Some(Err(error));
            }
            self.current = records.into_iter();
        }
    }
}

pub struct CanonicalRelationshipIterator {
    reader: CanonicalSegmentReader,
    cursor: CanonicalDescriptorCursor,
    current: std::vec::IntoIter<RelRecord>,
    failed: bool,
}

impl CanonicalRelationshipIterator {
    fn new(reader: CanonicalSegmentReader) -> Self {
        let expected = reader
            .manifest
            .segment_count_for_kind(CanonicalSegmentKind::Relationships);
        Self {
            reader,
            cursor: CanonicalDescriptorCursor::new(CanonicalSegmentKind::Relationships, expected),
            current: Vec::new().into_iter(),
            failed: false,
        }
    }
}

impl Iterator for CanonicalRelationshipIterator {
    type Item = Result<RelRecord, CanonicalSegmentError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(relationship) = self.current.next() {
                return Some(Ok(relationship));
            }
            if self.failed {
                return None;
            }
            let descriptor = match self.cursor.next(&self.reader) {
                Ok(Some(descriptor)) => descriptor,
                Ok(None) => return None,
                Err(error) => {
                    self.reader.poison_error(&error);
                    self.failed = true;
                    return Some(Err(error));
                }
            };
            let bytes = match self.reader.read_segment(&descriptor) {
                Ok(bytes) => bytes,
                Err(error) => {
                    self.reader.poison_error(&error);
                    self.failed = true;
                    return Some(Err(error));
                }
            };
            let mut records = Vec::with_capacity(descriptor.record_count as usize);
            if let Err(error) = decode_segment_records(
                &bytes,
                self.reader.manifest.generation,
                &descriptor,
                |id, payload| {
                    records.push(decode_relationship_with_property_spills(
                        id,
                        payload,
                        self.reader.property_spills.as_ref(),
                        Some(self.reader.property_keys()),
                    )?);
                    Ok(())
                },
            ) {
                self.reader.poison_error(&error);
                self.failed = true;
                return Some(Err(error));
            }
            self.current = records.into_iter();
        }
    }
}

#[derive(Debug)]
struct CanonicalDescriptorCursor {
    kind: CanonicalSegmentKind,
    next_lower_bound: Option<Vec<u8>>,
    descriptors_seen: u64,
    expected_descriptors: u64,
    finished: bool,
}

impl CanonicalDescriptorCursor {
    fn new(kind: CanonicalSegmentKind, expected_descriptors: u64) -> Self {
        Self {
            kind,
            next_lower_bound: Some(vec![kind.tag()]),
            descriptors_seen: 0,
            expected_descriptors,
            finished: false,
        }
    }

    fn next(
        &mut self,
        reader: &CanonicalSegmentReader,
    ) -> Result<Option<CanonicalSegmentDescriptor>, CanonicalSegmentError> {
        reader.ensure_healthy()?;
        if self.finished {
            return Ok(None);
        }
        let Some(lower_bound) = self.next_lower_bound.as_deref() else {
            if self.descriptors_seen == self.expected_descriptors {
                self.finished = true;
                return Ok(None);
            }
            return Err(CanonicalSegmentError::Corrupt(
                "canonical descriptor key space ended before its declared count".to_string(),
            ));
        };
        let (selected, _) = reader.next_descriptor_from(self.kind, lower_bound)?;
        if self.descriptors_seen == self.expected_descriptors {
            self.finished = true;
            if selected.is_some() {
                return Err(CanonicalSegmentError::Corrupt(format!(
                    "canonical descriptor kind {:?} contains more than the declared {} segments",
                    self.kind, self.expected_descriptors
                )));
            }
            return Ok(None);
        }
        let (key, descriptor) = selected.ok_or_else(|| {
            CanonicalSegmentError::Corrupt(format!(
                "canonical descriptor kind {:?} ended after {} of {} segments",
                self.kind, self.descriptors_seen, self.expected_descriptors
            ))
        })?;
        self.descriptors_seen = self.descriptors_seen.checked_add(1).ok_or_else(|| {
            CanonicalSegmentError::Corrupt("canonical descriptor cursor count overflow".to_string())
        })?;
        self.next_lower_bound = lexicographic_successor(&key);
        if self.next_lower_bound.is_none() && self.descriptors_seen != self.expected_descriptors {
            return Err(CanonicalSegmentError::Corrupt(
                "canonical descriptor key space ended before its declared count".to_string(),
            ));
        }
        Ok(Some(descriptor))
    }
}

fn lexicographic_successor(key: &[u8]) -> Option<Vec<u8>> {
    let mut next = key.to_vec();
    for index in (0..next.len()).rev() {
        if next[index] != u8::MAX {
            next[index] = next[index].saturating_add(1);
            next.truncate(index + 1);
            return Some(next);
        }
    }
    None
}

fn endpoint_bloom_hash(id: u64, seed: u64) -> u64 {
    let mut value = id.wrapping_add(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn node_property_bloom_key(
    label: LabelId,
    property: &str,
    value: &Value,
) -> Result<u64, CanonicalSegmentError> {
    checkpoint_bloom::key(label, property, value, None)
}

fn update_report_for_segment(report: &mut CanonicalReadReport, read: &SegmentRangeRead) {
    report.segments_read = report.segments_read.saturating_add(1);
    report.bytes_read = report.bytes_read.saturating_add(read.payload.len() as u64);
    report.cache_hits = report.cache_hits.saturating_add(u64::from(read.cache_hit));
    report.cache_misses = report
        .cache_misses
        .saturating_add(u64::from(read.cache_miss));
    report.peak_segment_bytes = report.peak_segment_bytes.max(read.payload.len() as u64);
}

impl CanonicalReadReport {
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

fn aggregate_descriptor_report(
    aggregate: &mut GraphDescriptorTreeReadReport,
    batch: GraphDescriptorTreeReadReport,
) {
    aggregate.pages_visited = aggregate.pages_visited.saturating_add(batch.pages_visited);
    aggregate.page_bytes_decoded = aggregate
        .page_bytes_decoded
        .saturating_add(batch.page_bytes_decoded);
    aggregate.storage_bytes_read = aggregate
        .storage_bytes_read
        .saturating_add(batch.storage_bytes_read);
    aggregate.leaf_entries_examined = aggregate
        .leaf_entries_examined
        .saturating_add(batch.leaf_entries_examined);
    aggregate.descriptors_emitted = aggregate
        .descriptors_emitted
        .saturating_add(batch.descriptors_emitted);
    aggregate.cache_hits = aggregate.cache_hits.saturating_add(batch.cache_hits);
    aggregate.cache_misses = aggregate.cache_misses.saturating_add(batch.cache_misses);
    aggregate.cache_admission_rejections = aggregate
        .cache_admission_rejections
        .saturating_add(batch.cache_admission_rejections);
    aggregate.maximum_depth = aggregate.maximum_depth.max(batch.maximum_depth);
}

fn read_canonical_segment_uncached(
    file: &mut File,
    descriptor: &CanonicalSegmentDescriptor,
    max_segment_bytes: NonZeroU64,
) -> Result<Vec<u8>, CanonicalSegmentError> {
    if descriptor.length.get() > max_segment_bytes.get() {
        return Err(CanonicalSegmentError::SegmentTooLarge {
            segment_bytes: descriptor.length.get(),
            max_bytes: max_segment_bytes.get(),
        });
    }
    let length = usize::try_from(descriptor.length.get()).map_err(|_| {
        CanonicalSegmentError::SegmentTooLarge {
            segment_bytes: descriptor.length.get(),
            max_bytes: usize::MAX as u64,
        }
    })?;
    file.seek(SeekFrom::Start(descriptor.offset))?;
    let mut encoded = vec![0u8; length];
    file.read_exact(&mut encoded)?;
    if content_digest(&encoded) != descriptor.content_digest {
        return Err(CanonicalSegmentError::Corrupt(format!(
            "canonical segment {} failed content digest verification",
            descriptor.segment_id
        )));
    }
    Ok(encoded)
}

fn validate_canonical_record_payload(
    kind: CanonicalSegmentKind,
    payload: &[u8],
    property_keys: Option<&[String]>,
    property_spill_count: Option<u64>,
) -> Result<(), CanonicalSegmentError> {
    let mut cursor = SliceCursor::new(payload);
    match kind {
        CanonicalSegmentKind::Nodes => {
            let label_count = cursor.read_varint_u32()?;
            for _ in 0..label_count {
                cursor.read_varint_u32()?;
            }
        }
        CanonicalSegmentKind::Relationships => {
            cursor.read_varint_u64()?;
            cursor.read_varint_u64()?;
            cursor.read_varint_u32()?;
        }
    }
    validate_record_property_payload(&mut cursor, property_keys, property_spill_count)?;
    if !cursor.is_empty() {
        return Err(CanonicalSegmentError::Corrupt(
            "canonical record has trailing bytes during scrub".to_string(),
        ));
    }
    Ok(())
}

fn validate_record_property_payload(
    cursor: &mut SliceCursor<'_>,
    property_keys: Option<&[String]>,
    property_spill_count: Option<u64>,
) -> Result<(), CanonicalSegmentError> {
    let property_count = cursor.read_varint_u32()?;
    let props_start = cursor.offset;
    match property_keys {
        Some(keys) => {
            let mut prev_key_id: Option<u32> = None;
            let mut seen_fallback: Option<BTreeSet<u32>> = None;
            for prop_idx in 0..property_count {
                let key_id = cursor.read_varint_u32()?;
                let duplicate = if let Some(seen) = seen_fallback.as_mut() {
                    !seen.insert(key_id)
                } else if let Some(prev) = prev_key_id {
                    if key_id == prev {
                        true
                    } else if key_id < prev {
                        let mut seen = BTreeSet::new();
                        let mut backfill = SliceCursor::new(&cursor.bytes[props_start..]);
                        for _ in 0..prop_idx {
                            seen.insert(backfill.read_varint_u32()?);
                            validate_encoded_value(&mut backfill, 1, property_spill_count)?;
                        }
                        let dup = !seen.insert(key_id);
                        seen_fallback = Some(seen);
                        dup
                    } else {
                        prev_key_id = Some(key_id);
                        false
                    }
                } else {
                    prev_key_id = Some(key_id);
                    false
                };
                if keys.get(key_id as usize).is_none() || duplicate {
                    return Err(CanonicalSegmentError::Corrupt(format!(
                        "canonical record has an unknown or duplicate property key id {key_id}"
                    )));
                }
                validate_encoded_value(cursor, 1, property_spill_count)?;
            }
        }
        None => {
            let mut prev_key: Option<&str> = None;
            let mut seen_fallback: Option<BTreeSet<&str>> = None;
            for prop_idx in 0..property_count {
                let length = cursor.read_varint_u32()? as usize;
                let key = std::str::from_utf8(cursor.read_exact(length)?).map_err(|_| {
                    CanonicalSegmentError::Corrupt(
                        "invalid UTF-8 property key in canonical record".to_string(),
                    )
                })?;
                let duplicate = if let Some(seen) = seen_fallback.as_mut() {
                    !seen.insert(key)
                } else if let Some(prev) = prev_key {
                    if key == prev {
                        true
                    } else if key < prev {
                        let mut seen = BTreeSet::new();
                        let mut backfill = SliceCursor::new(&cursor.bytes[props_start..]);
                        for _ in 0..prop_idx {
                            let prior_len = backfill.read_varint_u32()? as usize;
                            let prior_key = std::str::from_utf8(backfill.read_exact(prior_len)?)
                                .map_err(|_| {
                                    CanonicalSegmentError::Corrupt(
                                        "invalid UTF-8 property key in canonical record"
                                            .to_string(),
                                    )
                                })?;
                            seen.insert(prior_key);
                            validate_encoded_value(&mut backfill, 1, property_spill_count)?;
                        }
                        let dup = !seen.insert(key);
                        seen_fallback = Some(seen);
                        dup
                    } else {
                        prev_key = Some(key);
                        false
                    }
                } else {
                    prev_key = Some(key);
                    false
                };
                if duplicate {
                    return Err(CanonicalSegmentError::Corrupt(
                        "canonical record has a duplicate property key".to_string(),
                    ));
                }
                validate_encoded_value(cursor, 1, property_spill_count)?;
            }
        }
    }
    Ok(())
}

fn validate_encoded_value(
    cursor: &mut SliceCursor<'_>,
    depth: usize,
    property_spill_count: Option<u64>,
) -> Result<(), CanonicalSegmentError> {
    ensure_depth(depth)?;
    match cursor.read_u8()? {
        0 => Ok(()),
        1 => match cursor.read_u8()? {
            0 | 1 => Ok(()),
            value => Err(CanonicalSegmentError::Corrupt(format!(
                "invalid canonical boolean {value}"
            ))),
        },
        2 => {
            cursor.read_zigzag_i64()?;
            Ok(())
        }
        3 => {
            cursor.read_u64()?;
            Ok(())
        }
        4 => validate_encoded_string(cursor),
        5 => {
            let count = cursor.read_varint_u32()?;
            for _ in 0..count {
                validate_encoded_value(cursor, depth.saturating_add(1), property_spill_count)?;
            }
            Ok(())
        }
        6 => {
            let count = cursor.read_varint_u32()?;
            let entries_start = cursor.offset;
            let value_depth = depth.saturating_add(2);
            let mut prev_key: Option<&str> = None;
            let mut seen_fallback: Option<BTreeSet<&str>> = None;
            for entry_idx in 0..count {
                let key = read_encoded_str(cursor)?;
                let duplicate = if let Some(seen) = seen_fallback.as_mut() {
                    !seen.insert(key)
                } else if let Some(prev) = prev_key {
                    if key == prev {
                        true
                    } else if key < prev {
                        let mut seen = BTreeSet::new();
                        let mut backfill = SliceCursor::new(&cursor.bytes[entries_start..]);
                        for _ in 0..entry_idx {
                            seen.insert(read_encoded_str(&mut backfill)?);
                            validate_encoded_value(
                                &mut backfill,
                                value_depth,
                                property_spill_count,
                            )?;
                        }
                        let dup = !seen.insert(key);
                        seen_fallback = Some(seen);
                        dup
                    } else {
                        prev_key = Some(key);
                        false
                    }
                } else {
                    prev_key = Some(key);
                    false
                };
                if duplicate {
                    return Err(CanonicalSegmentError::Corrupt(
                        "canonical nested property map has duplicate keys".to_string(),
                    ));
                }
                validate_encoded_value(cursor, value_depth, property_spill_count)?;
            }
            Ok(())
        }
        7 => {
            let spill_id = cursor.read_u64()?;
            match property_spill_count {
                Some(count) if spill_id < count => {}
                Some(_) => {
                    return Err(CanonicalSegmentError::Corrupt(format!(
                        "canonical record references property spill {spill_id} outside its selected artifact"
                    )));
                }
                None => {
                    return Err(CanonicalSegmentError::Corrupt(format!(
                        "canonical record references property spill {spill_id} without a selected spill artifact"
                    )));
                }
            }
            Ok(())
        }
        8 => {
            let length = cursor.read_varint_u32()? as usize;
            cursor.read_exact(length)?;
            Ok(())
        }
        9 => {
            cursor.read_exact(16)?;
            Ok(())
        }
        10 => {
            let length = cursor.read_varint_u32()? as usize;
            hawdb_core::VectorRef::from_encoded(cursor.read_exact(length)?)
                .map(|_| ())
                .map_err(|error| CanonicalSegmentError::Corrupt(error.to_string()))
        }
        DECIMAL_VALUE_TAG => read_decimal_value(cursor).map(|_| ()),
        DATETIME_NANO_VALUE_TAG => read_datetime_nano_value(cursor).map(|_| ()),
        tag if canonical_temporal_kind(tag).is_some() => {
            read_temporal_value(cursor, canonical_temporal_kind(tag).expect("checked tag"))
                .map(|_| ())
        }
        tag => Err(CanonicalSegmentError::Corrupt(format!(
            "unknown canonical value tag {tag}"
        ))),
    }
}

/// Skips one encoded value of a record whose segment passed whole-segment
/// validation (a built point directory), by its encoded length only. Bounds
/// and tags are still checked, so inconsistent bytes fail closed instead of
/// being misread; content (UTF-8, temporal and vector payloads, spill ids)
/// was validated once for the segment.
fn skip_validated_value(
    cursor: &mut SliceCursor<'_>,
    depth: usize,
) -> Result<(), CanonicalSegmentError> {
    ensure_depth(depth)?;
    let length = match cursor.read_u8()? {
        0 => 0,
        1 => 1,
        2 => {
            cursor.skip_varint_u64()?;
            0
        }
        3 | 7 => 8,
        9 => 16,
        DECIMAL_VALUE_TAG => hawdb_core::Decimal::ENCODED_LEN,
        DATETIME_NANO_VALUE_TAG => {
            cursor.skip_varint_u64()?;
            cursor.skip_varint_u64()?;
            cursor.skip_varint_u64()?;
            0
        }
        4 | 8 | 10 => cursor.read_varint_u32()? as usize,
        5 => {
            for _ in 0..cursor.read_varint_u32()? {
                skip_validated_value(cursor, depth.saturating_add(1))?;
            }
            0
        }
        6 => {
            for _ in 0..cursor.read_varint_u32()? {
                let key_length = cursor.read_varint_u32()? as usize;
                cursor.read_exact(key_length)?;
                skip_validated_value(cursor, depth.saturating_add(2))?;
            }
            0
        }
        11 => {
            cursor.skip_varint_u64()?;
            0
        }
        14 => {
            cursor.skip_varint_u64()?;
            cursor.skip_varint_u64()?;
            0
        }
        tag => match canonical_temporal_kind(tag) {
            Some(kind) => kind.payload_len(),
            None => {
                return Err(CanonicalSegmentError::Corrupt(format!(
                    "unknown canonical value tag {tag}"
                )))
            }
        },
    };
    cursor.read_exact(length)?;
    Ok(())
}

fn validate_encoded_string(cursor: &mut SliceCursor<'_>) -> Result<(), CanonicalSegmentError> {
    let length = cursor.read_varint_u32()? as usize;
    std::str::from_utf8(cursor.read_exact(length)?).map_err(|error| {
        CanonicalSegmentError::Corrupt(format!("canonical string is not UTF-8: {error}"))
    })?;
    Ok(())
}

fn read_encoded_str<'a>(cursor: &mut SliceCursor<'a>) -> Result<&'a str, CanonicalSegmentError> {
    let length = cursor.read_varint_u32()? as usize;
    let encoded = cursor.read_exact(length)?;
    std::str::from_utf8(encoded)
        .map_err(|_| CanonicalSegmentError::Corrupt("canonical string is not UTF-8".to_string()))
}

fn canonical_error_requires_poison(error: &CanonicalSegmentError) -> bool {
    if crate::reader_failure::is_admission_or_cancellation(error) {
        return false;
    }
    match error {
        CanonicalSegmentError::Io(_)
        | CanonicalSegmentError::Read(_)
        | CanonicalSegmentError::Corrupt(_) => true,
        CanonicalSegmentError::DescriptorTree(error) => matches!(
            error,
            GraphDescriptorTreeError::Io(_)
                | GraphDescriptorTreeError::Page(GraphDescriptorPageError::Corrupt(_))
                | GraphDescriptorTreeError::Corrupt(_)
        ),
        CanonicalSegmentError::PropertySpill(_)
        | CanonicalSegmentError::UnsupportedFormat(_)
        | CanonicalSegmentError::RecordTooLarge { .. }
        | CanonicalSegmentError::SegmentTooLarge { .. }
        | CanonicalSegmentError::Source(_)
        | CanonicalSegmentError::Work(_) => false,
    }
}

fn decode_segment_records(
    bytes: &[u8],
    expected_generation: ManifestGeneration,
    descriptor: &CanonicalSegmentDescriptor,
    mut consumer: impl FnMut(u64, &[u8]) -> Result<(), CanonicalSegmentError>,
) -> Result<(), CanonicalSegmentError> {
    decode_segment_records_control(bytes, expected_generation, descriptor, |id, payload| {
        consumer(id, payload)?;
        Ok(CanonicalScanControl::Continue)
    })
    .map(|_| ())
}

/// Walks a segment's records, letting the consumer stop early.
///
/// A consumer that runs to the end also validates the segment's framing: ids
/// strictly increase, the last one matches the descriptor, and no bytes are
/// left over. Stopping early necessarily skips the part of that check it never
/// reached. Callers that answer a question — a scan that has filled its
/// limit, or a point read through the sparse directory — can afford that,
/// because the bytes arrive content-verified: `read_range` checks the segment
/// digest on every miss and `SegmentCache::insert` checks it again before
/// caching. The framing walk is
/// a second opinion about data already proven intact rather than the thing
/// standing between a bit flip and a decoded record. Callers whose purpose is
/// to validate keep using `decode_segment_records` and pay for the full walk.
fn decode_segment_records_control(
    bytes: &[u8],
    expected_generation: ManifestGeneration,
    descriptor: &CanonicalSegmentDescriptor,
    mut consumer: impl FnMut(u64, &[u8]) -> Result<CanonicalScanControl, CanonicalSegmentError>,
) -> Result<CanonicalScanControl, CanonicalSegmentError> {
    let mut framing = SegmentRecordCursor::new(bytes, expected_generation, descriptor)?;
    while let Some(frame) = framing.next(bytes, descriptor)? {
        let control = consumer(frame.id, &bytes[frame.payload_start..frame.payload_end])?;
        framing.accept(frame);
        if control == CanonicalScanControl::Stop {
            return Ok(CanonicalScanControl::Stop);
        }
    }
    Ok(CanonicalScanControl::Continue)
}

#[derive(Clone, Copy)]
struct SegmentRecordFrame {
    id: u64,
    payload_start: usize,
    payload_end: usize,
}

/// Shared framing for ordinary scans and retained checkpoint segment decoding.
#[derive(Debug)]
struct SegmentRecordCursor {
    offset: usize,
    records_end: usize,
    index: u32,
    record_count: u32,
    previous_id: Option<u64>,
}

const fn persisted_offset_index_entries(record_count: u32) -> usize {
    record_count.saturating_sub(1) as usize / SEGMENT_OFFSET_INDEX_STRIDE as usize
}

impl SegmentRecordCursor {
    fn new(
        bytes: &[u8],
        expected_generation: ManifestGeneration,
        descriptor: &CanonicalSegmentDescriptor,
    ) -> Result<Self, CanonicalSegmentError> {
        let mut cursor = SliceCursor::new(bytes);
        let magic = cursor.read_exact(8)?;
        if magic != SEGMENT_MAGIC {
            if let Some(found) = parse_canonical_u16_magic(magic, b"SKNSEG") {
                return Err(unsupported_canonical_version(found, SEGMENT_FORMAT_VERSION));
            }
            return Err(CanonicalSegmentError::Corrupt(format!(
                "canonical segment {} has an invalid header",
                descriptor.segment_id
            )));
        }
        let kind = CanonicalSegmentKind::from_tag(cursor.read_u8()?)?;
        let generation = cursor.read_u64()?;
        let segment_id = cursor.read_u64()?;
        let record_count = cursor.read_u32()?;
        if kind != descriptor.kind
            || generation != expected_generation.0
            || segment_id != descriptor.segment_id
            || record_count != descriptor.record_count
            || record_count == 0
        {
            return Err(CanonicalSegmentError::Corrupt(format!(
                "canonical segment {} metadata does not match its manifest",
                descriptor.segment_id
            )));
        }
        let index_bytes = persisted_offset_index_entries(record_count)
            .checked_mul(4)
            .ok_or_else(|| {
                CanonicalSegmentError::Corrupt(format!(
                    "canonical segment {} offset index size overflow",
                    descriptor.segment_id
                ))
            })?;
        let records_end = bytes.len().checked_sub(index_bytes).ok_or_else(|| {
            CanonicalSegmentError::Corrupt(format!(
                "canonical segment {} is shorter than its persisted offset index",
                descriptor.segment_id
            ))
        })?;
        if records_end < cursor.offset {
            return Err(CanonicalSegmentError::Corrupt(format!(
                "canonical segment {} offset index overlaps its header",
                descriptor.segment_id
            )));
        }
        Ok(Self {
            offset: cursor.offset,
            records_end,
            index: 0,
            record_count,
            previous_id: None,
        })
    }

    fn persisted_offset_entry(&self, bytes: &[u8], entry_idx: usize) -> Option<usize> {
        let base = self.records_end.checked_add(entry_idx.checked_mul(4)?)?;
        let raw = u32::from_le_bytes(bytes.get(base..base + 4)?.try_into().ok()?);
        segment_header_len().checked_add(raw as usize)
    }

    /// Seeks to the nearest persisted 64-record checkpoint at or below `id`
    /// without scanning preceding records. Caller must have checked
    /// `min_record_id <= id <= max_record_id`.
    fn seek_persisted_index(
        &mut self,
        bytes: &[u8],
        descriptor: &CanonicalSegmentDescriptor,
        id: u64,
    ) -> Result<(), CanonicalSegmentError> {
        let index_entries = persisted_offset_index_entries(self.record_count);
        if index_entries == 0 {
            return Ok(());
        }
        let corrupt = || {
            CanonicalSegmentError::Corrupt(format!(
                "canonical segment {} persisted offset index is malformed",
                descriptor.segment_id
            ))
        };
        let bucket_id = |bucket: usize| -> Result<(usize, u64), CanonicalSegmentError> {
            let offset = if bucket == 0 {
                segment_header_len()
            } else {
                self.persisted_offset_entry(bytes, bucket - 1)
                    .ok_or_else(corrupt)?
            };
            if offset < segment_header_len() || offset >= self.records_end {
                return Err(corrupt());
            }
            let mut probe = SliceCursor {
                bytes: &bytes[..self.records_end],
                offset,
            };
            let first_id = probe.read_varint_u64()?;
            Ok((offset, first_id))
        };
        let is_dense = descriptor
            .max_record_id
            .checked_sub(descriptor.min_record_id)
            .and_then(|span| span.checked_add(1))
            == Some(u64::from(descriptor.record_count));
        let (bucket, offset, first_id) = if is_dense {
            let ordinal = id
                .checked_sub(descriptor.min_record_id)
                .ok_or_else(corrupt)?;
            let bucket = usize::try_from(ordinal / u64::from(SEGMENT_OFFSET_INDEX_STRIDE))
                .map_err(|_| corrupt())?;
            if bucket > index_entries {
                return Err(corrupt());
            }
            let (offset, first_id) = bucket_id(bucket)?;
            let expected = descriptor
                .min_record_id
                .checked_add((bucket as u64) * u64::from(SEGMENT_OFFSET_INDEX_STRIDE))
                .ok_or_else(corrupt)?;
            if first_id != expected {
                return Err(corrupt());
            }
            (bucket, offset, first_id)
        } else {
            let mut lo = 0usize;
            let mut hi = index_entries + 1;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let (_, mid_id) = bucket_id(mid)?;
                if mid_id <= id {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let bucket = lo.checked_sub(1).ok_or_else(corrupt)?;
            let (offset, first_id) = bucket_id(bucket)?;
            (bucket, offset, first_id)
        };
        let _ = first_id;
        self.offset = offset;
        self.index = (bucket as u32)
            .checked_mul(SEGMENT_OFFSET_INDEX_STRIDE)
            .ok_or_else(corrupt)?;
        self.previous_id = None;
        Ok(())
    }

    #[inline(always)]
    fn next(
        &self,
        bytes: &[u8],
        descriptor: &CanonicalSegmentDescriptor,
    ) -> Result<Option<SegmentRecordFrame>, CanonicalSegmentError> {
        if self.index < self.record_count
            && !self.index.is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE)
            && let Some(previous) = self.previous_id
        {
            let slice = &bytes[..self.records_end];
            let mut cursor = SliceCursor {
                bytes: slice,
                offset: self.offset,
            };
            let delta = cursor.read_varint_u64()?;
            if delta == 0 {
                return Self::corrupt_not_increasing(descriptor.segment_id);
            }
            let Some(id) = previous.checked_add(delta) else {
                return Self::corrupt_delta_overflow(descriptor.segment_id);
            };
            let payload_len = cursor.read_varint_u32()? as usize;
            let payload_start = cursor.offset;
            let Some(payload_end) = payload_start.checked_add(payload_len) else {
                return Self::corrupt_truncated();
            };
            if payload_end > slice.len() {
                return Self::corrupt_truncated();
            }
            return Ok(Some(SegmentRecordFrame {
                id,
                payload_start,
                payload_end,
            }));
        }
        self.next_slow(bytes, descriptor)
    }

    #[cold]
    #[inline(never)]
    fn corrupt_not_increasing(
        segment_id: u64,
    ) -> Result<Option<SegmentRecordFrame>, CanonicalSegmentError> {
        Err(CanonicalSegmentError::Corrupt(format!(
            "canonical segment {segment_id} record ids are not strictly increasing",
        )))
    }

    #[cold]
    #[inline(never)]
    fn corrupt_delta_overflow(
        segment_id: u64,
    ) -> Result<Option<SegmentRecordFrame>, CanonicalSegmentError> {
        Err(CanonicalSegmentError::Corrupt(format!(
            "canonical segment {segment_id} record id delta overflow",
        )))
    }

    #[cold]
    #[inline(never)]
    fn corrupt_truncated() -> Result<Option<SegmentRecordFrame>, CanonicalSegmentError> {
        Err(CanonicalSegmentError::Corrupt(
            "canonical record is truncated".to_string(),
        ))
    }

    #[cold]
    #[inline(never)]
    fn next_slow(
        &self,
        bytes: &[u8],
        descriptor: &CanonicalSegmentDescriptor,
    ) -> Result<Option<SegmentRecordFrame>, CanonicalSegmentError> {
        if self.index == self.record_count {
            if self.offset != self.records_end
                || self.previous_id.is_none()
                || self.previous_id != Some(descriptor.max_record_id)
            {
                return Err(CanonicalSegmentError::Corrupt(format!(
                    "canonical segment {} payload bounds are inconsistent",
                    descriptor.segment_id,
                )));
            }
            return Ok(None);
        }
        if self.index > 0 && self.index.is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE) {
            let entry_idx = (self.index / SEGMENT_OFFSET_INDEX_STRIDE) as usize - 1;
            let expected_offset =
                self.persisted_offset_entry(bytes, entry_idx)
                    .ok_or_else(|| {
                        CanonicalSegmentError::Corrupt(format!(
                            "canonical segment {} persisted offset index is truncated",
                            descriptor.segment_id,
                        ))
                    })?;
            if expected_offset != self.offset {
                return Err(CanonicalSegmentError::Corrupt(format!(
                    "canonical segment {} persisted offset index disagrees with frame offset",
                    descriptor.segment_id,
                )));
            }
        }
        let mut cursor = SliceCursor {
            bytes: &bytes[..self.records_end],
            offset: self.offset,
        };
        let raw_id = cursor.read_varint_u64()?;
        let id = if self.index.is_multiple_of(SEGMENT_OFFSET_INDEX_STRIDE) {
            if self.previous_id.is_some_and(|previous| raw_id <= previous) {
                return Err(CanonicalSegmentError::Corrupt(format!(
                    "canonical segment {} record ids are not strictly increasing",
                    descriptor.segment_id,
                )));
            }
            raw_id
        } else {
            let previous = self.previous_id.ok_or_else(|| {
                CanonicalSegmentError::Corrupt(format!(
                    "canonical segment {} delta frame missing preceding id",
                    descriptor.segment_id,
                ))
            })?;
            if raw_id == 0 {
                return Err(CanonicalSegmentError::Corrupt(format!(
                    "canonical segment {} record ids are not strictly increasing",
                    descriptor.segment_id,
                )));
            }
            previous.checked_add(raw_id).ok_or_else(|| {
                CanonicalSegmentError::Corrupt(format!(
                    "canonical segment {} record id delta overflow",
                    descriptor.segment_id,
                ))
            })?
        };
        let payload_len = cursor.read_varint_u32()? as usize;
        let payload_start = cursor.offset;
        cursor.read_exact(payload_len)?;
        Ok(Some(SegmentRecordFrame {
            id,
            payload_start,
            payload_end: cursor.offset,
        }))
    }

    #[inline(always)]
    fn accept(&mut self, frame: SegmentRecordFrame) {
        self.offset = frame.payload_end;
        self.previous_id = Some(frame.id);
        self.index += 1;
    }
}

/// Fuzzing entry point for raw canonical segment bytes (header + compact frames
/// + persisted offset index + inline record payload validation). Must return
/// `Err` on malformed input and never panic or read out of bounds.
#[doc(hidden)]
pub fn decode_canonical_segment_for_fuzz(
    bytes: &[u8],
    property_keys: Option<&[String]>,
) -> Result<u64, CanonicalSegmentError> {
    let mut cursor = SliceCursor::new(bytes);
    let magic = cursor.read_exact(8)?;
    if magic != SEGMENT_MAGIC {
        if let Some(found) = parse_canonical_u16_magic(magic, b"SKNSEG") {
            return Err(unsupported_canonical_version(found, SEGMENT_FORMAT_VERSION));
        }
        return Err(CanonicalSegmentError::Corrupt(
            "canonical segment has an invalid header".to_string(),
        ));
    }
    let kind = CanonicalSegmentKind::from_tag(cursor.read_u8()?)?;
    let _generation = cursor.read_u64()?;
    let _segment_id = cursor.read_u64()?;
    let record_count = cursor.read_u32()?;
    if record_count == 0 {
        return Err(CanonicalSegmentError::Corrupt(
            "canonical segment has zero records".to_string(),
        ));
    }
    let index_bytes = persisted_offset_index_entries(record_count)
        .checked_mul(4)
        .ok_or_else(|| {
            CanonicalSegmentError::Corrupt("canonical segment offset index overflow".to_string())
        })?;
    let records_end = bytes.len().checked_sub(index_bytes).ok_or_else(|| {
        CanonicalSegmentError::Corrupt(
            "canonical segment shorter than persisted offset index".to_string(),
        )
    })?;
    if records_end < cursor.offset {
        return Err(CanonicalSegmentError::Corrupt(
            "canonical segment offset index overlaps header".to_string(),
        ));
    }
    let mut frame_cursor = SegmentRecordCursor {
        offset: cursor.offset,
        records_end,
        index: 0,
        record_count,
        previous_id: None,
    };
    let dummy_descriptor = CanonicalSegmentDescriptor {
        segment_id: 1,
        kind,
        offset: 0,
        length: NonZeroU64::new(bytes.len() as u64).unwrap(),
        content_digest: ContentDigest(0),
        min_record_id: 0,
        max_record_id: u64::MAX,
        record_count,
        source_endpoint_bloom: CanonicalEndpointBloom::default(),
        target_endpoint_bloom: CanonicalEndpointBloom::default(),
        node_property_bloom: CanonicalEndpointBloom::default(),
        node_label_bloom: CanonicalEndpointBloom::default(),
    };
    let mut decoded = 0u64;
    while frame_cursor.index < frame_cursor.record_count {
        let frame = frame_cursor
            .next(bytes, &dummy_descriptor)?
            .expect("index < record_count");
        validate_canonical_record_payload(
            kind,
            &bytes[frame.payload_start..frame.payload_end],
            property_keys,
            None,
        )?;
        frame_cursor.accept(frame);
        decoded += 1;
    }
    if frame_cursor.offset != frame_cursor.records_end {
        return Err(CanonicalSegmentError::Corrupt(
            "canonical segment has trailing bytes before offset index".to_string(),
        ));
    }
    Ok(decoded)
}

/// Interns each distinct top-level record property key into a `u32` id in
/// first-seen order. Nodes and relationships share one dictionary per
/// artifact; the manifest publishes the resulting key table.
#[derive(Default)]
struct PropertyKeyDictionary {
    ids: BTreeMap<String, u32>,
    keys: Vec<String>,
    checkpoint: Option<checkpoint_writer::Dictionary>,
}

impl PropertyKeyDictionary {
    fn checkpoint_work(&self) -> Option<&CheckpointWorkContext> {
        self.checkpoint
            .as_ref()
            .map(checkpoint_writer::Dictionary::work_context)
    }

    fn with_work_context(work: CheckpointWorkContext) -> Self {
        Self {
            checkpoint: Some(checkpoint_writer::Dictionary::new(work)),
            ..Self::default()
        }
    }

    fn intern(&mut self, key: &str) -> Result<u32, CanonicalSegmentError> {
        if let Some(checkpoint) = &mut self.checkpoint {
            return checkpoint.intern(key);
        }
        if let Some(id) = self.ids.get(key) {
            return Ok(*id);
        }
        let id = u32_len(self.keys.len(), "canonical property key table")?;
        self.ids.insert(key.to_string(), id);
        self.keys.push(key.to_string());
        Ok(id)
    }

    fn into_keys(self) -> checkpoint_writer::Keys {
        match self.checkpoint {
            Some(checkpoint) => checkpoint.into_keys(),
            None => checkpoint_writer::Keys {
                values: self.keys,
                memory: crate::background::CheckpointAllocationOwner::default(),
            },
        }
    }
}

fn encode_node_with_property_spills(
    node: &NodeRecord,
    property_spills: Option<&mut PropertySpillWriter>,
    property_keys: Option<&mut PropertyKeyDictionary>,
) -> Result<Vec<u8>, CanonicalSegmentError> {
    let mut bytes = Vec::new();
    encode_varint_u32(u32_len(node.labels.len(), "node labels")?, &mut bytes);
    for label in &node.labels {
        encode_varint_u32(label.0, &mut bytes);
    }
    encode_properties_with_property_spills(
        &node.properties,
        &mut bytes,
        property_spills,
        property_keys,
    )?;
    Ok(bytes)
}

fn decode_node_with_property_spills(
    id: u64,
    payload: &[u8],
    property_spills: Option<&PropertySpillReader>,
    property_keys: Option<&[String]>,
) -> Result<NodeRecord, CanonicalSegmentError> {
    record_decode::node(
        id,
        payload,
        property_spills,
        property_keys,
        &record_decode::OrdinaryDecoder,
    )
}

/// Deferred canonical node input. Selected values remain encoded until the
/// caller has resolved visibility and admitted the owned record allocation.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct CanonicalNodeInput<'a> {
    id: NodeId,
    payload: &'a [u8],
    property_keys: Option<&'a [String]>,
    property_spills: Option<&'a PropertySpillReader>,
    // Every record of the payload's segment passed validation when its point
    // directory was built, so unselected values may be skipped by length.
    values_validated: bool,
}

// The selected labels are sorted. Read the complete extent even after a match
// so truncated trailing labels remain a corruption error.
fn node_payload_has_any_label(
    payload: &[u8],
    labels: &[LabelId],
) -> Result<bool, CanonicalSegmentError> {
    let mut cursor = SliceCursor::new(payload);
    let count = cursor.read_varint_u32()?;
    let mut matches = false;
    for _ in 0..count {
        matches |= labels
            .binary_search(&LabelId(cursor.read_varint_u32()?))
            .is_ok();
    }
    Ok(matches)
}

struct NodePropertyFilter<'a> {
    label_id: LabelId,
    property: &'a str,
    target_key_id: Option<Option<u32>>,
    value: &'a Value,
    encoded: &'a [u8],
    needs_decoded_eq: bool,
    property_spills: Option<&'a PropertySpillReader>,
    property_keys: Option<&'a [String]>,
}

// Pre-filter a canonical node payload for `(label_id, property == value)`
// without allocating a `NodeRecord` on non-matching records (#2161). Always
// drains labels, validates every property value (preserving spill/UTF-8/depth
// corruption checks), and checks duplicate keys via a zero-alloc monotonic
// fast path before falling back to `BTreeSet`.
fn node_payload_matches_property(
    payload: &[u8],
    filter: &NodePropertyFilter<'_>,
) -> Result<bool, CanonicalSegmentError> {
    let NodePropertyFilter {
        label_id,
        property: target_property,
        target_key_id,
        value: target_value,
        encoded: target_encoded,
        needs_decoded_eq,
        property_spills,
        property_keys,
    } = *filter;
    let mut cursor = SliceCursor::new(payload);
    let label_count = cursor.read_varint_u32()?;
    let mut has_label = false;
    for _ in 0..label_count {
        if LabelId(cursor.read_varint_u32()?) == label_id {
            has_label = true;
        }
    }
    let prop_count = cursor.read_varint_u32()? as usize;
    let props_start = cursor.offset;
    let spill_count = property_spills.map(|reader| reader.manifest().value_count);
    let mut matched = false;
    if let Some(keys) = property_keys {
        let wanted_key_id = target_key_id.flatten();
        let mut prev_key_id: Option<u32> = None;
        let mut seen_fallback: Option<BTreeSet<u32>> = None;
        for prop_idx in 0..prop_count {
            let key_id = cursor.read_varint_u32()?;
            if (key_id as usize) >= keys.len() {
                return Err(CanonicalSegmentError::Corrupt(format!(
                    "canonical record references unknown property key id {key_id}"
                )));
            }
            if let Some(seen) = seen_fallback.as_mut() {
                if !seen.insert(key_id) {
                    return Err(CanonicalSegmentError::Corrupt(format!(
                        "canonical property map has duplicate key id {key_id}"
                    )));
                }
            } else if let Some(prev) = prev_key_id {
                if key_id == prev {
                    return Err(CanonicalSegmentError::Corrupt(format!(
                        "canonical property map has duplicate key id {key_id}"
                    )));
                } else if key_id < prev {
                    let mut seen = BTreeSet::new();
                    let mut backfill = SliceCursor::new(&payload[props_start..]);
                    for _ in 0..prop_idx {
                        let prior_id = backfill.read_varint_u32()?;
                        seen.insert(prior_id);
                        validate_encoded_value(&mut backfill, 1, spill_count)?;
                    }
                    if !seen.insert(key_id) {
                        return Err(CanonicalSegmentError::Corrupt(format!(
                            "canonical property map has duplicate key id {key_id}"
                        )));
                    }
                    seen_fallback = Some(seen);
                } else {
                    prev_key_id = Some(key_id);
                }
            } else {
                prev_key_id = Some(key_id);
            }
            let value_start = cursor.offset;
            validate_encoded_value(&mut cursor, 1, spill_count)?;
            if has_label && wanted_key_id == Some(key_id) {
                let raw = &payload[value_start..cursor.offset];
                matched = if needs_decoded_eq || raw.first() == Some(&7) {
                    let mut value_cursor = SliceCursor::new(raw);
                    decode_value_with_property_spills(&mut value_cursor, 1, property_spills)?
                        == *target_value
                } else {
                    raw == target_encoded
                };
            }
        }
    } else {
        let mut prev_key: Option<&str> = None;
        let mut seen_fallback: Option<BTreeSet<&str>> = None;
        for prop_idx in 0..prop_count {
            let length = cursor.read_varint_u32()? as usize;
            let key = std::str::from_utf8(cursor.read_exact(length)?).map_err(|_| {
                CanonicalSegmentError::Corrupt(
                    "invalid UTF-8 property key in canonical record".to_string(),
                )
            })?;
            if let Some(seen) = seen_fallback.as_mut() {
                if !seen.insert(key) {
                    return Err(CanonicalSegmentError::Corrupt(
                        "canonical property map has duplicate keys".to_string(),
                    ));
                }
            } else if let Some(prev) = prev_key {
                if key == prev {
                    return Err(CanonicalSegmentError::Corrupt(
                        "canonical property map has duplicate keys".to_string(),
                    ));
                } else if key < prev {
                    let mut seen = BTreeSet::new();
                    let mut backfill = SliceCursor::new(&payload[props_start..]);
                    for _ in 0..prop_idx {
                        let prior_len = backfill.read_varint_u32()? as usize;
                        let prior_key = std::str::from_utf8(backfill.read_exact(prior_len)?)
                            .map_err(|_| {
                                CanonicalSegmentError::Corrupt(
                                    "invalid UTF-8 property key in canonical record".to_string(),
                                )
                            })?;
                        seen.insert(prior_key);
                        validate_encoded_value(&mut backfill, 1, spill_count)?;
                    }
                    if !seen.insert(key) {
                        return Err(CanonicalSegmentError::Corrupt(
                            "canonical property map has duplicate keys".to_string(),
                        ));
                    }
                    seen_fallback = Some(seen);
                } else {
                    prev_key = Some(key);
                }
            } else {
                prev_key = Some(key);
            }
            let value_start = cursor.offset;
            validate_encoded_value(&mut cursor, 1, spill_count)?;
            if has_label && key == target_property {
                let raw = &payload[value_start..cursor.offset];
                matched = if needs_decoded_eq || raw.first() == Some(&7) {
                    let mut value_cursor = SliceCursor::new(raw);
                    decode_value_with_property_spills(&mut value_cursor, 1, property_spills)?
                        == *target_value
                } else {
                    raw == target_encoded
                };
            }
        }
    }
    if !cursor.is_empty() {
        return Err(CanonicalSegmentError::Corrupt(
            "canonical node record has trailing bytes".to_string(),
        ));
    }
    Ok(has_label && matched)
}

impl CanonicalNodeInput<'_> {
    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn has_label(&self, label: LabelId) -> Result<bool, CanonicalSegmentError> {
        node_payload_has_any_label(self.payload, std::slice::from_ref(&label))
    }

    pub(crate) fn matches_any_label(
        &self,
        labels: &[LabelId],
    ) -> Result<bool, CanonicalSegmentError> {
        for &label in labels {
            if self.has_label(label)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn decode_selected<P>(
        self,
        required_properties: &BTreeSet<String>,
        admit: impl FnOnce(usize) -> Result<P, CanonicalSegmentError>,
    ) -> Result<(ProjectedNodeRecord, P), CanonicalSegmentError> {
        self.decode_selection(Some(required_properties), admit)
    }

    pub(crate) fn decode_selection<P>(
        self,
        required_properties: Option<&BTreeSet<String>>,
        admit: impl FnOnce(usize) -> Result<P, CanonicalSegmentError>,
    ) -> Result<(ProjectedNodeRecord, P), CanonicalSegmentError> {
        if let Some(required) = required_properties
            && self.values_validated
            && let Some(selection) = SelectedNodeValues::locate(
                self.payload,
                self.property_keys,
                self.property_spills,
                required,
            )?
        {
            let allocation = admit(selection.allocation_bytes)?;
            return selection
                .decode(self.id, self.payload, self.property_spills)
                .map(|node| (node, allocation));
        }
        let bytes = node_payload_allocation_bytes(
            self.payload,
            self.property_keys,
            self.property_spills,
            required_properties,
            self.values_validated,
        )?;
        let allocation = admit(bytes)?;
        let node = match required_properties {
            Some(required) => decode_projected_node_with_property_spills(
                self.id.0,
                self.payload,
                self.property_spills,
                self.property_keys,
                required,
                self.values_validated,
            )?,
            None => {
                let node = decode_node_with_property_spills(
                    self.id.0,
                    self.payload,
                    self.property_spills,
                    self.property_keys,
                )?;
                ProjectedNodeRecord {
                    id: node.id,
                    labels: node.labels,
                    properties: node.properties,
                }
            }
        };
        Ok((node, allocation))
    }
}

/// Most selected values a projected read locates in one walk; larger
/// selections take the two-walk path.
const LOCATED_SELECTION_CAPACITY: usize = 8;

/// The selected values of one validated node payload, located by a single
/// walk that also sizes them exactly as [`node_payload_allocation_bytes`]
/// does. Decoding then reads only the located values instead of walking
/// (and matching the key of) every property again.
struct SelectedNodeValues<'k> {
    allocation_bytes: usize,
    label_count: usize,
    /// Key and value offset of each selected property, in payload order.
    values: [(&'k str, usize); LOCATED_SELECTION_CAPACITY],
    selected: usize,
}

impl<'k> SelectedNodeValues<'k> {
    /// `None` when more than [`LOCATED_SELECTION_CAPACITY`] properties are
    /// selected. Only for payloads whose segment validated every record, as
    /// unselected values are skipped by their encoded length.
    fn locate(
        payload: &'k [u8],
        property_keys: Option<&'k [String]>,
        property_spills: Option<&PropertySpillReader>,
        required: &BTreeSet<String>,
    ) -> Result<Option<Self>, CanonicalSegmentError> {
        let mut cursor = SliceCursor::new(payload);
        let label_count = cursor.read_varint_u32()? as usize;
        for _ in 0..label_count {
            cursor.read_varint_u32()?;
        }
        let mut values = [("", 0); LOCATED_SELECTION_CAPACITY];
        let mut selected = 0usize;
        let mut bytes = 0usize;
        if !required.is_empty() {
            let mut stopped_early = false;
            for _ in 0..cursor.read_varint_u32()? {
                let key = match property_keys {
                    Some(keys) => keys
                        .get(cursor.read_varint_u32()? as usize)
                        .ok_or_else(|| {
                            CanonicalSegmentError::Corrupt(
                                "unknown property key in allocation preflight".into(),
                            )
                        })?
                        .as_str(),
                    None => {
                        let length = cursor.read_varint_u32()? as usize;
                        std::str::from_utf8(cursor.read_exact(length)?).map_err(|_| {
                            CanonicalSegmentError::Corrupt(
                                "invalid UTF-8 property key in allocation preflight".into(),
                            )
                        })?
                    }
                };
                if required.contains(key) {
                    let Some(slot) = values.get_mut(selected) else {
                        return Ok(None);
                    };
                    *slot = (key, cursor.offset);
                    selected += 1;
                    bytes = bytes.saturating_add(key.len()).saturating_add(
                        encoded_value_allocation_bytes(&mut cursor, 1, property_spills)?,
                    );
                    if selected == required.len() {
                        stopped_early = true;
                        break;
                    }
                } else {
                    skip_validated_value(&mut cursor, 1)?;
                }
            }
            if !stopped_early && !cursor.is_empty() {
                return Err(CanonicalSegmentError::Corrupt(
                    "record allocation preflight has trailing bytes".into(),
                ));
            }
        }
        let allocation_bytes = std::mem::size_of::<ProjectedNodeRecord>()
            .saturating_add(label_count.saturating_mul(128))
            .saturating_add(bytes.saturating_add(
                hawdb_core::ids::property_container_allocation_bytes(selected),
            ));
        Ok(Some(Self {
            allocation_bytes,
            label_count,
            values,
            selected,
        }))
    }

    /// Call only after admission of `allocation_bytes`.
    fn decode(
        &self,
        id: NodeId,
        payload: &[u8],
        property_spills: Option<&PropertySpillReader>,
    ) -> Result<ProjectedNodeRecord, CanonicalSegmentError> {
        let mut cursor = SliceCursor::new(payload);
        cursor.read_varint_u32()?;
        let mut labels = BTreeSet::new();
        for _ in 0..self.label_count {
            labels.insert(LabelId(cursor.read_varint_u32()?));
        }
        let mut properties = BTreeMap::new();
        for &(key, offset) in &self.values[..self.selected] {
            cursor.offset = offset;
            // A validated record holds each key once, so this never replaces.
            properties.insert(
                key.to_string(),
                decode_value_with_property_spills(&mut cursor, 1, property_spills)?,
            );
        }
        Ok(ProjectedNodeRecord {
            id,
            labels,
            properties,
        })
    }
}

fn node_payload_allocation_bytes(
    payload: &[u8],
    property_keys: Option<&[String]>,
    property_spills: Option<&PropertySpillReader>,
    required_properties: Option<&BTreeSet<String>>,
    values_validated: bool,
) -> Result<usize, CanonicalSegmentError> {
    let mut cursor = SliceCursor::new(payload);
    let labels = cursor.read_varint_u32()? as usize;
    for _ in 0..labels {
        cursor.read_varint_u32()?;
    }
    let bytes =
        std::mem::size_of::<ProjectedNodeRecord>().saturating_add(labels.saturating_mul(128));
    record_properties_allocation_bytes(
        &mut cursor,
        property_keys,
        property_spills,
        required_properties,
        values_validated,
    )
    .map(|properties| bytes.saturating_add(properties))
}

pub(crate) struct CanonicalRelationshipInput<'a> {
    pub(crate) id: RelId,
    pub(crate) layout: CanonicalRelationshipLayout,
    payload: &'a [u8],
    property_keys: Option<&'a [String]>,
    property_spills: Option<&'a PropertySpillReader>,
}

impl CanonicalRelationshipInput<'_> {
    /// Call only after admission of `layout.allocation_bytes`.
    pub(crate) fn decode(self) -> Result<RelRecord, CanonicalSegmentError> {
        decode_relationship_with_property_spills(
            self.id.0,
            self.payload,
            self.property_spills,
            self.property_keys,
        )
    }
    /// Call only after admission of `layout.allocation_bytes` for the same
    /// `required_properties`. Unrequested property values are validated and skipped.
    pub(crate) fn decode_projected(
        self,
        required_properties: &BTreeSet<String>,
    ) -> Result<RelRecord, CanonicalSegmentError> {
        let mut cursor = SliceCursor::new(self.payload);
        let source = NodeId(cursor.read_varint_u64()?);
        let target = NodeId(cursor.read_varint_u64()?);
        let rel_type = RelTypeId(cursor.read_varint_u32()?);
        let properties = decode_projected_record_properties(
            &mut cursor,
            self.property_spills,
            self.property_keys,
            required_properties,
            false,
        )?;
        if !cursor.is_empty() {
            return Err(CanonicalSegmentError::Corrupt(
                "projected relationship record has trailing bytes".to_string(),
            ));
        }
        Ok(RelRecord {
            id: self.id,
            source,
            target,
            rel_type,
            properties,
        })
    }
}

pub(crate) struct CanonicalRelationshipLayout {
    pub(crate) source: NodeId,
    pub(crate) target: NodeId,
    pub(crate) rel_type: RelTypeId,
    pub(crate) allocation_bytes: usize,
}

/// Parse and validate the entire relationship while leaving every value borrowed.
pub(crate) fn relationship_payload_layout(
    payload: &[u8],
    property_keys: Option<&[String]>,
    property_spills: Option<&PropertySpillReader>,
) -> Result<CanonicalRelationshipLayout, CanonicalSegmentError> {
    selected_relationship_payload_layout(payload, property_keys, property_spills, None)
}

/// [`relationship_payload_layout`] whose allocation bound covers only
/// `required_properties` when they are given.
fn selected_relationship_payload_layout(
    payload: &[u8],
    property_keys: Option<&[String]>,
    property_spills: Option<&PropertySpillReader>,
    required_properties: Option<&BTreeSet<String>>,
) -> Result<CanonicalRelationshipLayout, CanonicalSegmentError> {
    let mut cursor = SliceCursor::new(payload);
    let source = NodeId(cursor.read_varint_u64()?);
    let target = NodeId(cursor.read_varint_u64()?);
    let rel_type = RelTypeId(cursor.read_varint_u32()?);
    let properties = record_properties_allocation_bytes(
        &mut cursor,
        property_keys,
        property_spills,
        required_properties,
        false,
    )?;
    Ok(CanonicalRelationshipLayout {
        source,
        target,
        rel_type,
        allocation_bytes: std::mem::size_of::<RelRecord>().saturating_add(properties),
    })
}

/// `values_validated` (see [`CanonicalNodeInput`]) skips unselected values by
/// their encoded length; otherwise they are validated without being owned.
fn record_properties_allocation_bytes(
    cursor: &mut SliceCursor<'_>,
    property_keys: Option<&[String]>,
    property_spills: Option<&PropertySpillReader>,
    required_properties: Option<&BTreeSet<String>>,
    values_validated: bool,
) -> Result<usize, CanonicalSegmentError> {
    let mut bytes = 0usize;
    let mut selected = 0usize;
    if values_validated && required_properties.is_some_and(BTreeSet::is_empty) {
        return Ok(hawdb_core::ids::property_container_allocation_bytes(0));
    }
    let mut stopped_early = false;
    for _ in 0..cursor.read_varint_u32()? {
        let key = if let Some(keys) = property_keys {
            keys.get(cursor.read_varint_u32()? as usize)
                .ok_or_else(|| {
                    CanonicalSegmentError::Corrupt(
                        "unknown property key in allocation preflight".into(),
                    )
                })?
                .as_str()
        } else {
            let length = cursor.read_varint_u32()? as usize;
            std::str::from_utf8(cursor.read_exact(length)?).map_err(|_| {
                CanonicalSegmentError::Corrupt(
                    "invalid UTF-8 property key in allocation preflight".into(),
                )
            })?
        };
        if required_properties.is_none_or(|required| required.contains(key)) {
            selected = selected.saturating_add(1);
            bytes = bytes
                .saturating_add(key.len())
                .saturating_add(encoded_value_allocation_bytes(cursor, 1, property_spills)?);
            if values_validated && required_properties.is_some_and(|req| selected == req.len()) {
                stopped_early = true;
                break;
            }
        } else if values_validated {
            skip_validated_value(cursor, 1)?;
        } else {
            validate_encoded_value(
                cursor,
                1,
                property_spills.map(|reader| reader.manifest().value_count),
            )?;
        }
    }
    if !stopped_early && !cursor.is_empty() {
        return Err(CanonicalSegmentError::Corrupt(
            "record allocation preflight has trailing bytes".into(),
        ));
    }
    Ok(
        bytes.saturating_add(hawdb_core::ids::property_container_allocation_bytes(
            selected,
        )),
    )
}

fn decode_projected_node_with_property_spills(
    id: u64,
    payload: &[u8],
    property_spills: Option<&PropertySpillReader>,
    property_keys: Option<&[String]>,
    required_properties: &BTreeSet<String>,
    values_validated: bool,
) -> Result<ProjectedNodeRecord, CanonicalSegmentError> {
    let mut cursor = SliceCursor::new(payload);
    let label_count = cursor.read_varint_u32()? as usize;
    let mut labels = BTreeSet::new();
    for _ in 0..label_count {
        labels.insert(LabelId(cursor.read_varint_u32()?));
    }
    let (properties, stopped_early) = decode_projected_record_properties_inner(
        &mut cursor,
        property_spills,
        property_keys,
        required_properties,
        values_validated,
    )?;
    if !stopped_early && !cursor.is_empty() {
        return Err(CanonicalSegmentError::Corrupt(
            "projected node record has trailing bytes".to_string(),
        ));
    }
    Ok(ProjectedNodeRecord {
        id: NodeId(id),
        labels,
        properties,
    })
}

pub(crate) fn encode_relationship(
    relationship: &RelRecord,
) -> Result<Vec<u8>, CanonicalSegmentError> {
    encode_relationship_with_property_spills(relationship, None, None)
}

fn encode_relationship_with_property_spills(
    relationship: &RelRecord,
    property_spills: Option<&mut PropertySpillWriter>,
    property_keys: Option<&mut PropertyKeyDictionary>,
) -> Result<Vec<u8>, CanonicalSegmentError> {
    let mut bytes = Vec::new();
    encode_varint_u64(relationship.source.0, &mut bytes);
    encode_varint_u64(relationship.target.0, &mut bytes);
    encode_varint_u32(relationship.rel_type.0, &mut bytes);
    encode_properties_with_property_spills(
        &relationship.properties,
        &mut bytes,
        property_spills,
        property_keys,
    )?;
    Ok(bytes)
}

pub(crate) fn decode_relationship(
    id: u64,
    payload: &[u8],
) -> Result<RelRecord, CanonicalSegmentError> {
    decode_relationship_with_property_spills(id, payload, None, None)
}

/// Encode one canonical node for a checkpoint block payload with values inline.
pub(crate) fn encode_node_payload_for_block(
    node: &NodeRecord,
) -> Result<Vec<u8>, CanonicalSegmentError> {
    encode_node_with_property_spills(node, None, None)
}

/// Exact inline payload length without allocating a value-sized encoding.
/// Every property/value visit uses the caller's checkpoint admission context.
pub(crate) fn block_node_payload_len(
    node: &NodeRecord,
    work: &CheckpointWorkContext,
) -> Result<u64, CanonicalSegmentError> {
    let unit = work.start_unit()?;
    let label_count = u32_len(node.labels.len(), "node labels")?;
    let mut prefix = varint_u32_len(label_count) as u64;
    for label in &node.labels {
        prefix = prefix.saturating_add(varint_u32_len(label.0) as u64);
    }
    unit.finish();
    Ok(prefix.saturating_add(block_properties_payload_len(&node.properties, work)?))
}

pub(crate) fn block_relationship_payload_len(
    relationship: &RelRecord,
    work: &CheckpointWorkContext,
) -> Result<u64, CanonicalSegmentError> {
    let prefix = (varint_u64_len(relationship.source.0)
        + varint_u64_len(relationship.target.0)
        + varint_u32_len(relationship.rel_type.0)) as u64;
    Ok(prefix.saturating_add(block_properties_payload_len(
        &relationship.properties,
        work,
    )?))
}

fn block_properties_payload_len(
    properties: &BTreeMap<String, Value>,
    work: &CheckpointWorkContext,
) -> Result<u64, CanonicalSegmentError> {
    let unit = work.start_unit()?;
    let count = u32_len(properties.len(), "property map")?;
    unit.finish();
    let mut length = varint_u32_len(count) as u64;
    for (key, value) in properties {
        let unit = work.start_unit()?;
        let key_len = u32_len(key.len(), "string")?;
        unit.finish();
        length = length
            .saturating_add(varint_u32_len(key_len) as u64 + key.len() as u64)
            .saturating_add(encoded_value_len_with_work(value, 1, Some(work))?);
    }
    Ok(length)
}

/// Decode one canonical node from a checkpoint block payload with inline values.
pub(crate) fn decode_node_payload_from_block(
    id: u64,
    payload: &[u8],
) -> Result<NodeRecord, CanonicalSegmentError> {
    decode_node_with_property_spills(id, payload, None, None)
}

/// Encode one canonical relationship for a checkpoint block payload with values
/// inline.
pub(crate) fn encode_relationship_payload_for_block(
    relationship: &RelRecord,
) -> Result<Vec<u8>, CanonicalSegmentError> {
    encode_relationship(relationship)
}

/// Decode one canonical relationship from a checkpoint block payload with
/// inline values.
pub(crate) fn decode_relationship_payload_from_block(
    id: u64,
    payload: &[u8],
) -> Result<RelRecord, CanonicalSegmentError> {
    decode_relationship(id, payload)
}

fn decode_relationship_with_property_spills(
    id: u64,
    payload: &[u8],
    property_spills: Option<&PropertySpillReader>,
    property_keys: Option<&[String]>,
) -> Result<RelRecord, CanonicalSegmentError> {
    record_decode::relationship(
        id,
        payload,
        property_spills,
        property_keys,
        &record_decode::OrdinaryDecoder,
    )
}

fn encode_properties(
    properties: &BTreeMap<String, Value>,
    output: &mut Vec<u8>,
    depth: usize,
) -> Result<(), CanonicalSegmentError> {
    encode_varint_u32(u32_len(properties.len(), "property map")?, output);
    for (key, value) in properties {
        encode_string(key, output)?;
        encode_value(value, output, depth.saturating_add(1))?;
    }
    Ok(())
}

fn encode_properties_with_property_spills(
    properties: &BTreeMap<String, Value>,
    output: &mut Vec<u8>,
    mut property_spills: Option<&mut PropertySpillWriter>,
    mut property_keys: Option<&mut PropertyKeyDictionary>,
) -> Result<(), CanonicalSegmentError> {
    encode_varint_u32(u32_len(properties.len(), "property map")?, output);
    for (key, value) in properties {
        let work = property_keys
            .as_deref()
            .and_then(PropertyKeyDictionary::checkpoint_work)
            .cloned();
        match property_keys.as_deref_mut() {
            Some(dictionary) => encode_varint_u32(dictionary.intern(key)?, output),
            None => encode_string(key, output)?,
        }
        if let Some(work) = work {
            let encoded_value = checkpoint_writer::encode_value(value, &work)?;
            if let Some(spills) = property_spills.as_deref_mut()
                && spills.should_spill(encoded_value.len())
            {
                let spill_id = spills.push_checkpoint(encoded_value)?;
                output.push(7);
                output.extend_from_slice(&spill_id.to_le_bytes());
            } else {
                // The record accumulator remains a separate ownership gap.
                output.extend_from_slice(&encoded_value);
            }
            continue;
        }
        let mut encoded_value = Vec::new();
        encode_value(value, &mut encoded_value, 1)?;
        if let Some(spills) = property_spills.as_deref_mut()
            && spills.should_spill(encoded_value.len())
        {
            let spill_id = spills.push(encoded_value)?;
            output.push(7);
            output.extend_from_slice(&spill_id.to_le_bytes());
        } else {
            output.extend_from_slice(&encoded_value);
        }
    }
    Ok(())
}

/// `values_validated` (see [`CanonicalNodeInput`]) skips unselected values by
/// their encoded length and trusts the segment-wide duplicate key check.
fn decode_projected_record_properties(
    cursor: &mut SliceCursor<'_>,
    property_spills: Option<&PropertySpillReader>,
    property_keys: Option<&[String]>,
    required_properties: &BTreeSet<String>,
    values_validated: bool,
) -> Result<BTreeMap<String, Value>, CanonicalSegmentError> {
    decode_projected_record_properties_inner(
        cursor,
        property_spills,
        property_keys,
        required_properties,
        values_validated,
    )
    .map(|(properties, _)| properties)
}

fn decode_projected_record_properties_inner(
    cursor: &mut SliceCursor<'_>,
    property_spills: Option<&PropertySpillReader>,
    property_keys: Option<&[String]>,
    required_properties: &BTreeSet<String>,
    values_validated: bool,
) -> Result<(BTreeMap<String, Value>, bool), CanonicalSegmentError> {
    if values_validated && required_properties.is_empty() {
        return Ok((BTreeMap::new(), true));
    }
    let count = cursor.read_varint_u32()? as usize;
    let props_start = cursor.offset;
    let spill_count = property_spills.map(|reader| reader.manifest().value_count);
    let mut properties = BTreeMap::new();
    let mut stopped_early = false;
    if let Some(keys) = property_keys {
        let mut prev_key_id: Option<u32> = None;
        let mut seen_fallback: Option<BTreeSet<u32>> = None;
        for prop_idx in 0..count {
            let key_id = cursor.read_varint_u32()?;
            let key = keys.get(key_id as usize).ok_or_else(|| {
                CanonicalSegmentError::Corrupt(format!(
                    "canonical record references unknown property key id {key_id}"
                ))
            })?;
            if !values_validated {
                let duplicate = if let Some(seen) = seen_fallback.as_mut() {
                    !seen.insert(key_id)
                } else if let Some(prev) = prev_key_id {
                    if key_id == prev {
                        true
                    } else if key_id < prev {
                        let mut seen = BTreeSet::new();
                        let mut backfill = SliceCursor::new(&cursor.bytes[props_start..]);
                        for _ in 0..prop_idx {
                            seen.insert(backfill.read_varint_u32()?);
                            validate_encoded_value(&mut backfill, 1, spill_count)?;
                        }
                        let dup = !seen.insert(key_id);
                        seen_fallback = Some(seen);
                        dup
                    } else {
                        prev_key_id = Some(key_id);
                        false
                    }
                } else {
                    prev_key_id = Some(key_id);
                    false
                };
                if duplicate {
                    return Err(CanonicalSegmentError::Corrupt(format!(
                        "canonical property map has duplicate key id {key_id}"
                    )));
                }
            }
            if required_properties.contains(key) {
                // A validated record holds each key once, so this never replaces.
                properties.insert(
                    key.clone(),
                    decode_value_with_property_spills(cursor, 1, property_spills)?,
                );
                if values_validated && properties.len() == required_properties.len() {
                    stopped_early = true;
                    break;
                }
            } else if values_validated {
                skip_validated_value(cursor, 1)?;
            } else {
                validate_encoded_value(cursor, 1, spill_count)?;
            }
        }
    } else if values_validated {
        for _ in 0..count {
            let length = cursor.read_varint_u32()? as usize;
            let key = std::str::from_utf8(cursor.read_exact(length)?).map_err(|_| {
                CanonicalSegmentError::Corrupt(
                    "invalid UTF-8 property key in projected record".to_string(),
                )
            })?;
            if required_properties.contains(key) {
                properties.insert(
                    key.to_owned(),
                    decode_value_with_property_spills(cursor, 1, property_spills)?,
                );
                if properties.len() == required_properties.len() {
                    stopped_early = true;
                    break;
                }
            } else {
                skip_validated_value(cursor, 1)?;
            }
        }
    } else {
        let mut prev_key: Option<&str> = None;
        let mut seen_fallback: Option<BTreeSet<&str>> = None;
        for prop_idx in 0..count {
            let length = cursor.read_varint_u32()? as usize;
            let key = std::str::from_utf8(cursor.read_exact(length)?).map_err(|error| {
                CanonicalSegmentError::Corrupt(format!("canonical string is not UTF-8: {error}"))
            })?;
            let duplicate = if let Some(seen) = seen_fallback.as_mut() {
                !seen.insert(key)
            } else if let Some(prev) = prev_key {
                if key == prev {
                    true
                } else if key < prev {
                    let mut seen = BTreeSet::new();
                    let mut backfill = SliceCursor::new(&cursor.bytes[props_start..]);
                    for _ in 0..prop_idx {
                        let prior_len = backfill.read_varint_u32()? as usize;
                        let prior_key = std::str::from_utf8(backfill.read_exact(prior_len)?)
                            .map_err(|error| {
                                CanonicalSegmentError::Corrupt(format!(
                                    "canonical string is not UTF-8: {error}"
                                ))
                            })?;
                        seen.insert(prior_key);
                        validate_encoded_value(&mut backfill, 1, spill_count)?;
                    }
                    let dup = !seen.insert(key);
                    seen_fallback = Some(seen);
                    dup
                } else {
                    prev_key = Some(key);
                    false
                }
            } else {
                prev_key = Some(key);
                false
            };
            if duplicate {
                return Err(CanonicalSegmentError::Corrupt(
                    "canonical property map has duplicate keys".to_string(),
                ));
            }
            if required_properties.contains(key) {
                properties.insert(
                    key.to_owned(),
                    decode_value_with_property_spills(cursor, 1, property_spills)?,
                );
            } else {
                validate_encoded_value(cursor, 1, spill_count)?;
            }
        }
    }
    Ok((properties, stopped_early))
}

fn encode_value(
    value: &Value,
    output: &mut Vec<u8>,
    depth: usize,
) -> Result<(), CanonicalSegmentError> {
    ensure_depth(depth)?;
    match value {
        Value::Null => output.push(0),
        Value::Bool(value) => {
            output.push(1);
            output.push(u8::from(*value));
        }
        Value::Int(value) => {
            output.push(2);
            encode_varint_u64(zigzag_encode_i64(*value), output);
        }
        Value::Float(value) => {
            output.push(3);
            output.extend_from_slice(&value.to_bits().to_le_bytes());
        }
        Value::String(value) => {
            output.push(4);
            encode_string(value, output)?;
        }
        Value::Binary(value) => {
            output.push(8);
            encode_varint_u32(u32_len(value.len(), "binary")?, output);
            output.extend_from_slice(value);
        }
        Value::Vector(value) => {
            output.push(10);
            encode_varint_u32(u32_len(value.encoded().len(), "vector")?, output);
            output.extend_from_slice(value.encoded());
        }
        Value::Decimal(value) => {
            output.push(DECIMAL_VALUE_TAG);
            output.extend_from_slice(&value.to_le_bytes());
        }
        Value::Uuid(value) => {
            output.push(9);
            output.extend_from_slice(value.as_bytes());
        }
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => encode_temporal_value(value, output),
        Value::List(values) => {
            output.push(5);
            encode_varint_u32(u32_len(values.len(), "value list")?, output);
            for value in values {
                encode_value(value, output, depth.saturating_add(1))?;
            }
        }
        Value::Map(values) => {
            output.push(6);
            encode_properties(values, output, depth.saturating_add(1))?;
        }
    }
    Ok(())
}

pub(crate) fn encode_standalone_value(value: &Value) -> Result<Vec<u8>, CanonicalSegmentError> {
    let mut encoded = Vec::new();
    encode_value(value, &mut encoded, 0)?;
    Ok(encoded)
}

pub(crate) fn encode_standalone_value_into(
    value: &Value,
    output: &mut Vec<u8>,
) -> Result<(), CanonicalSegmentError> {
    output.clear();
    encode_value(value, output, 0)
}

pub(crate) fn encoded_standalone_value_len(value: &Value) -> Result<u64, CanonicalSegmentError> {
    encoded_value_len(value, 0)
}

fn decode_value(
    cursor: &mut SliceCursor<'_>,
    depth: usize,
) -> Result<Value, CanonicalSegmentError> {
    decode_value_with_property_spills(cursor, depth, None)
}

pub(crate) fn decode_standalone_value(encoded: &[u8]) -> Result<Value, CanonicalSegmentError> {
    let mut cursor = SliceCursor::new(encoded);
    let value = decode_value(&mut cursor, 0)?;
    if !cursor.is_empty() {
        return Err(CanonicalSegmentError::Corrupt(
            "standalone canonical value has trailing bytes".to_string(),
        ));
    }
    Ok(value)
}

pub(crate) fn standalone_value_allocation_bytes(
    encoded: &[u8],
) -> Result<usize, CanonicalSegmentError> {
    let mut cursor = SliceCursor::new(encoded);
    let bytes = encoded_value_allocation_bytes(&mut cursor, 0, None)?;
    if !cursor.is_empty() {
        return Err(CanonicalSegmentError::Corrupt(
            "standalone canonical allocation preflight has trailing bytes".into(),
        ));
    }
    Ok(bytes)
}

// Residual-row wire schema (§3.5.1 field-tagged varint discipline). The row
// is `repeated field 1 (LEN): property`; each property envelope carries the
// interned key id plus exactly one length-delimited value field whose body
// is the canonical tagged-value encoding — one value mapping for every
// `Value` variant, so a future variant extends the canonical codec once
// instead of two synchronized mappings. Unknown field ids are skippable by
// wire type at both levels, so future readers within a storage version stay
// forward compatible.
const RESIDUAL_ROW_PROPERTY_FIELD: u32 = 1;
const RESIDUAL_KEY_ID_FIELD: u32 = 1;
/// Every value — scalar or nested — rides the canonical tagged-value codec
/// as the length-delimited field body; no second value encoding exists.
const RESIDUAL_CANONICAL_VALUE_FIELD: u32 = 2;

fn wire_corrupt(error: hawdb_core::error::HawDBError) -> CanonicalSegmentError {
    CanonicalSegmentError::Corrupt(format!("residual row wire payload is invalid: {error}"))
}

/// Exact canonical encoded length of one value, computed without
/// materializing any bytes — the streaming writers use it for
/// length-delimited framing.
fn encoded_value_len(value: &Value, depth: usize) -> Result<u64, CanonicalSegmentError> {
    encoded_value_len_with_work(value, depth, None)
}

fn encoded_value_len_with_work(
    value: &Value,
    depth: usize,
    work: Option<&CheckpointWorkContext>,
) -> Result<u64, CanonicalSegmentError> {
    ensure_depth(depth)?;
    let mut unit = work.map(CheckpointWorkContext::start_unit).transpose()?;
    let length = match value {
        Value::Null => 1,
        Value::Bool(_) => 2,
        Value::Int(value) => 1 + varint_u64_len(zigzag_encode_i64(*value)) as u64,
        Value::Float(_) => 9,
        Value::String(value) => {
            let len = u32_len(value.len(), "string")?;
            1 + varint_u32_len(len) as u64 + value.len() as u64
        }
        Value::Binary(value) => {
            let len = u32_len(value.len(), "binary")?;
            1 + varint_u32_len(len) as u64 + value.len() as u64
        }
        Value::Vector(value) => {
            let len = u32_len(value.encoded().len(), "vector")?;
            1 + varint_u32_len(len) as u64 + value.encoded().len() as u64
        }
        Value::Uuid(_) => 17,
        Value::Decimal(_) => 18,
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => encoded_temporal_value_len(value),
        Value::List(values) => {
            let count = u32_len(values.len(), "value list")?;
            if let Some(unit) = unit.take() {
                unit.finish();
            }
            let mut total = 1u64 + varint_u32_len(count) as u64;
            for value in values {
                total = total.saturating_add(encoded_value_len_with_work(
                    value,
                    depth.saturating_add(1),
                    work,
                )?);
            }
            total
        }
        Value::Map(entries) => {
            let count = u32_len(entries.len(), "property map")?;
            if let Some(unit) = unit.take() {
                unit.finish();
            }
            let mut total = 1u64 + varint_u32_len(count) as u64;
            for (key, value) in entries {
                let unit = work.map(CheckpointWorkContext::start_unit).transpose()?;
                let key_len = u32_len(key.len(), "string")?;
                if let Some(unit) = unit {
                    unit.finish();
                }
                total = total
                    .saturating_add(varint_u32_len(key_len) as u64 + key.len() as u64)
                    .saturating_add(encoded_value_len_with_work(
                        value,
                        depth.saturating_add(2),
                        work,
                    )?);
            }
            total
        }
    };
    if let Some(unit) = unit {
        unit.finish();
    }
    Ok(length)
}

pub(crate) fn validate_property_value(value: &Value) -> Result<(), CanonicalSegmentError> {
    encoded_value_len(value, 1).map(|_| ())
}

#[cfg(test)]
pub(crate) fn validate_property_value_with_work_context(
    value: &Value,
    work: &CheckpointWorkContext,
) -> Result<(), CanonicalSegmentError> {
    encoded_value_len_with_work(value, 1, Some(work)).map(|_| ())
}

/// Streams one value's canonical tagged encoding into `out` without an
/// intermediate value-sized buffer: strings write their borrowed bytes
/// directly, so the transient memory is O(recursion frame), never
/// O(value). Byte-for-byte identical to [`encode_value`].
fn write_value_streaming<W: Write + ?Sized>(
    out: &mut W,
    value: &Value,
    depth: usize,
) -> Result<(), CanonicalSegmentError> {
    ensure_depth(depth)?;
    match value {
        Value::Null => out.write_all(&[0])?,
        Value::Bool(value) => out.write_all(&[1, u8::from(*value)])?,
        Value::Int(value) => {
            out.write_all(&[2])?;
            write_varint_u64(out, zigzag_encode_i64(*value))?;
        }
        Value::Float(value) => {
            out.write_all(&[3])?;
            out.write_all(&value.to_bits().to_le_bytes())?;
        }
        Value::String(value) => {
            out.write_all(&[4])?;
            write_varint_u32(out, u32_len(value.len(), "string")?)?;
            out.write_all(value.as_bytes())?;
        }
        Value::Binary(value) => {
            out.write_all(&[8])?;
            write_varint_u32(out, u32_len(value.len(), "binary")?)?;
            out.write_all(value)?;
        }
        Value::Vector(value) => {
            out.write_all(&[10])?;
            write_varint_u32(out, u32_len(value.encoded().len(), "vector")?)?;
            out.write_all(value.encoded())?;
        }
        Value::Decimal(value) => {
            out.write_all(&[DECIMAL_VALUE_TAG])?;
            out.write_all(&value.to_le_bytes())?;
        }
        Value::Uuid(value) => {
            out.write_all(&[9])?;
            out.write_all(value.as_bytes())?;
        }
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => {
            let mut encoded = Vec::with_capacity(29);
            encode_temporal_value(value, &mut encoded);
            out.write_all(&encoded)?;
        }
        Value::List(values) => {
            out.write_all(&[5])?;
            write_varint_u32(out, u32_len(values.len(), "value list")?)?;
            for value in values {
                write_value_streaming(out, value, depth.saturating_add(1))?;
            }
        }
        Value::Map(entries) => {
            out.write_all(&[6])?;
            write_varint_u32(out, u32_len(entries.len(), "property map")?)?;
            for (key, value) in entries {
                write_varint_u32(out, u32_len(key.len(), "string")?)?;
                out.write_all(key.as_bytes())?;
                write_value_streaming(out, value, depth.saturating_add(2))?;
            }
        }
    }
    Ok(())
}

fn varint_len(value: u64) -> u64 {
    let mut scratch = Vec::with_capacity(10);
    wire::encode_varint_u64(value, &mut scratch);
    scratch.len() as u64
}

fn residual_property_envelope_len(
    key_id: u32,
    value: &Value,
) -> Result<u64, CanonicalSegmentError> {
    let value_len = encoded_value_len(value, 1)?;
    let mut key_field = Vec::new();
    wire::encode_varint_field(RESIDUAL_KEY_ID_FIELD, u64::from(key_id), &mut key_field);
    let mut value_tag = Vec::new();
    wire::encode_tag(
        RESIDUAL_CANONICAL_VALUE_FIELD,
        wire::WIRE_TYPE_LEN,
        &mut value_tag,
    );
    Ok((key_field.len() + value_tag.len()) as u64 + varint_len(value_len) + value_len)
}

/// Exact encoded length of one residual row, computed without
/// materializing it.
pub fn residual_row_properties_encoded_len(
    entries: &[(u32, &Value)],
) -> Result<u64, CanonicalSegmentError> {
    let mut total = 0u64;
    let mut row_tag = Vec::new();
    wire::encode_tag(
        RESIDUAL_ROW_PROPERTY_FIELD,
        wire::WIRE_TYPE_LEN,
        &mut row_tag,
    );
    for (key_id, value) in entries {
        let envelope_len = residual_property_envelope_len(*key_id, value)?;
        total = total
            .saturating_add(row_tag.len() as u64)
            .saturating_add(varint_len(envelope_len))
            .saturating_add(envelope_len);
    }
    Ok(total)
}

/// Streams one residual row into `out`: the small framing pieces are built
/// in tiny scratch buffers while every value's bytes stream through the
/// canonical writer, so transient memory is O(recursion frame), never
/// O(value). Byte-for-byte identical to
/// [`encode_residual_row_properties`].
pub fn write_residual_row_properties<W: Write + ?Sized>(
    out: &mut W,
    entries: &[(u32, &Value)],
) -> Result<(), CanonicalSegmentError> {
    for (key_id, value) in entries {
        let value_len = encoded_value_len(value, 1)?;
        let mut framing = Vec::new();
        wire::encode_tag(
            RESIDUAL_ROW_PROPERTY_FIELD,
            wire::WIRE_TYPE_LEN,
            &mut framing,
        );
        wire::encode_varint_u64(
            residual_property_envelope_len(*key_id, value)?,
            &mut framing,
        );
        wire::encode_varint_field(RESIDUAL_KEY_ID_FIELD, u64::from(*key_id), &mut framing);
        wire::encode_tag(
            RESIDUAL_CANONICAL_VALUE_FIELD,
            wire::WIRE_TYPE_LEN,
            &mut framing,
        );
        wire::encode_varint_u64(value_len, &mut framing);
        out.write_all(&framing)?;
        write_value_streaming(out, value, 1)?;
    }
    Ok(())
}

/// Encodes one residual-column row for the columnar shadow (§3.1.3) in the
/// §3.5.1 field-tagged varint style: each property is a length-delimited
/// envelope of `(varint key id, length-delimited canonical tagged value)`.
/// Buffered convenience over [`write_residual_row_properties`].
pub fn encode_residual_row_properties(
    entries: &[(u32, &Value)],
) -> Result<Vec<u8>, CanonicalSegmentError> {
    let mut bytes = Vec::new();
    write_residual_row_properties(&mut bytes, entries)?;
    Ok(bytes)
}

fn decode_residual_property(body: &[u8]) -> Result<(u32, Value), CanonicalSegmentError> {
    let mut pos = 0usize;
    let mut key_id = None;
    let mut value = None;
    while pos < body.len() {
        let (field_id, wire_type) = wire::decode_tag(body, &mut pos).map_err(wire_corrupt)?;
        match (field_id, wire_type) {
            (RESIDUAL_KEY_ID_FIELD, wire::WIRE_TYPE_VARINT) => {
                let raw = wire::decode_varint_u64(body, &mut pos).map_err(wire_corrupt)?;
                let id = u32::try_from(raw).map_err(|_| {
                    CanonicalSegmentError::Corrupt(
                        "residual row property key id overflows u32".to_string(),
                    )
                })?;
                if key_id.replace(id).is_some() {
                    return Err(CanonicalSegmentError::Corrupt(
                        "residual row property repeats its key id".to_string(),
                    ));
                }
            }
            (RESIDUAL_CANONICAL_VALUE_FIELD, wire::WIRE_TYPE_LEN) => {
                let encoded = wire::decode_len_body(body, &mut pos).map_err(wire_corrupt)?;
                let mut cursor = SliceCursor::new(encoded);
                let decoded = decode_value(&mut cursor, 1)?;
                if !cursor.is_empty() {
                    return Err(CanonicalSegmentError::Corrupt(
                        "residual row canonical value has trailing bytes".to_string(),
                    ));
                }
                if value.replace(decoded).is_some() {
                    return Err(CanonicalSegmentError::Corrupt(
                        "residual row property carries two values".to_string(),
                    ));
                }
            }
            // Unknown field ids are future extensions: skip by wire type.
            (_, wire_type) => {
                wire::skip_field(body, &mut pos, wire_type).map_err(wire_corrupt)?;
            }
        }
    }
    match (key_id, value) {
        (Some(key_id), Some(value)) => Ok((key_id, value)),
        _ => Err(CanonicalSegmentError::Corrupt(
            "residual row property is missing its key id or value".to_string(),
        )),
    }
}

/// Decodes one residual-column row back to its `(interned key id, value)`
/// pairs, skipping unknown fields and rejecting duplicates and truncation.
pub fn decode_residual_row_properties(
    bytes: &[u8],
) -> Result<Vec<(u32, Value)>, CanonicalSegmentError> {
    let mut pos = 0usize;
    let mut entries = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    while pos < bytes.len() {
        let (field_id, wire_type) = wire::decode_tag(bytes, &mut pos).map_err(wire_corrupt)?;
        if field_id == RESIDUAL_ROW_PROPERTY_FIELD && wire_type == wire::WIRE_TYPE_LEN {
            let body = wire::decode_len_body(bytes, &mut pos).map_err(wire_corrupt)?;
            let (key_id, value) = decode_residual_property(body)?;
            if !seen.insert(key_id) {
                return Err(CanonicalSegmentError::Corrupt(format!(
                    "residual row repeats property key id {key_id}"
                )));
            }
            entries.push((key_id, value));
        } else {
            // Unknown row-level field ids are future extensions.
            wire::skip_field(bytes, &mut pos, wire_type).map_err(wire_corrupt)?;
        }
    }
    Ok(entries)
}

fn encoded_value_allocation_bytes(
    cursor: &mut SliceCursor<'_>,
    depth: usize,
    spills: Option<&PropertySpillReader>,
) -> Result<usize, CanonicalSegmentError> {
    ensure_depth(depth)?;
    let base = std::mem::size_of::<Value>();
    let payload =
        match cursor.read_u8()? {
            0 => 0,
            1 => {
                match cursor.read_u8()? {
                    0 | 1 => {}
                    _ => {
                        return Err(CanonicalSegmentError::Corrupt(
                            "invalid canonical boolean".into(),
                        ))
                    }
                };
                0
            }
            2 => {
                cursor.read_zigzag_i64()?;
                0
            }
            3 => {
                cursor.read_u64()?;
                0
            }
            4 => {
                let length = cursor.read_varint_u32()? as usize;
                std::str::from_utf8(cursor.read_exact(length)?).map_err(|_| {
                    CanonicalSegmentError::Corrupt(
                        "invalid UTF-8 value in allocation preflight".into(),
                    )
                })?;
                length
            }
            8 => {
                let length = cursor.read_varint_u32()? as usize;
                cursor.read_exact(length)?;
                length
            }
            5 => {
                let count = cursor.read_varint_u32()?;
                let mut bytes = hawdb_core::ids::list_container_allocation_bytes(count as usize);
                for _ in 0..count {
                    bytes = bytes.saturating_add(encoded_value_allocation_bytes(
                        cursor,
                        depth.saturating_add(1),
                        spills,
                    )?);
                }
                bytes
            }
            6 => {
                let count = cursor.read_varint_u32()?;
                let mut bytes =
                    hawdb_core::ids::property_container_allocation_bytes(count as usize);
                for _ in 0..count {
                    let length = cursor.read_varint_u32()? as usize;
                    std::str::from_utf8(cursor.read_exact(length)?).map_err(|_| {
                        CanonicalSegmentError::Corrupt(
                            "invalid UTF-8 map key in allocation preflight".into(),
                        )
                    })?;
                    bytes = bytes.saturating_add(length).saturating_add(
                        encoded_value_allocation_bytes(cursor, depth.saturating_add(2), spills)?,
                    );
                }
                bytes
            }
            7 => {
                let id = cursor.read_u64()?;
                let encoded = spills
                    .ok_or_else(|| {
                        CanonicalSegmentError::Corrupt("missing property spill artifact".into())
                    })?
                    .get(id)?
                    .ok_or_else(|| {
                        CanonicalSegmentError::Corrupt("missing selected property spill".into())
                    })?;
                let mut spilled = SliceCursor::new(&encoded);
                let bytes = encoded_value_allocation_bytes(&mut spilled, depth, None)?;
                if !spilled.is_empty() {
                    return Err(CanonicalSegmentError::Corrupt(
                        "property spill allocation preflight has trailing bytes".into(),
                    ));
                }
                return Ok(bytes);
            }
            9 => {
                cursor.read_exact(16)?;
                16
            }
            10 => {
                let length = cursor.read_varint_u32()? as usize;
                hawdb_core::VectorRef::from_encoded(cursor.read_exact(length)?)
                    .map_err(|error| CanonicalSegmentError::Corrupt(error.to_string()))?;
                length
            }
            DECIMAL_VALUE_TAG => {
                read_decimal_value(cursor)?;
                hawdb_core::Decimal::ENCODED_LEN
            }
            DATETIME_NANO_VALUE_TAG => {
                read_datetime_nano_value(cursor)?;
                hawdb_core::temporal::codec::TemporalValueKind::DateTime.payload_len()
            }
            tag if canonical_temporal_kind(tag).is_some() => {
                let kind = canonical_temporal_kind(tag).expect("checked tag");
                read_temporal_value(cursor, kind)?;
                kind.payload_len().max(kind.heap_bytes())
            }
            tag => {
                return Err(CanonicalSegmentError::Corrupt(format!(
                    "unknown canonical value tag {tag}"
                )))
            }
        };
    Ok(base.saturating_add(payload))
}

fn decode_value_with_property_spills(
    cursor: &mut SliceCursor<'_>,
    depth: usize,
    property_spills: Option<&PropertySpillReader>,
) -> Result<Value, CanonicalSegmentError> {
    record_decode::value(
        cursor,
        depth,
        property_spills,
        &record_decode::OrdinaryDecoder,
    )
}

fn encode_string(value: &str, output: &mut Vec<u8>) -> Result<(), CanonicalSegmentError> {
    encode_varint_u32(u32_len(value.len(), "string")?, output);
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

const fn zigzag_encode_i64(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

const fn zigzag_decode_i64(encoded: u64) -> i64 {
    ((encoded >> 1) as i64) ^ (-((encoded & 1) as i64))
}

const fn zigzag_encode_i32(value: i32) -> u64 {
    ((value << 1) ^ (value >> 31)) as u32 as u64
}

const fn zigzag_decode_i32(encoded: u32) -> i32 {
    ((encoded >> 1) as i32) ^ (-((encoded & 1) as i32))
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

fn encode_varint_u64_array(mut value: u64) -> ([u8; 10], usize) {
    let mut buf = [0u8; 10];
    let mut len = 0;
    while value >= 0x80 {
        buf[len] = (value as u8) | 0x80;
        len += 1;
        value >>= 7;
    }
    buf[len] = value as u8;
    len += 1;
    (buf, len)
}

fn encode_varint_u32_array(mut value: u32) -> ([u8; 5], usize) {
    let mut buf = [0u8; 5];
    let mut len = 0;
    while value >= 0x80 {
        buf[len] = (value as u8) | 0x80;
        len += 1;
        value >>= 7;
    }
    buf[len] = value as u8;
    len += 1;
    (buf, len)
}

fn write_varint_u64<W: Write + ?Sized>(
    out: &mut W,
    value: u64,
) -> Result<(), CanonicalSegmentError> {
    let (buf, len) = encode_varint_u64_array(value);
    out.write_all(&buf[..len])?;
    Ok(())
}

fn write_varint_u32<W: Write + ?Sized>(
    out: &mut W,
    value: u32,
) -> Result<(), CanonicalSegmentError> {
    let (buf, len) = encode_varint_u32_array(value);
    out.write_all(&buf[..len])?;
    Ok(())
}

fn parse_canonical_u16_magic(actual: &[u8], prefix: &[u8]) -> Option<u16> {
    if actual.len() != prefix.len() + 2 {
        return None;
    }
    match hawdb_core::parse_versioned_magic(prefix, 2, actual, u16::MAX) {
        hawdb_core::VersionedMagic::Known(version) | hawdb_core::VersionedMagic::Newer(version) => {
            Some(version)
        }
        hawdb_core::VersionedMagic::Malformed => {
            // Preserve legacy "00" parsing behavior for callers expecting Some(0).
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

fn parse_canonical_single_digit_magic(actual: &[u8], prefix: &[u8]) -> Option<u16> {
    if actual.len() != prefix.len() + 1 {
        return None;
    }
    match hawdb_core::parse_versioned_magic(prefix, 1, actual, u16::MAX) {
        hawdb_core::VersionedMagic::Known(version) | hawdb_core::VersionedMagic::Newer(version) => {
            Some(version)
        }
        hawdb_core::VersionedMagic::Malformed => {
            if &actual[..prefix.len()] == prefix && actual[prefix.len()] == b'0' {
                Some(0)
            } else {
                None
            }
        }
    }
}

const fn unsupported_canonical_version(found: u16, supported: u16) -> CanonicalSegmentError {
    CanonicalSegmentError::UnsupportedFormat(hawdb_core::StorageFormatError::UnsupportedVersion {
        format: hawdb_core::CANONICAL_SEGMENT_FORMAT,
        found,
        supported,
    })
}

fn ensure_depth(depth: usize) -> Result<(), CanonicalSegmentError> {
    if depth > MAX_VALUE_DEPTH {
        return Err(CanonicalSegmentError::Corrupt(format!(
            "canonical value nesting exceeds {MAX_VALUE_DEPTH}"
        )));
    }
    Ok(())
}

fn u32_len(length: usize, name: &str) -> Result<u32, CanonicalSegmentError> {
    u32::try_from(length).map_err(|_| {
        CanonicalSegmentError::Corrupt(format!("{name} length exceeds the storage format"))
    })
}

fn read_u64_at(encoded: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        encoded[offset..offset + 8]
            .try_into()
            .expect("validated canonical descriptor has fixed-width u64"),
    )
}

fn read_u32_at(encoded: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(
        encoded[offset..offset + 4]
            .try_into()
            .expect("validated canonical descriptor has fixed-width u32"),
    )
}

fn parse_u64(value: &str, name: &str) -> Result<u64, CanonicalSegmentError> {
    value
        .parse()
        .map_err(|_| CanonicalSegmentError::Corrupt(format!("invalid canonical {name}: {value}")))
}

fn parse_u32(value: &str, name: &str) -> Result<u32, CanonicalSegmentError> {
    value
        .parse()
        .map_err(|_| CanonicalSegmentError::Corrupt(format!("invalid canonical {name}: {value}")))
}

fn decode_property_key_hex(value: &str) -> Result<String, CanonicalSegmentError> {
    if !value.is_ascii() || !value.len().is_multiple_of(2) {
        return Err(CanonicalSegmentError::Corrupt(
            "canonical property key has an invalid encoded length".to_string(),
        ));
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    for index in (0..value.len()).step_by(2) {
        bytes.push(
            u8::from_str_radix(&value[index..index + 2], 16).map_err(|_| {
                CanonicalSegmentError::Corrupt(
                    "canonical property key contains invalid hexadecimal data".to_string(),
                )
            })?,
        );
    }
    String::from_utf8(bytes).map_err(|error| {
        CanonicalSegmentError::Corrupt(format!("canonical property key is not UTF-8: {error}"))
    })
}

fn set_once<T>(target: &mut Option<T>, value: T, name: &str) -> Result<(), CanonicalSegmentError> {
    if target.replace(value).is_some() {
        return Err(CanonicalSegmentError::Corrupt(format!(
            "canonical manifest has duplicate {name}"
        )));
    }
    Ok(())
}

fn required<T>(value: Option<T>, name: &str) -> Result<T, CanonicalSegmentError> {
    value.ok_or_else(|| {
        CanonicalSegmentError::Corrupt(format!("canonical manifest is missing {name}"))
    })
}

const fn segment_header_len() -> usize {
    8 + 1 + 8 + 8 + 4
}

struct SliceCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> SliceCursor<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn is_empty(&self) -> bool {
        self.offset == self.bytes.len()
    }

    #[inline(always)]
    fn read_exact(&mut self, length: usize) -> Result<&'a [u8], CanonicalSegmentError> {
        if let Some(end) = self.offset.checked_add(length)
            && let Some(bytes) = self.bytes.get(self.offset..end)
        {
            self.offset = end;
            return Ok(bytes);
        }
        self.read_exact_slow(length)
    }

    #[cold]
    #[inline(never)]
    fn read_exact_slow(&mut self, length: usize) -> Result<&'a [u8], CanonicalSegmentError> {
        let end = self.offset.checked_add(length).ok_or_else(|| {
            CanonicalSegmentError::Corrupt("canonical decode offset overflow".to_string())
        })?;
        let bytes = self.bytes.get(self.offset..end).ok_or_else(|| {
            CanonicalSegmentError::Corrupt("canonical record is truncated".to_string())
        })?;
        self.offset = end;
        Ok(bytes)
    }

    #[inline(always)]
    fn read_u8(&mut self) -> Result<u8, CanonicalSegmentError> {
        if let Some(&byte) = self.bytes.get(self.offset) {
            self.offset += 1;
            return Ok(byte);
        }
        Self::corrupt_truncated_u8()
    }

    #[cold]
    #[inline(never)]
    fn corrupt_truncated_u8() -> Result<u8, CanonicalSegmentError> {
        Err(CanonicalSegmentError::Corrupt(
            "canonical record is truncated".to_string(),
        ))
    }

    #[inline(always)]
    fn read_u32(&mut self) -> Result<u32, CanonicalSegmentError> {
        Ok(u32::from_le_bytes(
            self.read_exact(4)?.try_into().expect("fixed-width u32"),
        ))
    }

    #[inline(always)]
    fn read_u64(&mut self) -> Result<u64, CanonicalSegmentError> {
        Ok(u64::from_le_bytes(
            self.read_exact(8)?.try_into().expect("fixed-width u64"),
        ))
    }

    #[inline(always)]
    fn read_varint_u64(&mut self) -> Result<u64, CanonicalSegmentError> {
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
    fn read_varint_u64_slow(&mut self) -> Result<u64, CanonicalSegmentError> {
        let first = *self.bytes.get(self.offset).ok_or_else(|| {
            CanonicalSegmentError::Corrupt("canonical record is truncated".into())
        })?;
        self.offset += 1;
        if first < 0x80 {
            return Ok(u64::from(first));
        }
        let mut value = u64::from(first & 0x7f);
        let mut shift = 7u32;
        loop {
            let byte = *self.bytes.get(self.offset).ok_or_else(|| {
                CanonicalSegmentError::Corrupt("canonical record is truncated".into())
            })?;
            self.offset += 1;
            if shift == 63 {
                if byte > 1 {
                    return Err(CanonicalSegmentError::Corrupt(
                        "canonical u64 varint overflow".into(),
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
    fn read_varint_u32(&mut self) -> Result<u32, CanonicalSegmentError> {
        let bytes = self.bytes;
        let offset = self.offset;
        if let Some(&first) = bytes.get(offset) {
            if first < 0x80 {
                self.offset = offset + 1;
                return Ok(u32::from(first));
            }
            if let Some(&second) = bytes.get(offset + 1)
                && second < 0x80
            {
                self.offset = offset + 2;
                return Ok(u32::from(first & 0x7f) | (u32::from(second) << 7));
            }
        }
        self.read_varint_u32_slow()
    }

    #[cold]
    #[inline(never)]
    fn read_varint_u32_slow(&mut self) -> Result<u32, CanonicalSegmentError> {
        let first = *self.bytes.get(self.offset).ok_or_else(|| {
            CanonicalSegmentError::Corrupt("canonical record is truncated".into())
        })?;
        self.offset += 1;
        if first < 0x80 {
            return Ok(u32::from(first));
        }
        let mut value = u32::from(first & 0x7f);
        let mut shift = 7u32;
        loop {
            let byte = *self.bytes.get(self.offset).ok_or_else(|| {
                CanonicalSegmentError::Corrupt("canonical record is truncated".into())
            })?;
            self.offset += 1;
            if shift == 28 {
                if byte > 0x0f {
                    return Err(CanonicalSegmentError::Corrupt(
                        "canonical u32 varint overflow".into(),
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

    #[inline]
    fn read_zigzag_i64(&mut self) -> Result<i64, CanonicalSegmentError> {
        self.read_varint_u64().map(zigzag_decode_i64)
    }

    #[inline]
    fn read_zigzag_i32(&mut self) -> Result<i32, CanonicalSegmentError> {
        self.read_varint_u32().map(zigzag_decode_i32)
    }

    #[inline]
    fn skip_varint_u64(&mut self) -> Result<(), CanonicalSegmentError> {
        let _ = self.read_varint_u64()?;
        Ok(())
    }
}

fn write_hashed(
    file: &mut File,
    digest: &mut IntegrityHasher,
    bytes: &[u8],
) -> Result<(), CanonicalSegmentError> {
    file.write_all(bytes)?;
    digest.update(bytes);
    Ok(())
}

#[cfg(test)]
mod tests {

    #[test]
    fn nested_resource_and_cancellation_refusals_do_not_poison() {
        for error in crate::reader_failure::tests::refusals() {
            assert!(!super::canonical_error_requires_poison(
                &super::CanonicalSegmentError::Io(error)
            ));
        }
        assert!(super::canonical_error_requires_poison(
            &super::CanonicalSegmentError::Io(std::io::Error::from(
                std::io::ErrorKind::UnexpectedEof
            ),)
        ));
        assert!(super::canonical_error_requires_poison(
            &super::CanonicalSegmentError::Corrupt("damaged bytes".into())
        ));
    }
    use super::*;
    use crate::property_spill::{PersistentPropertySpillDescriptorTree, PropertySpillConfig};

    pub(super) fn collect_descriptors(
        reader: &CanonicalSegmentReader,
        kind: CanonicalSegmentKind,
    ) -> Vec<CanonicalSegmentDescriptor> {
        let mut descriptors = Vec::new();
        let (_, control) = reader
            .scan_descriptor_kind(kind, &mut |descriptor| {
                descriptors.push(descriptor.clone());
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(control, CanonicalScanControl::Continue);
        descriptors
    }

    pub(super) fn replace_descriptor_tree(
        path: &Path,
        manifest: &mut CanonicalSegmentManifest,
        mut descriptors: Vec<CanonicalSegmentDescriptor>,
    ) {
        descriptors.sort_by_key(CanonicalSegmentDescriptor::descriptor_tree_key);
        let tree =
            PersistentCanonicalSegmentDescriptorTree::for_artifact(path, manifest.generation);
        let (paths, config) = tree.into_parts();
        let _ = std::fs::remove_file(&paths.page_artifact);
        let _ = std::fs::remove_file(&paths.root_manifest);
        let mut builder = GraphDescriptorTreeBuilder::create(
            paths,
            GraphDescriptorKind::CanonicalSegment,
            manifest.generation.0,
            manifest.source_commit_epoch,
            CANONICAL_SEGMENT_DESCRIPTOR_ARTIFACT_ID,
            config,
        )
        .unwrap();
        for descriptor in descriptors {
            builder
                .push(
                    descriptor.descriptor_tree_key(),
                    descriptor.encode_descriptor_tree_value().unwrap(),
                )
                .unwrap();
        }
        let output = builder.finish().unwrap().publish().unwrap();
        manifest.descriptor_root_artifact = output.root_artifact;
    }

    #[test]
    fn checkpoint_units_encode_more_records_than_one_qos_request_can_admit() {
        use crate::background::CheckpointWorkProbe;
        use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};

        let path = unique_path("checkpoint_record_units");
        let spill_path = path.with_extension("spill.hawdb");
        let spill_paths = GraphDescriptorTreePaths::new(
            spill_path.with_extension("pages.hawdb"),
            spill_path.with_extension("root.hawdb"),
        );
        let scheduler = LocalQosScheduler::new(LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(4),
            ..LocalQosPolicy::default()
        });
        let probe = Arc::new(CheckpointWorkProbe::default());
        let work = probe.context(scheduler.clone());
        let nodes = (0..2_000u64).map(|id| {
            assert!(
                scheduler.state().running_background_operations > 0,
                "the record lease must cover source hydration as well as encoding"
            );
            Ok(NodeRecord {
                id: NodeId(id),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([
                    ("id".to_string(), Value::Int(id as i64)),
                    (
                        "payload".to_string(),
                        Value::String(format!("{id}:{}", "x".repeat(128))),
                    ),
                ]),
            })
        });
        let (manifest, spill) = CanonicalSegmentWriter::new(CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(256).unwrap(),
            max_record_bytes: NonZeroU64::new(4096).unwrap(),
        })
        .with_work_context(work)
        .write_fallible_with_property_spills(
            &path,
            ManifestGeneration(91),
            nodes,
            std::iter::empty(),
            PropertySpillWriteOptions {
                artifact_path: &spill_path,
                source_commit_epoch: 91,
                config: PropertySpillConfig {
                    spill_threshold_bytes: NonZeroU64::new(32).unwrap(),
                    target_block_bytes: NonZeroU64::new(256).unwrap(),
                    max_value_bytes: NonZeroU64::new(4096).unwrap(),
                },
                descriptor_tree: PersistentPropertySpillDescriptorTree::new(
                    spill_paths.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            },
        )
        .unwrap();
        probe.assert_released(&scheduler);
        assert_eq!(manifest.node_count, 2_000);
        assert!(probe.completed.load(Ordering::SeqCst) > 2_000);
        assert!(probe.peak_units.load(Ordering::SeqCst) <= 4);
        let cache = Arc::new(SegmentCache::new(64 * 1024));
        let spills = PropertySpillReader::open(
            &spill_path,
            spill.manifest,
            PersistentPropertySpillDescriptorTree::new(
                spill_paths.clone(),
                GraphDescriptorTreeBuildConfig::default(),
            ),
            cache.clone(),
            StoreId(91),
            NonZeroU64::new(4096).unwrap(),
        )
        .unwrap();
        let reader = CanonicalSegmentReader::open_with_property_spills(
            &path,
            manifest.clone(),
            cache,
            StoreId(91),
            NonZeroU64::new(4096).unwrap(),
            spills,
        )
        .unwrap();
        for id in 0..2_000u64 {
            let node = reader.get_node(NodeId(id)).unwrap().unwrap();
            assert_eq!(node.properties["id"], Value::Int(id as i64));
            assert_eq!(
                node.properties["payload"],
                Value::String(format!("{id}:{}", "x".repeat(128)))
            );
        }
        drop(reader);
        remove_fixture(&path, manifest.generation);
        let _ = std::fs::remove_file(spill_path);
        let _ = std::fs::remove_file(spill_paths.page_artifact);
        let _ = std::fs::remove_file(spill_paths.root_manifest);
    }

    #[test]
    fn checkpoint_units_cancel_between_canonical_records_without_partial_publication() {
        use crate::background::CheckpointWorkProbe;
        use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};

        let path = unique_path("checkpoint_record_cancel");
        let scheduler = LocalQosScheduler::new(LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(4),
            ..LocalQosPolicy::default()
        });
        let probe = Arc::new(CheckpointWorkProbe::default());
        let work = probe.context(scheduler.clone());
        let reads = std::cell::Cell::new(0);
        let nodes = (0..64u64).map(|id| {
            reads.set(reads.get() + 1);
            if id == 16 {
                probe.cancellation.cancel();
            }
            Ok(NodeRecord {
                id: NodeId(id),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("id".into(), Value::Int(id as i64))]),
            })
        });
        let error = CanonicalSegmentWriter::new(CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(128).unwrap(),
            max_record_bytes: NonZeroU64::new(1024).unwrap(),
        })
        .with_work_context(work)
        .write_fallible(&path, ManifestGeneration(92), nodes, std::iter::empty())
        .unwrap_err();
        assert!(matches!(
            error,
            CanonicalSegmentError::Work(CheckpointWorkError::Stopped(_))
        ));
        assert_eq!(reads.get(), 17);
        probe.assert_released(&scheduler);
        assert!(!path.exists());
        assert!(!path.with_extension("hawdb.tmp").exists());
        let (descriptor, _) =
            PersistentCanonicalSegmentDescriptorTree::for_artifact(&path, ManifestGeneration(92))
                .into_parts();
        assert!(!descriptor.page_artifact.exists());
        assert!(!descriptor.root_manifest.exists());
        assert!(!descriptor
            .page_artifact
            .with_extension("hawdb.tmp")
            .exists());
    }

    #[test]
    fn checkpoint_units_cancel_at_every_io_boundary_without_leaking_temporary_data() {
        use crate::background::CheckpointWorkProbe;
        use hawdb_core::RuntimeIoWaveError;
        use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};

        let mut successful_waves = 0;
        let mut cancel_at = 0;
        loop {
            let fixture = unique_path("checkpoint_io_cancel");
            let directory = fixture.with_extension("work");
            std::fs::create_dir(&directory).unwrap();
            let path = directory.join("canonical.hawdb");
            let spill_path = directory.join("spill.hawdb");
            let scheduler = LocalQosScheduler::new(LocalQosPolicy {
                max_background_operations: Some(1),
                max_total_background_operations: Some(4),
                ..LocalQosPolicy::default()
            });
            let probe = Arc::new(CheckpointWorkProbe::default());
            probe.cancel_on_io_wave.store(cancel_at, Ordering::SeqCst);
            let nodes = (0..3u64).map(|id| {
                Ok(NodeRecord {
                    id: NodeId(id),
                    labels: BTreeSet::from([LabelId(1)]),
                    properties: BTreeMap::from([(
                        "payload".into(),
                        Value::String(format!("{id}:{}", "x".repeat(128))),
                    )]),
                })
            });
            let result = CanonicalSegmentWriter::new(CanonicalSegmentConfig {
                target_segment_bytes: NonZeroU64::new(128).unwrap(),
                max_record_bytes: NonZeroU64::new(1024).unwrap(),
            })
            .with_work_context(probe.context(scheduler.clone()))
            .write_fallible_with_property_spills(
                &path,
                ManifestGeneration(93),
                nodes,
                std::iter::empty(),
                PropertySpillWriteOptions {
                    artifact_path: &spill_path,
                    source_commit_epoch: 93,
                    config: PropertySpillConfig {
                        spill_threshold_bytes: NonZeroU64::new(32).unwrap(),
                        target_block_bytes: NonZeroU64::new(128).unwrap(),
                        max_value_bytes: NonZeroU64::new(1024).unwrap(),
                    },
                    descriptor_tree: PersistentPropertySpillDescriptorTree::new(
                        GraphDescriptorTreePaths::new(
                            directory.join("spill.pages.hawdb"),
                            directory.join("spill.root.hawdb"),
                        ),
                        GraphDescriptorTreeBuildConfig::default(),
                    ),
                },
            );
            if cancel_at == 0 {
                assert_eq!(result.unwrap().0.node_count, 3);
                successful_waves = probe.io_waves.load(Ordering::SeqCst);
                assert!(successful_waves > 10);
            } else {
                let error = result.unwrap_err();
                let mut source: &(dyn Error + 'static) = &error;
                let mut stopped = false;
                loop {
                    if let Some(work) = source.downcast_ref::<CheckpointWorkError>() {
                        stopped |= matches!(
                            work,
                            CheckpointWorkError::Stopped(_)
                                | CheckpointWorkError::Io(RuntimeIoWaveError::Stopped(_))
                        );
                    }
                    let Some(next) = source.source() else { break };
                    source = next;
                }
                assert!(stopped, "wave {cancel_at}: {error}");
            }
            probe.assert_released(&scheduler);
            for entry in std::fs::read_dir(&directory).unwrap() {
                let path = entry.unwrap().path();
                assert_ne!(
                    path.extension().and_then(|extension| extension.to_str()),
                    Some("tmp"),
                    "wave {cancel_at} leaked {}",
                    path.display()
                );
            }
            // Published private files can remain as recovery evidence. This
            // fixture has no selector and owns all files in this directory.
            std::fs::remove_dir_all(&directory).unwrap();
            cancel_at += 1;
            if cancel_at > successful_waves {
                break;
            }
        }
    }

    #[test]
    fn canonical_segments_round_trip_with_bounded_cache() {
        let path = unique_path("round_trip");
        let nodes = (0..200)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: BTreeSet::from([LabelId((id % 3) as u32)]),
                properties: BTreeMap::from([
                    ("id".to_string(), Value::Int(id as i64)),
                    ("body".to_string(), Value::String("x".repeat(128))),
                ]),
            })
            .collect::<Vec<_>>();
        let relationships = (0..100)
            .map(|id| RelRecord {
                id: RelId(id),
                source: NodeId(id),
                target: NodeId(id + 1),
                rel_type: RelTypeId(1),
                properties: BTreeMap::from([("weight".to_string(), Value::Int(id as i64))]),
            })
            .collect::<Vec<_>>();
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(4096).unwrap(),
            max_record_bytes: NonZeroU64::new(2048).unwrap(),
        };
        let manifest = CanonicalSegmentWriter::new(config)
            .write(&path, ManifestGeneration(7), &nodes, &relationships)
            .unwrap();
        assert_eq!(
            CanonicalSegmentManifest::decode(&manifest.encode().unwrap()).unwrap(),
            manifest
        );
        assert!(manifest.segment_count > 2);
        assert!(!manifest.encode().unwrap().contains("\nsegment\t"));
        let cache = Arc::new(SegmentCache::new(8192));
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest,
            Arc::clone(&cache),
            StoreId(11),
            NonZeroU64::new(4096).unwrap(),
        )
        .unwrap();
        assert_eq!(
            reader.get_node(NodeId(117)).unwrap(),
            Some(nodes[117].clone())
        );
        assert_eq!(
            reader.get_relationship(RelId(44)).unwrap(),
            Some(relationships[44].clone())
        );
        let mut scanned = Vec::new();
        let report = reader
            .scan_nodes(|node| {
                scanned.push(node.id);
                Ok(())
            })
            .unwrap();
        assert_eq!(scanned.len(), nodes.len());
        assert!(report.peak_segment_bytes <= 4096);
        assert!(cache.snapshot().resident_bytes <= 8192);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn canonical_descriptor_demand_reader_is_lazy_and_exhaustively_scrubbed() {
        let path = unique_path("descriptor_shadow");
        let nodes = (0..96)
            .map(|id| NodeRecord {
                id: NodeId(id * 2),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([(
                    "payload".to_string(),
                    Value::String("x".repeat(96)),
                )]),
            })
            .collect::<Vec<_>>();
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(512).unwrap(),
            max_record_bytes: NonZeroU64::new(256).unwrap(),
        };
        let manifest = CanonicalSegmentWriter::new(config)
            .write(
                &path,
                ManifestGeneration(17),
                &nodes,
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        assert!(manifest.segment_count > 1);
        let cache = Arc::new(SegmentCache::new(8 * 1024 * 1024));
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::clone(&cache),
            StoreId(17),
            NonZeroU64::new(512).unwrap(),
        )
        .unwrap();
        assert_eq!(cache.snapshot().resident_bytes, 0);
        let descriptors = collect_descriptors(&reader, CanonicalSegmentKind::Nodes);
        assert_eq!(descriptors.len() as u64, manifest.node_segment_count);
        for descriptor in descriptors {
            let key = descriptor.descriptor_tree_key();
            let value = descriptor.encode_descriptor_tree_value().unwrap();
            assert_eq!(
                CanonicalSegmentDescriptor::decode_descriptor_tree_entry(&key, &value).unwrap(),
                descriptor
            );
        }
        drop(reader);
        let scrub_cache = Arc::new(SegmentCache::new(0));
        let scrub_reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::clone(&scrub_cache),
            StoreId(17),
            NonZeroU64::new(512).unwrap(),
        )
        .unwrap();
        let report = scrub_reader.deep_scrub().unwrap();
        assert_eq!(report.descriptors_checked, manifest.segment_count);
        assert_eq!(report.segments_checked, manifest.segment_count);
        assert_eq!(report.records_checked, manifest.node_count);
        assert!(report.descriptor_pages_checked > 0);
        assert_eq!(report.canonical_bytes_hashed, manifest.artifact_len);
        assert_eq!(scrub_cache.snapshot().resident_bytes, 0);

        let descriptor_tree =
            PersistentCanonicalSegmentDescriptorTree::for_artifact(&path, manifest.generation);
        let (descriptor_paths, _) = descriptor_tree.into_parts();
        let mut pages = std::fs::read(&descriptor_paths.page_artifact).unwrap();
        pages[0] ^= 0xff;
        std::fs::write(&descriptor_paths.page_artifact, pages).unwrap();
        assert!(scrub_reader.deep_scrub().is_err());
        assert!(scrub_reader.is_poisoned());

        drop(scrub_reader);
        remove_fixture(&path, manifest.generation);
    }

    #[test]
    fn projected_node_read_returns_only_requested_properties() {
        let path = unique_path("projected_node_read");
        let node = NodeRecord {
            id: NodeId(7),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([
                ("rank".to_string(), Value::Int(9)),
                ("title".to_string(), Value::String("selected".to_string())),
                ("content".to_string(), Value::String("x".repeat(128 * 1024))),
            ]),
        };
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(71),
                std::iter::once(node),
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(71),
            NonZeroU64::new(1024 * 1024).unwrap(),
        )
        .unwrap();

        let projected = reader
            .get_projected_node(
                NodeId(7),
                &BTreeSet::from(["rank".to_string(), "title".to_string()]),
            )
            .unwrap()
            .unwrap();

        let selected_bytes = reader
            .projected_node_allocation_bytes(
                NodeId(7),
                &BTreeSet::from(["rank".to_string(), "title".to_string()]),
            )
            .unwrap()
            .unwrap();
        assert!(selected_bytes < 4096, "unrequested content was admitted");
        assert_eq!(
            reader
                .projected_node_allocation_bytes(NodeId(999), &BTreeSet::new())
                .unwrap(),
            None
        );
        assert_eq!(projected.id, NodeId(7));
        assert_eq!(projected.labels, BTreeSet::from([LabelId(1)]));
        assert_eq!(
            projected.properties,
            BTreeMap::from([
                ("rank".to_string(), Value::Int(9)),
                ("title".to_string(), Value::String("selected".to_string())),
            ])
        );
        let properties = BTreeSet::from(["rank".to_string(), "title".to_string()]);
        let mut admission_calls = 0;
        let refused = reader.with_node_input(NodeId(7), |input| {
            input.decode_selected(&properties, |bytes| {
                admission_calls += 1;
                assert_eq!(bytes, selected_bytes);
                Err::<(), _>(CanonicalSegmentError::Source("budget refused".into()))
            })
        });
        assert!(
            matches!(refused, Err(CanonicalSegmentError::Source(reason)) if reason == "budget refused")
        );
        assert_eq!(admission_calls, 1);
        assert!(!reader.is_poisoned());
        let retried = reader
            .with_node_input(NodeId(7), |input| {
                input.decode_selected(&properties, |bytes| {
                    assert_eq!(bytes, selected_bytes);
                    Ok(())
                })
            })
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(retried, projected);
        assert!(reader
            .with_node_input(NodeId(999), |_| -> Result<(), CanonicalSegmentError> {
                panic!("missing records must not invoke admission")
            })
            .unwrap()
            .is_none());
        remove_fixture(&path, manifest.generation);
    }

    #[test]
    fn deep_scrub_requires_the_exact_property_spill_closure() {
        let generation = ManifestGeneration(29);
        let canonical_path = unique_path("spill_closure_canonical");
        let spill_path = unique_path("spill_closure_values");
        let spill_paths = GraphDescriptorTreePaths::new(
            spill_path.with_extension("descriptors.pages.hawdb"),
            spill_path.with_extension("descriptors.root.hawdb"),
        );
        let spill_config = PropertySpillConfig {
            spill_threshold_bytes: NonZeroU64::new(1).unwrap(),
            target_block_bytes: NonZeroU64::new(4096).unwrap(),
            max_value_bytes: NonZeroU64::new(4096).unwrap(),
        };
        let nodes = (0..2).map(|id| {
            Ok(NodeRecord {
                id: NodeId(id),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([(
                    "payload".to_string(),
                    Value::String(format!("payload-{id}")),
                )]),
            })
        });
        let (manifest, spill_output) = CanonicalSegmentWriter::new(CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(4096).unwrap(),
            max_record_bytes: NonZeroU64::new(4096).unwrap(),
        })
        .write_fallible_with_property_spills(
            &canonical_path,
            generation,
            nodes,
            std::iter::empty(),
            PropertySpillWriteOptions {
                artifact_path: &spill_path,
                source_commit_epoch: generation.0,
                config: spill_config,
                descriptor_tree: PersistentPropertySpillDescriptorTree::new(
                    spill_paths.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            },
        )
        .unwrap();
        assert_eq!(spill_output.manifest.value_count, 2);

        let reader_without_spills = CanonicalSegmentReader::open(
            &canonical_path,
            manifest.clone(),
            Arc::new(SegmentCache::new(0)),
            StoreId(29),
            NonZeroU64::new(4096).unwrap(),
        )
        .unwrap();
        let error = reader_without_spills.deep_scrub().unwrap_err();
        assert!(error
            .to_string()
            .contains("without a selected spill artifact"));
        assert!(reader_without_spills.is_poisoned());

        let short_spill_path = unique_path("spill_closure_short_values");
        let short_spill_paths = GraphDescriptorTreePaths::new(
            short_spill_path.with_extension("descriptors.pages.hawdb"),
            short_spill_path.with_extension("descriptors.root.hawdb"),
        );
        let mut short_spill_writer = PropertySpillWriter::create(
            short_spill_path.with_extension("hawdb.tmp"),
            generation,
            generation.0,
            spill_config,
            PersistentPropertySpillDescriptorTree::new(
                short_spill_paths.clone(),
                GraphDescriptorTreeBuildConfig::default(),
            ),
        )
        .unwrap();
        assert_eq!(short_spill_writer.push(vec![0]).unwrap(), 0);
        let short_spill_output = short_spill_writer
            .finish()
            .unwrap()
            .publish(&short_spill_path)
            .unwrap();
        let short_property_spills = PropertySpillReader::open(
            &short_spill_path,
            short_spill_output.manifest,
            PersistentPropertySpillDescriptorTree::new(
                short_spill_paths,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(0)),
            StoreId(29),
            NonZeroU64::new(8192).unwrap(),
        )
        .unwrap();
        let reader_with_short_spills = CanonicalSegmentReader::open_with_property_spills(
            &canonical_path,
            manifest.clone(),
            Arc::new(SegmentCache::new(0)),
            StoreId(29),
            NonZeroU64::new(4096).unwrap(),
            short_property_spills,
        )
        .unwrap();
        let error = reader_with_short_spills.deep_scrub().unwrap_err();
        assert!(error.to_string().contains("outside its selected artifact"));
        assert!(reader_with_short_spills.is_poisoned());

        let property_spills = PropertySpillReader::open(
            &spill_path,
            spill_output.manifest,
            PersistentPropertySpillDescriptorTree::new(
                spill_paths,
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(0)),
            StoreId(29),
            NonZeroU64::new(8192).unwrap(),
        )
        .unwrap();
        let reader = CanonicalSegmentReader::open_with_property_spills(
            &canonical_path,
            manifest,
            Arc::new(SegmentCache::new(0)),
            StoreId(29),
            NonZeroU64::new(4096).unwrap(),
            property_spills,
        )
        .unwrap();
        assert_eq!(reader.deep_scrub().unwrap().records_checked, 2);
    }

    #[test]
    fn compact_manifest_residency_is_independent_of_segment_count() {
        let small_path = unique_path("compact_manifest_small");
        let large_path = unique_path("compact_manifest_large");
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(256).unwrap(),
            max_record_bytes: NonZeroU64::new(512).unwrap(),
        };
        let make_node = |id| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([("payload".to_string(), Value::String("x".repeat(96)))]),
        };
        let small = CanonicalSegmentWriter::new(config)
            .write(
                &small_path,
                ManifestGeneration(31),
                [make_node(1)],
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        let large = CanonicalSegmentWriter::new(config)
            .write(
                &large_path,
                ManifestGeneration(32),
                (0..1_024).map(make_node),
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        assert!(large.node_segment_count > 256);
        assert!(large.artifact_len > small.artifact_len * 256);
        let small_manifest_bytes = small.encode().unwrap().len();
        let large_manifest_bytes = large.encode().unwrap().len();
        assert!(large_manifest_bytes.abs_diff(small_manifest_bytes) < 64);
        remove_fixture(&small_path, small.generation);
        remove_fixture(&large_path, large.generation);
    }

    #[test]
    fn canonical_segment_admission_does_not_poison_the_reader() {
        let path = unique_path("segment_admission");
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(33),
                [NodeRecord {
                    id: NodeId(1),
                    labels: BTreeSet::from([LabelId(1)]),
                    properties: BTreeMap::new(),
                }],
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(33),
            NonZeroU64::new(1).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            reader.get_node(NodeId(1)),
            Err(CanonicalSegmentError::SegmentTooLarge { .. })
        ));
        assert!(!reader.is_poisoned());
        assert!(matches!(
            reader.get_node(NodeId(1)),
            Err(CanonicalSegmentError::SegmentTooLarge { .. })
        ));
        drop(reader);
        remove_fixture(&path, manifest.generation);
    }

    #[test]
    fn canonical_scan_streams_more_than_one_descriptor_batch() {
        let path = unique_path("descriptor_batches");
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(256).unwrap(),
            max_record_bytes: NonZeroU64::new(512).unwrap(),
        };
        let manifest = CanonicalSegmentWriter::new(config)
            .write(
                &path,
                ManifestGeneration(34),
                (0..1_024).map(|id| NodeRecord {
                    id: NodeId(id),
                    labels: BTreeSet::from([LabelId(1)]),
                    properties: BTreeMap::from([(
                        "payload".to_string(),
                        Value::String("x".repeat(96)),
                    )]),
                }),
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        assert!(manifest.node_segment_count > DESCRIPTOR_SCAN_BATCH);
        let cache = Arc::new(SegmentCache::new(64 * 1024));
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::clone(&cache),
            StoreId(34),
            NonZeroU64::new(512).unwrap(),
        )
        .unwrap();
        let mut rows = 0u64;
        let report = reader
            .scan_nodes(|_| {
                rows = rows.saturating_add(1);
                Ok(())
            })
            .unwrap();
        assert_eq!(rows, manifest.node_count);
        assert_eq!(report.segments_considered, manifest.node_segment_count);
        assert_eq!(report.descriptors_examined, manifest.node_segment_count);
        assert!(report.descriptor_pages_visited > 1);
        assert!(cache.snapshot().resident_bytes <= 64 * 1024);
        drop(reader);
        remove_fixture(&path, manifest.generation);
    }

    #[test]
    fn canonical_open_rejects_descriptor_root_binding_drift() {
        let path = unique_path("descriptor_root_drift");
        let nodes = [NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::new(),
        }];
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(18),
                nodes,
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        let descriptor_tree =
            PersistentCanonicalSegmentDescriptorTree::for_artifact(&path, manifest.generation);
        let (descriptor_paths, _) = descriptor_tree.into_parts();
        let mut root = std::fs::read(&descriptor_paths.root_manifest).unwrap();
        root[24] ^= 0x01;
        std::fs::write(&descriptor_paths.root_manifest, root).unwrap();

        assert!(matches!(
            CanonicalSegmentReader::open(
                &path,
                manifest.clone(),
                Arc::new(SegmentCache::new(1024 * 1024)),
                StoreId(18),
                NonZeroU64::new(16 * 1024 * 1024).unwrap(),
            ),
            Err(CanonicalSegmentError::DescriptorTree(_))
        ));
        remove_fixture(&path, manifest.generation);
    }

    #[test]
    fn canonical_manifest_rejects_incomplete_segment_counts() {
        let path = unique_path("incomplete_manifest");
        let nodes = vec![NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([("id".to_string(), Value::Int(1))]),
        }];
        let relationships = vec![RelRecord {
            id: RelId(2),
            source: NodeId(1),
            target: NodeId(3),
            rel_type: RelTypeId(1),
            properties: BTreeMap::new(),
        }];
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(&path, ManifestGeneration(8), &nodes, &relationships)
            .unwrap();
        let encoded = manifest.encode().unwrap();
        let body = encoded
            .lines()
            .filter(|line| {
                !line.starts_with("checksum\t") && !line.starts_with("node_segment_count\t")
            })
            .map(str::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let incomplete = format!("{body}checksum\t{}\n", content_digest(body.as_bytes()).0);
        let error = CanonicalSegmentManifest::decode(&incomplete).unwrap_err();
        assert!(error.to_string().contains("missing node segment count"));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn endpoint_bloom_prunes_relationship_segments_without_false_negatives() {
        let path = unique_path("endpoint_bloom");
        let relationships = (0..256)
            .map(|id| RelRecord {
                id: RelId(id),
                source: NodeId(id),
                target: NodeId(10_000 + id),
                rel_type: RelTypeId(1),
                properties: BTreeMap::from([(
                    "payload".to_string(),
                    Value::String("x".repeat(96)),
                )]),
            })
            .collect::<Vec<_>>();
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(512).unwrap(),
            max_record_bytes: NonZeroU64::new(256).unwrap(),
        };
        let manifest = CanonicalSegmentWriter::new(config)
            .write(
                &path,
                ManifestGeneration(9),
                std::iter::empty::<NodeRecord>(),
                &relationships,
            )
            .unwrap();
        let relationship_segment_count = manifest.relationship_segment_count;
        assert!(relationship_segment_count > 8);
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest,
            Arc::new(SegmentCache::new(4096)),
            StoreId(12),
            NonZeroU64::new(512).unwrap(),
        )
        .unwrap();
        let mut found = Vec::new();
        let (report, control) = reader
            .scan_relationships_for_endpoint_control(
                NodeId(127),
                CanonicalEndpointDirection::Source,
                Some(RelTypeId(1)),
                |relationship| {
                    found.push(relationship.id);
                    Ok(CanonicalScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(control, CanonicalScanControl::Continue);
        assert_eq!(found, vec![RelId(127)]);
        assert!(report.segments_read < relationship_segment_count);
        assert_eq!(report.segments_considered, relationship_segment_count);
        assert_eq!(
            report.segments_pruned,
            report.segments_considered - report.segments_read
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn endpoint_bloom_scales_with_default_segment_cardinality() {
        let path = unique_path("adaptive_endpoint_bloom");
        let relationships = (0..30_000)
            .map(|id| RelRecord {
                id: RelId(id),
                source: NodeId(id),
                target: NodeId(100_000 + id),
                rel_type: RelTypeId(1),
                properties: BTreeMap::new(),
            })
            .collect::<Vec<_>>();
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(11),
                std::iter::empty::<NodeRecord>(),
                &relationships,
            )
            .unwrap();
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::new(SegmentCache::new(8 * 1024 * 1024)),
            StoreId(20),
            NonZeroU64::new(4 * 1024 * 1024).unwrap(),
        )
        .unwrap();
        let descriptors = collect_descriptors(&reader, CanonicalSegmentKind::Relationships);
        assert!(!descriptors.is_empty());
        assert!(descriptors
            .iter()
            .all(|descriptor| descriptor.source_endpoint_bloom.bit_len() > 256));
        assert!(descriptors.iter().all(|descriptor| {
            descriptor
                .source_endpoint_bloom
                .estimated_false_positive_rate()
                < 0.02
        }));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn get_node_with_cursor_matches_get_node_across_segments_and_misses() {
        let path = unique_path("node_lookup_cursor");
        let nodes = (0..128u64)
            .map(|id| NodeRecord {
                id: NodeId(id * 2 + 1),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), Value::Int(id as i64))]),
            })
            .collect::<Vec<_>>();
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(512).unwrap(),
            ..CanonicalSegmentConfig::default()
        };
        let manifest = CanonicalSegmentWriter::new(config)
            .write(&path, ManifestGeneration(12), nodes.clone(), &[])
            .unwrap();
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest,
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(2041),
            NonZeroU64::new(1024 * 1024).unwrap(),
        )
        .unwrap();
        assert!(collect_descriptors(&reader, CanonicalSegmentKind::Nodes).len() > 1);
        let mut cursor = NodeLookupCursor::default();
        for id in (0..260u64).chain((0..260u64).rev()) {
            let expected = reader.get_node(NodeId(id)).unwrap();
            let actual = reader
                .get_node_with_cursor(NodeId(id), &mut cursor)
                .unwrap();
            assert_eq!(actual, expected, "mismatch for node id {id}");
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn property_bloom_prunes_node_segments_without_false_negatives() {
        let path = unique_path("property_bloom");
        let nodes = (0..256)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([
                    ("id".to_string(), Value::Int(id as i64)),
                    ("payload".to_string(), Value::String("x".repeat(96))),
                ]),
            })
            .collect::<Vec<_>>();
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(512).unwrap(),
            max_record_bytes: NonZeroU64::new(256).unwrap(),
        };
        let manifest = CanonicalSegmentWriter::new(config)
            .write(
                &path,
                ManifestGeneration(10),
                &nodes,
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        let node_segment_count = manifest.node_segment_count;
        assert!(node_segment_count > 8);
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest,
            Arc::new(SegmentCache::new(4096)),
            StoreId(13),
            NonZeroU64::new(512).unwrap(),
        )
        .unwrap();
        let mut found = Vec::new();
        let (report, control) = reader
            .scan_nodes_by_property_control(LabelId(1), "id", &Value::Int(127), |node| {
                found.push(node.id);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(control, CanonicalScanControl::Continue);
        assert_eq!(found, vec![NodeId(127)]);
        assert!(report.segments_read < node_segment_count);
        assert_eq!(report.segments_considered, node_segment_count);
        assert_eq!(
            report.segments_pruned,
            report.segments_considered - report.segments_read
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn canonical_reader_fails_closed_on_segment_corruption() {
        let path = unique_path("corrupt");
        let nodes = vec![NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([("id".to_string(), Value::Int(1))]),
        }];
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(1),
                &nodes,
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        let descriptor_reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::new(SegmentCache::new(8 * 1024 * 1024)),
            StoreId(1),
            NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        )
        .unwrap();
        let descriptor = collect_descriptors(&descriptor_reader, CanonicalSegmentKind::Nodes)
            .into_iter()
            .next()
            .unwrap();
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[descriptor.offset as usize] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest,
            Arc::new(SegmentCache::new(8 * 1024 * 1024)),
            StoreId(1),
            NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            reader.get_node(NodeId(1)),
            Err(CanonicalSegmentError::Read(
                SegmentReadError::DigestMismatch { .. }
            ))
        ));
        assert!(reader.is_poisoned());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    #[ignore = "resource profile; run explicitly for larger-than-memory-budget evidence"]
    fn canonical_scan_keeps_resident_cache_below_a_smaller_memory_budget() {
        let path = unique_path("larger_than_memory_budget");
        let node_count = 16_384u64;
        let payload_bytes = 4096usize;
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(9),
                (0..node_count).map(|id| NodeRecord {
                    id: NodeId(id),
                    labels: BTreeSet::from([LabelId(1)]),
                    properties: BTreeMap::from([(
                        "body".to_string(),
                        Value::String("x".repeat(payload_bytes)),
                    )]),
                }),
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        let cache_budget = 8 * 1024 * 1024;
        assert!(manifest.artifact_len > cache_budget * 4);
        let cache = Arc::new(SegmentCache::new(cache_budget));
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest,
            Arc::clone(&cache),
            StoreId(19),
            NonZeroU64::new(16 * 1024 * 1024 + 64).unwrap(),
        )
        .unwrap();
        let mut decoded = 0u64;
        let report = reader
            .scan_nodes(|_| {
                decoded = decoded.saturating_add(1);
                Ok(())
            })
            .unwrap();
        assert_eq!(decoded, node_count);
        assert!(report.peak_segment_bytes <= 4 * 1024 * 1024);
        let cache_snapshot = cache.snapshot();
        assert!(cache_snapshot.resident_bytes <= cache_budget);
        assert!(cache_snapshot.eviction_count > 0);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn point_lookups_resolve_sparse_ids_across_many_segments() {
        // Ids leave gaps the way deletes do, so a lookup lands between two
        // segments as often as inside one. Both answers have to be right: the
        // binary search settles on a candidate by `max_record_id` and then has
        // to reject it when the id sits below that segment's `min_record_id`.
        let path = unique_path("sparse_point_lookup");
        let nodes = (0..400)
            .map(|index| NodeRecord {
                id: NodeId(1_000 + index * 10),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("body".to_string(), Value::String("x".repeat(64)))]),
            })
            .collect::<Vec<_>>();
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(1024).unwrap(),
            max_record_bytes: NonZeroU64::new(2048).unwrap(),
        };
        let manifest = CanonicalSegmentWriter::new(config)
            .write(
                &path,
                ManifestGeneration(3),
                &nodes,
                Vec::<RelRecord>::new(),
            )
            .unwrap();
        assert!(manifest.node_segment_count > 8);
        let descriptor_reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(22),
            NonZeroU64::new(4096).unwrap(),
        )
        .unwrap();
        let segments = collect_descriptors(&descriptor_reader, CanonicalSegmentKind::Nodes);
        // Ids that fall between two segments, plus one below the first segment
        // and one past the last. None of these is inside any range, so the
        // range bounds alone settle them.
        let mut unreadable_probes = vec![segments[0].min_record_id - 1, u64::MAX];
        unreadable_probes.extend(
            segments
                .windows(2)
                .filter(|pair| pair[0].max_record_id + 1 < pair[1].min_record_id)
                .map(|pair| pair[0].max_record_id + 1),
        );
        assert!(unreadable_probes.len() > 4);

        // Descriptor pages may be read and cached, but a gap settled by range
        // metadata must not read a canonical data segment.
        for probe in unreadable_probes {
            let reader = CanonicalSegmentReader::open(
                &path,
                manifest.clone(),
                Arc::new(SegmentCache::new(1024 * 1024)),
                StoreId(23),
                NonZeroU64::new(4096).unwrap(),
            )
            .unwrap();
            let (node, report) = reader.get_node_with_report(NodeId(probe)).unwrap();
            assert_eq!(node, None);
            assert_eq!(report.segments_read, 0, "probe {probe}");
            assert_eq!(report.bytes_read, 0, "probe {probe}");
        }

        let reader = CanonicalSegmentReader::open(
            &path,
            manifest,
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(23),
            NonZeroU64::new(4096).unwrap(),
        )
        .unwrap();
        for node in &nodes {
            assert_eq!(reader.get_node(node.id).unwrap().as_ref(), Some(node));
        }
        // Ids inside a segment's range but between two of its records still
        // resolve to nothing, which is the early exit's boundary: it stops at
        // the first id at or past the target instead of running to the end.
        for index in 0..400u64 {
            assert_eq!(
                reader.get_node(NodeId(1_000 + index * 10 + 1)).unwrap(),
                None
            );
            assert_eq!(
                reader.get_node(NodeId(1_000 + index * 10 - 1)).unwrap(),
                None
            );
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn deep_scrub_rejects_descriptor_kind_count_drift() {
        let path = unique_path("interleaved_kinds");
        let nodes = (0..32)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("body".to_string(), Value::String("x".repeat(64)))]),
            })
            .collect::<Vec<_>>();
        let relationships = (0..32)
            .map(|id| RelRecord {
                id: RelId(id),
                source: NodeId(id),
                target: NodeId(id + 1),
                rel_type: RelTypeId(1),
                properties: BTreeMap::from([("body".to_string(), Value::String("x".repeat(64)))]),
            })
            .collect::<Vec<_>>();
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(512).unwrap(),
            max_record_bytes: NonZeroU64::new(2048).unwrap(),
        };
        let mut manifest = CanonicalSegmentWriter::new(config)
            .write(&path, ManifestGeneration(11), &nodes, &relationships)
            .unwrap();
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(24),
            NonZeroU64::new(4096).unwrap(),
        )
        .unwrap();
        let mut descriptors = collect_descriptors(&reader, CanonicalSegmentKind::Nodes);
        descriptors.extend(collect_descriptors(
            &reader,
            CanonicalSegmentKind::Relationships,
        ));
        drop(reader);
        let relationship = descriptors
            .iter_mut()
            .find(|descriptor| descriptor.kind == CanonicalSegmentKind::Relationships)
            .unwrap();
        relationship.kind = CanonicalSegmentKind::Nodes;
        replace_descriptor_tree(&path, &mut manifest, descriptors);
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(24),
            NonZeroU64::new(4096).unwrap(),
        )
        .unwrap();
        assert!(reader.deep_scrub().is_err());
        assert!(reader.is_poisoned());
        drop(reader);
        remove_fixture(&path, manifest.generation);
    }

    #[test]
    fn deep_scrub_rejects_descriptor_record_range_overlap() {
        let path = unique_path("overlapping_ranges");
        let nodes = (0..64)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("body".to_string(), Value::String("x".repeat(64)))]),
            })
            .collect::<Vec<_>>();
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(512).unwrap(),
            max_record_bytes: NonZeroU64::new(2048).unwrap(),
        };
        let mut manifest = CanonicalSegmentWriter::new(config)
            .write(
                &path,
                ManifestGeneration(5),
                &nodes,
                Vec::<RelRecord>::new(),
            )
            .unwrap();
        assert!(manifest.node_segment_count > 2);
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(25),
            NonZeroU64::new(4096).unwrap(),
        )
        .unwrap();
        let mut descriptors = collect_descriptors(&reader, CanonicalSegmentKind::Nodes);
        drop(reader);
        descriptors[0].max_record_id = descriptors[1].max_record_id;
        replace_descriptor_tree(&path, &mut manifest, descriptors);
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest.clone(),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(25),
            NonZeroU64::new(4096).unwrap(),
        )
        .unwrap();
        assert!(reader.deep_scrub().is_err());
        assert!(reader.is_poisoned());
        drop(reader);
        remove_fixture(&path, manifest.generation);
    }

    fn fixture_nodes() -> Vec<NodeRecord> {
        vec![
            NodeRecord {
                id: NodeId(1),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([
                    ("active".to_string(), Value::Bool(true)),
                    ("age".to_string(), Value::Int(34)),
                    ("name".to_string(), Value::String("alice".to_string())),
                    ("score".to_string(), Value::Float(4.5)),
                ]),
            },
            NodeRecord {
                id: NodeId(2),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([
                    ("active".to_string(), Value::Bool(false)),
                    ("age".to_string(), Value::Int(41)),
                    ("name".to_string(), Value::String("bob".to_string())),
                    (
                        "tags".to_string(),
                        Value::List(vec![Value::String("x".to_string()), Value::Int(7)]),
                    ),
                ]),
            },
            NodeRecord {
                id: NodeId(3),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([
                    (
                        "meta".to_string(),
                        Value::Map(BTreeMap::from([
                            ("k".to_string(), Value::String("v".to_string())),
                            ("n".to_string(), Value::Int(1)),
                        ])),
                    ),
                    ("name".to_string(), Value::String("carol".to_string())),
                    ("note".to_string(), Value::Null),
                ]),
            },
            NodeRecord {
                id: NodeId(4),
                labels: BTreeSet::from([LabelId(2)]),
                properties: BTreeMap::from([
                    ("age".to_string(), Value::Int(28)),
                    ("name".to_string(), Value::String("dave".to_string())),
                    ("score".to_string(), Value::Float(-0.25)),
                ]),
            },
            NodeRecord {
                id: NodeId(5),
                labels: BTreeSet::from([LabelId(2)]),
                properties: BTreeMap::from([
                    (
                        "meta".to_string(),
                        Value::Map(BTreeMap::from([("k".to_string(), Value::Float(2.0))])),
                    ),
                    ("name".to_string(), Value::String("erin".to_string())),
                    (
                        "tags".to_string(),
                        Value::List(vec![Value::Bool(true), Value::Null]),
                    ),
                ]),
            },
            NodeRecord {
                id: NodeId(6),
                labels: BTreeSet::from([LabelId(1), LabelId(2)]),
                properties: BTreeMap::from([
                    ("active".to_string(), Value::Bool(true)),
                    ("age".to_string(), Value::Int(52)),
                    ("name".to_string(), Value::String("多字节".to_string())),
                    ("note".to_string(), Value::String("shared".to_string())),
                ]),
            },
        ]
    }

    fn fixture_relationships() -> Vec<RelRecord> {
        vec![
            RelRecord {
                id: RelId(1),
                source: NodeId(1),
                target: NodeId(2),
                rel_type: RelTypeId(1),
                properties: BTreeMap::from([
                    ("since".to_string(), Value::Int(2020)),
                    ("weight".to_string(), Value::Float(1.5)),
                ]),
            },
            RelRecord {
                id: RelId(2),
                source: NodeId(2),
                target: NodeId(3),
                rel_type: RelTypeId(1),
                properties: BTreeMap::from([
                    ("kind".to_string(), Value::String("knows".to_string())),
                    ("weight".to_string(), Value::Float(0.25)),
                ]),
            },
            RelRecord {
                id: RelId(3),
                source: NodeId(3),
                target: NodeId(4),
                rel_type: RelTypeId(2),
                properties: BTreeMap::from([
                    ("active".to_string(), Value::Bool(true)),
                    ("weight".to_string(), Value::Float(2.0)),
                ]),
            },
            RelRecord {
                id: RelId(4),
                source: NodeId(5),
                target: NodeId(6),
                rel_type: RelTypeId(2),
                properties: BTreeMap::from([
                    ("note".to_string(), Value::Null),
                    ("weight".to_string(), Value::Float(0.5)),
                ]),
            },
        ]
    }

    #[test]
    fn v1_manifest_publishes_property_keys_in_first_seen_order() {
        let path = unique_path("v1_key_table");
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(1),
                &fixture_nodes(),
                &fixture_relationships(),
            )
            .unwrap();
        assert_eq!(
            manifest.property_keys,
            ["active", "age", "name", "score", "tags", "meta", "note", "since", "weight", "kind"]
                .map(str::to_string)
                .to_vec()
        );
        let encoded = manifest.encode().unwrap();
        assert!(encoded.starts_with(MANIFEST_FORMAT));
        assert_eq!(
            CanonicalSegmentManifest::decode(&encoded).unwrap(),
            manifest
        );
        let inline_layout = reseal_manifest(&encoded, |line| {
            if line == "record_layout\tproperty_key_ids" {
                "record_layout\tinline_keys".to_string()
            } else {
                line.to_string()
            }
        });
        assert!(CanonicalSegmentManifest::decode(&inline_layout)
            .unwrap_err()
            .to_string()
            .contains("invalid canonical manifest line"));
        let v1_header = reseal_manifest(&encoded, |line| {
            if line == MANIFEST_FORMAT {
                "HAWDB_CANONICAL_MANIFEST_V1".to_string()
            } else {
                line.to_string()
            }
        });
        assert!(matches!(
            CanonicalSegmentManifest::decode(&v1_header),
            Err(CanonicalSegmentError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::CANONICAL_SEGMENT_FORMAT,
                    found: 1,
                    supported: 2,
                }
            ))
        ));
        let bad_header = reseal_manifest(&encoded, |line| {
            if line == MANIFEST_FORMAT {
                "HAWDB_CANONICAL_MANIFEST_BAD".to_string()
            } else {
                line.to_string()
            }
        });
        assert!(CanonicalSegmentManifest::decode(&bad_header)
            .unwrap_err()
            .to_string()
            .contains("invalid canonical manifest line"));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn v1_manifest_round_trips_hostile_property_keys() {
        let path = unique_path("hostile_keys");
        let nodes = vec![NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([
                ("with\ttab".to_string(), Value::Int(1)),
                ("with\nnewline".to_string(), Value::Int(2)),
                ("键值".to_string(), Value::String("多字节".to_string())),
                (String::new(), Value::Null),
            ]),
        }];
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(2),
                &nodes,
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        let encoded = manifest.encode().unwrap();
        assert_eq!(
            CanonicalSegmentManifest::decode(&encoded).unwrap(),
            manifest
        );
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest,
            Arc::new(SegmentCache::new(8 * 1024 * 1024)),
            StoreId(1),
            NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        )
        .unwrap();
        assert_eq!(reader.get_node(NodeId(1)).unwrap(), Some(nodes[0].clone()));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn v1_manifest_rejects_duplicate_and_non_contiguous_property_keys() {
        let path = unique_path("bad_key_table");
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(1),
                &fixture_nodes(),
                &fixture_relationships(),
            )
            .unwrap();
        let encoded = manifest.encode().unwrap();
        let first_key_hex = encoded
            .lines()
            .find_map(|line| line.strip_prefix("property_key\t0\t"))
            .unwrap()
            .to_string();
        let duplicated = reseal_manifest(&encoded, |line| {
            match line.strip_prefix("property_key\t1\t") {
                Some(_) => format!("property_key\t1\t{first_key_hex}"),
                None => line.to_string(),
            }
        });
        assert!(CanonicalSegmentManifest::decode(&duplicated)
            .unwrap_err()
            .to_string()
            .contains("property keys are not unique"));
        let non_contiguous = reseal_manifest(&encoded, |line| {
            match line.strip_prefix("property_key\t1\t") {
                Some(key) => format!("property_key\t5\t{key}"),
                None => line.to_string(),
            }
        });
        assert!(CanonicalSegmentManifest::decode(&non_contiguous)
            .unwrap_err()
            .to_string()
            .contains("property key ids are not contiguous"));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn v1_reader_rejects_out_of_range_property_key_ids() {
        let path = unique_path("out_of_range_key_id");
        let mut manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(1),
                &fixture_nodes(),
                &fixture_relationships(),
            )
            .unwrap();
        manifest.property_keys = Vec::new();
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest,
            Arc::new(SegmentCache::new(8 * 1024 * 1024)),
            StoreId(1),
            NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            reader.get_node(NodeId(1)),
            Err(CanonicalSegmentError::Corrupt(message))
                if message.contains("unknown property key id")
        ));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn residual_rows_round_trip_every_value_shape_on_the_wire_codec() {
        let values = [
            (4u32, Value::Bool(false)),
            (5, Value::Int(i64::MIN)),
            (6, Value::Float(-2.5)),
            (7, Value::String("列存".to_string())),
            (8, Value::Binary(vec![0, 1, 0xfe, 0xff])),
            (9, Value::Null),
            (12, Value::Decimal("9007199254740993.0100".parse().unwrap())),
            (
                13,
                Value::Date(hawdb_core::temporal::parse_date("2026-11-01").unwrap()),
            ),
            (
                14,
                Value::duration(hawdb_core::temporal::parse_duration("P1DT2H").unwrap()),
            ),
            (
                10,
                Value::List(vec![Value::Int(1), Value::String("x".to_string())]),
            ),
            (
                11,
                Value::Map(BTreeMap::from([("k".to_string(), Value::Bool(true))])),
            ),
        ];
        let entries: Vec<(u32, &Value)> = values
            .iter()
            .map(|(key_id, value)| (*key_id, value))
            .collect();
        let encoded = encode_residual_row_properties(&entries).unwrap();
        let decoded = decode_residual_row_properties(&encoded).unwrap();
        let Value::Decimal(decimal) = decoded.iter().find(|(id, _)| *id == 12).unwrap().1 else {
            panic!("native Decimal");
        };
        assert_eq!(decimal.to_string(), "9007199254740993.0100");
        assert_eq!(
            decoded,
            entries
                .iter()
                .map(|(key_id, value)| (*key_id, (*value).clone()))
                .collect::<Vec<_>>()
        );
        // An empty row is zero bytes.
        assert!(encode_residual_row_properties(&[]).unwrap().is_empty());
        assert_eq!(decode_residual_row_properties(&[]).unwrap(), Vec::new());
    }

    #[test]
    fn residual_rows_skip_unknown_fields_and_reject_corruption() {
        let value = Value::Int(41);
        let mut encoded = encode_residual_row_properties(&[(4, &value)]).unwrap();
        // A future row-level field and a future property-level field are
        // both skipped by wire type (§3.5.1 forward compatibility).
        wire::encode_varint_field(90, 7, &mut encoded);
        wire::encode_fixed64_field(91, u64::MAX, &mut encoded);
        let mut future_property = Vec::new();
        wire::encode_varint_field(1, 12, &mut future_property);
        let mut canonical_value = Vec::new();
        encode_value(&Value::Int(-3), &mut canonical_value, 1).unwrap();
        wire::encode_len_field(2, &canonical_value, &mut future_property);
        wire::encode_len_field(77, b"future-extension", &mut future_property);
        wire::encode_len_field(1, &future_property, &mut encoded);
        assert_eq!(
            decode_residual_row_properties(&encoded).unwrap(),
            vec![(4, Value::Int(41)), (12, Value::Int(-3))]
        );
        // Truncation, duplicate keys, and value-less properties fail closed.
        assert!(matches!(
            decode_residual_row_properties(&encoded[..encoded.len() - 1]),
            Err(CanonicalSegmentError::Corrupt(_))
        ));
        let duplicate = encode_residual_row_properties(&[(4, &value), (4, &value)]).unwrap();
        assert!(matches!(
            decode_residual_row_properties(&duplicate),
            Err(CanonicalSegmentError::Corrupt(_))
        ));
        let mut missing_value = Vec::new();
        let mut property = Vec::new();
        wire::encode_varint_field(1, 4, &mut property);
        wire::encode_len_field(1, &property, &mut missing_value);
        assert!(matches!(
            decode_residual_row_properties(&missing_value),
            Err(CanonicalSegmentError::Corrupt(_))
        ));
    }

    fn reseal_manifest(encoded: &str, rewrite: impl FnMut(&str) -> String) -> String {
        let body = encoded
            .lines()
            .filter(|line| !line.starts_with("checksum\t"))
            .map(rewrite)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        format!("{body}checksum\t{}\n", content_digest(body.as_bytes()).0)
    }

    pub(super) struct CanonicalFixturePath(PathBuf);

    impl std::ops::Deref for CanonicalFixturePath {
        type Target = Path;

        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }

    impl AsRef<Path> for CanonicalFixturePath {
        fn as_ref(&self) -> &Path {
            &self.0
        }
    }

    #[test]
    fn v9_canonical_surfaces_return_typed_unsupported_format() {
        let path = unique_path("v9_refusal");
        let nodes = vec![NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([("name".to_string(), Value::String("alice".to_string()))]),
        }];
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig::default())
            .write(
                &path,
                ManifestGeneration(1),
                &nodes,
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        let encoded_manifest = manifest.encode().unwrap();

        // 1. v9 manifest header ("HAWDB_CANONICAL_MANIFEST_V1")
        let v1_manifest = reseal_manifest(&encoded_manifest, |line| {
            if line == MANIFEST_FORMAT {
                "HAWDB_CANONICAL_MANIFEST_V1".to_string()
            } else {
                line.to_string()
            }
        });
        let err = CanonicalSegmentManifest::decode(&v1_manifest).unwrap_err();
        assert!(matches!(
            err,
            CanonicalSegmentError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::CANONICAL_SEGMENT_FORMAT,
                    found: 1,
                    supported: 2,
                }
            )
        ));
        assert!(!canonical_error_requires_poison(&err));
        let hawdb_err = hawdb_core::HawDBError::from_storage_error(err);
        assert!(matches!(
            hawdb_err,
            hawdb_core::HawDBError::UnsupportedStorageFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::CANONICAL_SEGMENT_FORMAT,
                    found: 1,
                    supported: 2,
                }
            )
        ));
        assert_eq!(hawdb_err.code(), "unsupported_storage_format");
        assert!(!hawdb_err.is_retryable());

        // 2. v9 artifact magic ("HAWDBCANONICAL01")
        let mut artifact_bytes = std::fs::read(&path).unwrap();
        artifact_bytes[..16].copy_from_slice(b"HAWDBCANONICAL01");
        std::fs::write(&path, &artifact_bytes).unwrap();
        let mut v1_artifact_manifest = manifest.clone();
        let digest = hawdb_integrity::integrity_digest(&artifact_bytes);
        v1_artifact_manifest.artifact_digest = ContentDigest(u64::from(digest.crc32c.get()));
        v1_artifact_manifest.artifact_sha256 = digest.sha256;
        let err = CanonicalSegmentReader::open(
            &path,
            v1_artifact_manifest,
            Arc::new(SegmentCache::new(0)),
            StoreId(91),
            NonZeroU64::new(1024 * 1024).unwrap(),
        )
        .unwrap_err();
        assert!(matches!(
            err,
            CanonicalSegmentError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::CANONICAL_SEGMENT_FORMAT,
                    found: 1,
                    supported: 2,
                }
            )
        ));

        // 3. v9 segment magic ("SKNSEG01")
        let mut v1_seg = vec![0u8; 64];
        v1_seg[..8].copy_from_slice(b"SKNSEG01");
        let dummy_desc = CanonicalSegmentDescriptor {
            kind: CanonicalSegmentKind::Nodes,
            segment_id: 1,
            offset: 24,
            length: NonZeroU64::new(64).unwrap(),
            content_digest: ContentDigest(0),
            record_count: 1,
            min_record_id: 1,
            max_record_id: 1,
            source_endpoint_bloom: CanonicalEndpointBloom::default(),
            target_endpoint_bloom: CanonicalEndpointBloom::default(),
            node_property_bloom: CanonicalEndpointBloom::default(),
            node_label_bloom: CanonicalEndpointBloom::default(),
        };
        let err =
            SegmentRecordCursor::new(&v1_seg, ManifestGeneration(1), &dummy_desc).unwrap_err();
        assert!(matches!(
            err,
            CanonicalSegmentError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::CANONICAL_SEGMENT_FORMAT,
                    found: 1,
                    supported: 2,
                }
            )
        ));

        // 4. v9 descriptor magic ("SKCNSDS1")
        let mut v1_desc_value = Vec::new();
        v1_desc_value.extend_from_slice(b"SKCNSDS1");
        v1_desc_value.extend_from_slice(&2u16.to_le_bytes());
        v1_desc_value.extend_from_slice(&[0u8; 64]);
        let key = dummy_desc.descriptor_tree_key();
        let err = CanonicalSegmentDescriptor::decode_descriptor_tree_entry_selected(
            &key,
            &v1_desc_value,
            false,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            CanonicalSegmentError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::CANONICAL_SEGMENT_FORMAT,
                    found: 1,
                    supported: 3,
                }
            )
        ));

        remove_fixture(&path, ManifestGeneration(1));
    }

    #[test]
    fn compact_v10_canonical_round_trip_property_all_types_persisted_offset_index_and_boundaries() {
        use hawdb_core::temporal;
        let path = unique_path("v10_roundtrip_all");
        let all_values = vec![
            Value::Null,
            Value::Bool(false),
            Value::Bool(true),
            Value::Int(i64::MIN),
            Value::Int(-1_000_000_000_000),
            Value::Int(-65),
            Value::Int(-1),
            Value::Int(0),
            Value::Int(1),
            Value::Int(63),
            Value::Int(64),
            Value::Int(i64::MAX),
            Value::Float(-0.0),
            Value::Float(0.0),
            Value::Float(f64::MIN_POSITIVE),
            Value::Float(f64::MAX),
            Value::Decimal("-9007199254740993.0100".parse().unwrap()),
            Value::String(String::new()),
            Value::String("ascii".to_string()),
            Value::String("多字节UTF8🚀".repeat(25)),
            Value::Binary(vec![]),
            Value::Binary(vec![0, 127, 128, 255]),
            Value::Uuid(hawdb_core::Uuid::from_bytes([0xab; 16])),
            Value::Vector(hawdb_core::Vector::new(&[0.0, -1.5, 3.25, 42.0]).unwrap()),
            Value::Date(temporal::Date::MIN),
            Value::Date(temporal::parse_date("1970-01-01").unwrap()),
            Value::Date(temporal::parse_date("2026-10-30").unwrap()),
            Value::Date(temporal::Date::MAX),
            Value::LocalTime(temporal::parse_local_time("00:00:00.000000001").unwrap()),
            Value::LocalDateTime(temporal::parse_local_datetime("-0001-12-31T23:59:59").unwrap()),
            Value::DateTime(temporal::parse_datetime("2026-10-30T10:00:00Z").unwrap()),
            Value::DateTime(temporal::parse_datetime("2026-10-30T12:00:00+02:00").unwrap()),
            Value::DateTime(
                temporal::parse_datetime("2026-10-30T12:00:00.000000001+02:00").unwrap(),
            ),
            Value::DateTime(
                temporal::parse_datetime("1969-12-31T23:59:59.999999999-14:00").unwrap(),
            ),
            Value::duration(temporal::parse_duration("P1Y2M3DT4H5M6.000000007S").unwrap()),
            Value::List(vec![
                Value::Int(-7),
                Value::String("nested".to_string()),
                Value::DateTime(
                    temporal::parse_datetime("2026-10-30T12:00:00.123456789Z").unwrap(),
                ),
            ]),
            Value::Map(BTreeMap::from([
                ("k1".to_string(), Value::Int(i64::MIN)),
                ("k2".to_string(), Value::Bool(true)),
            ])),
        ];

        // 210 dense + sparse + u64::MAX nodes crossing 3 persisted offset index boundaries (64, 128, 192).
        let mut nodes = Vec::new();
        for i in 0..207u64 {
            let id = if i < 140 {
                1000 + i // dense run crossing 64 and 128
            } else {
                10_000 + (i - 140) * 17 // sparse run crossing 192
            };
            let v1 = all_values[(i as usize) % all_values.len()].clone();
            let v2 = all_values[((i as usize) * 7 + 3) % all_values.len()].clone();
            nodes.push(NodeRecord {
                id: NodeId(id),
                labels: BTreeSet::from([LabelId((i % 5) as u32 + 1), LabelId(100)]),
                properties: BTreeMap::from([
                    ("primary".to_string(), v1),
                    ("secondary".to_string(), v2),
                    ("seq".to_string(), Value::Int(i as i64 - 100)),
                ]),
            });
        }
        for id in [u64::MAX - 2, u64::MAX - 1, u64::MAX] {
            nodes.push(NodeRecord {
                id: NodeId(id),
                labels: BTreeSet::from([LabelId(u32::MAX)]),
                properties: BTreeMap::from([("max".to_string(), Value::Int(i64::MAX))]),
            });
        }

        // 150 relationships crossing 2 persisted offset index boundaries (64, 128).
        let mut rels = Vec::new();
        for i in 0..150u64 {
            let id = if i < 147 {
                500 + i
            } else {
                u64::MAX - (149 - i)
            };
            rels.push(RelRecord {
                id: RelId(id),
                source: nodes[(i as usize) % nodes.len()].id,
                target: nodes[((i as usize) * 3 + 1) % nodes.len()].id,
                rel_type: RelTypeId((i % 4) as u32 + 1),
                properties: BTreeMap::from([(
                    "val".to_string(),
                    all_values[(i as usize) % all_values.len()].clone(),
                )]),
            });
        }

        // Large target_segment_bytes so all 210 nodes live in ONE segment (> 3x 64-record stride).
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            ..CanonicalSegmentConfig::default()
        };
        let manifest = CanonicalSegmentWriter::new(config)
            .write(&path, ManifestGeneration(7), &nodes, &rels)
            .unwrap();
        assert_eq!(manifest.node_segment_count, 1);
        assert_eq!(manifest.relationship_segment_count, 1);

        // Verify both uncached (forces persisted offset index seek directly) and cached (adaptive directory).
        for cache_bytes in [0u64, 8 * 1024 * 1024] {
            let reader = CanonicalSegmentReader::open(
                &path,
                manifest.clone(),
                Arc::new(SegmentCache::new(cache_bytes)),
                StoreId(92),
                NonZeroU64::new(8 * 1024 * 1024).unwrap(),
            )
            .unwrap();
            reader.deep_scrub().unwrap();

            // Check every node (including boundaries 0, 63, 64, 65, 127, 128, 191, 192, u64::MAX)
            for expected in &nodes {
                let actual = reader.get_node(expected.id).unwrap().unwrap();
                assert_eq!(actual.id, expected.id);
                assert_eq!(actual.labels, expected.labels);
                assert_eq!(actual.properties, expected.properties);
            }
            // Check absent keys around boundaries
            for missing in [0, 999, 1140, 10_001, u64::MAX - 3] {
                assert!(reader.get_node(NodeId(missing)).unwrap().is_none());
            }
            // Check every relationship
            for expected in &rels {
                let actual = reader.get_relationship(expected.id).unwrap().unwrap();
                assert_eq!(actual, *expected);
            }
            assert!(reader.get_relationship(RelId(499)).unwrap().is_none());
            assert!(reader.get_relationship(RelId(700)).unwrap().is_none());

            // Full scan parity
            let mut scanned_nodes = Vec::new();
            reader
                .scan_nodes(|n| {
                    scanned_nodes.push(n);
                    Ok(())
                })
                .unwrap();
            assert_eq!(scanned_nodes.len(), nodes.len());
            for (a, e) in scanned_nodes.iter().zip(&nodes) {
                assert_eq!(a.id, e.id);
                assert_eq!(a.labels, e.labels);
                assert_eq!(a.properties, e.properties);
            }
        }

        remove_fixture(&path, ManifestGeneration(7));
    }

    #[test]
    fn compact_v10_canonical_corruption_and_decoder_fuzz_fail_closed_without_panic() {
        let path = unique_path("v10_fuzz");
        let nodes: Vec<NodeRecord> = (0..135u64)
            .map(|i| NodeRecord {
                id: NodeId(10 + i * 2),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([
                    ("i".to_string(), Value::Int(i as i64 - 50)),
                    ("s".to_string(), Value::String(format!("row-{i}"))),
                ]),
            })
            .collect();
        let config = CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
            ..CanonicalSegmentConfig::default()
        };
        let manifest = CanonicalSegmentWriter::new(config)
            .write(
                &path,
                ManifestGeneration(3),
                &nodes,
                std::iter::empty::<RelRecord>(),
            )
            .unwrap();
        let artifact = std::fs::read(&path).unwrap();
        let valid_segment = artifact[24..].to_vec();
        let key_table = Some(manifest.property_keys.as_slice());

        // Sanity: valid segment decodes cleanly via fuzz entry point.
        assert_eq!(
            decode_canonical_segment_for_fuzz(&valid_segment, key_table).unwrap(),
            nodes.len() as u64
        );

        // 1. Corrupt persisted offset index entry (last 4 bytes of segment).
        let mut bad_offset_index = valid_segment.clone();
        let last = bad_offset_index.len() - 1;
        bad_offset_index[last] ^= 0x01;
        assert!(matches!(
            decode_canonical_segment_for_fuzz(&bad_offset_index, key_table),
            Err(CanonicalSegmentError::Corrupt(_))
        ));

        // 2. Trailing byte after persisted offset index.
        let mut trailing = valid_segment.clone();
        trailing.push(0x00);
        assert!(matches!(
            decode_canonical_segment_for_fuzz(&trailing, key_table),
            Err(CanonicalSegmentError::Corrupt(_))
        ));

        // 3. Truncated at every header/body/index boundary prefix.
        for cut in [
            0usize,
            1,
            8,
            28,
            29,
            30,
            valid_segment.len() - 8,
            valid_segment.len() - 1,
        ] {
            assert!(decode_canonical_segment_for_fuzz(&valid_segment[..cut], key_table).is_err());
        }

        // 4. Deterministic 2,000-case fuzz: arbitrary bytes + mutated valid segments.
        let mut seed = 0x51a7_c0de_2026_1030u64;
        let next_u64 = |state: &mut u64| {
            *state ^= *state << 13;
            *state ^= *state >> 7;
            *state ^= *state << 17;
            *state
        };
        let mut arbitrary_rejected = 0usize;
        for _ in 0..1_000 {
            let len = (next_u64(&mut seed) % 256) as usize;
            let mut buf = vec![0u8; len];
            for byte in &mut buf {
                *byte = (next_u64(&mut seed) & 0xff) as u8;
            }
            if decode_canonical_segment_for_fuzz(&buf, key_table).is_err() {
                arbitrary_rejected += 1;
            }
        }
        assert_eq!(arbitrary_rejected, 1_000);

        let mut mutated_rejected = 0usize;
        for _ in 0..1_000 {
            let mut mutated = valid_segment.clone();
            let flips = 1 + (next_u64(&mut seed) % 4) as usize;
            for _ in 0..flips {
                let pos = (next_u64(&mut seed) as usize) % mutated.len();
                let mask = 1u8 << ((next_u64(&mut seed) % 8) as u8);
                mutated[pos] ^= mask;
            }
            if decode_canonical_segment_for_fuzz(&mutated, key_table).is_err() {
                mutated_rejected += 1;
            }
        }
        assert!(
            mutated_rejected > 700,
            "expected most mutated segments to fail closed, rejected {mutated_rejected}/1000"
        );

        remove_fixture(&path, ManifestGeneration(3));
    }

    impl From<&CanonicalFixturePath> for PathBuf {
        fn from(path: &CanonicalFixturePath) -> Self {
            path.0.clone()
        }
    }

    impl Drop for CanonicalFixturePath {
        fn drop(&mut self) {
            for owned in [
                self.0.clone(),
                self.0.with_extension("descriptors.pages.hawdb"),
                self.0.with_extension("descriptors.root.hawdb"),
            ] {
                let _ = std::fs::remove_file(owned);
            }
        }
    }

    #[test]
    fn scan_nodes_by_property_prefilter_preserves_value_equality_spills_and_errors() {
        use hawdb_core::Decimal;

        let path = unique_path("prefilter_parity");
        let spill_path = unique_path("prefilter_parity_spills");
        let spill_paths = GraphDescriptorTreePaths::new(
            spill_path.with_extension("descriptors.pages.hawdb"),
            spill_path.with_extension("descriptors.root.hawdb"),
        );
        let large_a = "a".repeat(8 * 1024);
        let large_b = "b".repeat(8 * 1024);
        let dt_utc = Value::DateTime(
            hawdb_core::temporal::codec::datetime_from_parts(1_700_000_000_000_000, 0, 0).unwrap(),
        );
        let dt_plus1 = Value::DateTime(
            hawdb_core::temporal::codec::datetime_from_parts(1_700_000_000_000_000, 0, 3600)
                .unwrap(),
        );
        let dec = Value::Decimal(Decimal::new(12345, 2).unwrap());
        let dec_scale_2 = Value::Decimal(Decimal::new(100, 2).unwrap());
        let dec_scale_1 = Value::Decimal(Decimal::new(10, 1).unwrap());
        let nodes = vec![
            NodeRecord {
                id: NodeId(1),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), Value::Float(-0.0))]),
            },
            NodeRecord {
                id: NodeId(2),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), Value::Float(0.0))]),
            },
            NodeRecord {
                id: NodeId(3),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), Value::Float(f64::NAN))]),
            },
            NodeRecord {
                id: NodeId(4),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), Value::Int(1))]),
            },
            NodeRecord {
                id: NodeId(5),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), Value::Float(1.0))]),
            },
            NodeRecord {
                id: NodeId(6),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), dec.clone())]),
            },
            NodeRecord {
                id: NodeId(7),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), dt_utc.clone())]),
            },
            NodeRecord {
                id: NodeId(8),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([(
                    "v".to_string(),
                    Value::List(vec![Value::Int(1), dt_utc.clone()]),
                )]),
            },
            NodeRecord {
                id: NodeId(9),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), Value::String(large_a.clone()))]),
            },
            NodeRecord {
                id: NodeId(10),
                labels: BTreeSet::from([LabelId(2)]),
                properties: BTreeMap::from([("v".to_string(), Value::String(large_b))]),
            },
            NodeRecord {
                id: NodeId(11),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), dec_scale_2.clone())]),
            },
            NodeRecord {
                id: NodeId(12),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), dec_scale_1)]),
            },
        ];
        let spill_config = PropertySpillConfig {
            spill_threshold_bytes: NonZeroU64::new(1024).unwrap(),
            target_block_bytes: NonZeroU64::new(16 * 1024).unwrap(),
            max_value_bytes: NonZeroU64::new(32 * 1024).unwrap(),
        };
        let (manifest, spill_output) = CanonicalSegmentWriter::new(CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(64 * 1024).unwrap(),
            max_record_bytes: NonZeroU64::new(64 * 1024).unwrap(),
        })
        .write_fallible_with_property_spills(
            &path,
            ManifestGeneration(1),
            nodes.into_iter().map(Ok),
            std::iter::empty(),
            PropertySpillWriteOptions {
                artifact_path: &spill_path,
                source_commit_epoch: 1,
                config: spill_config,
                descriptor_tree: PersistentPropertySpillDescriptorTree::new(
                    spill_paths.clone(),
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            },
        )
        .unwrap();
        assert!(spill_output.manifest.value_count >= 2);
        let spills = PropertySpillReader::open(
            &spill_path,
            spill_output.manifest,
            PersistentPropertySpillDescriptorTree::new(
                spill_paths.clone(),
                GraphDescriptorTreeBuildConfig::default(),
            ),
            Arc::new(SegmentCache::new(64 * 1024)),
            StoreId(41),
            NonZeroU64::new(32 * 1024).unwrap(),
        )
        .unwrap();
        let reader = CanonicalSegmentReader::open_with_property_spills(
            &path,
            manifest,
            Arc::new(SegmentCache::new(64 * 1024)),
            StoreId(41),
            NonZeroU64::new(64 * 1024).unwrap(),
            spills,
        )
        .unwrap();

        let cases = [
            (LabelId(1), Value::Float(-0.0), vec![NodeId(1)]),
            (LabelId(1), Value::Float(0.0), vec![NodeId(2)]),
            (LabelId(1), Value::Float(f64::NAN), vec![NodeId(3)]),
            (LabelId(1), Value::Int(1), vec![NodeId(4)]),
            (LabelId(1), Value::Float(1.0), vec![NodeId(5)]),
            (LabelId(1), dec, vec![NodeId(6)]),
            (LabelId(1), dec_scale_2, vec![NodeId(11), NodeId(12)]),
            (LabelId(1), dt_utc.clone(), vec![NodeId(7)]),
            (
                LabelId(1),
                Value::List(vec![Value::Int(1), dt_utc.clone()]),
                vec![NodeId(8)],
            ),
            (LabelId(1), Value::String(large_a), vec![NodeId(9)]),
        ];
        for (label, target, expected_ids) in cases {
            let mut found = Vec::new();
            let (report, control) = reader
                .scan_nodes_by_property_control(label, "v", &target, |node| {
                    found.push(node.id);
                    Ok(CanonicalScanControl::Continue)
                })
                .unwrap();
            assert_eq!(control, CanonicalScanControl::Continue);
            assert_eq!(found, expected_ids, "mismatch for target {target:?}");
            assert_eq!(report.records_decoded, expected_ids.len() as u64);
        }

        // Equal UTC instants with different offsets are distinct under
        // `temporal::datetime_cmp` (`Value::eq`), so cross-TZ lookup must miss.
        let mut cross_tz = Vec::new();
        let (report, _) = reader
            .scan_nodes_by_property_control(LabelId(1), "v", &dt_plus1, |node| {
                cross_tz.push(node.id);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert!(cross_tz.is_empty());
        assert_eq!(report.records_decoded, 0);

        // Absent property key returns empty without decoding any record.
        let mut missing = Vec::new();
        let (report, _) = reader
            .scan_nodes_by_property_control(LabelId(1), "absent", &Value::Int(1), |node| {
                missing.push(node.id);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert!(missing.is_empty());
        assert_eq!(report.records_decoded, 0);

        // Trailing bytes corruption still fails closed.
        let mut bad_payload = encode_node_with_property_spills(
            &NodeRecord {
                id: NodeId(1),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), Value::Int(1))]),
            },
            None,
            None,
        )
        .unwrap();
        bad_payload.push(0xaa);
        let mut encoded_one = Vec::new();
        encode_standalone_value_into(&Value::Int(1), &mut encoded_one).unwrap();
        assert!(node_payload_matches_property(
            &bad_payload,
            &NodePropertyFilter {
                label_id: LabelId(1),
                property: "v",
                target_key_id: None,
                value: &Value::Int(1),
                encoded: &encoded_one,
                needs_decoded_eq: false,
                property_spills: None,
                property_keys: None,
            },
        )
        .is_err());

        drop(reader);
        remove_fixture(&path, ManifestGeneration(1));
        for owned in [
            spill_path.to_path_buf(),
            spill_paths.page_artifact,
            spill_paths.root_manifest,
        ] {
            let _ = std::fs::remove_file(owned);
        }
    }

    pub(super) fn unique_path(name: &str) -> CanonicalFixturePath {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        CanonicalFixturePath(
            std::env::temp_dir().join(format!("hawdb-canonical-{name}-{nonce}.hawdb")),
        )
    }

    fn remove_fixture(path: &Path, generation: ManifestGeneration) {
        let descriptor_tree =
            PersistentCanonicalSegmentDescriptorTree::for_artifact(path, generation);
        let (descriptor_paths, _) = descriptor_tree.into_parts();
        for owned in [
            path.to_path_buf(),
            descriptor_paths.page_artifact,
            descriptor_paths.root_manifest,
        ] {
            match std::fs::remove_file(owned) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("failed to remove canonical fixture: {error}"),
            }
        }
    }

    #[test]
    fn monotonic_property_key_checks_handle_sorted_out_of_order_and_duplicate_keys() {
        let dict = vec!["a".to_string(), "b".to_string(), "c".to_string()];

        let encode_dict_props = |ids: &[u32]| {
            let mut out = Vec::new();
            encode_varint_u32(ids.len() as u32, &mut out);
            for &id in ids {
                encode_varint_u32(id, &mut out);
                out.push(0); // Value::Null
            }
            out
        };
        let encode_raw_props = |keys: &[&str]| {
            let mut out = Vec::new();
            encode_varint_u32(keys.len() as u32, &mut out);
            for &key in keys {
                encode_varint_u32(key.len() as u32, &mut out);
                out.extend_from_slice(key.as_bytes());
                out.push(0); // Value::Null
            }
            out
        };
        let encode_nested_map = |keys: &[&str]| {
            let mut out = vec![6]; // tag 6 = Map
            encode_varint_u32(keys.len() as u32, &mut out);
            for &key in keys {
                encode_varint_u32(key.len() as u32, &mut out);
                out.extend_from_slice(key.as_bytes());
                out.push(0); // Value::Null
            }
            out
        };

        // Dict-encoded validation & projected decode.
        for ids in [&[0, 1, 2][..], &[2, 0, 1][..]] {
            let buf = encode_dict_props(ids);
            validate_record_property_payload(&mut SliceCursor::new(&buf), Some(&dict), None)
                .unwrap();
            let req = BTreeSet::from(["b".to_string()]);
            let (props, _) = decode_projected_record_properties_inner(
                &mut SliceCursor::new(&buf),
                None,
                Some(&dict),
                &req,
                false,
            )
            .unwrap();
            assert_eq!(props.get("b"), Some(&Value::Null));
        }
        for bad_ids in [&[1, 1][..], &[2, 0, 2][..]] {
            let buf = encode_dict_props(bad_ids);
            assert!(validate_record_property_payload(
                &mut SliceCursor::new(&buf),
                Some(&dict),
                None
            )
            .is_err());
            let req = BTreeSet::new();
            assert!(decode_projected_record_properties_inner(
                &mut SliceCursor::new(&buf),
                None,
                Some(&dict),
                &req,
                false,
            )
            .is_err());
        }

        // Raw-keyed validation, projected decode, and nested map validation.
        for keys in [&["a", "b", "c"][..], &["c", "a", "b"][..]] {
            let buf = encode_raw_props(keys);
            validate_record_property_payload(&mut SliceCursor::new(&buf), None, None).unwrap();
            let req = BTreeSet::from(["b".to_string()]);
            let (props, _) = decode_projected_record_properties_inner(
                &mut SliceCursor::new(&buf),
                None,
                None,
                &req,
                false,
            )
            .unwrap();
            assert_eq!(props.get("b"), Some(&Value::Null));
            let map_buf = encode_nested_map(keys);
            validate_encoded_value(&mut SliceCursor::new(&map_buf), 1, None).unwrap();
        }
        for bad_keys in [&["b", "b"][..], &["c", "a", "c"][..]] {
            let buf = encode_raw_props(bad_keys);
            assert!(
                validate_record_property_payload(&mut SliceCursor::new(&buf), None, None).is_err()
            );
            let req = BTreeSet::new();
            assert!(decode_projected_record_properties_inner(
                &mut SliceCursor::new(&buf),
                None,
                None,
                &req,
                false,
            )
            .is_err());
            let map_buf = encode_nested_map(bad_keys);
            assert!(validate_encoded_value(&mut SliceCursor::new(&map_buf), 1, None).is_err());
        }
    }

    #[test]
    fn scan_node_ids_control_matches_projected_scan_and_rejects_corruption() {
        let path = unique_path("scan_node_ids_parity");
        let nodes = (1u64..=10)
            .map(|i| NodeRecord {
                id: NodeId(i),
                labels: BTreeSet::from([LabelId(1), LabelId(2)]),
                properties: BTreeMap::from([
                    ("id".to_string(), Value::Int(i as i64)),
                    ("name".to_string(), Value::String(format!("n{i}"))),
                ]),
            })
            .collect::<Vec<_>>();
        let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig {
            target_segment_bytes: NonZeroU64::new(64 * 1024).unwrap(),
            max_record_bytes: NonZeroU64::new(64 * 1024).unwrap(),
        })
        .write_fallible(
            &path,
            ManifestGeneration(1),
            nodes.into_iter().map(Ok),
            std::iter::empty(),
        )
        .unwrap();
        let reader = CanonicalSegmentReader::open(
            &path,
            manifest,
            Arc::new(SegmentCache::new(64 * 1024)),
            StoreId(42),
            NonZeroU64::new(64 * 1024).unwrap(),
        )
        .unwrap();

        let empty = BTreeSet::new();
        let mut expected = Vec::new();
        reader
            .scan_projected_nodes_control(&empty, |node| {
                expected.push(node.id);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        let mut actual = Vec::new();
        let (report, control) = reader
            .scan_node_ids_control(|id| {
                actual.push(id);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        assert_eq!(control, CanonicalScanControl::Continue);
        assert_eq!(actual, expected);
        assert_eq!(report.records_decoded, expected.len() as u64);

        // Early stop is honored.
        let mut stopped = Vec::new();
        let (_, control) = reader
            .scan_node_ids_control(|id| {
                stopped.push(id);
                Ok(if stopped.len() == 3 {
                    CanonicalScanControl::Stop
                } else {
                    CanonicalScanControl::Continue
                })
            })
            .unwrap();
        assert_eq!(control, CanonicalScanControl::Stop);
        assert_eq!(stopped, vec![NodeId(1), NodeId(2), NodeId(3)]);

        // Trailing byte corruption fails closed identically to full validation.
        let mut bad_payload = encode_node_with_property_spills(
            &NodeRecord {
                id: NodeId(1),
                labels: BTreeSet::from([LabelId(1)]),
                properties: BTreeMap::from([("v".to_string(), Value::Int(1))]),
            },
            None,
            None,
        )
        .unwrap();
        bad_payload.push(0xaa);
        assert!(matches!(
            validate_canonical_record_payload(CanonicalSegmentKind::Nodes, &bad_payload, None, None),
            Err(CanonicalSegmentError::Corrupt(ref msg)) if msg.contains("trailing")
        ));

        remove_fixture(&path, ManifestGeneration(1));
    }

    #[test]
    fn descriptor_tree_key_bytes_and_placeholder_bloom_decode_without_heap_allocations() {
        let descriptor = CanonicalSegmentDescriptor {
            segment_id: 42,
            kind: CanonicalSegmentKind::Relationships,
            offset: 24,
            length: NonZeroU64::new(128).unwrap(),
            content_digest: ContentDigest(0x1234_5678),
            min_record_id: 10,
            max_record_id: 99,
            record_count: 17,
            source_endpoint_bloom: CanonicalEndpointBloom::from_keys(&[1, 2, 3]),
            target_endpoint_bloom: CanonicalEndpointBloom::from_keys(&[4, 5, 6]),
            node_property_bloom: CanonicalEndpointBloom::default(),
            node_label_bloom: CanonicalEndpointBloom::default(),
        };
        let key_bytes = descriptor.descriptor_tree_key_bytes();
        assert_eq!(
            key_bytes.as_slice(),
            descriptor.descriptor_tree_key().as_slice()
        );

        let node_desc = CanonicalSegmentDescriptor {
            kind: CanonicalSegmentKind::Nodes,
            ..descriptor.clone()
        };
        assert_eq!(
            node_desc.descriptor_tree_key_bytes().as_slice(),
            node_desc.descriptor_tree_key().as_slice()
        );

        let encoded = descriptor.encode_descriptor_tree_value().unwrap();
        let full = CanonicalSegmentDescriptor::decode_descriptor_tree_entry_selected(
            &key_bytes, &encoded, true,
        )
        .unwrap();
        assert_eq!(full, descriptor);

        let obs = crate::test_allocator::AllocationObservation::start_all();
        let shallow = CanonicalSegmentDescriptor::decode_descriptor_tree_entry_selected(
            &key_bytes, &encoded, false,
        )
        .unwrap();
        let stats = obs.finish_stats();
        assert_eq!(
            stats.allocations, 0,
            "shallow descriptor decode allocated on heap: {stats:?}"
        );
        assert_eq!(shallow.segment_id, descriptor.segment_id);
        assert_eq!(shallow.kind, descriptor.kind);
        assert_eq!(shallow.offset, descriptor.offset);
        assert_eq!(shallow.length, descriptor.length);
        assert_eq!(shallow.content_digest, descriptor.content_digest);
        assert_eq!(shallow.min_record_id, descriptor.min_record_id);
        assert_eq!(shallow.max_record_id, descriptor.max_record_id);
        assert_eq!(shallow.record_count, descriptor.record_count);
        assert_eq!(shallow.source_endpoint_bloom.bit_len(), 0);
        assert_eq!(
            shallow
                .source_endpoint_bloom
                .estimated_false_positive_rate(),
            0.0
        );
        assert!(shallow.source_endpoint_bloom.might_contain(123));

        // Mismatched key and corrupt bloom header still fail closed.
        let mut wrong_key = key_bytes;
        wrong_key[16] ^= 1;
        assert!(
            CanonicalSegmentDescriptor::decode_descriptor_tree_entry_selected(
                &wrong_key, &encoded, false
            )
            .is_err()
        );

        let mut bad_bloom = encoded;
        bad_bloom[DESCRIPTOR_VALUE_FIXED_BYTES] = 0; // hash_count == 0
        assert!(
            CanonicalSegmentDescriptor::decode_descriptor_tree_entry_selected(
                &key_bytes, &bad_bloom, false
            )
            .is_err()
        );
    }
}
