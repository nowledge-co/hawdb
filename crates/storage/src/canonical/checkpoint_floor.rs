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

//! The fixed governor-charged working memory of one checkpoint's canonical
//! stage, derived from the segment and spill limits (#2081 follow-up).
//!
//! Every term is a bound that one segment's state cannot exceed; none grows
//! with the number of segments or with store size. The canonical stage runs
//! before the relational, adjacency and property-projection stages and
//! releases its buffers first, so its peak is not added to theirs.
//!
//! Not covered (data-dependent; charged incrementally beyond this floor):
//! - A single record larger than the target segment. It is written alone into
//!   an empty segment: its encoded payload and a buffer of the same size, at
//!   most `2 * max_record_bytes` (see [`CanonicalCheckpointWriterFloor::oversized_record_bound`]).
//! - A spilled value larger than the spill block, likewise bounded by
//!   `PropertySpillConfig::max_value_bytes`.
//! - Node bloom keys beyond the key-array term: one 8-byte key per
//!   (label, property) pair, so nodes averaging fewer than 18 encoded bytes per
//!   pair can exceed it.

use super::{CanonicalSegmentConfig, BLOOM_MAX_WORDS};
use crate::graph_descriptor_page::{
    DEFAULT_GRAPH_DESCRIPTOR_PAGE_BYTES, DEFAULT_GRAPH_DESCRIPTOR_VALUE_BYTES,
};
use crate::property_spill::PropertySpillConfig;

/// The smallest canonical relationship record: 12 framing bytes (record id
/// and payload length), a 20-byte header (source, target, type) and a 4-byte
/// property count. It bounds the records, and so the endpoint keys, per segment.
pub const MIN_CANONICAL_RELATIONSHIP_RECORD_BYTES: u64 = 12 + 20 + 4;

/// Endpoint key arrays per relationship segment: source and target.
const ENDPOINT_KEY_ARRAYS: u64 = 2;

/// The canonical stage's fixed working-memory terms, in bytes.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanonicalCheckpointWriterFloor {
    /// The segment record buffer while its capacity grows: the old buffer
    /// (below `target_segment_bytes`) and its doubled replacement (below twice
    /// that) are both charged until the copy completes
    /// (`accumulator/record_push.rs`, `vector_capacity`). A record is appended
    /// to a non-empty segment only while the segment stays within the target,
    /// so the encoded record payload (`record.rs`, `CheckpointBytes`) is
    /// already inside this bound: old + new + payload < 3 x target.
    pub record_buffer: u64,
    /// Source and target endpoint key arrays of one relationship segment
    /// (`record_push.rs` phases 4-5): one 8-byte key each per record, at most
    /// `target / MIN_CANONICAL_RELATIONSHIP_RECORD_BYTES` records, and a
    /// doubled capacity each. A key array's own growth copy happens while the
    /// record buffer holds no old copy, so it fits beside this term. Node
    /// label/property keys (`node_properties.rs`) share the term.
    pub key_arrays: u64,
    /// The open descriptor-tree page the segment descriptors are appended to
    /// (`graph_descriptor_tree` builder, `DEFAULT_GRAPH_DESCRIPTOR_PAGE_BYTES`).
    pub descriptor_page: u64,
    /// The four per-segment Bloom filters built at flush, each at most
    /// `BLOOM_MAX_WORDS` words (`checkpoint_flush.rs`).
    pub blooms: u64,
    /// The pending encoded segment descriptor value
    /// (`DEFAULT_GRAPH_DESCRIPTOR_VALUE_BYTES`; `checkpoint_writer/descriptor.rs`).
    pub descriptor_value: u64,
    /// The pending property spill block: spilled values are charged
    /// (`CheckpointBytes`) until their block of `target_block_bytes` flushes
    /// (`property_spill.rs`).
    pub spill_block: u64,
    /// The oversized single-record case excluded from [`Self::total`]: the
    /// encoded payload and an exactly sized buffer, each at most
    /// `max_record_bytes`.
    pub oversized_record_bound: u64,
}

impl CanonicalCheckpointWriterFloor {
    /// Derives every term from the segment and spill configuration.
    pub const fn new(segment: CanonicalSegmentConfig, spill: PropertySpillConfig) -> Self {
        let target = segment.target_segment_bytes.get();
        let records_per_segment = target.div_ceil(MIN_CANONICAL_RELATIONSHIP_RECORD_BYTES);
        Self {
            record_buffer: 3 * target,
            key_arrays: ENDPOINT_KEY_ARRAYS * 2 * 8 * records_per_segment,
            descriptor_page: DEFAULT_GRAPH_DESCRIPTOR_PAGE_BYTES as u64,
            blooms: 4 * BLOOM_MAX_WORDS as u64 * 8,
            descriptor_value: DEFAULT_GRAPH_DESCRIPTOR_VALUE_BYTES as u64,
            spill_block: spill.target_block_bytes.get(),
            oversized_record_bound: 2 * segment.max_record_bytes.get(),
        }
    }

    /// The default segment and spill configuration's floor.
    pub const DEFAULT: Self = Self::new(
        CanonicalSegmentConfig::DEFAULT,
        PropertySpillConfig::DEFAULT,
    );

    /// The stage's peak: the larger of its two moments, plus what persists
    /// across both.
    ///
    /// - Growth copy: old + doubled record buffer (`record_buffer`).
    /// - Segment flush: the full record buffer, at most two thirds of
    ///   `record_buffer` since no growth copy is live, with the Blooms and the
    ///   descriptor value built for the flush.
    ///
    /// Key arrays, the open descriptor page and the pending spill block
    /// persist through both moments. Every term can reach its bound in the
    /// same segment (a first record that leaves the doubled capacity just
    /// under the target, then minimal records, spilled values pending), so
    /// the sum is the real upper bound of the canonical stage.
    pub const fn total(&self) -> u64 {
        let flush = self.record_buffer / 3 * 2 + self.blooms + self.descriptor_value;
        let moment = if flush > self.record_buffer {
            flush
        } else {
            self.record_buffer
        };
        moment + self.key_arrays + self.descriptor_page + self.spill_block
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroU64;

    #[test]
    fn floor_terms_follow_the_segment_and_spill_configuration() {
        let default = CanonicalCheckpointWriterFloor::DEFAULT;
        assert_eq!(
            default,
            CanonicalCheckpointWriterFloor::new(
                CanonicalSegmentConfig::default(),
                PropertySpillConfig::default()
            )
        );
        assert_eq!(default.record_buffer, 3 * 4 * 1024 * 1024);
        assert_eq!(default.key_arrays, 32 * (4 * 1024 * 1024u64).div_ceil(36));
        assert_eq!(default.spill_block, 1024 * 1024);
        // Flush-time Blooms and descriptor value never coincide with the
        // growth copy; at the default target the growth copy is larger.
        assert_eq!(
            default.total(),
            default.record_buffer
                + default.key_arrays
                + default.descriptor_page
                + default.spill_block
        );
        let small = CanonicalCheckpointWriterFloor::new(
            CanonicalSegmentConfig {
                target_segment_bytes: NonZeroU64::new(256 * 1024).unwrap(),
                ..CanonicalSegmentConfig::default()
            },
            PropertySpillConfig::default(),
        );
        assert_eq!(
            small.total(),
            2 * 256 * 1024
                + small.blooms
                + small.descriptor_value
                + small.key_arrays
                + small.descriptor_page
                + small.spill_block
        );
        let doubled = CanonicalCheckpointWriterFloor::new(
            CanonicalSegmentConfig {
                target_segment_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
                ..CanonicalSegmentConfig::default()
            },
            PropertySpillConfig::default(),
        );
        assert_eq!(doubled.record_buffer, 2 * default.record_buffer);
        assert!(doubled.key_arrays >= 2 * default.key_arrays - 32);
        assert!(doubled.total() > default.total() + 4 * 3 * 1024 * 1024);
        let larger_records = CanonicalCheckpointWriterFloor::new(
            CanonicalSegmentConfig {
                max_record_bytes: NonZeroU64::new(32 * 1024 * 1024).unwrap(),
                ..CanonicalSegmentConfig::default()
            },
            PropertySpillConfig::default(),
        );
        // Oversized records are bounded separately, not added to the floor.
        assert_eq!(larger_records.total(), default.total());
        assert_eq!(
            larger_records.oversized_record_bound,
            default.oversized_record_bound + 2 * 16 * 1024 * 1024
        );
    }
}
