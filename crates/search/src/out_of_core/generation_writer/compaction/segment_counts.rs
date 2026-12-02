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

//! Read-only counts of the live segments of an out-of-core projection (#2140).

use super::segment_artifact_lengths;
use crate::SearchOutOfCoreReader;
use std::collections::BTreeMap;

/// The live segments of one out-of-core search projection generation, read
/// from its manifest (#2140).
///
/// Only the segments the manifest selects are counted. Counting
/// `search_projection_segments.<N>.hawdb` files on disk overcounts: retired
/// generations stay on disk until generation cleanup reclaims them.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SearchProjectionSegmentCounts {
    generation: u64,
    segment_count: usize,
    segments_by_level: BTreeMap<u32, usize>,
    total_bytes: u64,
    document_count: usize,
}

impl SearchProjectionSegmentCounts {
    /// The manifest generation these counts describe.
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// The number of live segments.
    pub const fn segment_count(&self) -> usize {
        self.segment_count
    }

    /// Live segments per compaction level. Appended segments are level 0;
    /// a merge publishes one segment at the next level. Levels without
    /// segments are absent.
    pub const fn segments_by_level(&self) -> &BTreeMap<u32, usize> {
        &self.segments_by_level
    }

    /// Bytes of every immutable artifact of the live segments: descriptor,
    /// payload, metadata payload, vector payload, layout, lexical manifest,
    /// lexical projection artifact and vector index artifact. This is the
    /// accounting segment compaction selects by, so it is not
    /// `SearchOutOfCoreReader::projection_payload_bytes`, which omits the
    /// lexical projection artifact. The manifest, the resident snapshot and
    /// mutation runs are not counted.
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Live documents of the generation, as its manifest records them.
    pub const fn document_count(&self) -> usize {
        self.document_count
    }
}

pub(in crate::out_of_core) fn segment_counts(
    reader: &SearchOutOfCoreReader,
) -> SearchProjectionSegmentCounts {
    let mut segments_by_level = BTreeMap::new();
    let mut total_bytes = 0u64;
    for (segment, open) in reader.manifest.segments.iter().zip(&reader.segments) {
        *segments_by_level.entry(segment.level).or_insert(0) += 1;
        total_bytes = segment_artifact_lengths(segment, open.lexical_projection.artifact_len())
            .into_iter()
            .fold(total_bytes, u64::saturating_add);
    }
    SearchProjectionSegmentCounts {
        generation: reader.manifest.generation,
        segment_count: reader.manifest.segments.len(),
        segments_by_level,
        total_bytes,
        document_count: reader.manifest.document_count,
    }
}
