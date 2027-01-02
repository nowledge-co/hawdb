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

//! Canonical segment reads backed by immutable checkpoint blocks.
//!
//! One block stores one canonical segment's record frames. A synthetic
//! canonical segment is reconstructed by prepending the segment header, then
//! the ordinary point directory, framing and scan paths decode it unchanged.

use super::{CanonicalSegmentDescriptor, CanonicalSegmentKind};
use crate::cache::{
    ManifestGeneration, RepresentationKind, SegmentCache, SegmentCacheError, SegmentCacheKey,
    StoreId,
};
use crate::checkpoint_block::{self, CheckpointBlockKind};
use crate::checkpoint_block_table::CheckpointBlockTable;
use crate::immutable_object::ImmutableObjectStore;
use crate::scan::{SegmentRangeRead, SegmentReadError};
use std::io;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct BlockSegmentSource {
    store: ImmutableObjectStore,
    generation: u64,
    segments: Vec<crate::immutable_object::ObjectReference>,
}

impl BlockSegmentSource {
    pub(crate) fn new(
        store: ImmutableObjectStore,
        generation: u64,
        table: &CheckpointBlockTable,
    ) -> Self {
        let segments = table.entries().iter().map(|entry| entry.block).collect();
        Self {
            store,
            generation,
            segments,
        }
    }

    pub(crate) fn read_segment_cached(
        &self,
        artifact_id: u64,
        descriptor: &CanonicalSegmentDescriptor,
        cache_identity: Option<(&Arc<SegmentCache>, StoreId, ManifestGeneration)>,
    ) -> Result<SegmentRangeRead, SegmentReadError> {
        let cache_key = cache_identity.map(|(cache, store_id, manifest_generation)| {
            (
                cache,
                SegmentCacheKey {
                    store_id,
                    manifest_generation,
                    segment_id: descriptor.segment_id,
                    content_digest: descriptor.content_digest,
                    representation: RepresentationKind::RawBytes,
                },
            )
        });
        if let Some((cache, key)) = cache_key
            && let Some(lease) = cache.get(&key)
        {
            return Ok(SegmentRangeRead {
                payload: lease.into_bytes(),
                cache_hit: true,
                cache_miss: false,
            });
        }
        let mut read_memory = reserve_buffer(
            cache_key.map(|(cache, _)| cache.as_ref()),
            descriptor.length.get(),
            artifact_id,
            descriptor,
        )?;
        let bytes = self.read_segment_bytes(artifact_id, descriptor, cache_key.map(|(c, _)| c))?;
        if let Some((cache, key)) = cache_key {
            match cache.insert_prehashed_admitted(key, bytes, &mut read_memory) {
                Ok(lease) => {
                    return Ok(SegmentRangeRead {
                        payload: lease.into_bytes(),
                        cache_hit: false,
                        cache_miss: true,
                    });
                }
                Err(rejection) => {
                    let (source, payload) = rejection.into_parts();
                    match source {
                        SegmentCacheError::EntryTooLarge { .. }
                        | SegmentCacheError::PinnedCapacity { .. } => {
                            return Ok(SegmentRangeRead {
                                payload: crate::cache::SegmentBytes::from_admitted(
                                    payload,
                                    read_memory.take(),
                                )
                                .map_err(|error| {
                                    SegmentReadError::Io {
                                        artifact_id,
                                        offset: descriptor.offset,
                                        length: descriptor.length.get(),
                                        source: io::Error::other(error),
                                    }
                                })?,
                                cache_hit: false,
                                cache_miss: true,
                            });
                        }
                        source => {
                            return Err(SegmentReadError::Cache {
                                artifact_id,
                                source,
                            });
                        }
                    }
                }
            }
        }
        Ok(SegmentRangeRead {
            payload: bytes.into(),
            cache_hit: false,
            cache_miss: false,
        })
    }

    pub(crate) fn read_segment(
        &self,
        artifact_id: u64,
        descriptor: &CanonicalSegmentDescriptor,
    ) -> Result<SegmentRangeRead, SegmentReadError> {
        let bytes = self.read_segment_bytes(artifact_id, descriptor, None)?;
        Ok(SegmentRangeRead {
            payload: bytes.into(),
            cache_hit: false,
            cache_miss: false,
        })
    }

    fn read_segment_bytes(
        &self,
        artifact_id: u64,
        descriptor: &CanonicalSegmentDescriptor,
        cache: Option<&Arc<SegmentCache>>,
    ) -> Result<Vec<u8>, SegmentReadError> {
        let index = usize::try_from(descriptor.segment_id.saturating_sub(1)).map_err(|_| {
            SegmentReadError::ArtifactNotFound {
                artifact_id: descriptor.segment_id,
            }
        })?;
        let reference = *self
            .segments
            .get(index)
            .ok_or(SegmentReadError::ArtifactNotFound {
                artifact_id: descriptor.segment_id,
            })?;
        let _encoded_memory = reserve_buffer(
            cache.map(Arc::as_ref),
            reference.byte_length,
            artifact_id,
            descriptor,
        )?;
        let encoded = self
            .store
            .read(reference)
            .map_err(|error| SegmentReadError::Io {
                artifact_id,
                offset: descriptor.offset,
                length: descriptor.length.get(),
                source: io::Error::other(error),
            })?;
        let block = checkpoint_block::decode(&encoded).map_err(|error| SegmentReadError::Io {
            artifact_id,
            offset: descriptor.offset,
            length: descriptor.length.get(),
            source: io::Error::other(error),
        })?;
        let header = block.header();
        if block_kind(descriptor.kind) != header.kind
            || header.record_count != descriptor.record_count
        {
            return Err(SegmentReadError::DigestMismatch {
                artifact_id,
                segment_id: descriptor.segment_id,
            });
        }
        let expected_len = 8usize + 1 + 8 + 8 + 4 + block.payload().len();
        if expected_len as u64 != descriptor.length.get() {
            return Err(SegmentReadError::DigestMismatch {
                artifact_id,
                segment_id: descriptor.segment_id,
            });
        }
        let mut bytes = Vec::with_capacity(expected_len);
        bytes.extend_from_slice(super::SEGMENT_MAGIC);
        bytes.push(segment_tag(descriptor.kind));
        bytes.extend_from_slice(&self.generation.to_le_bytes());
        bytes.extend_from_slice(&descriptor.segment_id.to_le_bytes());
        bytes.extend_from_slice(&descriptor.record_count.to_le_bytes());
        bytes.extend_from_slice(block.payload());
        if crate::cache::content_digest(&bytes) != descriptor.content_digest {
            if let Some(cache) = cache {
                cache.record_digest_mismatch();
            }
            return Err(SegmentReadError::DigestMismatch {
                artifact_id,
                segment_id: descriptor.segment_id,
            });
        }
        Ok(bytes)
    }
}

fn reserve_buffer(
    cache: Option<&SegmentCache>,
    bytes: u64,
    artifact_id: u64,
    descriptor: &CanonicalSegmentDescriptor,
) -> Result<Option<hawdb_qos::unstable::ElasticMemoryLease>, SegmentReadError> {
    let Some(cache) = cache else {
        return Ok(None);
    };
    let length = usize::try_from(bytes).map_err(|_| SegmentReadError::RangeTooLarge {
        artifact_id,
        length: bytes,
    })?;
    cache
        .reserve_read_buffer(length)
        .map_err(|error| SegmentReadError::Io {
            artifact_id,
            offset: descriptor.offset,
            length: bytes,
            source: io::Error::other(error),
        })
}

fn block_kind(kind: CanonicalSegmentKind) -> CheckpointBlockKind {
    match kind {
        CanonicalSegmentKind::Nodes => CheckpointBlockKind::CanonicalNodes,
        CanonicalSegmentKind::Relationships => CheckpointBlockKind::CanonicalRelationships,
    }
}

fn segment_tag(kind: CanonicalSegmentKind) -> u8 {
    match kind {
        CanonicalSegmentKind::Nodes => 1,
        CanonicalSegmentKind::Relationships => 2,
    }
}
