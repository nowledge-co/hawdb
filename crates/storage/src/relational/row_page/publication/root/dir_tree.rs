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

//! Chunked COW directory tree (`SKRPDB01`) for `SKRPGM06` row-page manifests.
//!
//! Unchanged tables copy their `RowPageDirTableRoot` verbatim (`0 B`, `0 ms`).
//! Incremental updates without deleted page IDs descend only interior children
//! whose key range overlaps a dirty page, reusing all disjoint subtrees by
//! content-addressed `RowPageDirBlockRef`. Physical-generation live occupancy is
//! updated incrementally in `O(dirty)` without rescanning untouched leaves.

use super::super::publisher::{PreparedDirtyPage, PreparedTableDelta};
use super::super::reader::DirBlockSource;
use super::super::{
    durability, RelationalRowPageArtifactMetadata, RelationalRowPageDirGeneration,
    RelationalRowPageIntegrity, RelationalRowPagePhysicalGeneration,
    RelationalRowPagePublicationConfig, RelationalRowPagePublicationError,
    RelationalRowPageRootDescriptor, RelationalRowPageRootReader, RelationalRowPageTableRoot,
    RowPageDirBlockRef, RowPageDirTableRoot, ServingCache, DEFAULT_ROW_PAGE_DIR_INTERIOR_FANOUT,
};
use super::{
    checkpoint, prepare_dirty_page_with_work_context, PageArtifactWriter, RowPageRewriteControls,
};
use crate::background::CheckpointWorkContext;
use crate::file_io::File;
use crate::io::read_exact_at;
use crate::relational::RelationalRowPageId;
use hawdb_integrity::{IntegrityHasher, Sha256Digest, SHA256_BYTES};
use hawdb_storage_codec::row_page_dir::{
    decode_verified_block, encode_block, select_in_previously_verified_block,
    select_ordinal_in_previously_verified_block, RowPageDirBlock, RowPageDirInteriorEntry,
    RowPageDirLeafEntry, RowPageDirSelection, MAX_ROW_PAGE_DIR_TREE_HEIGHT,
};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufWriter, Write};
use std::num::NonZeroU64;

pub(in crate::relational::row_page::publication) const CHUNKED_DIR_FORMAT_VERSION: u16 = 6;
const ESTIMATED_DIR_BYTES_PER_PAGE: u64 = 200;
const MIN_COMPACTION_THRESHOLD_BYTES: u64 = 16 * 1024;
const SMALL_DIR_COMPACTION_BYTES: u64 = 64 * 1024;
const MAX_SMALL_DIR_GENERATIONS_BEFORE_COMPACT: usize = 8;
const MAX_DIR_GENERATIONS_BEFORE_COMPACT: usize = 32;

/// Pre-built `SKRPDB01` directory tree staged incrementally from a legacy
/// `SKRPGM02..=05` snapshot so cutover reuses every unchanged table without a
/// synchronous rebuild.
#[derive(Debug, Clone)]
pub struct PrebuiltChunkedBase {
    pub dir_generation: u64,
    pub dir_bytes: u64,
    pub table_roots: BTreeMap<String, Option<RowPageDirTableRoot>>,
}

pub(in crate::relational::row_page::publication) struct ChunkedRootBuildRequest<'a> {
    pub dir_file: File,
    pub base: Option<&'a RelationalRowPageRootReader>,
    pub prebuilt_base: Option<&'a PrebuiltChunkedBase>,
    pub deltas: &'a mut BTreeMap<String, PreparedTableDelta>,
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub config: RelationalRowPagePublicationConfig,
    pub leaf_fanout: usize,
    pub interior_fanout: usize,
    pub force_compact_dirs: bool,
    pub work: Option<CheckpointWorkContext>,
}

pub(in crate::relational::row_page::publication) struct ChunkedRootBuildOutput {
    pub tables: Vec<RelationalRowPageTableRoot>,
    pub root_page_count: u64,
    pub reused_page_count: u64,
    pub relocated_page_count: u64,
    pub dir_artifact: RelationalRowPageArtifactMetadata,
    pub physical_generations: Vec<RelationalRowPagePhysicalGeneration>,
    pub dir_generations: Vec<RelationalRowPageDirGeneration>,
}

struct EncodedPendingBlock {
    encoded: Vec<u8>,
    crc32c: u32,
    sha256: Sha256Digest,
    external_refs: Vec<(RowPageDirBlockRef, u8)>,
}

struct PendingDirBlocks {
    generation: u64,
    base_offset: u64,
    byte_count: u64,
    blocks: Vec<EncodedPendingBlock>,
}

impl PendingDirBlocks {
    fn new(generation: u64, base_offset: u64) -> Self {
        Self {
            generation,
            base_offset,
            byte_count: 0,
            blocks: Vec::new(),
        }
    }

    fn push_block(
        &mut self,
        block: &RowPageDirBlock,
        height: u8,
    ) -> Result<RowPageDirBlockRef, RelationalRowPagePublicationError> {
        let (encoded, crc32c, sha256) = encode_block(block)
            .map_err(|error| RelationalRowPagePublicationError::Admission(error.to_string()))?;
        let offset = self
            .base_offset
            .checked_add(self.byte_count)
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Admission(
                    "row-page directory file length overflow".to_string(),
                )
            })?;
        let len = u32::try_from(encoded.len()).map_err(|_| {
            RelationalRowPagePublicationError::Admission(
                "row-page directory block length exceeds u32".to_string(),
            )
        })?;
        let mut external_refs = Vec::new();
        if height > 1
            && let RowPageDirBlock::Interior(children) = block
        {
            for child in children {
                if child.child.generation != self.generation {
                    external_refs.push((child.child, height - 1));
                }
            }
        }
        self.byte_count = self
            .byte_count
            .checked_add(encoded.len() as u64)
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Admission(
                    "row-page directory file length overflow".to_string(),
                )
            })?;
        self.blocks.push(EncodedPendingBlock {
            encoded,
            crc32c,
            sha256,
            external_refs,
        });
        Ok(RowPageDirBlockRef {
            generation: self.generation,
            offset,
            len,
            crc32c,
            sha256,
        })
    }
}

struct DirBlockWriter {
    writer: BufWriter<File>,
    hasher: IntegrityHasher,
    byte_count: u64,
    generation: u64,
    work: Option<CheckpointWorkContext>,
    /// Every referenced block belonging to an older `dir_gen` (with its tree height).
    external_refs: Vec<(RowPageDirBlockRef, u8)>,
}

impl DirBlockWriter {
    fn new(file: File, generation: u64, work: Option<CheckpointWorkContext>) -> Self {
        Self {
            writer: BufWriter::new(file),
            hasher: IntegrityHasher::new(),
            byte_count: 0,
            generation,
            work,
            external_refs: Vec::new(),
        }
    }

    fn record_external_root(&mut self, dir_root: RowPageDirTableRoot) {
        if dir_root.root.generation != self.generation {
            self.external_refs.push((dir_root.root, dir_root.height));
        }
    }

    fn write_encoded(
        &mut self,
        encoded: &[u8],
        crc32c: u32,
        sha256: Sha256Digest,
        external_refs: Vec<(RowPageDirBlockRef, u8)>,
    ) -> Result<RowPageDirBlockRef, RelationalRowPagePublicationError> {
        if let Some(work) = &self.work {
            work.checkpoint().map_err(checkpoint::work_error)?;
        }
        let offset = self.byte_count;
        let len = u32::try_from(encoded.len()).map_err(|_| {
            RelationalRowPagePublicationError::Admission(
                "row-page directory block length exceeds u32".to_string(),
            )
        })?;
        if let Some(work) = &self.work {
            checkpoint::write_bytes(
                &mut self.writer,
                &mut self.hasher,
                encoded,
                "write row-page directory block",
                work,
            )?;
        } else {
            self.writer
                .write_all(encoded)
                .map_err(durability("write row-page directory block"))?;
            self.hasher.update(encoded);
        }
        self.byte_count = self
            .byte_count
            .checked_add(encoded.len() as u64)
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Admission(
                    "row-page directory file length overflow".to_string(),
                )
            })?;
        self.external_refs.extend(external_refs);
        Ok(RowPageDirBlockRef {
            generation: self.generation,
            offset,
            len,
            crc32c,
            sha256,
        })
    }

    fn write_block(
        &mut self,
        block: &RowPageDirBlock,
        height: u8,
    ) -> Result<RowPageDirBlockRef, RelationalRowPagePublicationError> {
        if let Some(work) = &self.work {
            work.checkpoint().map_err(checkpoint::work_error)?;
        }
        let (encoded, crc32c, sha256) = encode_block(block)
            .map_err(|error| RelationalRowPagePublicationError::Admission(error.to_string()))?;
        let mut external_refs = Vec::new();
        if height > 1
            && let RowPageDirBlock::Interior(children) = block
        {
            for child in children {
                if child.child.generation != self.generation {
                    external_refs.push((child.child, height - 1));
                }
            }
        }
        self.write_encoded(&encoded, crc32c, sha256, external_refs)
    }

    fn commit_pending(
        &mut self,
        pending: PendingDirBlocks,
    ) -> Result<(), RelationalRowPagePublicationError> {
        debug_assert_eq!(pending.base_offset, self.byte_count);
        for block in pending.blocks {
            self.write_encoded(
                &block.encoded,
                block.crc32c,
                block.sha256,
                block.external_refs,
            )?;
        }
        Ok(())
    }

    fn finish(
        mut self,
    ) -> Result<RelationalRowPageArtifactMetadata, RelationalRowPagePublicationError> {
        if let Some(work) = &self.work {
            checkpoint::flush(&mut self.writer, "flush row-page directory blocks", work)?;
            checkpoint::sync(&self.writer, "sync row-page directory blocks", work)?;
        } else {
            self.writer
                .flush()
                .map_err(durability("flush row-page directory blocks"))?;
            self.writer
                .get_ref()
                .sync_all()
                .map_err(durability("sync row-page directory blocks"))?;
        }
        if self.byte_count == 0 {
            return Ok(empty_artifact_metadata());
        }
        let digest = self.hasher.finish();
        Ok(RelationalRowPageArtifactMetadata {
            encoded_len: self.byte_count,
            encoded_crc32c: digest.crc32c.get(),
            encoded_sha256: digest.sha256,
        })
    }
}

pub(in crate::relational::row_page::publication) fn empty_artifact_metadata(
) -> RelationalRowPageArtifactMetadata {
    RelationalRowPageArtifactMetadata {
        encoded_len: 0,
        encoded_crc32c: 0,
        encoded_sha256: Sha256Digest::from_bytes([0_u8; SHA256_BYTES]),
    }
}

struct PhysicalOccupancyTracker {
    entries: BTreeMap<u64, RelationalRowPagePhysicalGeneration>,
}

impl PhysicalOccupancyTracker {
    fn from_base(base: Option<&RelationalRowPageRootReader>, current_generation: u64) -> Self {
        let mut entries = BTreeMap::new();
        if let Some(base) = base {
            for entry in &base.manifest.physical_generations {
                entries.insert(entry.generation, entry.clone());
            }
        }
        entries.insert(
            current_generation,
            RelationalRowPagePhysicalGeneration {
                generation: current_generation,
                allocated_pages: 0,
                allocated_bytes: 0,
                live_pages: 0,
                live_bytes: 0,
            },
        );
        Self { entries }
    }

    fn reset_live_counts(&mut self) {
        for entry in self.entries.values_mut() {
            entry.live_pages = 0;
            entry.live_bytes = 0;
        }
    }

    fn inc(
        &mut self,
        generation: u64,
        encoded_len: u32,
    ) -> Result<(), RelationalRowPagePublicationError> {
        let entry = self.entries.get_mut(&generation).ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(format!(
                "row-page descriptor references unaccounted physical generation {generation}"
            ))
        })?;
        entry.live_pages = entry.live_pages.checked_add(1).ok_or_else(|| {
            RelationalRowPagePublicationError::Admission("live page count overflow".to_string())
        })?;
        entry.live_bytes = entry
            .live_bytes
            .checked_add(u64::from(encoded_len))
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Admission("live byte count overflow".to_string())
            })?;
        Ok(())
    }

    fn dec(
        &mut self,
        generation: u64,
        encoded_len: u32,
    ) -> Result<(), RelationalRowPagePublicationError> {
        let entry = self.entries.get_mut(&generation).ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(format!(
                "row-page descriptor decrements unaccounted physical generation {generation}"
            ))
        })?;
        entry.live_pages = entry.live_pages.checked_sub(1).ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt("live page count underflow".to_string())
        })?;
        entry.live_bytes = entry
            .live_bytes
            .checked_sub(u64::from(encoded_len))
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt("live byte count underflow".to_string())
            })?;
        Ok(())
    }

    fn finish(mut self, current_generation: u64) -> Vec<RelationalRowPagePhysicalGeneration> {
        if let Some(entry) = self.entries.get_mut(&current_generation) {
            entry.allocated_pages = entry.live_pages;
            entry.allocated_bytes = entry.live_bytes;
        }
        self.entries
            .into_values()
            .filter(|entry| entry.live_pages > 0)
            .collect()
    }
}

pub(super) fn descriptor_to_leaf(
    descriptor: &RelationalRowPageRootDescriptor,
) -> RowPageDirLeafEntry {
    RowPageDirLeafEntry {
        logical_page_id: descriptor.logical_page_id.get(),
        physical_generation: descriptor.physical_generation,
        physical_offset: descriptor.physical_offset,
        source_commit_epoch: descriptor.source_commit_epoch,
        row_count: descriptor.row_count,
        encoded_len: descriptor.page_integrity.encoded_len,
        page_crc32c: descriptor.page_integrity.page_crc32c,
        page_sha256: descriptor.page_integrity.page_sha256,
        lower_bound: descriptor.lower_bound.clone(),
        upper_bound: descriptor.upper_bound.clone(),
    }
}

fn leaf_to_descriptor(
    entry: &RowPageDirLeafEntry,
) -> Result<RelationalRowPageRootDescriptor, RelationalRowPagePublicationError> {
    let logical_page_id = NonZeroU64::new(entry.logical_page_id).ok_or_else(|| {
        RelationalRowPagePublicationError::Corrupt(
            "row-page directory leaf contains zero logical page id".to_string(),
        )
    })?;
    Ok(RelationalRowPageRootDescriptor {
        logical_page_id: RelationalRowPageId::new(logical_page_id),
        physical_generation: entry.physical_generation,
        physical_offset: entry.physical_offset,
        source_commit_epoch: entry.source_commit_epoch,
        row_count: entry.row_count,
        lower_bound: entry.lower_bound.clone(),
        upper_bound: entry.upper_bound.clone(),
        page_integrity: RelationalRowPageIntegrity {
            encoded_len: entry.encoded_len,
            page_crc32c: entry.page_crc32c,
            page_sha256: entry.page_sha256,
        },
    })
}

pub(super) fn leaf_bounds(entries: &[RowPageDirLeafEntry]) -> (Vec<u8>, Vec<u8>, u64, u64) {
    let lo = entries.first().expect("leaf non-empty").lower_bound.clone();
    let hi = entries.last().expect("leaf non-empty").upper_bound.clone();
    let pages = entries.len() as u64;
    let rows = entries.iter().map(|e| u64::from(e.row_count)).sum();
    (lo, hi, pages, rows)
}

pub(super) fn interior_bounds(entries: &[RowPageDirInteriorEntry]) -> (Vec<u8>, Vec<u8>, u64, u64) {
    let lo = entries
        .first()
        .expect("interior non-empty")
        .first_lower_bound
        .clone();
    let hi = entries
        .last()
        .expect("interior non-empty")
        .last_upper_bound
        .clone();
    let pages = entries.iter().map(|e| e.subtree_page_count).sum();
    let rows = entries.iter().map(|e| e.subtree_row_count).sum();
    (lo, hi, pages, rows)
}

type BuiltDirRoot = (RowPageDirTableRoot, Vec<u8>, Vec<u8>, u64, u64);

fn sort_disjoint_leaves(
    leaves: &mut [RowPageDirLeafEntry],
    overlap: &'static str,
) -> Result<(), RelationalRowPagePublicationError> {
    leaves.sort_by(|a, b| a.lower_bound.cmp(&b.lower_bound));
    if leaves
        .windows(2)
        .any(|pair| pair[0].upper_bound >= pair[1].lower_bound)
    {
        return Err(RelationalRowPagePublicationError::Admission(
            overlap.to_string(),
        ));
    }
    Ok(())
}

fn build_tree_from_leaves(
    writer: &mut DirBlockWriter,
    mut leaves: Vec<RowPageDirLeafEntry>,
    leaf_fanout: usize,
    interior_fanout: usize,
) -> Result<Option<BuiltDirRoot>, RelationalRowPagePublicationError> {
    if leaves.is_empty() {
        return Ok(None);
    }
    sort_disjoint_leaves(
        &mut leaves,
        "row-page directory leaf ranges overlap or are unordered",
    )?;
    let leaf_fanout = leaf_fanout.max(2);
    let interior_fanout = interior_fanout.max(2);
    let mut level: Vec<RowPageDirInteriorEntry> = Vec::new();
    for chunk in leaves.chunks(leaf_fanout) {
        let block = RowPageDirBlock::Leaf(chunk.to_vec());
        let child = writer.write_block(&block, 1)?;
        let (first_lower_bound, last_upper_bound, subtree_page_count, subtree_row_count) =
            leaf_bounds(chunk);
        level.push(RowPageDirInteriorEntry {
            child,
            subtree_page_count,
            subtree_row_count,
            first_lower_bound,
            last_upper_bound,
        });
    }
    let mut height: u8 = 1;
    while level.len() > 1 {
        if height >= MAX_ROW_PAGE_DIR_TREE_HEIGHT {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-page directory tree exceeds maximum height".to_string(),
            ));
        }
        let mut next_level = Vec::new();
        for chunk in level.chunks(interior_fanout) {
            let block = RowPageDirBlock::Interior(chunk.to_vec());
            let child = writer.write_block(&block, height + 1)?;
            let (first_lower_bound, last_upper_bound, subtree_page_count, subtree_row_count) =
                interior_bounds(chunk);
            next_level.push(RowPageDirInteriorEntry {
                child,
                subtree_page_count,
                subtree_row_count,
                first_lower_bound,
                last_upper_bound,
            });
        }
        level = next_level;
        height += 1;
    }
    let root_entry = level.pop().expect("non-empty root level");
    Ok(Some((
        RowPageDirTableRoot {
            root: root_entry.child,
            height,
        },
        root_entry.first_lower_bound,
        root_entry.last_upper_bound,
        root_entry.subtree_page_count,
        root_entry.subtree_row_count,
    )))
}

fn push_leaf_chunks(
    pending: &mut PendingDirBlocks,
    leaves: Vec<RowPageDirLeafEntry>,
    leaf_fanout: usize,
) -> Result<Vec<RowPageDirInteriorEntry>, RelationalRowPagePublicationError> {
    let chunk_size = leaf_fanout.max(2);
    let mut out = Vec::new();
    for chunk in leaves.chunks(chunk_size) {
        let child = pending.push_block(&RowPageDirBlock::Leaf(chunk.to_vec()), 1)?;
        let (first_lower_bound, last_upper_bound, subtree_page_count, subtree_row_count) =
            leaf_bounds(chunk);
        out.push(RowPageDirInteriorEntry {
            child,
            subtree_page_count,
            subtree_row_count,
            first_lower_bound,
            last_upper_bound,
        });
    }
    Ok(out)
}

fn push_interior_chunks(
    pending: &mut PendingDirBlocks,
    entries: Vec<RowPageDirInteriorEntry>,
    interior_fanout: usize,
    height: u8,
) -> Result<Vec<RowPageDirInteriorEntry>, RelationalRowPagePublicationError> {
    let chunk_size = interior_fanout.max(2);
    let mut out = Vec::new();
    for chunk in entries.chunks(chunk_size) {
        let child = pending.push_block(&RowPageDirBlock::Interior(chunk.to_vec()), height)?;
        let (first_lower_bound, last_upper_bound, subtree_page_count, subtree_row_count) =
            interior_bounds(chunk);
        out.push(RowPageDirInteriorEntry {
            child,
            subtree_page_count,
            subtree_row_count,
            first_lower_bound,
            last_upper_bound,
        });
    }
    Ok(out)
}

fn write_interior_chunks(
    writer: &mut DirBlockWriter,
    entries: Vec<RowPageDirInteriorEntry>,
    interior_fanout: usize,
    height: u8,
) -> Result<Vec<RowPageDirInteriorEntry>, RelationalRowPagePublicationError> {
    let chunk_size = interior_fanout.max(2);
    let mut out = Vec::new();
    for chunk in entries.chunks(chunk_size) {
        let child = writer.write_block(&RowPageDirBlock::Interior(chunk.to_vec()), height)?;
        let (first_lower_bound, last_upper_bound, subtree_page_count, subtree_row_count) =
            interior_bounds(chunk);
        out.push(RowPageDirInteriorEntry {
            child,
            subtree_page_count,
            subtree_row_count,
            first_lower_bound,
            last_upper_bound,
        });
    }
    Ok(out)
}

#[derive(Clone, Copy)]
struct OccupancyDelta {
    is_inc: bool,
    generation: u64,
    encoded_len: u32,
}

struct SubtreeUpdateContext<'a> {
    base: &'a RelationalRowPageRootReader,
    pending: &'a mut PendingDirBlocks,
    occupancy_deltas: &'a mut Vec<OccupancyDelta>,
    dirty_page_ids: &'a BTreeSet<u64>,
    base_next_page_id: u64,
    leaf_fanout: usize,
    interior_fanout: usize,
}

fn push_non_overlapping(
    merged: &mut Vec<RowPageDirLeafEntry>,
    entry: RowPageDirLeafEntry,
    dirty_page_ids: &BTreeSet<u64>,
) -> Result<bool, RelationalRowPagePublicationError> {
    if let Some(prev) = merged.last()
        && prev.upper_bound >= entry.lower_bound
    {
        if dirty_page_ids.contains(&prev.logical_page_id)
            || dirty_page_ids.contains(&entry.logical_page_id)
        {
            return Ok(false);
        }
        return Err(RelationalRowPagePublicationError::Admission(
            "row-page root bounds overlap or are unordered".to_string(),
        ));
    }
    merged.push(entry);
    Ok(true)
}

/// Applies `dirty` (sorted by `lower_bound`, non-overlapping) to an existing
/// `SKRPDB01` subtree, returning `Ok(None)` if any dirty page crosses a child
/// boundary, shifts `logical_page_id` out of its original leaf, or touches a
/// relocated `logical_page_id` (caller safely falls back to full-table merge).
fn update_subtree(
    ctx: &mut SubtreeUpdateContext<'_>,
    block_ref: RowPageDirBlockRef,
    height: u8,
    dirty: &[RowPageDirLeafEntry],
) -> Result<Option<(Vec<RowPageDirInteriorEntry>, u64)>, RelationalRowPagePublicationError> {
    let block = ctx.base.read_dir_block(block_ref)?;
    match (height, block) {
        (1, RowPageDirBlock::Leaf(existing)) => {
            let mut merged = Vec::with_capacity(existing.len() + dirty.len());
            let mut ei = 0_usize;
            let mut di = 0_usize;
            let mut replaced_pages = 0_u64;
            while ei < existing.len() && di < dirty.len() {
                let e = &existing[ei];
                let d = &dirty[di];
                if e.upper_bound < d.lower_bound {
                    if ctx.dirty_page_ids.contains(&e.logical_page_id) {
                        // Existing page ID is being updated at shifted bounds elsewhere.
                        return Ok(None);
                    }
                    if !push_non_overlapping(&mut merged, e.clone(), ctx.dirty_page_ids)? {
                        return Ok(None);
                    }
                    ei += 1;
                } else if d.upper_bound < e.lower_bound {
                    if d.logical_page_id < ctx.base_next_page_id {
                        // Unmatched pre-existing logical_page_id may live in another leaf.
                        return Ok(None);
                    }
                    if !push_non_overlapping(&mut merged, d.clone(), ctx.dirty_page_ids)? {
                        return Ok(None);
                    }
                    ctx.occupancy_deltas.push(OccupancyDelta {
                        is_inc: true,
                        generation: d.physical_generation,
                        encoded_len: d.encoded_len,
                    });
                    di += 1;
                } else if e.logical_page_id == d.logical_page_id {
                    // Exact logical_page_id replacement matching root.rs semantics.
                    if !push_non_overlapping(&mut merged, d.clone(), ctx.dirty_page_ids)? {
                        return Ok(None);
                    }
                    ctx.occupancy_deltas.push(OccupancyDelta {
                        is_inc: false,
                        generation: e.physical_generation,
                        encoded_len: e.encoded_len,
                    });
                    ctx.occupancy_deltas.push(OccupancyDelta {
                        is_inc: true,
                        generation: d.physical_generation,
                        encoded_len: d.encoded_len,
                    });
                    replaced_pages += 1;
                    ei += 1;
                    di += 1;
                } else if ctx.dirty_page_ids.contains(&e.logical_page_id) {
                    // Shifted existing page collides with another dirty page; let full merge decide.
                    return Ok(None);
                } else {
                    return Err(RelationalRowPagePublicationError::Admission(
                        "row-page root bounds overlap or are unordered".to_string(),
                    ));
                }
            }
            while ei < existing.len() {
                let e = &existing[ei];
                if ctx.dirty_page_ids.contains(&e.logical_page_id) {
                    return Ok(None);
                }
                if !push_non_overlapping(&mut merged, e.clone(), ctx.dirty_page_ids)? {
                    return Ok(None);
                }
                ei += 1;
            }
            while di < dirty.len() {
                let d = &dirty[di];
                if d.logical_page_id < ctx.base_next_page_id {
                    return Ok(None);
                }
                if !push_non_overlapping(&mut merged, d.clone(), ctx.dirty_page_ids)? {
                    return Ok(None);
                }
                ctx.occupancy_deltas.push(OccupancyDelta {
                    is_inc: true,
                    generation: d.physical_generation,
                    encoded_len: d.encoded_len,
                });
                di += 1;
            }
            let new_entries = push_leaf_chunks(ctx.pending, merged, ctx.leaf_fanout)?;
            Ok(Some((new_entries, replaced_pages)))
        }
        (h, RowPageDirBlock::Interior(children)) if h > 1 => {
            let mut new_children = Vec::with_capacity(children.len() + dirty.len());
            let mut di = 0_usize;
            let mut replaced_pages = 0_u64;
            let last_idx = children.len() - 1;
            for (idx, child) in children.iter().enumerate() {
                let start = di;
                while di < dirty.len() {
                    let d = &dirty[di];
                    let belongs_here = if idx == last_idx {
                        true
                    } else {
                        d.lower_bound <= child.last_upper_bound
                    };
                    if belongs_here {
                        if idx < last_idx && d.upper_bound >= children[idx + 1].first_lower_bound {
                            // Dirty page crosses into sibling subtree: fall back to full merge.
                            return Ok(None);
                        }
                        di += 1;
                    } else {
                        break;
                    }
                }
                if start == di {
                    // Disjoint subtree: reuse verbatim without reading or hashing.
                    new_children.push(child.clone());
                    continue;
                }
                let sub_dirty = &dirty[start..di];
                let Some((updated, replaced)) = update_subtree(ctx, child.child, h - 1, sub_dirty)?
                else {
                    return Ok(None);
                };
                replaced_pages += replaced;
                new_children.extend(updated);
            }
            if di < dirty.len() {
                return Err(RelationalRowPagePublicationError::Corrupt(
                    "incremental row-page directory update left unassigned dirty pages".to_string(),
                ));
            }
            let out = if new_children.len() <= ctx.interior_fanout.max(2) {
                let child = ctx
                    .pending
                    .push_block(&RowPageDirBlock::Interior(new_children.clone()), h)?;
                let (first_lower_bound, last_upper_bound, subtree_page_count, subtree_row_count) =
                    interior_bounds(&new_children);
                vec![RowPageDirInteriorEntry {
                    child,
                    subtree_page_count,
                    subtree_row_count,
                    first_lower_bound,
                    last_upper_bound,
                }]
            } else {
                push_interior_chunks(ctx.pending, new_children, ctx.interior_fanout, h)?
            };
            Ok(Some((out, replaced_pages)))
        }
        _ => Err(RelationalRowPagePublicationError::Corrupt(
            "row-page directory block kind does not match tree height".to_string(),
        )),
    }
}

fn validate_dirty_disjoint(
    dirty: &[PreparedDirtyPage],
) -> Result<Vec<RowPageDirLeafEntry>, RelationalRowPagePublicationError> {
    let mut leaves: Vec<RowPageDirLeafEntry> = dirty
        .iter()
        .map(|page| descriptor_to_leaf(&page.descriptor))
        .collect();
    sort_disjoint_leaves(&mut leaves, "dirty row-page ranges overlap")?;
    Ok(leaves)
}

/// Aligns 100% with `root.rs::write_merged_table`: removes base entries by
/// `deleted_ids` OR `dirty` `logical_page_id`, then rejects any overlap between
/// remaining base pages and dirty pages. Returns `(merged, reused_base_pages)`.
fn merge_leaves_with_delta(
    existing: &[RowPageDirLeafEntry],
    dirty: Vec<RowPageDirLeafEntry>,
    deleted_ids: &BTreeSet<u64>,
) -> Result<(Vec<RowPageDirLeafEntry>, u64), RelationalRowPagePublicationError> {
    let dirty_page_ids: BTreeSet<u64> = dirty.iter().map(|d| d.logical_page_id).collect();
    let mut remaining_deleted = deleted_ids.clone();
    let mut filtered = Vec::with_capacity(existing.len());
    for entry in existing {
        if remaining_deleted.remove(&entry.logical_page_id) {
            continue;
        }
        if dirty_page_ids.contains(&entry.logical_page_id) {
            continue;
        }
        filtered.push(entry.clone());
    }
    if !remaining_deleted.is_empty() {
        return Err(RelationalRowPagePublicationError::Admission(format!(
            "row-page deletion targets missing page ids {:?}",
            remaining_deleted
        )));
    }
    let reused_pages = filtered.len() as u64;
    let mut merged = Vec::with_capacity(filtered.len() + dirty.len());
    let mut ei = 0_usize;
    let mut di = 0_usize;
    while ei < filtered.len() && di < dirty.len() {
        let e = &filtered[ei];
        let d = &dirty[di];
        if e.upper_bound < d.lower_bound {
            merged.push(e.clone());
            ei += 1;
        } else if d.upper_bound < e.lower_bound {
            merged.push(d.clone());
            di += 1;
        } else {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-page root bounds overlap or are unordered".to_string(),
            ));
        }
    }
    merged.extend(filtered.into_iter().skip(ei));
    merged.extend(dirty.into_iter().skip(di));
    Ok((merged, reused_pages))
}

struct RewriteRelocationContext<'a, 'b> {
    base: &'a RelationalRowPageRootReader,
    generation: u64,
    config: RelationalRowPagePublicationConfig,
    pages: &'a mut PageArtifactWriter,
    rewrite: Option<RowPageRewriteControls<'b>>,
    relocated_page_count: &'a mut u64,
    relocated_bytes: &'a mut u64,
}

fn relocate_leaf_if_selected(
    ctx: &mut RewriteRelocationContext<'_, '_>,
    leaf: RowPageDirLeafEntry,
) -> Result<(RowPageDirLeafEntry, bool), RelationalRowPagePublicationError> {
    let selected = ctx.rewrite.filter(|rw| {
        ctx.base
            .manifest
            .physical_generations
            .binary_search_by_key(&leaf.physical_generation, |entry| entry.generation)
            .is_ok_and(|index| rw.selects(&ctx.base.manifest.physical_generations[index]))
    });
    let Some(rw) = selected else {
        return Ok((leaf, false));
    };
    rw.checkpoint()?;
    let next_count = ctx.relocated_page_count.checked_add(1).ok_or_else(|| {
        RelationalRowPagePublicationError::Admission(
            "row-page relocation count overflow".to_string(),
        )
    })?;
    let next_bytes = ctx
        .relocated_bytes
        .checked_add(u64::from(leaf.encoded_len))
        .ok_or_else(|| {
            RelationalRowPagePublicationError::Admission(
                "row-page relocation byte count overflow".to_string(),
            )
        })?;
    if next_bytes > rw.config.max_rewrite_bytes.get() {
        return Err(RelationalRowPagePublicationError::Admission(
            "row-page relocation exceeds the rewrite byte limit".to_string(),
        ));
    }
    let descriptor = leaf_to_descriptor(&leaf)?;
    let mut page = ctx.base.read_page(&descriptor)?;
    page.generation = ctx.generation;
    let mut prepared = prepare_dirty_page_with_work_context(
        page,
        ctx.config.page_limits,
        ctx.pages.work.as_ref(),
    )?;
    ctx.pages.write(&mut prepared)?;
    *ctx.relocated_page_count = next_count;
    *ctx.relocated_bytes = next_bytes;
    Ok((descriptor_to_leaf(&prepared.descriptor), true))
}

fn wrap_root_entries(
    writer: &mut DirBlockWriter,
    mut level: Vec<RowPageDirInteriorEntry>,
    base_height: u8,
    interior_fanout: usize,
) -> Result<BuiltDirRoot, RelationalRowPagePublicationError> {
    let mut height = base_height;
    while level.len() > 1 {
        if height >= MAX_ROW_PAGE_DIR_TREE_HEIGHT {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-page directory tree exceeds maximum height".to_string(),
            ));
        }
        level = write_interior_chunks(writer, level, interior_fanout, height + 1)?;
        height += 1;
    }
    let root_entry = level.pop().expect("non-empty root level");
    Ok((
        RowPageDirTableRoot {
            root: root_entry.child,
            height,
        },
        root_entry.first_lower_bound,
        root_entry.last_upper_bound,
        root_entry.subtree_page_count,
        root_entry.subtree_row_count,
    ))
}

fn collect_table_leaves_from_base(
    base: &RelationalRowPageRootReader,
    table_name: &str,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<Vec<RowPageDirLeafEntry>, RelationalRowPagePublicationError> {
    let mut leaves = Vec::new();
    match work {
        Some(work) => base.visit_table_pages_with_work_context(table_name, work, |d| {
            leaves.push(descriptor_to_leaf(d));
            Ok(())
        })?,
        None => base.visit_table_pages(table_name, |d| {
            leaves.push(descriptor_to_leaf(d));
            Ok(())
        })?,
    }
    Ok(leaves)
}

fn collect_dir_generations(
    base: &RelationalRowPageRootReader,
    block_ref: RowPageDirBlockRef,
    height: u8,
    seen: &mut BTreeSet<u64>,
) -> Result<(), RelationalRowPagePublicationError> {
    seen.insert(block_ref.generation);
    if height <= 1 {
        return Ok(());
    }
    let block = base.read_dir_block(block_ref)?;
    if let RowPageDirBlock::Interior(children) = block {
        for child in children {
            collect_dir_generations(base, child.child, height - 1, seen)?;
        }
    }
    Ok(())
}

pub(in crate::relational::row_page::publication) fn build_chunked_root(
    request: ChunkedRootBuildRequest<'_>,
    pages: &mut PageArtifactWriter,
    rewrite: Option<RowPageRewriteControls<'_>>,
) -> Result<ChunkedRootBuildOutput, RelationalRowPagePublicationError> {
    let ChunkedRootBuildRequest {
        dir_file,
        base,
        prebuilt_base,
        deltas,
        generation,
        source_commit_epoch,
        config,
        leaf_fanout,
        interior_fanout,
        force_compact_dirs,
        work,
    } = request;
    let _ = source_commit_epoch;
    let interior_fanout = if interior_fanout == 0 {
        DEFAULT_ROW_PAGE_DIR_INTERIOR_FANOUT
    } else {
        interior_fanout
    };
    let rewrite_active = rewrite.is_some_and(|rw| {
        base.is_some_and(|b| {
            b.manifest
                .physical_generations
                .iter()
                .any(|entry| rw.selects(entry))
        })
    });
    let base_is_chunked = prebuilt_base.is_some()
        || base.is_some_and(|b| b.manifest.format_version == CHUNKED_DIR_FORMAT_VERSION);
    let total_base_dir_bytes: u64 = if let Some(pb) = prebuilt_base {
        pb.dir_bytes
    } else {
        base.map(|b| {
            b.manifest
                .dir_generations
                .iter()
                .map(|g| g.allocated_bytes)
                .sum()
        })
        .unwrap_or(0)
    };
    let base_pages: u64 = base.map_or(0, |b| b.manifest.root_page_count);
    let estimated_live_dir_bytes = base_pages
        .saturating_mul(ESTIMATED_DIR_BYTES_PER_PAGE)
        .max(MIN_COMPACTION_THRESHOLD_BYTES);
    let dir_gen_count = base.map_or(0, |b| b.manifest.dir_generations.len());
    let should_compact = base_is_chunked
        && (force_compact_dirs
            || rewrite_active
            || dir_gen_count >= MAX_DIR_GENERATIONS_BEFORE_COMPACT
            || (dir_gen_count >= MAX_SMALL_DIR_GENERATIONS_BEFORE_COMPACT
                && total_base_dir_bytes <= SMALL_DIR_COMPACTION_BYTES)
            || (dir_gen_count > 1
                && total_base_dir_bytes > estimated_live_dir_bytes.saturating_mul(2)));

    let full_rebuild_occupancy = !base_is_chunked || should_compact;
    let mut occupancy = PhysicalOccupancyTracker::from_base(base, generation);
    if full_rebuild_occupancy {
        occupancy.reset_live_counts();
    }

    let mut table_names = BTreeSet::new();
    for name in base
        .into_iter()
        .flat_map(|b| b.manifest.tables.iter().map(|t| t.table.as_str()))
        .chain(deltas.keys().map(String::as_str))
    {
        table_names.insert(name.to_string());
    }
    if table_names.len() > config.max_tables.get() {
        return Err(RelationalRowPagePublicationError::Admission(format!(
            "row-page root contains {} tables, exceeding limit {}",
            table_names.len(),
            config.max_tables
        )));
    }

    let mut writer = DirBlockWriter::new(dir_file, generation, work.clone());
    let mut tables = Vec::with_capacity(table_names.len());
    let mut total_pages = 0_u64;
    let mut reused_pages = 0_u64;
    let mut relocated_page_count = 0_u64;
    let mut relocated_bytes = 0_u64;
    let mut needs_full_dir_gen_scan = false;

    for table_name in table_names {
        if let Some(work) = &work {
            work.checkpoint().map_err(checkpoint::work_error)?;
        }
        let base_table = base.and_then(|reader| {
            reader
                .manifest
                .tables
                .binary_search_by(|t| t.table.cmp(&table_name))
                .ok()
                .map(|i| &reader.manifest.tables[i])
        });
        let delta = deltas.remove(&table_name);
        let replaces_base = delta.as_ref().is_some_and(|d| d.replaces_base);
        let effective_base = if replaces_base {
            if let (Some(base_table), Some(delta)) = (base_table, delta.as_ref()) {
                if delta.next_page_id < base_table.next_page_id
                    || delta.dirty_pages.iter().any(|page| {
                        page.descriptor.logical_page_id.get() < base_table.next_page_id.get()
                    })
                {
                    return Err(RelationalRowPagePublicationError::Admission(format!(
                        "replacement of table {table_name} reuses page ids below its allocator {}",
                        base_table.next_page_id
                    )));
                }
                if delta.last_row_id < base_table.last_row_id {
                    return Err(RelationalRowPagePublicationError::Admission(format!(
                        "replacement of table {table_name} regresses its hidden row ID allocator"
                    )));
                }
            }
            if let (Some(base), Some(bt)) = (base, base_table)
                && !full_rebuild_occupancy
                && bt.page_count > 0
            {
                for leaf in collect_table_leaves_from_base(base, &table_name, work.as_ref())? {
                    occupancy.dec(leaf.physical_generation, leaf.encoded_len)?;
                }
                needs_full_dir_gen_scan = true;
            }
            None
        } else {
            base_table
        };
        let schema_source = match (
            effective_base,
            delta.as_ref().and_then(|d| d.schema.as_ref()),
        ) {
            (Some(bt), Some(schema)) => {
                let same = match &work {
                    Some(work) => checkpoint::same_schema(&bt.schema, schema, work)?,
                    None => checkpoint::same_incremental_schema(&bt.schema, schema),
                };
                if !same {
                    return Err(RelationalRowPagePublicationError::Admission(format!(
                        "table {table_name} schema changed during incremental row-page publication"
                    )));
                }
                schema
            }
            (Some(bt), None) => &bt.schema,
            (None, Some(schema)) => schema,
            (None, None) => {
                return Err(RelationalRowPagePublicationError::Admission(format!(
                    "row-page table {table_name} is missing its schema"
                )));
            }
        };
        let schema = match &work {
            Some(work) => checkpoint::clone_schema(schema_source, work)?,
            None => schema_source.clone(),
        };
        let schema_digest = match (effective_base, delta.as_ref()) {
            (Some(bt), Some(d)) if bt.schema_digest != d.schema_digest => {
                return Err(RelationalRowPagePublicationError::Admission(format!(
                    "table {table_name} schema digest changed during incremental row-page publication"
                )));
            }
            (Some(bt), _) => bt.schema_digest,
            (None, Some(d)) => d.schema_digest,
            (None, None) => unreachable!("table came from base or delta"),
        };
        let column_count = match (effective_base, delta.as_ref()) {
            (Some(bt), Some(d)) if bt.column_count != d.column_count => {
                return Err(RelationalRowPagePublicationError::Admission(format!(
                    "table {table_name} column count changed during incremental row-page publication"
                )));
            }
            (Some(bt), _) => bt.column_count,
            (None, Some(d)) => d.column_count,
            (None, None) => unreachable!("table came from base or delta"),
        };
        let last_row_id = delta.as_ref().map_or_else(
            || effective_base.map_or(0, |bt| bt.last_row_id),
            |d| d.last_row_id,
        );
        if last_row_id < effective_base.map_or(0, |bt| bt.last_row_id)
            || (!schema.primary_key.is_empty() && last_row_id != 0)
        {
            return Err(RelationalRowPagePublicationError::Admission(format!(
                "table {table_name} has an invalid hidden row ID allocator"
            )));
        }
        let next_page_id = match (effective_base, delta.as_ref()) {
            (Some(bt), Some(d)) => {
                if d.next_page_id < bt.next_page_id {
                    return Err(RelationalRowPagePublicationError::Admission(format!(
                        "table {table_name} next page id {} precedes published allocator {}",
                        d.next_page_id, bt.next_page_id
                    )));
                }
                d.next_page_id
            }
            (Some(bt), None) => bt.next_page_id,
            (None, Some(d)) => d.next_page_id,
            (None, None) => unreachable!("table came from base or delta"),
        };

        let effective_dir_root = |bt: &RelationalRowPageTableRoot| -> Option<RowPageDirTableRoot> {
            match prebuilt_base {
                Some(pb) => pb.table_roots.get(&table_name).copied().flatten(),
                None => bt.dir_root,
            }
        };
        let (dir_root, page_count, row_count, lower_bound, upper_bound) =
            match (base, effective_base, delta) {
                // Unchanged table on SKRPGM06 without compaction/rewrite: 0 B written, 0 ms hashed.
                (Some(_), Some(bt), None) if base_is_chunked && !should_compact => {
                    reused_pages += bt.page_count;
                    let reused_root = effective_dir_root(bt);
                    if let Some(dir_root) = reused_root {
                        writer.record_external_root(dir_root);
                    }
                    (
                        reused_root,
                        bt.page_count,
                        bt.row_count,
                        bt.lower_bound.clone(),
                        bt.upper_bound.clone(),
                    )
                }
                // Incremental update on SKRPGM06 with zero deleted_page_ids (pure O(dirty log P)
                // when safe; falls back cleanly to full merge if bounds cross/shift).
                (Some(base), Some(bt), Some(delta))
                    if base_is_chunked && !should_compact && delta.deleted_page_ids.is_empty() =>
                {
                    let dirty = validate_dirty_disjoint(&delta.dirty_pages)?;
                    let reused_root = effective_dir_root(bt);
                    if dirty.is_empty() {
                        reused_pages += bt.page_count;
                        if let Some(dir_root) = reused_root {
                            writer.record_external_root(dir_root);
                        }
                        (
                            reused_root,
                            bt.page_count,
                            bt.row_count,
                            bt.lower_bound.clone(),
                            bt.upper_bound.clone(),
                        )
                    } else if let Some(existing_root) = reused_root {
                        let dirty_page_ids: BTreeSet<u64> =
                            dirty.iter().map(|d| d.logical_page_id).collect();
                        let mut pending = PendingDirBlocks::new(generation, writer.byte_count);
                        let mut occupancy_deltas = Vec::new();
                        let fast_result = {
                            let mut ctx = SubtreeUpdateContext {
                                base,
                                pending: &mut pending,
                                occupancy_deltas: &mut occupancy_deltas,
                                dirty_page_ids: &dirty_page_ids,
                                base_next_page_id: bt.next_page_id.get(),
                                leaf_fanout,
                                interior_fanout,
                            };
                            update_subtree(
                                &mut ctx,
                                existing_root.root,
                                existing_root.height,
                                &dirty,
                            )?
                        };
                        if let Some((updated, replaced_pages)) = fast_result {
                            writer.commit_pending(pending)?;
                            for delta in occupancy_deltas {
                                if delta.is_inc {
                                    occupancy.inc(delta.generation, delta.encoded_len)?;
                                } else {
                                    occupancy.dec(delta.generation, delta.encoded_len)?;
                                }
                            }
                            let (new_root, lo, hi, pages, rows) = wrap_root_entries(
                                &mut writer,
                                updated,
                                existing_root.height,
                                interior_fanout,
                            )?;
                            reused_pages += bt.page_count.saturating_sub(replaced_pages);
                            (Some(new_root), pages, rows, lo, hi)
                        } else {
                            // Safe full-table merge fallback preserving root.rs semantics verbatim.
                            let existing =
                                collect_table_leaves_from_base(base, &table_name, work.as_ref())?;
                            let (merged, reused) =
                                merge_leaves_with_delta(&existing, dirty, &BTreeSet::new())?;
                            for old in &existing {
                                occupancy.dec(old.physical_generation, old.encoded_len)?;
                            }
                            for leaf in &merged {
                                occupancy.inc(leaf.physical_generation, leaf.encoded_len)?;
                            }
                            needs_full_dir_gen_scan = true;
                            reused_pages += reused;
                            match build_tree_from_leaves(
                                &mut writer,
                                merged,
                                leaf_fanout,
                                interior_fanout,
                            )? {
                                Some((new_root, lo, hi, pages, rows)) => {
                                    (Some(new_root), pages, rows, lo, hi)
                                }
                                None => (None, 0, 0, Vec::new(), Vec::new()),
                            }
                        }
                    } else {
                        for d in &dirty {
                            occupancy.inc(d.physical_generation, d.encoded_len)?;
                        }
                        match build_tree_from_leaves(
                            &mut writer,
                            dirty,
                            leaf_fanout,
                            interior_fanout,
                        )? {
                            Some((new_root, lo, hi, pages, rows)) => {
                                (Some(new_root), pages, rows, lo, hi)
                            }
                            None => (None, 0, 0, Vec::new(), Vec::new()),
                        }
                    }
                }
                // Migration from SKRPGM02..=05, compaction/rewrite, or update with deleted_page_ids.
                (Some(base), Some(_), delta_opt) => {
                    let existing =
                        collect_table_leaves_from_base(base, &table_name, work.as_ref())?;
                    let (mut merged, reused) = if let Some(delta) = delta_opt {
                        let dirty = validate_dirty_disjoint(&delta.dirty_pages)?;
                        let deleted_ids: BTreeSet<u64> =
                            delta.deleted_page_ids.iter().map(|id| id.get()).collect();
                        merge_leaves_with_delta(&existing, dirty, &deleted_ids)?
                    } else {
                        (existing.clone(), existing.len() as u64)
                    };
                    let mut table_reused = reused;
                    if rewrite_active {
                        let mut relocated_here = Vec::with_capacity(merged.len());
                        let mut rewrite_ctx = RewriteRelocationContext {
                            base,
                            generation,
                            config,
                            pages,
                            rewrite,
                            relocated_page_count: &mut relocated_page_count,
                            relocated_bytes: &mut relocated_bytes,
                        };
                        for leaf in merged {
                            if leaf.physical_generation == generation {
                                relocated_here.push(leaf);
                                continue;
                            }
                            let (updated_leaf, relocated) =
                                relocate_leaf_if_selected(&mut rewrite_ctx, leaf)?;
                            if relocated {
                                table_reused = table_reused.saturating_sub(1);
                            }
                            relocated_here.push(updated_leaf);
                        }
                        merged = relocated_here;
                    }
                    reused_pages += table_reused;
                    if full_rebuild_occupancy {
                        for leaf in &merged {
                            occupancy.inc(leaf.physical_generation, leaf.encoded_len)?;
                        }
                    } else {
                        // Deleted-ID rebuild on non-compacting SKRPGM06: recount exact delta.
                        for old in &existing {
                            occupancy.dec(old.physical_generation, old.encoded_len)?;
                        }
                        for leaf in &merged {
                            occupancy.inc(leaf.physical_generation, leaf.encoded_len)?;
                        }
                        needs_full_dir_gen_scan = true;
                    }
                    match build_tree_from_leaves(&mut writer, merged, leaf_fanout, interior_fanout)?
                    {
                        Some((new_root, lo, hi, pages, rows)) => {
                            (Some(new_root), pages, rows, lo, hi)
                        }
                        None => (None, 0, 0, Vec::new(), Vec::new()),
                    }
                }
                // New table or replacement table.
                (_, None, Some(delta)) => {
                    if !delta.deleted_page_ids.is_empty() {
                        return Err(RelationalRowPagePublicationError::Admission(format!(
                            "new table {table_name} deletes pages from a missing base"
                        )));
                    }
                    let dirty = validate_dirty_disjoint(&delta.dirty_pages)?;
                    for d in &dirty {
                        occupancy.inc(d.physical_generation, d.encoded_len)?;
                    }
                    match build_tree_from_leaves(&mut writer, dirty, leaf_fanout, interior_fanout)?
                    {
                        Some((new_root, lo, hi, pages, rows)) => {
                            (Some(new_root), pages, rows, lo, hi)
                        }
                        None => (None, 0, 0, Vec::new(), Vec::new()),
                    }
                }
                _ => unreachable!("base/delta combination exhausted"),
            };

        total_pages = total_pages.checked_add(page_count).ok_or_else(|| {
            RelationalRowPagePublicationError::Admission("row-page root count overflow".to_string())
        })?;
        tables.push(RelationalRowPageTableRoot {
            last_row_id,
            table: table_name,
            schema,
            schema_digest,
            column_count,
            row_count,
            next_page_id,
            first_descriptor: 0,
            page_count,
            lower_bound,
            upper_bound,
            dir_root,
        });
    }

    let external_refs = std::mem::take(&mut writer.external_refs);
    let dir_artifact = writer.finish()?;
    let mut dir_generations = BTreeMap::new();
    if let Some(pb) = prebuilt_base {
        if pb.dir_bytes > 0 && !should_compact {
            if !needs_full_dir_gen_scan {
                dir_generations.insert(pb.dir_generation, pb.dir_bytes);
            } else if let Some(base) = base {
                let mut live_gens = BTreeSet::new();
                for (block_ref, height) in external_refs {
                    collect_dir_generations(base, block_ref, height, &mut live_gens)?;
                }
                if live_gens.contains(&pb.dir_generation) {
                    dir_generations.insert(pb.dir_generation, pb.dir_bytes);
                }
            }
        }
    } else if base_is_chunked && !should_compact && !needs_full_dir_gen_scan {
        if let Some(base) = base {
            for entry in &base.manifest.dir_generations {
                dir_generations.insert(entry.generation, entry.allocated_bytes);
            }
        }
    } else if base_is_chunked
        && needs_full_dir_gen_scan
        && !should_compact
        && let Some(base) = base
    {
        let mut live_gens = BTreeSet::new();
        for (block_ref, height) in external_refs {
            collect_dir_generations(base, block_ref, height, &mut live_gens)?;
        }
        for entry in &base.manifest.dir_generations {
            if live_gens.contains(&entry.generation) {
                dir_generations.insert(entry.generation, entry.allocated_bytes);
            }
        }
    }
    if dir_artifact.encoded_len > 0 {
        dir_generations.insert(generation, dir_artifact.encoded_len);
    }

    Ok(ChunkedRootBuildOutput {
        tables,
        root_page_count: total_pages,
        reused_page_count: reused_pages,
        relocated_page_count,
        dir_artifact,
        physical_generations: occupancy.finish(generation),
        dir_generations: dir_generations
            .into_iter()
            .map(
                |(generation, allocated_bytes)| RelationalRowPageDirGeneration {
                    generation,
                    allocated_bytes,
                },
            )
            .collect(),
    })
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(in crate::relational::row_page::publication) struct ChunkedBulkRootOutput {
    pub(in crate::relational::row_page::publication) tables: Vec<RelationalRowPageTableRoot>,
    pub(in crate::relational::row_page::publication) root_page_count: u64,
    pub(in crate::relational::row_page::publication) live_pages: u64,
    pub(in crate::relational::row_page::publication) live_bytes: u64,
    pub(in crate::relational::row_page::publication) dir_artifact:
        RelationalRowPageArtifactMetadata,
    pub(in crate::relational::row_page::publication) dir_generations:
        Vec<RelationalRowPageDirGeneration>,
}

/// Writes an `SKRPDB01` chunked directory tree directly from sorted bulk-import
/// table descriptors so generation-1 bulk imports publish `SKRPGM06` without a
/// first-open background migration (`hawdb#3223`).
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(in crate::relational::row_page::publication) fn write_chunked_bulk_root(
    dir_file: File,
    generation: u64,
    config: RelationalRowPagePublicationConfig,
    tables: BTreeMap<String, super::super::BulkTableRootInput>,
) -> Result<ChunkedBulkRootOutput, RelationalRowPagePublicationError> {
    let mut writer = DirBlockWriter::new(dir_file, generation, None);
    let mut descriptor_count = 0u64;
    let mut key_bytes = 0u64;
    let mut live_pages = 0u64;
    let mut live_bytes = 0u64;
    let mut table_roots = Vec::with_capacity(tables.len());

    for (table_name, input) in tables {
        let mut table_upper: Option<&[u8]> = None;
        let mut leaves = Vec::with_capacity(input.descriptors.len());
        for descriptor in &input.descriptors {
            if let Some(prev_upper) = table_upper
                && prev_upper >= descriptor.lower_bound.as_slice()
            {
                return Err(RelationalRowPagePublicationError::Admission(format!(
                    "table {table_name} row-page bounds overlap or are unordered"
                )));
            }
            if descriptor_count >= config.max_root_pages.get() {
                return Err(RelationalRowPagePublicationError::Admission(format!(
                    "row-page root exceeds page limit {}",
                    config.max_root_pages
                )));
            }
            let lower_len = u32::try_from(descriptor.lower_bound.len()).map_err(|_| {
                RelationalRowPagePublicationError::Admission(
                    "row-page lower bound length exceeds u32".to_string(),
                )
            })?;
            let upper_len = u32::try_from(descriptor.upper_bound.len()).map_err(|_| {
                RelationalRowPagePublicationError::Admission(
                    "row-page upper bound length exceeds u32".to_string(),
                )
            })?;
            key_bytes = key_bytes
                .checked_add(u64::from(lower_len))
                .and_then(|bytes| bytes.checked_add(u64::from(upper_len)))
                .ok_or_else(|| {
                    RelationalRowPagePublicationError::Admission(
                        "row-page root key byte count overflow".to_string(),
                    )
                })?;
            if key_bytes > config.max_root_key_bytes.get() {
                return Err(RelationalRowPagePublicationError::Admission(format!(
                    "row-page root keys contain {key_bytes} bytes, exceeding limit {}",
                    config.max_root_key_bytes
                )));
            }

            descriptor_count += 1;
            live_pages += 1;
            live_bytes = live_bytes
                .checked_add(u64::from(descriptor.page_integrity.encoded_len))
                .ok_or_else(|| {
                    RelationalRowPagePublicationError::Admission(
                        "row-page live bytes overflow".to_string(),
                    )
                })?;
            table_upper = Some(descriptor.upper_bound.as_slice());
            leaves.push(descriptor_to_leaf(descriptor));
        }

        let (dir_root, page_count, row_count, lower_bound, upper_bound) =
            match build_tree_from_leaves(
                &mut writer,
                leaves,
                super::super::DEFAULT_ROW_PAGE_DIR_LEAF_FANOUT,
                super::super::DEFAULT_ROW_PAGE_DIR_INTERIOR_FANOUT,
            )? {
                Some((root_ref, lo, hi, pages, rows)) => (Some(root_ref), pages, rows, lo, hi),
                None => (None, 0, 0, Vec::new(), Vec::new()),
            };

        table_roots.push(RelationalRowPageTableRoot {
            last_row_id: input.last_row_id,
            table: table_name,
            schema: input.schema,
            schema_digest: input.schema_digest,
            column_count: input.column_count,
            row_count,
            next_page_id: input.next_page_id,
            first_descriptor: 0,
            page_count,
            lower_bound,
            upper_bound,
            dir_root,
        });
    }

    let dir_artifact = writer.finish()?;
    let dir_generations = if dir_artifact.encoded_len > 0 {
        vec![RelationalRowPageDirGeneration {
            generation,
            allocated_bytes: dir_artifact.encoded_len,
        }]
    } else {
        Vec::new()
    };

    Ok(ChunkedBulkRootOutput {
        tables: table_roots,
        root_page_count: descriptor_count,
        live_pages,
        live_bytes,
        dir_artifact,
        dir_generations,
    })
}

pub(in crate::relational::row_page::publication) fn read_block_from_file(
    file: &File,
    block_ref: RowPageDirBlockRef,
) -> Result<RowPageDirBlock, RelationalRowPagePublicationError> {
    read_block_bytes_from_file(file, block_ref).map(|(_, block)| block)
}

pub(in crate::relational::row_page::publication) fn read_block_bytes_from_file(
    file: &File,
    block_ref: RowPageDirBlockRef,
) -> Result<(Vec<u8>, RowPageDirBlock), RelationalRowPagePublicationError> {
    let mut buf = vec![0_u8; block_ref.len as usize];
    read_exact_at(file, &mut buf, block_ref.offset)
        .map_err(durability("read row-page directory block"))?;
    let block = decode_verified_block(&buf, block_ref)
        .map_err(|error| RelationalRowPagePublicationError::Corrupt(error.to_string()))?;
    Ok((buf, block))
}

pub(in crate::relational::row_page::publication) fn find_descriptor(
    reader: &RelationalRowPageRootReader,
    dir_root: RowPageDirTableRoot,
    encoded_key: &[u8],
    serving: Option<&ServingCache>,
) -> Result<
    (Option<(u64, RelationalRowPageRootDescriptor)>, usize),
    RelationalRowPagePublicationError,
> {
    let mut block_ref = dir_root.root;
    let mut height = dir_root.height;
    let mut reads = 0_usize;
    let mut ordinal_base = 0_u64;
    loop {
        let source = reader.read_dir_block_source(block_ref, serving)?;
        reads += 1;
        let block = match source {
            DirBlockSource::Read(block) => block,
            DirBlockSource::Cached(lease) => {
                let selected =
                    select_in_previously_verified_block(&lease.into_bytes(), encoded_key).map_err(
                        |error| RelationalRowPagePublicationError::Corrupt(error.to_string()),
                    )?;
                match selected {
                    RowPageDirSelection::Leaf { index, entry } if height == 1 => {
                        let descriptor = leaf_to_descriptor(&entry)?;
                        return Ok((Some((ordinal_base + index, descriptor)), reads));
                    }
                    RowPageDirSelection::Child {
                        pages_before,
                        child,
                    } if height > 1 => {
                        ordinal_base = ordinal_base.saturating_add(pages_before);
                        block_ref = child;
                        height -= 1;
                        continue;
                    }
                    _ => {
                        return Err(RelationalRowPagePublicationError::Corrupt(
                            "row-page directory block kind does not match height".to_string(),
                        ))
                    }
                }
            }
        };
        match (height, block) {
            (1, RowPageDirBlock::Leaf(entries)) => {
                // Match flat binary search: select the first entry with
                // upper_bound >= encoded_key, or the last entry if beyond end.
                if entries.is_empty() {
                    return Ok((None, reads));
                }
                let idx = entries
                    .partition_point(|e| e.upper_bound.as_slice() < encoded_key)
                    .min(entries.len() - 1);
                let descriptor = leaf_to_descriptor(&entries[idx])?;
                return Ok((Some((ordinal_base + idx as u64, descriptor)), reads));
            }
            (h, RowPageDirBlock::Interior(children)) if h > 1 => {
                if children.is_empty() {
                    return Ok((None, reads));
                }
                let idx = children
                    .partition_point(|c| c.last_upper_bound.as_slice() < encoded_key)
                    .min(children.len() - 1);
                for skipped in &children[..idx] {
                    ordinal_base = ordinal_base.saturating_add(skipped.subtree_page_count);
                }
                block_ref = children[idx].child;
                height = h - 1;
            }
            _ => {
                return Err(RelationalRowPagePublicationError::Corrupt(
                    "row-page directory block kind does not match height".to_string(),
                ));
            }
        }
    }
}

pub(in crate::relational::row_page::publication) fn read_descriptor_by_ordinal(
    reader: &RelationalRowPageRootReader,
    dir_root: RowPageDirTableRoot,
    mut ordinal: u64,
    serving: Option<&ServingCache>,
) -> Result<RelationalRowPageRootDescriptor, RelationalRowPagePublicationError> {
    let mut block_ref = dir_root.root;
    let mut height = dir_root.height;
    loop {
        let block = match reader.read_dir_block_source(block_ref, serving)? {
            DirBlockSource::Read(block) => block,
            DirBlockSource::Cached(lease) => {
                let selected =
                    select_ordinal_in_previously_verified_block(&lease.into_bytes(), ordinal)
                        .map_err(|error| {
                            RelationalRowPagePublicationError::Corrupt(error.to_string())
                        })?;
                match selected {
                    Some(RowPageDirSelection::Leaf { entry, .. }) if height == 1 => {
                        return leaf_to_descriptor(&entry);
                    }
                    Some(RowPageDirSelection::Child {
                        pages_before,
                        child,
                    }) if height > 1 => {
                        ordinal -= pages_before;
                        block_ref = child;
                        height -= 1;
                        continue;
                    }
                    _ => {
                        return Err(RelationalRowPagePublicationError::Corrupt(
                            "row-page directory ordinal does not match its blocks".to_string(),
                        ))
                    }
                }
            }
        };
        match (height, block) {
            (1, RowPageDirBlock::Leaf(entries)) => {
                let entry = entries.get(ordinal as usize).ok_or_else(|| {
                    RelationalRowPagePublicationError::Corrupt(
                        "row-page directory ordinal exceeds leaf entries".to_string(),
                    )
                })?;
                return leaf_to_descriptor(entry);
            }
            (h, RowPageDirBlock::Interior(children)) if h > 1 => {
                let mut found = None;
                for child in children {
                    if ordinal < child.subtree_page_count {
                        found = Some(child.child);
                        break;
                    }
                    ordinal -= child.subtree_page_count;
                }
                block_ref = found.ok_or_else(|| {
                    RelationalRowPagePublicationError::Corrupt(
                        "row-page directory ordinal exceeds subtree page count".to_string(),
                    )
                })?;
                height = h - 1;
            }
            _ => {
                return Err(RelationalRowPagePublicationError::Corrupt(
                    "row-page directory block kind does not match height".to_string(),
                ));
            }
        }
    }
}

pub(in crate::relational::row_page::publication) fn visit_table_leaves<F>(
    reader: &RelationalRowPageRootReader,
    block_ref: RowPageDirBlockRef,
    height: u8,
    visitor: &mut F,
) -> Result<(), RelationalRowPagePublicationError>
where
    F: FnMut(&RelationalRowPageRootDescriptor) -> Result<(), RelationalRowPagePublicationError>,
{
    let block = reader.read_dir_block(block_ref)?;
    match (height, block) {
        (1, RowPageDirBlock::Leaf(entries)) => {
            for entry in &entries {
                let descriptor = leaf_to_descriptor(entry)?;
                visitor(&descriptor)?;
            }
            Ok(())
        }
        (h, RowPageDirBlock::Interior(children)) if h > 1 => {
            for child in children {
                visit_table_leaves(reader, child.child, h - 1, visitor)?;
            }
            Ok(())
        }
        _ => Err(RelationalRowPagePublicationError::Corrupt(
            "row-page directory block kind does not match height".to_string(),
        )),
    }
}
