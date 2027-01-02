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

//! Bounded sparse directory for lexical posting-block descriptors (#1775).
//!
//! Modern segments with 1 MiB target blocks have hundreds to thousands of
//! posting blocks; legacy 128-posting/block segments can have tens of
//! thousands. Keeping every `BlockDescriptor` (plus its two heap `String`
//! boundary keys) permanently resident scales linearly with document body
//! length.
//!
//! When a segment has more than [`MAX_RESIDENT_POSTING_BLOCKS`] posting blocks
//! and a readable immutable manifest source is available, the reader drops the
//! posting entries from `manifest.blocks` after validation and retains at most
//! [`MAX_POSTING_DIR_ANCHORS`] evenly spaced bucket anchors (each storing key
//! bounds, byte span inside the existing `search_lexical.manifest.*.hawdb`
//! JSON file, and CRC32c checksum). Per-query lookups binary-search the
//! anchors, read and verify only the matching bucket(s) via `pread`, and
//! release the decoded descriptors when the query finishes.
//!
//! No on-disk format changes are required, so all existing and legacy
//! manifests benefit immediately without rebuilding or bumping reader versions.

use super::posting_ranges::counted_key_comparison;
use super::{
    query_context, query_term, BlockDescriptor, BlockKind, Digest, LexicalProjectionReader,
    QueryContext,
};
use crate::error::{HawDBError, Result};
use hawdb_executor::QueryMemoryLease;
use hawdb_storage::file_io::{File, PooledEvictionPinFactory, ReadOnlyFilePool};
use std::borrow::Borrow;
use std::collections::BTreeSet;
use std::ops::Range;
use std::path::Path;

/// Segments with at most this many posting blocks keep them inline in
/// `manifest.blocks` (zero extra I/O on small test fixtures).
pub(super) const MAX_RESIDENT_POSTING_BLOCKS: usize = 64;

/// Maximum number of sparse directory anchors kept resident per lexical
/// projection regardless of body length, document count, or block density.
pub(super) const MAX_POSTING_DIR_ANCHORS: usize = 64;

#[derive(Debug)]
struct DirectoryAnchor {
    min_key: Box<str>,
    max_key: Box<str>,
    block_count: usize,
    byte_start: u64,
    byte_end: u64,
    checksum: u64,
}

impl DirectoryAnchor {
    fn heap_bytes(&self) -> usize {
        self.min_key.len().saturating_add(self.max_key.len())
    }
}

#[derive(Clone)]
pub(crate) enum ManifestDirectorySource<'a> {
    Pooled {
        path: &'a Path,
        len: u64,
        fd_pool: ReadOnlyFilePool,
        pin_factory: Option<PooledEvictionPinFactory>,
    },
    Path {
        path: &'a Path,
        len: u64,
    },
}

impl std::fmt::Debug for ManifestDirectorySource<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pooled { path, len, .. } => formatter
                .debug_struct("Pooled")
                .field("path", path)
                .field("len", len)
                .finish(),
            Self::Path { path, len } => formatter
                .debug_struct("Path")
                .field("path", path)
                .field("len", len)
                .finish(),
        }
    }
}

impl ManifestDirectorySource<'_> {
    fn expected_len(&self) -> u64 {
        match self {
            Self::Pooled { len, .. } | Self::Path { len, .. } => *len,
        }
    }

    fn open_file(&self) -> Result<File> {
        match self {
            Self::Pooled {
                path,
                len,
                fd_pool,
                pin_factory,
            } => File::open_pooled_read_only_with_pin(fd_pool, path, *len, pin_factory.clone())
                .map_err(HawDBError::from),
            Self::Path { path, len } => {
                let file = File::open(path)?;
                let actual = file.metadata()?.len();
                if actual != *len {
                    return Err(HawDBError::Storage(format!(
                        "lexical manifest length mismatch: expected {len}, got {actual}"
                    )));
                }
                Ok(file)
            }
        }
    }
}

#[derive(Debug)]
pub(super) struct PagedPostingDirectory {
    anchors: Box<[DirectoryAnchor]>,
    file: File,
    max_block_bytes: u64,
    retained_bytes: usize,
    #[cfg(test)]
    total_blocks: usize,
}

#[derive(Debug)]
pub(super) enum PostingBlockDirectory {
    /// Posting descriptors live directly in `manifest.blocks[posting_start..]`.
    Inline { posting_start: usize },
    /// `manifest.blocks` holds only `BlockKind::Documents`; posting descriptors
    /// are resolved on demand from the manifest JSON via sparse anchors.
    Paged(PagedPostingDirectory),
}

impl PostingBlockDirectory {
    /// Splits validated `manifest.blocks` into resident document blocks plus a
    /// bounded posting directory when a manifest source and raw bytes exist.
    pub(super) fn build(
        blocks: &mut Vec<BlockDescriptor>,
        raw_manifest_bytes: Option<&[u8]>,
        source: Option<ManifestDirectorySource<'_>>,
        max_block_bytes: u64,
    ) -> Result<Self> {
        let posting_start = blocks.partition_point(|block| block.kind == BlockKind::Documents);
        let posting_count = blocks.len().saturating_sub(posting_start);
        if posting_count <= MAX_RESIDENT_POSTING_BLOCKS {
            return Ok(Self::Inline { posting_start });
        }
        let (Some(raw_bytes), Some(source)) = (raw_manifest_bytes, source) else {
            return Ok(Self::Inline { posting_start });
        };
        if raw_bytes.len() as u64 != source.expected_len() {
            return Ok(Self::Inline { posting_start });
        }
        let Some(spans) = scan_manifest_block_spans(raw_bytes)? else {
            return Ok(Self::Inline { posting_start });
        };
        if spans.len() != blocks.len() {
            return Ok(Self::Inline { posting_start });
        }
        let posting_blocks = &blocks[posting_start..];
        let posting_spans = &spans[posting_start..];
        let bucket_size = posting_count.div_ceil(MAX_POSTING_DIR_ANCHORS);
        let mut anchors = Vec::with_capacity(posting_count.div_ceil(bucket_size));
        let mut anchor_heap_bytes = 0usize;
        for (block_chunk, span_chunk) in posting_blocks
            .chunks(bucket_size)
            .zip(posting_spans.chunks(bucket_size))
        {
            let byte_start = span_chunk.first().expect("non-empty chunk").0;
            let byte_end = span_chunk.last().expect("non-empty chunk").1;
            let mut hasher = Digest::new();
            hasher.update(&raw_bytes[byte_start as usize..byte_end as usize]);
            let checksum = hasher.finish();
            let first = block_chunk.first().expect("non-empty chunk");
            let last = block_chunk.last().expect("non-empty chunk");
            let anchor = DirectoryAnchor {
                min_key: first.min_key.as_str().into(),
                max_key: last.max_key.as_str().into(),
                block_count: block_chunk.len(),
                byte_start,
                byte_end,
                checksum,
            };
            anchor_heap_bytes = anchor_heap_bytes.saturating_add(anchor.heap_bytes());
            anchors.push(anchor);
        }
        let file = source.open_file()?;
        let anchors = anchors.into_boxed_slice();
        let retained_bytes = anchors
            .len()
            .saturating_mul(std::mem::size_of::<DirectoryAnchor>())
            .saturating_add(anchor_heap_bytes);
        blocks.truncate(posting_start);
        blocks.shrink_to_fit();
        Ok(Self::Paged(PagedPostingDirectory {
            anchors,
            file,
            max_block_bytes,
            retained_bytes,
            #[cfg(test)]
            total_blocks: posting_count,
        }))
    }

    pub(super) fn retained_capacity_bytes(&self) -> usize {
        match self {
            Self::Inline { .. } => 0,
            Self::Paged(paged) => paged.retained_bytes,
        }
    }

    pub(super) fn is_paged(&self) -> bool {
        matches!(self, Self::Paged(_))
    }

    #[cfg(test)]
    pub(super) fn anchor_count(&self) -> usize {
        match self {
            Self::Inline { .. } => 0,
            Self::Paged(paged) => paged.anchors.len(),
        }
    }

    #[cfg(test)]
    pub(super) fn posting_block_count(&self, manifest_blocks: &[BlockDescriptor]) -> usize {
        match self {
            Self::Inline { posting_start } => manifest_blocks.len().saturating_sub(*posting_start),
            Self::Paged(paged) => paged.total_blocks,
        }
    }
}

pub(super) enum PostingBlocksView<'a> {
    Borrowed(&'a [BlockDescriptor]),
    Owned(Vec<BlockDescriptor>),
}

impl PostingBlocksView<'_> {
    pub(super) fn as_slice(&self) -> &[BlockDescriptor] {
        match self {
            Self::Borrowed(slice) => slice,
            Self::Owned(vec) => vec.as_slice(),
        }
    }
}

/// Per-query resolved posting-block descriptors and term ranges pointing into
/// `blocks`. Zero-copy for inline directories; reads only matching sparse
/// buckets once per query for paged directories.
pub(super) struct ResolvedPostingBlocks<'a> {
    blocks: PostingBlocksView<'a>,
    ranges: Vec<Range<usize>>,
    // Declared after `blocks` and `ranges` so decoded descriptors are freed
    // before releasing their query-memory leases.
    _memory: Vec<QueryMemoryLease>,
}

impl ResolvedPostingBlocks<'_> {
    pub(super) fn ranges(&self) -> &[Range<usize>] {
        &self.ranges
    }

    pub(super) fn blocks_in(&self, range: Range<usize>) -> &[BlockDescriptor] {
        &self.blocks.as_slice()[range]
    }

    pub(super) fn block(&self, index: usize) -> &BlockDescriptor {
        &self.blocks.as_slice()[index]
    }

    pub(super) fn statistics_block_bytes(&self) -> u64 {
        self.ranges
            .iter()
            .flat_map(|range| self.blocks_in(range.clone()))
            .map(|block| block.length)
            .max()
            .unwrap_or_default()
    }
}

impl PagedPostingDirectory {
    fn anchor_range(&self, term: &str) -> Range<usize> {
        let end = self
            .anchors
            .partition_point(|anchor| counted_key_comparison(anchor.min_key.as_ref() <= term));
        let first = self.anchors[..end]
            .partition_point(|anchor| counted_key_comparison(anchor.max_key.as_ref() < term));
        first..end
    }

    fn read_bucket(
        &self,
        anchor: &DirectoryAnchor,
        out: &mut Vec<BlockDescriptor>,
        context: Option<QueryContext<'_>>,
        leases: &mut Vec<QueryMemoryLease>,
    ) -> Result<()> {
        let byte_len = anchor
            .byte_end
            .checked_sub(anchor.byte_start)
            .ok_or_else(|| HawDBError::Storage("lexical directory bucket range overflow".into()))?;
        let byte_len = usize::try_from(byte_len).map_err(|_| {
            HawDBError::Storage("lexical directory bucket exceeds address space".into())
        })?;
        let _buffer_lease = context
            .map(|ctx| ctx.memory.reserve(byte_len))
            .transpose()?;
        let mut buffer = vec![0u8; byte_len];
        self.file
            .read_exact_at(&mut buffer, anchor.byte_start)
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!("lexical directory bucket read failed: {error}"))
                })
            })?;
        let mut hasher = Digest::new();
        hasher.update(&buffer);
        if hasher.finish() != anchor.checksum {
            return Err(HawDBError::Storage(
                "lexical directory bucket checksum mismatch".into(),
            ));
        }
        let before = out.len();
        decode_bucket_elements(&buffer, out, self.max_block_bytes)?;
        let decoded = out.len() - before;
        if decoded != anchor.block_count {
            return Err(HawDBError::Storage(format!(
                "lexical directory bucket count mismatch: expected {}, got {decoded}",
                anchor.block_count
            )));
        }
        let first = &out[before];
        let last = &out[out.len() - 1];
        if first.min_key.as_str() != anchor.min_key.as_ref()
            || last.max_key.as_str() != anchor.max_key.as_ref()
        {
            return Err(HawDBError::Storage(
                "lexical directory bucket bounds mismatch".into(),
            ));
        }
        if let Some(ctx) = context {
            let key_bytes = out[before..].iter().fold(0usize, |sum, block| {
                sum.saturating_add(block.min_key.capacity())
                    .saturating_add(block.max_key.capacity())
            });
            if key_bytes > 0 {
                leases.push(ctx.memory.reserve(key_bytes)?);
            }
        }
        Ok(())
    }

    fn resolve<'a, T: Borrow<str> + Ord>(
        &self,
        query_terms: &BTreeSet<T>,
        context: Option<QueryContext<'_>>,
    ) -> Result<ResolvedPostingBlocks<'a>> {
        query_context::check(context)?;
        let anchor_ranges: Vec<Range<usize>> = query_terms
            .iter()
            .map(|term| self.anchor_range(query_term(term)))
            .collect();
        let mut needed: Vec<usize> = Vec::new();
        for range in &anchor_ranges {
            for idx in range.clone() {
                if needed.last().copied() != Some(idx)
                    && let Err(pos) = needed.binary_search(&idx)
                {
                    needed.insert(pos, idx);
                }
            }
        }
        if needed.is_empty() {
            let ranges = vec![0..0; anchor_ranges.len()];
            return Ok(ResolvedPostingBlocks {
                blocks: PostingBlocksView::Owned(Vec::new()),
                ranges,
                _memory: Vec::new(),
            });
        }
        let total_blocks: usize = needed
            .iter()
            .map(|&idx| self.anchors[idx].block_count)
            .sum();
        let mut leases = Vec::new();
        if let Some(ctx) = context {
            let block_struct_bytes = total_blocks
                .checked_mul(std::mem::size_of::<BlockDescriptor>())
                .ok_or_else(|| {
                    HawDBError::Execution("lexical directory blocks exceed address space".into())
                })?;
            if block_struct_bytes > 0 {
                leases.push(ctx.memory.reserve(block_struct_bytes)?);
            }
        }
        let mut blocks = Vec::with_capacity(total_blocks);
        let mut offsets = Vec::with_capacity(needed.len());
        for &anchor_idx in &needed {
            query_context::check(context)?;
            let start = blocks.len();
            self.read_bucket(&self.anchors[anchor_idx], &mut blocks, context, &mut leases)?;
            offsets.push((anchor_idx, start..blocks.len()));
        }
        let mut ranges = Vec::with_capacity(anchor_ranges.len());
        for (term, a_range) in query_terms.iter().map(query_term).zip(&anchor_ranges) {
            if a_range.is_empty() {
                ranges.push(0..0);
                continue;
            }
            let first_pos = offsets
                .binary_search_by_key(&a_range.start, |(idx, _)| *idx)
                .expect("bucket loaded");
            let last_pos = offsets
                .binary_search_by_key(&(a_range.end - 1), |(idx, _)| *idx)
                .expect("bucket loaded");
            let slice_start = offsets[first_pos].1.start;
            let slice_end = offsets[last_pos].1.end;
            let slice = &blocks[slice_start..slice_end];
            let end = slice
                .partition_point(|block| counted_key_comparison(block.min_key.as_str() <= term));
            let first = slice[..end]
                .partition_point(|block| counted_key_comparison(block.max_key.as_str() < term));
            ranges.push(slice_start + first..slice_start + end);
        }
        Ok(ResolvedPostingBlocks {
            blocks: PostingBlocksView::Owned(blocks),
            ranges,
            _memory: leases,
        })
    }
}

impl LexicalProjectionReader {
    pub(super) fn resolve_posting_blocks<T: Borrow<str> + Ord>(
        &self,
        query_terms: &BTreeSet<T>,
        context: Option<QueryContext<'_>>,
    ) -> Result<ResolvedPostingBlocks<'_>> {
        match &self.posting_directory {
            PostingBlockDirectory::Inline { posting_start } => {
                let postings = &self.manifest.blocks[*posting_start..];
                let ranges = query_terms
                    .iter()
                    .map(|term| {
                        let term = query_term(term);
                        let end = postings.partition_point(|block| {
                            counted_key_comparison(block.min_key.as_str() <= term)
                        });
                        let first = postings[..end].partition_point(|block| {
                            counted_key_comparison(block.max_key.as_str() < term)
                        });
                        first..end
                    })
                    .collect();
                Ok(ResolvedPostingBlocks {
                    blocks: PostingBlocksView::Borrowed(postings),
                    ranges,
                    _memory: Vec::new(),
                })
            }
            PostingBlockDirectory::Paged(paged) => paged.resolve(query_terms, context),
        }
    }

    #[cfg(test)]
    pub(crate) fn posting_directory_retained_bytes_for_test(&self) -> usize {
        self.posting_directory.retained_capacity_bytes()
    }

    #[cfg(test)]
    pub(crate) fn all_blocks_size_for_test(&self) -> (usize, usize) {
        let all = self.all_blocks_for_test();
        let inline = all.iter().map(std::mem::size_of_val).sum();
        let str_cap = all
            .iter()
            .map(|b| b.min_key.capacity() + b.max_key.capacity())
            .sum();
        (inline, str_cap)
    }

    #[cfg(test)]
    pub(super) fn all_blocks_for_test(&self) -> Vec<BlockDescriptor> {
        let mut all = self.manifest.blocks.clone();
        if let PostingBlockDirectory::Paged(paged) = &self.posting_directory {
            let mut leases = Vec::new();
            for anchor in &*paged.anchors {
                paged
                    .read_bucket(anchor, &mut all, None, &mut leases)
                    .unwrap();
            }
        }
        all
    }
}

/// Scans the JSON envelope bytes and returns `(byte_start, byte_end)` for every
/// element inside `"body"."blocks":[...]`. Returns `Ok(None)` if the expected
/// array structure is not matched cleanly.
fn scan_manifest_block_spans(bytes: &[u8]) -> Result<Option<Vec<(u64, u64)>>> {
    let mut i = 0usize;
    let len = bytes.len();
    let mut depth = 0usize;
    let mut in_body = false;
    let mut body_depth = 0usize;

    while i < len {
        let b = bytes[i];
        match b {
            b'"' => {
                let key_start = i + 1;
                i = skip_json_string(bytes, i)?;
                let key = &bytes[key_start..i - 1];
                let after_ws = skip_ws(bytes, i);
                if after_ws < len && bytes[after_ws] == b':' {
                    let val_start = skip_ws(bytes, after_ws + 1);
                    if depth == 1 && key == b"body" && val_start < len && bytes[val_start] == b'{' {
                        in_body = true;
                        body_depth = depth + 1;
                        i = val_start;
                        continue;
                    }
                    if in_body
                        && depth == body_depth
                        && key == b"blocks"
                        && val_start < len
                        && bytes[val_start] == b'['
                    {
                        return scan_array_element_spans(bytes, val_start).map(Some);
                    }
                }
            }
            b'{' | b'[' => {
                depth += 1;
                i += 1;
            }
            b'}' | b']' => {
                if in_body && depth == body_depth {
                    in_body = false;
                }
                depth = depth.saturating_sub(1);
                i += 1;
            }
            _ => i += 1,
        }
    }
    Ok(None)
}

fn scan_array_element_spans(bytes: &[u8], array_open: usize) -> Result<Vec<(u64, u64)>> {
    let mut i = skip_ws(bytes, array_open + 1);
    let len = bytes.len();
    let mut spans = Vec::new();
    if i < len && bytes[i] == b']' {
        return Ok(spans);
    }
    while i < len {
        let start = i;
        let open = bytes[i];
        if open != b'{' && open != b'[' {
            return Err(HawDBError::Storage(
                "lexical manifest block entry must be an object or array".into(),
            ));
        }
        i = skip_json_value(bytes, i)?;
        let end = i;
        spans.push((start as u64, end as u64));
        i = skip_ws(bytes, i);
        if i >= len {
            return Err(HawDBError::Storage(
                "unterminated lexical manifest blocks array".into(),
            ));
        }
        match bytes[i] {
            b',' => i = skip_ws(bytes, i + 1),
            b']' => return Ok(spans),
            _ => {
                return Err(HawDBError::Storage(
                    "unexpected byte in lexical manifest blocks array".into(),
                ));
            }
        }
    }
    Err(HawDBError::Storage(
        "unterminated lexical manifest blocks array".into(),
    ))
}

fn decode_bucket_elements(
    buffer: &[u8],
    out: &mut Vec<BlockDescriptor>,
    max_block_bytes: u64,
) -> Result<()> {
    let mut i = skip_ws(buffer, 0);
    let len = buffer.len();
    let mut previous_max: Option<String> = None;
    while i < len {
        let start = i;
        i = skip_json_value(buffer, i)?;
        let elem = &buffer[start..i];
        let block: BlockDescriptor = serde_json::from_slice(elem).map_err(|error| {
            HawDBError::Storage(format!("invalid lexical directory bucket entry: {error}"))
        })?;
        if block.kind != BlockKind::Postings
            || block.length == 0
            || block.entry_count == 0
            || block.length > max_block_bytes
            || block.min_key > block.max_key
            || block.ordinal_start != 0
            || previous_max
                .as_deref()
                .is_some_and(|max| max > block.min_key.as_str())
        {
            return Err(HawDBError::Storage(
                "lexical directory bucket entry is invalid or unordered".into(),
            ));
        }
        previous_max = Some(block.max_key.clone());
        out.push(block);
        i = skip_ws(buffer, i);
        if i == len {
            break;
        }
        if buffer[i] != b',' {
            return Err(HawDBError::Storage(
                "unexpected separator in lexical directory bucket".into(),
            ));
        }
        i = skip_ws(buffer, i + 1);
    }
    Ok(())
}

fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\n' | b'\r' | b'\t') {
        i += 1;
    }
    i
}

fn skip_json_string(bytes: &[u8], start: usize) -> Result<usize> {
    let mut i = start + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'"' => return Ok(i + 1),
            _ => i += 1,
        }
    }
    Err(HawDBError::Storage(
        "unterminated string in lexical manifest".into(),
    ))
}

fn skip_json_value(bytes: &[u8], start: usize) -> Result<usize> {
    let mut i = start;
    let mut depth = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => i = skip_json_string(bytes, i)?,
            b'{' | b'[' => {
                depth += 1;
                i += 1;
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                i += 1;
                if depth == 0 {
                    return Ok(i);
                }
            }
            _ => i += 1,
        }
    }
    Err(HawDBError::Storage(
        "unterminated value in lexical manifest".into(),
    ))
}

#[cfg(test)]
mod tests;
