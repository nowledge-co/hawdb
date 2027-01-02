// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Block-framed binary metadata sidecar segments (`HDMBLK01`, `metadata_encoding: "blocks1"`).
//!
//! Legacy `stream1` metadata sidecars store 2x hex-expanded TSV lines inside one
//! monolithic `HAWDB_COMPRESSED_V1` zstd stream per segment, forcing full-segment
//! decompression even for a single hit lookup and a 16x upfront memory reservation
//! in BM25 text-seed filtering.
//!
//! `blocks1` frames each segment's metadata documents as raw UTF-8 binary records
//! inside independently checksummed blocks behind a small binary index:
//!
//! ```text
//! segment := header (64) | index (index_len) | block[0] .. block[n-1]
//! header  := magic "HDMBLK01" (8)
//!          | layout_version u16 = 1
//!          | flags u8 = 0
//!          | reserved_u8 u8 = 0
//!          | block_count u32
//!          | document_count u32
//!          | index_len u32
//!          | uncompressed_len u64
//!          | reserved [u8; 32] = 0
//! entry   := compressed_len u32 | uncompressed_len u32
//!          | compressed_crc32c u32 | uncompressed_crc32c u32
//!          | document_count u32 | first_doc_index u32
//!          | codec u8 (0 = raw, 1 = zstd level 3) | pad [u8; 3] = 0
//!          | first_id_len u32 | last_id_len u32 | first_id | last_id
//! record  := id_len u32 | has_vector u8 | vector_ordinal u64 | metadata_count u32
//!          | id | metadata_count * (key_len u32 | val_len u32 | key | val)
//! ```
//!
//! All integers are little-endian. `SearchOutOfCoreRange.checksum` covers
//! `CRC32C(header || index)`, forming a 2-level integrity tree over every
//! block's compressed and uncompressed CRC32C. Selective lookups read and verify
//! only the matching block(s), and per-block adaptive compression skips zstd on
//! tiny or incompressible blocks.

use super::metadata_query::MetadataVisit;
use super::*;
use crate::build_memory::{checked_add as add, reserve_capacity, BuildMemory, MAP_ENTRY_BYTES};
use crate::document_encoding::HeaderSource;
use crate::lexical_projection::QueryContext;
use crate::SEARCH_COMPRESSION_LEVEL;
use hawdb_core::{RuntimeTaskContext, StorageFormatError, SEARCH_PROJECTION_MANIFEST_FORMAT};
use hawdb_executor::QueryMemoryAccount;
use hawdb_integrity::Crc32cHasher;
use hawdb_storage::compression::FrameEncoder;
use hawdb_storage::file_io::File;
use std::io::{Seek, SeekFrom, Write};

pub(super) const MAGIC: &[u8; 8] = b"HDMBLK01";
pub(super) const LAYOUT_VERSION: u16 = 1;
const CODEC_RAW: u8 = 0;
const CODEC_ZSTD: u8 = 1;
const HEADER_BYTES: usize = 64;
const ENTRY_FIXED_BYTES: usize = 36;
const RECORD_PREFIX_BYTES: usize = 17;
const PAIR_PREFIX_BYTES: usize = 8;
pub(super) const BLOCK_TARGET_BYTES: usize = 16 * 1024;
/// Require a worthwhile compression win before paying zstd decode cost on reads.
const MIN_ZSTD_SAVINGS_BYTES: usize = 64;
const INDEX_PREFETCH_BYTES: usize = 4 * 1024;
const INDEX_STACK_BYTES: usize = HEADER_BYTES + INDEX_PREFETCH_BYTES;
const INLINE_ID_ARENA_BYTES: usize = 256;

/// How a metadata sidecar artifact frames its descriptor segments and postings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum MetadataEncoding {
    /// Legacy `HAWDB_COMPRESSED_V1` hex-TSV metadata + `HDPOST02` postings.
    #[default]
    Stream1,
    /// Block-framed binary `HDMBLK01` metadata + compact `HDPOST03` postings.
    Blocks1,
}

impl MetadataEncoding {
    pub(super) fn is_stream1(&self) -> bool {
        *self == Self::Stream1
    }
}

fn invalid(reason: impl std::fmt::Display) -> HawDBError {
    HawDBError::Storage(format!("search metadata blocks {reason}"))
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut hasher = Crc32cHasher::new();
    hasher.update(bytes);
    hasher.finish_u32()
}

fn crc32c_u64(bytes: &[u8]) -> u64 {
    crate::checksum_bytes(bytes)
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"))
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
}

fn checked_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| invalid("length exceeds u32"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Header {
    block_count: u32,
    document_count: u32,
    index_len: u32,
    uncompressed_len: u64,
}

impl Header {
    fn encode(&self) -> [u8; HEADER_BYTES] {
        let mut bytes = [0u8; HEADER_BYTES];
        bytes[..8].copy_from_slice(MAGIC);
        bytes[8..10].copy_from_slice(&LAYOUT_VERSION.to_le_bytes());
        bytes[12..16].copy_from_slice(&self.block_count.to_le_bytes());
        bytes[16..20].copy_from_slice(&self.document_count.to_le_bytes());
        bytes[20..24].copy_from_slice(&self.index_len.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.uncompressed_len.to_le_bytes());
        bytes
    }

    fn declared_index_len(bytes: &[u8]) -> Result<usize> {
        if let hawdb_core::VersionedMagic::Newer(found) =
            hawdb_core::parse_versioned_magic(b"HDMBLK", 2, bytes, LAYOUT_VERSION)
        {
            return Err(HawDBError::UnsupportedStorageFormat(
                StorageFormatError::unsupported_version(
                    SEARCH_PROJECTION_MANIFEST_FORMAT,
                    found,
                    LAYOUT_VERSION,
                ),
            ));
        }
        if bytes.len() < HEADER_BYTES || &bytes[..8] != MAGIC {
            return Err(invalid("header is missing"));
        }
        Ok(u32_at(bytes, 20) as usize)
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let refuse = |feature: &'static str, tag: u64| {
            HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedFeature {
                format: SEARCH_PROJECTION_MANIFEST_FORMAT,
                feature,
                tag,
            })
        };
        if let hawdb_core::VersionedMagic::Newer(found) =
            hawdb_core::parse_versioned_magic(b"HDMBLK", 2, bytes, LAYOUT_VERSION)
        {
            return Err(HawDBError::UnsupportedStorageFormat(
                StorageFormatError::unsupported_version(
                    SEARCH_PROJECTION_MANIFEST_FORMAT,
                    found,
                    LAYOUT_VERSION,
                ),
            ));
        }
        if bytes.len() < HEADER_BYTES || &bytes[..8] != MAGIC {
            return Err(invalid("header is missing"));
        }
        let version = u16::from_le_bytes([bytes[8], bytes[9]]);
        if version == 0 {
            return Err(invalid("layout version 0 is invalid"));
        }
        if version > LAYOUT_VERSION {
            return Err(HawDBError::UnsupportedStorageFormat(
                StorageFormatError::UnsupportedVersion {
                    format: SEARCH_PROJECTION_MANIFEST_FORMAT,
                    found: version,
                    supported: LAYOUT_VERSION,
                },
            ));
        }
        if bytes[10] != 0 {
            return Err(refuse("search metadata block flags", u64::from(bytes[10])));
        }
        if bytes[11] != 0 {
            return Err(refuse(
                "search metadata block reserved byte",
                u64::from(bytes[11]),
            ));
        }
        if let Some(at) = bytes[32..HEADER_BYTES].iter().position(|byte| *byte != 0) {
            return Err(refuse(
                "search metadata block reserved field",
                (32 + at) as u64,
            ));
        }
        Ok(Self {
            block_count: u32_at(bytes, 12),
            document_count: u32_at(bytes, 16),
            index_len: u32_at(bytes, 20),
            uncompressed_len: u64_at(bytes, 24),
        })
    }
}

#[derive(Debug, Clone, Copy)]
struct IdSpan {
    start: u32,
    len: u32,
}

impl IdSpan {
    fn slice(self, arena: &[u8]) -> &str {
        let start = self.start as usize;
        let end = start + self.len as usize;
        std::str::from_utf8(&arena[start..end]).expect("validated UTF-8 index ID")
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
enum IdArena {
    Inline {
        bytes: [u8; INLINE_ID_ARENA_BYTES],
        len: usize,
    },
    Heap(Box<[u8]>),
}

impl IdArena {
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Inline { bytes, len } => &bytes[..*len],
            Self::Heap(bytes) => bytes,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct BlockEntry {
    pub(super) offset: u64,
    pub(super) compressed_len: u32,
    pub(super) uncompressed_len: u32,
    pub(super) compressed_crc: u32,
    pub(super) uncompressed_crc: u32,
    pub(super) document_count: u32,
    pub(super) first_doc_index: u32,
    pub(super) codec: u8,
    first_id: IdSpan,
    last_id: IdSpan,
}

#[derive(Debug)]
pub(super) enum IndexEntries {
    One(BlockEntry),
    Many(Vec<BlockEntry>),
}

impl IndexEntries {
    pub(super) fn as_slice(&self) -> &[BlockEntry] {
        match self {
            Self::One(entry) => std::slice::from_ref(entry),
            Self::Many(entries) => entries.as_slice(),
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.as_slice().len()
    }
}

impl std::ops::Index<usize> for IndexEntries {
    type Output = BlockEntry;

    fn index(&self, index: usize) -> &Self::Output {
        &self.as_slice()[index]
    }
}

impl<'a> IntoIterator for &'a IndexEntries {
    type Item = &'a BlockEntry;
    type IntoIter = std::slice::Iter<'a, BlockEntry>;

    fn into_iter(self) -> Self::IntoIter {
        self.as_slice().iter()
    }
}

#[derive(Debug)]
pub(super) struct MetadataIndex {
    header: Header,
    pub(super) entries: IndexEntries,
    id_arena: IdArena,
    _memory: Option<hawdb_executor::QueryMemoryLease>,
}

impl MetadataIndex {
    #[cfg(test)]
    pub(super) fn uses_heap_id_arena(&self) -> bool {
        matches!(self.id_arena, IdArena::Heap(_))
    }

    #[cfg(test)]
    pub(super) fn is_single_entry(&self) -> bool {
        matches!(self.entries, IndexEntries::One(_))
    }

    pub(super) fn first_id(&self, entry: &BlockEntry) -> &str {
        entry.first_id.slice(self.id_arena.as_bytes())
    }

    pub(super) fn last_id(&self, entry: &BlockEntry) -> &str {
        entry.last_id.slice(self.id_arena.as_bytes())
    }

    pub(super) fn find_block_by_id(&self, id: &str) -> Option<usize> {
        let entries = self.entries.as_slice();
        let arena = self.id_arena.as_bytes();
        let pos = entries.partition_point(|entry| entry.last_id.slice(arena) < id);
        let entry = entries.get(pos)?;
        (entry.first_id.slice(arena) <= id && id <= entry.last_id.slice(arena)).then_some(pos)
    }

    fn find_block_by_doc_index(&self, doc_index: usize) -> Option<usize> {
        let doc_index = u32::try_from(doc_index).ok()?;
        let entries = self.entries.as_slice();
        let pos = entries
            .partition_point(|entry| entry.first_doc_index + entry.document_count <= doc_index);
        let entry = entries.get(pos)?;
        (entry.first_doc_index <= doc_index
            && doc_index < entry.first_doc_index + entry.document_count)
            .then_some(pos)
    }
}

fn encoded_record_len(header: crate::document_encoding::Header<'_>) -> Result<usize> {
    let mut len = add(RECORD_PREFIX_BYTES, header.id.len())?;
    for (key, value) in header.metadata {
        len = add(len, add(PAIR_PREFIX_BYTES, add(key.len(), value.len())?)?)?;
    }
    Ok(len)
}

fn write_record(
    output: &mut Vec<u8>,
    header: crate::document_encoding::Header<'_>,
    vector_ordinal: Option<u64>,
) -> Result<()> {
    output.extend_from_slice(&checked_u32(header.id.len())?.to_le_bytes());
    output.push(u8::from(vector_ordinal.is_some()));
    output.extend_from_slice(&vector_ordinal.unwrap_or(0).to_le_bytes());
    output.extend_from_slice(&checked_u32(header.metadata.len())?.to_le_bytes());
    output.extend_from_slice(header.id.as_bytes());
    for (key, value) in header.metadata {
        output.extend_from_slice(&checked_u32(key.len())?.to_le_bytes());
        output.extend_from_slice(&checked_u32(value.len())?.to_le_bytes());
        output.extend_from_slice(key.as_bytes());
        output.extend_from_slice(value.as_bytes());
    }
    Ok(())
}

pub(super) struct AppendMetadataLimits {
    pub(super) max_uncompressed_bytes: u64,
    pub(super) max_compressed_bytes: u64,
}

/// Streams one segment's metadata headers directly into `output` as an
/// `HDMBLK01` block-framed binary segment, charging every working buffer and
/// compression workspace to `memory`.
///
/// Header and index slots are sized before writing blocks so blocks stream
/// straight to disk one at a time without buffering the compressed segment or
/// allocating a second full-segment output `Vec`.
#[allow(clippy::too_many_arguments)]
pub(super) fn append_segment_with_vector_flags<D: HeaderSource>(
    output: &mut File,
    metadata_offset: &mut u64,
    documents: &[D],
    external_vector_flags: &[bool],
    vector_ordinal_base: u64,
    limits: AppendMetadataLimits,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<SearchOutOfCoreRange> {
    if documents.is_empty() {
        return Err(invalid("cannot encode an empty metadata segment"));
    }
    crate::build_control::checkpoint(task)?;
    // Plan block boundaries from exact binary record lengths while charging the
    // plan vector to the build spool account.
    let mut plan_memory = memory.spool.reserve(0)?;
    let mut plan: Vec<(usize, usize, usize)> = Vec::new();
    let mut start = 0usize;
    let mut block_bytes = 0usize;
    let mut max_block_bytes = 0usize;
    let mut total_uncompressed = 0u64;
    let mut previous_id: Option<&str> = None;
    for (index, doc) in documents.iter().enumerate() {
        if index.is_multiple_of(64) {
            crate::build_control::checkpoint(task)?;
        }
        let header = doc.header();
        if previous_id.is_some_and(|prev| prev >= header.id) {
            return Err(invalid("document IDs are not strictly increasing"));
        }
        previous_id = Some(header.id);
        let len = encoded_record_len(header)?;
        total_uncompressed = total_uncompressed
            .checked_add(len as u64)
            .filter(|total| *total <= limits.max_uncompressed_bytes)
            .ok_or_else(|| invalid("segment exceeds uncompressed metadata limit"))?;
        if index != start && block_bytes.saturating_add(len) > BLOCK_TARGET_BYTES {
            if plan.len() == plan.capacity() {
                let capacity = (plan.len() + 1).max(2 * plan.len());
                reserve_capacity(&mut plan, capacity, &mut plan_memory)?;
            }
            plan.push((start, index, block_bytes));
            max_block_bytes = max_block_bytes.max(block_bytes);
            start = index;
            block_bytes = 0;
        }
        block_bytes = add(block_bytes, len)?;
    }
    if plan.len() == plan.capacity() {
        let capacity = plan.len() + 1;
        reserve_capacity(&mut plan, capacity, &mut plan_memory)?;
    }
    plan.push((start, documents.len(), block_bytes));
    max_block_bytes = max_block_bytes.max(block_bytes);

    let mut index_len = 0usize;
    for &(first, end, _) in &plan {
        let first_id = documents[first].header().id;
        let last_id = documents[end - 1].header().id;
        index_len = add(
            index_len,
            add(ENTRY_FIXED_BYTES, add(first_id.len(), last_id.len())?)?,
        )?;
    }
    let frame_len = add(HEADER_BYTES, index_len)?;
    let frame_len_u64 = frame_len as u64;
    let compressed_limit = limits
        .max_compressed_bytes
        .checked_sub(frame_len_u64)
        .ok_or_else(|| invalid("segment exceeds compressed metadata limit"))?;

    let mut index_memory = memory.spool.reserve(0)?;
    let mut index = Vec::new();
    reserve_capacity(&mut index, frame_len, &mut index_memory)?;
    index.resize(HEADER_BYTES, 0);

    let mut raw_memory = memory.spool.reserve(0)?;
    let mut raw_block = Vec::new();
    reserve_capacity(&mut raw_block, max_block_bytes, &mut raw_memory)?;

    let needs_zstd = max_block_bytes >= MIN_ZSTD_SAVINGS_BYTES * 2;
    let zstd_workspace = if needs_zstd {
        Some(
            memory
                .retained
                .reserve(crate::build_memory::compression::workspace_bytes()?)?,
        )
    } else {
        None
    };
    let zstd_staging = if needs_zstd {
        Some(memory.spool.reserve(FrameEncoder::staging_bytes())?)
    } else {
        None
    };
    let mut compressed_memory = memory.spool.reserve(0)?;
    let mut compressed_block = Vec::new();
    if needs_zstd {
        reserve_capacity(
            &mut compressed_block,
            max_block_bytes,
            &mut compressed_memory,
        )?;
    }

    let file_start = *metadata_offset;
    let blocks_start = file_start
        .checked_add(frame_len_u64)
        .ok_or_else(|| invalid("metadata sidecar offset overflow"))?;
    output.seek(SeekFrom::Start(blocks_start))?;

    let mut frame_encoder: Option<FrameEncoder> = None;
    let mut next_vector_ordinal = vector_ordinal_base;
    let mut compressed_total = 0u64;

    for &(first, end, expected_len) in &plan {
        crate::build_control::checkpoint(task)?;
        raw_block.clear();
        for (local_idx, doc) in documents[first..end].iter().enumerate() {
            let doc_idx = first + local_idx;
            let header = doc.header();
            let has_vector = header.embedding.is_some()
                || external_vector_flags.get(doc_idx).copied().unwrap_or(false);
            let ordinal = if has_vector {
                let current = next_vector_ordinal;
                next_vector_ordinal = next_vector_ordinal
                    .checked_add(1)
                    .ok_or_else(|| invalid("vector ordinal overflow"))?;
                Some(current)
            } else {
                None
            };
            write_record(&mut raw_block, header, ordinal)?;
        }
        if raw_block.len() != expected_len {
            return Err(invalid("encoded block size disagreed with plan"));
        }
        let uncompressed_crc = crc32c(&raw_block);
        let codec = compress_block_into(&raw_block, &mut frame_encoder, &mut compressed_block)?;
        let payload: &[u8] = if codec == CODEC_ZSTD {
            &compressed_block
        } else {
            &raw_block
        };
        let compressed_crc = if codec == CODEC_RAW {
            uncompressed_crc
        } else {
            crc32c(payload)
        };
        let payload_len = payload.len() as u64;
        compressed_total = compressed_total
            .checked_add(payload_len)
            .filter(|total| *total <= compressed_limit)
            .ok_or_else(|| invalid("segment exceeds compressed metadata limit"))?;
        output.write_all(payload)?;

        let compressed_len = checked_u32(payload.len())?;
        let uncompressed_len = checked_u32(raw_block.len())?;
        let first_id = documents[first].header().id;
        let last_id = documents[end - 1].header().id;
        index.extend_from_slice(&compressed_len.to_le_bytes());
        index.extend_from_slice(&uncompressed_len.to_le_bytes());
        index.extend_from_slice(&compressed_crc.to_le_bytes());
        index.extend_from_slice(&uncompressed_crc.to_le_bytes());
        index.extend_from_slice(&checked_u32(end - first)?.to_le_bytes());
        index.extend_from_slice(&checked_u32(first)?.to_le_bytes());
        index.push(codec);
        index.extend_from_slice(&[0u8; 3]);
        index.extend_from_slice(&checked_u32(first_id.len())?.to_le_bytes());
        index.extend_from_slice(&checked_u32(last_id.len())?.to_le_bytes());
        index.extend_from_slice(first_id.as_bytes());
        index.extend_from_slice(last_id.as_bytes());
    }

    if let Some(encoder) = frame_encoder.take() {
        let _ = encoder.close();
    }
    drop(zstd_workspace);
    drop(zstd_staging);
    drop(compressed_block);
    drop(compressed_memory);
    drop(raw_block);
    drop(raw_memory);

    if index.len() != frame_len {
        return Err(invalid("index disagrees with its planned length"));
    }
    let header = Header {
        block_count: checked_u32(plan.len())?,
        document_count: checked_u32(documents.len())?,
        index_len: checked_u32(index_len)?,
        uncompressed_len: total_uncompressed,
    };
    index[..HEADER_BYTES].copy_from_slice(&header.encode());
    let checksum = crc32c_u64(&index);

    let total_len = frame_len_u64
        .checked_add(compressed_total)
        .filter(|total| *total <= limits.max_compressed_bytes)
        .ok_or_else(|| invalid("segment exceeds compressed metadata limit"))?;
    let file_end = file_start
        .checked_add(total_len)
        .ok_or_else(|| invalid("metadata sidecar offset overflow"))?;
    debug_assert_eq!(output.stream_position()?, file_end);
    output.seek(SeekFrom::Start(file_start))?;
    output.write_all(&index)?;
    output.seek(SeekFrom::Start(file_end))?;
    *metadata_offset = file_end;
    drop(index);
    drop(index_memory);
    drop(plan);
    drop(plan_memory);

    crate::build_control::checkpoint(task)?;
    Ok(SearchOutOfCoreRange {
        offset: file_start,
        length: total_len,
        entry_count: documents.len(),
        checksum,
    })
}

struct BoundedVecWriter<'a> {
    buf: &'a mut Vec<u8>,
    limit: usize,
}

impl Write for BoundedVecWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self
            .buf
            .len()
            .checked_add(bytes.len())
            .is_none_or(|total| total > self.limit)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "compressed metadata block exceeds savings gate",
            ));
        }
        self.buf.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn compress_block_into(
    raw: &[u8],
    encoder: &mut Option<FrameEncoder>,
    compressed: &mut Vec<u8>,
) -> Result<u8> {
    if raw.len() < MIN_ZSTD_SAVINGS_BYTES * 2 {
        return Ok(CODEC_RAW);
    }
    let savings_cap = raw
        .len()
        .saturating_sub(MIN_ZSTD_SAVINGS_BYTES)
        .min(raw.len().saturating_mul(17) / 20);
    if savings_cap == 0 {
        return Ok(CODEC_RAW);
    }
    if encoder.is_none() {
        *encoder = Some(
            FrameEncoder::new(SEARCH_COMPRESSION_LEVEL)
                .map_err(|error| invalid(format!("zstd encoder init failed: {error}")))?,
        );
    }
    compressed.clear();
    let frame_encoder = encoder.as_mut().expect("initialized above");
    let result = (|| -> std::io::Result<()> {
        let mut writer = frame_encoder.frame(
            Some(raw.len() as u64),
            BoundedVecWriter {
                buf: compressed,
                limit: savings_cap,
            },
        )?;
        writer.write_all(raw)?;
        writer.finish()?;
        Ok(())
    })();
    match result {
        Ok(()) if compressed.len() <= savings_cap => Ok(CODEC_ZSTD),
        Ok(()) => Ok(CODEC_RAW),
        Err(_) => {
            // Reset the encoder after an aborted frame so the next block starts
            // cleanly without holding two workspaces simultaneously.
            *encoder = None;
            Ok(CODEC_RAW)
        }
    }
}

fn read_range_into(
    artifact: &SearchOutOfCoreSegmentReader,
    offset: u64,
    buffer: &mut [u8],
    context: Option<QueryContext<'_>>,
) -> Result<()> {
    if let Some(context) = context {
        context.checkpoint()?;
        crate::build_memory::read::QueryFileRange {
            file: &artifact.metadata_payload,
            expected_length: Some(artifact.metadata_payload_length),
            offset,
            remaining: buffer.len() as u64,
            context,
            require_execution: true,
        }
        .read_exact_positioned(buffer)?;
    } else {
        read_search_range(&artifact.metadata_payload, offset, buffer)?;
    }
    Ok(())
}

/// Reads and CRC-verifies the `HDMBLK01` header and index for one segment.
pub(super) fn read_index(
    artifact: &SearchOutOfCoreSegmentReader,
    segment: &SearchSegmentDescriptorEntry,
    range: SearchOutOfCoreRange,
    metrics: &mut SearchOutOfCoreMetrics,
    memory: Option<&QueryMemoryAccount>,
    context: Option<QueryContext<'_>>,
) -> Result<MetadataIndex> {
    if range.length < HEADER_BYTES as u64 {
        return Err(invalid("segment is shorter than its header"));
    }
    let initial_len = usize::try_from(range.length.min(INDEX_STACK_BYTES as u64))
        .map_err(|_| invalid("index prefetch overflow"))?;
    let mut stack_head = [0u8; INDEX_STACK_BYTES];
    read_range_into(
        artifact,
        range.offset,
        &mut stack_head[..initial_len],
        context,
    )?;
    let declared_index_len = Header::declared_index_len(&stack_head[..initial_len])?;
    let frame_len = HEADER_BYTES
        .checked_add(declared_index_len)
        .ok_or_else(|| invalid("header + index length overflow"))?;
    if frame_len as u64 > range.length {
        return Err(invalid("index extends beyond segment range"));
    }
    let mut heap_frame: Vec<u8> = Vec::new();
    let _frame_memory = if frame_len > initial_len {
        let charge = memory
            .map(|account| account.reserve(frame_len))
            .transpose()?;
        heap_frame
            .try_reserve_exact(frame_len)
            .map_err(|error| invalid(format!("cannot allocate index frame: {error}")))?;
        heap_frame.extend_from_slice(&stack_head[..initial_len]);
        heap_frame.resize(frame_len, 0);
        read_range_into(
            artifact,
            range.offset + initial_len as u64,
            &mut heap_frame[initial_len..],
            context,
        )?;
        metrics.segment_range_reads = metrics.segment_range_reads.saturating_add(1);
        charge
    } else {
        None
    };
    metrics.segment_range_reads = metrics.segment_range_reads.saturating_add(1);
    let bytes_read = if heap_frame.is_empty() {
        initial_len as u64
    } else {
        heap_frame.len() as u64
    };
    metrics.segment_bytes_read = metrics.segment_bytes_read.saturating_add(bytes_read);
    metrics.metadata_segment_bytes_read = metrics
        .metadata_segment_bytes_read
        .saturating_add(bytes_read);

    let frame = if heap_frame.is_empty() {
        &stack_head[..frame_len]
    } else {
        &heap_frame[..frame_len]
    };
    if crc32c_u64(frame) != range.checksum {
        return Err(invalid("header/index checksum mismatch"));
    }
    let header = Header::decode(frame)?;
    if header.document_count as usize != segment.document_count
        || header.document_count as usize != range.entry_count
        || header.block_count == 0
        || header.block_count > header.document_count
    {
        return Err(invalid("header document or block count mismatch"));
    }

    let block_count = header.block_count as usize;
    let fixed_bytes = crate::build_memory::checked_mul(block_count, ENTRY_FIXED_BYTES)?;
    let id_bytes = declared_index_len
        .checked_sub(fixed_bytes)
        .ok_or_else(|| invalid("index is shorter than its declared entry count"))?;
    let retained_bytes = add(
        crate::build_memory::checked_mul(block_count, size_of::<BlockEntry>())?,
        id_bytes,
    )?;
    let retained_memory = memory
        .map(|account| account.reserve(retained_bytes))
        .transpose()?;
    let mut inline_ids = [0u8; INLINE_ID_ARENA_BYTES];
    let mut heap_ids: Vec<u8> = Vec::new();
    let use_heap_ids = id_bytes > INLINE_ID_ARENA_BYTES;
    if use_heap_ids {
        heap_ids
            .try_reserve_exact(id_bytes)
            .map_err(|error| invalid(format!("cannot allocate index id arena: {error}")))?;
    }
    let mut arena_len = 0usize;
    let mut single_entry: Option<BlockEntry> = None;
    let mut many_entries: Vec<BlockEntry> = Vec::new();
    if block_count > 1 {
        many_entries
            .try_reserve_exact(block_count)
            .map_err(|error| invalid(format!("cannot allocate index entries: {error}")))?;
    }
    let mut at = HEADER_BYTES;
    let mut block_offset = frame_len as u64;
    let mut doc_total = 0u32;
    let mut uncompressed_total = 0u64;
    for i in 0..block_count {
        if at + ENTRY_FIXED_BYTES > frame_len {
            return Err(invalid("index entry is truncated"));
        }
        let compressed_len = u32_at(frame, at);
        let uncompressed_len = u32_at(frame, at + 4);
        let compressed_crc = u32_at(frame, at + 8);
        let uncompressed_crc = u32_at(frame, at + 12);
        let document_count = u32_at(frame, at + 16);
        let first_doc_index = u32_at(frame, at + 20);
        let codec = frame[at + 24];
        if frame[at + 25..at + 28] != [0, 0, 0] {
            return Err(HawDBError::UnsupportedStorageFormat(
                StorageFormatError::UnsupportedFeature {
                    format: SEARCH_PROJECTION_MANIFEST_FORMAT,
                    feature: "search metadata block entry flags",
                    tag: u64::from(u32_at(frame, at + 24) >> 8),
                },
            ));
        }
        if codec != CODEC_RAW && codec != CODEC_ZSTD {
            return Err(HawDBError::UnsupportedStorageFormat(
                StorageFormatError::UnsupportedFeature {
                    format: SEARCH_PROJECTION_MANIFEST_FORMAT,
                    feature: "search metadata block codec",
                    tag: u64::from(codec),
                },
            ));
        }
        let first_id_len = u32_at(frame, at + 28) as usize;
        let last_id_len = u32_at(frame, at + 32) as usize;
        at += ENTRY_FIXED_BYTES;
        let remaining_headers = (block_count - i - 1) * ENTRY_FIXED_BYTES;
        if first_id_len
            .checked_add(last_id_len)
            .is_none_or(|n| n > frame_len - at - remaining_headers)
        {
            return Err(invalid("index entry IDs are truncated"));
        }
        let first_id = std::str::from_utf8(&frame[at..at + first_id_len])
            .map_err(|_| invalid("index first_id is not UTF-8"))?;
        at += first_id_len;
        let last_id = std::str::from_utf8(&frame[at..at + last_id_len])
            .map_err(|_| invalid("index last_id is not UTF-8"))?;
        at += last_id_len;
        let prev_last = many_entries.last().map(|prev| {
            let arena = if use_heap_ids {
                heap_ids.as_slice()
            } else {
                &inline_ids[..arena_len]
            };
            prev.last_id.slice(arena)
        });
        if document_count == 0
            || first_doc_index != doc_total
            || first_id > last_id
            || prev_last.is_some_and(|prev| prev >= first_id)
        {
            return Err(invalid("index block bounds or ordering are invalid"));
        }
        let first_span = IdSpan {
            start: u32::try_from(arena_len).map_err(|_| invalid("index id arena overflow"))?,
            len: u32::try_from(first_id_len).map_err(|_| invalid("index id length overflow"))?,
        };
        if use_heap_ids {
            heap_ids.extend_from_slice(first_id.as_bytes());
        } else {
            inline_ids[arena_len..arena_len + first_id_len].copy_from_slice(first_id.as_bytes());
        }
        arena_len += first_id_len;
        let last_span = IdSpan {
            start: u32::try_from(arena_len).map_err(|_| invalid("index id arena overflow"))?,
            len: u32::try_from(last_id_len).map_err(|_| invalid("index id length overflow"))?,
        };
        if use_heap_ids {
            heap_ids.extend_from_slice(last_id.as_bytes());
        } else {
            inline_ids[arena_len..arena_len + last_id_len].copy_from_slice(last_id.as_bytes());
        }
        arena_len += last_id_len;
        doc_total = doc_total
            .checked_add(document_count)
            .ok_or_else(|| invalid("index document count overflow"))?;
        uncompressed_total = uncompressed_total
            .checked_add(u64::from(uncompressed_len))
            .ok_or_else(|| invalid("index uncompressed length overflow"))?;
        let entry = BlockEntry {
            offset: block_offset,
            compressed_len,
            uncompressed_len,
            compressed_crc,
            uncompressed_crc,
            document_count,
            first_doc_index,
            codec,
            first_id: first_span,
            last_id: last_span,
        };
        if block_count == 1 {
            single_entry = Some(entry);
        } else {
            many_entries.push(entry);
        }
        block_offset = block_offset
            .checked_add(u64::from(compressed_len))
            .ok_or_else(|| invalid("block offset overflow"))?;
    }
    let entries = if block_count == 1 {
        IndexEntries::One(single_entry.expect("block_count == 1"))
    } else {
        IndexEntries::Many(many_entries)
    };
    let id_arena = if use_heap_ids {
        IdArena::Heap(heap_ids.into_boxed_slice())
    } else {
        IdArena::Inline {
            bytes: inline_ids,
            len: arena_len,
        }
    };
    let index = MetadataIndex {
        header,
        entries,
        id_arena,
        _memory: retained_memory,
    };
    let slice = index.entries.as_slice();
    if at != frame_len
        || block_offset != range.length
        || doc_total != header.document_count
        || uncompressed_total != header.uncompressed_len
        || slice.first().map(|e| index.first_id(e)) != Some(segment.first_document_id.as_str())
        || slice.last().map(|e| index.last_id(e)) != Some(segment.last_document_id.as_str())
    {
        return Err(invalid("index does not tile its segment bounds"));
    }
    Ok(index)
}

pub(super) struct MetadataBlock {
    bytes: Vec<u8>,
    _memory: Option<hawdb_executor::QueryMemoryLease>,
}

/// Upper bound on retained native Zstd decoder state kept in the reader-wide
/// single-slot pool so an outlier large frame cannot pin unbounded memory.
const MAX_POOLED_DECODER_BYTES: usize = 256 * 1024;

/// Bounded single-slot pool of backend-neutral Zstd decompression contexts
/// shared across queries on an out-of-core reader (#1918).
///
/// Only clean, freshly reset contexts created with no query-scoped memory
/// context are ever returned; any error or cancellation simply drops the
/// borrowed context instead of returning it to the pool.
#[derive(Clone, Default)]
pub(in crate::out_of_core) struct MetadataDecoderPool(
    std::sync::Arc<std::sync::Mutex<Option<hawdb_storage::compression::DecompressionContext>>>,
);

impl std::fmt::Debug for MetadataDecoderPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetadataDecoderPool").finish()
    }
}

impl MetadataDecoderPool {
    pub(super) fn take(&self) -> Option<hawdb_storage::compression::DecompressionContext> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    pub(super) fn put_clean(
        &self,
        decoder: Option<hawdb_storage::compression::DecompressionContext>,
    ) {
        let Some(mut decoder) = decoder else {
            return;
        };
        if decoder.sizeof() > MAX_POOLED_DECODER_BYTES || decoder.reset().is_err() {
            return;
        }
        let mut slot = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.is_none() {
            *slot = Some(decoder);
        }
    }
}

/// Reusable decompression context and scratch buffers scoped to a single read
/// traversal or query hydration call.
#[derive(Default)]
pub(super) struct MetadataBlockScratch {
    decoder: Option<hawdb_storage::compression::DecompressionContext>,
    payload: Vec<u8>,
    payload_memory: Option<hawdb_executor::QueryMemoryLease>,
    decoded: Vec<u8>,
    decoded_memory: Option<hawdb_executor::QueryMemoryLease>,
}

impl MetadataBlockScratch {
    pub(super) fn install_decoder(
        &mut self,
        decoder: Option<hawdb_storage::compression::DecompressionContext>,
    ) {
        self.decoder = decoder;
    }

    pub(super) fn has_decoder(&self) -> bool {
        self.decoder.is_some()
    }

    pub(super) fn take_decoder(
        &mut self,
    ) -> Option<hawdb_storage::compression::DecompressionContext> {
        self.decoder.take()
    }
}

fn prepare_buffer<'a>(
    buffer: &'a mut Vec<u8>,
    lease: &mut Option<hawdb_executor::QueryMemoryLease>,
    length: usize,
    memory: Option<&QueryMemoryAccount>,
) -> Result<&'a mut [u8]> {
    if length > buffer.capacity() {
        let next_lease = memory.map(|account| account.reserve(length)).transpose()?;
        let mut next = Vec::with_capacity(length);
        if memory.is_some() && next.capacity() != length {
            return Err(HawDBError::Execution(
                "metadata block buffer exceeded admission".into(),
            ));
        }
        next.resize(length, 0);
        // Drop the old Vec before releasing its lease.
        *buffer = next;
        *lease = next_lease;
    } else if length > buffer.len() {
        buffer.resize(length, 0);
    }
    Ok(&mut buffer[..length])
}

/// Best-effort preallocation for unadmitted (`memory: None`) `scratch.payload`
/// across multiple small `HDMBLK01` segments so slightly growing compressed
/// blocks reuse one backing buffer. Bounded to `BLOCK_TARGET_BYTES`. Admitted
/// queries (`memory: Some(_)`) must not call this helper so `scratch.payload_memory`
/// never pins speculative bytes beyond actual block `compressed_len`.
pub(super) fn presize_payload_hint(
    scratch: &mut MetadataBlockScratch,
    metadata_range_len: u64,
    max_uncompressed_bytes: u64,
) {
    if metadata_range_len > BLOCK_TARGET_BYTES as u64 || metadata_range_len > max_uncompressed_bytes
    {
        return;
    }
    let hint = (metadata_range_len as usize).saturating_sub(HEADER_BYTES);
    if hint <= scratch.payload.capacity() {
        return;
    }
    let _ = prepare_buffer(
        &mut scratch.payload,
        &mut scratch.payload_memory,
        hint,
        None,
    );
}

fn presize_for_max_lengths(
    max_compressed: usize,
    max_zstd_uncompressed: usize,
    memory: Option<&QueryMemoryAccount>,
    scratch: &mut MetadataBlockScratch,
) {
    if max_compressed > scratch.payload.capacity() {
        let _ = prepare_buffer(
            &mut scratch.payload,
            &mut scratch.payload_memory,
            max_compressed,
            memory,
        );
    }
    if max_zstd_uncompressed > scratch.decoded.capacity() {
        let _ = prepare_buffer(
            &mut scratch.decoded,
            &mut scratch.decoded_memory,
            max_zstd_uncompressed,
            memory,
        );
    }
}

fn presize_for_entries<'a>(
    entries: impl Iterator<Item = &'a BlockEntry>,
    max_uncompressed_bytes: u64,
    memory: Option<&QueryMemoryAccount>,
    scratch: &mut MetadataBlockScratch,
) {
    let mut max_compressed = 0usize;
    let mut max_zstd_uncompressed = 0usize;
    for entry in entries {
        if u64::from(entry.uncompressed_len) > max_uncompressed_bytes {
            return;
        }
        max_compressed = max_compressed.max(entry.compressed_len as usize);
        if entry.codec == CODEC_ZSTD {
            max_zstd_uncompressed = max_zstd_uncompressed.max(entry.uncompressed_len as usize);
        }
    }
    presize_for_max_lengths(max_compressed, max_zstd_uncompressed, memory, scratch);
}

fn presize_for_sorted_ids(
    index: &MetadataIndex,
    ids: &[&str],
    max_uncompressed_bytes: u64,
    memory: Option<&QueryMemoryAccount>,
    scratch: &mut MetadataBlockScratch,
) {
    let mut scan = 0usize;
    let mut blocks = 0usize;
    let mut max_compressed = 0usize;
    let mut max_zstd_uncompressed = 0usize;
    while scan < ids.len() {
        let Ok((block_idx, _)) = next_block_run(index, ids, &mut scan) else {
            return;
        };
        let entry = &index.entries[block_idx];
        if u64::from(entry.uncompressed_len) > max_uncompressed_bytes {
            return;
        }
        blocks += 1;
        max_compressed = max_compressed.max(entry.compressed_len as usize);
        if entry.codec == CODEC_ZSTD {
            max_zstd_uncompressed = max_zstd_uncompressed.max(entry.uncompressed_len as usize);
        }
    }
    if blocks >= 2 {
        presize_for_max_lengths(max_compressed, max_zstd_uncompressed, memory, scratch);
    }
}

/// Reads, CRC-verifies, and decodes one metadata block.
pub(super) fn read_block(
    artifact: &SearchOutOfCoreSegmentReader,
    range: SearchOutOfCoreRange,
    entry: &BlockEntry,
    max_uncompressed_bytes: u64,
    metrics: &mut SearchOutOfCoreMetrics,
    memory: Option<&QueryMemoryAccount>,
    context: Option<QueryContext<'_>>,
) -> Result<MetadataBlock> {
    let mut scratch = MetadataBlockScratch::default();
    let _ = read_block_into(
        artifact,
        range,
        entry,
        max_uncompressed_bytes,
        metrics,
        memory,
        context,
        &mut scratch,
    )?;
    let (mut bytes, lease) = match entry.codec {
        CODEC_RAW => (
            std::mem::take(&mut scratch.payload),
            scratch.payload_memory.take(),
        ),
        CODEC_ZSTD => (
            std::mem::take(&mut scratch.decoded),
            scratch.decoded_memory.take(),
        ),
        _ => unreachable!("read_block_into validated codec"),
    };
    bytes.truncate(entry.uncompressed_len as usize);
    Ok(MetadataBlock {
        bytes,
        _memory: lease,
    })
}

fn decode_zstd_block(
    payload: &[u8],
    decoded: &mut [u8],
    decoder: &mut Option<hawdb_storage::compression::DecompressionContext>,
) -> Result<()> {
    let result = decode_zstd_block_inner(payload, decoded, decoder);
    if result.is_err() {
        // Drop failed or truncated decoder state immediately so it can never be
        // reused by a later block or returned to the reader-wide pool.
        let _ = decoder.take();
    }
    result
}

fn decode_zstd_block_inner(
    payload: &[u8],
    decoded: &mut [u8],
    decoder: &mut Option<hawdb_storage::compression::DecompressionContext>,
) -> Result<()> {
    let context = match decoder {
        Some(context) => {
            context
                .reset()
                .map_err(|error| invalid(format!("block zstd decode reset failed: {error}")))?;
            context
        }
        None => {
            let created = hawdb_storage::compression::DecompressionContext::new()
                .map_err(|error| invalid(format!("block zstd decode init failed: {error}")))?;
            decoder.insert(created)
        }
    };
    let mut in_pos = 0usize;
    let mut out_pos = 0usize;
    let mut extra = [0u8; 1];
    loop {
        let probing = out_pos == decoded.len();
        let out = if probing {
            &mut extra[..]
        } else {
            &mut decoded[out_pos..]
        };
        let progress = context
            .step(&payload[in_pos..], out)
            .map_err(|error| invalid(format!("block zstd decode failed: {error}")))?;
        in_pos = in_pos.saturating_add(progress.consumed);
        if probing && progress.produced != 0 {
            return Err(invalid("decompressed block length mismatch"));
        }
        out_pos = out_pos.saturating_add(progress.produced);
        if progress.remaining == 0 {
            if in_pos == payload.len() {
                return if out_pos == decoded.len() {
                    Ok(())
                } else {
                    Err(invalid("decompressed block length mismatch"))
                };
            }
            if progress.consumed == 0 && progress.produced == 0 {
                return Err(invalid("block zstd decode failed: stalled frame"));
            }
            continue;
        }
        if progress.consumed == 0 && progress.produced == 0 {
            return Err(invalid("block zstd decode failed: incomplete frame"));
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn read_block_into<'s>(
    artifact: &SearchOutOfCoreSegmentReader,
    range: SearchOutOfCoreRange,
    entry: &BlockEntry,
    max_uncompressed_bytes: u64,
    metrics: &mut SearchOutOfCoreMetrics,
    memory: Option<&QueryMemoryAccount>,
    context: Option<QueryContext<'_>>,
    scratch: &'s mut MetadataBlockScratch,
) -> Result<&'s [u8]> {
    if u64::from(entry.uncompressed_len) > max_uncompressed_bytes {
        return Err(invalid("block exceeds max uncompressed metadata limit"));
    }
    let compressed_len = entry.compressed_len as usize;
    let uncompressed_len = entry.uncompressed_len as usize;
    let payload = prepare_buffer(
        &mut scratch.payload,
        &mut scratch.payload_memory,
        compressed_len,
        memory,
    )?;
    read_range_into(artifact, range.offset + entry.offset, payload, context)?;
    metrics.segment_range_reads = metrics.segment_range_reads.saturating_add(1);
    metrics.segment_bytes_read = metrics
        .segment_bytes_read
        .saturating_add(compressed_len as u64);
    metrics.metadata_segment_bytes_read = metrics
        .metadata_segment_bytes_read
        .saturating_add(compressed_len as u64);
    if crc32c(payload) != entry.compressed_crc {
        return Err(invalid("block compressed checksum mismatch"));
    }
    let decoded: &[u8] = match entry.codec {
        CODEC_RAW => {
            if payload.len() != uncompressed_len {
                return Err(invalid("raw block length mismatch"));
            }
            payload
        }
        CODEC_ZSTD => {
            let decoded = prepare_buffer(
                &mut scratch.decoded,
                &mut scratch.decoded_memory,
                uncompressed_len,
                memory,
            )?;
            decode_zstd_block(payload, decoded, &mut scratch.decoder)?;
            decoded
        }
        other => {
            return Err(HawDBError::UnsupportedStorageFormat(
                StorageFormatError::UnsupportedFeature {
                    format: SEARCH_PROJECTION_MANIFEST_FORMAT,
                    feature: "search metadata block codec",
                    tag: u64::from(other),
                },
            ));
        }
    };
    if crc32c(decoded) != entry.uncompressed_crc {
        return Err(invalid("block uncompressed checksum mismatch"));
    }
    metrics.peak_metadata_segment_bytes = metrics
        .peak_metadata_segment_bytes
        .max(decoded.len() as u64);
    Ok(decoded)
}

/// Metadata key filter passed to [`parse_block_records`] without forcing
/// static callers (such as sidecar hydration) to allocate a `MetadataKeys`.
#[derive(Clone, Copy)]
pub(super) enum KeyFilter<'a> {
    All,
    Set(&'a crate::MetadataKeys),
    #[cfg(test)]
    Pred(fn(&str) -> bool),
}

impl KeyFilter<'_> {
    fn allows(self, key: &str) -> bool {
        match self {
            Self::All => true,
            Self::Set(allowed) => allowed.contains_plain(key),
            #[cfg(test)]
            Self::Pred(predicate) => predicate(key),
        }
    }
}

/// ID filter passed to [`parse_block_records`]. `Sorted` must be strictly
/// ascending (deduplicated) so matching advances in one monotonic pass.
#[derive(Clone, Copy)]
enum WantedIds<'a> {
    Set(&'a BTreeSet<&'a str>),
    #[cfg(test)]
    Sorted(&'a [&'a str]),
}

enum RecordMemory<'a> {
    Temporary(Option<&'a QueryMemoryAccount>),
    Cached(&'a mut hawdb_executor::QueryMemoryLease),
}

pub(super) struct SidecarMetadataRecord {
    pub(super) id: String,
    pub(super) vector_ordinal: Option<u64>,
    pub(super) kind: Option<String>,
    pub(super) external_id: Option<String>,
    pub(super) source_id: Option<String>,
}

#[allow(clippy::too_many_arguments)]
fn parse_block_records(
    block: &[u8],
    entry: &BlockEntry,
    first_id: &str,
    last_id: &str,
    keys: KeyFilter<'_>,
    selected_local: Option<&[usize]>,
    wanted_ids: Option<WantedIds<'_>>,
    mut memory: RecordMemory<'_>,
    mut visit: impl FnMut(SearchMetadataDocument) -> Result<()>,
) -> Result<()> {
    let mut at = 0usize;
    let mut count = 0u32;
    let mut previous_id: Option<&str> = None;
    let mut selected_pos = 0usize;
    #[cfg(test)]
    let mut wanted_pos = 0usize;
    while at < block.len() {
        if count == entry.document_count {
            return Err(invalid("more records than declared in block"));
        }
        if at + RECORD_PREFIX_BYTES > block.len() {
            return Err(invalid("record header is truncated"));
        }
        let id_len = u32_at(block, at) as usize;
        let has_vector = block[at + 4];
        if has_vector > 1 {
            return Err(invalid("record has invalid vector flag"));
        }
        let vector_ordinal = u64_at(block, at + 5);
        let metadata_count = u32_at(block, at + 13) as usize;
        at += RECORD_PREFIX_BYTES;
        if at + id_len > block.len() {
            return Err(invalid("record id is truncated"));
        }
        let id = std::str::from_utf8(&block[at..at + id_len])
            .map_err(|_| invalid("record id is not UTF-8"))?;
        at += id_len;
        if (count == 0 && id != first_id) || previous_id.is_some_and(|prev| prev >= id) {
            return Err(invalid("record bounds or ordering mismatch"));
        }
        previous_id = Some(id);

        let local_index = count as usize;
        let include = match (selected_local, wanted_ids) {
            (Some(selected), _) => {
                let matched = selected.get(selected_pos) == Some(&local_index);
                if matched {
                    selected_pos += 1;
                }
                matched
            }
            (None, Some(WantedIds::Set(wanted))) => wanted.contains(id),
            #[cfg(test)]
            (None, Some(WantedIds::Sorted(wanted))) => {
                while wanted_pos < wanted.len() && wanted[wanted_pos] < id {
                    wanted_pos += 1;
                }
                if wanted.get(wanted_pos) == Some(&id) {
                    wanted_pos += 1;
                    true
                } else {
                    false
                }
            }
            (None, None) => true,
        };

        let pairs_start = at;
        let mut owned_bytes = id.len();
        for _ in 0..metadata_count {
            if at + PAIR_PREFIX_BYTES > block.len() {
                return Err(invalid("metadata pair header is truncated"));
            }
            let key_len = u32_at(block, at) as usize;
            let val_len = u32_at(block, at + 4) as usize;
            at += PAIR_PREFIX_BYTES;
            let pair_end = at
                .checked_add(key_len)
                .and_then(|end| end.checked_add(val_len))
                .ok_or_else(|| invalid("metadata pair length overflow"))?;
            if pair_end > block.len() {
                return Err(invalid("metadata pair payload is truncated"));
            }
            if include {
                let key_str = std::str::from_utf8(&block[at..at + key_len])
                    .map_err(|_| invalid("metadata key is not UTF-8"))?;
                if keys.allows(key_str) {
                    owned_bytes = add(owned_bytes, add(add(key_len, val_len)?, MAP_ENTRY_BYTES)?)?;
                }
            }
            at = pair_end;
        }

        if include {
            let _temporary = match &mut memory {
                RecordMemory::Temporary(account) => account
                    .map(|account| {
                        account.reserve(add(size_of::<SearchMetadataDocument>(), owned_bytes)?)
                    })
                    .transpose()?,
                RecordMemory::Cached(lease) => {
                    // The cache admitted its Vec slots before decoding the block.
                    lease.grow(owned_bytes)?;
                    None
                }
            };
            let mut metadata = BTreeMap::new();
            let mut cursor = pairs_start;
            for _ in 0..metadata_count {
                let key_len = u32_at(block, cursor) as usize;
                let val_len = u32_at(block, cursor + 4) as usize;
                cursor += PAIR_PREFIX_BYTES;
                let key_bytes = &block[cursor..cursor + key_len];
                cursor += key_len;
                let val_bytes = &block[cursor..cursor + val_len];
                cursor += val_len;
                let key = std::str::from_utf8(key_bytes)
                    .map_err(|_| invalid("metadata key is not UTF-8"))?;
                if keys.allows(key) {
                    let value = std::str::from_utf8(val_bytes)
                        .map_err(|_| invalid("metadata value is not UTF-8"))?;
                    metadata.insert(key.to_owned(), value.to_owned());
                }
            }
            let document = SearchMetadataDocument {
                id: id.to_owned(),
                vector_ordinal: (has_vector == 1).then_some(vector_ordinal),
                metadata,
            };
            visit(document)?;
        }
        count = count
            .checked_add(1)
            .ok_or_else(|| invalid("block document count overflow"))?;
    }
    if count != entry.document_count
        || previous_id != Some(last_id)
        || selected_local.is_some_and(|selected| selected_pos != selected.len())
    {
        return Err(invalid("block record count or bounds mismatch"));
    }
    Ok(())
}

fn parse_block_sidecar_records(
    block: &[u8],
    entry: &BlockEntry,
    first_id: &str,
    last_id: &str,
    wanted: &[&str],
    memory: Option<&QueryMemoryAccount>,
    mut visit: impl FnMut(SidecarMetadataRecord) -> Result<()>,
) -> Result<()> {
    let mut at = 0usize;
    let mut count = 0u32;
    let mut previous_id: Option<&str> = None;
    let mut wanted_pos = 0usize;
    while at < block.len() {
        if count == entry.document_count {
            return Err(invalid("more records than declared in block"));
        }
        if at + RECORD_PREFIX_BYTES > block.len() {
            return Err(invalid("record header is truncated"));
        }
        let id_len = u32_at(block, at) as usize;
        let has_vector = block[at + 4];
        if has_vector > 1 {
            return Err(invalid("record has invalid vector flag"));
        }
        let vector_ordinal = u64_at(block, at + 5);
        let metadata_count = u32_at(block, at + 13) as usize;
        at += RECORD_PREFIX_BYTES;
        if at + id_len > block.len() {
            return Err(invalid("record id is truncated"));
        }
        let id = std::str::from_utf8(&block[at..at + id_len])
            .map_err(|_| invalid("record id is not UTF-8"))?;
        at += id_len;
        if (count == 0 && id != first_id) || previous_id.is_some_and(|prev| prev >= id) {
            return Err(invalid("record bounds or ordering mismatch"));
        }
        previous_id = Some(id);

        while wanted_pos < wanted.len() && wanted[wanted_pos] < id {
            wanted_pos += 1;
        }
        let include = if wanted.get(wanted_pos) == Some(&id) {
            wanted_pos += 1;
            true
        } else {
            false
        };

        let pairs_start = at;
        let mut owned_bytes = id.len();
        for _ in 0..metadata_count {
            if at + PAIR_PREFIX_BYTES > block.len() {
                return Err(invalid("metadata pair header is truncated"));
            }
            let key_len = u32_at(block, at) as usize;
            let val_len = u32_at(block, at + 4) as usize;
            at += PAIR_PREFIX_BYTES;
            let pair_end = at
                .checked_add(key_len)
                .and_then(|end| end.checked_add(val_len))
                .ok_or_else(|| invalid("metadata pair length overflow"))?;
            if pair_end > block.len() {
                return Err(invalid("metadata pair payload is truncated"));
            }
            if include {
                let key_str = std::str::from_utf8(&block[at..at + key_len])
                    .map_err(|_| invalid("metadata key is not UTF-8"))?;
                if matches!(key_str, "kind" | "external_id" | "source_id") {
                    owned_bytes = add(owned_bytes, val_len)?;
                }
            }
            at = pair_end;
        }

        if include {
            let _temporary = memory
                .map(|account| {
                    account.reserve(add(size_of::<SidecarMetadataRecord>(), owned_bytes)?)
                })
                .transpose()?;
            let mut kind = None;
            let mut external_id = None;
            let mut source_id = None;
            let mut cursor = pairs_start;
            for _ in 0..metadata_count {
                let key_len = u32_at(block, cursor) as usize;
                let val_len = u32_at(block, cursor + 4) as usize;
                cursor += PAIR_PREFIX_BYTES;
                let key_bytes = &block[cursor..cursor + key_len];
                cursor += key_len;
                let val_bytes = &block[cursor..cursor + val_len];
                cursor += val_len;
                let key = std::str::from_utf8(key_bytes)
                    .map_err(|_| invalid("metadata key is not UTF-8"))?;
                let slot = match key {
                    "kind" => &mut kind,
                    "external_id" => &mut external_id,
                    "source_id" => &mut source_id,
                    _ => continue,
                };
                let value = std::str::from_utf8(val_bytes)
                    .map_err(|_| invalid("metadata value is not UTF-8"))?;
                *slot = Some(value.to_owned());
            }
            visit(SidecarMetadataRecord {
                id: id.to_owned(),
                vector_ordinal: (has_vector == 1).then_some(vector_ordinal),
                kind,
                external_id,
                source_id,
            })?;
        }
        count = count
            .checked_add(1)
            .ok_or_else(|| invalid("block document count overflow"))?;
    }
    if count != entry.document_count || previous_id != Some(last_id) {
        return Err(invalid("block record count or bounds mismatch"));
    }
    Ok(())
}

/// Segment location and decode limit bundled for `HDMBLK01` readers.
#[derive(Clone, Copy)]
pub(super) struct SegmentRef<'a> {
    pub(super) artifact: &'a SearchOutOfCoreSegmentReader,
    pub(super) segment: &'a SearchSegmentDescriptorEntry,
    pub(super) layout: &'a SearchOutOfCoreSegmentLayout,
    pub(super) max_uncompressed_bytes: u64,
}

/// Visits selected (or all) metadata documents in an `HDMBLK01` segment.
/// When `plan.selected_indexes()` is `Some`, only blocks containing selected
/// document indexes are read and decompressed.
pub(super) fn visit_segment(
    target: SegmentRef<'_>,
    metrics: &mut SearchOutOfCoreMetrics,
    context: QueryContext<'_>,
    plan: MetadataVisit<'_>,
    mut visit: impl FnMut(&SearchMetadataDocument) -> Result<()>,
) -> Result<()> {
    let SegmentRef {
        artifact,
        segment,
        layout,
        max_uncompressed_bytes,
    } = target;
    let range = layout.metadata;
    let index = read_index(
        artifact,
        segment,
        range,
        metrics,
        Some(context.memory),
        Some(context),
    )?;
    let _ = index.header;
    let mut scratch = MetadataBlockScratch::default();
    if let Some(selected) = plan.selected_indexes() {
        let mut cursor = 0usize;
        let mut local = Vec::new();
        while cursor < selected.len() {
            context.checkpoint()?;
            let first_doc = selected[cursor];
            let block_idx = index
                .find_block_by_doc_index(first_doc)
                .ok_or_else(|| invalid("selected document index out of range"))?;
            let entry = &index.entries[block_idx];
            let block_start = entry.first_doc_index as usize;
            let block_end = block_start + entry.document_count as usize;
            local.clear();
            while cursor < selected.len() && selected[cursor] < block_end {
                local.push(selected[cursor] - block_start);
                cursor += 1;
            }
            let block = read_block_into(
                artifact,
                range,
                entry,
                max_uncompressed_bytes,
                metrics,
                Some(context.memory),
                Some(context),
                &mut scratch,
            )?;
            parse_block_records(
                block,
                entry,
                index.first_id(entry),
                index.last_id(entry),
                plan.keys().map_or(KeyFilter::All, KeyFilter::Set),
                Some(&local),
                None,
                RecordMemory::Temporary(Some(context.memory)),
                |document| visit(&document),
            )?;
        }
        return Ok(());
    }

    if index.entries.as_slice().len() > 1 {
        presize_for_entries(
            index.entries.as_slice().iter(),
            max_uncompressed_bytes,
            Some(context.memory),
            &mut scratch,
        );
    }
    let mut vector_count = 0usize;
    for entry in &index.entries {
        context.checkpoint()?;
        let block = read_block_into(
            artifact,
            range,
            entry,
            max_uncompressed_bytes,
            metrics,
            Some(context.memory),
            Some(context),
            &mut scratch,
        )?;
        parse_block_records(
            block,
            entry,
            index.first_id(entry),
            index.last_id(entry),
            plan.keys().map_or(KeyFilter::All, KeyFilter::Set),
            None,
            None,
            RecordMemory::Temporary(Some(context.memory)),
            |document| {
                if let Some(ordinal) = document.vector_ordinal {
                    if Some(ordinal) != layout.vector_ordinal_base.checked_add(vector_count as u64)
                    {
                        return Err(invalid("vector ordinals differ from layout"));
                    }
                    vector_count = add(vector_count, 1)?;
                }
                visit(&document)
            },
        )?;
    }
    if vector_count != layout.vectors.entry_count {
        return Err(invalid("vector count differs from layout"));
    }
    Ok(())
}

/// Reads only the specific documents in `ids` from an `HDMBLK01` segment,
/// decompressing only the blocks that cover those IDs.
#[cfg(test)]
pub(super) fn read_documents_by_ids(
    target: SegmentRef<'_>,
    ids: &BTreeSet<&str>,
    metrics: &mut SearchOutOfCoreMetrics,
    memory: Option<&QueryMemoryAccount>,
    context: Option<QueryContext<'_>>,
    mut visit: impl FnMut(&SearchMetadataDocument) -> Result<()>,
) -> Result<()> {
    let mut scratch = MetadataBlockScratch::default();
    read_owned_documents_by_ids(
        target,
        ids,
        metrics,
        memory,
        context,
        &mut scratch,
        |document| visit(&document),
    )
}

/// Reads only the specific documents in `ids` from an `HDMBLK01` segment,
/// yielding owned `SearchMetadataDocument` values so callers can move IDs and
/// metadata maps without cloning while reusing `scratch` across blocks.
pub(super) fn read_owned_documents_by_ids(
    target: SegmentRef<'_>,
    ids: &BTreeSet<&str>,
    metrics: &mut SearchOutOfCoreMetrics,
    memory: Option<&QueryMemoryAccount>,
    context: Option<QueryContext<'_>>,
    scratch: &mut MetadataBlockScratch,
    visit: impl FnMut(SearchMetadataDocument) -> Result<()>,
) -> Result<()> {
    read_owned_documents_by_ids_inner(
        target,
        (ids, true),
        metrics,
        memory,
        context,
        scratch,
        visit,
    )
}

/// Reads whichever documents from `ids` exist in an `HDMBLK01` segment without
/// requiring a prior lexical document-block existence probe (#2964).
pub(super) fn read_existing_owned_documents_by_ids(
    target: SegmentRef<'_>,
    ids: &BTreeSet<&str>,
    metrics: &mut SearchOutOfCoreMetrics,
    memory: Option<&QueryMemoryAccount>,
    context: Option<QueryContext<'_>>,
    scratch: &mut MetadataBlockScratch,
    visit: impl FnMut(SearchMetadataDocument) -> Result<()>,
) -> Result<()> {
    read_owned_documents_by_ids_inner(
        target,
        (ids, false),
        metrics,
        memory,
        context,
        scratch,
        visit,
    )
}

fn read_owned_documents_by_ids_inner(
    target: SegmentRef<'_>,
    (ids, require_all_present): (&BTreeSet<&str>, bool),
    metrics: &mut SearchOutOfCoreMetrics,
    memory: Option<&QueryMemoryAccount>,
    context: Option<QueryContext<'_>>,
    scratch: &mut MetadataBlockScratch,
    mut visit: impl FnMut(SearchMetadataDocument) -> Result<()>,
) -> Result<()> {
    let SegmentRef {
        artifact,
        segment,
        layout,
        max_uncompressed_bytes,
    } = target;
    if ids.is_empty() {
        return Ok(());
    }
    let range = layout.metadata;
    let index = read_index(artifact, segment, range, metrics, memory, context)?;
    let entries = index.entries.as_slice();
    if entries.len() == 1 {
        let entry = &entries[0];
        let first_id = index.first_id(entry);
        let last_id = index.last_id(entry);
        if require_all_present && ids.iter().any(|&id| id < first_id || id > last_id) {
            return Err(invalid(
                "requested document id is missing from metadata index",
            ));
        }
        if !require_all_present && !ids.iter().any(|&id| id >= first_id && id <= last_id) {
            return Ok(());
        }
        if let Some(context) = context {
            context.checkpoint()?;
        }
        let block = read_block_into(
            artifact,
            range,
            entry,
            max_uncompressed_bytes,
            metrics,
            memory,
            context,
            scratch,
        )?;
        let mut matched = 0usize;
        parse_block_records(
            block,
            entry,
            first_id,
            last_id,
            KeyFilter::All,
            None,
            Some(WantedIds::Set(ids)),
            RecordMemory::Temporary(memory),
            |document| {
                matched += 1;
                visit(document)?;
                Ok(())
            },
        )?;
        if require_all_present && matched != ids.len() {
            return Err(invalid(
                "requested document id is missing from metadata block",
            ));
        }
        return Ok(());
    }
    if ids.len() == 1 {
        let &only_id = ids.iter().next().expect("len checked to be 1");
        let Some(block_idx) = index.find_block_by_id(only_id) else {
            if require_all_present {
                return Err(invalid(
                    "requested document id is missing from metadata index",
                ));
            }
            return Ok(());
        };
        let entry = &entries[block_idx];
        if let Some(context) = context {
            context.checkpoint()?;
        }
        let block = read_block_into(
            artifact,
            range,
            entry,
            max_uncompressed_bytes,
            metrics,
            memory,
            context,
            scratch,
        )?;
        let mut matched = 0usize;
        parse_block_records(
            block,
            entry,
            index.first_id(entry),
            index.last_id(entry),
            KeyFilter::All,
            None,
            Some(WantedIds::Set(ids)),
            RecordMemory::Temporary(memory),
            |document| {
                matched += 1;
                visit(document)?;
                Ok(())
            },
        )?;
        if require_all_present && matched != 1 {
            return Err(invalid(
                "requested document id is missing from metadata block",
            ));
        }
        return Ok(());
    }
    let mut by_block: BTreeMap<usize, BTreeSet<&str>> = BTreeMap::new();
    for &id in ids {
        let Some(block_idx) = index.find_block_by_id(id) else {
            if require_all_present {
                return Err(invalid(
                    "requested document id is missing from metadata index",
                ));
            }
            continue;
        };
        by_block.entry(block_idx).or_default().insert(id);
    }
    for (block_idx, wanted) in by_block {
        if let Some(context) = context {
            context.checkpoint()?;
        }
        let entry = &entries[block_idx];
        let block = read_block_into(
            artifact,
            range,
            entry,
            max_uncompressed_bytes,
            metrics,
            memory,
            context,
            scratch,
        )?;
        let mut matched = 0usize;
        parse_block_records(
            block,
            entry,
            index.first_id(entry),
            index.last_id(entry),
            KeyFilter::All,
            None,
            Some(WantedIds::Set(&wanted)),
            RecordMemory::Temporary(memory),
            |document| {
                matched += 1;
                visit(document)?;
                Ok(())
            },
        )?;
        if require_all_present && matched != wanted.len() {
            return Err(invalid(
                "requested document id is missing from metadata block",
            ));
        }
    }
    Ok(())
}

/// Returns the next `(block_idx, block_ids)` run from strictly ascending `ids`
/// starting at `cursor`, validating every ID falls within the matched block.
fn next_block_run<'a>(
    index: &MetadataIndex,
    ids: &'a [&'a str],
    cursor: &mut usize,
) -> Result<(usize, &'a [&'a str])> {
    let first_wanted = ids[*cursor];
    let block_idx = index
        .find_block_by_id(first_wanted)
        .ok_or_else(|| invalid("requested document id is missing from metadata index"))?;
    let entry = &index.entries[block_idx];
    let last_id = index.last_id(entry);
    let start = *cursor;
    while *cursor < ids.len() && ids[*cursor] <= last_id {
        *cursor += 1;
    }
    Ok((block_idx, &ids[start..*cursor]))
}

/// Reads only the sidecar hydration fields (`kind`, `external_id`, `source_id`)
/// for the strictly ascending, deduplicated `ids` from an `HDMBLK01` segment,
/// without allocating per-record `BTreeMap`s or metadata key `String`s.
pub(super) fn read_sidecar_records_by_sorted_ids(
    target: SegmentRef<'_>,
    ids: &[&str],
    metrics: &mut SearchOutOfCoreMetrics,
    memory: Option<&QueryMemoryAccount>,
    context: Option<QueryContext<'_>>,
    scratch: &mut MetadataBlockScratch,
    mut visit: impl FnMut(SidecarMetadataRecord) -> Result<()>,
) -> Result<()> {
    debug_assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
    let SegmentRef {
        artifact,
        segment,
        layout,
        max_uncompressed_bytes,
    } = target;
    if ids.is_empty() {
        return Ok(());
    }
    let range = layout.metadata;
    let index = read_index(artifact, segment, range, metrics, memory, context)?;
    let entries = index.entries.as_slice();
    if entries.len() == 1 {
        let entry = &entries[0];
        let first_id = index.first_id(entry);
        let last_id = index.last_id(entry);
        if ids.iter().any(|&id| id < first_id || id > last_id) {
            return Err(invalid(
                "requested document id is missing from metadata index",
            ));
        }
        if let Some(context) = context {
            context.checkpoint()?;
        }
        let block = read_block_into(
            artifact,
            range,
            entry,
            max_uncompressed_bytes,
            metrics,
            memory,
            context,
            scratch,
        )?;
        let mut matched = 0usize;
        parse_block_sidecar_records(block, entry, first_id, last_id, ids, memory, |record| {
            matched += 1;
            visit(record)?;
            Ok(())
        })?;
        if matched != ids.len() {
            return Err(invalid(
                "requested document id is missing from metadata block",
            ));
        }
        return Ok(());
    }
    if ids.len() > 1 {
        presize_for_sorted_ids(&index, ids, max_uncompressed_bytes, memory, scratch);
    }
    let mut cursor = 0usize;
    while cursor < ids.len() {
        let (block_idx, block_ids) = next_block_run(&index, ids, &mut cursor)?;
        if let Some(context) = context {
            context.checkpoint()?;
        }
        let entry = &entries[block_idx];
        let block = read_block_into(
            artifact,
            range,
            entry,
            max_uncompressed_bytes,
            metrics,
            memory,
            context,
            scratch,
        )?;
        let mut matched = 0usize;
        parse_block_sidecar_records(
            block,
            entry,
            index.first_id(entry),
            index.last_id(entry),
            block_ids,
            memory,
            |record| {
                matched += 1;
                visit(record)?;
                Ok(())
            },
        )?;
        if matched != block_ids.len() {
            return Err(invalid(
                "requested document id is missing from metadata block",
            ));
        }
    }
    Ok(())
}

/// Reads one block of an `HDMBLK01` segment containing `id` and returns all
/// decoded documents in that block (bounded to ~16 KiB instead of the entire
/// 128-doc segment), eliminating the 16x upfront reservation in text-seed reads.
pub(super) fn read_block_for_id(
    target: SegmentRef<'_>,
    id: &str,
    metrics: &mut SearchOutOfCoreMetrics,
    memory: &QueryMemoryAccount,
    task: &RuntimeTaskContext,
) -> Result<(
    usize,
    Vec<SearchMetadataDocument>,
    hawdb_executor::QueryMemoryLease,
)> {
    let SegmentRef {
        artifact,
        segment,
        layout,
        max_uncompressed_bytes,
    } = target;
    crate::query_control::checkpoint(task)?;
    let range = layout.metadata;
    let index = read_index(artifact, segment, range, metrics, Some(memory), None)?;
    let block_idx = index
        .find_block_by_id(id)
        .ok_or_else(|| HawDBError::Storage(format!("text seed document {id} is missing")))?;
    let entry = &index.entries[block_idx];
    let block = read_block(
        artifact,
        range,
        entry,
        max_uncompressed_bytes,
        metrics,
        Some(memory),
        None,
    )?;
    let count = entry.document_count as usize;
    if count > block.bytes.len() / RECORD_PREFIX_BYTES {
        return Err(invalid("metadata block is shorter than its record count"));
    }
    let mut lease = memory.reserve(crate::build_memory::checked_mul(
        count,
        size_of::<SearchMetadataDocument>(),
    )?)?;
    let mut docs = Vec::with_capacity(count);
    parse_block_records(
        &block.bytes,
        entry,
        index.first_id(entry),
        index.last_id(entry),
        KeyFilter::All,
        None,
        None,
        RecordMemory::Cached(&mut lease),
        |document| {
            docs.push(document);
            Ok(())
        },
    )?;
    Ok((block_idx, docs, lease))
}

/// Reads all metadata documents in an `HDMBLK01` segment (for compatibility with
/// callers expecting a complete `Vec<SearchMetadataDocument>`).
pub(super) fn read_all_documents(
    target: SegmentRef<'_>,
    keys: Option<&crate::MetadataKeys>,
    metrics: &mut SearchOutOfCoreMetrics,
    memory: Option<&QueryMemoryAccount>,
    task: Option<&RuntimeTaskContext>,
) -> Result<Vec<SearchMetadataDocument>> {
    let SegmentRef {
        artifact,
        segment,
        layout,
        max_uncompressed_bytes,
    } = target;
    let range = layout.metadata;
    let index = read_index(artifact, segment, range, metrics, memory, None)?;
    let mut documents = Vec::with_capacity(index.header.document_count as usize);
    let mut vector_count = 0usize;
    let mut scratch = MetadataBlockScratch::default();
    for entry in &index.entries {
        if let Some(task) = task {
            crate::query_control::checkpoint(task)?;
        }
        let block = read_block_into(
            artifact,
            range,
            entry,
            max_uncompressed_bytes,
            metrics,
            memory,
            None,
            &mut scratch,
        )?;
        parse_block_records(
            block,
            entry,
            index.first_id(entry),
            index.last_id(entry),
            keys.map_or(KeyFilter::All, KeyFilter::Set),
            None,
            None,
            RecordMemory::Temporary(memory),
            |document| {
                if let Some(ordinal) = document.vector_ordinal {
                    if Some(ordinal) != layout.vector_ordinal_base.checked_add(vector_count as u64)
                    {
                        return Err(invalid("vector ordinals differ from layout"));
                    }
                    vector_count = add(vector_count, 1)?;
                }
                documents.push(document);
                Ok(())
            },
        )?;
    }
    if vector_count != layout.vectors.entry_count {
        return Err(invalid("vector count differs from layout"));
    }
    Ok(documents)
}

#[cfg(test)]
mod decoder_tests {
    use super::*;

    fn compress(bytes: &[u8]) -> Vec<u8> {
        hawdb_storage::compression::encode_all(bytes, SEARCH_COMPRESSION_LEVEL).unwrap()
    }

    #[test]
    fn decode_zstd_block_reuses_context_and_validates_bounds() {
        let mut decoder = None;
        let samples = [
            b"first metadata block payload ".repeat(64),
            b"second metadata block with different bytes ".repeat(48),
            b"third block".to_vec(),
        ];
        for sample in &samples {
            let compressed = compress(sample);
            let mut decoded = vec![0u8; sample.len()];
            decode_zstd_block(&compressed, &mut decoded, &mut decoder).unwrap();
            assert_eq!(&decoded, sample);
        }
        let ctx_ptr = decoder.as_ref().expect("decoder should be initialized") as *const _;

        // Empty block payload with a valid empty zstd frame.
        let empty_compressed = compress(&[]);
        let mut empty_out = [];
        decode_zstd_block(&empty_compressed, &mut empty_out, &mut decoder).unwrap();

        // Empty input stream (no frame at all) is rejected, matching Decoder::new.
        assert!(decode_zstd_block(&[], &mut empty_out, &mut decoder).is_err());
        let mut small = [0u8; 4];
        assert!(decode_zstd_block(&[], &mut small, &mut decoder).is_err());

        // Concatenated valid frames succeed when total decoded length matches
        // and fail when the combined output overflows `decoded`.
        let part_a = b"alpha-".repeat(8);
        let part_b = b"beta-".repeat(8);
        let mut multi = compress(&part_a);
        multi.extend_from_slice(&compress(&part_b));
        let mut expected_multi = part_a.clone();
        expected_multi.extend_from_slice(&part_b);
        let mut multi_out = vec![0u8; expected_multi.len()];
        decode_zstd_block(&multi, &mut multi_out, &mut decoder).unwrap();
        assert_eq!(multi_out, expected_multi);
        let mut multi_short = vec![0u8; expected_multi.len() - 1];
        assert!(decode_zstd_block(&multi, &mut multi_short, &mut decoder).is_err());

        // Oversized output frame (buffer too short) is rejected.
        let compressed = compress(&samples[0]);
        let mut short = vec![0u8; samples[0].len() - 1];
        assert!(decode_zstd_block(&compressed, &mut short, &mut decoder).is_err());

        // Undersized output frame (buffer too long) is rejected.
        let mut long = vec![0u8; samples[0].len() + 1];
        assert!(decode_zstd_block(&compressed, &mut long, &mut decoder).is_err());

        // Truncated frame is rejected.
        let mut full = vec![0u8; samples[0].len()];
        assert!(
            decode_zstd_block(&compressed[..compressed.len() - 2], &mut full, &mut decoder)
                .is_err()
        );

        // Trailing garbage after a valid frame is rejected.
        let mut with_garbage = compressed.clone();
        with_garbage.extend_from_slice(b"junk");
        assert!(decode_zstd_block(&with_garbage, &mut full, &mut decoder).is_err());

        // Errors drop the failed decoder instead of keeping potentially tainted
        // state; the next valid decode transparently reinitializes the slot.
        decode_zstd_block(&compressed, &mut full, &mut decoder).unwrap();
        assert_eq!(&full, &samples[0]);
        assert!(std::ptr::eq(decoder.as_ref().unwrap(), ctx_ptr));
    }

    #[test]
    fn metadata_decoder_pool_reuses_clean_and_drops_on_error() {
        let pool = MetadataDecoderPool::default();
        assert!(pool.take().is_none());

        let sample = b"pooled metadata block payload ".repeat(32);
        // Real Blocks1 frames pledge exact content size so Zstd decodes
        // directly into `decoded` without allocating a 2+ MiB DStream buffer.
        let mut frame_encoder = FrameEncoder::new(SEARCH_COMPRESSION_LEVEL).unwrap();
        let mut compressed = Vec::new();
        {
            let mut writer = frame_encoder
                .frame(Some(sample.len() as u64), &mut compressed)
                .unwrap();
            writer.write_all(&sample).unwrap();
            writer.finish().unwrap();
        }
        let mut decoded = vec![0u8; sample.len()];

        // 1. Clean decode returns a bounded, reusable decoder into the pool.
        let mut decoder = pool.take();
        decode_zstd_block(&compressed, &mut decoded, &mut decoder).unwrap();
        assert_eq!(&decoded, &sample);
        let size = decoder.as_ref().expect("decoder created").sizeof();
        assert!(
            size <= MAX_POOLED_DECODER_BYTES,
            "pledged-size Zstd DCtx sizeof ({size}) exceeds MAX_POOLED_DECODER_BYTES ({MAX_POOLED_DECODER_BYTES})"
        );
        pool.put_clean(decoder);

        // 2. Single-slot bound: first take gets the pooled DCtx, second gets None.
        let first = pool.take();
        assert!(first.is_some());
        assert!(pool.take().is_none());

        // Returning two decoders retains only one slot.
        let extra = hawdb_storage::compression::DecompressionContext::new().unwrap();
        pool.put_clean(first);
        pool.put_clean(Some(extra));
        assert!(pool.take().is_some());
        assert!(pool.take().is_none());

        // 3. Unpledged streaming frame that inflates DCtx beyond the cap is
        //    dropped instead of pinning megabytes on the reader.
        let unpledged = compress(&sample);
        let mut oversized = None;
        decode_zstd_block(&unpledged, &mut decoded, &mut oversized).unwrap();
        assert!(oversized.as_ref().unwrap().sizeof() > MAX_POOLED_DECODER_BYTES);
        pool.put_clean(oversized);
        assert!(pool.take().is_none());

        // 4. Corrupt/truncated frame drops the decoder immediately so it is never
        //    returned to the pool or able to taint subsequent queries.
        let mut failing = Some(hawdb_storage::compression::DecompressionContext::new().unwrap());
        assert!(decode_zstd_block(
            &compressed[..compressed.len() - 2],
            &mut decoded,
            &mut failing
        )
        .is_err());
        assert!(failing.is_none());
        pool.put_clean(failing);
        assert!(pool.take().is_none());

        // 5. Subsequent valid decode succeeds and concurrent Send+Sync access is safe.
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    let pool = pool.clone();
                    let compressed = &compressed;
                    let sample = &sample;
                    scope.spawn(move || {
                        let mut buf = vec![0u8; sample.len()];
                        let mut decoder = pool.take();
                        decode_zstd_block(compressed, &mut buf, &mut decoder).unwrap();
                        assert_eq!(&buf, sample);
                        pool.put_clean(decoder);
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
        });
        assert!(pool.take().is_some());
        assert!(pool.take().is_none());
    }

    #[test]
    fn prepare_buffer_reuses_allocation_and_keeps_oom_safety() {
        use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
        let budget = NonZeroUsize::new(1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "metadata scratch", budget);
        let mut scratch = MetadataBlockScratch::default();

        let first_ptr = prepare_buffer(
            &mut scratch.decoded,
            &mut scratch.decoded_memory,
            128,
            Some(&account),
        )
        .unwrap()
        .as_ptr();
        assert_eq!(scratch.decoded.capacity(), 128);
        assert_eq!(ledger.snapshot().used_bytes, 128);

        // Smaller and equal-capacity requests reuse the exact backing buffer.
        let shrunk_ptr = prepare_buffer(
            &mut scratch.decoded,
            &mut scratch.decoded_memory,
            64,
            Some(&account),
        )
        .unwrap()
        .as_ptr();
        assert_eq!(shrunk_ptr, first_ptr);
        let regrown_ptr = prepare_buffer(
            &mut scratch.decoded,
            &mut scratch.decoded_memory,
            96,
            Some(&account),
        )
        .unwrap()
        .as_ptr();
        assert_eq!(regrown_ptr, first_ptr);
        assert_eq!(ledger.snapshot().used_bytes, 128);

        // OOM on growth leaves existing buffer and ledger untouched.
        let blocked = account.reserve(account.available_bytes()).unwrap();
        assert!(matches!(
            prepare_buffer(
                &mut scratch.decoded,
                &mut scratch.decoded_memory,
                256,
                Some(&account),
            ),
            Err(HawDBError::ResourceBudgetExceeded(_))
        ));
        assert_eq!(scratch.decoded.as_ptr(), first_ptr);
        assert_eq!(scratch.decoded.capacity(), 128);
        drop(blocked);
        assert_eq!(ledger.snapshot().used_bytes, 128);

        // Growth replaces old lease cleanly and drop returns ledger to zero.
        let grown = prepare_buffer(
            &mut scratch.decoded,
            &mut scratch.decoded_memory,
            256,
            Some(&account),
        )
        .unwrap();
        assert_eq!(grown.len(), 256);
        assert_eq!(scratch.decoded.capacity(), 256);
        assert_eq!(ledger.snapshot().used_bytes, 256);
        drop(scratch);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn presize_helpers_reuse_allocations_and_respect_tight_budgets() {
        use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
        let budget = NonZeroUsize::new(4096).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "metadata scratch", budget);
        let mut scratch = MetadataBlockScratch::default();

        // Unadmitted cross-segment hint ignores ranges past BLOCK_TARGET_BYTES
        // and sizes `payload` to `length - HEADER_BYTES` without touching any lease.
        let mut unadmitted = MetadataBlockScratch::default();
        presize_payload_hint(&mut unadmitted, (BLOCK_TARGET_BYTES as u64) + 1, u64::MAX);
        assert_eq!(unadmitted.payload.capacity(), 0);
        presize_payload_hint(&mut unadmitted, 512, u64::MAX);
        assert_eq!(unadmitted.payload.capacity(), 512 - HEADER_BYTES);
        assert!(unadmitted.payload_memory.is_none());

        // Admitted exact presize skips growth cleanly when budget is tight.
        let mut raw_a = make_entry(1);
        raw_a.codec = CODEC_RAW;
        raw_a.compressed_len = 300;
        raw_a.uncompressed_len = 300;
        let mut raw_b = make_entry(1);
        raw_b.codec = CODEC_RAW;
        raw_b.compressed_len = 600;
        raw_b.uncompressed_len = 600;
        let held = account.reserve(3800).unwrap();
        presize_for_entries(
            [&raw_a, &raw_b].into_iter(),
            4096,
            Some(&account),
            &mut scratch,
        );
        assert_eq!(scratch.payload.capacity(), 0);
        assert_eq!(ledger.snapshot().used_bytes, 3800);
        drop(held);

        // Multi-block RAW entries do not reserve `decoded`, and keep one `payload` allocation.
        presize_for_entries(
            [&raw_a, &raw_b].into_iter(),
            4096,
            Some(&account),
            &mut scratch,
        );
        let payload_ptr = scratch.payload.as_ptr();
        assert_eq!(scratch.payload.capacity(), 600);
        assert_eq!(scratch.decoded.capacity(), 0);
        let reused = prepare_buffer(
            &mut scratch.payload,
            &mut scratch.payload_memory,
            500,
            Some(&account),
        )
        .unwrap()
        .as_ptr();
        assert_eq!(reused, payload_ptr);

        // ZSTD entries reserve `decoded` once to the largest matched block.
        let mut zstd_a = make_entry(1);
        zstd_a.codec = CODEC_ZSTD;
        zstd_a.compressed_len = 250;
        zstd_a.uncompressed_len = 1000;
        let mut zstd_b = make_entry(1);
        zstd_b.codec = CODEC_ZSTD;
        zstd_b.compressed_len = 400;
        zstd_b.uncompressed_len = 1500;
        presize_for_entries(
            [&zstd_a, &zstd_b].into_iter(),
            4096,
            Some(&account),
            &mut scratch,
        );
        let decoded_ptr = scratch.decoded.as_ptr();
        assert_eq!(scratch.decoded.capacity(), 1500);
        let decoded_reused = prepare_buffer(
            &mut scratch.decoded,
            &mut scratch.decoded_memory,
            1000,
            Some(&account),
        )
        .unwrap()
        .as_ptr();
        assert_eq!(decoded_reused, decoded_ptr);
        assert_eq!(ledger.snapshot().used_bytes, 600 + 1500);

        drop(scratch);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    fn encode_record(id: &str, pairs: &[(&str, &str)]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&(id.len() as u32).to_le_bytes());
        out.push(0); // has_vector
        out.extend_from_slice(&0u64.to_le_bytes());
        out.extend_from_slice(&(pairs.len() as u32).to_le_bytes());
        out.extend_from_slice(id.as_bytes());
        for (k, v) in pairs {
            out.extend_from_slice(&(k.len() as u32).to_le_bytes());
            out.extend_from_slice(&(v.len() as u32).to_le_bytes());
            out.extend_from_slice(k.as_bytes());
            out.extend_from_slice(v.as_bytes());
        }
        out
    }

    fn make_entry(document_count: u32) -> BlockEntry {
        BlockEntry {
            offset: 0,
            compressed_len: 0,
            uncompressed_len: 0,
            compressed_crc: 0,
            uncompressed_crc: 0,
            document_count,
            first_doc_index: 0,
            codec: CODEC_RAW,
            first_id: IdSpan { start: 0, len: 0 },
            last_id: IdSpan { start: 0, len: 0 },
        }
    }

    #[test]
    fn key_filter_pred_and_sorted_wanted_ids_match_btreeset() {
        let mut block = Vec::new();
        let pairs_a = [
            ("bucket", "b1"),
            ("external_id", "ext-a"),
            ("kind", "memory"),
            ("source_id", "src-a"),
        ];
        let pairs_b = [("bucket", "b2"), ("kind", "note")];
        let pairs_c = [
            ("bucket", "b3"),
            ("external_id", "ext-c"),
            ("kind", "memory"),
            ("source_id", "src-c"),
        ];
        block.extend_from_slice(&encode_record("doc:a", &pairs_a));
        block.extend_from_slice(&encode_record("doc:b", &pairs_b));
        block.extend_from_slice(&encode_record("doc:c", &pairs_c));
        let entry = make_entry(3);
        let is_sidecar = |key: &str| matches!(key, "kind" | "external_id" | "source_id");

        let sorted_wanted = ["doc:a", "doc:c"];
        let mut from_sorted = Vec::new();
        parse_block_records(
            &block,
            &entry,
            "doc:a",
            "doc:c",
            KeyFilter::Pred(is_sidecar),
            None,
            Some(WantedIds::Sorted(&sorted_wanted)),
            RecordMemory::Temporary(None),
            |doc| {
                from_sorted.push(doc);
                Ok(())
            },
        )
        .unwrap();

        let set_wanted = BTreeSet::from(["doc:a", "doc:c"]);
        let mut from_set = Vec::new();
        parse_block_records(
            &block,
            &entry,
            "doc:a",
            "doc:c",
            KeyFilter::All,
            None,
            Some(WantedIds::Set(&set_wanted)),
            RecordMemory::Temporary(None),
            |mut doc| {
                doc.metadata.retain(|key, _| is_sidecar(key));
                from_set.push(doc);
                Ok(())
            },
        )
        .unwrap();

        assert_eq!(from_sorted.len(), 2);
        assert_eq!(from_sorted[0].id, "doc:a");
        assert_eq!(from_sorted[1].id, "doc:c");
        assert!(!from_sorted[0].metadata.contains_key("bucket"));
        assert!(!from_sorted[1].metadata.contains_key("bucket"));
        let to_tuple = |docs: Vec<SearchMetadataDocument>| {
            docs.into_iter()
                .map(|doc| (doc.id, doc.vector_ordinal, doc.metadata))
                .collect::<Vec<_>>()
        };
        assert_eq!(to_tuple(from_sorted), to_tuple(from_set));
    }

    #[test]
    fn next_block_run_matches_btreemap_grouping_and_catches_gaps() {
        let mut arena_bytes = Vec::new();
        let mut push_id = |id: &str| {
            let start = arena_bytes.len() as u32;
            arena_bytes.extend_from_slice(id.as_bytes());
            IdSpan {
                start,
                len: id.len() as u32,
            }
        };
        let mut entries = Vec::new();
        for (first, last) in [
            ("doc:01", "doc:03"),
            ("doc:10", "doc:12"),
            ("doc:20", "doc:25"),
        ] {
            let mut entry = make_entry(1);
            entry.first_id = push_id(first);
            entry.last_id = push_id(last);
            entries.push(entry);
        }
        let index = MetadataIndex {
            header: Header {
                block_count: entries.len() as u32,
                document_count: 3,
                index_len: 0,
                uncompressed_len: 0,
            },
            entries: IndexEntries::Many(entries),
            id_arena: IdArena::Heap(arena_bytes.into_boxed_slice()),
            _memory: None,
        };

        let ids = ["doc:01", "doc:03", "doc:20", "doc:22", "doc:25"];
        let mut cursor = 0usize;
        let mut runs = Vec::new();
        while cursor < ids.len() {
            runs.push(next_block_run(&index, &ids, &mut cursor).unwrap());
        }
        assert_eq!(
            runs,
            vec![
                (0, &["doc:01", "doc:03"][..]),
                (2, &["doc:20", "doc:22", "doc:25"][..]),
            ]
        );

        let gap_ids = ["doc:05"];
        let mut gap_cursor = 0usize;
        assert!(next_block_run(&index, &gap_ids, &mut gap_cursor).is_err());

        let high_ids = ["doc:99"];
        let mut high_cursor = 0usize;
        assert!(next_block_run(&index, &high_ids, &mut high_cursor).is_err());
    }

    #[test]
    fn parse_block_sidecar_records_matches_parse_block_records() {
        let mut block = Vec::new();
        let pairs_a = [("bucket", "b1"), ("title", "ignored")];
        let pairs_b = [("bucket", "b2"), ("kind", "note")];
        let pairs_c = [
            ("bucket", "b3"),
            ("external_id", "ext-c"),
            ("kind", "first"),
            ("kind", "memory"),
            ("source_id", "src-c"),
        ];
        block.extend_from_slice(&encode_record("doc:a", &pairs_a));
        block.extend_from_slice(&encode_record("doc:b", &pairs_b));
        block.extend_from_slice(&encode_record("doc:c", &pairs_c));
        let entry = make_entry(3);
        let is_sidecar = |key: &str| matches!(key, "kind" | "external_id" | "source_id");
        let wanted = ["doc:a", "doc:b", "doc:c"];

        let mut expected = Vec::new();
        parse_block_records(
            &block,
            &entry,
            "doc:a",
            "doc:c",
            KeyFilter::Pred(is_sidecar),
            None,
            Some(WantedIds::Sorted(&wanted)),
            RecordMemory::Temporary(None),
            |doc| {
                expected.push((
                    doc.id,
                    doc.vector_ordinal,
                    doc.metadata.get("kind").cloned(),
                    doc.metadata.get("external_id").cloned(),
                    doc.metadata.get("source_id").cloned(),
                ));
                Ok(())
            },
        )
        .unwrap();

        let mut actual = Vec::new();
        parse_block_sidecar_records(&block, &entry, "doc:a", "doc:c", &wanted, None, |record| {
            actual.push((
                record.id,
                record.vector_ordinal,
                record.kind,
                record.external_id,
                record.source_id,
            ));
            Ok(())
        })
        .unwrap();
        assert_eq!(actual, expected);

        let mut bad_block = Vec::new();
        let bad_id = "doc:bad";
        bad_block.extend_from_slice(&(bad_id.len() as u32).to_le_bytes());
        bad_block.push(0);
        bad_block.extend_from_slice(&0u64.to_le_bytes());
        bad_block.extend_from_slice(&1u32.to_le_bytes());
        bad_block.extend_from_slice(bad_id.as_bytes());
        let bad_key = b"kind";
        let bad_val = &[0xFF, 0xFE];
        bad_block.extend_from_slice(&(bad_key.len() as u32).to_le_bytes());
        bad_block.extend_from_slice(&(bad_val.len() as u32).to_le_bytes());
        bad_block.extend_from_slice(bad_key);
        bad_block.extend_from_slice(bad_val);
        let bad_entry = make_entry(1);
        let err = parse_block_sidecar_records(
            &bad_block,
            &bad_entry,
            bad_id,
            bad_id,
            &[bad_id],
            None,
            |_| Ok(()),
        );
        assert!(err.is_err());
    }
}
