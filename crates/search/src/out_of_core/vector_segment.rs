// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Binary raw-vector sidecar segments (since `HAWDB_SEARCH_OUT_OF_CORE_LAYOUT_V2`).
//!
//! One segment stores the embeddings of one descriptor segment as fixed-stride
//! little-endian `f32` rows behind a small checksummed head:
//!
//! ```text
//! [0, 8)      magic `HDVSEG02`
//! [8, 12)     row count `n` (u32 LE)
//! [12, 16)    dimension `d` (u32 LE; 0 only when n == 0)
//! [16, 20)    head length `h` (u32 LE; multiple of 4, includes the head CRC)
//! [20, 24)    ID blob length (u32 LE)
//! [24, ..)    n cumulative ID end offsets (u32 LE)
//! [.., ..)    UTF-8 document IDs, strictly increasing, zero-padded to 4 bytes
//! [.., h-4)   n row CRC32C values (u32 LE)
//! [h-4, h)    CRC32C of bytes [0, h-4)
//! [h, ..)     n rows of d little-endian f32 values
//! ```
//!
//! Every byte is covered by either the head CRC or one row CRC, so a reader can
//! verify exactly the bytes it reads: the head plus the selected rows. Unselected
//! rows are neither read nor decoded. Row ordinals are implicit
//! (`vector_ordinal_base + index`), so they cannot disagree with the layout.

use super::{SearchSegmentDescriptorEntry, SearchVectorDocument};
use crate::error::{HawDBError, Result};
use hawdb_integrity::Crc32cHasher;

pub(super) const MAGIC: &[u8; 8] = b"HDVSEG02";
/// ID-only vector sidecar (Wave C3): stores only the checksummed ordinal-to-ID
/// head when `HDANN002` already stores the canonical raw `f32` vectors.
pub(super) const ID_ONLY_MAGIC: &[u8; 8] = b"HDVSEG03";
const FIXED_BYTES: usize = 24;
/// One read normally covers the complete head and nearby leading rows.
const PREFIX_BYTES: usize = 8 << 10;
/// Contiguous selected rows are read together up to this many bytes.
const MAX_RUN_BYTES: usize = 256 << 10;

fn invalid(segment_id: u64, reason: &str) -> HawDBError {
    HawDBError::SearchProjectionIntegrity {
        detail: format!("search segment {segment_id} vector sidecar {reason}"),
        artifact: None,
    }
}

/// A refusal that is not evidence of damage: the original error type.
fn refused(segment_id: u64, reason: &str) -> HawDBError {
    HawDBError::Storage(format!(
        "search segment {segment_id} vector sidecar {reason}"
    ))
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut hasher = Crc32cHasher::new();
    hasher.update(bytes);
    hasher.finish_u32()
}

fn align4(value: usize) -> Option<usize> {
    value.checked_add(3).map(|value| value & !3)
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("four-byte slice"),
    )
}

fn checked_u32(value: usize, what: &str) -> Result<u32> {
    u32::try_from(value)
        .map_err(|_| HawDBError::Storage(format!("search vector segment {what} exceeds u32")))
}

fn head_len(count: usize, id_bytes: usize) -> Option<usize> {
    let ids_end = FIXED_BYTES
        .checked_add(count.checked_mul(4)?)?
        .checked_add(id_bytes)?;
    align4(ids_end)?
        .checked_add(count.checked_mul(4)?)?
        .checked_add(4)
}

fn head_len_id_only(count: usize, id_bytes: usize) -> Option<usize> {
    let ids_end = FIXED_BYTES
        .checked_add(count.checked_mul(4)?)?
        .checked_add(id_bytes)?;
    align4(ids_end)?.checked_add(4)
}

/// Exact encoded size for `count` rows whose IDs total `id_bytes` bytes.
pub(super) fn encoded_len(count: usize, id_bytes: usize, dimension: usize) -> Result<usize> {
    head_len(count, id_bytes)
        .and_then(|head| head.checked_add(count.checked_mul(dimension)?.checked_mul(4)?))
        .ok_or_else(|| HawDBError::Storage("search vector segment size overflows".into()))
}

/// Exact encoded size for an ID-only `HDVSEG03` segment (no duplicate `f32` rows).
pub(super) fn encoded_len_id_only(count: usize, id_bytes: usize) -> Result<usize> {
    head_len_id_only(count, id_bytes)
        .ok_or_else(|| HawDBError::Storage("search vector segment head overflows".into()))
}

/// Encodes ordered document `ids` into an ID-only `HDVSEG03` head without
/// requiring materialized `f32` vectors (used during deduplicated / quantized storage).
pub(super) fn encode_id_only_ids_into(
    ids: &[&str],
    dimension: usize,
    output: &mut Vec<u8>,
    mut checkpoint: impl FnMut() -> Result<()>,
) -> Result<()> {
    let dimension = if ids.is_empty() { 0 } else { dimension };
    if !ids.is_empty() && dimension == 0 {
        return Err(HawDBError::Storage(
            "search ID-only vector segment requires non-zero dimension".into(),
        ));
    }
    let id_bytes = ids
        .iter()
        .try_fold(0usize, |total, id| total.checked_add(id.len()))
        .ok_or_else(|| HawDBError::Storage("search vector segment IDs overflow".into()))?;
    let head = head_len_id_only(ids.len(), id_bytes)
        .ok_or_else(|| HawDBError::Storage("search vector segment head overflows".into()))?;
    let start = output.len();
    output.reserve_exact(head);
    output.extend_from_slice(ID_ONLY_MAGIC);
    output.extend_from_slice(&checked_u32(ids.len(), "row count")?.to_le_bytes());
    output.extend_from_slice(&checked_u32(dimension, "dimension")?.to_le_bytes());
    output.extend_from_slice(&checked_u32(head, "head")?.to_le_bytes());
    output.extend_from_slice(&checked_u32(id_bytes, "ID blob")?.to_le_bytes());
    let mut end = 0usize;
    for id in ids {
        end += id.len();
        output.extend_from_slice(&checked_u32(end, "ID offset")?.to_le_bytes());
    }
    for (index, id) in ids.iter().enumerate() {
        if index.is_multiple_of(64) {
            checkpoint()?;
        }
        if index != 0 && ids[index - 1] >= *id {
            return Err(HawDBError::Storage(
                "search vector segment IDs are not strictly increasing".into(),
            ));
        }
        output.extend_from_slice(id.as_bytes());
    }
    output.resize(
        start + align4(output.len() - start).expect("bounded by the admitted head"),
        0,
    );
    output.extend_from_slice(&[0; 4]);
    debug_assert_eq!(output.len() - start, head);
    let head_checksum = crc32c(&output[start..start + head - 4]).to_le_bytes();
    output[start + head - 4..start + head].copy_from_slice(&head_checksum);
    Ok(())
}

/// Encodes ordered `(id, embedding)` rows. The caller supplies the rows in
/// document-ID order and has already admitted `encoded_len` bytes.
pub(super) fn encode_into(
    rows: &[(&str, &[f32])],
    output: &mut Vec<u8>,
    mut checkpoint: impl FnMut() -> Result<()>,
) -> Result<()> {
    let dimension = rows.first().map_or(0, |(_, embedding)| embedding.len());
    let id_bytes = rows
        .iter()
        .try_fold(0usize, |total, (id, _)| total.checked_add(id.len()))
        .ok_or_else(|| HawDBError::Storage("search vector segment IDs overflow".into()))?;
    let head = head_len(rows.len(), id_bytes)
        .ok_or_else(|| HawDBError::Storage("search vector segment head overflows".into()))?;
    let total = encoded_len(rows.len(), id_bytes, dimension)?;
    let start = output.len();
    output.reserve_exact(total);
    output.extend_from_slice(MAGIC);
    output.extend_from_slice(&checked_u32(rows.len(), "row count")?.to_le_bytes());
    output.extend_from_slice(&checked_u32(dimension, "dimension")?.to_le_bytes());
    output.extend_from_slice(&checked_u32(head, "head")?.to_le_bytes());
    output.extend_from_slice(&checked_u32(id_bytes, "ID blob")?.to_le_bytes());
    let mut end = 0usize;
    for (id, _) in rows {
        end += id.len();
        output.extend_from_slice(&checked_u32(end, "ID offset")?.to_le_bytes());
    }
    for (index, (id, embedding)) in rows.iter().enumerate() {
        if index != 0 && rows[index - 1].0 >= *id {
            return Err(HawDBError::Storage(
                "search vector segment IDs are not strictly increasing".into(),
            ));
        }
        if embedding.is_empty() || embedding.len() != dimension {
            return Err(HawDBError::Storage(format!(
                "search document {id} has an invalid embedding dimension"
            )));
        }
        output.extend_from_slice(id.as_bytes());
    }
    output.resize(
        start + align4(output.len() - start).expect("bounded by the admitted head"),
        0,
    );
    let crc_offset = output.len();
    output.resize(crc_offset + rows.len() * 4, 0);
    output.extend_from_slice(&[0; 4]);
    debug_assert_eq!(output.len() - start, head);
    let mut row = Vec::with_capacity(dimension * 4);
    for (index, (id, embedding)) in rows.iter().enumerate() {
        if index.is_multiple_of(64) {
            checkpoint()?;
        }
        row.clear();
        for value in *embedding {
            if !value.is_finite() {
                return Err(HawDBError::Storage(format!(
                    "search document {id} has a non-finite embedding value"
                )));
            }
            row.extend_from_slice(&value.to_le_bytes());
        }
        let checksum = crc32c(&row).to_le_bytes();
        output[crc_offset + index * 4..crc_offset + index * 4 + 4].copy_from_slice(&checksum);
        output.extend_from_slice(&row);
    }
    let head_checksum = crc32c(&output[start..start + head - 4]).to_le_bytes();
    output[start + head - 4..start + head].copy_from_slice(&head_checksum);
    debug_assert_eq!(output.len() - start, total);
    Ok(())
}

/// What the layout and descriptor promise about one stored segment.
#[derive(Clone, Copy)]
pub(super) struct Expected<'a> {
    pub(super) segment: &'a SearchSegmentDescriptorEntry,
    pub(super) payload_len: u64,
    pub(super) count: usize,
    pub(super) vector_ordinal_base: u64,
    pub(super) dimension: Option<usize>,
}

/// Physical reads, memory admission and cancellation supplied by one reader.
pub(super) trait Source {
    /// Reads `output.len()` bytes at `offset` relative to the segment payload.
    fn read_exact_at(&mut self, offset: u64, output: &mut [u8]) -> Result<()>;
    /// Admits `bytes` additional transient bytes before they are allocated.
    fn reserve(&mut self, bytes: usize) -> Result<()>;
    fn checkpoint(&mut self) -> Result<()>;
}

#[derive(Debug, Default, Clone, Copy)]
pub(super) struct ReadStats {
    pub(super) reads: u64,
    pub(super) bytes: u64,
    pub(super) peak_bytes: u64,
}

#[derive(Clone, Copy)]
struct HeadView<'a> {
    bytes: &'a [u8],
    count: usize,
    dimension: usize,
    head_len: usize,
    ids_start: usize,
    crcs_start: usize,
    id_only: bool,
}

impl<'a> HeadView<'a> {
    fn id(&self, index: usize) -> &'a str {
        let start = if index == 0 {
            0
        } else {
            u32_at(self.bytes, FIXED_BYTES + (index - 1) * 4) as usize
        };
        let end = u32_at(self.bytes, FIXED_BYTES + index * 4) as usize;
        std::str::from_utf8(&self.bytes[self.ids_start + start..self.ids_start + end])
            .expect("ID boundaries were validated with the head")
    }

    fn row_crc(&self, index: usize) -> u32 {
        u32_at(self.bytes, self.crcs_start + index * 4)
    }

    fn row_bytes(&self) -> usize {
        self.dimension * 4
    }

    fn row_offset(&self, index: usize) -> usize {
        self.head_len + index * self.row_bytes()
    }

    fn to_owned_head(self) -> Head {
        Head {
            bytes: self.bytes.to_vec(),
            count: self.count,
            dimension: self.dimension,
            head_len: self.head_len,
            ids_start: self.ids_start,
            crcs_start: self.crcs_start,
            id_only: self.id_only,
        }
    }
}

struct Head {
    bytes: Vec<u8>,
    count: usize,
    dimension: usize,
    head_len: usize,
    ids_start: usize,
    crcs_start: usize,
    id_only: bool,
}

impl Head {
    fn as_view(&self) -> HeadView<'_> {
        HeadView {
            bytes: &self.bytes,
            count: self.count,
            dimension: self.dimension,
            head_len: self.head_len,
            ids_start: self.ids_start,
            crcs_start: self.crcs_start,
            id_only: self.id_only,
        }
    }

    fn id(&self, index: usize) -> &str {
        self.as_view().id(index)
    }

    fn row_bytes(&self) -> usize {
        self.as_view().row_bytes()
    }

    fn row_offset(&self, index: usize) -> usize {
        self.as_view().row_offset(index)
    }
}

fn read_head(
    source: &mut impl Source,
    expected: Expected<'_>,
    stats: &mut ReadStats,
) -> Result<Head> {
    with_head(source, expected, stats, |_, _, view| {
        Ok(view.to_owned_head())
    })
}

fn with_head<S: Source, T>(
    source: &mut S,
    expected: Expected<'_>,
    stats: &mut ReadStats,
    use_head: impl FnOnce(&mut S, &mut ReadStats, HeadView<'_>) -> Result<T>,
) -> Result<T> {
    let segment_id = expected.segment.segment_id;
    let payload_len = usize::try_from(expected.payload_len)
        .map_err(|_| refused(segment_id, "exceeds the platform address space"))?;
    let prefix = payload_len.min(PREFIX_BYTES);
    // Read the prefix into a stack buffer in a single positional read so normal
    // heads (<= 8 KiB) avoid both the redundant 8-byte magic pread and a heap allocation.
    let mut stack = [0u8; PREFIX_BYTES];
    if prefix > 0 {
        source.reserve(prefix)?;
        source.read_exact_at(0, &mut stack[..prefix])?;
        stats.reads += 1;
        stats.bytes += prefix as u64;
    }
    if prefix >= 8
        && let hawdb_core::VersionedMagic::Newer(found) =
            hawdb_core::parse_versioned_magic(b"HDVSEG", 2, &stack[..8], 3)
    {
        return Err(HawDBError::UnsupportedStorageFormat(
            hawdb_core::StorageFormatError::unsupported_version(
                hawdb_core::SEARCH_VECTOR_SEGMENT_FORMAT,
                found,
                3,
            ),
        ));
    }
    if payload_len < FIXED_BYTES {
        return Err(invalid(segment_id, "is shorter than its header"));
    }
    let header_slice = &stack[..prefix];
    let id_only = if &header_slice[..8] == MAGIC {
        false
    } else if &header_slice[..8] == ID_ONLY_MAGIC {
        true
    } else {
        // V1 stored zstd-compressed text behind the shared compressed envelope.
        return Err(if header_slice.starts_with(b"HAWDB_COMPRESSED_V1\n") {
            // A released format, not damage.
            refused(
                segment_id,
                "uses the superseded text format; rebuild the search projection",
            )
        } else {
            invalid(segment_id, "has an invalid header")
        });
    };
    let count = u32_at(header_slice, 8) as usize;
    let dimension = u32_at(header_slice, 12) as usize;
    let stored_head = u32_at(header_slice, 16) as usize;
    let id_bytes = u32_at(header_slice, 20) as usize;
    let (head, total) = if id_only {
        (
            head_len_id_only(count, id_bytes),
            encoded_len_id_only(count, id_bytes).ok(),
        )
    } else {
        (
            head_len(count, id_bytes),
            encoded_len(count, id_bytes, dimension).ok(),
        )
    };
    if count != expected.count
        || (count == 0) != (dimension == 0)
        || (count != 0 && expected.dimension != Some(dimension))
        || head != Some(stored_head)
        || total != Some(payload_len)
    {
        return Err(invalid(segment_id, "header does not match its layout"));
    }
    let mut heap = Vec::new();
    let bytes: &[u8] = if stored_head > prefix {
        let missing = stored_head - prefix;
        source.reserve(missing)?;
        heap.reserve_exact(stored_head);
        heap.extend_from_slice(&stack[..prefix]);
        heap.resize(stored_head, 0);
        source.read_exact_at(prefix as u64, &mut heap[prefix..])?;
        stats.reads += 1;
        stats.bytes += missing as u64;
        &heap
    } else {
        &stack[..prefix]
    };
    if crc32c(&bytes[..stored_head - 4]) != u32_at(bytes, stored_head - 4) {
        return Err(invalid(segment_id, "head checksum mismatch"));
    }
    let ids_start = FIXED_BYTES + count * 4;
    let crcs_start = align4(ids_start + id_bytes).expect("validated head size");
    // One UTF-8 pass over the blob; each ID must then start and end on a
    // character boundary, which `str::get` checks.
    let blob = std::str::from_utf8(&bytes[ids_start..ids_start + id_bytes])
        .map_err(|_| invalid(segment_id, "has a non-UTF-8 ID"))?;
    let mut previous: Option<&str> = None;
    let mut start = 0usize;
    for index in 0..count {
        if index.is_multiple_of(1024) {
            source.checkpoint()?;
        }
        let end = u32_at(bytes, FIXED_BYTES + index * 4) as usize;
        let id = (end >= start)
            .then(|| blob.get(start..end))
            .flatten()
            .ok_or_else(|| invalid(segment_id, "has invalid ID offsets"))?;
        if previous.is_some_and(|previous| previous >= id)
            || id < expected.segment.first_document_id.as_str()
            || id > expected.segment.last_document_id.as_str()
        {
            return Err(invalid(segment_id, "count, bounds, or ordering mismatch"));
        }
        previous = Some(id);
        start = end;
    }
    if start != id_bytes
        || bytes[ids_start + id_bytes..crcs_start]
            .iter()
            .any(|b| *b != 0)
    {
        return Err(invalid(segment_id, "has invalid ID offsets"));
    }
    stats.peak_bytes = stats.peak_bytes.max(bytes.len() as u64);
    let view = HeadView {
        bytes,
        count,
        dimension,
        head_len: stored_head,
        ids_start,
        crcs_start,
        id_only,
    };
    use_head(source, stats, view)
}

fn decode_row(
    segment_id: u64,
    head: HeadView<'_>,
    index: usize,
    row: &[u8],
    document: &mut SearchVectorDocument,
) -> Result<()> {
    if crc32c(row) != head.row_crc(index) {
        return Err(invalid(segment_id, "row checksum mismatch"));
    }
    document.id.clear();
    document.id.push_str(head.id(index));
    document.embedding.clear();
    document.embedding.extend(
        row.as_chunks::<4>()
            .0
            .iter()
            .map(|value| f32::from_le_bytes(*value)),
    );
    if document.embedding.iter().any(|value| !value.is_finite()) {
        return Err(invalid(segment_id, "has an invalid embedding"));
    }
    Ok(())
}

/// Reads, verifies and visits only rows whose ordinal is selected.
///
/// The head (IDs and row checksums) is always verified. Each selected row is
/// verified against its own checksum before it is decoded. The visitor's
/// document is reused between rows.
#[cfg(test)]
pub(super) fn visit_selected(
    source: &mut impl Source,
    expected: Expected<'_>,
    mut selected: impl FnMut(u64) -> bool,
    visit: impl FnMut(&SearchVectorDocument) -> Result<()>,
) -> Result<ReadStats> {
    visit_selected_by_id(source, expected, |ordinal, _| Ok(selected(ordinal)), visit)
}

/// Reads, verifies and visits only rows accepted by `selected(ordinal, id)`.
///
/// Unselected rows are filtered at the validated segment head before any vector
/// payload bytes are read, checksum-verified, or decoded into `f32` lanes.
#[cfg(test)]
pub(super) fn visit_selected_by_id(
    source: &mut impl Source,
    expected: Expected<'_>,
    selected: impl FnMut(u64, &str) -> Result<bool>,
    visit: impl FnMut(&SearchVectorDocument) -> Result<()>,
) -> Result<ReadStats> {
    visit_selected_by_id_with_external(source, expected, selected, |_| Ok(None), visit)
}

/// Like [`visit_selected_by_id`], resolving embeddings via `external_embedding`
/// when the sidecar uses the ID-only `HDVSEG03` layout backed by `HDANN002`.
pub(super) fn visit_selected_by_id_with_external(
    source: &mut impl Source,
    expected: Expected<'_>,
    mut selected: impl FnMut(u64, &str) -> Result<bool>,
    mut external_embedding: impl FnMut(u64) -> Result<Option<Vec<f32>>>,
    mut visit: impl FnMut(&SearchVectorDocument) -> Result<()>,
) -> Result<ReadStats> {
    let segment_id = expected.segment.segment_id;
    let mut stats = ReadStats::default();
    with_head(source, expected, &mut stats, |source, stats, head| {
        if head.count == 0 {
            return Ok(());
        }
        if head.id_only {
            let mut document = SearchVectorDocument {
                id: String::new(),
                embedding: Vec::with_capacity(head.dimension),
            };
            for index in 0..head.count {
                source.checkpoint()?;
                let ordinal = expected
                    .vector_ordinal_base
                    .checked_add(index as u64)
                    .ok_or_else(|| invalid(segment_id, "ordinal overflows"))?;
                let id = head.id(index);
                if !selected(ordinal, id)? {
                    continue;
                }
                let embedding = external_embedding(ordinal)?.ok_or_else(|| {
                    invalid(
                        segment_id,
                        "ID-only vector sidecar requires a backing vector index",
                    )
                })?;
                if embedding.len() != head.dimension || embedding.iter().any(|v| !v.is_finite()) {
                    return Err(invalid(
                        segment_id,
                        "backing vector index embedding is invalid",
                    ));
                }
                document.id.clear();
                document.id.push_str(id);
                document.embedding = embedding;
                visit(&document)?;
            }
            return Ok(());
        }
        let row_bytes = head.row_bytes();
        let rows_per_run = (MAX_RUN_BYTES / row_bytes).max(1);
        source.reserve(
            row_bytes
                .checked_add(head.dimension * 4)
                .ok_or_else(|| invalid(segment_id, "row size overflows"))?,
        )?;
        let mut document = SearchVectorDocument {
            id: String::new(),
            embedding: Vec::with_capacity(head.dimension),
        };
        let mut run = Vec::new();
        let mut run_reserved = 0usize;
        let mut index = 0usize;
        while index < head.count {
            source.checkpoint()?;
            let ordinal = expected
                .vector_ordinal_base
                .checked_add(index as u64)
                .ok_or_else(|| invalid(segment_id, "ordinal overflows"))?;
            if !selected(ordinal, head.id(index))? {
                index += 1;
                continue;
            }
            // Extend over directly following selected rows.
            let start = index;
            let mut end = index + 1;
            while end < head.count
                && end - start < rows_per_run
                && selected(ordinal + (end - start) as u64, head.id(end))?
            {
                end += 1;
            }
            let first = head.row_offset(start);
            let last = head.row_offset(end);
            if last <= head.bytes.len() {
                for row in start..end {
                    let offset = head.row_offset(row);
                    decode_row(
                        segment_id,
                        head,
                        row,
                        &head.bytes[offset..offset + row_bytes],
                        &mut document,
                    )?;
                    visit(&document)?;
                }
            } else {
                let length = last - first;
                if length > run_reserved {
                    source.reserve(length - run_reserved)?;
                    run_reserved = length;
                }
                run.resize(length, 0);
                source.read_exact_at(first as u64, &mut run)?;
                stats.reads += 1;
                stats.bytes += length as u64;
                for row in start..end {
                    let offset = (row - start) * row_bytes;
                    decode_row(
                        segment_id,
                        head,
                        row,
                        &run[offset..offset + row_bytes],
                        &mut document,
                    )?;
                    visit(&document)?;
                }
            }
            index = end;
        }
        stats.peak_bytes = stats
            .peak_bytes
            .max((head.bytes.len() + run.len() + head.dimension * 4) as u64);
        Ok(())
    })?;
    Ok(stats)
}

/// Visits every document ID of a segment without reading any vector row.
pub(super) fn visit_ids(
    source: &mut impl Source,
    expected: Expected<'_>,
    mut visit: impl FnMut(u64, &str) -> Result<()>,
) -> Result<ReadStats> {
    let mut stats = ReadStats::default();
    with_head(source, expected, &mut stats, |source, _, head| {
        for index in 0..head.count {
            if index.is_multiple_of(1024) {
                source.checkpoint()?;
            }
            visit(expected.vector_ordinal_base + index as u64, head.id(index))?;
        }
        Ok(())
    })?;
    Ok(stats)
}

/// Visits document IDs for only the requested ordinals in O(k) without reading
/// any vector row or scanning unselected head entries.
#[cfg(feature = "vector-search")]
pub(super) fn visit_selected_ids(
    source: &mut impl Source,
    expected: Expected<'_>,
    ordinals: impl IntoIterator<Item = u64>,
    mut visit: impl FnMut(u64, &str) -> Result<()>,
) -> Result<ReadStats> {
    let mut stats = ReadStats::default();
    with_head(source, expected, &mut stats, |source, _, head| {
        for (visited, ordinal) in ordinals.into_iter().enumerate() {
            if visited.is_multiple_of(1024) {
                source.checkpoint()?;
            }
            let Some(offset) = ordinal.checked_sub(expected.vector_ordinal_base) else {
                continue;
            };
            let Ok(index) = usize::try_from(offset) else {
                continue;
            };
            if index < head.count {
                visit(ordinal, head.id(index))?;
            }
        }
        Ok(())
    })?;
    Ok(stats)
}

/// Validated vector-segment ID index held in bounded build memory for
/// one-vector-at-a-time streaming compaction and format migration.
pub(super) struct SegmentVectorIndex {
    segment_id: u64,
    vector_ordinal_base: u64,
    head: Head,
    _memory: hawdb_executor::QueryMemoryLease,
}

impl SegmentVectorIndex {
    pub(super) fn open(
        file: &hawdb_storage::file_io::File,
        payload_offset: u64,
        expected: Expected<'_>,
        memory: &crate::build_memory::BuildMemory,
        task: &hawdb_core::RuntimeTaskContext,
    ) -> Result<Self> {
        struct BuildVectorSource<'a> {
            file: &'a hawdb_storage::file_io::File,
            offset: u64,
            lease: hawdb_executor::QueryMemoryLease,
            task: &'a hawdb_core::RuntimeTaskContext,
        }
        impl Source for BuildVectorSource<'_> {
            fn read_exact_at(&mut self, offset: u64, output: &mut [u8]) -> Result<()> {
                let offset = self
                    .offset
                    .checked_add(offset)
                    .ok_or_else(|| HawDBError::Storage("search vector read overflow".into()))?;
                super::read_search_range(self.file, offset, output)
            }
            fn reserve(&mut self, bytes: usize) -> Result<()> {
                self.lease.grow(bytes)
            }
            fn checkpoint(&mut self) -> Result<()> {
                crate::build_control::checkpoint(self.task)
            }
        }
        let mut source = BuildVectorSource {
            file,
            offset: payload_offset,
            lease: memory.spool.reserve(0)?,
            task,
        };
        let mut stats = ReadStats::default();
        let head = read_head(&mut source, expected, &mut stats)?;
        Ok(Self {
            segment_id: expected.segment.segment_id,
            vector_ordinal_base: expected.vector_ordinal_base,
            head,
            _memory: source.lease,
        })
    }

    fn lookup_row(&self, id: &str) -> Option<usize> {
        if self.head.count == 0 {
            return None;
        }
        let mut low = 0usize;
        let mut high = self.head.count;
        while low < high {
            let mid = low + (high - low) / 2;
            match self.head.id(mid).cmp(id) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    /// Resolves the segment-wide vector ordinal for `id` from the checksummed
    /// `HDVSEG02`/`HDVSEG03` ID directory without reading any vector payload rows.
    pub(super) fn lookup_ordinal(&self, id: &str) -> Result<Option<u64>> {
        let Some(row) = self.lookup_row(id) else {
            return Ok(None);
        };
        let ordinal = self
            .vector_ordinal_base
            .checked_add(row as u64)
            .ok_or_else(|| invalid(self.segment_id, "ordinal overflow"))?;
        Ok(Some(ordinal))
    }

    /// Returns the logical `f32` embedding byte length for `id` from the
    /// in-memory ID directory without reading or decoding vector payload rows.
    pub(super) fn embedding_bytes_for_id(&self, id: &str) -> Result<Option<usize>> {
        if self.lookup_row(id).is_none() {
            return Ok(None);
        }
        self.head
            .dimension
            .checked_mul(size_of::<f32>())
            .map(Some)
            .ok_or_else(|| invalid(self.segment_id, "embedding size overflow"))
    }

    /// Resolves a single document's embedding on demand with bounded, admitted
    /// scratch memory (`dimension * 4` bytes).
    pub(super) fn lookup_embedding(
        &self,
        id: &str,
        file: &hawdb_storage::file_io::File,
        payload_offset: u64,
        mut read_external: impl FnMut(u64) -> Result<Vec<f32>>,
        memory: &crate::build_memory::BuildMemory,
    ) -> Result<Option<(Vec<f32>, hawdb_executor::QueryMemoryLease)>> {
        let Some(row) = self.lookup_row(id) else {
            return Ok(None);
        };
        let row_bytes = self.head.row_bytes();
        let lease = memory.spool.reserve(row_bytes)?;
        if self.head.id_only {
            let ordinal = self
                .vector_ordinal_base
                .checked_add(row as u64)
                .ok_or_else(|| invalid(self.segment_id, "ordinal overflow"))?;
            let embedding = read_external(ordinal)?;
            if embedding.len() != self.head.dimension
                || embedding.iter().any(|value| !value.is_finite())
            {
                return Err(invalid(
                    self.segment_id,
                    "external vector has invalid dimension or non-finite value",
                ));
            }
            return Ok(Some((embedding, lease)));
        }
        let row_offset = self.head.row_offset(row);
        let mut document = SearchVectorDocument {
            id: String::new(),
            embedding: Vec::new(),
        };
        if row_offset + row_bytes <= self.head.bytes.len() {
            decode_row(
                self.segment_id,
                self.head.as_view(),
                row,
                &self.head.bytes[row_offset..row_offset + row_bytes],
                &mut document,
            )?;
        } else {
            let _raw_lease = memory.spool.reserve(row_bytes)?;
            let mut raw = vec![0u8; row_bytes];
            let file_offset = payload_offset
                .checked_add(row_offset as u64)
                .ok_or_else(|| invalid(self.segment_id, "row offset overflow"))?;
            super::read_search_range(file, file_offset, &mut raw)?;
            decode_row(
                self.segment_id,
                self.head.as_view(),
                row,
                &raw,
                &mut document,
            )?;
        }
        Ok(Some((document.embedding, lease)))
    }
}

#[cfg(test)]
pub(super) struct SliceSource<'a>(pub(super) &'a [u8]);

#[cfg(test)]
impl Source for SliceSource<'_> {
    fn read_exact_at(&mut self, offset: u64, output: &mut [u8]) -> Result<()> {
        let start = offset as usize;
        let bytes = self
            .0
            .get(start..start + output.len())
            .ok_or_else(|| HawDBError::Storage("short test read".into()))?;
        output.copy_from_slice(bytes);
        Ok(())
    }
    fn reserve(&mut self, _bytes: usize) -> Result<()> {
        Ok(())
    }
    fn checkpoint(&mut self) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod with_head_tests {
    use super::*;

    struct CountingSliceSource<'a> {
        bytes: &'a [u8],
        reads: usize,
    }

    impl Source for CountingSliceSource<'_> {
        fn read_exact_at(&mut self, offset: u64, output: &mut [u8]) -> Result<()> {
            self.reads += 1;
            let start = offset as usize;
            let bytes = self
                .bytes
                .get(start..start + output.len())
                .ok_or_else(|| HawDBError::Storage("short test read".into()))?;
            output.copy_from_slice(bytes);
            Ok(())
        }
        fn reserve(&mut self, _bytes: usize) -> Result<()> {
            Ok(())
        }
        fn checkpoint(&mut self) -> Result<()> {
            Ok(())
        }
    }

    fn descriptor(
        segment_id: u64,
        first: &str,
        last: &str,
        count: usize,
    ) -> SearchSegmentDescriptorEntry {
        let doc = |id: &str| crate::SearchDocument {
            id: id.into(),
            title: String::new(),
            content: String::new(),
            embedding: None,
            metadata: std::collections::BTreeMap::new(),
        };
        let (first, last) = (doc(first), doc(last));
        let mut segment = SearchSegmentDescriptorEntry::from_documents(
            segment_id,
            &[&first, &last],
            &std::collections::BTreeSet::new(),
        );
        segment.document_count = count;
        segment
    }

    #[test]
    fn with_head_uses_single_read_for_small_head_and_falls_back_for_large_head() {
        let small_docs = (0..4)
            .map(|i| (format!("doc-{i:03}"), vec![1.0f32, i as f32]))
            .collect::<Vec<_>>();
        let small_refs = small_docs
            .iter()
            .map(|(id, emb)| (id.as_str(), emb.as_slice()))
            .collect::<Vec<_>>();
        let mut small_bytes = Vec::new();
        encode_into(&small_refs, &mut small_bytes, || Ok(())).unwrap();
        assert!(small_bytes.len() <= PREFIX_BYTES);
        let small_seg = descriptor(1, "doc-000", "doc-003", small_docs.len());
        let mut src = CountingSliceSource {
            bytes: &small_bytes,
            reads: 0,
        };
        let mut seen = Vec::new();
        visit_ids(
            &mut src,
            Expected {
                segment: &small_seg,
                vector_ordinal_base: 10,
                count: small_docs.len(),
                dimension: Some(2),
                payload_len: small_bytes.len() as u64,
            },
            |ord, id| {
                seen.push((ord, id.to_owned()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(src.reads, 1, "small head must require only one pread");
        assert_eq!(seen.len(), 4);
        assert_eq!(seen[0], (10, "doc-000".to_owned()));

        // Large head (> PREFIX_BYTES) triggers the heap fallback read and preserves all IDs.
        let large_docs = (0..1200)
            .map(|i| (format!("doc-{i:06}"), vec![0.5f32, i as f32]))
            .collect::<Vec<_>>();
        let large_refs = large_docs
            .iter()
            .map(|(id, emb)| (id.as_str(), emb.as_slice()))
            .collect::<Vec<_>>();
        let mut large_bytes = Vec::new();
        encode_into(&large_refs, &mut large_bytes, || Ok(())).unwrap();
        assert!(large_bytes.len() > PREFIX_BYTES);
        let large_seg = descriptor(2, "doc-000000", "doc-001199", large_docs.len());
        let mut src = CountingSliceSource {
            bytes: &large_bytes,
            reads: 0,
        };
        let mut count = 0usize;
        visit_ids(
            &mut src,
            Expected {
                segment: &large_seg,
                vector_ordinal_base: 0,
                count: large_docs.len(),
                dimension: Some(2),
                payload_len: large_bytes.len() as u64,
            },
            |_ord, _id| {
                count += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(src.reads, 2, "large head must read prefix then remainder");
        assert_eq!(count, large_docs.len());

        // Newer version magic is still refused before header length parsing.
        let mut newer = small_bytes.clone();
        newer[..8].copy_from_slice(b"HDVSEG99");
        let mut src = CountingSliceSource {
            bytes: &newer,
            reads: 0,
        };
        let err = visit_ids(
            &mut src,
            Expected {
                segment: &small_seg,
                vector_ordinal_base: 0,
                count: small_docs.len(),
                dimension: Some(2),
                payload_len: newer.len() as u64,
            },
            |_, _| Ok(()),
        )
        .unwrap_err();
        assert!(matches!(err, HawDBError::UnsupportedStorageFormat(_)));
    }
}

#[cfg(test)]
mod tests;
