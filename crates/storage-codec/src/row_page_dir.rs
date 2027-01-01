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

//! Pure zero-I/O codec for chunked immutable row-page directory blocks (`SKRPDB01`).
//!
//! Each block is self-contained and verified by its own `(generation, offset,
//! len, crc32c, sha256)` reference rather than a global manifest generation or
//! dense ordinal, so inserting or splitting a row page only rewrites the dirty
//! leaf block and its ancestor path.

use hawdb_integrity::{integrity_digest, Sha256Digest, SHA256_BYTES};
use std::fmt::{self, Display, Formatter};

pub const ROW_PAGE_DIR_MAGIC: &[u8; 8] = b"SKRPDB01";
pub const ROW_PAGE_DIR_FORMAT_VERSION: u16 = 1;
pub const ROW_PAGE_DIR_HEADER_BYTES: usize = 20;
pub const ROW_PAGE_DIR_TRAILER_BYTES: usize = 4 + SHA256_BYTES;
pub const ROW_PAGE_DIR_BLOCK_REF_BYTES: usize = 56;
pub const ROW_PAGE_DIR_LEAF_FIXED_BYTES: usize = 76;
pub const ROW_PAGE_DIR_INTERIOR_FIXED_BYTES: usize = ROW_PAGE_DIR_BLOCK_REF_BYTES + 16;

pub const ROW_PAGE_DIR_LEAF_KIND: u8 = 1;
pub const ROW_PAGE_DIR_INTERIOR_KIND: u8 = 2;

pub const DEFAULT_ROW_PAGE_DIR_LEAF_FANOUT: usize = 16;
pub const DEFAULT_ROW_PAGE_DIR_INTERIOR_FANOUT: usize = 64;
pub const MAX_ROW_PAGE_DIR_BLOCK_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_ROW_PAGE_DIR_TREE_HEIGHT: u8 = 16;

/// Immutable content-addressed pointer to one directory block inside
/// `relational-row-dir-{generation}.blocks.hawdb`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowPageDirBlockRef {
    pub generation: u64,
    pub offset: u64,
    pub len: u32,
    pub crc32c: u32,
    pub sha256: Sha256Digest,
}

impl RowPageDirBlockRef {
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.len.to_le_bytes());
        out.extend_from_slice(&self.crc32c.to_le_bytes());
        out.extend_from_slice(self.sha256.as_bytes());
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, RowPageDirCodecError> {
        if bytes.len() < ROW_PAGE_DIR_BLOCK_REF_BYTES {
            return Err(RowPageDirCodecError::Corrupt(
                "truncated row-page directory block reference",
            ));
        }
        let generation = read_u64(&bytes[0..8]);
        let offset = read_u64(&bytes[8..16]);
        let len = read_u32(&bytes[16..20]);
        let crc32c = read_u32(&bytes[20..24]);
        let sha256 = Sha256Digest::from_bytes(
            bytes[24..56]
                .try_into()
                .map_err(|_| RowPageDirCodecError::Corrupt("invalid block ref sha256 slice"))?,
        );
        if generation == 0 || len == 0 || len as usize > MAX_ROW_PAGE_DIR_BLOCK_BYTES {
            return Err(RowPageDirCodecError::Corrupt(
                "row-page directory block reference has invalid generation or length",
            ));
        }
        Ok(Self {
            generation,
            offset,
            len,
            crc32c,
            sha256,
        })
    }
}

/// Self-contained leaf descriptor with embedded ordered primary-key bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowPageDirLeafEntry {
    pub logical_page_id: u64,
    pub physical_generation: u64,
    pub physical_offset: u64,
    pub source_commit_epoch: u64,
    pub row_count: u32,
    pub encoded_len: u32,
    pub page_crc32c: u32,
    pub page_sha256: Sha256Digest,
    pub lower_bound: Vec<u8>,
    pub upper_bound: Vec<u8>,
}

/// Interior routing entry pointing to a child leaf or interior block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowPageDirInteriorEntry {
    pub child: RowPageDirBlockRef,
    pub subtree_page_count: u64,
    pub subtree_row_count: u64,
    pub first_lower_bound: Vec<u8>,
    pub last_upper_bound: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowPageDirBlock {
    Leaf(Vec<RowPageDirLeafEntry>),
    Interior(Vec<RowPageDirInteriorEntry>),
}

/// Table-level directory root metadata stored inside `SKRPGM06`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowPageDirTableRoot {
    pub root: RowPageDirBlockRef,
    pub height: u8,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowPageDirCodecError {
    Corrupt(&'static str),
    UnsupportedVersion { found: u16, supported: u16 },
    TooLarge { len: usize, max: usize },
}

impl Display for RowPageDirCodecError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Corrupt(msg) => write!(f, "corrupt row-page directory block: {msg}"),
            Self::UnsupportedVersion { found, supported } => write!(
                f,
                "unsupported row-page directory block version {found} (supported {supported})"
            ),
            Self::TooLarge { len, max } => write!(
                f,
                "row-page directory block size {len} exceeds maximum {max}"
            ),
        }
    }
}

impl std::error::Error for RowPageDirCodecError {}

/// Encodes one leaf or interior block and returns `(bytes, crc32c, sha256)`.
pub fn encode_block(
    block: &RowPageDirBlock,
) -> Result<(Vec<u8>, u32, Sha256Digest), RowPageDirCodecError> {
    validate_block(block)?;
    let (kind, entry_count, payload_len) = match block {
        RowPageDirBlock::Leaf(entries) => {
            let mut len = 0_usize;
            for entry in entries {
                len = len
                    .checked_add(ROW_PAGE_DIR_LEAF_FIXED_BYTES + 8)
                    .and_then(|v| v.checked_add(entry.lower_bound.len()))
                    .and_then(|v| v.checked_add(entry.upper_bound.len()))
                    .ok_or(RowPageDirCodecError::Corrupt(
                        "leaf payload length overflow",
                    ))?;
            }
            (ROW_PAGE_DIR_LEAF_KIND, entries.len(), len)
        }
        RowPageDirBlock::Interior(entries) => {
            let mut len = 0_usize;
            for entry in entries {
                len = len
                    .checked_add(ROW_PAGE_DIR_INTERIOR_FIXED_BYTES + 8)
                    .and_then(|v| v.checked_add(entry.first_lower_bound.len()))
                    .and_then(|v| v.checked_add(entry.last_upper_bound.len()))
                    .ok_or(RowPageDirCodecError::Corrupt(
                        "interior payload length overflow",
                    ))?;
            }
            (ROW_PAGE_DIR_INTERIOR_KIND, entries.len(), len)
        }
    };
    let total_len = ROW_PAGE_DIR_HEADER_BYTES
        .checked_add(payload_len)
        .and_then(|v| v.checked_add(ROW_PAGE_DIR_TRAILER_BYTES))
        .ok_or(RowPageDirCodecError::Corrupt("block length overflow"))?;
    if total_len > MAX_ROW_PAGE_DIR_BLOCK_BYTES {
        return Err(RowPageDirCodecError::TooLarge {
            len: total_len,
            max: MAX_ROW_PAGE_DIR_BLOCK_BYTES,
        });
    }
    let entry_count_u32 = u32::try_from(entry_count)
        .map_err(|_| RowPageDirCodecError::Corrupt("entry count exceeds u32"))?;
    let payload_len_u32 = u32::try_from(payload_len)
        .map_err(|_| RowPageDirCodecError::Corrupt("payload length exceeds u32"))?;

    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(ROW_PAGE_DIR_MAGIC);
    out.extend_from_slice(&ROW_PAGE_DIR_FORMAT_VERSION.to_le_bytes());
    out.push(kind);
    out.push(0);
    out.extend_from_slice(&entry_count_u32.to_le_bytes());
    out.extend_from_slice(&payload_len_u32.to_le_bytes());
    match block {
        RowPageDirBlock::Leaf(entries) => {
            for entry in entries {
                out.extend_from_slice(&entry.logical_page_id.to_le_bytes());
                out.extend_from_slice(&entry.physical_generation.to_le_bytes());
                out.extend_from_slice(&entry.physical_offset.to_le_bytes());
                out.extend_from_slice(&entry.source_commit_epoch.to_le_bytes());
                out.extend_from_slice(&entry.row_count.to_le_bytes());
                out.extend_from_slice(&entry.encoded_len.to_le_bytes());
                out.extend_from_slice(&entry.page_crc32c.to_le_bytes());
                out.extend_from_slice(entry.page_sha256.as_bytes());
                encode_bytes(&entry.lower_bound, &mut out)?;
                encode_bytes(&entry.upper_bound, &mut out)?;
            }
        }
        RowPageDirBlock::Interior(entries) => {
            for entry in entries {
                entry.child.encode_into(&mut out);
                out.extend_from_slice(&entry.subtree_page_count.to_le_bytes());
                out.extend_from_slice(&entry.subtree_row_count.to_le_bytes());
                encode_bytes(&entry.first_lower_bound, &mut out)?;
                encode_bytes(&entry.last_upper_bound, &mut out)?;
            }
        }
    }
    let body_len = ROW_PAGE_DIR_HEADER_BYTES + payload_len;
    debug_assert_eq!(out.len(), body_len);
    let digest = integrity_digest(&out[..body_len]);
    let crc32c = digest.crc32c.get();
    out.extend_from_slice(&crc32c.to_le_bytes());
    out.extend_from_slice(digest.sha256.as_bytes());
    debug_assert_eq!(out.len(), total_len);
    Ok((out, crc32c, digest.sha256))
}

/// Decodes and verifies a block against its expected `RowPageDirBlockRef`.
pub fn decode_verified_block(
    bytes: &[u8],
    expected: RowPageDirBlockRef,
) -> Result<RowPageDirBlock, RowPageDirCodecError> {
    if bytes.len() != expected.len as usize {
        return Err(RowPageDirCodecError::Corrupt(
            "row-page directory block length mismatch",
        ));
    }
    let block = decode_block(bytes)?;
    let body_end = bytes.len() - ROW_PAGE_DIR_TRAILER_BYTES;
    let digest = integrity_digest(&bytes[..body_end]);
    if digest.crc32c.get() != expected.crc32c || digest.sha256 != expected.sha256 {
        return Err(RowPageDirCodecError::Corrupt(
            "row-page directory block reference digest mismatch",
        ));
    }
    Ok(block)
}

/// Decodes a self-describing directory block and verifies its trailer digest
/// and internal key-range invariants.
pub fn decode_block(bytes: &[u8]) -> Result<RowPageDirBlock, RowPageDirCodecError> {
    decode_block_with(bytes, true)
}

/// Decodes bytes that already passed [`decode_verified_block`] and have been
/// held in immutable memory since, without hashing them again. Bytes read from
/// disk must use [`decode_verified_block`].
pub fn decode_previously_verified_block(
    bytes: &[u8],
) -> Result<RowPageDirBlock, RowPageDirCodecError> {
    decode_block_with(bytes, false)
}

fn decode_block_with(
    bytes: &[u8],
    verify_digest: bool,
) -> Result<RowPageDirBlock, RowPageDirCodecError> {
    if bytes.len() < ROW_PAGE_DIR_HEADER_BYTES + ROW_PAGE_DIR_TRAILER_BYTES {
        return Err(RowPageDirCodecError::Corrupt(
            "row-page directory block is shorter than header and trailer",
        ));
    }
    if bytes.len() > MAX_ROW_PAGE_DIR_BLOCK_BYTES {
        return Err(RowPageDirCodecError::TooLarge {
            len: bytes.len(),
            max: MAX_ROW_PAGE_DIR_BLOCK_BYTES,
        });
    }
    if &bytes[0..8] != ROW_PAGE_DIR_MAGIC {
        return Err(RowPageDirCodecError::Corrupt(
            "invalid row-page directory block magic",
        ));
    }
    let version = read_u16(&bytes[8..10]);
    if version != ROW_PAGE_DIR_FORMAT_VERSION {
        return Err(RowPageDirCodecError::UnsupportedVersion {
            found: version,
            supported: ROW_PAGE_DIR_FORMAT_VERSION,
        });
    }
    let kind = bytes[10];
    if bytes[11] != 0 {
        return Err(RowPageDirCodecError::Corrupt(
            "non-zero reserved byte in row-page directory block header",
        ));
    }
    let entry_count = read_u32(&bytes[12..16]) as usize;
    let payload_len = read_u32(&bytes[16..20]) as usize;
    if entry_count == 0 {
        return Err(RowPageDirCodecError::Corrupt(
            "row-page directory block has zero entries",
        ));
    }
    let body_end = ROW_PAGE_DIR_HEADER_BYTES
        .checked_add(payload_len)
        .ok_or(RowPageDirCodecError::Corrupt("block body length overflow"))?;
    let expected_len = body_end
        .checked_add(ROW_PAGE_DIR_TRAILER_BYTES)
        .ok_or(RowPageDirCodecError::Corrupt("block total length overflow"))?;
    if bytes.len() != expected_len {
        return Err(RowPageDirCodecError::Corrupt(
            "row-page directory block size does not match header payload length",
        ));
    }
    let trailer = &bytes[body_end..];
    if verify_digest {
        let digest = integrity_digest(&bytes[..body_end]);
        let stored_crc = read_u32(&trailer[0..4]);
        let stored_sha = &trailer[4..4 + SHA256_BYTES];
        if digest.crc32c.get() != stored_crc || digest.sha256.as_bytes() != stored_sha {
            return Err(RowPageDirCodecError::Corrupt(
                "row-page directory block checksum mismatch",
            ));
        }
    }

    let mut cursor = &bytes[ROW_PAGE_DIR_HEADER_BYTES..body_end];
    let block = match kind {
        ROW_PAGE_DIR_LEAF_KIND => {
            let mut entries = Vec::with_capacity(entry_count.min(1024));
            for _ in 0..entry_count {
                let (mut entry, lower, upper) = take_leaf_entry(&mut cursor)?;
                entry.lower_bound = lower.to_vec();
                entry.upper_bound = upper.to_vec();
                entries.push(entry);
            }
            RowPageDirBlock::Leaf(entries)
        }
        ROW_PAGE_DIR_INTERIOR_KIND => {
            let mut entries = Vec::with_capacity(entry_count.min(1024));
            for _ in 0..entry_count {
                let (mut entry, lower, upper) = take_interior_entry(&mut cursor)?;
                entry.first_lower_bound = lower.to_vec();
                entry.last_upper_bound = upper.to_vec();
                entries.push(entry);
            }
            RowPageDirBlock::Interior(entries)
        }
        _ => {
            return Err(RowPageDirCodecError::Corrupt(
                "unknown row-page directory block kind",
            ));
        }
    };
    if !cursor.is_empty() {
        return Err(RowPageDirCodecError::Corrupt(
            "trailing bytes inside row-page directory block payload",
        ));
    }
    validate_block(&block)?;
    Ok(block)
}

/// The one entry of a block that a key lookup follows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowPageDirSelection {
    /// A leaf entry and its position in the block.
    Leaf {
        index: u64,
        entry: RowPageDirLeafEntry,
    },
    /// A child block and the number of pages in the siblings before it.
    Child {
        pages_before: u64,
        child: RowPageDirBlockRef,
    },
}

/// Selects the first entry whose upper bound is not below `key`, or the last
/// entry when `key` is beyond the block. Only the selected entry is copied out.
///
/// Like [`decode_previously_verified_block`], this is only for bytes that
/// already passed [`decode_verified_block`]: it neither hashes the block nor
/// checks the ordering of its entries.
pub fn select_in_previously_verified_block(
    bytes: &[u8],
    key: &[u8],
) -> Result<RowPageDirSelection, RowPageDirCodecError> {
    let (entry_count, mut cursor) = previously_verified_entries(bytes)?;
    let empty = RowPageDirCodecError::Corrupt("row-page directory block has zero entries");
    match bytes[10] {
        ROW_PAGE_DIR_LEAF_KIND => {
            for index in 0..entry_count {
                let (mut entry, lower, upper) = take_leaf_entry(&mut cursor)?;
                if upper >= key || index + 1 == entry_count {
                    entry.lower_bound = lower.to_vec();
                    entry.upper_bound = upper.to_vec();
                    return Ok(RowPageDirSelection::Leaf {
                        index: u64::from(index),
                        entry,
                    });
                }
            }
            Err(empty)
        }
        ROW_PAGE_DIR_INTERIOR_KIND => {
            let mut pages_before = 0_u64;
            for index in 0..entry_count {
                let (entry, _, upper) = take_interior_entry(&mut cursor)?;
                if upper >= key || index + 1 == entry_count {
                    return Ok(RowPageDirSelection::Child {
                        pages_before,
                        child: entry.child,
                    });
                }
                pages_before = pages_before.saturating_add(entry.subtree_page_count);
            }
            Err(empty)
        }
        _ => Err(RowPageDirCodecError::Corrupt(
            "unknown row-page directory block kind",
        )),
    }
}

/// Selects the entry that holds the page at `ordinal`, counted from the start of
/// the block, or `None` when the block has fewer pages. A [`RowPageDirSelection::Child`]
/// result leaves `ordinal - pages_before` to look up in the child.
///
/// Only for bytes that already passed [`decode_verified_block`].
pub fn select_ordinal_in_previously_verified_block(
    bytes: &[u8],
    ordinal: u64,
) -> Result<Option<RowPageDirSelection>, RowPageDirCodecError> {
    let (entry_count, mut cursor) = previously_verified_entries(bytes)?;
    match bytes[10] {
        ROW_PAGE_DIR_LEAF_KIND => {
            for index in 0..entry_count {
                let (mut entry, lower, upper) = take_leaf_entry(&mut cursor)?;
                if u64::from(index) == ordinal {
                    entry.lower_bound = lower.to_vec();
                    entry.upper_bound = upper.to_vec();
                    return Ok(Some(RowPageDirSelection::Leaf {
                        index: ordinal,
                        entry,
                    }));
                }
            }
            Ok(None)
        }
        ROW_PAGE_DIR_INTERIOR_KIND => {
            let mut pages_before = 0_u64;
            for _ in 0..entry_count {
                let (entry, _, _) = take_interior_entry(&mut cursor)?;
                let pages_through = pages_before.saturating_add(entry.subtree_page_count);
                if ordinal < pages_through {
                    return Ok(Some(RowPageDirSelection::Child {
                        pages_before,
                        child: entry.child,
                    }));
                }
                pages_before = pages_through;
            }
            Ok(None)
        }
        _ => Err(RowPageDirCodecError::Corrupt(
            "unknown row-page directory block kind",
        )),
    }
}

/// The entry count and entry bytes of a block whose digest was already checked.
fn previously_verified_entries(bytes: &[u8]) -> Result<(u32, &[u8]), RowPageDirCodecError> {
    let body_end = bytes
        .len()
        .checked_sub(ROW_PAGE_DIR_TRAILER_BYTES)
        .filter(|end| *end >= ROW_PAGE_DIR_HEADER_BYTES)
        .ok_or(RowPageDirCodecError::Corrupt(
            "row-page directory block is shorter than header and trailer",
        ))?;
    Ok((
        read_u32(&bytes[12..16]),
        &bytes[ROW_PAGE_DIR_HEADER_BYTES..body_end],
    ))
}

fn validate_block(block: &RowPageDirBlock) -> Result<(), RowPageDirCodecError> {
    match block {
        RowPageDirBlock::Leaf(entries) => {
            if entries.is_empty() {
                return Err(RowPageDirCodecError::Corrupt(
                    "leaf directory block cannot be empty",
                ));
            }
            let mut prev_upper: Option<&[u8]> = None;
            for entry in entries {
                if entry.logical_page_id == 0
                    || entry.physical_generation == 0
                    || entry.source_commit_epoch == 0
                    || entry.row_count == 0
                    || entry.encoded_len == 0
                    || entry.lower_bound.is_empty()
                    || entry.upper_bound.is_empty()
                    || entry.lower_bound > entry.upper_bound
                {
                    return Err(RowPageDirCodecError::Corrupt(
                        "invalid row-page directory leaf entry",
                    ));
                }
                if let Some(prev) = prev_upper
                    && prev >= entry.lower_bound.as_slice()
                {
                    return Err(RowPageDirCodecError::Corrupt(
                        "row-page directory leaf bounds are not strictly ordered",
                    ));
                }
                prev_upper = Some(&entry.upper_bound);
            }
        }
        RowPageDirBlock::Interior(entries) => {
            if entries.is_empty() {
                return Err(RowPageDirCodecError::Corrupt(
                    "interior directory block cannot be empty",
                ));
            }
            let mut prev_upper: Option<&[u8]> = None;
            for entry in entries {
                if entry.child.generation == 0
                    || entry.child.len == 0
                    || entry.child.len as usize > MAX_ROW_PAGE_DIR_BLOCK_BYTES
                    || entry.subtree_page_count == 0
                    || entry.subtree_row_count == 0
                    || entry.first_lower_bound.is_empty()
                    || entry.last_upper_bound.is_empty()
                    || entry.first_lower_bound > entry.last_upper_bound
                {
                    return Err(RowPageDirCodecError::Corrupt(
                        "invalid row-page directory interior entry",
                    ));
                }
                if let Some(prev) = prev_upper
                    && prev >= entry.first_lower_bound.as_slice()
                {
                    return Err(RowPageDirCodecError::Corrupt(
                        "row-page directory interior bounds are not strictly ordered",
                    ));
                }
                prev_upper = Some(&entry.last_upper_bound);
            }
        }
    }
    Ok(())
}

fn encode_bytes(bytes: &[u8], out: &mut Vec<u8>) -> Result<(), RowPageDirCodecError> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| RowPageDirCodecError::Corrupt("bound length exceeds u32"))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn take_bytes<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8], RowPageDirCodecError> {
    if cursor.len() < 4 {
        return Err(RowPageDirCodecError::Corrupt("truncated bound length"));
    }
    let len = read_u32(&cursor[..4]) as usize;
    let rest = &cursor[4..];
    if rest.len() < len {
        return Err(RowPageDirCodecError::Corrupt("truncated bound bytes"));
    }
    let (bound, rest) = rest.split_at(len);
    *cursor = rest;
    Ok(bound)
}

/// An entry without its bounds, followed by the borrowed lower and upper bound.
type Taken<'a, T> = (T, &'a [u8], &'a [u8]);

fn take_leaf_entry<'a>(
    cursor: &mut &'a [u8],
) -> Result<Taken<'a, RowPageDirLeafEntry>, RowPageDirCodecError> {
    if cursor.len() < ROW_PAGE_DIR_LEAF_FIXED_BYTES {
        return Err(RowPageDirCodecError::Corrupt("truncated leaf entry"));
    }
    let entry = RowPageDirLeafEntry {
        logical_page_id: read_u64(&cursor[0..8]),
        physical_generation: read_u64(&cursor[8..16]),
        physical_offset: read_u64(&cursor[16..24]),
        source_commit_epoch: read_u64(&cursor[24..32]),
        row_count: read_u32(&cursor[32..36]),
        encoded_len: read_u32(&cursor[36..40]),
        page_crc32c: read_u32(&cursor[40..44]),
        page_sha256: Sha256Digest::from_bytes(
            cursor[44..76]
                .try_into()
                .map_err(|_| RowPageDirCodecError::Corrupt("invalid page sha256"))?,
        ),
        lower_bound: Vec::new(),
        upper_bound: Vec::new(),
    };
    *cursor = &cursor[ROW_PAGE_DIR_LEAF_FIXED_BYTES..];
    let lower = take_bytes(cursor)?;
    let upper = take_bytes(cursor)?;
    Ok((entry, lower, upper))
}

fn take_interior_entry<'a>(
    cursor: &mut &'a [u8],
) -> Result<Taken<'a, RowPageDirInteriorEntry>, RowPageDirCodecError> {
    if cursor.len() < ROW_PAGE_DIR_INTERIOR_FIXED_BYTES {
        return Err(RowPageDirCodecError::Corrupt("truncated interior entry"));
    }
    let child = RowPageDirBlockRef::decode(&cursor[..ROW_PAGE_DIR_BLOCK_REF_BYTES])?;
    let rest = &cursor[ROW_PAGE_DIR_BLOCK_REF_BYTES..];
    let entry = RowPageDirInteriorEntry {
        child,
        subtree_page_count: read_u64(&rest[0..8]),
        subtree_row_count: read_u64(&rest[8..16]),
        first_lower_bound: Vec::new(),
        last_upper_bound: Vec::new(),
    };
    *cursor = &cursor[ROW_PAGE_DIR_INTERIOR_FIXED_BYTES..];
    let lower = take_bytes(cursor)?;
    let upper = take_bytes(cursor)?;
    Ok((entry, lower, upper))
}

fn read_u16(bytes: &[u8]) -> u16 {
    u16::from_le_bytes([bytes[0], bytes[1]])
}

fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

fn read_u64(bytes: &[u8]) -> u64 {
    u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_leaf(id: u64, lo: &[u8], hi: &[u8]) -> RowPageDirLeafEntry {
        RowPageDirLeafEntry {
            logical_page_id: id,
            physical_generation: 1,
            physical_offset: id * 1024,
            source_commit_epoch: 7,
            row_count: 10,
            encoded_len: 512,
            page_crc32c: 42,
            page_sha256: Sha256Digest::from_bytes([id as u8; SHA256_BYTES]),
            lower_bound: lo.to_vec(),
            upper_bound: hi.to_vec(),
        }
    }

    #[test]
    fn leaf_and_interior_round_trip_and_reject_tampering() {
        let leaf =
            RowPageDirBlock::Leaf(vec![sample_leaf(1, b"a", b"c"), sample_leaf(2, b"d", b"f")]);
        let (encoded, crc, sha) = encode_block(&leaf).expect("encode leaf");
        let block_ref = RowPageDirBlockRef {
            generation: 3,
            offset: 0,
            len: encoded.len() as u32,
            crc32c: crc,
            sha256: sha,
        };
        assert_eq!(decode_verified_block(&encoded, block_ref).unwrap(), leaf);

        let mut tampered = encoded.clone();
        tampered[25] ^= 1;
        assert!(matches!(
            decode_verified_block(&tampered, block_ref),
            Err(RowPageDirCodecError::Corrupt(_))
        ));

        let mut bad_version = encoded.clone();
        bad_version[8..10].copy_from_slice(&99_u16.to_le_bytes());
        assert!(matches!(
            decode_block(&bad_version),
            Err(RowPageDirCodecError::UnsupportedVersion { found: 99, .. })
        ));

        let interior = RowPageDirBlock::Interior(vec![
            RowPageDirInteriorEntry {
                child: block_ref,
                subtree_page_count: 2,
                subtree_row_count: 20,
                first_lower_bound: b"a".to_vec(),
                last_upper_bound: b"f".to_vec(),
            },
            RowPageDirInteriorEntry {
                child: RowPageDirBlockRef {
                    offset: 128,
                    ..block_ref
                },
                subtree_page_count: 3,
                subtree_row_count: 30,
                first_lower_bound: b"g".to_vec(),
                last_upper_bound: b"z".to_vec(),
            },
        ]);
        let (int_bytes, int_crc, int_sha) = encode_block(&interior).expect("encode interior");
        let int_ref = RowPageDirBlockRef {
            generation: 4,
            offset: 64,
            len: int_bytes.len() as u32,
            crc32c: int_crc,
            sha256: int_sha,
        };
        assert_eq!(
            decode_verified_block(&int_bytes, int_ref).unwrap(),
            interior
        );
    }

    #[test]
    fn rejects_empty_and_overlapping_bounds() {
        assert!(matches!(
            encode_block(&RowPageDirBlock::Leaf(vec![])),
            Err(RowPageDirCodecError::Corrupt(_))
        ));
        assert!(matches!(
            encode_block(&RowPageDirBlock::Leaf(vec![
                sample_leaf(1, b"a", b"d"),
                sample_leaf(2, b"d", b"f"),
            ])),
            Err(RowPageDirCodecError::Corrupt(_))
        ));
        assert!(matches!(
            encode_block(&RowPageDirBlock::Leaf(vec![sample_leaf(1, b"z", b"a")])),
            Err(RowPageDirCodecError::Corrupt(_))
        ));
    }

    #[test]
    fn selection_matches_a_search_over_the_decoded_block() {
        let bounds: [(&[u8], &[u8]); 4] = [(b"b", b"d"), (b"f", b"f"), (b"h", b"k"), (b"m", b"p")];
        let leaves = bounds
            .iter()
            .zip(1..)
            .map(|((lower, upper), id)| sample_leaf(id, lower, upper))
            .collect::<Vec<_>>();
        let leaf = RowPageDirBlock::Leaf(leaves.clone());
        let (leaf_bytes, crc32c, sha256) = encode_block(&leaf).unwrap();
        let children = bounds
            .iter()
            .zip(1..)
            .map(|((lower, upper), id)| RowPageDirInteriorEntry {
                child: RowPageDirBlockRef {
                    generation: 1,
                    offset: id * 128,
                    len: leaf_bytes.len() as u32,
                    crc32c,
                    sha256,
                },
                subtree_page_count: id,
                subtree_row_count: id * 10,
                first_lower_bound: lower.to_vec(),
                last_upper_bound: upper.to_vec(),
            })
            .collect::<Vec<_>>();
        let (interior_bytes, ..) =
            encode_block(&RowPageDirBlock::Interior(children.clone())).unwrap();

        let letters = b"abcdefghijklmnopqrstuvwxyz";
        for key in std::iter::once(&letters[..0]).chain(letters.chunks(1)) {
            let index = bounds
                .partition_point(|(_, upper)| *upper < key)
                .min(bounds.len() - 1);
            assert_eq!(
                select_in_previously_verified_block(&leaf_bytes, key).unwrap(),
                RowPageDirSelection::Leaf {
                    index: index as u64,
                    entry: leaves[index].clone(),
                },
                "leaf key {key:?}"
            );
            assert_eq!(
                select_in_previously_verified_block(&interior_bytes, key).unwrap(),
                RowPageDirSelection::Child {
                    pages_before: children[..index]
                        .iter()
                        .map(|child| child.subtree_page_count)
                        .sum(),
                    child: children[index].child,
                },
                "interior key {key:?}"
            );
        }

        for ordinal in 0..4_u64 {
            assert_eq!(
                select_ordinal_in_previously_verified_block(&leaf_bytes, ordinal).unwrap(),
                Some(RowPageDirSelection::Leaf {
                    index: ordinal,
                    entry: leaves[ordinal as usize].clone(),
                })
            );
        }
        // The children hold 1, 2, 3 and 4 pages.
        for (ordinal, index) in (0..10_u64).zip([0, 1, 1, 2, 2, 2, 3, 3, 3, 3]) {
            assert_eq!(
                select_ordinal_in_previously_verified_block(&interior_bytes, ordinal).unwrap(),
                Some(RowPageDirSelection::Child {
                    pages_before: children[..index]
                        .iter()
                        .map(|child| child.subtree_page_count)
                        .sum(),
                    child: children[index].child,
                }),
                "ordinal {ordinal}"
            );
        }
        assert_eq!(
            select_ordinal_in_previously_verified_block(&leaf_bytes, 4).unwrap(),
            None
        );
        assert_eq!(
            select_ordinal_in_previously_verified_block(&interior_bytes, 10).unwrap(),
            None
        );
    }
}
