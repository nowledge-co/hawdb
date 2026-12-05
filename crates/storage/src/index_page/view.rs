// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Zero-copy borrowed views over verified [`ImmutableIndexPage`] slots (#2201).

use super::{
    decode_bytes, decode_identity, decode_page_id, ensure_entry_count, page_id, read_u16, read_u32,
    read_u64, required, set_once, validate_entry_count, validate_max_entry_count, ErrorClass,
    ImmutableIndexPage, ImmutableIndexPageBody, ImmutableIndexPageError, ImmutableIndexPageLimits,
    IndexInteriorEntry, IndexInteriorPage, IndexLeafEntry, IndexLeafPage, IndexLeafPosting,
    IndexPageId, IndexPageKind, IndexPostingPage, IndexRootPage, IndexRowId, FIELD_HEADER_BYTES,
    INTERIOR_ENTRY_FIELD, LEAF_ENTRY_FIELD, PAGE_HEADER_BYTES, PAGE_MAGIC, PAGE_VERSION,
    POSTING_ENTRY_FIELD, POSTING_NEXT_FIELD, ROOT_CHILD_FIELD, ROOT_HEIGHT_FIELD,
    ROOT_IDENTITY_FIELD, ROOT_SCHEMA_DIGEST_FIELD,
};
use crate::cache::SegmentBytes;
use hawdb_integrity::{IntegrityHasher, Sha256Digest, SHA256_BYTES};
use std::sync::Arc;

/// Pre-validated compact directory for one fixed-slot immutable index page.
///
/// Stores only entry byte spans `(offset, len)` relative to the slot buffer,
/// pre-parsed fixed metadata, and exact observed size maxima so subsequent
/// verified cache hits can validate any caller's `ImmutableIndexPageLimits` in
/// O(1) and binary-search directly on borrowed `SegmentBytes` without
/// per-entry heap allocations or redundant full-page re-validation.
#[derive(Debug, Clone)]
pub(crate) struct IndexPageDirectory {
    pub(crate) generation: u64,
    pub(crate) source_commit_epoch: u64,
    pub(crate) page_id: IndexPageId,
    kind: IndexPageKind,
    entry_count: usize,
    pub(crate) page_crc32c: u32,
    pub(crate) page_sha256: [u8; SHA256_BYTES],
    /// `(byte_offset, byte_len)` of each entry's TLV value slice inside the slot.
    entries: Box<[(u32, u32)]>,
    root: Option<IndexRootPage>,
    posting_next: Option<IndexPageId>,
    max_key_len: u32,
    max_row_id_len: u32,
    max_inline_postings: u32,
    max_identity_len: u32,
}

impl IndexPageDirectory {
    /// Approximate heap footprint for bounded directory cache accounting.
    pub(crate) fn approx_bytes(&self) -> usize {
        let root_bytes = self.root.as_ref().map_or(0, |root| {
            root.identity.namespace.capacity() + root.identity.name.capacity()
        });
        std::mem::size_of::<Self>()
            .saturating_add(
                self.entries
                    .len()
                    .saturating_mul(std::mem::size_of::<(u32, u32)>()),
            )
            .saturating_add(root_bytes)
    }

    /// Reads the integrity digest stored in the fixed page header without
    /// scanning the slot body. Returns `None` if the slot is smaller than the header.
    pub(crate) fn header_digest(slot: &[u8]) -> Option<(u32, [u8; SHA256_BYTES])> {
        if slot.len() < PAGE_HEADER_BYTES {
            return None;
        }
        let crc = read_u32(&slot[48..52]);
        let sha256: [u8; SHA256_BYTES] = slot[52..52 + SHA256_BYTES]
            .try_into()
            .expect("header SHA-256 slice has fixed length");
        Some((crc, sha256))
    }

    /// Verifies in O(1) that this pre-validated directory satisfies a caller's
    /// `ImmutableIndexPageLimits` and exact slot byte size.
    pub(crate) fn check_limits(
        &self,
        slot_len: usize,
        limits: ImmutableIndexPageLimits,
    ) -> Result<(), ImmutableIndexPageError> {
        if slot_len != limits.max_page_bytes.get() {
            return Err(ImmutableIndexPageError::Corrupt(format!(
                "index page slot has {slot_len} bytes, expected {}",
                limits.max_page_bytes
            )));
        }
        if self.entry_count > limits.max_entries.get() {
            return Err(ImmutableIndexPageError::Admission(format!(
                "page declares {} entries, exceeding limit {}",
                self.entry_count, limits.max_entries
            )));
        }
        if self.max_key_len as usize > limits.max_key_bytes.get() {
            return Err(ImmutableIndexPageError::Admission(format!(
                "key contains {} bytes, exceeding limit {}",
                self.max_key_len, limits.max_key_bytes
            )));
        }
        if self.max_row_id_len as usize > limits.max_row_id_bytes.get() {
            return Err(ImmutableIndexPageError::Admission(format!(
                "row id contains {} bytes, exceeding limit {}",
                self.max_row_id_len, limits.max_row_id_bytes
            )));
        }
        if self.max_inline_postings as usize > limits.max_inline_postings.get() {
            return Err(ImmutableIndexPageError::Admission(format!(
                "inline posting declares {} rows, exceeding limit {}",
                self.max_inline_postings, limits.max_inline_postings
            )));
        }
        if self.max_identity_len as usize > limits.max_identity_bytes.get() {
            return Err(ImmutableIndexPageError::Admission(format!(
                "index identity contains {} bytes, exceeding limit {}",
                self.max_identity_len, limits.max_identity_bytes
            )));
        }
        Ok(())
    }

    /// Validates a fixed-size index page slot and builds its compact directory
    /// without per-entry heap allocations.
    ///
    /// When `page_integrity_verified` is `false` (disk read or unverified cache
    /// entry), performs full fail-closed verification: trailing zero-padding
    /// scan, CRC32C/SHA-256 digest check, TLV framing, strict key/child/row-id
    /// ordering, and limit enforcement.
    ///
    /// When `page_integrity_verified` is `true` (slot inserted through
    /// `SegmentCache::insert_page_verified_prehashed`), skips the redundant
    /// trailing-zero scan and cryptographic hash while still validating limits
    /// and constructing the offset directory.
    pub(crate) fn open_slot(
        slot: &[u8],
        limits: ImmutableIndexPageLimits,
        page_integrity_verified: bool,
    ) -> Result<Self, ImmutableIndexPageError> {
        if slot.len() != limits.max_page_bytes.get() {
            return Err(ImmutableIndexPageError::Corrupt(format!(
                "index page slot has {} bytes, expected {}",
                slot.len(),
                limits.max_page_bytes
            )));
        }
        if slot.len() < PAGE_HEADER_BYTES {
            return Err(ImmutableIndexPageError::Corrupt(
                "index page slot is smaller than its header".to_string(),
            ));
        }
        let payload_len = usize::try_from(read_u64(&slot[40..48])).map_err(|_| {
            ImmutableIndexPageError::Corrupt("payload length overflows usize".to_string())
        })?;
        let encoded_len = PAGE_HEADER_BYTES
            .checked_add(payload_len)
            .ok_or_else(|| ImmutableIndexPageError::Corrupt("page length overflow".to_string()))?;
        if encoded_len > slot.len() {
            return Err(ImmutableIndexPageError::Corrupt(
                "page payload exceeds its fixed slot".to_string(),
            ));
        }
        if !page_integrity_verified && slot[encoded_len..].iter().any(|byte| *byte != 0) {
            return Err(ImmutableIndexPageError::Corrupt(
                "index page slot contains non-zero trailing bytes".to_string(),
            ));
        }
        let encoded = &slot[..encoded_len];
        if &encoded[..8] != PAGE_MAGIC {
            return Err(ImmutableIndexPageError::Corrupt(
                "invalid page header".to_string(),
            ));
        }
        let version = read_u16(&encoded[8..10]);
        let kind = IndexPageKind::from_tag(encoded[10])?;
        let flags = encoded[11];
        if version != PAGE_VERSION || flags != 0 {
            return Err(ImmutableIndexPageError::Corrupt(format!(
                "unsupported page version {version} or flags {flags}"
            )));
        }
        let generation = read_u64(&encoded[12..20]);
        let source_commit_epoch = read_u64(&encoded[20..28]);
        let page_id = page_id(read_u64(&encoded[28..36]), "page id")?;
        let entry_count = read_u32(&encoded[36..40]) as usize;
        if entry_count > limits.max_entries.get() {
            return Err(ImmutableIndexPageError::Admission(format!(
                "page declares {entry_count} entries, exceeding limit {}",
                limits.max_entries
            )));
        }
        let page_crc32c = read_u32(&encoded[48..52]);
        let page_sha256: [u8; SHA256_BYTES] = encoded[52..52 + SHA256_BYTES]
            .try_into()
            .expect("header SHA-256 slice has fixed length");
        let payload = &encoded[PAGE_HEADER_BYTES..];
        if !page_integrity_verified {
            #[cfg(test)]
            crate::cache::record_page_integrity_check();
            let mut hasher = IntegrityHasher::new();
            hasher.update(&encoded[..48]);
            hasher.update(payload);
            let digest = hasher.finish();
            if digest.crc32c.get() != page_crc32c || digest.sha256.as_bytes() != &page_sha256 {
                return Err(ImmutableIndexPageError::Corrupt(
                    "page payload checksum mismatch".to_string(),
                ));
            }
        }
        if generation == 0 {
            return Err(ImmutableIndexPageError::Corrupt(
                "manifest generation must be non-zero".to_string(),
            ));
        }

        let header = ParsedPageHeader {
            generation,
            source_commit_epoch,
            page_id,
            entry_count,
            page_crc32c,
            page_sha256,
        };
        let validate_order = !page_integrity_verified;
        match kind {
            IndexPageKind::Root => build_root_directory(payload, header, limits),
            IndexPageKind::Interior => {
                build_interior_directory(payload, header, limits, validate_order)
            }
            IndexPageKind::Leaf => build_leaf_directory(payload, header, limits, validate_order),
            IndexPageKind::Posting => {
                build_posting_directory(payload, header, limits, validate_order)
            }
        }
    }
}

/// Owned handle to a verified fixed-slot index page backed by `SegmentBytes`
/// and its pre-validated [`IndexPageDirectory`].
#[derive(Debug, Clone)]
pub(crate) struct VerifiedIndexPage {
    bytes: SegmentBytes,
    directory: Arc<IndexPageDirectory>,
}

impl VerifiedIndexPage {
    pub(crate) fn new(bytes: SegmentBytes, directory: Arc<IndexPageDirectory>) -> Self {
        Self { bytes, directory }
    }

    pub(crate) fn view(&self) -> IndexPageView<'_> {
        IndexPageView {
            bytes: &self.bytes,
            directory: &self.directory,
        }
    }

    pub(crate) fn root(&self) -> Option<&IndexRootPage> {
        self.directory.root.as_ref()
    }

    /// Borrows the last separator/key on an interior or leaf page in O(1)
    /// without decoding the page.
    pub(crate) fn last_upper_bound(&self) -> Option<&[u8]> {
        match self.view().body() {
            IndexPageViewBody::Interior(interior) => {
                let len = interior.len();
                len.checked_sub(1).map(|last| interior.upper_bound_at(last))
            }
            IndexPageViewBody::Leaf(leaf) => {
                let len = leaf.len();
                len.checked_sub(1).map(|last| leaf.key_at(last))
            }
            IndexPageViewBody::Root(_) | IndexPageViewBody::Posting(_) => None,
        }
    }

    /// Materializes an owned [`ImmutableIndexPage`] for callers requiring owned
    /// page structures (e.g. `RelationalIndexShadowReader::read_page`).
    pub(crate) fn to_owned_page(&self) -> ImmutableIndexPage {
        let view = self.view();
        let body = match view.body() {
            IndexPageViewBody::Root(root) => ImmutableIndexPageBody::Root(root.clone()),
            IndexPageViewBody::Interior(interior) => {
                let mut entries = Vec::with_capacity(interior.len());
                for ordinal in 0..interior.len() {
                    let (upper_bound, child) = interior.entry_at(ordinal);
                    entries.push(IndexInteriorEntry {
                        upper_bound: upper_bound.to_vec(),
                        child,
                    });
                }
                ImmutableIndexPageBody::Interior(IndexInteriorPage { entries })
            }
            IndexPageViewBody::Leaf(leaf) => {
                let mut entries = Vec::with_capacity(leaf.len());
                for ordinal in 0..leaf.len() {
                    let entry = leaf.entry_at(ordinal);
                    entries.push(IndexLeafEntry {
                        key: entry.key.to_vec(),
                        posting: entry.posting.to_owned_posting(),
                    });
                }
                ImmutableIndexPageBody::Leaf(IndexLeafPage { entries })
            }
            IndexPageViewBody::Posting(posting) => {
                let mut row_ids = Vec::with_capacity(posting.len());
                for ordinal in 0..posting.len() {
                    row_ids.push(IndexRowId::new(posting.row_id_at(ordinal).to_vec()));
                }
                ImmutableIndexPageBody::Posting(IndexPostingPage {
                    next: posting.next(),
                    row_ids,
                })
            }
        };
        ImmutableIndexPage {
            generation: self.directory.generation,
            source_commit_epoch: self.directory.source_commit_epoch,
            page_id: self.directory.page_id,
            body,
        }
    }
}

/// Borrowed zero-copy view of one verified immutable index page.
#[derive(Debug, Clone, Copy)]
pub(crate) struct IndexPageView<'a> {
    bytes: &'a [u8],
    directory: &'a IndexPageDirectory,
}

impl<'a> IndexPageView<'a> {
    pub(crate) fn body(self) -> IndexPageViewBody<'a> {
        match self.directory.kind {
            IndexPageKind::Root => IndexPageViewBody::Root(
                self.directory
                    .root
                    .as_ref()
                    .expect("root directory always carries root summary"),
            ),
            IndexPageKind::Interior => IndexPageViewBody::Interior(IndexInteriorView {
                bytes: self.bytes,
                entries: &self.directory.entries,
            }),
            IndexPageKind::Leaf => IndexPageViewBody::Leaf(IndexLeafView {
                bytes: self.bytes,
                entries: &self.directory.entries,
            }),
            IndexPageKind::Posting => IndexPageViewBody::Posting(IndexPostingView {
                bytes: self.bytes,
                entries: &self.directory.entries,
                next: self.directory.posting_next,
            }),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum IndexPageViewBody<'a> {
    Root(&'a IndexRootPage),
    Interior(IndexInteriorView<'a>),
    Leaf(IndexLeafView<'a>),
    Posting(IndexPostingView<'a>),
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct IndexInteriorView<'a> {
    bytes: &'a [u8],
    entries: &'a [(u32, u32)],
}

impl<'a> IndexInteriorView<'a> {
    pub(crate) fn len(self) -> usize {
        self.entries.len()
    }

    pub(crate) fn upper_bound_at(self, ordinal: usize) -> &'a [u8] {
        let (start, len) = self.entries[ordinal];
        let entry = &self.bytes[start as usize..start as usize + len as usize];
        let key_len = read_u32(&entry[..4]) as usize;
        &entry[4..4 + key_len]
    }

    pub(crate) fn entry_at(self, ordinal: usize) -> (&'a [u8], IndexPageId) {
        let (start, len) = self.entries[ordinal];
        let entry = &self.bytes[start as usize..start as usize + len as usize];
        let key_len = read_u32(&entry[..4]) as usize;
        let upper_bound = &entry[4..4 + key_len];
        let child = IndexPageId::new(
            std::num::NonZeroU64::new(read_u64(&entry[4 + key_len..4 + key_len + 8]))
                .expect("validated interior child page id is non-zero"),
        );
        (upper_bound, child)
    }

    pub(crate) fn partition_point<F>(self, mut pred: F) -> usize
    where
        F: FnMut(&'a [u8]) -> bool,
    {
        self.entries.partition_point(|&(start, len)| {
            let entry = &self.bytes[start as usize..start as usize + len as usize];
            let key_len = read_u32(&entry[..4]) as usize;
            pred(&entry[4..4 + key_len])
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct IndexLeafView<'a> {
    bytes: &'a [u8],
    entries: &'a [(u32, u32)],
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct IndexLeafEntryView<'a> {
    pub(crate) key: &'a [u8],
    pub(crate) posting: IndexLeafPostingView<'a>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum IndexLeafPostingView<'a> {
    Inline { count: usize, data: &'a [u8] },
    Page { first: IndexPageId, total_rows: u64 },
}

impl<'a> IndexLeafPostingView<'a> {
    pub(crate) fn row_count(self) -> u64 {
        match self {
            Self::Inline { count, .. } => count as u64,
            Self::Page { total_rows, .. } => total_rows,
        }
    }

    pub(crate) fn to_owned_posting(self) -> IndexLeafPosting {
        match self {
            Self::Inline { count, data } => {
                let mut row_ids = Vec::with_capacity(count);
                let mut offset = 0usize;
                for _ in 0..count {
                    let len = read_u32(&data[offset..offset + 4]) as usize;
                    offset += 4;
                    row_ids.push(IndexRowId::new(data[offset..offset + len].to_vec()));
                    offset += len;
                }
                IndexLeafPosting::Inline(row_ids)
            }
            Self::Page { first, total_rows } => IndexLeafPosting::Page { first, total_rows },
        }
    }
}

pub(crate) struct InlineRowIdIter<'a> {
    remaining: usize,
    data: &'a [u8],
    offset: usize,
}

impl<'a> InlineRowIdIter<'a> {
    pub(crate) fn new(count: usize, data: &'a [u8]) -> Self {
        Self {
            remaining: count,
            data,
            offset: 0,
        }
    }
}

impl<'a> Iterator for InlineRowIdIter<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        let len = read_u32(&self.data[self.offset..self.offset + 4]) as usize;
        let start = self.offset + 4;
        let end = start + len;
        self.offset = end;
        Some(&self.data[start..end])
    }
}

impl<'a> IndexLeafView<'a> {
    pub(crate) fn len(self) -> usize {
        self.entries.len()
    }

    pub(crate) fn key_at(self, ordinal: usize) -> &'a [u8] {
        let (start, len) = self.entries[ordinal];
        let entry = &self.bytes[start as usize..start as usize + len as usize];
        let key_len = read_u32(&entry[..4]) as usize;
        &entry[4..4 + key_len]
    }

    pub(crate) fn entry_at(self, ordinal: usize) -> IndexLeafEntryView<'a> {
        let (start, len) = self.entries[ordinal];
        let entry = &self.bytes[start as usize..start as usize + len as usize];
        let key_len = read_u32(&entry[..4]) as usize;
        let key = &entry[4..4 + key_len];
        let mut offset = 4 + key_len;
        let posting_kind = entry[offset];
        offset += 1;
        let posting = match posting_kind {
            0 => {
                let count = read_u32(&entry[offset..offset + 4]) as usize;
                IndexLeafPostingView::Inline {
                    count,
                    data: &entry[offset + 4..],
                }
            }
            1 => {
                let first = IndexPageId::new(
                    std::num::NonZeroU64::new(read_u64(&entry[offset..offset + 8]))
                        .expect("validated posting page id is non-zero"),
                );
                let total_rows = read_u64(&entry[offset + 8..offset + 16]);
                IndexLeafPostingView::Page { first, total_rows }
            }
            _ => unreachable!("validated leaf entry has posting kind 0 or 1"),
        };
        IndexLeafEntryView { key, posting }
    }

    pub(crate) fn binary_search_key(self, target: &[u8]) -> (Result<usize, usize>, usize) {
        let mut comparisons = 0usize;
        let position = self.entries.binary_search_by(|&(start, len)| {
            comparisons = comparisons.saturating_add(1);
            let entry = &self.bytes[start as usize..start as usize + len as usize];
            let key_len = read_u32(&entry[..4]) as usize;
            entry[4..4 + key_len].cmp(target)
        });
        (position, comparisons)
    }

    pub(crate) fn partition_point<F>(self, mut pred: F) -> usize
    where
        F: FnMut(&'a [u8]) -> bool,
    {
        self.entries.partition_point(|&(start, len)| {
            let entry = &self.bytes[start as usize..start as usize + len as usize];
            let key_len = read_u32(&entry[..4]) as usize;
            pred(&entry[4..4 + key_len])
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct IndexPostingView<'a> {
    bytes: &'a [u8],
    entries: &'a [(u32, u32)],
    next: Option<IndexPageId>,
}

impl<'a> IndexPostingView<'a> {
    pub(crate) fn len(self) -> usize {
        self.entries.len()
    }

    pub(crate) fn next(self) -> Option<IndexPageId> {
        self.next
    }

    pub(crate) fn row_id_at(self, ordinal: usize) -> &'a [u8] {
        let (start, len) = self.entries[ordinal];
        &self.bytes[start as usize..start as usize + len as usize]
    }
}

struct FieldSpans<'a> {
    payload: &'a [u8],
    offset: usize,
}

impl<'a> FieldSpans<'a> {
    const fn new(payload: &'a [u8]) -> Self {
        Self { payload, offset: 0 }
    }
}

impl<'a> Iterator for FieldSpans<'a> {
    type Item = Result<(u16, usize, &'a [u8]), ImmutableIndexPageError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.offset == self.payload.len() {
            return None;
        }
        let header = match self
            .payload
            .get(self.offset..self.offset + FIELD_HEADER_BYTES)
        {
            Some(header) => header,
            None => {
                self.offset = self.payload.len();
                return Some(Err(ImmutableIndexPageError::Corrupt(
                    "truncated page field header".to_string(),
                )));
            }
        };
        let tag = read_u16(&header[..2]);
        let len = read_u32(&header[2..6]) as usize;
        let value_start = self.offset + FIELD_HEADER_BYTES;
        let Some(end) = value_start.checked_add(len) else {
            self.offset = self.payload.len();
            return Some(Err(ImmutableIndexPageError::Corrupt(
                "page field length overflow".to_string(),
            )));
        };
        let Some(bytes) = self.payload.get(value_start..end) else {
            self.offset = self.payload.len();
            return Some(Err(ImmutableIndexPageError::Corrupt(
                "truncated page field payload".to_string(),
            )));
        };
        self.offset = end;
        Some(Ok((tag, PAGE_HEADER_BYTES + value_start, bytes)))
    }
}

#[derive(Clone, Copy)]
struct ParsedPageHeader {
    generation: u64,
    source_commit_epoch: u64,
    page_id: IndexPageId,
    entry_count: usize,
    page_crc32c: u32,
    page_sha256: [u8; SHA256_BYTES],
}

fn build_root_directory(
    payload: &[u8],
    header: ParsedPageHeader,
    limits: ImmutableIndexPageLimits,
) -> Result<IndexPageDirectory, ImmutableIndexPageError> {
    if header.entry_count != 1 {
        return Err(ImmutableIndexPageError::Corrupt(
            "root page must declare one logical entry".to_string(),
        ));
    }
    let mut identity = None;
    let mut schema_digest = None;
    let mut child = None;
    let mut height = None;
    for field in FieldSpans::new(payload) {
        let (tag, _, bytes) = field?;
        match tag {
            ROOT_IDENTITY_FIELD => {
                set_once(&mut identity, decode_identity(bytes, limits)?, "identity")?
            }
            ROOT_SCHEMA_DIGEST_FIELD => {
                if bytes.len() != SHA256_BYTES {
                    return Err(ImmutableIndexPageError::Corrupt(
                        "root schema digest has an invalid length".to_string(),
                    ));
                }
                let digest = Sha256Digest::from_bytes(
                    bytes.try_into().expect("schema digest length was checked"),
                );
                set_once(&mut schema_digest, digest, "schema digest")?;
            }
            ROOT_CHILD_FIELD => {
                set_once(&mut child, decode_page_id(bytes, "root child")?, "child")?
            }
            ROOT_HEIGHT_FIELD => {
                if bytes.len() != 4 {
                    return Err(ImmutableIndexPageError::Corrupt(
                        "root height has an invalid length".to_string(),
                    ));
                }
                set_once(&mut height, read_u32(bytes), "height")?;
            }
            _ => {}
        }
    }
    let root = IndexRootPage {
        identity: required(identity, "identity")?,
        schema_digest: required(schema_digest, "schema digest")?,
        child: required(child, "child")?,
        height: required(height, "height")?,
    };
    let identity_bytes = root
        .identity
        .namespace
        .len()
        .checked_add(root.identity.name.len())
        .ok_or_else(|| ImmutableIndexPageError::Corrupt("index identity size overflow".into()))?;
    if identity_bytes > limits.max_identity_bytes.get() {
        return Err(ImmutableIndexPageError::Corrupt(format!(
            "index identity contains {identity_bytes} bytes, exceeding limit {}",
            limits.max_identity_bytes
        )));
    }
    if root.identity.namespace.is_empty() || root.identity.name.is_empty() {
        return Err(ImmutableIndexPageError::Corrupt(
            "index identity must be non-empty".to_string(),
        ));
    }
    if root.height == 0 {
        return Err(ImmutableIndexPageError::Corrupt(
            "root height must be non-zero".to_string(),
        ));
    }
    if root.child == header.page_id {
        return Err(ImmutableIndexPageError::Corrupt(
            "root page must not reference itself".to_string(),
        ));
    }
    Ok(IndexPageDirectory {
        generation: header.generation,
        source_commit_epoch: header.source_commit_epoch,
        page_id: header.page_id,
        kind: IndexPageKind::Root,
        entry_count: header.entry_count,
        page_crc32c: header.page_crc32c,
        page_sha256: header.page_sha256,
        entries: Box::new([]),
        root: Some(root),
        posting_next: None,
        max_key_len: 0,
        max_row_id_len: 0,
        max_inline_postings: 0,
        max_identity_len: identity_bytes as u32,
    })
}

fn build_interior_directory(
    payload: &[u8],
    header: ParsedPageHeader,
    limits: ImmutableIndexPageLimits,
    validate_order: bool,
) -> Result<IndexPageDirectory, ImmutableIndexPageError> {
    let mut entries = Vec::with_capacity(header.entry_count);
    let mut prev_key: Option<&[u8]> = None;
    let mut prev_child: Option<IndexPageId> = None;
    let mut max_key_len = 0u32;

    for field in FieldSpans::new(payload) {
        let (tag, abs_start, bytes) = field?;
        if tag != INTERIOR_ENTRY_FIELD {
            continue;
        }
        let (upper_bound, offset) =
            decode_bytes(bytes, 0, limits.max_key_bytes.get(), "separator")?;
        let child_bytes = bytes.get(offset..offset + 8).ok_or_else(|| {
            ImmutableIndexPageError::Corrupt("truncated interior child id".to_string())
        })?;
        if offset + 8 != bytes.len() {
            return Err(ImmutableIndexPageError::Corrupt(
                "interior entry contains trailing bytes".to_string(),
            ));
        }
        let child = page_id(read_u64(child_bytes), "interior child")?;
        if validate_order {
            if upper_bound.is_empty() {
                return Err(ImmutableIndexPageError::Corrupt(
                    "index key must not be empty".to_string(),
                ));
            }
            if prev_key.is_some_and(|prev| prev >= upper_bound) {
                return Err(ImmutableIndexPageError::Corrupt(
                    "index keys must be strictly ordered".to_string(),
                ));
            }
            if child == header.page_id || prev_child.is_some_and(|prev| prev >= child) {
                return Err(ImmutableIndexPageError::Corrupt(
                    "interior child page ids must be strictly ordered and non-self-referential"
                        .to_string(),
                ));
            }
            prev_key = Some(upper_bound);
            prev_child = Some(child);
        }
        max_key_len = max_key_len.max(upper_bound.len() as u32);
        entries.push((abs_start as u32, bytes.len() as u32));
        if entries.len() > header.entry_count {
            return Err(ImmutableIndexPageError::Corrupt(
                "interior page contains more entries than declared".to_string(),
            ));
        }
    }
    ensure_entry_count(header.entry_count, entries.len())?;
    validate_entry_count(entries.len(), limits, ErrorClass::Corrupt)?;
    Ok(IndexPageDirectory {
        generation: header.generation,
        source_commit_epoch: header.source_commit_epoch,
        page_id: header.page_id,
        kind: IndexPageKind::Interior,
        entry_count: header.entry_count,
        page_crc32c: header.page_crc32c,
        page_sha256: header.page_sha256,
        entries: entries.into_boxed_slice(),
        root: None,
        posting_next: None,
        max_key_len,
        max_row_id_len: 0,
        max_inline_postings: 0,
        max_identity_len: 0,
    })
}

fn build_leaf_directory(
    payload: &[u8],
    header: ParsedPageHeader,
    limits: ImmutableIndexPageLimits,
    validate_order: bool,
) -> Result<IndexPageDirectory, ImmutableIndexPageError> {
    let mut entries = Vec::with_capacity(header.entry_count);
    let mut prev_key: Option<&[u8]> = None;
    let mut max_key_len = 0u32;
    let mut max_row_id_len = 0u32;
    let mut max_inline_postings = 0u32;

    for field in FieldSpans::new(payload) {
        let (tag, abs_start, bytes) = field?;
        if tag != LEAF_ENTRY_FIELD {
            continue;
        }
        let (key, mut offset) = decode_bytes(bytes, 0, limits.max_key_bytes.get(), "leaf key")?;
        if validate_order {
            if key.is_empty() {
                return Err(ImmutableIndexPageError::Corrupt(
                    "index key must not be empty".to_string(),
                ));
            }
            if prev_key.is_some_and(|prev| prev >= key) {
                return Err(ImmutableIndexPageError::Corrupt(
                    "index keys must be strictly ordered".to_string(),
                ));
            }
            prev_key = Some(key);
        }
        max_key_len = max_key_len.max(key.len() as u32);
        let posting_kind = *bytes.get(offset).ok_or_else(|| {
            ImmutableIndexPageError::Corrupt("missing leaf posting kind".to_string())
        })?;
        offset += 1;
        match posting_kind {
            0 => {
                let count_bytes = bytes.get(offset..offset + 4).ok_or_else(|| {
                    ImmutableIndexPageError::Corrupt("truncated inline posting count".to_string())
                })?;
                offset += 4;
                let count = read_u32(count_bytes) as usize;
                if count > limits.max_inline_postings.get() {
                    return Err(ImmutableIndexPageError::Admission(format!(
                        "inline posting declares {count} rows, exceeding limit {}",
                        limits.max_inline_postings
                    )));
                }
                if validate_order && count == 0 {
                    return Err(ImmutableIndexPageError::Corrupt(
                        "inline posting must be non-empty".to_string(),
                    ));
                }
                max_inline_postings = max_inline_postings.max(count as u32);
                let mut prev_row_id: Option<&[u8]> = None;
                for _ in 0..count {
                    let (row_id, next) = decode_bytes(
                        bytes,
                        offset,
                        limits.max_row_id_bytes.get(),
                        "inline row id",
                    )?;
                    if validate_order {
                        if row_id.is_empty() {
                            return Err(ImmutableIndexPageError::Corrupt(
                                "row id must not be empty".to_string(),
                            ));
                        }
                        if prev_row_id.is_some_and(|prev| prev >= row_id) {
                            return Err(ImmutableIndexPageError::Corrupt(
                                "row ids must be strictly ordered".to_string(),
                            ));
                        }
                        prev_row_id = Some(row_id);
                    }
                    max_row_id_len = max_row_id_len.max(row_id.len() as u32);
                    offset = next;
                }
            }
            1 => {
                let page_bytes = bytes.get(offset..offset + 8).ok_or_else(|| {
                    ImmutableIndexPageError::Corrupt("truncated posting page reference".to_string())
                })?;
                offset += 8;
                let total_rows_bytes = bytes.get(offset..offset + 8).ok_or_else(|| {
                    ImmutableIndexPageError::Corrupt(
                        "truncated posting page cardinality".to_string(),
                    )
                })?;
                offset += 8;
                let _first = page_id(read_u64(page_bytes), "posting page")?;
                let total_rows = read_u64(total_rows_bytes);
                if validate_order && total_rows == 0 {
                    return Err(ImmutableIndexPageError::Corrupt(
                        "posting page reference must declare at least one row".to_string(),
                    ));
                }
            }
            _ => {
                return Err(ImmutableIndexPageError::Corrupt(format!(
                    "unknown leaf posting kind {posting_kind}"
                )))
            }
        }
        if offset != bytes.len() {
            return Err(ImmutableIndexPageError::Corrupt(
                "leaf entry contains trailing bytes".to_string(),
            ));
        }
        entries.push((abs_start as u32, bytes.len() as u32));
        if entries.len() > header.entry_count {
            return Err(ImmutableIndexPageError::Corrupt(
                "leaf page contains more entries than declared".to_string(),
            ));
        }
    }
    ensure_entry_count(header.entry_count, entries.len())?;
    validate_max_entry_count(entries.len(), limits, ErrorClass::Corrupt)?;
    Ok(IndexPageDirectory {
        generation: header.generation,
        source_commit_epoch: header.source_commit_epoch,
        page_id: header.page_id,
        kind: IndexPageKind::Leaf,
        entry_count: header.entry_count,
        page_crc32c: header.page_crc32c,
        page_sha256: header.page_sha256,
        entries: entries.into_boxed_slice(),
        root: None,
        posting_next: None,
        max_key_len,
        max_row_id_len,
        max_inline_postings,
        max_identity_len: 0,
    })
}

fn build_posting_directory(
    payload: &[u8],
    header: ParsedPageHeader,
    limits: ImmutableIndexPageLimits,
    validate_order: bool,
) -> Result<IndexPageDirectory, ImmutableIndexPageError> {
    let mut entries = Vec::with_capacity(header.entry_count);
    let mut next: Option<Option<IndexPageId>> = None;
    let mut prev_row_id: Option<&[u8]> = None;
    let mut max_row_id_len = 0u32;

    for field in FieldSpans::new(payload) {
        let (tag, abs_start, bytes) = field?;
        match tag {
            POSTING_NEXT_FIELD => set_once(
                &mut next,
                Some(decode_page_id(bytes, "next posting page")?),
                "next posting page",
            )?,
            POSTING_ENTRY_FIELD => {
                if bytes.len() > limits.max_row_id_bytes.get() {
                    return Err(ImmutableIndexPageError::Admission(format!(
                        "posting row id contains {} bytes, exceeding limit {}",
                        bytes.len(),
                        limits.max_row_id_bytes
                    )));
                }
                if validate_order {
                    if bytes.is_empty() {
                        return Err(ImmutableIndexPageError::Corrupt(
                            "row id must not be empty".to_string(),
                        ));
                    }
                    if prev_row_id.is_some_and(|prev| prev >= bytes) {
                        return Err(ImmutableIndexPageError::Corrupt(
                            "row ids must be strictly ordered".to_string(),
                        ));
                    }
                    prev_row_id = Some(bytes);
                }
                max_row_id_len = max_row_id_len.max(bytes.len() as u32);
                entries.push((abs_start as u32, bytes.len() as u32));
                if entries.len() > header.entry_count {
                    return Err(ImmutableIndexPageError::Corrupt(
                        "posting page contains more entries than declared".to_string(),
                    ));
                }
            }
            _ => {}
        }
    }
    ensure_entry_count(header.entry_count, entries.len())?;
    validate_entry_count(entries.len(), limits, ErrorClass::Corrupt)?;
    let posting_next = next.flatten();
    if validate_order && posting_next.is_some_and(|following| following <= header.page_id) {
        return Err(ImmutableIndexPageError::Corrupt(
            "posting page must reference only a later page".to_string(),
        ));
    }
    Ok(IndexPageDirectory {
        generation: header.generation,
        source_commit_epoch: header.source_commit_epoch,
        page_id: header.page_id,
        kind: IndexPageKind::Posting,
        entry_count: header.entry_count,
        page_crc32c: header.page_crc32c,
        page_sha256: header.page_sha256,
        entries: entries.into_boxed_slice(),
        root: None,
        posting_next,
        max_key_len: 0,
        max_row_id_len,
        max_inline_postings: 0,
        max_identity_len: 0,
    })
}
