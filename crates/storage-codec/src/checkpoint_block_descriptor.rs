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

//! Pure zero-I/O paged key-range descriptor codec for checkpoint block tables.
//!
//! Store-backed publication, closure traversal, lookup, and cooperative
//! preparation live in `hawdb_storage::checkpoint_block_descriptor`.

use crate::checkpoint_block::{
    CheckpointBlockKind, BLOCK_FORMAT_VERSION, MAX_CHECKPOINT_BLOCK_BYTES,
    MIN_CHECKPOINT_BLOCK_BYTES,
};
use crate::checkpoint_block_table::{
    CheckpointBlockEntry, CheckpointBlockTable, CheckpointBlockTableError,
    BLOCK_TABLE_DIGEST_BYTES, BLOCK_TABLE_FORMAT_VERSION, BLOCK_TABLE_HEADER_BYTES,
    MAX_CHECKPOINT_BLOCK_TABLE_BYTES,
};
use hawdb_integrity::{IntegrityHasher, Sha256Digest, SHA256_BYTES};
use hawdb_storage_contracts::{ObjectKind, ObjectReference};
use std::fmt::{self, Display, Formatter};

pub const BLOCK_DESCRIPTOR_MAGIC: &[u8; 8] = b"SKNBDS01";
pub const BLOCK_DESCRIPTOR_FORMAT_VERSION: u16 = 1;
pub const BLOCK_DESCRIPTOR_PAGE_HEADER_BYTES: usize = 18;
pub const BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES: usize = 60;
pub const BLOCK_DESCRIPTOR_ENTRY_BYTES: usize = 58;
pub const BLOCK_DESCRIPTOR_DIGEST_BYTES: usize = SHA256_BYTES;
pub const MAX_CHECKPOINT_BLOCK_DESCRIPTOR_LEAF_ENTRIES: usize = 128;
pub const MAX_CHECKPOINT_BLOCK_DESCRIPTOR_DIRECTORY_ENTRIES: usize = 128;
pub const MAX_CHECKPOINT_BLOCK_DESCRIPTOR_ROOT_ENTRIES: usize = 1024;
pub const MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES: u64 = (BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES
    + MAX_CHECKPOINT_BLOCK_DESCRIPTOR_ROOT_ENTRIES * BLOCK_DESCRIPTOR_ENTRY_BYTES
    + BLOCK_DESCRIPTOR_DIGEST_BYTES)
    as u64;

#[doc(hidden)]
pub const PAGE_KIND_ROOT: u8 = 1;
#[doc(hidden)]
pub const PAGE_KIND_DIRECTORY: u8 = 2;
#[doc(hidden)]
pub const PAGE_KIND_LEAF: u8 = 3;

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeEntry {
    pub first_key: u64,
    pub last_key: u64,
    pub reference: ObjectReference,
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootPage {
    pub kind: CheckpointBlockKind,
    pub table: ObjectReference,
    pub directories: Vec<RangeEntry>,
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryPage {
    pub kind: CheckpointBlockKind,
    pub leaves: Vec<RangeEntry>,
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafPage {
    pub kind: CheckpointBlockKind,
    pub blocks: Vec<RangeEntry>,
}

/// Encoded descriptor pages ready for publication.
#[derive(Debug)]
pub struct BuiltCheckpointBlockDescriptor {
    kind: CheckpointBlockKind,
    root: ObjectReference,
    root_encoded: Vec<u8>,
    pages: Vec<(ObjectReference, Vec<u8>)>,
}

impl BuiltCheckpointBlockDescriptor {
    #[doc(hidden)]
    pub fn from_parts(
        kind: CheckpointBlockKind,
        root: ObjectReference,
        root_encoded: Vec<u8>,
        pages: Vec<(ObjectReference, Vec<u8>)>,
    ) -> Self {
        Self {
            kind,
            root,
            root_encoded,
            pages,
        }
    }

    pub fn kind(&self) -> CheckpointBlockKind {
        self.kind
    }

    pub fn root(&self) -> ObjectReference {
        self.root
    }

    pub fn root_encoded(&self) -> &[u8] {
        &self.root_encoded
    }

    pub fn pages(&self) -> &[(ObjectReference, Vec<u8>)] {
        &self.pages
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishedCheckpointBlockDescriptor {
    kind: CheckpointBlockKind,
    root: ObjectReference,
}

impl PublishedCheckpointBlockDescriptor {
    #[doc(hidden)]
    pub fn from_parts(kind: CheckpointBlockKind, root: ObjectReference) -> Self {
        Self { kind, root }
    }

    pub fn kind(self) -> CheckpointBlockKind {
        self.kind
    }

    pub fn root(self) -> ObjectReference {
        self.root
    }
}

/// Enumerated and verified pages of one descriptor tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointBlockDescriptorClosure {
    pages: Vec<ObjectReference>,
    block_count: u64,
}

impl CheckpointBlockDescriptorClosure {
    #[doc(hidden)]
    pub fn from_parts(pages: Vec<ObjectReference>, block_count: u64) -> Self {
        Self { pages, block_count }
    }

    /// Directory and leaf page references, excluding the root.
    pub fn pages(&self) -> &[ObjectReference] {
        &self.pages
    }

    pub fn block_count(&self) -> u64 {
        self.block_count
    }
}

/// A validated descriptor root binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointBlockDescriptorBinding {
    kind: CheckpointBlockKind,
    table: ObjectReference,
}

impl CheckpointBlockDescriptorBinding {
    #[doc(hidden)]
    pub fn from_parts(kind: CheckpointBlockKind, table: ObjectReference) -> Self {
        Self { kind, table }
    }

    pub fn kind(&self) -> CheckpointBlockKind {
        self.kind
    }

    pub fn table(&self) -> ObjectReference {
        self.table
    }
}

#[derive(Debug)]
pub enum CheckpointBlockDescriptorCodecError {
    UnsupportedVersion {
        found: u16,
        supported: u16,
    },
    UnsupportedFormat(hawdb_core::StorageFormatError),
    Corrupt(&'static str),
    TooManyEntries {
        count: usize,
        max: usize,
    },
    TooLarge {
        bytes: u64,
        max: u64,
    },
    Table(CheckpointBlockTableError),
    /// The caller's metadata-read budget cannot cover the remaining closure.
    MetadataBudgetExceeded,
}

impl Display for CheckpointBlockDescriptorCodecError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion { found, supported } => write!(
                formatter,
                "checkpoint block descriptor format version {found} is unsupported; supported version is {supported}"
            ),
            Self::UnsupportedFormat(error) => Display::fmt(error, formatter),
            Self::Corrupt(message) => formatter.write_str(message),
            Self::TooManyEntries { count, max } => write!(
                formatter,
                "checkpoint block descriptor page contains {count} entries, exceeding its {max}-entry limit"
            ),
            Self::TooLarge { bytes, max } => write!(
                formatter,
                "checkpoint block descriptor uses {bytes} bytes, exceeding its {max}-byte limit"
            ),
            Self::Table(error) => Display::fmt(error, formatter),
            Self::MetadataBudgetExceeded => {
                formatter.write_str("checkpoint block descriptor metadata budget exceeded")
            }
        }
    }
}

impl std::error::Error for CheckpointBlockDescriptorCodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Table(error) => Some(error),
            Self::UnsupportedFormat(error) => Some(error),
            _ => None,
        }
    }
}

impl From<CheckpointBlockTableError> for CheckpointBlockDescriptorCodecError {
    fn from(error: CheckpointBlockTableError) -> Self {
        Self::Table(error)
    }
}

/// Builds a paged descriptor for one block kind from a v2 block table.
pub fn build(
    kind: CheckpointBlockKind,
    table: &CheckpointBlockTable,
) -> Result<BuiltCheckpointBlockDescriptor, CheckpointBlockDescriptorCodecError> {
    let table_reference = table.object_reference()?;
    let entry_count = validate_source_order_and_count(kind, table.entries())?;
    let leaf_count = entry_count.div_ceil(MAX_CHECKPOINT_BLOCK_DESCRIPTOR_LEAF_ENTRIES);
    let dir_count = leaf_count.div_ceil(MAX_CHECKPOINT_BLOCK_DESCRIPTOR_DIRECTORY_ENTRIES);
    if dir_count > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_ROOT_ENTRIES {
        return Err(CheckpointBlockDescriptorCodecError::TooManyEntries {
            count: dir_count,
            max: MAX_CHECKPOINT_BLOCK_DESCRIPTOR_ROOT_ENTRIES,
        });
    }

    let mut pages = Vec::with_capacity(leaf_count + dir_count);
    let mut leaves = Vec::with_capacity(leaf_count);
    let mut leaf_buf =
        Vec::with_capacity(entry_count.min(MAX_CHECKPOINT_BLOCK_DESCRIPTOR_LEAF_ENTRIES));
    for entry in table.entries().iter().filter(|entry| entry.kind == kind) {
        leaf_buf.push(RangeEntry {
            first_key: entry.first_key,
            last_key: entry.last_key,
            reference: entry.block,
        });
        if leaf_buf.len() == MAX_CHECKPOINT_BLOCK_DESCRIPTOR_LEAF_ENTRIES {
            flush_leaf_page(kind, &leaf_buf, &mut leaves, &mut pages)?;
            leaf_buf.clear();
        }
    }
    if !leaf_buf.is_empty() {
        flush_leaf_page(kind, &leaf_buf, &mut leaves, &mut pages)?;
    }

    let mut directories = Vec::with_capacity(dir_count);
    for chunk in leaves.chunks(MAX_CHECKPOINT_BLOCK_DESCRIPTOR_DIRECTORY_ENTRIES) {
        let encoded = encode_page_entries(PageKind::Directory, kind, None, chunk)?;
        let reference = descriptor_reference(&encoded);
        directories.push(RangeEntry {
            first_key: chunk[0].first_key,
            last_key: chunk[chunk.len() - 1].last_key,
            reference,
        });
        pages.push((reference, encoded));
    }

    let root_encoded =
        encode_page_entries(PageKind::Root, kind, Some(table_reference), &directories)?;
    let reference = descriptor_reference(&root_encoded);
    Ok(BuiltCheckpointBlockDescriptor {
        kind,
        root: reference,
        root_encoded,
        pages,
    })
}

fn flush_leaf_page(
    kind: CheckpointBlockKind,
    blocks: &[RangeEntry],
    leaves: &mut Vec<RangeEntry>,
    pages: &mut Vec<(ObjectReference, Vec<u8>)>,
) -> Result<(), CheckpointBlockDescriptorCodecError> {
    let encoded = encode_page_entries(PageKind::Leaf, kind, None, blocks)?;
    let reference = descriptor_reference(&encoded);
    leaves.push(RangeEntry {
        first_key: blocks[0].first_key,
        last_key: blocks[blocks.len() - 1].last_key,
        reference,
    });
    pages.push((reference, encoded));
    Ok(())
}

fn validate_source_order_and_count(
    kind: CheckpointBlockKind,
    entries: &[CheckpointBlockEntry],
) -> Result<usize, CheckpointBlockDescriptorCodecError> {
    let mut previous_last = None;
    let mut count = 0usize;
    for entry in entries.iter().filter(|entry| entry.kind == kind) {
        if entry.first_key > entry.last_key {
            return Err(CheckpointBlockDescriptorCodecError::Corrupt(
                "checkpoint block descriptor source entry has an invalid key range",
            ));
        }
        if previous_last.is_some_and(|previous| entry.first_key <= previous) {
            return Err(CheckpointBlockDescriptorCodecError::Corrupt(
                "checkpoint block descriptor source key ranges are not ordered",
            ));
        }
        previous_last = Some(entry.last_key);
        count += 1;
    }
    Ok(count)
}

#[doc(hidden)]
pub fn validate_source_order(
    kind: CheckpointBlockKind,
    entries: &[&CheckpointBlockEntry],
) -> Result<(), CheckpointBlockDescriptorCodecError> {
    let mut previous_last = None;
    for entry in entries {
        if entry.kind != kind || entry.first_key > entry.last_key {
            return Err(CheckpointBlockDescriptorCodecError::Corrupt(
                "checkpoint block descriptor source entry has an invalid key range",
            ));
        }
        if previous_last.is_some_and(|previous| entry.first_key <= previous) {
            return Err(CheckpointBlockDescriptorCodecError::Corrupt(
                "checkpoint block descriptor source key ranges are not ordered",
            ));
        }
        previous_last = Some(entry.last_key);
    }
    Ok(())
}

#[doc(hidden)]
pub fn find_range(entries: &[RangeEntry], key: u64) -> Option<&RangeEntry> {
    let index = entries.partition_point(|entry| entry.last_key < key);
    entries
        .get(index)
        .filter(|entry| entry.first_key <= key && key <= entry.last_key)
}

#[doc(hidden)]
pub fn charge_metadata(
    budget: &mut u64,
    bytes: u64,
) -> Result<(), CheckpointBlockDescriptorCodecError> {
    if *budget < bytes {
        return Err(CheckpointBlockDescriptorCodecError::MetadataBudgetExceeded);
    }
    *budget -= bytes;
    Ok(())
}

#[doc(hidden)]
pub fn descriptor_reference(encoded: &[u8]) -> ObjectReference {
    ObjectReference::for_bytes(
        ObjectKind::CheckpointBlockDescriptor,
        BLOCK_DESCRIPTOR_FORMAT_VERSION,
        encoded,
    )
}

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageKind {
    Root,
    Directory,
    Leaf,
}

impl PageKind {
    const fn tag(self) -> u8 {
        match self {
            Self::Root => PAGE_KIND_ROOT,
            Self::Directory => PAGE_KIND_DIRECTORY,
            Self::Leaf => PAGE_KIND_LEAF,
        }
    }

    const fn max_entries(self) -> usize {
        match self {
            Self::Root => MAX_CHECKPOINT_BLOCK_DESCRIPTOR_ROOT_ENTRIES,
            Self::Directory => MAX_CHECKPOINT_BLOCK_DESCRIPTOR_DIRECTORY_ENTRIES,
            Self::Leaf => MAX_CHECKPOINT_BLOCK_DESCRIPTOR_LEAF_ENTRIES,
        }
    }
}

#[doc(hidden)]
pub trait PageBody {
    fn kind(&self) -> CheckpointBlockKind;
    fn entries(&self) -> &[RangeEntry];
    fn table(&self) -> Option<ObjectReference>;
}

impl PageBody for RootPage {
    fn kind(&self) -> CheckpointBlockKind {
        self.kind
    }

    fn entries(&self) -> &[RangeEntry] {
        &self.directories
    }

    fn table(&self) -> Option<ObjectReference> {
        Some(self.table)
    }
}

impl PageBody for DirectoryPage {
    fn kind(&self) -> CheckpointBlockKind {
        self.kind
    }

    fn entries(&self) -> &[RangeEntry] {
        &self.leaves
    }

    fn table(&self) -> Option<ObjectReference> {
        None
    }
}

impl PageBody for LeafPage {
    fn kind(&self) -> CheckpointBlockKind {
        self.kind
    }

    fn entries(&self) -> &[RangeEntry] {
        &self.blocks
    }

    fn table(&self) -> Option<ObjectReference> {
        None
    }
}

#[doc(hidden)]
pub fn encode_page<T: PageBody>(
    page_kind: PageKind,
    page: &T,
) -> Result<Vec<u8>, CheckpointBlockDescriptorCodecError> {
    encode_page_entries(page_kind, page.kind(), page.table(), page.entries())
}

fn encode_page_entries(
    page_kind: PageKind,
    kind: CheckpointBlockKind,
    table: Option<ObjectReference>,
    entries: &[RangeEntry],
) -> Result<Vec<u8>, CheckpointBlockDescriptorCodecError> {
    if entries.len() > page_kind.max_entries() {
        return Err(CheckpointBlockDescriptorCodecError::TooManyEntries {
            count: entries.len(),
            max: page_kind.max_entries(),
        });
    }
    validate_entries(entries, page_kind)?;
    let header_bytes = match page_kind {
        PageKind::Root => BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES,
        PageKind::Directory | PageKind::Leaf => BLOCK_DESCRIPTOR_PAGE_HEADER_BYTES,
    };
    let total = header_bytes
        .checked_add(
            entries
                .len()
                .checked_mul(BLOCK_DESCRIPTOR_ENTRY_BYTES)
                .ok_or(CheckpointBlockDescriptorCodecError::TooLarge {
                    bytes: u64::MAX,
                    max: MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
                })?,
        )
        .and_then(|bytes| bytes.checked_add(BLOCK_DESCRIPTOR_DIGEST_BYTES))
        .ok_or(CheckpointBlockDescriptorCodecError::TooLarge {
            bytes: u64::MAX,
            max: MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
        })?;
    if total as u64 > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES {
        return Err(CheckpointBlockDescriptorCodecError::TooLarge {
            bytes: total as u64,
            max: MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
        });
    }

    let mut encoded = Vec::with_capacity(total);
    encoded.extend_from_slice(BLOCK_DESCRIPTOR_MAGIC);
    encoded.extend_from_slice(&BLOCK_DESCRIPTOR_FORMAT_VERSION.to_le_bytes());
    encoded.push(page_kind.tag());
    encoded.push(kind as u8);
    encoded.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    encoded.extend_from_slice(&0u16.to_le_bytes());
    if let Some(table) = table {
        encoded.extend_from_slice(&table.format_version.to_le_bytes());
        encoded.extend_from_slice(&table.byte_length.to_le_bytes());
        encoded.extend_from_slice(table.sha256.as_bytes());
    }
    debug_assert_eq!(encoded.len(), header_bytes);
    for entry in entries {
        encoded.extend_from_slice(&entry.first_key.to_le_bytes());
        encoded.extend_from_slice(&entry.last_key.to_le_bytes());
        encoded.extend_from_slice(&entry.reference.format_version.to_le_bytes());
        encoded.extend_from_slice(&entry.reference.byte_length.to_le_bytes());
        encoded.extend_from_slice(entry.reference.sha256.as_bytes());
    }
    let mut hasher = IntegrityHasher::new();
    hasher.update(&encoded);
    encoded.extend_from_slice(hasher.finish().sha256.as_bytes());
    Ok(encoded)
}

fn validate_entries(
    entries: &[RangeEntry],
    page_kind: PageKind,
) -> Result<(), CheckpointBlockDescriptorCodecError> {
    let mut previous_last = None;
    for entry in entries {
        if entry.first_key > entry.last_key {
            return Err(CheckpointBlockDescriptorCodecError::Corrupt(
                "checkpoint block descriptor entry key range is inverted",
            ));
        }
        if previous_last.is_some_and(|previous| entry.first_key <= previous) {
            return Err(CheckpointBlockDescriptorCodecError::Corrupt(
                "checkpoint block descriptor entry key ranges are not ordered",
            ));
        }
        validate_reference(entry.reference, page_kind)?;
        previous_last = Some(entry.last_key);
    }
    Ok(())
}

fn validate_reference(
    reference: ObjectReference,
    page_kind: PageKind,
) -> Result<(), CheckpointBlockDescriptorCodecError> {
    let (kind, min_length) = match page_kind {
        PageKind::Root | PageKind::Directory => (
            ObjectKind::CheckpointBlockDescriptor,
            BLOCK_DESCRIPTOR_PAGE_HEADER_BYTES + BLOCK_DESCRIPTOR_DIGEST_BYTES,
        ),
        PageKind::Leaf => (
            ObjectKind::CheckpointBlock,
            MIN_CHECKPOINT_BLOCK_BYTES as usize,
        ),
    };
    if reference.kind != kind {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor entry reference kind is invalid",
        ));
    }
    if page_kind == PageKind::Leaf {
        if reference.format_version != BLOCK_FORMAT_VERSION
            || !(MIN_CHECKPOINT_BLOCK_BYTES..=MAX_CHECKPOINT_BLOCK_BYTES)
                .contains(&reference.byte_length)
        {
            return Err(CheckpointBlockDescriptorCodecError::Corrupt(
                "checkpoint block descriptor block reference is outside the block bounds",
            ));
        }
    } else if reference.format_version != BLOCK_DESCRIPTOR_FORMAT_VERSION
        || reference.byte_length < min_length as u64
        || reference.byte_length > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES
    {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor page reference is outside the descriptor bounds",
        ));
    }
    if reference.sha256.as_bytes() == &[0; SHA256_BYTES] {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor entry has an empty digest",
        ));
    }
    Ok(())
}

/// Conservative outgoing edges for a reclamation mark. Unlike point lookup,
/// marking follows every authenticated edge (including the root's table), so
/// malformed cross-page ranges cannot hide a reachable block from the mark.
pub fn reclamation_children(
    encoded: &[u8],
) -> Result<Vec<ObjectReference>, CheckpointBlockDescriptorCodecError> {
    match encoded.get(10).copied() {
        Some(PAGE_KIND_ROOT) => {
            let root = decode_root(encoded)?;
            let mut references = vec![root.table];
            references.extend(root.directories.into_iter().map(|entry| entry.reference));
            Ok(references)
        }
        Some(PAGE_KIND_DIRECTORY) => Ok(decode_directory(encoded)?
            .leaves
            .into_iter()
            .map(|entry| entry.reference)
            .collect()),
        Some(PAGE_KIND_LEAF) => Ok(decode_leaf(encoded)?
            .blocks
            .into_iter()
            .map(|entry| entry.reference)
            .collect()),
        _ => Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor page type is invalid",
        )),
    }
}

#[doc(hidden)]
pub fn decode_root(encoded: &[u8]) -> Result<RootPage, CheckpointBlockDescriptorCodecError> {
    let (kind, entries, table) = decode_page(
        encoded,
        PageKind::Root,
        BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES,
        true,
    )?;
    let table = table.ok_or(CheckpointBlockDescriptorCodecError::Corrupt(
        "checkpoint block descriptor root has no table identity",
    ))?;
    Ok(RootPage {
        kind,
        table,
        directories: entries,
    })
}

#[doc(hidden)]
pub fn decode_directory(
    encoded: &[u8],
) -> Result<DirectoryPage, CheckpointBlockDescriptorCodecError> {
    let (kind, entries, _) = decode_page(
        encoded,
        PageKind::Directory,
        BLOCK_DESCRIPTOR_PAGE_HEADER_BYTES,
        false,
    )?;
    Ok(DirectoryPage {
        kind,
        leaves: entries,
    })
}

#[doc(hidden)]
pub fn decode_leaf(encoded: &[u8]) -> Result<LeafPage, CheckpointBlockDescriptorCodecError> {
    let (kind, entries, _) = decode_page(
        encoded,
        PageKind::Leaf,
        BLOCK_DESCRIPTOR_PAGE_HEADER_BYTES,
        false,
    )?;
    Ok(LeafPage {
        kind,
        blocks: entries,
    })
}

fn decode_page(
    encoded: &[u8],
    expected_kind: PageKind,
    header_bytes: usize,
    expect_table: bool,
) -> Result<
    (
        CheckpointBlockKind,
        Vec<RangeEntry>,
        Option<ObjectReference>,
    ),
    CheckpointBlockDescriptorCodecError,
> {
    if let hawdb_core::VersionedMagic::Newer(found) =
        hawdb_core::parse_versioned_magic(b"SKNBDS", 2, encoded, BLOCK_DESCRIPTOR_FORMAT_VERSION)
    {
        return Err(CheckpointBlockDescriptorCodecError::UnsupportedFormat(
            hawdb_core::StorageFormatError::unsupported_version(
                hawdb_core::CHECKPOINT_BLOCK_DESCRIPTOR_FORMAT,
                found,
                BLOCK_DESCRIPTOR_FORMAT_VERSION,
            ),
        ));
    }
    if encoded.len() < header_bytes + BLOCK_DESCRIPTOR_DIGEST_BYTES {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor page is shorter than its header and digest",
        ));
    }
    if &encoded[..8] != BLOCK_DESCRIPTOR_MAGIC {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor magic is invalid",
        ));
    }
    let format_version =
        u16::from_le_bytes(encoded[8..10].try_into().expect("fixed descriptor version"));
    if format_version != BLOCK_DESCRIPTOR_FORMAT_VERSION {
        return Err(CheckpointBlockDescriptorCodecError::UnsupportedVersion {
            found: format_version,
            supported: BLOCK_DESCRIPTOR_FORMAT_VERSION,
        });
    }
    if encoded[10] != expected_kind.tag() {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor page type is invalid",
        ));
    }
    let kind = CheckpointBlockKind::try_from(encoded[11]).map_err(|_| {
        CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor block kind is invalid",
        )
    })?;
    let entry_count = u32::from_le_bytes(
        encoded[12..16]
            .try_into()
            .expect("fixed descriptor entry count"),
    );
    let entry_count = usize::try_from(entry_count).map_err(|_| {
        CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor entry count overflows usize",
        )
    })?;
    if entry_count > expected_kind.max_entries() {
        return Err(CheckpointBlockDescriptorCodecError::TooManyEntries {
            count: entry_count,
            max: expected_kind.max_entries(),
        });
    }
    if entry_count == 0 && expected_kind != PageKind::Root {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor non-root page contains no entries",
        ));
    }
    let reserved = u16::from_le_bytes(
        encoded[16..18]
            .try_into()
            .expect("fixed descriptor reserved"),
    );
    if reserved != 0 {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor has reserved header bytes set",
        ));
    }
    let table = if expect_table {
        let table_version =
            u16::from_le_bytes(encoded[18..20].try_into().expect("fixed table version"));
        let table_length =
            u64::from_le_bytes(encoded[20..28].try_into().expect("fixed table length"));
        let table_digest = Sha256Digest::from_bytes(
            encoded[28..60]
                .try_into()
                .expect("fixed table identity digest"),
        );
        Some(ObjectReference {
            kind: ObjectKind::CheckpointBlockTable,
            format_version: table_version,
            byte_length: table_length,
            sha256: table_digest,
        })
    } else {
        None
    };
    if let Some(table) = table
        && (table.format_version != BLOCK_TABLE_FORMAT_VERSION
            || table.byte_length < (BLOCK_TABLE_HEADER_BYTES + BLOCK_TABLE_DIGEST_BYTES) as u64
            || table.byte_length > MAX_CHECKPOINT_BLOCK_TABLE_BYTES
            || table.sha256.as_bytes() == &[0; SHA256_BYTES])
    {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor table identity is invalid",
        ));
    }
    let total = header_bytes
        .checked_add(
            entry_count
                .checked_mul(BLOCK_DESCRIPTOR_ENTRY_BYTES)
                .ok_or(CheckpointBlockDescriptorCodecError::Corrupt(
                    "checkpoint block descriptor length overflows usize",
                ))?,
        )
        .and_then(|bytes| bytes.checked_add(BLOCK_DESCRIPTOR_DIGEST_BYTES))
        .ok_or(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor length overflows usize",
        ))?;
    if total != encoded.len() {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor length does not match its entry count",
        ));
    }
    if total as u64 > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES {
        return Err(CheckpointBlockDescriptorCodecError::TooLarge {
            bytes: total as u64,
            max: MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
        });
    }
    let content_len = total - BLOCK_DESCRIPTOR_DIGEST_BYTES;
    let mut hasher = IntegrityHasher::new();
    hasher.update(&encoded[..content_len]);
    let expected_digest = hasher.finish().sha256;
    let actual_digest = Sha256Digest::from_bytes(
        encoded[content_len..]
            .try_into()
            .expect("fixed descriptor digest"),
    );
    if expected_digest != actual_digest {
        return Err(CheckpointBlockDescriptorCodecError::Corrupt(
            "checkpoint block descriptor digest is invalid",
        ));
    }

    let mut entries = Vec::with_capacity(entry_count);
    let mut offset = header_bytes;
    for _ in 0..entry_count {
        let end = offset + BLOCK_DESCRIPTOR_ENTRY_BYTES;
        let entry = &encoded[offset..end];
        let first_key = u64::from_le_bytes(entry[0..8].try_into().expect("fixed first key"));
        let last_key = u64::from_le_bytes(entry[8..16].try_into().expect("fixed last key"));
        let reference = ObjectReference {
            kind: if expected_kind == PageKind::Leaf {
                ObjectKind::CheckpointBlock
            } else {
                ObjectKind::CheckpointBlockDescriptor
            },
            format_version: u16::from_le_bytes(
                entry[16..18].try_into().expect("fixed reference version"),
            ),
            byte_length: u64::from_le_bytes(
                entry[18..26].try_into().expect("fixed reference length"),
            ),
            sha256: Sha256Digest::from_bytes(
                entry[26..58].try_into().expect("fixed reference digest"),
            ),
        };
        validate_reference(reference, expected_kind)?;
        entries.push(RangeEntry {
            first_key,
            last_key,
            reference,
        });
        offset = end;
    }
    validate_entries(&entries, expected_kind)?;
    Ok((kind, entries, table))
}

#[cfg(test)]
mod version_tests {
    use super::*;

    #[test]
    fn newer_checkpoint_block_descriptor_magic_returns_typed_unsupported_format() {
        let error = decode_page(
            b"SKNBDS02",
            PageKind::Root,
            BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES,
            true,
        )
        .expect_err("SKNBDS02 must refuse");
        assert!(matches!(
            error,
            CheckpointBlockDescriptorCodecError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::CHECKPOINT_BLOCK_DESCRIPTOR_FORMAT,
                    found: 2,
                    supported: 1,
                }
            )
        ));
    }

    #[test]
    fn build_streaming_matches_page_encoding_across_boundaries() {
        let digest = |seed: u64| {
            let mut bytes = [0u8; SHA256_BYTES];
            let mut x = seed.wrapping_add(1);
            for chunk in bytes.as_chunks_mut::<8>().0 {
                x = x
                    .wrapping_mul(0x9e3779b97f4a7c15)
                    .wrapping_add(0xbf58476d1ce4e5b9);
                chunk.copy_from_slice(&x.to_le_bytes());
            }
            if bytes == [0u8; SHA256_BYTES] {
                bytes[0] = 1;
            }
            Sha256Digest::from_bytes(bytes)
        };
        let entry = |kind: CheckpointBlockKind, key: u64, seed: u64| CheckpointBlockEntry {
            kind,
            bucket_start: key,
            bucket_end: key + 1,
            first_key: key,
            last_key: key + 1,
            part: 0,
            record_count: 1,
            block: ObjectReference {
                kind: ObjectKind::CheckpointBlock,
                format_version: BLOCK_FORMAT_VERSION,
                byte_length: MIN_CHECKPOINT_BLOCK_BYTES,
                sha256: digest(seed),
            },
            spill_namespace: None,
        };

        for target_count in [0usize, 1, 128, 129, 128 * 128 + 1] {
            let mut entries = Vec::with_capacity(target_count + 2);
            for i in 0..target_count {
                entries.push(entry(
                    CheckpointBlockKind::CanonicalNodes,
                    (i as u64) * 2,
                    1_000 + i as u64,
                ));
            }
            // Add another kind to confirm filtering ignores non-matching entries.
            entries.push(entry(CheckpointBlockKind::CanonicalRelationships, 0, 99));
            let table = CheckpointBlockTable::new(entries).unwrap();
            let built = build(CheckpointBlockKind::CanonicalNodes, &table).unwrap();

            let expected_entries: Vec<&CheckpointBlockEntry> = table
                .entries()
                .iter()
                .filter(|e| e.kind == CheckpointBlockKind::CanonicalNodes)
                .collect();
            let mut expected_pages = Vec::new();
            let mut leaves = Vec::new();
            for chunk in expected_entries.chunks(MAX_CHECKPOINT_BLOCK_DESCRIPTOR_LEAF_ENTRIES) {
                let leaf = LeafPage {
                    kind: CheckpointBlockKind::CanonicalNodes,
                    blocks: chunk
                        .iter()
                        .map(|e| RangeEntry {
                            first_key: e.first_key,
                            last_key: e.last_key,
                            reference: e.block,
                        })
                        .collect(),
                };
                let enc = encode_page(PageKind::Leaf, &leaf).unwrap();
                let r = descriptor_reference(&enc);
                leaves.push(RangeEntry {
                    first_key: leaf.blocks[0].first_key,
                    last_key: leaf.blocks[leaf.blocks.len() - 1].last_key,
                    reference: r,
                });
                expected_pages.push((r, enc));
            }
            let mut dirs = Vec::new();
            for chunk in leaves.chunks(MAX_CHECKPOINT_BLOCK_DESCRIPTOR_DIRECTORY_ENTRIES) {
                let dir = DirectoryPage {
                    kind: CheckpointBlockKind::CanonicalNodes,
                    leaves: chunk.to_vec(),
                };
                let enc = encode_page(PageKind::Directory, &dir).unwrap();
                let r = descriptor_reference(&enc);
                dirs.push(RangeEntry {
                    first_key: chunk[0].first_key,
                    last_key: chunk[chunk.len() - 1].last_key,
                    reference: r,
                });
                expected_pages.push((r, enc));
            }
            let root = RootPage {
                kind: CheckpointBlockKind::CanonicalNodes,
                table: table.object_reference().unwrap(),
                directories: dirs,
            };
            let root_enc = encode_page(PageKind::Root, &root).unwrap();
            let root_ref = descriptor_reference(&root_enc);

            assert_eq!(built.root(), root_ref, "count={target_count}");
            assert_eq!(
                built.root_encoded(),
                root_enc.as_slice(),
                "count={target_count}"
            );
            assert_eq!(
                built.pages(),
                expected_pages.as_slice(),
                "count={target_count}"
            );
            assert_eq!(decode_root(built.root_encoded()).unwrap(), root);
        }

        // Verify out-of-order entries remain rejected by streaming validation.
        let unordered = CheckpointBlockTable::from_validated_entries(vec![
            entry(CheckpointBlockKind::CanonicalNodes, 10, 1),
            entry(CheckpointBlockKind::CanonicalNodes, 10, 2),
        ]);
        assert!(build(CheckpointBlockKind::CanonicalNodes, &unordered).is_err());
    }
}
