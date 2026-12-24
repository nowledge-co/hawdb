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

//! Paged key-range descriptor for checkpoint block tables.
//!
//! A descriptor maps ordered record-key ranges to immutable checkpoint blocks
//! through a bounded root, directory pages and leaf pages. A point lookup reads
//! the root, one directory page and one leaf page, then the selected block; it
//! never reads the complete block table. Each page is a content-addressed
//! [`ObjectKind::CheckpointBlockDescriptor`] object, and the root binds the
//! table identity it was built from.
//!
//! Opt-in canonical block checkpoints bind these descriptors in their durable
//! generation manifest; the default checkpoint layout remains monolithic.

use crate::checkpoint_block::{
    CheckpointBlockKind, BLOCK_FORMAT_VERSION, MAX_CHECKPOINT_BLOCK_BYTES,
    MIN_CHECKPOINT_BLOCK_BYTES,
};
use crate::checkpoint_block_table::{
    CheckpointBlockEntry, CheckpointBlockTable, CheckpointBlockTableError,
    BLOCK_TABLE_DIGEST_BYTES, BLOCK_TABLE_FORMAT_VERSION, BLOCK_TABLE_HEADER_BYTES,
    MAX_CHECKPOINT_BLOCK_TABLE_BYTES,
};
use crate::immutable_object::{
    ImmutableObjectError, ImmutableObjectStore, ObjectKind, ObjectReference,
};
use hawdb_integrity::{IntegrityHasher, Sha256Digest, SHA256_BYTES};
use std::fmt::{self, Display, Formatter};

mod preparation;
pub(crate) use preparation::{DescriptorPreparation, DescriptorReceipt};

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

const PAGE_KIND_ROOT: u8 = 1;
const PAGE_KIND_DIRECTORY: u8 = 2;
const PAGE_KIND_LEAF: u8 = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
struct RangeEntry {
    first_key: u64,
    last_key: u64,
    reference: ObjectReference,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RootPage {
    kind: CheckpointBlockKind,
    table: ObjectReference,
    directories: Vec<RangeEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DirectoryPage {
    kind: CheckpointBlockKind,
    leaves: Vec<RangeEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LeafPage {
    kind: CheckpointBlockKind,
    blocks: Vec<RangeEntry>,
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
    pub fn kind(self) -> CheckpointBlockKind {
        self.kind
    }

    pub fn root(self) -> ObjectReference {
        self.root
    }
}

#[derive(Debug)]
pub enum CheckpointBlockDescriptorError {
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
    Object(ImmutableObjectError),
    /// The caller's metadata-read budget cannot cover the remaining closure.
    MetadataBudgetExceeded,
}

impl Display for CheckpointBlockDescriptorError {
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
            Self::Object(error) => Display::fmt(error, formatter),
            Self::MetadataBudgetExceeded => {
                formatter.write_str("checkpoint block descriptor metadata budget exceeded")
            }
        }
    }
}

impl std::error::Error for CheckpointBlockDescriptorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Table(error) => Some(error),
            Self::Object(error) => Some(error),
            Self::UnsupportedFormat(error) => Some(error),
            _ => None,
        }
    }
}

impl From<CheckpointBlockTableError> for CheckpointBlockDescriptorError {
    fn from(error: CheckpointBlockTableError) -> Self {
        Self::Table(error)
    }
}

impl From<ImmutableObjectError> for CheckpointBlockDescriptorError {
    fn from(error: ImmutableObjectError) -> Self {
        Self::Object(error)
    }
}

/// Builds a paged descriptor for one block kind from a v2 block table.
pub fn build(
    kind: CheckpointBlockKind,
    table: &CheckpointBlockTable,
) -> Result<BuiltCheckpointBlockDescriptor, CheckpointBlockDescriptorError> {
    let table_reference = table.object_reference()?;
    let entries: Vec<&CheckpointBlockEntry> = table
        .entries()
        .iter()
        .filter(|entry| entry.kind == kind)
        .collect();
    validate_source_order(kind, &entries)?;

    let mut pages = Vec::new();
    let mut leaves = Vec::new();
    for chunk in entries.chunks(MAX_CHECKPOINT_BLOCK_DESCRIPTOR_LEAF_ENTRIES) {
        let page = LeafPage {
            kind,
            blocks: chunk
                .iter()
                .map(|entry| RangeEntry {
                    first_key: entry.first_key,
                    last_key: entry.last_key,
                    reference: entry.block,
                })
                .collect(),
        };
        let encoded = encode_page(PageKind::Leaf, &page)?;
        let reference = descriptor_reference(&encoded);
        leaves.push(RangeEntry {
            first_key: page.blocks[0].first_key,
            last_key: page.blocks[page.blocks.len() - 1].last_key,
            reference,
        });
        pages.push((reference, encoded));
    }

    let mut directories = Vec::new();
    for chunk in leaves.chunks(MAX_CHECKPOINT_BLOCK_DESCRIPTOR_DIRECTORY_ENTRIES) {
        let page = DirectoryPage {
            kind,
            leaves: chunk.to_vec(),
        };
        let encoded = encode_page(PageKind::Directory, &page)?;
        let reference = descriptor_reference(&encoded);
        directories.push(RangeEntry {
            first_key: chunk[0].first_key,
            last_key: chunk[chunk.len() - 1].last_key,
            reference,
        });
        pages.push((reference, encoded));
    }
    if directories.len() > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_ROOT_ENTRIES {
        return Err(CheckpointBlockDescriptorError::TooManyEntries {
            count: directories.len(),
            max: MAX_CHECKPOINT_BLOCK_DESCRIPTOR_ROOT_ENTRIES,
        });
    }

    let root = RootPage {
        kind,
        table: table_reference,
        directories,
    };
    let root_encoded = encode_page(PageKind::Root, &root)?;
    let reference = descriptor_reference(&root_encoded);
    Ok(BuiltCheckpointBlockDescriptor {
        kind,
        root: reference,
        root_encoded,
        pages,
    })
}

/// Publishes every leaf and directory page before the root.
pub fn publish(
    store: &mut ImmutableObjectStore,
    built: BuiltCheckpointBlockDescriptor,
) -> Result<PublishedCheckpointBlockDescriptor, CheckpointBlockDescriptorError> {
    for (reference, encoded) in &built.pages {
        store.publish(*reference, encoded)?;
    }
    store.publish(built.root, &built.root_encoded)?;
    Ok(PublishedCheckpointBlockDescriptor {
        kind: built.kind,
        root: built.root,
    })
}

/// Enumerated and verified pages of one descriptor tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointBlockDescriptorClosure {
    pages: Vec<ObjectReference>,
    block_count: u64,
}

impl CheckpointBlockDescriptorClosure {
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
    pub fn kind(&self) -> CheckpointBlockKind {
        self.kind
    }

    pub fn table(&self) -> ObjectReference {
        self.table
    }
}

/// Reads and validates a descriptor root against the expected table and block
/// kind without performing a point lookup. This checks the root identity and
/// binding only; a manifest binding must additionally compare the root with
/// the deterministic descriptor rebuilt from the authenticated table.
pub fn validate_binding(
    store: &ImmutableObjectStore,
    descriptor: ObjectReference,
    expected_table: ObjectReference,
    kind: CheckpointBlockKind,
) -> Result<CheckpointBlockDescriptorBinding, CheckpointBlockDescriptorError> {
    let root = read_root(store, descriptor)?;
    if root.kind != kind {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor kind does not match the requested kind",
        ));
    }
    if root.table != expected_table {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor table identity does not match the expected table",
        ));
    }
    Ok(CheckpointBlockDescriptorBinding {
        kind,
        table: root.table,
    })
}

/// Reads and verifies every directory and leaf page in a descriptor tree.
/// The root, table identity and each parent/child range are checked; missing
/// or corrupt pages fail closed. The returned page list is the descriptor's
/// reclamation and backup closure.
pub fn verify_closure(
    store: &ImmutableObjectStore,
    descriptor: ObjectReference,
    expected_table: ObjectReference,
    kind: CheckpointBlockKind,
) -> Result<CheckpointBlockDescriptorClosure, CheckpointBlockDescriptorError> {
    let mut budget = u64::MAX;
    verify_closure_with_budget(store, descriptor, expected_table, kind, &mut budget)
}

/// [`verify_closure`] charging every metadata object against `budget` before
/// it is read. The budget is never exceeded; callers retain every block object
/// when it refuses.
pub fn verify_closure_with_budget(
    store: &ImmutableObjectStore,
    descriptor: ObjectReference,
    expected_table: ObjectReference,
    kind: CheckpointBlockKind,
    budget: &mut u64,
) -> Result<CheckpointBlockDescriptorClosure, CheckpointBlockDescriptorError> {
    charge_metadata(budget, descriptor.byte_length)?;
    let root = read_root(store, descriptor)?;
    if root.kind != kind {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor kind does not match the requested kind",
        ));
    }
    if root.table != expected_table {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor table identity does not match the expected table",
        ));
    }
    let mut pages = Vec::new();
    let mut block_count = 0u64;
    for directory_entry in &root.directories {
        charge_metadata(budget, directory_entry.reference.byte_length)?;
        let directory_page = decode_directory(&store.read(directory_entry.reference)?)?;
        if directory_page.kind != kind {
            return Err(CheckpointBlockDescriptorError::Corrupt(
                "checkpoint block descriptor directory kind is invalid",
            ));
        }
        let first_leaf =
            directory_page
                .leaves
                .first()
                .ok_or(CheckpointBlockDescriptorError::Corrupt(
                    "checkpoint block descriptor directory contains no leaf pages",
                ))?;
        let last_leaf = directory_page
            .leaves
            .last()
            .expect("non-empty directory has a last leaf");
        if first_leaf.first_key != directory_entry.first_key
            || last_leaf.last_key != directory_entry.last_key
        {
            return Err(CheckpointBlockDescriptorError::Corrupt(
                "checkpoint block descriptor directory range does not match its root entry",
            ));
        }
        for leaf_entry in &directory_page.leaves {
            charge_metadata(budget, leaf_entry.reference.byte_length)?;
            let leaf_page = decode_leaf(&store.read(leaf_entry.reference)?)?;
            if leaf_page.kind != kind {
                return Err(CheckpointBlockDescriptorError::Corrupt(
                    "checkpoint block descriptor leaf kind is invalid",
                ));
            }
            let first_block =
                leaf_page
                    .blocks
                    .first()
                    .ok_or(CheckpointBlockDescriptorError::Corrupt(
                        "checkpoint block descriptor leaf contains no blocks",
                    ))?;
            let last_block = leaf_page
                .blocks
                .last()
                .expect("non-empty leaf has a last block");
            if first_block.first_key != leaf_entry.first_key
                || last_block.last_key != leaf_entry.last_key
            {
                return Err(CheckpointBlockDescriptorError::Corrupt(
                    "checkpoint block descriptor leaf range does not match its directory entry",
                ));
            }
            block_count = block_count
                .checked_add(leaf_page.blocks.len() as u64)
                .ok_or(CheckpointBlockDescriptorError::Corrupt(
                    "checkpoint block descriptor block count overflows u64",
                ))?;
            pages.push(leaf_entry.reference);
        }
        pages.push(directory_entry.reference);
    }
    Ok(CheckpointBlockDescriptorClosure { pages, block_count })
}

/// Finds the block whose key range contains `key` for `kind` in the
/// descriptor bound to `expected_table`.
///
/// The expected table identity is required so a descriptor cannot be paired
/// with a different generation whose table has the same block kind. The root,
/// directory and leaf ranges are cross-checked while descending; the returned
/// block still has to be decoded and authenticated by the caller.
pub fn find(
    store: &ImmutableObjectStore,
    descriptor: ObjectReference,
    expected_table: ObjectReference,
    kind: CheckpointBlockKind,
    key: u64,
) -> Result<Option<ObjectReference>, CheckpointBlockDescriptorError> {
    let root = read_root(store, descriptor)?;
    if root.kind != kind {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor kind does not match the requested kind",
        ));
    }
    if root.table != expected_table {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor table identity does not match the expected table",
        ));
    }
    let Some(directory) = find_range(&root.directories, key) else {
        return Ok(None);
    };
    let directory_page = decode_directory(&store.read(directory.reference)?)?;
    if directory_page.kind != kind {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor directory kind is invalid",
        ));
    }
    let first_leaf =
        directory_page
            .leaves
            .first()
            .ok_or(CheckpointBlockDescriptorError::Corrupt(
                "checkpoint block descriptor directory contains no leaf pages",
            ))?;
    let last_leaf = directory_page
        .leaves
        .last()
        .expect("non-empty directory has a last leaf");
    if first_leaf.first_key != directory.first_key || last_leaf.last_key != directory.last_key {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor directory range does not match its root entry",
        ));
    }
    let Some(leaf) = find_range(&directory_page.leaves, key) else {
        return Ok(None);
    };
    let leaf_page = decode_leaf(&store.read(leaf.reference)?)?;
    if leaf_page.kind != kind {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor leaf kind is invalid",
        ));
    }
    let first_block = leaf_page
        .blocks
        .first()
        .ok_or(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor leaf contains no blocks",
        ))?;
    let last_block = leaf_page
        .blocks
        .last()
        .expect("non-empty leaf has a last block");
    if first_block.first_key != leaf.first_key || last_block.last_key != leaf.last_key {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor leaf range does not match its directory entry",
        ));
    }
    Ok(find_range(&leaf_page.blocks, key).map(|entry| entry.reference))
}

fn read_root(
    store: &ImmutableObjectStore,
    descriptor: ObjectReference,
) -> Result<RootPage, CheckpointBlockDescriptorError> {
    if descriptor.kind != ObjectKind::CheckpointBlockDescriptor
        || descriptor.format_version != BLOCK_DESCRIPTOR_FORMAT_VERSION
        || descriptor.sha256.as_bytes() == &[0; SHA256_BYTES]
    {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor reference is not a supported descriptor",
        ));
    }
    let minimum_root_bytes =
        (BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES + BLOCK_DESCRIPTOR_DIGEST_BYTES) as u64;
    if descriptor.byte_length < minimum_root_bytes
        || descriptor.byte_length > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES
    {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor root length is outside the root bounds",
        ));
    }
    decode_root(&store.read(descriptor)?)
}

fn validate_source_order(
    kind: CheckpointBlockKind,
    entries: &[&CheckpointBlockEntry],
) -> Result<(), CheckpointBlockDescriptorError> {
    let mut previous_last = None;
    for entry in entries {
        if entry.kind != kind || entry.first_key > entry.last_key {
            return Err(CheckpointBlockDescriptorError::Corrupt(
                "checkpoint block descriptor source entry has an invalid key range",
            ));
        }
        if previous_last.is_some_and(|previous| entry.first_key <= previous) {
            return Err(CheckpointBlockDescriptorError::Corrupt(
                "checkpoint block descriptor source key ranges are not ordered",
            ));
        }
        previous_last = Some(entry.last_key);
    }
    Ok(())
}

fn find_range(entries: &[RangeEntry], key: u64) -> Option<&RangeEntry> {
    let index = entries.partition_point(|entry| entry.last_key < key);
    entries
        .get(index)
        .filter(|entry| entry.first_key <= key && key <= entry.last_key)
}

fn charge_metadata(budget: &mut u64, bytes: u64) -> Result<(), CheckpointBlockDescriptorError> {
    if *budget < bytes {
        return Err(CheckpointBlockDescriptorError::MetadataBudgetExceeded);
    }
    *budget -= bytes;
    Ok(())
}

fn descriptor_reference(encoded: &[u8]) -> ObjectReference {
    ObjectReference::for_bytes(
        ObjectKind::CheckpointBlockDescriptor,
        BLOCK_DESCRIPTOR_FORMAT_VERSION,
        encoded,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageKind {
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

trait PageBody {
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

fn encode_page<T: PageBody>(
    page_kind: PageKind,
    page: &T,
) -> Result<Vec<u8>, CheckpointBlockDescriptorError> {
    let entries = page.entries();
    if entries.len() > page_kind.max_entries() {
        return Err(CheckpointBlockDescriptorError::TooManyEntries {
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
                .ok_or(CheckpointBlockDescriptorError::TooLarge {
                    bytes: u64::MAX,
                    max: MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
                })?,
        )
        .and_then(|bytes| bytes.checked_add(BLOCK_DESCRIPTOR_DIGEST_BYTES))
        .ok_or(CheckpointBlockDescriptorError::TooLarge {
            bytes: u64::MAX,
            max: MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
        })?;
    if total as u64 > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES {
        return Err(CheckpointBlockDescriptorError::TooLarge {
            bytes: total as u64,
            max: MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
        });
    }

    let mut encoded = Vec::with_capacity(total);
    encoded.extend_from_slice(BLOCK_DESCRIPTOR_MAGIC);
    encoded.extend_from_slice(&BLOCK_DESCRIPTOR_FORMAT_VERSION.to_le_bytes());
    encoded.push(page_kind.tag());
    encoded.push(page.kind() as u8);
    encoded.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    encoded.extend_from_slice(&0u16.to_le_bytes());
    if let Some(table) = page.table() {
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
) -> Result<(), CheckpointBlockDescriptorError> {
    let mut previous_last = None;
    for entry in entries {
        if entry.first_key > entry.last_key {
            return Err(CheckpointBlockDescriptorError::Corrupt(
                "checkpoint block descriptor entry key range is inverted",
            ));
        }
        if previous_last.is_some_and(|previous| entry.first_key <= previous) {
            return Err(CheckpointBlockDescriptorError::Corrupt(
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
) -> Result<(), CheckpointBlockDescriptorError> {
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
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor entry reference kind is invalid",
        ));
    }
    if page_kind == PageKind::Leaf {
        if reference.format_version != BLOCK_FORMAT_VERSION
            || !(MIN_CHECKPOINT_BLOCK_BYTES..=MAX_CHECKPOINT_BLOCK_BYTES)
                .contains(&reference.byte_length)
        {
            return Err(CheckpointBlockDescriptorError::Corrupt(
                "checkpoint block descriptor block reference is outside the block bounds",
            ));
        }
    } else if reference.format_version != BLOCK_DESCRIPTOR_FORMAT_VERSION
        || reference.byte_length < min_length as u64
        || reference.byte_length > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES
    {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor page reference is outside the descriptor bounds",
        ));
    }
    if reference.sha256.as_bytes() == &[0; SHA256_BYTES] {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor entry has an empty digest",
        ));
    }
    Ok(())
}

/// Conservative outgoing edges for a reclamation mark. Unlike point lookup,
/// marking follows every authenticated edge (including the root's table), so
/// malformed cross-page ranges cannot hide a reachable block from the mark.
pub(crate) fn reclamation_children(
    encoded: &[u8],
) -> Result<Vec<ObjectReference>, CheckpointBlockDescriptorError> {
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
        _ => Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor page type is invalid",
        )),
    }
}

fn decode_root(encoded: &[u8]) -> Result<RootPage, CheckpointBlockDescriptorError> {
    let (kind, entries, table) = decode_page(
        encoded,
        PageKind::Root,
        BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES,
        true,
    )?;
    let table = table.ok_or(CheckpointBlockDescriptorError::Corrupt(
        "checkpoint block descriptor root has no table identity",
    ))?;
    Ok(RootPage {
        kind,
        table,
        directories: entries,
    })
}

fn decode_directory(encoded: &[u8]) -> Result<DirectoryPage, CheckpointBlockDescriptorError> {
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

fn decode_leaf(encoded: &[u8]) -> Result<LeafPage, CheckpointBlockDescriptorError> {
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
    CheckpointBlockDescriptorError,
> {
    if let hawdb_core::VersionedMagic::Newer(found) =
        hawdb_core::parse_versioned_magic(b"SKNBDS", 2, encoded, BLOCK_DESCRIPTOR_FORMAT_VERSION)
    {
        return Err(CheckpointBlockDescriptorError::UnsupportedFormat(
            hawdb_core::StorageFormatError::unsupported_version(
                hawdb_core::CHECKPOINT_BLOCK_DESCRIPTOR_FORMAT,
                found,
                BLOCK_DESCRIPTOR_FORMAT_VERSION,
            ),
        ));
    }
    if encoded.len() < header_bytes + BLOCK_DESCRIPTOR_DIGEST_BYTES {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor page is shorter than its header and digest",
        ));
    }
    if &encoded[..8] != BLOCK_DESCRIPTOR_MAGIC {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor magic is invalid",
        ));
    }
    let format_version =
        u16::from_le_bytes(encoded[8..10].try_into().expect("fixed descriptor version"));
    if format_version != BLOCK_DESCRIPTOR_FORMAT_VERSION {
        return Err(CheckpointBlockDescriptorError::UnsupportedVersion {
            found: format_version,
            supported: BLOCK_DESCRIPTOR_FORMAT_VERSION,
        });
    }
    if encoded[10] != expected_kind.tag() {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor page type is invalid",
        ));
    }
    let kind = CheckpointBlockKind::try_from(encoded[11]).map_err(|_| {
        CheckpointBlockDescriptorError::Corrupt("checkpoint block descriptor block kind is invalid")
    })?;
    let entry_count = u32::from_le_bytes(
        encoded[12..16]
            .try_into()
            .expect("fixed descriptor entry count"),
    );
    let entry_count = usize::try_from(entry_count).map_err(|_| {
        CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor entry count overflows usize",
        )
    })?;
    if entry_count > expected_kind.max_entries() {
        return Err(CheckpointBlockDescriptorError::TooManyEntries {
            count: entry_count,
            max: expected_kind.max_entries(),
        });
    }
    if entry_count == 0 && expected_kind != PageKind::Root {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor non-root page contains no entries",
        ));
    }
    let reserved = u16::from_le_bytes(
        encoded[16..18]
            .try_into()
            .expect("fixed descriptor reserved"),
    );
    if reserved != 0 {
        return Err(CheckpointBlockDescriptorError::Corrupt(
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
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor table identity is invalid",
        ));
    }
    let total = header_bytes
        .checked_add(
            entry_count
                .checked_mul(BLOCK_DESCRIPTOR_ENTRY_BYTES)
                .ok_or(CheckpointBlockDescriptorError::Corrupt(
                    "checkpoint block descriptor length overflows usize",
                ))?,
        )
        .and_then(|bytes| bytes.checked_add(BLOCK_DESCRIPTOR_DIGEST_BYTES))
        .ok_or(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor length overflows usize",
        ))?;
    if total != encoded.len() {
        return Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor length does not match its entry count",
        ));
    }
    if total as u64 > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES {
        return Err(CheckpointBlockDescriptorError::TooLarge {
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
        return Err(CheckpointBlockDescriptorError::Corrupt(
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
mod tests;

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
            CheckpointBlockDescriptorError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::CHECKPOINT_BLOCK_DESCRIPTOR_FORMAT,
                    found: 2,
                    supported: 1,
                }
            )
        ));
    }
}
