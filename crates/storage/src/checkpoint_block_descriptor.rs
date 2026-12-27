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
//! The pure zero-I/O descriptor page codec lives in
//! `hawdb_storage_codec::checkpoint_block_descriptor`. This module wraps it
//! with `ImmutableObjectStore` publication, closure verification, point lookup,
//! and cooperative preparation.

use crate::checkpoint_block::CheckpointBlockKind;
#[cfg(test)]
use crate::checkpoint_block::BLOCK_FORMAT_VERSION;
#[cfg(test)]
use crate::checkpoint_block_table::CheckpointBlockEntry;
use crate::checkpoint_block_table::{CheckpointBlockTable, CheckpointBlockTableError};
use crate::immutable_object::{
    ImmutableObjectError, ImmutableObjectStore, ObjectKind, ObjectReference,
};
#[cfg(test)]
use hawdb_integrity::Sha256Digest;
use hawdb_integrity::SHA256_BYTES;
use hawdb_storage_codec::checkpoint_block_descriptor as codec;
use std::fmt::{self, Display, Formatter};

pub use hawdb_storage_codec::checkpoint_block_descriptor::{
    BuiltCheckpointBlockDescriptor, CheckpointBlockDescriptorBinding,
    CheckpointBlockDescriptorClosure, CheckpointBlockDescriptorCodecError,
    PublishedCheckpointBlockDescriptor, BLOCK_DESCRIPTOR_DIGEST_BYTES,
    BLOCK_DESCRIPTOR_ENTRY_BYTES, BLOCK_DESCRIPTOR_FORMAT_VERSION, BLOCK_DESCRIPTOR_MAGIC,
    BLOCK_DESCRIPTOR_PAGE_HEADER_BYTES, BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES,
    MAX_CHECKPOINT_BLOCK_DESCRIPTOR_DIRECTORY_ENTRIES,
    MAX_CHECKPOINT_BLOCK_DESCRIPTOR_LEAF_ENTRIES, MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
    MAX_CHECKPOINT_BLOCK_DESCRIPTOR_ROOT_ENTRIES,
};

#[cfg(test)]
use codec::PAGE_KIND_DIRECTORY;
use codec::{DirectoryPage, LeafPage, PageBody, PageKind, RangeEntry, RootPage};

mod preparation;
pub(crate) use preparation::{DescriptorPreparation, DescriptorReceipt};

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

impl From<CheckpointBlockDescriptorCodecError> for CheckpointBlockDescriptorError {
    fn from(error: CheckpointBlockDescriptorCodecError) -> Self {
        match error {
            CheckpointBlockDescriptorCodecError::UnsupportedVersion { found, supported } => {
                Self::UnsupportedVersion { found, supported }
            }
            CheckpointBlockDescriptorCodecError::UnsupportedFormat(error) => {
                Self::UnsupportedFormat(error)
            }
            CheckpointBlockDescriptorCodecError::Corrupt(message) => Self::Corrupt(message),
            CheckpointBlockDescriptorCodecError::TooManyEntries { count, max } => {
                Self::TooManyEntries { count, max }
            }
            CheckpointBlockDescriptorCodecError::TooLarge { bytes, max } => {
                Self::TooLarge { bytes, max }
            }
            CheckpointBlockDescriptorCodecError::Table(error) => Self::Table(error),
            CheckpointBlockDescriptorCodecError::MetadataBudgetExceeded => {
                Self::MetadataBudgetExceeded
            }
        }
    }
}

/// Builds a paged descriptor for one block kind from a v2 block table.
pub fn build(
    kind: CheckpointBlockKind,
    table: &CheckpointBlockTable,
) -> Result<BuiltCheckpointBlockDescriptor, CheckpointBlockDescriptorError> {
    codec::build(kind, table).map_err(Into::into)
}

/// Publishes every leaf and directory page before the root.
pub fn publish(
    store: &mut ImmutableObjectStore,
    built: BuiltCheckpointBlockDescriptor,
) -> Result<PublishedCheckpointBlockDescriptor, CheckpointBlockDescriptorError> {
    for (reference, encoded) in built.pages() {
        store.publish(*reference, encoded)?;
    }
    store.publish(built.root(), built.root_encoded())?;
    Ok(PublishedCheckpointBlockDescriptor::from_parts(
        built.kind(),
        built.root(),
    ))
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
    Ok(CheckpointBlockDescriptorBinding::from_parts(
        kind, root.table,
    ))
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
    Ok(CheckpointBlockDescriptorClosure::from_parts(
        pages,
        block_count,
    ))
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
    let Some(directory) = codec::find_range(&root.directories, key) else {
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
    let Some(leaf) = codec::find_range(&directory_page.leaves, key) else {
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
    Ok(codec::find_range(&leaf_page.blocks, key).map(|entry| entry.reference))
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

fn charge_metadata(budget: &mut u64, bytes: u64) -> Result<(), CheckpointBlockDescriptorError> {
    codec::charge_metadata(budget, bytes).map_err(Into::into)
}

#[cfg(test)]
fn descriptor_reference(encoded: &[u8]) -> ObjectReference {
    codec::descriptor_reference(encoded)
}

fn encode_page<T: PageBody>(
    page_kind: PageKind,
    page: &T,
) -> Result<Vec<u8>, CheckpointBlockDescriptorError> {
    codec::encode_page(page_kind, page).map_err(Into::into)
}

/// Conservative outgoing edges for a reclamation mark. Unlike point lookup,
/// marking follows every authenticated edge (including the root's table), so
/// malformed cross-page ranges cannot hide a reachable block from the mark.
pub(crate) fn reclamation_children(
    encoded: &[u8],
) -> Result<Vec<ObjectReference>, CheckpointBlockDescriptorError> {
    codec::reclamation_children(encoded).map_err(Into::into)
}

fn decode_root(encoded: &[u8]) -> Result<RootPage, CheckpointBlockDescriptorError> {
    codec::decode_root(encoded).map_err(Into::into)
}

fn decode_directory(encoded: &[u8]) -> Result<DirectoryPage, CheckpointBlockDescriptorError> {
    codec::decode_directory(encoded).map_err(Into::into)
}

fn decode_leaf(encoded: &[u8]) -> Result<LeafPage, CheckpointBlockDescriptorError> {
    codec::decode_leaf(encoded).map_err(Into::into)
}

#[cfg(test)]
mod tests;
