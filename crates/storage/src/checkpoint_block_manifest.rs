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

//! Generation manifest vNext binding for block-based canonical checkpoints.
//!
//! The pure zero-I/O manifest codec (`SKNBMF01` v2) lives in
//! `hawdb_storage_codec::checkpoint_block_manifest`. This module wraps it with
//! `ImmutableObjectStore`-backed descriptor verification and publication
//! receipt checks.

use crate::checkpoint_block::CheckpointBlockKind;
use crate::checkpoint_block_descriptor::CheckpointBlockDescriptorError;
use crate::checkpoint_block_table::{CheckpointBlockTable, CheckpointBlockTableError};
use crate::immutable_object::{ImmutableObjectStore, ObjectReference};
use hawdb_storage_codec::checkpoint_block_manifest as codec;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Display, Formatter};

pub use hawdb_storage_codec::checkpoint_block_manifest::{
    CheckpointBlockDescriptorReference, CheckpointBlockManifest, CheckpointBlockManifestCodecError,
    BLOCK_MANIFEST_DESCRIPTOR_BYTES, BLOCK_MANIFEST_DIGEST_BYTES, BLOCK_MANIFEST_FORMAT_VERSION,
    BLOCK_MANIFEST_HEADER_BYTES, BLOCK_MANIFEST_MAGIC, BLOCK_MANIFEST_NAMESPACE_BYTES,
    MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES, MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS,
    MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES,
};

#[cfg(test)]
use crate::checkpoint_block_descriptor::BLOCK_DESCRIPTOR_FORMAT_VERSION;
#[cfg(test)]
use crate::checkpoint_block_table::{
    BLOCK_TABLE_DIGEST_BYTES, BLOCK_TABLE_ENTRY_BYTES, BLOCK_TABLE_FORMAT_VERSION,
    BLOCK_TABLE_HEADER_BYTES, MAX_CHECKPOINT_BLOCK_TABLE_BYTES,
};
#[cfg(test)]
use crate::immutable_object::ObjectKind;
#[cfg(test)]
use hawdb_integrity::{IntegrityHasher, Sha256Digest, SHA256_BYTES};
#[cfg(test)]
const EMPTY_TABLE_BYTES: u64 = (BLOCK_TABLE_HEADER_BYTES + BLOCK_TABLE_DIGEST_BYTES) as u64;

#[derive(Debug)]
pub enum CheckpointBlockManifestError {
    UnsupportedVersion { found: u16, supported: u16 },
    UnsupportedFormat(hawdb_core::StorageFormatError),
    Corrupt(&'static str),
    TooManyDescriptors { count: usize, max: usize },
    TooManySpillNamespaces { count: usize, max: usize },
    TooLarge { bytes: u64, max: u64 },
    Table(CheckpointBlockTableError),
    Descriptor(CheckpointBlockDescriptorError),
}

impl Display for CheckpointBlockManifestError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion { found, supported } => write!(
                formatter,
                "checkpoint block manifest format version {found} is unsupported; supported version is {supported}"
            ),
            Self::UnsupportedFormat(error) => Display::fmt(error, formatter),
            Self::Corrupt(message) => formatter.write_str(message),
            Self::TooManyDescriptors { count, max } => write!(
                formatter,
                "checkpoint block manifest names {count} descriptors, exceeding its {max}-descriptor limit"
            ),
            Self::TooManySpillNamespaces { count, max } => write!(
                formatter,
                "checkpoint block manifest names {count} spill namespaces, exceeding its {max}-namespace limit"
            ),
            Self::TooLarge { bytes, max } => write!(
                formatter,
                "checkpoint block manifest uses {bytes} bytes, exceeding its {max}-byte limit"
            ),
            Self::Table(error) => Display::fmt(error, formatter),
            Self::Descriptor(error) => Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for CheckpointBlockManifestError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnsupportedFormat(error) => Some(error),
            Self::Table(error) => Some(error),
            Self::Descriptor(error) => Some(error),
            _ => None,
        }
    }
}

impl From<CheckpointBlockTableError> for CheckpointBlockManifestError {
    fn from(error: CheckpointBlockTableError) -> Self {
        Self::Table(error)
    }
}

impl From<CheckpointBlockDescriptorError> for CheckpointBlockManifestError {
    fn from(error: CheckpointBlockDescriptorError) -> Self {
        Self::Descriptor(error)
    }
}

impl From<CheckpointBlockManifestCodecError> for CheckpointBlockManifestError {
    fn from(error: CheckpointBlockManifestCodecError) -> Self {
        match error {
            CheckpointBlockManifestCodecError::UnsupportedVersion { found, supported } => {
                Self::UnsupportedVersion { found, supported }
            }
            CheckpointBlockManifestCodecError::UnsupportedFormat(error) => {
                Self::UnsupportedFormat(error)
            }
            CheckpointBlockManifestCodecError::Corrupt(message) => Self::Corrupt(message),
            CheckpointBlockManifestCodecError::TooManyDescriptors { count, max } => {
                Self::TooManyDescriptors { count, max }
            }
            CheckpointBlockManifestCodecError::TooManySpillNamespaces { count, max } => {
                Self::TooManySpillNamespaces { count, max }
            }
            CheckpointBlockManifestCodecError::TooLarge { bytes, max } => {
                Self::TooLarge { bytes, max }
            }
            CheckpointBlockManifestCodecError::Table(error) => Self::Table(error),
            CheckpointBlockManifestCodecError::Descriptor(error) => Self::Descriptor(error.into()),
        }
    }
}

pub fn encode(manifest: &CheckpointBlockManifest) -> Result<Vec<u8>, CheckpointBlockManifestError> {
    codec::encode(manifest).map_err(Into::into)
}

pub fn decode(encoded: &[u8]) -> Result<CheckpointBlockManifest, CheckpointBlockManifestError> {
    codec::decode(encoded).map_err(Into::into)
}

fn descriptor_receipt_bindings(
    table: ObjectReference,
    kinds: &BTreeSet<CheckpointBlockKind>,
    descriptors: &[crate::checkpoint_block_descriptor::DescriptorReceipt],
) -> Result<BTreeMap<CheckpointBlockKind, ObjectReference>, CheckpointBlockManifestError> {
    let mut provided = BTreeMap::new();
    for receipt in descriptors {
        if receipt.table() != table || provided.insert(receipt.kind(), receipt.root()).is_some() {
            return Err(CheckpointBlockManifestError::Corrupt(
                "prepared descriptor table binding or kind is inconsistent",
            ));
        }
    }
    if provided.keys().copied().collect::<BTreeSet<_>>() != *kinds {
        return Err(CheckpointBlockManifestError::Corrupt(
            "prepared descriptor kinds do not cover the inline table",
        ));
    }
    Ok(provided)
}

pub(crate) fn from_prepared_inline_table(
    generation: u64,
    source_commit_epoch: u64,
    table: &crate::checkpoint_block_publication::InlineTableReceipt,
    descriptors: &[crate::checkpoint_block_descriptor::DescriptorReceipt],
) -> Result<CheckpointBlockManifest, CheckpointBlockManifestError> {
    // Opaque producer receipts bind the exact validated table to the
    // deterministic descriptor build that durably published every page.
    // Full reopen/scrub verification still reconstructs this binding.
    let provided = descriptor_receipt_bindings(table.reference(), table.kinds(), descriptors)?;
    CheckpointBlockManifest::from_parts(
        generation,
        source_commit_epoch,
        table.reference(),
        provided
            .into_iter()
            .map(|(kind, reference)| CheckpointBlockDescriptorReference::new(kind, reference))
            .collect(),
        Vec::new(),
    )
    .map_err(Into::into)
}

/// Verify the same deterministic binding after caller-governed metadata
/// authentication. Data blocks remain a separate verification contract.
pub(crate) fn verify_descriptor_receipts(
    manifest: &CheckpointBlockManifest,
    table: ObjectReference,
    kinds: &BTreeSet<CheckpointBlockKind>,
    descriptors: &[crate::checkpoint_block_descriptor::DescriptorReceipt],
) -> Result<(), CheckpointBlockManifestError> {
    if manifest.table() != table || !manifest.spill_namespaces().is_empty() {
        return Err(CheckpointBlockManifestError::Corrupt(
            "verified table or inline namespace binding differs from manifest",
        ));
    }
    let provided = descriptor_receipt_bindings(table, kinds, descriptors)?
        .into_iter()
        .map(|(kind, reference)| CheckpointBlockDescriptorReference::new(kind, reference))
        .collect::<Vec<_>>();
    if provided != manifest.descriptors() {
        return Err(CheckpointBlockManifestError::Corrupt(
            "verified descriptor roots differ from manifest",
        ));
    }
    Ok(())
}

/// Checked binding: requires every descriptor root to equal the
/// deterministic descriptor derived from the table, validates the
/// published root, and derives the descriptor set and spill namespace
/// closure from the table.
pub fn from_table_and_descriptors(
    store: &ImmutableObjectStore,
    generation: u64,
    source_commit_epoch: u64,
    table: &CheckpointBlockTable,
    descriptors: Vec<CheckpointBlockDescriptorReference>,
) -> Result<CheckpointBlockManifest, CheckpointBlockManifestError> {
    let reference = table.object_reference()?;
    let descriptors = validated_descriptor_set(store, reference, table, descriptors)?;
    CheckpointBlockManifest::from_parts(
        generation,
        source_commit_epoch,
        reference,
        descriptors,
        codec::derived_spill_namespaces(table),
    )
    .map_err(Into::into)
}

/// Verifies the table, the per-kind descriptor roots and the spill closure
/// against authenticated objects. This is the mandatory selection check.
pub fn verify(
    manifest: &CheckpointBlockManifest,
    store: &ImmutableObjectStore,
    table: &CheckpointBlockTable,
) -> Result<(), CheckpointBlockManifestError> {
    manifest.verify_table(table)?;
    let expected = validated_descriptor_set(
        store,
        manifest.table(),
        table,
        manifest.descriptors().to_vec(),
    )?;
    if expected != manifest.descriptors() {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest descriptor set does not match the bound table",
        ));
    }
    Ok(())
}

fn validated_descriptor_set(
    store: &ImmutableObjectStore,
    table_reference: ObjectReference,
    table: &CheckpointBlockTable,
    descriptors: Vec<CheckpointBlockDescriptorReference>,
) -> Result<Vec<CheckpointBlockDescriptorReference>, CheckpointBlockManifestError> {
    let expected: BTreeSet<CheckpointBlockKind> =
        table.entries().iter().map(|entry| entry.kind).collect();
    let mut provided = BTreeMap::new();
    for descriptor in descriptors {
        if provided
            .insert(descriptor.kind(), descriptor.reference())
            .is_some()
        {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest has duplicate descriptor kinds",
            ));
        }
    }
    if provided.keys().copied().collect::<BTreeSet<_>>() != expected {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest descriptors do not match the table block kinds",
        ));
    }
    let mut validated = Vec::with_capacity(provided.len());
    for (kind, reference) in provided {
        // The builder is deterministic and content-addressed, so equality with
        // the freshly derived root binds the complete page tree and block
        // mapping, not just the root's claimed table identity and kind.
        let expected_root = crate::checkpoint_block_descriptor::build(kind, table)?;
        if expected_root.root() != reference {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block descriptor root does not match the descriptor derived from the table",
            ));
        }
        crate::checkpoint_block_descriptor::validate_binding(
            store,
            reference,
            table_reference,
            kind,
        )?;
        validated.push(CheckpointBlockDescriptorReference::new(kind, reference));
    }
    Ok(validated)
}

#[cfg(test)]
fn new_manifest(
    generation: u64,
    source_commit_epoch: u64,
    table: ObjectReference,
    descriptors: Vec<CheckpointBlockDescriptorReference>,
    spill_namespaces: Vec<Sha256Digest>,
) -> Result<CheckpointBlockManifest, CheckpointBlockManifestError> {
    CheckpointBlockManifest::from_parts(
        generation,
        source_commit_epoch,
        table,
        descriptors,
        spill_namespaces,
    )
    .map_err(Into::into)
}

#[cfg(test)]
mod tests;
