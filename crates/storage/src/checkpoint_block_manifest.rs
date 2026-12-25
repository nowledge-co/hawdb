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
//! [`CheckpointBlockManifest`] is the immutable object that a later durable
//! manifest will select as the commit point for block-based canonical data. It
//! binds the generation, source commit epoch, the ordered block table, one
//! paged descriptor root per block kind and the sorted set of immutable spill
//! namespaces referenced by those blocks.
//!
//! The codec is syntactic: [`decode`] authenticates the object bytes but cannot
//! inspect the referenced table or descriptors. Callers binding a real
//! generation must use [`CheckpointBlockManifest::from_table_and_descriptors`],
//! and callers selecting a decoded manifest must call
//! [`CheckpointBlockManifest::verify`] with the authenticated table and object
//! store before publishing or traversing it. Internal governed preparation may
//! instead complete the equivalent retained metadata/descriptor verifier.
//!
//! Opt-in block checkpoints bind this complete generation into the durable
//! checkpoint manifest. The binding contains metadata, not data-block bytes.

use crate::checkpoint_block::CheckpointBlockKind;
use crate::checkpoint_block_descriptor::{
    CheckpointBlockDescriptorError, BLOCK_DESCRIPTOR_DIGEST_BYTES, BLOCK_DESCRIPTOR_FORMAT_VERSION,
    BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES, MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
};
use crate::checkpoint_block_table::{
    CheckpointBlockTable, CheckpointBlockTableError, BLOCK_TABLE_DIGEST_BYTES,
    BLOCK_TABLE_ENTRY_BYTES, BLOCK_TABLE_FORMAT_VERSION, BLOCK_TABLE_HEADER_BYTES,
    MAX_CHECKPOINT_BLOCK_TABLE_BYTES,
};
use crate::immutable_object::{ImmutableObjectStore, ObjectKind, ObjectReference};
use hawdb_integrity::{IntegrityHasher, Sha256Digest, SHA256_BYTES};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Display, Formatter};

pub const BLOCK_MANIFEST_MAGIC: &[u8; 8] = b"SKNBMF01";
pub const BLOCK_MANIFEST_FORMAT_VERSION: u16 = 2;
pub const BLOCK_MANIFEST_HEADER_BYTES: usize = 84;
pub const BLOCK_MANIFEST_DESCRIPTOR_BYTES: usize = 44;
pub const BLOCK_MANIFEST_NAMESPACE_BYTES: usize = SHA256_BYTES;
pub const BLOCK_MANIFEST_DIGEST_BYTES: usize = SHA256_BYTES;
pub const MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES: u64 = 1024 * 1024;
pub const MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS: usize = 4;
pub const MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES: usize = (MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES
    as usize
    - BLOCK_MANIFEST_HEADER_BYTES
    - MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS * BLOCK_MANIFEST_DESCRIPTOR_BYTES
    - BLOCK_MANIFEST_DIGEST_BYTES)
    / BLOCK_MANIFEST_NAMESPACE_BYTES;

const EMPTY_TABLE_BYTES: u64 = (BLOCK_TABLE_HEADER_BYTES + BLOCK_TABLE_DIGEST_BYTES) as u64;
const MINIMUM_DESCRIPTOR_ROOT_BYTES: u64 =
    (BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES + BLOCK_DESCRIPTOR_DIGEST_BYTES) as u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointBlockDescriptorReference {
    kind: CheckpointBlockKind,
    reference: ObjectReference,
}

impl CheckpointBlockDescriptorReference {
    pub const fn new(kind: CheckpointBlockKind, reference: ObjectReference) -> Self {
        Self { kind, reference }
    }

    pub const fn kind(&self) -> CheckpointBlockKind {
        self.kind
    }

    pub const fn reference(&self) -> ObjectReference {
        self.reference
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointBlockManifest {
    generation: u64,
    source_commit_epoch: u64,
    table: ObjectReference,
    descriptors: Vec<CheckpointBlockDescriptorReference>,
    spill_namespaces: Vec<Sha256Digest>,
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

impl CheckpointBlockManifest {
    pub(crate) fn from_prepared_inline_table(
        generation: u64,
        source_commit_epoch: u64,
        table: &crate::checkpoint_block_publication::InlineTableReceipt,
        descriptors: &[crate::checkpoint_block_descriptor::DescriptorReceipt],
    ) -> Result<Self, CheckpointBlockManifestError> {
        // Opaque producer receipts bind the exact validated table to the
        // deterministic descriptor build that durably published every page.
        // Full reopen/scrub verification still reconstructs this binding.
        let provided = descriptor_receipt_bindings(table.reference(), table.kinds(), descriptors)?;
        Self::new(
            generation,
            source_commit_epoch,
            table.reference(),
            provided
                .into_iter()
                .map(|(kind, reference)| CheckpointBlockDescriptorReference::new(kind, reference))
                .collect(),
            Vec::new(),
        )
    }

    /// Verify the same deterministic binding after caller-governed metadata
    /// authentication. Data blocks remain a separate verification contract.
    pub(crate) fn verify_descriptor_receipts(
        &self,
        table: ObjectReference,
        kinds: &BTreeSet<CheckpointBlockKind>,
        descriptors: &[crate::checkpoint_block_descriptor::DescriptorReceipt],
    ) -> Result<(), CheckpointBlockManifestError> {
        if self.table != table || !self.spill_namespaces.is_empty() {
            return Err(CheckpointBlockManifestError::Corrupt(
                "verified table or inline namespace binding differs from manifest",
            ));
        }
        let provided = descriptor_receipt_bindings(table, kinds, descriptors)?
            .into_iter()
            .map(|(kind, reference)| CheckpointBlockDescriptorReference::new(kind, reference))
            .collect::<Vec<_>>();
        if provided != self.descriptors {
            return Err(CheckpointBlockManifestError::Corrupt(
                "verified descriptor roots differ from manifest",
            ));
        }
        Ok(())
    }

    /// Syntactic construction from a table identity, descriptor references and
    /// an already-known namespace list. Binding a real generation must use
    /// [`Self::from_table_and_descriptors`], and selecting a decoded manifest
    /// must call [`Self::verify`] or the internal retained metadata verifier.
    fn new(
        generation: u64,
        source_commit_epoch: u64,
        table: ObjectReference,
        descriptors: Vec<CheckpointBlockDescriptorReference>,
        spill_namespaces: Vec<Sha256Digest>,
    ) -> Result<Self, CheckpointBlockManifestError> {
        let manifest = Self {
            generation,
            source_commit_epoch,
            table,
            descriptors,
            spill_namespaces,
        };
        manifest.validate()?;
        Ok(manifest)
    }

    /// Table-only syntactic binding. It derives the sorted spill namespace
    /// closure but binds no descriptor roots; selection must reject it once
    /// the table contains blocks.
    pub fn from_table(
        generation: u64,
        source_commit_epoch: u64,
        table: &CheckpointBlockTable,
    ) -> Result<Self, CheckpointBlockManifestError> {
        let reference = table.object_reference()?;
        Self::new(
            generation,
            source_commit_epoch,
            reference,
            Vec::new(),
            derived_spill_namespaces(table),
        )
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
    ) -> Result<Self, CheckpointBlockManifestError> {
        let reference = table.object_reference()?;
        let descriptors = validated_descriptor_set(store, reference, table, descriptors)?;
        Self::new(
            generation,
            source_commit_epoch,
            reference,
            descriptors,
            derived_spill_namespaces(table),
        )
    }

    /// Verifies that this binding names the supplied authenticated table and
    /// that its spill namespace closure is exactly the table's closure.
    pub fn verify_table(
        &self,
        table: &CheckpointBlockTable,
    ) -> Result<(), CheckpointBlockManifestError> {
        let reference = table.object_reference()?;
        if reference != self.table {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest table identity does not match the supplied table",
            ));
        }
        if self.block_count() != table.entries().len() as u64 {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest block count does not match the supplied table",
            ));
        }
        if self.spill_namespaces != derived_spill_namespaces(table) {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest spill namespaces do not match the bound table",
            ));
        }
        Ok(())
    }

    /// Verifies the table, the per-kind descriptor roots and the spill closure
    /// against authenticated objects. This is the mandatory selection check.
    pub fn verify(
        &self,
        store: &ImmutableObjectStore,
        table: &CheckpointBlockTable,
    ) -> Result<(), CheckpointBlockManifestError> {
        self.verify_table(table)?;
        let expected =
            validated_descriptor_set(store, self.table, table, self.descriptors.clone())?;
        if expected != self.descriptors {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest descriptor set does not match the bound table",
            ));
        }
        Ok(())
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn source_commit_epoch(&self) -> u64 {
        self.source_commit_epoch
    }

    pub fn table(&self) -> ObjectReference {
        self.table
    }

    pub fn descriptors(&self) -> &[CheckpointBlockDescriptorReference] {
        &self.descriptors
    }

    pub fn spill_namespaces(&self) -> &[Sha256Digest] {
        &self.spill_namespaces
    }

    /// Number of blocks named by the bound table, derived from its encoded
    /// length and fixed entry size.
    pub fn block_count(&self) -> u64 {
        (self.table.byte_length - EMPTY_TABLE_BYTES) / BLOCK_TABLE_ENTRY_BYTES as u64
    }

    pub fn object_reference(&self) -> Result<ObjectReference, CheckpointBlockManifestError> {
        let encoded = encode(self)?;
        Ok(ObjectReference::for_bytes(
            ObjectKind::CheckpointBlockManifest,
            BLOCK_MANIFEST_FORMAT_VERSION,
            &encoded,
        ))
    }

    fn validate(&self) -> Result<(), CheckpointBlockManifestError> {
        if self.table.sha256.as_bytes() == &[0; SHA256_BYTES] {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest table digest is empty",
            ));
        }
        if self.table.kind != ObjectKind::CheckpointBlockTable {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest table is not a block table",
            ));
        }
        if self.table.format_version != BLOCK_TABLE_FORMAT_VERSION {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest table format version is unsupported",
            ));
        }
        if !(EMPTY_TABLE_BYTES..=MAX_CHECKPOINT_BLOCK_TABLE_BYTES).contains(&self.table.byte_length)
        {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest table length is outside the table bounds",
            ));
        }
        if !(self.table.byte_length - EMPTY_TABLE_BYTES)
            .is_multiple_of(BLOCK_TABLE_ENTRY_BYTES as u64)
        {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest table length is not entry aligned",
            ));
        }
        if self.descriptors.len() > MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS {
            return Err(CheckpointBlockManifestError::TooManyDescriptors {
                count: self.descriptors.len(),
                max: MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS,
            });
        }
        let mut previous_kind = None;
        for descriptor in &self.descriptors {
            if previous_kind.is_some_and(|previous| descriptor.kind as u8 <= previous) {
                return Err(CheckpointBlockManifestError::Corrupt(
                    "checkpoint block manifest descriptors are not strictly ordered by kind",
                ));
            }
            previous_kind = Some(descriptor.kind as u8);
            validate_descriptor_reference(descriptor.reference)?;
        }
        if self.spill_namespaces.len() > MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES {
            return Err(CheckpointBlockManifestError::TooManySpillNamespaces {
                count: self.spill_namespaces.len(),
                max: MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES,
            });
        }
        let block_count = self.block_count();
        if self.spill_namespaces.len() as u64 > block_count {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest names more spill namespaces than blocks",
            ));
        }
        let mut previous = None;
        for namespace in &self.spill_namespaces {
            if namespace.as_bytes() == &[0; SHA256_BYTES] {
                return Err(CheckpointBlockManifestError::Corrupt(
                    "checkpoint block manifest has an empty spill namespace",
                ));
            }
            if previous.is_some_and(|previous| *namespace <= previous) {
                return Err(CheckpointBlockManifestError::Corrupt(
                    "checkpoint block manifest spill namespaces are not strictly increasing",
                ));
            }
            previous = Some(*namespace);
        }
        Ok(())
    }
}

fn validate_descriptor_reference(
    reference: ObjectReference,
) -> Result<(), CheckpointBlockManifestError> {
    if reference.kind != ObjectKind::CheckpointBlockDescriptor
        || reference.format_version != BLOCK_DESCRIPTOR_FORMAT_VERSION
        || reference.byte_length < MINIMUM_DESCRIPTOR_ROOT_BYTES
        || reference.byte_length > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES
        || reference.sha256.as_bytes() == &[0; SHA256_BYTES]
    {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest descriptor reference is outside the descriptor bounds",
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
            .insert(descriptor.kind, descriptor.reference)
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

fn derived_spill_namespaces(table: &CheckpointBlockTable) -> Vec<Sha256Digest> {
    table
        .entries()
        .iter()
        .filter_map(|entry| entry.spill_namespace)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

pub fn encode(manifest: &CheckpointBlockManifest) -> Result<Vec<u8>, CheckpointBlockManifestError> {
    manifest.validate()?;
    let namespace_count = u32::try_from(manifest.spill_namespaces.len()).map_err(|_| {
        CheckpointBlockManifestError::TooManySpillNamespaces {
            count: manifest.spill_namespaces.len(),
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES,
        }
    })?;
    let descriptor_count = u32::try_from(manifest.descriptors.len()).map_err(|_| {
        CheckpointBlockManifestError::TooManyDescriptors {
            count: manifest.descriptors.len(),
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS,
        }
    })?;
    let total = BLOCK_MANIFEST_HEADER_BYTES
        .checked_add(
            manifest
                .descriptors
                .len()
                .checked_mul(BLOCK_MANIFEST_DESCRIPTOR_BYTES)
                .ok_or(CheckpointBlockManifestError::TooLarge {
                    bytes: u64::MAX,
                    max: MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES,
                })?,
        )
        .and_then(|bytes| {
            bytes.checked_add(
                manifest
                    .spill_namespaces
                    .len()
                    .checked_mul(BLOCK_MANIFEST_NAMESPACE_BYTES)?,
            )
        })
        .and_then(|bytes| bytes.checked_add(BLOCK_MANIFEST_DIGEST_BYTES))
        .ok_or(CheckpointBlockManifestError::TooLarge {
            bytes: u64::MAX,
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES,
        })?;
    if total as u64 > MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES {
        return Err(CheckpointBlockManifestError::TooLarge {
            bytes: total as u64,
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES,
        });
    }

    let mut encoded = Vec::with_capacity(total);
    encoded.extend_from_slice(BLOCK_MANIFEST_MAGIC);
    encoded.extend_from_slice(&BLOCK_MANIFEST_FORMAT_VERSION.to_le_bytes());
    encoded.extend_from_slice(&0u16.to_le_bytes());
    encoded.extend_from_slice(&namespace_count.to_le_bytes());
    encoded.extend_from_slice(&descriptor_count.to_le_bytes());
    encoded.extend_from_slice(&0u32.to_le_bytes());
    encoded.extend_from_slice(&manifest.generation.to_le_bytes());
    encoded.extend_from_slice(&manifest.source_commit_epoch.to_le_bytes());
    encoded.extend_from_slice(&manifest.table.format_version.to_le_bytes());
    encoded.push(manifest.table.kind as u8);
    encoded.push(0);
    encoded.extend_from_slice(&manifest.table.byte_length.to_le_bytes());
    encoded.extend_from_slice(manifest.table.sha256.as_bytes());
    debug_assert_eq!(encoded.len(), BLOCK_MANIFEST_HEADER_BYTES);
    for descriptor in &manifest.descriptors {
        encoded.push(descriptor.kind as u8);
        encoded.push(0);
        encoded.extend_from_slice(&descriptor.reference.format_version.to_le_bytes());
        encoded.extend_from_slice(&descriptor.reference.byte_length.to_le_bytes());
        encoded.extend_from_slice(descriptor.reference.sha256.as_bytes());
    }
    for namespace in &manifest.spill_namespaces {
        encoded.extend_from_slice(namespace.as_bytes());
    }
    let mut hasher = IntegrityHasher::new();
    hasher.update(&encoded);
    encoded.extend_from_slice(hasher.finish().sha256.as_bytes());
    Ok(encoded)
}

pub fn decode(encoded: &[u8]) -> Result<CheckpointBlockManifest, CheckpointBlockManifestError> {
    if let hawdb_core::VersionedMagic::Newer(found) =
        hawdb_core::parse_versioned_magic(b"SKNBMF", 2, encoded, 1)
    {
        return Err(CheckpointBlockManifestError::UnsupportedFormat(
            hawdb_core::StorageFormatError::unsupported_version(
                hawdb_core::CHECKPOINT_BLOCK_MANIFEST_FORMAT,
                found,
                1,
            ),
        ));
    }
    if encoded.len() < BLOCK_MANIFEST_HEADER_BYTES + BLOCK_MANIFEST_DIGEST_BYTES {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest is shorter than its header and digest",
        ));
    }
    if &encoded[..8] != BLOCK_MANIFEST_MAGIC {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest magic is invalid",
        ));
    }
    let format_version =
        u16::from_le_bytes(encoded[8..10].try_into().expect("fixed manifest version"));
    if format_version != BLOCK_MANIFEST_FORMAT_VERSION {
        return Err(CheckpointBlockManifestError::UnsupportedVersion {
            found: format_version,
            supported: BLOCK_MANIFEST_FORMAT_VERSION,
        });
    }
    let reserved = u16::from_le_bytes(encoded[10..12].try_into().expect("fixed manifest reserved"));
    if reserved != 0 {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest has reserved header bytes set",
        ));
    }
    let namespace_count =
        u32::from_le_bytes(encoded[12..16].try_into().expect("fixed namespace count"));
    let namespace_count = usize::try_from(namespace_count).map_err(|_| {
        CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest namespace count overflows usize",
        )
    })?;
    if namespace_count > MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES {
        return Err(CheckpointBlockManifestError::TooManySpillNamespaces {
            count: namespace_count,
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES,
        });
    }
    let descriptor_count =
        u32::from_le_bytes(encoded[16..20].try_into().expect("fixed descriptor count"));
    let descriptor_count = usize::try_from(descriptor_count).map_err(|_| {
        CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest descriptor count overflows usize",
        )
    })?;
    if descriptor_count > MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS {
        return Err(CheckpointBlockManifestError::TooManyDescriptors {
            count: descriptor_count,
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS,
        });
    }
    if u32::from_le_bytes(encoded[20..24].try_into().expect("fixed reserved u32")) != 0 {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest has reserved header bytes set",
        ));
    }
    let total = BLOCK_MANIFEST_HEADER_BYTES
        .checked_add(
            descriptor_count
                .checked_mul(BLOCK_MANIFEST_DESCRIPTOR_BYTES)
                .ok_or(CheckpointBlockManifestError::Corrupt(
                    "checkpoint block manifest length overflows usize",
                ))?,
        )
        .and_then(|bytes| {
            bytes.checked_add(namespace_count.checked_mul(BLOCK_MANIFEST_NAMESPACE_BYTES)?)
        })
        .and_then(|bytes| bytes.checked_add(BLOCK_MANIFEST_DIGEST_BYTES))
        .ok_or(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest length overflows usize",
        ))?;
    if total != encoded.len() {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest length does not match its descriptor and namespace counts",
        ));
    }
    if total as u64 > MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES {
        return Err(CheckpointBlockManifestError::TooLarge {
            bytes: total as u64,
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES,
        });
    }
    let content_len = total - BLOCK_MANIFEST_DIGEST_BYTES;
    let mut hasher = IntegrityHasher::new();
    hasher.update(&encoded[..content_len]);
    let expected = hasher.finish().sha256;
    let actual = Sha256Digest::from_bytes(
        encoded[content_len..]
            .try_into()
            .expect("fixed manifest digest"),
    );
    if expected != actual {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest digest is invalid",
        ));
    }

    let generation = u64::from_le_bytes(
        encoded[24..32]
            .try_into()
            .expect("fixed manifest generation"),
    );
    let source_commit_epoch = u64::from_le_bytes(
        encoded[32..40]
            .try_into()
            .expect("fixed source commit epoch"),
    );
    let table_format_version =
        u16::from_le_bytes(encoded[40..42].try_into().expect("fixed table version"));
    let table_kind = encoded[42];
    if table_kind != ObjectKind::CheckpointBlockTable as u8 {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest table kind is invalid",
        ));
    }
    if encoded[43] != 0 {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest has reserved table bytes set",
        ));
    }
    let table_byte_length =
        u64::from_le_bytes(encoded[44..52].try_into().expect("fixed table length"));
    let table_sha256 = Sha256Digest::from_bytes(
        encoded[52..84]
            .try_into()
            .expect("fixed table identity digest"),
    );
    let table = ObjectReference {
        kind: ObjectKind::CheckpointBlockTable,
        format_version: table_format_version,
        byte_length: table_byte_length,
        sha256: table_sha256,
    };

    let mut descriptors = Vec::with_capacity(descriptor_count);
    let mut offset = BLOCK_MANIFEST_HEADER_BYTES;
    for _ in 0..descriptor_count {
        let end = offset + BLOCK_MANIFEST_DESCRIPTOR_BYTES;
        let entry = &encoded[offset..end];
        let kind = CheckpointBlockKind::try_from(entry[0]).map_err(|_| {
            CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest descriptor kind is invalid",
            )
        })?;
        if entry[1] != 0 {
            return Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest descriptor has reserved bytes set",
            ));
        }
        descriptors.push(CheckpointBlockDescriptorReference::new(
            kind,
            ObjectReference {
                kind: ObjectKind::CheckpointBlockDescriptor,
                format_version: u16::from_le_bytes(
                    entry[2..4].try_into().expect("fixed descriptor version"),
                ),
                byte_length: u64::from_le_bytes(
                    entry[4..12].try_into().expect("fixed descriptor length"),
                ),
                sha256: Sha256Digest::from_bytes(
                    entry[12..44].try_into().expect("fixed descriptor digest"),
                ),
            },
        ));
        offset = end;
    }
    let mut spill_namespaces = Vec::with_capacity(namespace_count);
    for _ in 0..namespace_count {
        let end = offset + BLOCK_MANIFEST_NAMESPACE_BYTES;
        spill_namespaces.push(Sha256Digest::from_bytes(
            encoded[offset..end]
                .try_into()
                .expect("fixed spill namespace digest"),
        ));
        offset = end;
    }
    debug_assert_eq!(offset, content_len);
    CheckpointBlockManifest::new(
        generation,
        source_commit_epoch,
        table,
        descriptors,
        spill_namespaces,
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod version_tests {
    use super::*;

    #[test]
    fn newer_checkpoint_block_manifest_magic_returns_typed_unsupported_format() {
        let error = decode(b"SKNBMF02").expect_err("SKNBMF02 must refuse");
        assert!(matches!(
            error,
            CheckpointBlockManifestError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::CHECKPOINT_BLOCK_MANIFEST_FORMAT,
                    found: 2,
                    supported: 1,
                }
            )
        ));
    }
}
