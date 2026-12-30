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

//! Pure zero-I/O generation manifest vNext codec (`SKNBMF01` v2) for
//! block-based canonical checkpoints.
//!
//! Store-backed descriptor verification and publication receipt binding live
//! in `hawdb_storage::checkpoint_block_manifest`.

use crate::checkpoint_block::CheckpointBlockKind;
use crate::checkpoint_block_descriptor::{
    CheckpointBlockDescriptorCodecError, BLOCK_DESCRIPTOR_DIGEST_BYTES,
    BLOCK_DESCRIPTOR_FORMAT_VERSION, BLOCK_DESCRIPTOR_ROOT_HEADER_BYTES,
    MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES,
};
use crate::checkpoint_block_table::{
    CheckpointBlockTable, CheckpointBlockTableError, BLOCK_TABLE_DIGEST_BYTES,
    BLOCK_TABLE_ENTRY_BYTES, BLOCK_TABLE_FORMAT_VERSION, BLOCK_TABLE_HEADER_BYTES,
    MAX_CHECKPOINT_BLOCK_TABLE_BYTES,
};
use hawdb_integrity::{IntegrityHasher, Sha256Digest, SHA256_BYTES};
use hawdb_storage_contracts::{ObjectKind, ObjectReference};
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

impl CheckpointBlockManifest {
    /// Syntactic construction from a table identity, descriptor references and
    /// an already-known namespace list. Callers binding a real generation must
    /// validate descriptor roots against the authenticated table and store.
    #[doc(hidden)]
    pub fn from_parts(
        generation: u64,
        source_commit_epoch: u64,
        table: ObjectReference,
        descriptors: Vec<CheckpointBlockDescriptorReference>,
        spill_namespaces: Vec<Sha256Digest>,
    ) -> Result<Self, CheckpointBlockManifestCodecError> {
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
    ) -> Result<Self, CheckpointBlockManifestCodecError> {
        let reference = table.object_reference()?;
        Self::from_parts(
            generation,
            source_commit_epoch,
            reference,
            Vec::new(),
            derived_spill_namespaces(table),
        )
    }

    /// Verifies that this binding names the supplied authenticated table and
    /// that its spill namespace closure is exactly the table's closure.
    pub fn verify_table(
        &self,
        table: &CheckpointBlockTable,
    ) -> Result<(), CheckpointBlockManifestCodecError> {
        let reference = table.object_reference()?;
        if reference != self.table {
            return Err(CheckpointBlockManifestCodecError::Corrupt(
                "checkpoint block manifest table identity does not match the supplied table",
            ));
        }
        if self.block_count() != table.entries().len() as u64 {
            return Err(CheckpointBlockManifestCodecError::Corrupt(
                "checkpoint block manifest block count does not match the supplied table",
            ));
        }
        if !spill_namespaces_match(&self.spill_namespaces, table) {
            return Err(CheckpointBlockManifestCodecError::Corrupt(
                "checkpoint block manifest spill namespaces do not match the bound table",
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

    pub fn object_reference(&self) -> Result<ObjectReference, CheckpointBlockManifestCodecError> {
        let encoded = encode(self)?;
        Ok(ObjectReference::for_bytes(
            ObjectKind::CheckpointBlockManifest,
            BLOCK_MANIFEST_FORMAT_VERSION,
            &encoded,
        ))
    }

    fn validate(&self) -> Result<(), CheckpointBlockManifestCodecError> {
        if self.table.sha256.as_bytes() == &[0; SHA256_BYTES] {
            return Err(CheckpointBlockManifestCodecError::Corrupt(
                "checkpoint block manifest table digest is empty",
            ));
        }
        if self.table.kind != ObjectKind::CheckpointBlockTable {
            return Err(CheckpointBlockManifestCodecError::Corrupt(
                "checkpoint block manifest table is not a block table",
            ));
        }
        if self.table.format_version != BLOCK_TABLE_FORMAT_VERSION {
            return Err(CheckpointBlockManifestCodecError::Corrupt(
                "checkpoint block manifest table format version is unsupported",
            ));
        }
        if !(EMPTY_TABLE_BYTES..=MAX_CHECKPOINT_BLOCK_TABLE_BYTES).contains(&self.table.byte_length)
        {
            return Err(CheckpointBlockManifestCodecError::Corrupt(
                "checkpoint block manifest table length is outside the table bounds",
            ));
        }
        if !(self.table.byte_length - EMPTY_TABLE_BYTES)
            .is_multiple_of(BLOCK_TABLE_ENTRY_BYTES as u64)
        {
            return Err(CheckpointBlockManifestCodecError::Corrupt(
                "checkpoint block manifest table length is not entry aligned",
            ));
        }
        if self.descriptors.len() > MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS {
            return Err(CheckpointBlockManifestCodecError::TooManyDescriptors {
                count: self.descriptors.len(),
                max: MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS,
            });
        }
        let mut previous_kind = None;
        for descriptor in &self.descriptors {
            if previous_kind.is_some_and(|previous| descriptor.kind as u8 <= previous) {
                return Err(CheckpointBlockManifestCodecError::Corrupt(
                    "checkpoint block manifest descriptors are not strictly ordered by kind",
                ));
            }
            previous_kind = Some(descriptor.kind as u8);
            validate_descriptor_reference(descriptor.reference)?;
        }
        if self.spill_namespaces.len() > MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES {
            return Err(CheckpointBlockManifestCodecError::TooManySpillNamespaces {
                count: self.spill_namespaces.len(),
                max: MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES,
            });
        }
        let block_count = self.block_count();
        if self.spill_namespaces.len() as u64 > block_count {
            return Err(CheckpointBlockManifestCodecError::Corrupt(
                "checkpoint block manifest names more spill namespaces than blocks",
            ));
        }
        let mut previous = None;
        for namespace in &self.spill_namespaces {
            if namespace.as_bytes() == &[0; SHA256_BYTES] {
                return Err(CheckpointBlockManifestCodecError::Corrupt(
                    "checkpoint block manifest has an empty spill namespace",
                ));
            }
            if previous.is_some_and(|previous| *namespace <= previous) {
                return Err(CheckpointBlockManifestCodecError::Corrupt(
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
) -> Result<(), CheckpointBlockManifestCodecError> {
    if reference.kind != ObjectKind::CheckpointBlockDescriptor
        || reference.format_version != BLOCK_DESCRIPTOR_FORMAT_VERSION
        || reference.byte_length < MINIMUM_DESCRIPTOR_ROOT_BYTES
        || reference.byte_length > MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES
        || reference.sha256.as_bytes() == &[0; SHA256_BYTES]
    {
        return Err(CheckpointBlockManifestCodecError::Corrupt(
            "checkpoint block manifest descriptor reference is outside the descriptor bounds",
        ));
    }
    Ok(())
}

fn spill_namespaces_match(expected: &[Sha256Digest], table: &CheckpointBlockTable) -> bool {
    if expected.len() > u64::BITS as usize {
        return expected == derived_spill_namespaces(table);
    }
    let mut seen = 0u64;
    let mut last: Option<Sha256Digest> = None;
    for namespace in table
        .entries()
        .iter()
        .filter_map(|entry| entry.spill_namespace)
    {
        if last == Some(namespace) {
            continue;
        }
        let Some(index) = (if expected.len() <= 32 {
            // `==` on `[u8; 32]` avoids 3-way `Ord::cmp` (`memcmp`) per probe.
            expected
                .iter()
                .position(|candidate| *candidate == namespace)
        } else {
            expected.binary_search(&namespace).ok()
        }) else {
            return false;
        };
        seen |= 1u64 << index;
        last = Some(namespace);
    }
    let full_mask = if expected.len() == u64::BITS as usize {
        u64::MAX
    } else {
        (1u64 << expected.len()) - 1
    };
    seen == full_mask
}

#[doc(hidden)]
pub fn derived_spill_namespaces(table: &CheckpointBlockTable) -> Vec<Sha256Digest> {
    const LINEAR_DEDUP_LIMIT: usize = 32;
    let entries = table.entries();
    let mut namespaces: Vec<Sha256Digest> = Vec::new();
    let mut sorted = true;
    for (idx, entry) in entries.iter().enumerate() {
        let Some(namespace) = entry.spill_namespace else {
            continue;
        };
        if namespaces.last() == Some(&namespace) {
            continue;
        }
        if namespaces.len() < LINEAR_DEDUP_LIMIT {
            if !namespaces.contains(&namespace) {
                if namespaces.is_empty() {
                    namespaces.reserve((entries.len() - idx).min(16));
                } else if namespaces.last().is_some_and(|prev| namespace < *prev) {
                    sorted = false;
                }
                namespaces.push(namespace);
            }
            continue;
        }
        if sorted && namespaces.last().is_some_and(|prev| namespace < *prev) {
            sorted = false;
        }
        namespaces.push(namespace);
    }
    if !sorted {
        namespaces.sort_unstable();
    }
    namespaces.dedup();
    namespaces
}

#[derive(Debug)]
pub enum CheckpointBlockManifestCodecError {
    UnsupportedVersion { found: u16, supported: u16 },
    UnsupportedFormat(hawdb_core::StorageFormatError),
    Corrupt(&'static str),
    TooManyDescriptors { count: usize, max: usize },
    TooManySpillNamespaces { count: usize, max: usize },
    TooLarge { bytes: u64, max: u64 },
    Table(CheckpointBlockTableError),
    Descriptor(CheckpointBlockDescriptorCodecError),
}

impl Display for CheckpointBlockManifestCodecError {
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

impl std::error::Error for CheckpointBlockManifestCodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnsupportedFormat(error) => Some(error),
            Self::Table(error) => Some(error),
            Self::Descriptor(error) => Some(error),
            _ => None,
        }
    }
}

impl From<CheckpointBlockTableError> for CheckpointBlockManifestCodecError {
    fn from(error: CheckpointBlockTableError) -> Self {
        Self::Table(error)
    }
}

impl From<CheckpointBlockDescriptorCodecError> for CheckpointBlockManifestCodecError {
    fn from(error: CheckpointBlockDescriptorCodecError) -> Self {
        Self::Descriptor(error)
    }
}

pub fn encode(
    manifest: &CheckpointBlockManifest,
) -> Result<Vec<u8>, CheckpointBlockManifestCodecError> {
    manifest.validate()?;
    let namespace_count = u32::try_from(manifest.spill_namespaces.len()).map_err(|_| {
        CheckpointBlockManifestCodecError::TooManySpillNamespaces {
            count: manifest.spill_namespaces.len(),
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES,
        }
    })?;
    let descriptor_count = u32::try_from(manifest.descriptors.len()).map_err(|_| {
        CheckpointBlockManifestCodecError::TooManyDescriptors {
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
                .ok_or(CheckpointBlockManifestCodecError::TooLarge {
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
        .ok_or(CheckpointBlockManifestCodecError::TooLarge {
            bytes: u64::MAX,
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES,
        })?;
    if total as u64 > MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES {
        return Err(CheckpointBlockManifestCodecError::TooLarge {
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

pub fn decode(
    encoded: &[u8],
) -> Result<CheckpointBlockManifest, CheckpointBlockManifestCodecError> {
    if let hawdb_core::VersionedMagic::Newer(found) =
        hawdb_core::parse_versioned_magic(b"SKNBMF", 2, encoded, 1)
    {
        return Err(CheckpointBlockManifestCodecError::UnsupportedFormat(
            hawdb_core::StorageFormatError::unsupported_version(
                hawdb_core::CHECKPOINT_BLOCK_MANIFEST_FORMAT,
                found,
                1,
            ),
        ));
    }
    if encoded.len() < BLOCK_MANIFEST_HEADER_BYTES + BLOCK_MANIFEST_DIGEST_BYTES {
        return Err(CheckpointBlockManifestCodecError::Corrupt(
            "checkpoint block manifest is shorter than its header and digest",
        ));
    }
    if &encoded[..8] != BLOCK_MANIFEST_MAGIC {
        return Err(CheckpointBlockManifestCodecError::Corrupt(
            "checkpoint block manifest magic is invalid",
        ));
    }
    let format_version =
        u16::from_le_bytes(encoded[8..10].try_into().expect("fixed manifest version"));
    if format_version != BLOCK_MANIFEST_FORMAT_VERSION {
        return Err(CheckpointBlockManifestCodecError::UnsupportedVersion {
            found: format_version,
            supported: BLOCK_MANIFEST_FORMAT_VERSION,
        });
    }
    let reserved = u16::from_le_bytes(encoded[10..12].try_into().expect("fixed manifest reserved"));
    if reserved != 0 {
        return Err(CheckpointBlockManifestCodecError::Corrupt(
            "checkpoint block manifest has reserved header bytes set",
        ));
    }
    let namespace_count =
        u32::from_le_bytes(encoded[12..16].try_into().expect("fixed namespace count"));
    let namespace_count = usize::try_from(namespace_count).map_err(|_| {
        CheckpointBlockManifestCodecError::Corrupt(
            "checkpoint block manifest namespace count overflows usize",
        )
    })?;
    if namespace_count > MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES {
        return Err(CheckpointBlockManifestCodecError::TooManySpillNamespaces {
            count: namespace_count,
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES,
        });
    }
    let descriptor_count =
        u32::from_le_bytes(encoded[16..20].try_into().expect("fixed descriptor count"));
    let descriptor_count = usize::try_from(descriptor_count).map_err(|_| {
        CheckpointBlockManifestCodecError::Corrupt(
            "checkpoint block manifest descriptor count overflows usize",
        )
    })?;
    if descriptor_count > MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS {
        return Err(CheckpointBlockManifestCodecError::TooManyDescriptors {
            count: descriptor_count,
            max: MAX_CHECKPOINT_BLOCK_MANIFEST_DESCRIPTORS,
        });
    }
    if u32::from_le_bytes(encoded[20..24].try_into().expect("fixed reserved u32")) != 0 {
        return Err(CheckpointBlockManifestCodecError::Corrupt(
            "checkpoint block manifest has reserved header bytes set",
        ));
    }
    let total = BLOCK_MANIFEST_HEADER_BYTES
        .checked_add(
            descriptor_count
                .checked_mul(BLOCK_MANIFEST_DESCRIPTOR_BYTES)
                .ok_or(CheckpointBlockManifestCodecError::Corrupt(
                    "checkpoint block manifest length overflows usize",
                ))?,
        )
        .and_then(|bytes| {
            bytes.checked_add(namespace_count.checked_mul(BLOCK_MANIFEST_NAMESPACE_BYTES)?)
        })
        .and_then(|bytes| bytes.checked_add(BLOCK_MANIFEST_DIGEST_BYTES))
        .ok_or(CheckpointBlockManifestCodecError::Corrupt(
            "checkpoint block manifest length overflows usize",
        ))?;
    if total != encoded.len() {
        return Err(CheckpointBlockManifestCodecError::Corrupt(
            "checkpoint block manifest length does not match its descriptor and namespace counts",
        ));
    }
    if total as u64 > MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES {
        return Err(CheckpointBlockManifestCodecError::TooLarge {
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
        return Err(CheckpointBlockManifestCodecError::Corrupt(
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
        return Err(CheckpointBlockManifestCodecError::Corrupt(
            "checkpoint block manifest table kind is invalid",
        ));
    }
    if encoded[43] != 0 {
        return Err(CheckpointBlockManifestCodecError::Corrupt(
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
            CheckpointBlockManifestCodecError::Corrupt(
                "checkpoint block manifest descriptor kind is invalid",
            )
        })?;
        if entry[1] != 0 {
            return Err(CheckpointBlockManifestCodecError::Corrupt(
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
    CheckpointBlockManifest::from_parts(
        generation,
        source_commit_epoch,
        table,
        descriptors,
        spill_namespaces,
    )
}

#[cfg(test)]
mod version_tests {
    use super::*;

    #[test]
    fn newer_checkpoint_block_manifest_magic_returns_typed_unsupported_format() {
        let error = decode(b"SKNBMF02").expect_err("SKNBMF02 must refuse");
        assert!(matches!(
            error,
            CheckpointBlockManifestCodecError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::CHECKPOINT_BLOCK_MANIFEST_FORMAT,
                    found: 2,
                    supported: 1,
                }
            )
        ));
    }

    #[test]
    fn derived_spill_namespaces_and_verify_table_match_btreeset_across_cardinalities() {
        use crate::checkpoint_block::{BLOCK_FORMAT_VERSION, MIN_CHECKPOINT_BLOCK_BYTES};
        use crate::checkpoint_block_table::CheckpointBlockEntry;
        use std::collections::BTreeSet;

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
        let make_table = |count: usize, unique: usize, scramble: usize| {
            let entries = (0..count)
                .map(|i| CheckpointBlockEntry {
                    kind: CheckpointBlockKind::CanonicalNodes,
                    bucket_start: (i as u64) * 2,
                    bucket_end: (i as u64) * 2 + 1,
                    first_key: (i as u64) * 2,
                    last_key: (i as u64) * 2 + 1,
                    part: 0,
                    record_count: 1,
                    block: ObjectReference {
                        kind: ObjectKind::CheckpointBlock,
                        format_version: BLOCK_FORMAT_VERSION,
                        byte_length: MIN_CHECKPOINT_BLOCK_BYTES,
                        sha256: digest(100_000 + i as u64),
                    },
                    spill_namespace: (unique > 0)
                        .then(|| digest(((i * scramble + 3) % unique) as u64)),
                })
                .collect();
            CheckpointBlockTable::new(entries).unwrap()
        };

        for (count, unique, scramble) in [
            (0, 0, 1),
            (12, 0, 1),
            (64, 1, 1),
            (120, 16, 7),
            (120, 32, 11),
            (180, 64, 13),
            (200, 128, 17),
        ] {
            let table = make_table(count, unique, scramble);
            let expected: Vec<Sha256Digest> = table
                .entries()
                .iter()
                .filter_map(|entry| entry.spill_namespace)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            assert_eq!(
                derived_spill_namespaces(&table),
                expected,
                "count={count} unique={unique}"
            );
            let manifest = CheckpointBlockManifest::from_table(1, 2, &table).unwrap();
            manifest.verify_table(&table).unwrap();
            if unique > 0 {
                let mut truncated = expected.clone();
                truncated.pop();
                let bad = CheckpointBlockManifest::from_parts(
                    1,
                    2,
                    table.object_reference().unwrap(),
                    Vec::new(),
                    truncated,
                )
                .unwrap();
                assert!(bad.verify_table(&table).is_err());
            }
        }
    }
}
