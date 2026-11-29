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
//! binds the generation, source commit epoch, the ordered block table (which
//! also carries the key-range-to-block descriptor in Phase 1) and the sorted
//! set of immutable spill namespaces referenced by those blocks.
//!
//! The codec is syntactic: [`decode`] authenticates the object bytes but cannot
//! inspect the referenced table. Callers binding a generation must use
//! [`CheckpointBlockManifest::from_table`], and callers selecting a decoded
//! manifest must call [`CheckpointBlockManifest::verify_table`] with the
//! authenticated table before publishing or traversing it.
//!
//! The binding does not contain data blocks and is not selected by production
//! checkpoint writing or reads yet. Manifest selection, canonical writer and
//! reader integration, reclamation roots and the persistent-format selection
//! remain Phase 1B work in #2020.

use crate::checkpoint_block_table::{
    CheckpointBlockTable, CheckpointBlockTableError, BLOCK_TABLE_DIGEST_BYTES,
    BLOCK_TABLE_ENTRY_BYTES, BLOCK_TABLE_FORMAT_VERSION, BLOCK_TABLE_HEADER_BYTES,
    MAX_CHECKPOINT_BLOCK_TABLE_BYTES,
};
use crate::immutable_object::{ObjectKind, ObjectReference};
use hawdb_integrity::{IntegrityHasher, Sha256Digest, SHA256_BYTES};
use std::collections::BTreeSet;
use std::fmt::{self, Display, Formatter};

pub const BLOCK_MANIFEST_MAGIC: &[u8; 8] = b"SKNBMF01";
pub const BLOCK_MANIFEST_FORMAT_VERSION: u16 = 1;
pub const BLOCK_MANIFEST_HEADER_BYTES: usize = 76;
pub const BLOCK_MANIFEST_NAMESPACE_BYTES: usize = SHA256_BYTES;
pub const BLOCK_MANIFEST_DIGEST_BYTES: usize = SHA256_BYTES;
pub const MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES: u64 = 1024 * 1024;
pub const MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES: usize = (MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES
    as usize
    - BLOCK_MANIFEST_HEADER_BYTES
    - BLOCK_MANIFEST_DIGEST_BYTES)
    / BLOCK_MANIFEST_NAMESPACE_BYTES;

const EMPTY_TABLE_BYTES: u64 = (BLOCK_TABLE_HEADER_BYTES + BLOCK_TABLE_DIGEST_BYTES) as u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointBlockManifest {
    generation: u64,
    source_commit_epoch: u64,
    table: ObjectReference,
    spill_namespaces: Vec<Sha256Digest>,
}

impl CheckpointBlockManifest {
    /// Syntactic construction from a table identity and an already-known
    /// namespace list. Binding a real generation must use [`Self::from_table`]
    /// so the namespace closure is derived from the table, and selecting a
    /// decoded manifest must call [`Self::verify_table`].
    fn new(
        generation: u64,
        source_commit_epoch: u64,
        table: ObjectReference,
        spill_namespaces: Vec<Sha256Digest>,
    ) -> Result<Self, CheckpointBlockManifestError> {
        let manifest = Self {
            generation,
            source_commit_epoch,
            table,
            spill_namespaces,
        };
        manifest.validate()?;
        Ok(manifest)
    }

    /// Checked binding: derives the sorted spill namespace closure from the
    /// table entries and binds the table's content identity.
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

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn source_commit_epoch(&self) -> u64 {
        self.source_commit_epoch
    }

    pub fn table(&self) -> ObjectReference {
        self.table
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckpointBlockManifestError {
    UnsupportedVersion { found: u16, supported: u16 },
    Corrupt(&'static str),
    TooManySpillNamespaces { count: usize, max: usize },
    TooLarge { bytes: u64, max: u64 },
    Table(CheckpointBlockTableError),
}

impl Display for CheckpointBlockManifestError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion { found, supported } => write!(
                formatter,
                "checkpoint block manifest format version {found} is unsupported; supported version is {supported}"
            ),
            Self::Corrupt(message) => formatter.write_str(message),
            Self::TooManySpillNamespaces { count, max } => write!(
                formatter,
                "checkpoint block manifest names {count} spill namespaces, exceeding its {max}-namespace limit"
            ),
            Self::TooLarge { bytes, max } => write!(
                formatter,
                "checkpoint block manifest uses {bytes} bytes, exceeding its {max}-byte limit"
            ),
            Self::Table(error) => Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for CheckpointBlockManifestError {}

impl From<CheckpointBlockTableError> for CheckpointBlockManifestError {
    fn from(error: CheckpointBlockTableError) -> Self {
        Self::Table(error)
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
    let total = BLOCK_MANIFEST_HEADER_BYTES
        .checked_add(
            manifest
                .spill_namespaces
                .len()
                .checked_mul(BLOCK_MANIFEST_NAMESPACE_BYTES)
                .ok_or(CheckpointBlockManifestError::TooLarge {
                    bytes: u64::MAX,
                    max: MAX_CHECKPOINT_BLOCK_MANIFEST_BYTES,
                })?,
        )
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
    encoded.extend_from_slice(&manifest.generation.to_le_bytes());
    encoded.extend_from_slice(&manifest.source_commit_epoch.to_le_bytes());
    encoded.extend_from_slice(&manifest.table.format_version.to_le_bytes());
    encoded.push(manifest.table.kind as u8);
    encoded.push(0);
    encoded.extend_from_slice(&manifest.table.byte_length.to_le_bytes());
    encoded.extend_from_slice(manifest.table.sha256.as_bytes());
    debug_assert_eq!(encoded.len(), BLOCK_MANIFEST_HEADER_BYTES);
    for namespace in &manifest.spill_namespaces {
        encoded.extend_from_slice(namespace.as_bytes());
    }
    let mut hasher = IntegrityHasher::new();
    hasher.update(&encoded);
    encoded.extend_from_slice(hasher.finish().sha256.as_bytes());
    Ok(encoded)
}

pub fn decode(encoded: &[u8]) -> Result<CheckpointBlockManifest, CheckpointBlockManifestError> {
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
    let total = BLOCK_MANIFEST_HEADER_BYTES
        .checked_add(
            namespace_count
                .checked_mul(BLOCK_MANIFEST_NAMESPACE_BYTES)
                .ok_or(CheckpointBlockManifestError::Corrupt(
                    "checkpoint block manifest length overflows usize",
                ))?,
        )
        .and_then(|bytes| bytes.checked_add(BLOCK_MANIFEST_DIGEST_BYTES))
        .ok_or(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest length overflows usize",
        ))?;
    if total != encoded.len() {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest length does not match its namespace count",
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
        encoded[16..24]
            .try_into()
            .expect("fixed manifest generation"),
    );
    let source_commit_epoch = u64::from_le_bytes(
        encoded[24..32]
            .try_into()
            .expect("fixed source commit epoch"),
    );
    let table_format_version =
        u16::from_le_bytes(encoded[32..34].try_into().expect("fixed table version"));
    let table_kind = encoded[34];
    if table_kind != ObjectKind::CheckpointBlockTable as u8 {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest table kind is invalid",
        ));
    }
    if encoded[35] != 0 {
        return Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest has reserved table bytes set",
        ));
    }
    let table_byte_length =
        u64::from_le_bytes(encoded[36..44].try_into().expect("fixed table length"));
    let table_sha256 = Sha256Digest::from_bytes(
        encoded[44..76]
            .try_into()
            .expect("fixed table identity digest"),
    );
    let table = ObjectReference {
        kind: ObjectKind::CheckpointBlockTable,
        format_version: table_format_version,
        byte_length: table_byte_length,
        sha256: table_sha256,
    };
    let mut spill_namespaces = Vec::with_capacity(namespace_count);
    for index in 0..namespace_count {
        let start = BLOCK_MANIFEST_HEADER_BYTES + index * BLOCK_MANIFEST_NAMESPACE_BYTES;
        let end = start + BLOCK_MANIFEST_NAMESPACE_BYTES;
        spill_namespaces.push(Sha256Digest::from_bytes(
            encoded[start..end]
                .try_into()
                .expect("fixed spill namespace digest"),
        ));
    }
    CheckpointBlockManifest::new(generation, source_commit_epoch, table, spill_namespaces)
}

#[cfg(test)]
mod tests;
