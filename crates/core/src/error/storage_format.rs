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

use std::fmt::{Display, Formatter};

// The `format` reported by `StorageFormatError`. Hosts that react differently
// to different formats compare `StorageFormatError::format()` against these
// constants, never against the message text.

/// The storage manifest and checkpoint `version` line (`hawdb-storage-v<N>`).
pub const STORAGE_MANIFEST_FORMAT: &str = "storage manifest";
/// Relational WAL and full-checkpoint envelopes.
pub const RELATIONAL_DURABLE_CODEC_FORMAT: &str = "relational durable codec";
/// Relational schema records, including materialized-view expression tags.
pub const RELATIONAL_SCHEMA_FORMAT: &str = "relational schema";
/// Relational row-page publications.
pub const RELATIONAL_ROW_PAGE_FORMAT: &str =
    "relational row-page format (recreate the development database)";
/// Relational checkpoint layouts this reader cannot open in the requested
/// residency or index configuration, such as checkpoints written without a
/// full-row relational file (#1737) or without a persistent relational index
/// generation required by Authoritative indexes.
pub const RELATIONAL_CHECKPOINT_LAYOUT_FORMAT: &str = "relational checkpoint layout";
/// Embedded append WAL records.
pub const APPEND_WAL_FORMAT: &str = "append WAL";
/// Logical dumps (`docs/LOGICAL_DUMP.md`).
pub const LOGICAL_DUMP_FORMAT: &str = "logical dump";
/// The search projection selector manifest
/// (`docs/SEARCH_PROJECTION_MANIFEST_VERSION.md`).
pub const SEARCH_PROJECTION_MANIFEST_FORMAT: &str = "search projection manifest";
/// The graph/relational WAL file header (`SKWALB<NN>`), refused before any
/// WAL record is read or any torn-tail repair is considered.
pub const WAL_FILE_FORMAT: &str = "WAL file";
/// Canonical adjacency artifact, CSR blocks, descriptors, and manifests.
pub const CANONICAL_ADJACENCY_FORMAT: &str = "canonical adjacency";
/// Canonical graph segment artifact, frames, descriptors, and manifests.
pub const CANONICAL_SEGMENT_FORMAT: &str = "canonical segment";
/// Branch catalog file header (`HBCATV<N>\0`).
pub const BRANCH_CATALOG_FORMAT: &str = "branch catalog";
/// Branch head file header (`HAWDBHEADV<N>\0`).
pub const BRANCH_HEAD_FORMAT: &str = "branch head";
/// Sealed root record header (`HAWDBROOTV<N>\0`).
pub const SEALED_ROOT_FORMAT: &str = "sealed root";
/// Branch root pin table header (`HAWPIN<NN>`).
pub const BRANCH_ROOT_PINS_FORMAT: &str = "branch root pins";
/// Branch abandonment quarantine manifest (`version`).
pub const BRANCH_ABANDONMENT_FORMAT: &str = "branch abandonment manifest";
/// WAL fence marker header (`HAWFENC<N>`).
pub const WAL_FENCE_FORMAT: &str = "WAL fence";
/// Append-table publication manifest (`SKAPMAN<N>`).
pub const APPEND_TABLE_MANIFEST_FORMAT: &str = "append table manifest";
/// Append-table segment header (`SKAPSEG<N>`).
pub const APPEND_TABLE_SEGMENT_FORMAT: &str = "append table segment";
/// Relational index shadow manifest and delta files (`SKRIDXM<N>`, `SKRIDXR<N>`, `SKRIDXD<N>`).
pub const RELATIONAL_INDEX_SHADOW_FORMAT: &str = "relational index shadow";
/// Relational row-page delta manifest and run files (`SKRDMF<NN>`, `SKRDLT<NN>`).
pub const RELATIONAL_DELTA_FORMAT: &str = "relational row-page delta";
/// Relational overflow envelopes and manifests (`SKOVFL<NN>`, `SKOVRM<NN>`).
pub const RELATIONAL_OVERFLOW_FORMAT: &str = "relational overflow";
/// Graph descriptor page header (`SKGDPG<NN>`).
pub const GRAPH_DESCRIPTOR_PAGE_FORMAT: &str = "graph descriptor page";
/// Graph descriptor reference run header (`SKGDRF<NN>`).
pub const GRAPH_DESCRIPTOR_REF_RUN_FORMAT: &str = "graph descriptor ref run";
/// Property projection artifacts, blocks, runs, and descriptors.
pub const PROPERTY_PROJECTION_FORMAT: &str = "property projection";
/// Property spill artifacts, blocks, and descriptors.
pub const PROPERTY_SPILL_FORMAT: &str = "property spill";
/// Immutable index page header (`SKINIDX<N>`).
pub const IMMUTABLE_INDEX_PAGE_FORMAT: &str = "immutable index page";
/// Checkpoint block header (`SKNBLK<NN>`).
pub const CHECKPOINT_BLOCK_FORMAT: &str = "checkpoint block";
/// Checkpoint block descriptor header (`SKNBDS<NN>`).
pub const CHECKPOINT_BLOCK_DESCRIPTOR_FORMAT: &str = "checkpoint block descriptor";
/// Checkpoint block manifest header (`SKNBMF<NN>`).
pub const CHECKPOINT_BLOCK_MANIFEST_FORMAT: &str = "checkpoint block manifest";
/// Checkpoint block table header (`SKNBLT<NN>`).
pub const CHECKPOINT_BLOCK_TABLE_FORMAT: &str = "checkpoint block table";
/// Projection generation data, manifest, and head files (`SKPRGD<NN>`, `SKPRGM<NN>`, `SKPRGH<NN>`).
pub const PROJECTION_GENERATION_FORMAT: &str = "projection generation";
/// Stable identity mapping, page, and selector files (`SKSIDMP<N>`, `SKSIDPG<N>`, `SKSIDSL<N>`).
pub const STABLE_IDENTITY_FORMAT: &str = "stable identity";
/// Column-group data, deletion vectors, manifests, directories, and shadow metadata.
pub const COLUMN_GROUP_FORMAT: &str = "column group";
/// Search consumer generation metadata header (`HAWCGM<NN>`).
pub const SEARCH_GENERATION_METADATA_FORMAT: &str = "search generation metadata";
/// Search out-of-core postings artifact header (`HDPOST<NN>`).
pub const SEARCH_POSTINGS_FORMAT: &str = "search postings";
/// Search out-of-core vector segment header (`HDVSEG<NN>`).
pub const SEARCH_VECTOR_SEGMENT_FORMAT: &str = "search vector segment";
/// Vector quantization artifact footer (`SKRQBF<NN>`).
pub const VECTOR_QUANTIZATION_FORMAT: &str = "vector quantization artifact";
/// DiskANN artifact header (`HDANN<NNN>`).
pub const DISKANN_ARTIFACT_FORMAT: &str = "DiskANN artifact";

/// Classification of a versioned magic header whose prefix is followed by a
/// fixed number of ASCII decimal digits (and optional trailing suffix, such as
/// `b"\0"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VersionedMagic {
    /// A syntactically valid non-zero version at or below `max_supported`.
    Known(u16),
    /// A syntactically valid version strictly greater than `max_supported`.
    Newer(u16),
    /// Truncated, wrong prefix/suffix, non-digit version field, overflow, or
    /// version `0`. Callers treat this as corruption.
    Malformed,
}

/// Parses a versioned magic header with `digits` ASCII decimal version bytes
/// immediately after `prefix`, followed by `suffix`, against `max_supported`.
///
/// Only the header magic itself is inspected so a newer writer's changed
/// length, layout, or checksum cannot mask an unsupported-version refusal.
/// Version `0` is always [`VersionedMagic::Malformed`].
pub fn parse_versioned_magic_with_suffix(
    prefix: &[u8],
    digits: usize,
    suffix: &[u8],
    bytes: &[u8],
    max_supported: u16,
) -> VersionedMagic {
    let Some(total) = prefix
        .len()
        .checked_add(digits)
        .and_then(|len| len.checked_add(suffix.len()))
    else {
        return VersionedMagic::Malformed;
    };
    let Some(magic) = bytes.get(..total) else {
        return VersionedMagic::Malformed;
    };
    if digits == 0 || &magic[..prefix.len()] != prefix || &magic[prefix.len() + digits..] != suffix
    {
        return VersionedMagic::Malformed;
    }
    let mut found: u16 = 0;
    for &byte in &magic[prefix.len()..prefix.len() + digits] {
        if !byte.is_ascii_digit() {
            return VersionedMagic::Malformed;
        }
        let Some(next) = found
            .checked_mul(10)
            .and_then(|value| value.checked_add(u16::from(byte - b'0')))
        else {
            return VersionedMagic::Malformed;
        };
        found = next;
    }
    if found == 0 {
        return VersionedMagic::Malformed;
    }
    if found > max_supported {
        VersionedMagic::Newer(found)
    } else {
        VersionedMagic::Known(found)
    }
}

/// Parses a versioned magic header whose `prefix` is followed by `digits`
/// ASCII decimal version bytes (no trailing suffix) against `max_supported`.
pub fn parse_versioned_magic(
    prefix: &[u8],
    digits: usize,
    bytes: &[u8],
    max_supported: u16,
) -> VersionedMagic {
    parse_versioned_magic_with_suffix(prefix, digits, b"", bytes, max_supported)
}

/// An intact storage envelope requires a different reader capability.
/// Refusal does not authorize repair, truncation, or database recreation.
///
/// `format` is always one of the `*_FORMAT` constants exported next to this
/// type, such as [`SEARCH_PROJECTION_MANIFEST_FORMAT`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageFormatError {
    UnsupportedVersion {
        format: &'static str,
        found: u16,
        supported: u16,
    },
    UnsupportedFeature {
        format: &'static str,
        feature: &'static str,
        tag: u64,
    },
}

impl StorageFormatError {
    /// Constructs an [`Self::UnsupportedVersion`] refusal.
    pub const fn unsupported_version(format: &'static str, found: u16, supported: u16) -> Self {
        Self::UnsupportedVersion {
            format,
            found,
            supported,
        }
    }

    /// The refused format: one of the exported `*_FORMAT` constants.
    pub const fn format(&self) -> &'static str {
        match self {
            Self::UnsupportedVersion { format, .. } | Self::UnsupportedFeature { format, .. } => {
                format
            }
        }
    }
}

impl Display for StorageFormatError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnsupportedVersion {
                format,
                found,
                supported,
            } => write!(
                formatter,
                "unsupported {format} version {found}; this reader supports version {supported}"
            ),
            Self::UnsupportedFeature {
                format,
                feature,
                tag,
            } => write!(
                formatter,
                "unsupported {format} feature {feature} tag {tag}"
            ),
        }
    }
}

impl std::error::Error for StorageFormatError {}

pub(super) fn find_storage_format_error(
    error: &(dyn std::error::Error + 'static),
) -> Option<StorageFormatError> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(error) = error.downcast_ref::<StorageFormatError>() {
            return Some(error.clone());
        }
        if let Some(error) = error.downcast_ref::<std::io::Error>()
            && let Some(inner) = error.get_ref()
            && let Some(error) = find_storage_format_error(inner)
        {
            return Some(error);
        }
        current = error.source();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HawDBError;

    #[test]
    fn format_accessor_reports_the_exported_constant() {
        let names = [
            STORAGE_MANIFEST_FORMAT,
            RELATIONAL_DURABLE_CODEC_FORMAT,
            RELATIONAL_SCHEMA_FORMAT,
            RELATIONAL_ROW_PAGE_FORMAT,
            RELATIONAL_CHECKPOINT_LAYOUT_FORMAT,
            APPEND_WAL_FORMAT,
            LOGICAL_DUMP_FORMAT,
            SEARCH_PROJECTION_MANIFEST_FORMAT,
            WAL_FILE_FORMAT,
            CANONICAL_ADJACENCY_FORMAT,
            CANONICAL_SEGMENT_FORMAT,
            BRANCH_CATALOG_FORMAT,
            BRANCH_HEAD_FORMAT,
            SEALED_ROOT_FORMAT,
            BRANCH_ROOT_PINS_FORMAT,
            BRANCH_ABANDONMENT_FORMAT,
            WAL_FENCE_FORMAT,
            APPEND_TABLE_MANIFEST_FORMAT,
            APPEND_TABLE_SEGMENT_FORMAT,
            RELATIONAL_INDEX_SHADOW_FORMAT,
            RELATIONAL_DELTA_FORMAT,
            RELATIONAL_OVERFLOW_FORMAT,
            GRAPH_DESCRIPTOR_PAGE_FORMAT,
            GRAPH_DESCRIPTOR_REF_RUN_FORMAT,
            PROPERTY_PROJECTION_FORMAT,
            PROPERTY_SPILL_FORMAT,
            IMMUTABLE_INDEX_PAGE_FORMAT,
            CHECKPOINT_BLOCK_FORMAT,
            CHECKPOINT_BLOCK_DESCRIPTOR_FORMAT,
            CHECKPOINT_BLOCK_MANIFEST_FORMAT,
            CHECKPOINT_BLOCK_TABLE_FORMAT,
            PROJECTION_GENERATION_FORMAT,
            STABLE_IDENTITY_FORMAT,
            COLUMN_GROUP_FORMAT,
            SEARCH_GENERATION_METADATA_FORMAT,
            SEARCH_POSTINGS_FORMAT,
            SEARCH_VECTOR_SEGMENT_FORMAT,
            VECTOR_QUANTIZATION_FORMAT,
            DISKANN_ARTIFACT_FORMAT,
        ];
        let unique = names.iter().collect::<std::collections::BTreeSet<_>>();
        assert_eq!(unique.len(), names.len());
        let version = StorageFormatError::UnsupportedVersion {
            format: SEARCH_PROJECTION_MANIFEST_FORMAT,
            found: 3,
            supported: 2,
        };
        assert_eq!(version.format(), SEARCH_PROJECTION_MANIFEST_FORMAT);
        let feature = StorageFormatError::UnsupportedFeature {
            format: RELATIONAL_SCHEMA_FORMAT,
            feature: "materialized view expression",
            tag: 6,
        };
        assert_eq!(feature.format(), RELATIONAL_SCHEMA_FORMAT);
    }

    #[test]
    fn storage_wrappers_preserve_compatibility_refusal() {
        for error in [
            StorageFormatError::UnsupportedVersion {
                format: RELATIONAL_DURABLE_CODEC_FORMAT,
                found: 1,
                supported: 2,
            },
            StorageFormatError::UnsupportedFeature {
                format: RELATIONAL_SCHEMA_FORMAT,
                feature: "materialized view expression",
                tag: 6,
            },
        ] {
            let wrapped = std::io::Error::other(std::io::Error::other(error.clone()));
            assert!([RELATIONAL_DURABLE_CODEC_FORMAT, RELATIONAL_SCHEMA_FORMAT]
                .contains(&error.format()));
            assert_eq!(
                HawDBError::from_storage_error_with_context(wrapped, "open failed"),
                HawDBError::UnsupportedStorageFormat(error),
            );
        }
        assert_eq!(
            HawDBError::from_storage_error_with_context(
                std::io::Error::other("checksum mismatch"),
                "open failed",
            ),
            HawDBError::Storage("open failed: checksum mismatch".into()),
        );
    }

    #[test]
    fn parse_versioned_magic_classifies_known_newer_and_malformed() {
        assert_eq!(
            parse_versioned_magic(b"SKWALB", 2, b"SKWALB01tail", 1),
            VersionedMagic::Known(1)
        );
        assert_eq!(
            parse_versioned_magic(b"SKWALB", 2, b"SKWALB02", 1),
            VersionedMagic::Newer(2)
        );
        assert_eq!(
            parse_versioned_magic(b"SKWALB", 2, b"SKWALB99", 1),
            VersionedMagic::Newer(99)
        );
        assert_eq!(
            parse_versioned_magic(b"SKWALB", 2, b"SKWALB00", 1),
            VersionedMagic::Malformed
        );
        assert_eq!(
            parse_versioned_magic(b"SKWALB", 2, b"SKWALB0x", 1),
            VersionedMagic::Malformed
        );
        assert_eq!(
            parse_versioned_magic(b"SKWALB", 2, b"SKWALC02", 1),
            VersionedMagic::Malformed
        );
        assert_eq!(
            parse_versioned_magic(b"SKWALB", 2, b"SKWALB0", 1),
            VersionedMagic::Malformed
        );
        assert_eq!(
            parse_versioned_magic(b"HDANN", 3, b"HDANN003", 3),
            VersionedMagic::Known(3)
        );
        assert_eq!(
            parse_versioned_magic(b"HDANN", 3, b"HDANN004", 3),
            VersionedMagic::Newer(4)
        );
        assert_eq!(
            parse_versioned_magic_with_suffix(b"HBCATV", 1, b"\0", b"HBCATV2\0", 2),
            VersionedMagic::Known(2)
        );
        assert_eq!(
            parse_versioned_magic_with_suffix(b"HBCATV", 1, b"\0", b"HBCATV3\0", 2),
            VersionedMagic::Newer(3)
        );
        assert_eq!(
            parse_versioned_magic_with_suffix(b"HBCATV", 1, b"\0", b"HBCATV3!", 2),
            VersionedMagic::Malformed
        );
        assert_eq!(
            parse_versioned_magic_with_suffix(b"HBCATV", 1, b"\0", b"HBCATV0\0", 2),
            VersionedMagic::Malformed
        );
    }
}
