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

//! Naming and parsing helpers for generation-suffixed storage artifact files.

use crate::file_io as fs;
use crate::{cache::StoreId, durability::sync_parent_directory};
use hawdb_core::Result;
use hawdb_integrity::checksum_u64;
use std::path::Path;

pub(crate) const MANIFEST_FILE: &str = "manifest.hawdb";
const RELATIONAL_CHECKPOINT_FILE_PREFIX: &str = "relational";

pub fn checkpoint_generation_file(generation: u64) -> String {
    format!("checkpoint.{generation}.hawdb")
}

pub fn relational_checkpoint_generation_file(generation: u64) -> String {
    format!("{RELATIONAL_CHECKPOINT_FILE_PREFIX}.{generation}.hawdb")
}

pub fn wal_generation_file(generation: u64) -> String {
    format!("wal.{generation}.hawdb")
}

pub fn canonical_artifact_generation_file(generation: u64) -> String {
    format!("canonical.{generation}.hawdb")
}

pub fn canonical_manifest_generation_file(generation: u64) -> String {
    format!("canonical.{generation}.manifest.hawdb")
}

pub fn canonical_adjacency_artifact_generation_file(generation: u64) -> String {
    format!("adjacency.{generation}.hawdb")
}

pub fn property_spill_artifact_generation_file(generation: u64) -> String {
    format!("properties.{generation}.hawdb")
}

pub fn property_spill_manifest_generation_file(generation: u64) -> String {
    format!("properties.{generation}.manifest.hawdb")
}

pub fn property_projection_artifact_generation_file(generation: u64) -> String {
    format!("property-index.{generation}.hawdb")
}

pub fn property_projection_manifest_generation_file(generation: u64) -> String {
    format!("property-index.{generation}.manifest.hawdb")
}

pub fn parse_generation_file(name: &str, prefix: &str) -> Option<u64> {
    name.strip_prefix(prefix)?
        .strip_suffix(".hawdb")?
        .parse()
        .ok()
}

/// Only the four families in a carried graph bundle; row/WAL generations have
/// independent liveness even when they originally shared the same generation.
pub fn parse_graph_generation_file(name: &str) -> Option<u64> {
    parse_generation_file(name, "canonical.")
        .or_else(|| parse_canonical_manifest_generation_file(name))
        .or_else(|| parse_canonical_segment_descriptor_generation_file(name))
        .or_else(|| parse_generation_file(name, "adjacency."))
        .or_else(|| parse_canonical_adjacency_descriptor_generation_file(name))
        .or_else(|| parse_generation_file(name, "properties."))
        .or_else(|| parse_property_spill_manifest_generation_file(name))
        .or_else(|| parse_property_spill_descriptor_generation_file(name))
        .or_else(|| parse_generation_file(name, "property-index."))
        .or_else(|| parse_property_projection_manifest_generation_file(name))
        .or_else(|| parse_property_projection_descriptor_generation_file(name))
}

pub fn parse_canonical_manifest_generation_file(name: &str) -> Option<u64> {
    name.strip_prefix("canonical.")?
        .strip_suffix(".manifest.hawdb")?
        .parse()
        .ok()
}

pub fn parse_canonical_segment_descriptor_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "canonical-segment-descriptors-", ".pages.hawdb")
        .or_else(|| {
            parse_hyphenated_generation_file(name, "canonical-segment-descriptors-", ".root.hawdb")
        })
}

pub fn parse_adjacency_generation_file(name: &str) -> Option<u64> {
    parse_generation_file(name, "adjacency.")
        .or_else(|| parse_canonical_adjacency_descriptor_generation_file(name))
}

pub fn parse_canonical_adjacency_descriptor_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "adjacency-descriptors-", ".pages.hawdb")
        .or_else(|| parse_hyphenated_generation_file(name, "adjacency-descriptors-", ".root.hawdb"))
}

pub fn parse_property_projection_generation_file(name: &str) -> Option<u64> {
    parse_generation_file(name, "property-index.")
        .or_else(|| parse_property_projection_manifest_generation_file(name))
        .or_else(|| parse_property_projection_descriptor_generation_file(name))
}

pub fn parse_property_spill_manifest_generation_file(name: &str) -> Option<u64> {
    name.strip_prefix("properties.")?
        .strip_suffix(".manifest.hawdb")?
        .parse()
        .ok()
}

pub fn parse_property_spill_descriptor_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "property-spill-descriptors-", ".pages.hawdb").or_else(
        || parse_hyphenated_generation_file(name, "property-spill-descriptors-", ".root.hawdb"),
    )
}

pub fn parse_property_projection_manifest_generation_file(name: &str) -> Option<u64> {
    name.strip_prefix("property-index.")?
        .strip_suffix(".manifest.hawdb")?
        .parse()
        .ok()
}

pub fn parse_property_projection_descriptor_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "property-index-descriptors-", ".pages.hawdb").or_else(
        || parse_hyphenated_generation_file(name, "property-index-descriptors-", ".root.hawdb"),
    )
}

pub fn parse_relational_index_artifact_generation_file(name: &str) -> Option<u64> {
    name.strip_prefix("relational-index-shadow-")?
        .strip_suffix(".pages.hawdb")?
        .parse()
        .ok()
}

pub fn parse_relational_index_manifest_generation_file(name: &str) -> Option<u64> {
    name.strip_prefix("relational-index-shadow-")?
        .strip_suffix(".manifest.hawdb")?
        .parse()
        .ok()
}

fn parse_hyphenated_generation_file(name: &str, prefix: &str, suffix: &str) -> Option<u64> {
    name.strip_prefix(prefix)?
        .strip_suffix(suffix)?
        .parse()
        .ok()
}

fn parse_ascii_u64(value: &str) -> Option<u64> {
    (!value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| value.parse().ok())
        .flatten()
}

fn parse_ascii_u32(value: &str) -> Option<u32> {
    (!value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| value.parse().ok())
        .flatten()
}

/// Parses a recovery delta artifact bound to `{base_generation}-{delta_generation}`
/// (manifest) or `{base_generation}-{delta_generation}-{ordinal_or_epoch}`
/// (run/delta/prefix). Returns the base checkpoint generation; `delta_generation`
/// is not monotonic and is validated only to avoid matching unrelated files.
fn parse_recovery_delta_base_generation(
    name: &str,
    prefix: &str,
    manifest_suffix: &str,
    chunk_suffix: &str,
    prefix_suffix: &str,
) -> Option<u64> {
    if let Some(body) = name
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(manifest_suffix))
    {
        let (base, delta) = body.split_once('-')?;
        let _ = parse_ascii_u64(delta)?;
        return parse_ascii_u64(base);
    }
    if let Some(body) = name
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(chunk_suffix))
    {
        let mut parts = body.split('-');
        let base = parse_ascii_u64(parts.next()?)?;
        let _ = parse_ascii_u64(parts.next()?)?;
        let _ = parse_ascii_u32(parts.next()?)?;
        return parts.next().is_none().then_some(base);
    }
    if let Some(body) = name
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(prefix_suffix))
    {
        let mut parts = body.split('-');
        let base = parse_ascii_u64(parts.next()?)?;
        let _ = parse_ascii_u64(parts.next()?)?;
        let _ = parse_ascii_u64(parts.next()?)?;
        return parts.next().is_none().then_some(base);
    }
    None
}

/// Returns the base checkpoint generation for generation-bound
/// `relational-row-delta-*` run, manifest, and private-prefix files.
/// Deliberately separate from `parse_relational_row_generation_file`, which
/// defines backup allowlists for canonical row-page artifacts.
pub fn parse_relational_row_delta_generation_file(name: &str) -> Option<u64> {
    parse_recovery_delta_base_generation(
        name,
        "relational-row-delta-",
        ".manifest.hawdb",
        ".run.hawdb",
        ".prefix.hawdb",
    )
}

/// Returns the base checkpoint generation for generation-bound
/// `relational-index-recovery-*` delta, manifest, and private-prefix files.
/// Deliberately separate from `parse_relational_index_*`, which defines backup
/// allowlists for canonical index-shadow artifacts.
pub fn parse_relational_index_recovery_generation_file(name: &str) -> Option<u64> {
    parse_recovery_delta_base_generation(
        name,
        "relational-index-recovery-",
        ".manifest.hawdb",
        ".delta.hawdb",
        ".prefix.hawdb",
    )
}

pub fn parse_relational_row_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "relational-row-pages-", ".pages.hawdb")
        .or_else(|| {
            parse_hyphenated_generation_file(name, "relational-row-root-", ".descriptors.hawdb")
        })
        .or_else(|| parse_hyphenated_generation_file(name, "relational-row-root-", ".keys.hawdb"))
        .or_else(|| parse_hyphenated_generation_file(name, "relational-row-dir-", ".blocks.hawdb"))
        .or_else(|| {
            parse_hyphenated_generation_file(name, "relational-row-pages-", ".manifest.hawdb")
        })
}

pub fn parse_relational_row_page_artifact_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "relational-row-pages-", ".pages.hawdb")
}

pub fn parse_relational_row_page_dir_blocks_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "relational-row-dir-", ".blocks.hawdb")
}

pub fn parse_relational_overflow_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "relational-overflow-", ".extents.hawdb")
        .or_else(|| {
            parse_hyphenated_generation_file(
                name,
                "relational-overflow-root-",
                ".descriptors.hawdb",
            )
        })
        .or_else(|| {
            parse_hyphenated_generation_file(name, "relational-overflow-", ".manifest.hawdb")
        })
}

pub fn parse_relational_overflow_extent_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "relational-overflow-", ".extents.hawdb")
}

pub fn parse_append_segment_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "append-", ".segment.hawdb")
}

pub fn parse_append_manifest_generation_file(name: &str) -> Option<u64> {
    parse_hyphenated_generation_file(name, "append-", ".manifest.hawdb")
}

pub fn storage_generation_for_file(name: &str) -> Option<u64> {
    parse_generation_file(name, "checkpoint.")
        .or_else(|| parse_generation_file(name, "wal."))
        .or_else(|| {
            name.strip_suffix(".sync")
                .and_then(|name| parse_generation_file(name, "wal."))
        })
        .or_else(|| parse_generation_file(name, "relational."))
        .or_else(|| parse_generation_file(name, "canonical."))
        .or_else(|| parse_canonical_manifest_generation_file(name))
        .or_else(|| parse_canonical_segment_descriptor_generation_file(name))
        .or_else(|| parse_generation_file(name, "adjacency."))
        .or_else(|| parse_canonical_adjacency_descriptor_generation_file(name))
        .or_else(|| parse_generation_file(name, "properties."))
        .or_else(|| parse_property_spill_manifest_generation_file(name))
        .or_else(|| parse_property_spill_descriptor_generation_file(name))
        .or_else(|| parse_generation_file(name, "property-index."))
        .or_else(|| parse_property_projection_manifest_generation_file(name))
        .or_else(|| parse_property_projection_descriptor_generation_file(name))
        .or_else(|| parse_relational_index_artifact_generation_file(name))
        .or_else(|| parse_relational_index_manifest_generation_file(name))
        .or_else(|| parse_relational_row_generation_file(name))
        .or_else(|| parse_relational_row_delta_generation_file(name))
        .or_else(|| parse_relational_index_recovery_generation_file(name))
        .or_else(|| parse_relational_overflow_generation_file(name))
        .or_else(|| parse_append_segment_generation_file(name))
        .or_else(|| parse_append_manifest_generation_file(name))
}

fn parse_checkpoint_staging_generation(name: &str) -> Option<u64> {
    name.strip_prefix(".checkpoint.")?
        .strip_suffix(".prepare")?
        .parse()
        .ok()
}

/// Reclaims abandoned candidates during writable admission, while the caller
/// holds exclusive directory ownership and no live preparation can exist.
/// Generation-bound temporary files are never selected by a manifest, even
/// when their generation is older than or equal to the published generation.
pub fn cleanup_abandoned_checkpoint_preparations(
    root: &Path,
    published_generation: u64,
) -> Result<()> {
    let mut changed = false;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let file_type = entry.file_type()?;
        let known_temporary = name
            .strip_suffix(".tmp")
            .filter(|name| name.ends_with(".hawdb"))
            .and_then(storage_generation_for_file)
            .is_some()
            || name
                .strip_suffix(".payload.tmp")
                .and_then(parse_append_segment_generation_file)
                .is_some();
        // A process crash bypasses writer-owned RAII cleanup. Reclaim only
        // recognized regular scratch files here, never by truncating an
        // existing path in a live writer. Unknown files, links and directories
        // remain evidence rather than being adopted as our temporary files.
        if known_temporary && file_type.is_file() {
            fs::remove_file(entry.path())?;
            changed = true;
            continue;
        }
        if file_type.is_dir()
            && parse_checkpoint_staging_generation(name)
                .is_some_and(|generation| generation > published_generation)
        {
            fs::remove_dir_all(entry.path())?;
            changed = true;
            continue;
        }
        if storage_generation_for_file(name)
            .is_some_and(|generation| generation > published_generation)
        {
            fs::remove_file(entry.path())?;
            changed = true;
        }
    }
    if changed {
        sync_parent_directory(&root.join(MANIFEST_FILE))?;
    }
    Ok(())
}

pub fn has_storage_artifacts(root: &Path) -> Result<bool> {
    for entry in fs::read_dir(root)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.ends_with(".hawdb") || name.ends_with(".hawdb.tmp") {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn store_id_for_path(root: &Path) -> Result<StoreId> {
    let canonical = match fs::canonicalize(root) {
        Ok(canonical) => canonical,
        // A read-only admission does not create a branch's missing artifact
        // directory; its identity is the canonical parent plus its name, as
        // it would be once created (#2029).
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            match (root.parent(), root.file_name()) {
                (Some(parent), Some(name)) => fs::canonicalize(parent)?.join(name),
                _ => return Err(error.into()),
            }
        }
        Err(error) => return Err(error.into()),
    };
    // Preserve the original UTF-8 identity. Only Windows names with unpaired
    // surrogates need a separate encoding; 0xff cannot start a UTF-8 path.
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;

        if let Some(path) = canonical.to_str() {
            return Ok(store_id_from_bytes(path.as_bytes()));
        }
        let mut encoded = vec![0xff];
        encoded.extend(
            canonical
                .as_os_str()
                .encode_wide()
                .flat_map(u16::to_le_bytes),
        );
        Ok(store_id_from_bytes(&encoded))
    }
    #[cfg(not(windows))]
    Ok(store_id_from_bytes(canonical.to_string_lossy().as_bytes()))
}

fn store_id_from_bytes(path: &[u8]) -> StoreId {
    let lower = checksum_u64(path);
    let mut salted = Vec::with_capacity(path.len().saturating_add(16));
    salted.extend_from_slice(b"hawdb-store-id\0");
    salted.extend_from_slice(path);
    let upper = checksum_u64(&salted);
    StoreId((u128::from(upper) << 64) | u128::from(lower))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn windows_store_id_preserves_native_names_and_utf8_compatibility() {
        use std::ffi::OsString;
        use std::os::windows::ffi::OsStringExt;

        let root = std::env::temp_dir().join(format!("hawdb-store-id-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let paths = [0xd800, 0xd801, 0xfffd].map(|unit| root.join(OsString::from_wide(&[unit])));
        let before = paths
            .each_ref()
            .map(|path| store_id_for_path(path).unwrap());
        for path in &paths {
            fs::create_dir(path).unwrap();
        }
        let after = paths
            .each_ref()
            .map(|path| store_id_for_path(path).unwrap());
        let utf8 = fs::canonicalize(&paths[2]).unwrap();
        for path in &paths {
            fs::remove_dir(path).unwrap();
        }
        fs::remove_dir(&root).unwrap();

        assert_eq!(before, after);
        assert_ne!(after[0], after[1]);
        assert_ne!(after[0], after[2]);
        assert_ne!(after[1], after[2]);
        let bytes = utf8.to_str().unwrap().as_bytes();
        let upper = checksum_u64(&[b"hawdb-store-id\0".as_slice(), bytes].concat());
        assert_eq!(
            after[2],
            StoreId((u128::from(upper) << 64) | u128::from(checksum_u64(bytes)))
        );
    }

    #[test]
    fn graph_descriptor_shadow_files_follow_generation_cleanup() {
        assert_eq!(
            storage_generation_for_file("canonical-segment-descriptors-17.pages.hawdb"),
            Some(17)
        );
        assert_eq!(
            storage_generation_for_file("canonical-segment-descriptors-17.root.hawdb"),
            Some(17)
        );
        assert_eq!(
            storage_generation_for_file("adjacency-descriptors-17.pages.hawdb"),
            Some(17)
        );
        assert_eq!(
            storage_generation_for_file("adjacency-descriptors-17.root.hawdb"),
            Some(17)
        );
        assert_eq!(
            storage_generation_for_file("adjacency-descriptors-x.root.hawdb"),
            None
        );
        assert_eq!(
            storage_generation_for_file("property-spill-descriptors-17.pages.hawdb"),
            Some(17)
        );
        assert_eq!(
            storage_generation_for_file("property-spill-descriptors-17.root.hawdb"),
            Some(17)
        );
        assert_eq!(
            storage_generation_for_file("append-17.segment.hawdb"),
            Some(17)
        );
        assert_eq!(
            storage_generation_for_file("append-17.manifest.hawdb"),
            Some(17)
        );
    }

    #[test]
    fn recovery_delta_files_resolve_base_generation_strictly() {
        for (name, expected) in [
            ("relational-row-delta-17-999999999999-0.run.hawdb", Some(17)),
            (
                "relational-row-delta-17-999999999999.manifest.hawdb",
                Some(17),
            ),
            (
                "relational-row-delta-17-999999999999-42.prefix.hawdb",
                Some(17),
            ),
            (
                "relational-index-recovery-23-888888888888-5.delta.hawdb",
                Some(23),
            ),
            (
                "relational-index-recovery-23-888888888888.manifest.hawdb",
                Some(23),
            ),
            (
                "relational-index-recovery-23-888888888888-99.prefix.hawdb",
                Some(23),
            ),
            // Non-generation selectors and locks.
            ("relational-row-delta.manifest.hawdb", None),
            ("relational-row-delta.lock", None),
            ("relational-index-recovery.manifest.hawdb", None),
            // Malformed arity, mismatched suffix, sign prefixes, or overflow.
            ("relational-row-delta-17-1.run.hawdb", None),
            ("relational-row-delta-17-1-0-1.run.hawdb", None),
            ("relational-row-delta-17-1-4294967296.run.hawdb", None),
            ("relational-row-delta-+17-1-0.run.hawdb", None),
            ("relational-row-delta-17--1-0.run.hawdb", None),
            ("relational-row-delta-17-1.prefix.hawdb", None),
            ("relational-row-delta-17-1-0.manifest.hawdb", None),
            ("relational-row-delta-17-1-0.delta.hawdb", None),
            ("relational-index-recovery-17-1.delta.hawdb", None),
            ("relational-index-recovery-17-1-0-1.delta.hawdb", None),
            (
                "relational-index-recovery-17-1-4294967296.delta.hawdb",
                None,
            ),
            ("relational-index-recovery-17-1-0.run.hawdb", None),
            ("relational-row-delta-17-1-0.run.hawdb.tmp", None),
            ("relational-index-recovery-17-1-0.delta.hawdb.tmp", None),
        ] {
            assert_eq!(storage_generation_for_file(name), expected, "{name}");
        }
        // Backup classification parsers must not match recovery deltas.
        assert_eq!(
            parse_relational_row_generation_file("relational-row-delta-17-1-0.run.hawdb"),
            None
        );
        assert_eq!(
            parse_relational_row_generation_file("relational-row-delta-17-1.manifest.hawdb"),
            None
        );
        assert_eq!(
            parse_relational_index_artifact_generation_file(
                "relational-index-recovery-17-1-0.delta.hawdb"
            ),
            None
        );
        assert_eq!(
            parse_relational_index_manifest_generation_file(
                "relational-index-recovery-17-1.manifest.hawdb"
            ),
            None
        );
    }
}

#[cfg(test)]
#[path = "artifact_files/checkpoint_cleanup_tests.rs"]
mod checkpoint_cleanup_tests;
