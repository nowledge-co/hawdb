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

use super::{
    durability, RelationalRowPageArtifactMetadata, RelationalRowPagePhysicalGeneration,
    RelationalRowPagePublicationConfig, RelationalRowPagePublicationError,
    RelationalRowPageRootManifest, RelationalRowPageTableRoot,
};
use crate::file_io::{self as fs, File};
use hawdb_integrity::{integrity_digest, IntegrityHasher, Sha256Digest, SHA256_BYTES};
use std::io::Read;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::Path;

mod checkpoint;
pub(super) use checkpoint::{encode_manifest_with_work_context, root_set_digest_with_work_context};

use crate::relational::codec::IndexSchemaLayout;
/// Every row-page manifest magic is this prefix followed by the row-page
/// format version as two ASCII digits (`SKRPGM02`..=`SKRPGM05`). Writers pick
/// the oldest version that can encode the catalog's index schemas (#1902);
/// readers parse the version so a manifest from a newer release is refused as
/// an unsupported format rather than reported as corruption (#1901).
const MANIFEST_MAGIC_PREFIX: &[u8; 6] = b"SKRPGM";
const MANIFEST_MAGIC: &[u8; 8] = b"SKRPGM05";
const CHUNKED_MANIFEST_MAGIC: &[u8; 8] = b"SKRPGM06";
const ROW_PAGE_FORMAT_VERSION: u16 = 6;
const FLAT_MAX_FORMAT_VERSION: u16 = 5;
const MANIFEST_VERSION: u16 = 1;
/// generation, allocated pages, allocated bytes, live pages, live bytes.
pub(super) const PHYSICAL_GENERATION_BYTES: usize = 40;
/// generation, allocated bytes.
pub(super) const DIR_GENERATION_BYTES: usize = 16;
pub(super) const OCCUPANCY_TRAILER_BYTES: usize = 12;
pub(super) const MANIFEST_HEADER_BYTES: usize = 316;
const MANIFEST_INTEGRITY_OFFSET: usize = 280;
const ARTIFACT_METADATA_BYTES: usize = 44;

/// Pick the oldest `IndexSchemaLayout` that can encode every index in `tables`.
pub(super) fn layout_for_tables(tables: &[RelationalRowPageTableRoot]) -> IndexSchemaLayout {
    let mut has_predicate = false;
    let mut has_include = false;
    for table in tables {
        for index in &table.schema.indexes {
            has_predicate |= index.predicate.is_some();
            has_include |= !index.included_columns.is_empty();
            if has_predicate && has_include {
                return IndexSchemaLayout::Combined;
            }
        }
    }
    match (has_predicate, has_include) {
        (false, false) => IndexSchemaLayout::Full,
        (true, false) => IndexSchemaLayout::Predicate,
        (false, true) => IndexSchemaLayout::Include,
        (true, true) => IndexSchemaLayout::Combined,
    }
}

fn manifest_magic(layout: IndexSchemaLayout) -> &'static [u8; 8] {
    match layout {
        IndexSchemaLayout::Full => b"SKRPGM02",
        IndexSchemaLayout::Predicate => b"SKRPGM03",
        IndexSchemaLayout::Include => b"SKRPGM04",
        IndexSchemaLayout::Combined => MANIFEST_MAGIC,
    }
}

pub(super) fn flat_format_version_for_tables(tables: &[RelationalRowPageTableRoot]) -> u16 {
    manifest_format_version_for_layout(layout_for_tables(tables))
}

fn manifest_format_version_for_layout(layout: IndexSchemaLayout) -> u16 {
    match layout {
        IndexSchemaLayout::Full => 2,
        IndexSchemaLayout::Predicate => 3,
        IndexSchemaLayout::Include => 4,
        IndexSchemaLayout::Combined => FLAT_MAX_FORMAT_VERSION,
    }
}

pub(super) fn root_set_digest(
    tables: &[RelationalRowPageTableRoot],
) -> Result<Sha256Digest, RelationalRowPagePublicationError> {
    root_set_digest_inner(tables, layout_for_tables(tables), false)
}

pub(super) fn chunked_root_set_digest(
    tables: &[RelationalRowPageTableRoot],
) -> Result<Sha256Digest, RelationalRowPagePublicationError> {
    root_set_digest_inner(tables, IndexSchemaLayout::Combined, true)
}

pub(super) fn chunked_root_set_digest_with_work_context(
    tables: &[RelationalRowPageTableRoot],
    work: &crate::background::CheckpointWorkContext,
) -> Result<Sha256Digest, RelationalRowPagePublicationError> {
    checkpoint::root_set_digest_for_layout(tables, work, IndexSchemaLayout::Combined, true)
}

fn root_set_digest_inner(
    tables: &[RelationalRowPageTableRoot],
    layout: IndexSchemaLayout,
    chunked: bool,
) -> Result<Sha256Digest, RelationalRowPagePublicationError> {
    let payload = encode_tables(tables, None, layout, chunked)?;
    let mut hasher = IntegrityHasher::new();
    hasher.update(&payload);
    Ok(hasher.finish().sha256)
}

pub(super) fn encode_manifest(
    manifest: &RelationalRowPageRootManifest,
    config: RelationalRowPagePublicationConfig,
) -> Result<Vec<u8>, RelationalRowPagePublicationError> {
    encode_manifest_inner(manifest, config, None)
}

fn encode_manifest_inner(
    manifest: &RelationalRowPageRootManifest,
    config: RelationalRowPagePublicationConfig,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<Vec<u8>, RelationalRowPagePublicationError> {
    let chunked = manifest.format_version == ROW_PAGE_FORMAT_VERSION;
    let layout = if chunked {
        IndexSchemaLayout::Combined
    } else {
        layout_for_tables(&manifest.tables)
    };
    validate_manifest_inner(manifest, config, ErrorClass::Admission, work, layout)?;
    let mut payload = encode_tables(&manifest.tables, work, layout, chunked)?;
    let unit = start_unit(work)?;
    let dir_gen_bytes = if chunked {
        manifest
            .dir_generations
            .len()
            .checked_mul(DIR_GENERATION_BYTES)
            .and_then(|bytes| bytes.checked_add(4))
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Admission(
                    "row-page dir-generation metadata length overflow".to_string(),
                )
            })?
    } else {
        0
    };
    let occupancy_bytes = manifest
        .physical_generations
        .len()
        .checked_mul(PHYSICAL_GENERATION_BYTES)
        .and_then(|bytes| bytes.checked_add(OCCUPANCY_TRAILER_BYTES))
        .and_then(|bytes| bytes.checked_add(dir_gen_bytes))
        .and_then(|bytes| bytes.checked_add(payload.len()))
        .and_then(|bytes| bytes.checked_add(MANIFEST_HEADER_BYTES))
        .ok_or_else(|| {
            RelationalRowPagePublicationError::Admission(
                "row-page occupancy metadata length overflow".to_string(),
            )
        })?;
    if occupancy_bytes > config.max_manifest_bytes.get() {
        return Err(RelationalRowPagePublicationError::Admission(
            "row-page occupancy metadata exceeds the manifest byte limit".to_string(),
        ));
    }
    finish_unit(unit);
    if chunked {
        let unit = start_unit(work)?;
        for entry in &manifest.dir_generations {
            payload.extend_from_slice(&entry.generation.to_le_bytes());
            payload.extend_from_slice(&entry.allocated_bytes.to_le_bytes());
        }
        payload.extend_from_slice(
            &u32::try_from(manifest.dir_generations.len())
                .map_err(|_| {
                    RelationalRowPagePublicationError::Admission(
                        "row-page dir-generation count exceeds u32".to_string(),
                    )
                })?
                .to_le_bytes(),
        );
        finish_unit(unit);
    }
    for entry in &manifest.physical_generations {
        let unit = start_unit(work)?;
        payload.extend_from_slice(&entry.generation.to_le_bytes());
        payload.extend_from_slice(&entry.allocated_pages.to_le_bytes());
        payload.extend_from_slice(&entry.allocated_bytes.to_le_bytes());
        payload.extend_from_slice(&entry.live_pages.to_le_bytes());
        payload.extend_from_slice(&entry.live_bytes.to_le_bytes());
        finish_unit(unit);
    }
    let unit = start_unit(work)?;
    payload.extend_from_slice(&manifest.relocated_page_count.to_le_bytes());
    payload.extend_from_slice(&(manifest.physical_generations.len() as u32).to_le_bytes());
    let payload_len = u32::try_from(payload.len()).map_err(|_| {
        RelationalRowPagePublicationError::Admission(
            "row-page manifest payload does not fit in u32".to_string(),
        )
    })?;
    let encoded_len = MANIFEST_HEADER_BYTES
        .checked_add(payload.len())
        .ok_or_else(|| {
            RelationalRowPagePublicationError::Admission(
                "row-page manifest length overflow".to_string(),
            )
        })?;
    if encoded_len > config.max_manifest_bytes.get() {
        return Err(RelationalRowPagePublicationError::Admission(format!(
            "row-page manifest contains {encoded_len} bytes, exceeding limit {}",
            config.max_manifest_bytes
        )));
    }

    let mut encoded = Vec::with_capacity(encoded_len);
    encoded.extend_from_slice(if chunked {
        CHUNKED_MANIFEST_MAGIC
    } else {
        manifest_magic(layout)
    });
    encoded.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
    encoded.extend_from_slice(&0u16.to_le_bytes());
    encoded.extend_from_slice(&manifest.generation.to_le_bytes());
    encoded.extend_from_slice(&manifest.source_commit_epoch.to_le_bytes());
    encoded.extend_from_slice(&manifest.previous_generation.unwrap_or(0).to_le_bytes());
    let (target_page_bytes, max_page_bytes) =
        encodable_page_sizes(manifest.target_page_bytes, manifest.max_page_bytes)?;
    encoded.extend_from_slice(&target_page_bytes.to_le_bytes());
    encoded.extend_from_slice(&max_page_bytes.to_le_bytes());
    encoded.extend_from_slice(&manifest.dirty_page_count.to_le_bytes());
    encoded.extend_from_slice(&manifest.root_page_count.to_le_bytes());
    encoded.extend_from_slice(
        &u32::try_from(manifest.tables.len())
            .expect("validated table count fits in u32")
            .to_le_bytes(),
    );
    encoded.extend_from_slice(&payload_len.to_le_bytes());
    encode_artifact(manifest.page_artifact, &mut encoded);
    encode_artifact(manifest.root_descriptor_artifact, &mut encoded);
    encode_artifact(manifest.root_key_artifact, &mut encoded);
    encoded.extend_from_slice(manifest.root_set_digest.as_bytes());
    match manifest.overflow_root {
        Some(binding) => {
            encoded.extend_from_slice(&binding.generation.to_le_bytes());
            encoded.extend_from_slice(&binding.source_commit_epoch.to_le_bytes());
            encoded.extend_from_slice(binding.root_set_digest.as_bytes());
        }
        None => encoded.extend_from_slice(&[0u8; 48]),
    }
    debug_assert_eq!(encoded.len(), MANIFEST_INTEGRITY_OFFSET);
    encoded.extend_from_slice(&0u32.to_le_bytes());
    encoded.extend_from_slice(&[0u8; SHA256_BYTES]);
    debug_assert_eq!(encoded.len(), MANIFEST_HEADER_BYTES);
    finish_unit(unit);
    append_bytes(&mut encoded, &payload, work)?;

    let mut hasher = IntegrityHasher::new();
    hash_bytes(&mut hasher, &encoded[..MANIFEST_INTEGRITY_OFFSET], work)?;
    hash_bytes(&mut hasher, &payload, work)?;
    let unit = start_unit(work)?;
    let digest = hasher.finish();
    encoded[280..284].copy_from_slice(&digest.crc32c.get().to_le_bytes());
    encoded[284..316].copy_from_slice(digest.sha256.as_bytes());
    finish_unit(unit);
    finish_work(work)?;
    Ok(encoded)
}

pub(super) fn read_manifest_if_exists(
    path: &Path,
    config: RelationalRowPagePublicationConfig,
) -> Result<Option<RelationalRowPageRootManifest>, RelationalRowPagePublicationError> {
    match fs::metadata(path) {
        Ok(_) => read_manifest(path, config).map(Some),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(durability("read row-page manifest metadata")(error)),
    }
}

pub(super) fn read_manifest_if_exists_with_work_context(
    path: &Path,
    config: RelationalRowPagePublicationConfig,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<Option<RelationalRowPageRootManifest>, RelationalRowPagePublicationError> {
    let Some(work) = work else {
        return read_manifest_if_exists(path, config);
    };
    match super::publisher::checkpoint::io(Some(work), || Ok(fs::metadata(path)))? {
        Ok(_) => {
            let encoded = checkpoint::read_encoded(path, config, work)?;
            decode_manifest_inner(&encoded, config, Some(work)).map(Some)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(durability("read row-page manifest metadata")(error)),
    }
}

pub(super) fn read_manifest(
    path: &Path,
    config: RelationalRowPagePublicationConfig,
) -> Result<RelationalRowPageRootManifest, RelationalRowPagePublicationError> {
    let encoded = read_encoded_manifest(path, config)?;
    decode_manifest(&encoded, config)
}

pub(super) fn read_bound_manifest(
    path: &Path,
    config: RelationalRowPagePublicationConfig,
    expected: RelationalRowPageArtifactMetadata,
) -> Result<RelationalRowPageRootManifest, RelationalRowPagePublicationError> {
    let encoded = read_encoded_manifest(path, config)?;
    let digest = integrity_digest(&encoded);
    if encoded.len() as u64 != expected.encoded_len
        || digest.crc32c.get() != expected.encoded_crc32c
        || digest.sha256 != expected.encoded_sha256
    {
        return Err(RelationalRowPagePublicationError::Corrupt(
            "row-page generation manifest does not match its canonical binding".to_string(),
        ));
    }
    decode_manifest(&encoded, config)
}

pub(super) fn read_manifest_with_work_context(
    path: &Path,
    config: RelationalRowPagePublicationConfig,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<RelationalRowPageRootManifest, RelationalRowPagePublicationError> {
    let Some(work) = work else {
        return read_manifest(path, config);
    };
    let encoded = checkpoint::read_encoded(path, config, work)?;
    decode_manifest_inner(&encoded, config, Some(work))
}

pub(super) fn read_bound_manifest_with_work_context(
    path: &Path,
    config: RelationalRowPagePublicationConfig,
    expected: RelationalRowPageArtifactMetadata,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<RelationalRowPageRootManifest, RelationalRowPagePublicationError> {
    let Some(work) = work else {
        return read_bound_manifest(path, config, expected);
    };
    let encoded = checkpoint::read_encoded(path, config, work)?;
    let digest = work
        .integrity(&encoded)
        .map_err(super::root::checkpoint::work_error)?;
    if encoded.len() as u64 != expected.encoded_len
        || digest.crc32c.get() != expected.encoded_crc32c
        || digest.sha256 != expected.encoded_sha256
    {
        return Err(RelationalRowPagePublicationError::Corrupt(
            "row-page generation manifest does not match its canonical binding".into(),
        ));
    }
    decode_manifest_inner(&encoded, config, Some(work))
}

fn read_encoded_manifest(
    path: &Path,
    config: RelationalRowPagePublicationConfig,
) -> Result<Vec<u8>, RelationalRowPagePublicationError> {
    let max_bytes = config.max_manifest_bytes.get();
    let max_bytes_u64 = u64::try_from(max_bytes).map_err(|_| {
        RelationalRowPagePublicationError::Admission(
            "row-page manifest limit overflows u64".to_string(),
        )
    })?;
    let read_limit = max_bytes_u64.checked_add(1).ok_or_else(|| {
        RelationalRowPagePublicationError::Admission(
            "row-page manifest read limit overflows u64".to_string(),
        )
    })?;
    let file = File::open(path).map_err(durability("open row-page manifest"))?;
    let encoded_len = file
        .metadata()
        .map_err(durability("read row-page manifest metadata"))?
        .len();
    if encoded_len > max_bytes_u64 {
        return Err(RelationalRowPagePublicationError::Admission(format!(
            "row-page manifest contains {encoded_len} bytes, exceeding limit {}",
            config.max_manifest_bytes
        )));
    }
    let capacity = usize::try_from(encoded_len).map_err(|_| {
        RelationalRowPagePublicationError::Admission(
            "row-page manifest length overflows usize".to_string(),
        )
    })?;
    let mut encoded = Vec::with_capacity(capacity);
    file.take(read_limit)
        .read_to_end(&mut encoded)
        .map_err(durability("read row-page manifest"))?;
    if encoded.len() > max_bytes {
        return Err(RelationalRowPagePublicationError::Admission(format!(
            "row-page manifest exceeds limit {}",
            config.max_manifest_bytes
        )));
    }
    Ok(encoded)
}

fn decode_manifest(
    encoded: &[u8],
    config: RelationalRowPagePublicationConfig,
) -> Result<RelationalRowPageRootManifest, RelationalRowPagePublicationError> {
    decode_manifest_inner(encoded, config, None)
}

/// The row-page format version named by a manifest magic, or `None` when the
/// header is not a row-page manifest magic at all (wrong prefix, non-digit
/// version, or version 0).
fn manifest_format_version(encoded: &[u8]) -> Option<u16> {
    match hawdb_core::parse_versioned_magic(
        MANIFEST_MAGIC_PREFIX,
        2,
        encoded,
        ROW_PAGE_FORMAT_VERSION,
    ) {
        hawdb_core::VersionedMagic::Known(version) | hawdb_core::VersionedMagic::Newer(version) => {
            Some(version)
        }
        hawdb_core::VersionedMagic::Malformed => None,
    }
}

fn decode_manifest_inner(
    encoded: &[u8],
    config: RelationalRowPagePublicationConfig,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<RelationalRowPageRootManifest, RelationalRowPagePublicationError> {
    let unit = start_unit(work)?;
    let (format_version, layout) = match manifest_format_version(encoded) {
        Some(ROW_PAGE_FORMAT_VERSION) => (ROW_PAGE_FORMAT_VERSION, IndexSchemaLayout::Combined),
        Some(5) => (5, IndexSchemaLayout::Combined),
        Some(4) => (4, IndexSchemaLayout::Include),
        Some(3) => (3, IndexSchemaLayout::Predicate),
        Some(2) => (2, IndexSchemaLayout::Full),
        // Fixed-slot v1 databases must be recreated; a newer release's
        // manifest needs a newer reader. Neither is corruption.
        Some(found) if found == 1 || found > ROW_PAGE_FORMAT_VERSION => {
            return Err(RelationalRowPagePublicationError::UnsupportedFormat(
                hawdb_core::error::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::RELATIONAL_ROW_PAGE_FORMAT,
                    found,
                    supported: ROW_PAGE_FORMAT_VERSION,
                },
            ))
        }
        _ => {
            return Err(RelationalRowPagePublicationError::Corrupt(
                "invalid row-page manifest header".into(),
            ))
        }
    };
    let chunked = format_version == ROW_PAGE_FORMAT_VERSION;
    if encoded.len() < MANIFEST_HEADER_BYTES {
        return Err(RelationalRowPagePublicationError::Corrupt(
            "invalid row-page manifest header".into(),
        ));
    }
    let version = read_u16(&encoded[8..10]);
    let flags = read_u16(&encoded[10..12]);
    if version != MANIFEST_VERSION || flags != 0 {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "unsupported row-page manifest version {version} or flags {flags}"
        )));
    }
    let generation = read_u64(&encoded[12..20]);
    let source_commit_epoch = read_u64(&encoded[20..28]);
    let previous = read_u64(&encoded[28..36]);
    let target_page_bytes = u64::from(read_u32(&encoded[36..40]));
    let max_page_bytes = u64::from(read_u32(&encoded[40..44]));
    let dirty_page_count = read_u64(&encoded[44..52]);
    let root_page_count = read_u64(&encoded[52..60]);
    let table_count = read_u32(&encoded[60..64]) as usize;
    let payload_len = read_u32(&encoded[64..68]) as usize;
    if table_count > config.max_tables.get() {
        return Err(RelationalRowPagePublicationError::Admission(format!(
            "row-page manifest declares {table_count} tables, exceeding limit {}",
            config.max_tables
        )));
    }
    let expected_len = MANIFEST_HEADER_BYTES
        .checked_add(payload_len)
        .ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(
                "row-page manifest length overflow".to_string(),
            )
        })?;
    if encoded.len() != expected_len {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "row-page manifest contains {} bytes, expected {expected_len}",
            encoded.len()
        )));
    }
    let page_artifact = decode_artifact(&encoded[68..112]);
    let root_descriptor_artifact = decode_artifact(&encoded[112..156]);
    let root_key_artifact = decode_artifact(&encoded[156..200]);
    let root_set_digest = Sha256Digest::from_bytes(
        encoded[200..232]
            .try_into()
            .expect("root-set digest length was checked"),
    );
    let overflow_generation = read_u64(&encoded[232..240]);
    let overflow_source_commit_epoch = read_u64(&encoded[240..248]);
    let overflow_root_set_digest = Sha256Digest::from_bytes(
        encoded[248..280]
            .try_into()
            .expect("overflow root digest length was checked"),
    );
    let overflow_root = if overflow_generation == 0 {
        if overflow_source_commit_epoch != 0 || overflow_root_set_digest.as_bytes() != &[0u8; 32] {
            return Err(RelationalRowPagePublicationError::Corrupt(
                "row-page manifest has a partial overflow binding".to_string(),
            ));
        }
        None
    } else {
        Some(crate::relational::RelationalOverflowRootBinding {
            generation: overflow_generation,
            source_commit_epoch: overflow_source_commit_epoch,
            root_set_digest: overflow_root_set_digest,
        })
    };
    let payload = &encoded[MANIFEST_HEADER_BYTES..];
    finish_unit(unit);
    let mut hasher = IntegrityHasher::new();
    match work {
        Some(work) => {
            super::root::checkpoint::hash(
                &mut hasher,
                &encoded[..MANIFEST_INTEGRITY_OFFSET],
                work,
            )?;
            super::root::checkpoint::hash(&mut hasher, payload, work)?;
        }
        None => {
            hasher.update(&encoded[..MANIFEST_INTEGRITY_OFFSET]);
            hasher.update(payload);
        }
    }
    let digest = hasher.finish();
    let unit = start_unit(work)?;
    if digest.crc32c.get() != read_u32(&encoded[280..284])
        || digest.sha256.as_bytes() != &encoded[284..316]
    {
        return Err(RelationalRowPagePublicationError::Corrupt(
            "row-page manifest checksum mismatch".to_string(),
        ));
    }
    let trailer_offset = payload
        .len()
        .checked_sub(OCCUPANCY_TRAILER_BYTES)
        .ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(
                "row-page manifest lacks its occupancy trailer".to_string(),
            )
        })?;
    let relocated_page_count = read_u64(&payload[trailer_offset..trailer_offset + 8]);
    let generation_count = read_u32(&payload[trailer_offset + 8..]) as usize;
    let generations_offset = generation_count
        .checked_mul(PHYSICAL_GENERATION_BYTES)
        .and_then(|bytes| trailer_offset.checked_sub(bytes))
        .ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(
                "row-page physical-generation count exceeds its manifest payload".to_string(),
            )
        })?;
    let (tables_end, dir_generations) = if chunked {
        let dir_count_offset = generations_offset.checked_sub(4).ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(
                "row-page manifest lacks its dir-generation count".to_string(),
            )
        })?;
        let dir_count = read_u32(&payload[dir_count_offset..generations_offset]) as usize;
        let dir_start = dir_count
            .checked_mul(DIR_GENERATION_BYTES)
            .and_then(|bytes| dir_count_offset.checked_sub(bytes))
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(
                    "row-page dir-generation count exceeds its manifest payload".to_string(),
                )
            })?;
        let mut dir_gens = Vec::with_capacity(dir_count);
        for entry in payload[dir_start..dir_count_offset]
            .as_chunks::<DIR_GENERATION_BYTES>()
            .0
            .iter()
        {
            dir_gens.push(super::RelationalRowPageDirGeneration {
                generation: read_u64(&entry[..8]),
                allocated_bytes: read_u64(&entry[8..16]),
            });
        }
        (dir_start, dir_gens)
    } else {
        (generations_offset, Vec::new())
    };
    finish_unit(unit);
    let tables = decode_tables(
        &payload[..tables_end],
        table_count,
        config,
        work,
        layout,
        chunked,
    )?;
    let mut physical_generations = Vec::with_capacity(generation_count);
    for entry in payload[generations_offset..trailer_offset]
        .as_chunks::<PHYSICAL_GENERATION_BYTES>()
        .0
        .iter()
    {
        let unit = start_unit(work)?;
        physical_generations.push(RelationalRowPagePhysicalGeneration {
            generation: read_u64(&entry[..8]),
            allocated_pages: read_u64(&entry[8..16]),
            allocated_bytes: read_u64(&entry[16..24]),
            live_pages: read_u64(&entry[24..32]),
            live_bytes: read_u64(&entry[32..40]),
        });
        finish_unit(unit);
    }
    let manifest = RelationalRowPageRootManifest {
        format_version,
        generation,
        source_commit_epoch,
        previous_generation: (previous != 0).then_some(previous),
        target_page_bytes,
        max_page_bytes,
        dirty_page_count,
        relocated_page_count,
        root_page_count,
        page_artifact,
        root_descriptor_artifact,
        root_key_artifact,
        root_set_digest,
        overflow_root,
        tables,
        physical_generations,
        dir_generations,
    };
    validate_manifest_inner(&manifest, config, ErrorClass::Corrupt, work, layout)?;
    if let Some(work) = work {
        work.checkpoint()
            .map_err(super::root::checkpoint::work_error)?;
    }
    Ok(manifest)
}

/// The v2 manifest stores the writer's target and maximum page sizes as
/// `u32`. A host configuration outside that range is an admission error at
/// publication preflight, never a panic while the manifest is encoded.
pub(super) fn encodable_page_sizes(
    target_page_bytes: u64,
    max_page_bytes: u64,
) -> Result<(u32, u32), RelationalRowPagePublicationError> {
    match (
        u32::try_from(target_page_bytes),
        u32::try_from(max_page_bytes),
    ) {
        (Ok(target), Ok(max)) => Ok((target, max)),
        _ => Err(RelationalRowPagePublicationError::Admission(format!(
            "row-page target/maximum page sizes {target_page_bytes}/{max_page_bytes} exceed \
             the format's u32 limit {}",
            u32::MAX
        ))),
    }
}

fn validate_manifest_inner(
    manifest: &RelationalRowPageRootManifest,
    config: RelationalRowPagePublicationConfig,
    class: ErrorClass,
    work: Option<&crate::background::CheckpointWorkContext>,
    layout: IndexSchemaLayout,
) -> Result<(), RelationalRowPagePublicationError> {
    let unit = start_unit(work)?;
    let fail = |message| class.error(message);
    if manifest.generation == 0
        || (manifest.source_commit_epoch == 0
            && (manifest.root_page_count != 0 || !manifest.tables.is_empty()))
    {
        return Err(fail(format!(
            "invalid row-page generation/epoch {}/{}",
            manifest.generation, manifest.source_commit_epoch
        )));
    }
    if manifest
        .previous_generation
        .is_some_and(|previous| previous >= manifest.generation)
    {
        return Err(fail(format!(
            "previous row-page generation {:?} does not precede generation {}",
            manifest.previous_generation, manifest.generation
        )));
    }
    if let Some(binding) = manifest.overflow_root
        && (binding.generation != manifest.generation
            || binding.source_commit_epoch != manifest.source_commit_epoch)
    {
        return Err(fail(format!(
            "row-page overflow root identifies generation/epoch {}/{}, expected {}/{}",
            binding.generation,
            binding.source_commit_epoch,
            manifest.generation,
            manifest.source_commit_epoch
        )));
    }
    if manifest.max_page_bytes < super::super::ROW_PAGE_HEADER_BYTES as u64
        || manifest.max_page_bytes > config.page_limits.max_page_bytes.get() as u64
        || manifest.target_page_bytes == 0
        || manifest.target_page_bytes > manifest.max_page_bytes
    {
        return Err(fail(format!(
            "row-page target/maximum page sizes {}/{} are outside the reader limit {}",
            manifest.target_page_bytes, manifest.max_page_bytes, config.page_limits.max_page_bytes
        )));
    }
    // Every dirty page is a root page of this generation, so the root-page
    // limit bounds it. The writer's `max_dirty_pages` is an admission limit
    // for one publication, not a property of a valid manifest (#1593).
    if manifest.dirty_page_count > config.max_root_pages.get() {
        return Err(fail(format!(
            "row-page manifest declares {} dirty pages, exceeding root-page limit {}",
            manifest.dirty_page_count, config.max_root_pages
        )));
    }
    let written_page_count = manifest
        .dirty_page_count
        .checked_add(manifest.relocated_page_count)
        .ok_or_else(|| fail("row-page written-page count overflow".to_string()))?;
    if written_page_count > manifest.root_page_count {
        return Err(fail(
            "row-page written pages exceed the live root".to_string(),
        ));
    }
    let max_page_artifact_bytes = written_page_count
        .checked_mul(manifest.max_page_bytes)
        .ok_or_else(|| fail("row-page artifact length overflow".to_string()))?;
    if manifest.page_artifact.encoded_len > max_page_artifact_bytes
        || (written_page_count == 0) != (manifest.page_artifact.encoded_len == 0)
    {
        return Err(fail(format!(
            "row-page artifact declares {} bytes for {written_page_count} pages",
            manifest.page_artifact.encoded_len
        )));
    }
    if manifest.root_page_count > config.max_root_pages.get() {
        return Err(fail(format!(
            "row-page root declares {} pages, exceeding limit {}",
            manifest.root_page_count, config.max_root_pages
        )));
    }
    finish_unit(unit);
    validate_occupancy(manifest, config, class, work)?;
    let unit = start_unit(work)?;
    let chunked = manifest.format_version == ROW_PAGE_FORMAT_VERSION;
    if !chunked {
        let expected_descriptor_bytes = manifest
            .root_page_count
            .checked_mul(super::root::ROOT_DESCRIPTOR_BYTES as u64)
            .ok_or_else(|| fail("row-page descriptor length overflow".to_string()))?;
        if manifest.root_descriptor_artifact.encoded_len != expected_descriptor_bytes {
            return Err(fail(format!(
                "row-page descriptor artifact declares {} bytes, expected {expected_descriptor_bytes}",
                manifest.root_descriptor_artifact.encoded_len
            )));
        }
        if manifest.root_key_artifact.encoded_len > config.max_root_key_bytes.get() {
            return Err(fail(format!(
                "row-page root keys contain {} bytes, exceeding limit {}",
                manifest.root_key_artifact.encoded_len, config.max_root_key_bytes
            )));
        }
    } else {
        if manifest.root_key_artifact.encoded_len != 0 {
            return Err(fail(
                "chunked row-page manifest must not carry a flat root key artifact".to_string(),
            ));
        }
        let mut prev_dir_gen = 0_u64;
        let mut current_dir_bytes = 0_u64;
        for entry in &manifest.dir_generations {
            if entry.generation <= prev_dir_gen
                || entry.generation > manifest.generation
                || entry.allocated_bytes == 0
            {
                return Err(fail(
                    "chunked row-page dir generations are unordered or invalid".to_string(),
                ));
            }
            if entry.generation == manifest.generation {
                current_dir_bytes = entry.allocated_bytes;
            }
            prev_dir_gen = entry.generation;
        }
        if current_dir_bytes != manifest.root_descriptor_artifact.encoded_len {
            return Err(fail(
                "chunked row-page dir artifact length does not match its dir-generation entry"
                    .to_string(),
            ));
        }
    }
    if manifest.tables.len() > config.max_tables.get() {
        return Err(fail(format!(
            "row-page manifest contains {} tables, exceeding limit {}",
            manifest.tables.len(),
            config.max_tables
        )));
    }
    let mut expected_descriptor = 0u64;
    let mut previous_table: Option<&str> = None;
    finish_unit(unit);
    for table in &manifest.tables {
        let unit = start_unit(work)?;
        if table.table.is_empty() || table.table.len() > config.max_table_name_bytes.get() {
            return Err(fail(format!(
                "row-page table name contains {} bytes, outside admitted range",
                table.table.len()
            )));
        }
        if previous_table.is_some_and(|previous| previous >= table.table.as_str()) {
            return Err(fail(
                "row-page table roots are not strictly ordered".to_string(),
            ));
        }
        if table.column_count.get() as usize > config.page_limits.max_columns.get() {
            return Err(fail(format!(
                "table {} declares {} columns, exceeding limit {}",
                table.table, table.column_count, config.page_limits.max_columns
            )));
        }
        if table.last_row_id < 0
            || (!table.schema.primary_key.is_empty() && table.last_row_id != 0)
            || (table.schema.primary_key.is_empty() && table.row_count > table.last_row_id as u64)
        {
            return Err(fail(format!(
                "table {} has an invalid hidden row ID allocator",
                table.table
            )));
        }
        if table.schema.name != table.table
            || table.schema.columns.len() != table.column_count.get() as usize
        {
            return Err(fail(format!(
                "table {} has a mismatched row-page schema",
                table.table
            )));
        }
        finish_unit(unit);
        match work {
            Some(work) => work.classify(|work| crate::relational::codec::validate_relational_table_schema_codec_shape_with_work_context(
                &table.schema, config.page_limits.max_columns.get(), work,
            )).map_err(|error| map_classified_error(error, class)),
            None => crate::relational::codec::validate_relational_table_schema_codec_shape(
                &table.schema, config.page_limits.max_columns.get(),
            ).map_err(|error| fail(error.to_string())),
        }?;
        let schema_digest = match work {
            Some(work) => work
                .classify(|work| {
                    crate::relational::index_shadow::schema_digest_for_binding(
                        &table.schema,
                        Some(table.schema_digest),
                        Some(work),
                    )
                })
                .map_err(|error| map_classified_error(error, class)),
            None => crate::relational::index_shadow::schema_digest_for_binding(
                &table.schema,
                Some(table.schema_digest),
                None,
            )
            .map_err(|error| fail(error.to_string())),
        }?;
        let mut unit = start_unit(work)?;
        if schema_digest != table.schema_digest {
            return Err(fail(format!(
                "table {} row-page schema digest mismatch",
                table.table
            )));
        }
        if !chunked && table.first_descriptor != expected_descriptor {
            return Err(fail(format!(
                "table {} starts at descriptor {}, expected {expected_descriptor}",
                table.table, table.first_descriptor
            )));
        }
        if chunked && table.first_descriptor != 0 {
            return Err(fail(format!(
                "chunked table {} must have zero first_descriptor",
                table.table
            )));
        }
        if chunked && (table.page_count > 0) != table.dir_root.is_some() {
            return Err(fail(format!(
                "chunked table {} dir_root presence does not match page_count",
                table.table
            )));
        }
        if !chunked && table.dir_root.is_some() {
            return Err(fail(format!(
                "flat table {} must not carry a dir_root",
                table.table
            )));
        }
        expected_descriptor = expected_descriptor
            .checked_add(table.page_count)
            .ok_or_else(|| fail("row-page table descriptor count overflow".to_string()))?;
        if table.page_count == 0 {
            if table.row_count != 0
                || !table.lower_bound.is_empty()
                || !table.upper_bound.is_empty()
            {
                return Err(fail(format!(
                    "empty table {} has rows or non-empty key bounds",
                    table.table
                )));
            }
        } else {
            let max_rows = table
                .page_count
                .checked_mul(config.page_limits.max_rows.get() as u64)
                .ok_or_else(|| fail("row-page table row limit overflow".to_string()))?;
            if table.row_count < table.page_count || table.row_count > max_rows {
                return Err(fail(format!(
                    "table {} declares {} rows across {} pages",
                    table.table, table.row_count, table.page_count
                )));
            }
            finish_unit(unit.take());
            let ordering = match work {
                Some(work) => {
                    super::root::checkpoint::compare(&table.lower_bound, &table.upper_bound, work)?
                }
                None => table.lower_bound.cmp(&table.upper_bound),
            };
            unit = start_unit(work)?;
            if table.lower_bound.is_empty()
                || table.upper_bound.is_empty()
                || ordering == std::cmp::Ordering::Greater
                || table.lower_bound.len() > config.page_limits.max_key_bytes.get()
                || table.upper_bound.len() > config.page_limits.max_key_bytes.get()
            {
                return Err(fail(format!(
                    "table {} has invalid row-page key bounds",
                    table.table
                )));
            }
        }
        previous_table = Some(&table.table);
        finish_unit(unit);
    }
    if expected_descriptor != manifest.root_page_count {
        return Err(fail(format!(
            "table roots cover {expected_descriptor} descriptors, expected {}",
            manifest.root_page_count
        )));
    }
    let digest = match work {
        Some(work) => {
            checkpoint::root_set_digest_for_layout(&manifest.tables, work, layout, chunked)?
        }
        None => root_set_digest_inner(&manifest.tables, layout, chunked)?,
    };
    if digest != manifest.root_set_digest {
        return Err(fail("row-page root-set digest mismatch".to_string()));
    }
    Ok(())
}

fn validate_occupancy(
    manifest: &RelationalRowPageRootManifest,
    config: RelationalRowPagePublicationConfig,
    class: ErrorClass,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<(), RelationalRowPagePublicationError> {
    let unit = start_unit(work)?;
    let fail = |message: &str| class.error(message.to_string());
    if manifest.physical_generations.len()
        > config.max_manifest_bytes.get() / PHYSICAL_GENERATION_BYTES
        || u32::try_from(manifest.physical_generations.len()).is_err()
    {
        return Err(fail(
            "row-page physical-generation inventory exceeds the manifest limit",
        ));
    }
    let mut previous = 0;
    let mut live_pages = 0u64;
    let mut current_allocation = 0;
    let mut current_bytes = 0;
    finish_unit(unit);
    for entry in &manifest.physical_generations {
        let unit = start_unit(work)?;
        if entry.generation <= previous || entry.generation > manifest.generation {
            return Err(fail(
                "row-page physical generations are unordered or outside the root generation",
            ));
        }
        if entry.live_pages == 0
            || entry.live_pages > entry.allocated_pages
            || entry.allocated_pages > config.max_root_pages.get()
            || entry.live_bytes == 0
            || entry.live_bytes > entry.allocated_bytes
            || entry
                .allocated_pages
                .checked_mul(manifest.max_page_bytes)
                .is_none_or(|limit| entry.allocated_bytes > limit)
        {
            return Err(fail(
                "row-page physical generation has invalid live/allocated counts",
            ));
        }
        live_pages = live_pages
            .checked_add(entry.live_pages)
            .ok_or_else(|| fail("row-page live-page count overflow"))?;
        if entry.generation == manifest.generation {
            current_allocation = entry.allocated_pages;
            current_bytes = entry.allocated_bytes;
            if entry.live_pages != entry.allocated_pages
                || entry.live_bytes != entry.allocated_bytes
            {
                return Err(fail("new row-page generation contains unreferenced pages"));
            }
        }
        previous = entry.generation;
        finish_unit(unit);
    }
    let unit = start_unit(work)?;
    if live_pages != manifest.root_page_count {
        return Err(fail("row-page live-page inventory does not cover the root"));
    }
    if current_allocation != manifest.dirty_page_count + manifest.relocated_page_count
        || current_bytes != manifest.page_artifact.encoded_len
    {
        return Err(fail(
            "row-page current-generation inventory does not match the written pages",
        ));
    }
    finish_unit(unit);
    Ok(())
}

fn encode_tables(
    tables: &[RelationalRowPageTableRoot],
    work: Option<&crate::background::CheckpointWorkContext>,
    layout: IndexSchemaLayout,
    chunked: bool,
) -> Result<Vec<u8>, RelationalRowPagePublicationError> {
    let mut encoded = Vec::new();
    for table in tables {
        encode_raw_bytes(table.table.as_bytes(), &mut encoded, work)?;
        let schema = match work {
            Some(work) => {
                crate::relational::codec::encode_relational_table_schema_with_layout_and_work(
                    &table.schema,
                    layout,
                    work,
                )
            }
            None => crate::relational::codec::encode_relational_table_schema_for_layout(
                &table.schema,
                layout,
            ),
        }
        .map_err(map_schema_encode_error)?;
        encode_raw_bytes(&schema, &mut encoded, work)?;
        let unit = start_unit(work)?;
        encoded.extend_from_slice(table.schema_digest.as_bytes());
        encoded.extend_from_slice(&table.column_count.get().to_le_bytes());
        encoded.extend_from_slice(&table.row_count.to_le_bytes());
        encoded.extend_from_slice(&table.last_row_id.to_le_bytes());
        encoded.extend_from_slice(&table.next_page_id.get().to_le_bytes());
        encoded.extend_from_slice(&table.first_descriptor.to_le_bytes());
        encoded.extend_from_slice(&table.page_count.to_le_bytes());
        finish_unit(unit);
        encode_raw_bytes(&table.lower_bound, &mut encoded, work)?;
        encode_raw_bytes(&table.upper_bound, &mut encoded, work)?;
        if chunked {
            let unit = start_unit(work)?;
            match table.dir_root {
                Some(dir_root) => {
                    encoded.push(1);
                    dir_root.root.encode_into(&mut encoded);
                    encoded.push(dir_root.height);
                }
                None => encoded.push(0),
            }
            finish_unit(unit);
        }
    }
    finish_work(work)?;
    Ok(encoded)
}

fn decode_tables(
    payload: &[u8],
    table_count: usize,
    config: RelationalRowPagePublicationConfig,
    work: Option<&crate::background::CheckpointWorkContext>,
    layout: IndexSchemaLayout,
    chunked: bool,
) -> Result<Vec<RelationalRowPageTableRoot>, RelationalRowPagePublicationError> {
    let unit = start_unit(work)?;
    let mut tables = Vec::with_capacity(table_count);
    finish_unit(unit);
    let mut offset = 0usize;
    for _ in 0..table_count {
        let table = decode_utf8_bytes(
            payload,
            &mut offset,
            config.max_table_name_bytes.get(),
            "table name",
            work,
        )?;
        let schema_bytes = decode_raw_bytes(
            payload,
            &mut offset,
            config.max_manifest_bytes.get(),
            "table schema",
            work,
        )?;
        let schema = match work {
            Some(work) => {
                crate::relational::codec::decode_relational_table_schema_with_layout_and_work(
                    &schema_bytes,
                    layout,
                    config.max_manifest_bytes.get(),
                    config.page_limits.max_columns.get(),
                    work,
                )
            }
            None => crate::relational::codec::decode_relational_table_schema_for_layout(
                &schema_bytes,
                config.max_manifest_bytes.get(),
                config.page_limits.max_columns.get(),
                layout,
            ),
        }
        .map_err(map_schema_decode_error)?;
        let unit = start_unit(work)?;
        let schema_digest = Sha256Digest::from_bytes(
            take(payload, &mut offset, SHA256_BYTES, "table schema digest")?
                .try_into()
                .expect("schema digest length was checked"),
        );
        let column_count = NonZeroU32::new(read_u32(take(
            payload,
            &mut offset,
            4,
            "table column count",
        )?))
        .ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(
                "row-page table column count contains zero".to_string(),
            )
        })?;
        let row_count = read_u64(take(payload, &mut offset, 8, "table row count")?);
        let last_row_id = i64::from_le_bytes(
            take(payload, &mut offset, 8, "last hidden row ID")?
                .try_into()
                .expect("fixed width"),
        );
        let next_page_id = NonZeroU64::new(read_u64(take(
            payload,
            &mut offset,
            8,
            "next logical page id",
        )?))
        .ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(
                "row-page table allocator contains zero".to_string(),
            )
        })?;
        let first_descriptor = read_u64(take(payload, &mut offset, 8, "first descriptor ordinal")?);
        let page_count = read_u64(take(payload, &mut offset, 8, "table page count")?);
        finish_unit(unit);
        let lower_bound = decode_raw_bytes(
            payload,
            &mut offset,
            config.page_limits.max_key_bytes.get(),
            "table lower bound",
            work,
        )?;
        let upper_bound = decode_raw_bytes(
            payload,
            &mut offset,
            config.page_limits.max_key_bytes.get(),
            "table upper bound",
            work,
        )?;
        let dir_root = if chunked {
            let tag = take(payload, &mut offset, 1, "table dir root flag")?[0];
            match tag {
                0 => None,
                1 => {
                    let ref_bytes = take(
                        payload,
                        &mut offset,
                        hawdb_storage_codec::row_page_dir::ROW_PAGE_DIR_BLOCK_REF_BYTES,
                        "table dir root ref",
                    )?;
                    let root = super::RowPageDirBlockRef::decode(ref_bytes).map_err(|error| {
                        RelationalRowPagePublicationError::Corrupt(error.to_string())
                    })?;
                    let height = take(payload, &mut offset, 1, "table dir root height")?[0];
                    if height == 0
                        || height > hawdb_storage_codec::row_page_dir::MAX_ROW_PAGE_DIR_TREE_HEIGHT
                    {
                        return Err(RelationalRowPagePublicationError::Corrupt(
                            "row-page dir root height is invalid".to_string(),
                        ));
                    }
                    Some(super::RowPageDirTableRoot { root, height })
                }
                _ => {
                    return Err(RelationalRowPagePublicationError::Corrupt(
                        "invalid row-page dir root flag".to_string(),
                    ));
                }
            }
        } else {
            None
        };
        let unit = start_unit(work)?;
        tables.push(RelationalRowPageTableRoot {
            last_row_id,
            table,
            schema,
            schema_digest,
            column_count,
            row_count,
            next_page_id,
            first_descriptor,
            page_count,
            lower_bound,
            upper_bound,
            dir_root,
        });
        finish_unit(unit);
    }
    if offset != payload.len() {
        return Err(RelationalRowPagePublicationError::Corrupt(
            "row-page manifest contains trailing table bytes".to_string(),
        ));
    }
    if let Some(work) = work {
        work.checkpoint()
            .map_err(super::root::checkpoint::work_error)?;
    }
    Ok(tables)
}

fn map_schema_encode_error(
    error: crate::relational::RelationalError,
) -> RelationalRowPagePublicationError {
    match error {
        crate::relational::RelationalError::UnsupportedFormat(error) => {
            RelationalRowPagePublicationError::UnsupportedFormat(error)
        }
        crate::relational::RelationalError::FileDescriptors(error) => {
            RelationalRowPagePublicationError::FileDescriptors(error)
        }
        crate::relational::RelationalError::Stopped(reason) => {
            RelationalRowPagePublicationError::Stopped(reason)
        }
        crate::relational::RelationalError::Admission(message)
        | crate::relational::RelationalError::LiveOverlayLimit { message, .. }
        | crate::relational::RelationalError::Schema(message)
        | crate::relational::RelationalError::Constraint(message) => {
            RelationalRowPagePublicationError::Admission(message)
        }
        crate::relational::RelationalError::Durability(message) => {
            RelationalRowPagePublicationError::Durability(message)
        }
        crate::relational::RelationalError::Corruption(message) => {
            RelationalRowPagePublicationError::Corrupt(message)
        }
    }
}

fn map_schema_decode_error(
    error: crate::relational::RelationalError,
) -> RelationalRowPagePublicationError {
    match error {
        crate::relational::RelationalError::UnsupportedFormat(error) => {
            RelationalRowPagePublicationError::UnsupportedFormat(error)
        }
        crate::relational::RelationalError::FileDescriptors(error) => {
            RelationalRowPagePublicationError::FileDescriptors(error)
        }
        crate::relational::RelationalError::Stopped(reason) => {
            RelationalRowPagePublicationError::Stopped(reason)
        }
        crate::relational::RelationalError::Admission(message)
        | crate::relational::RelationalError::LiveOverlayLimit { message, .. } => {
            RelationalRowPagePublicationError::Admission(message)
        }
        crate::relational::RelationalError::Durability(message) => {
            RelationalRowPagePublicationError::Durability(message)
        }
        crate::relational::RelationalError::Schema(message)
        | crate::relational::RelationalError::Constraint(message)
        | crate::relational::RelationalError::Corruption(message) => {
            RelationalRowPagePublicationError::Corrupt(message)
        }
    }
}

fn encode_artifact(metadata: RelationalRowPageArtifactMetadata, encoded: &mut Vec<u8>) {
    encoded.extend_from_slice(&metadata.encoded_len.to_le_bytes());
    encoded.extend_from_slice(&metadata.encoded_crc32c.to_le_bytes());
    encoded.extend_from_slice(metadata.encoded_sha256.as_bytes());
}

fn decode_artifact(encoded: &[u8]) -> RelationalRowPageArtifactMetadata {
    debug_assert_eq!(encoded.len(), ARTIFACT_METADATA_BYTES);
    RelationalRowPageArtifactMetadata {
        encoded_len: read_u64(&encoded[..8]),
        encoded_crc32c: read_u32(&encoded[8..12]),
        encoded_sha256: Sha256Digest::from_bytes(
            encoded[12..44]
                .try_into()
                .expect("artifact digest length was checked"),
        ),
    }
}

fn encode_raw_bytes(
    bytes: &[u8],
    encoded: &mut Vec<u8>,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<(), RelationalRowPagePublicationError> {
    let unit = start_unit(work)?;
    let len = u32::try_from(bytes.len()).map_err(|_| {
        RelationalRowPagePublicationError::Admission(
            "row-page manifest field does not fit in u32".into(),
        )
    })?;
    encoded.extend_from_slice(&len.to_le_bytes());
    finish_unit(unit);
    append_bytes(encoded, bytes, work)
}

fn decode_utf8_bytes(
    encoded: &[u8],
    offset: &mut usize,
    max_len: usize,
    context: &str,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<String, RelationalRowPagePublicationError> {
    if let Some(work) = work {
        let len = read_u32(take(encoded, offset, 4, context)?) as usize;
        if len > max_len {
            return Err(RelationalRowPagePublicationError::Admission(format!(
                "row-page {context} contains {len} bytes, exceeding limit {max_len}"
            )));
        }
        let bytes = take(encoded, offset, len, context)?;
        return checkpoint::decode_text(bytes, context, work);
    }
    let bytes = decode_raw_bytes(encoded, offset, max_len, context, None)?;
    String::from_utf8(bytes).map_err(|error| {
        RelationalRowPagePublicationError::Corrupt(format!(
            "row-page {context} is not valid UTF-8: {error}"
        ))
    })
}

fn decode_raw_bytes(
    encoded: &[u8],
    offset: &mut usize,
    max_len: usize,
    context: &str,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<Vec<u8>, RelationalRowPagePublicationError> {
    let len = read_u32(take(encoded, offset, 4, context)?) as usize;
    if len > max_len {
        return Err(RelationalRowPagePublicationError::Admission(format!(
            "row-page {context} contains {len} bytes, exceeding limit {max_len}"
        )));
    }
    let bytes = take(encoded, offset, len, context)?;
    match work {
        Some(work) => super::root::checkpoint::clone_bytes(bytes, work),
        None => Ok(bytes.to_vec()),
    }
}

fn take<'a>(
    encoded: &'a [u8],
    offset: &mut usize,
    len: usize,
    context: &str,
) -> Result<&'a [u8], RelationalRowPagePublicationError> {
    let end = offset.checked_add(len).ok_or_else(|| {
        RelationalRowPagePublicationError::Corrupt(format!("row-page {context} length overflow"))
    })?;
    let bytes = encoded.get(*offset..end).ok_or_else(|| {
        RelationalRowPagePublicationError::Corrupt(format!("truncated row-page {context}"))
    })?;
    *offset = end;
    Ok(bytes)
}

fn read_u16(encoded: &[u8]) -> u16 {
    u16::from_le_bytes(encoded.try_into().expect("u16 field has a fixed length"))
}

fn read_u32(encoded: &[u8]) -> u32 {
    u32::from_le_bytes(encoded.try_into().expect("u32 field has a fixed length"))
}

fn read_u64(encoded: &[u8]) -> u64 {
    u64::from_le_bytes(encoded.try_into().expect("u64 field has a fixed length"))
}

#[derive(Clone, Copy)]
enum ErrorClass {
    Admission,
    Corrupt,
}

impl ErrorClass {
    fn error(self, message: String) -> RelationalRowPagePublicationError {
        match self {
            Self::Admission => RelationalRowPagePublicationError::Admission(message),
            Self::Corrupt => RelationalRowPagePublicationError::Corrupt(message),
        }
    }
}

fn start_unit(
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<Option<crate::background::CheckpointWorkUnit>, RelationalRowPagePublicationError> {
    work.map(|work| {
        work.start_unit()
            .map_err(super::root::checkpoint::work_error)
    })
    .transpose()
}

fn map_classified_error<E: std::fmt::Display>(
    error: crate::background::CheckpointOperationError<E>,
    class: ErrorClass,
) -> RelationalRowPagePublicationError {
    match error {
        crate::background::CheckpointOperationError::Work(error) => {
            super::root::checkpoint::work_error(error)
        }
        crate::background::CheckpointOperationError::Operation(error) => {
            class.error(error.to_string())
        }
    }
}

fn finish_unit(unit: Option<crate::background::CheckpointWorkUnit>) {
    if let Some(unit) = unit {
        unit.finish();
    }
}

fn append_bytes(
    encoded: &mut Vec<u8>,
    bytes: &[u8],
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<(), RelationalRowPagePublicationError> {
    match work {
        Some(work) => crate::relational::row_page::checkpoint::append(encoded, bytes, work)
            .map_err(Into::into),
        None => {
            encoded.extend_from_slice(bytes);
            Ok(())
        }
    }
}

fn hash_bytes(
    hasher: &mut IntegrityHasher,
    bytes: &[u8],
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<(), RelationalRowPagePublicationError> {
    match work {
        Some(work) => super::root::checkpoint::hash(hasher, bytes, work),
        None => {
            hasher.update(bytes);
            Ok(())
        }
    }
}

fn finish_work(
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<(), RelationalRowPagePublicationError> {
    if let Some(work) = work {
        work.checkpoint()
            .map_err(super::root::checkpoint::work_error)?;
    }
    Ok(())
}
