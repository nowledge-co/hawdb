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

use super::ROOT_DESCRIPTOR_BINDING_OFFSET;
use crate::file_io::File;
use crate::io::read_exact_at;
use crate::relational::row_page::publication::{
    durability, RelationalRowPageIntegrity, RelationalRowPagePublicationConfig,
    RelationalRowPagePublicationError, RelationalRowPageRootDescriptor,
    RelationalRowPageRootManifest,
};
use crate::relational::RelationalRowPageId;
use hawdb_integrity::{IntegrityHasher, Sha256Digest};
use std::num::NonZeroU64;

pub(in crate::relational::row_page::publication) const ROOT_DESCRIPTOR_BYTES: usize = 136;

pub(in crate::relational::row_page::publication) fn read_descriptor(
    descriptors: &mut File,
    keys: &mut File,
    ordinal: u64,
    manifest: &RelationalRowPageRootManifest,
    config: RelationalRowPagePublicationConfig,
) -> Result<RelationalRowPageRootDescriptor, RelationalRowPagePublicationError> {
    read_descriptor_at(descriptors, keys, ordinal, manifest, config)
}

pub(in crate::relational::row_page::publication) fn read_descriptor_at(
    descriptors: &File,
    keys: &File,
    ordinal: u64,
    manifest: &RelationalRowPageRootManifest,
    config: RelationalRowPagePublicationConfig,
) -> Result<RelationalRowPageRootDescriptor, RelationalRowPagePublicationError> {
    if ordinal >= manifest.root_page_count {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "row-page descriptor ordinal {ordinal} exceeds root page count {}",
            manifest.root_page_count
        )));
    }
    let descriptor_offset = ordinal
        .checked_mul(ROOT_DESCRIPTOR_BYTES as u64)
        .ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(
                "row-page descriptor offset overflow".to_string(),
            )
        })?;
    let mut encoded = [0u8; ROOT_DESCRIPTOR_BYTES];
    read_exact_at(descriptors, &mut encoded, descriptor_offset)
        .map_err(durability("read row-page root descriptor"))?;
    let wire = WireDescriptor::decode(&encoded);
    let (lower_bound, upper_bound) =
        read_key_bounds(keys, &wire, manifest.root_key_artifact.encoded_len, config)?;
    let mut hasher = IntegrityHasher::new();
    hasher.update(&manifest.generation.to_le_bytes());
    hasher.update(&ordinal.to_le_bytes());
    hasher.update(&encoded[..ROOT_DESCRIPTOR_BINDING_OFFSET]);
    hasher.update(&lower_bound);
    hasher.update(&upper_bound);
    let digest = hasher.finish();
    if digest.crc32c.get() != wire.binding_crc32c || digest.sha256 != wire.binding_sha256 {
        return Err(RelationalRowPagePublicationError::Corrupt(
            "row-page root descriptor binding checksum mismatch".to_string(),
        ));
    }
    let descriptor = RelationalRowPageRootDescriptor {
        logical_page_id: RelationalRowPageId::new(
            NonZeroU64::new(wire.logical_page_id).ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(
                    "row-page descriptor has a zero logical page id".to_string(),
                )
            })?,
        ),
        physical_generation: wire.physical_generation,
        physical_offset: wire.physical_offset,
        source_commit_epoch: wire.source_commit_epoch,
        row_count: wire.row_count,
        lower_bound,
        upper_bound,
        page_integrity: RelationalRowPageIntegrity {
            encoded_len: wire.encoded_len,
            page_crc32c: wire.page_crc32c,
            page_sha256: wire.page_sha256,
        },
    };
    validate_descriptor(
        &descriptor,
        manifest.generation,
        manifest.source_commit_epoch,
        config,
    )?;
    let index = manifest
        .physical_generations
        .binary_search_by_key(&descriptor.physical_generation, |entry| entry.generation)
        .map_err(|_| {
            RelationalRowPagePublicationError::Corrupt(
                "row-page descriptor references an unaccounted physical generation".to_string(),
            )
        })?;
    let allocated_bytes = manifest.physical_generations[index].allocated_bytes;
    if descriptor
        .physical_offset
        .checked_add(u64::from(descriptor.page_integrity.encoded_len))
        .is_none_or(|end| end > allocated_bytes)
    {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "row-page descriptor range {}+{} lies outside generation {} allocation {allocated_bytes}",
            descriptor.physical_offset,
            descriptor.page_integrity.encoded_len,
            descriptor.physical_generation
        )));
    }
    Ok(descriptor)
}

fn validate_key_slice(
    offset: u64,
    len: u32,
    artifact_len: u64,
    config: RelationalRowPagePublicationConfig,
    bound: &str,
) -> Result<usize, RelationalRowPagePublicationError> {
    let len = len as usize;
    if len == 0 || len > config.page_limits.max_key_bytes.get() {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "row-page {bound} key contains {len} bytes outside the admitted range"
        )));
    }
    let end = offset.checked_add(len as u64).ok_or_else(|| {
        RelationalRowPagePublicationError::Corrupt(format!("row-page {bound} key offset overflow"))
    })?;
    if end > artifact_len {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "row-page {bound} key exceeds its artifact"
        )));
    }
    Ok(len)
}

fn read_key_bounds(
    file: &File,
    wire: &WireDescriptor,
    artifact_len: u64,
    config: RelationalRowPagePublicationConfig,
) -> Result<(Vec<u8>, Vec<u8>), RelationalRowPagePublicationError> {
    let lower_len = validate_key_slice(
        wire.lower_offset,
        wire.lower_len,
        artifact_len,
        config,
        "lower",
    )?;
    let upper_len = validate_key_slice(
        wire.upper_offset,
        wire.upper_len,
        artifact_len,
        config,
        "upper",
    )?;
    if wire.lower_offset.checked_add(lower_len as u64) == Some(wire.upper_offset)
        && let Some(total_len) = lower_len.checked_add(upper_len)
    {
        let mut combined = vec![0; total_len];
        read_exact_at(file, &mut combined, wire.lower_offset)
            .map_err(durability("read row-page root key"))?;
        let upper = combined.split_off(lower_len);
        return Ok((combined, upper));
    }
    let mut lower = vec![0; lower_len];
    read_exact_at(file, &mut lower, wire.lower_offset)
        .map_err(durability("read row-page root key"))?;
    let mut upper = vec![0; upper_len];
    read_exact_at(file, &mut upper, wire.upper_offset)
        .map_err(durability("read row-page root key"))?;
    Ok((lower, upper))
}

pub(super) fn validate_descriptor(
    descriptor: &RelationalRowPageRootDescriptor,
    root_generation: u64,
    root_epoch: u64,
    config: RelationalRowPagePublicationConfig,
) -> Result<(), RelationalRowPagePublicationError> {
    if descriptor.physical_generation == 0 || descriptor.physical_generation > root_generation {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "row-page descriptor physical generation {} is outside 1..={root_generation}",
            descriptor.physical_generation
        )));
    }
    if descriptor.source_commit_epoch == 0 || descriptor.source_commit_epoch > root_epoch {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "row-page descriptor source epoch {} is outside 1..={root_epoch}",
            descriptor.source_commit_epoch
        )));
    }
    if descriptor.row_count == 0
        || descriptor.row_count as usize > config.page_limits.max_rows.get()
    {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "row-page descriptor row count {} is outside the admitted range",
            descriptor.row_count
        )));
    }
    if descriptor.page_integrity.encoded_len == 0
        || descriptor.page_integrity.encoded_len as usize > config.page_limits.max_page_bytes.get()
    {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "row-page descriptor encoded length {} is outside the admitted range",
            descriptor.page_integrity.encoded_len
        )));
    }
    if descriptor.lower_bound.is_empty()
        || descriptor.upper_bound.is_empty()
        || descriptor.lower_bound > descriptor.upper_bound
        || descriptor.lower_bound.len() > config.page_limits.max_key_bytes.get()
        || descriptor.upper_bound.len() > config.page_limits.max_key_bytes.get()
    {
        return Err(RelationalRowPagePublicationError::Corrupt(
            "row-page descriptor has invalid key bounds".to_string(),
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(in crate::relational::row_page::publication) struct WireDescriptor {
    pub logical_page_id: u64,
    pub physical_generation: u64,
    pub physical_offset: u64,
    pub source_commit_epoch: u64,
    pub row_count: u32,
    pub encoded_len: u32,
    pub lower_offset: u64,
    pub lower_len: u32,
    pub upper_offset: u64,
    pub upper_len: u32,
    pub page_crc32c: u32,
    pub page_sha256: Sha256Digest,
    pub binding_crc32c: u32,
    pub binding_sha256: Sha256Digest,
}

impl WireDescriptor {
    pub(in crate::relational::row_page::publication) fn encode(
        self,
    ) -> [u8; ROOT_DESCRIPTOR_BYTES] {
        let mut encoded = [0u8; ROOT_DESCRIPTOR_BYTES];
        encoded[0..8].copy_from_slice(&self.logical_page_id.to_le_bytes());
        encoded[8..16].copy_from_slice(&self.physical_generation.to_le_bytes());
        encoded[16..24].copy_from_slice(&self.physical_offset.to_le_bytes());
        encoded[24..32].copy_from_slice(&self.source_commit_epoch.to_le_bytes());
        encoded[32..36].copy_from_slice(&self.row_count.to_le_bytes());
        encoded[36..40].copy_from_slice(&self.encoded_len.to_le_bytes());
        encoded[40..48].copy_from_slice(&self.lower_offset.to_le_bytes());
        encoded[48..52].copy_from_slice(&self.lower_len.to_le_bytes());
        encoded[52..60].copy_from_slice(&self.upper_offset.to_le_bytes());
        encoded[60..64].copy_from_slice(&self.upper_len.to_le_bytes());
        encoded[64..68].copy_from_slice(&self.page_crc32c.to_le_bytes());
        encoded[68..100].copy_from_slice(self.page_sha256.as_bytes());
        encoded[100..104].copy_from_slice(&self.binding_crc32c.to_le_bytes());
        encoded[104..136].copy_from_slice(self.binding_sha256.as_bytes());
        encoded
    }

    pub(super) fn decode(encoded: &[u8; ROOT_DESCRIPTOR_BYTES]) -> Self {
        Self {
            logical_page_id: read_u64(&encoded[0..8]),
            physical_generation: read_u64(&encoded[8..16]),
            physical_offset: read_u64(&encoded[16..24]),
            source_commit_epoch: read_u64(&encoded[24..32]),
            row_count: read_u32(&encoded[32..36]),
            encoded_len: read_u32(&encoded[36..40]),
            lower_offset: read_u64(&encoded[40..48]),
            lower_len: read_u32(&encoded[48..52]),
            upper_offset: read_u64(&encoded[52..60]),
            upper_len: read_u32(&encoded[60..64]),
            page_crc32c: read_u32(&encoded[64..68]),
            page_sha256: Sha256Digest::from_bytes(
                encoded[68..100]
                    .try_into()
                    .expect("page digest length was checked"),
            ),
            binding_crc32c: read_u32(&encoded[100..104]),
            binding_sha256: Sha256Digest::from_bytes(
                encoded[104..136]
                    .try_into()
                    .expect("binding digest length was checked"),
            ),
        }
    }
}

fn read_u32(encoded: &[u8]) -> u32 {
    u32::from_le_bytes(encoded.try_into().expect("u32 field has a fixed length"))
}

fn read_u64(encoded: &[u8]) -> u64 {
    u64::from_le_bytes(encoded.try_into().expect("u64 field has a fixed length"))
}
