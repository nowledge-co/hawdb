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
    durability, manifest, relational_row_page_artifact_file, relational_row_page_dir_blocks_file,
    relational_row_page_manifest_generation_file, relational_row_page_root_descriptor_file,
    relational_row_page_root_key_file, root, RelationalRowPagePublicationConfig,
    RelationalRowPagePublicationError, RelationalRowPageRootDescriptor,
    RelationalRowPageRootManifest, RelationalRowPageTableRoot, RowPageDirBlockRef,
    RELATIONAL_ROW_PAGE_MANIFEST_FILE,
};
use crate::cache::{
    ContentDigest, ManifestGeneration, RepresentationKind, SegmentCache, SegmentCacheError,
    SegmentCacheKey, StoreId,
};
use crate::file_io::{self as fs, File};
use crate::io::read_exact_at;
use crate::relational::row_page::{VerifiedRowPage, VerifiedRowPageMetadata};
use crate::relational::{
    ordered_key::encode_ordered_relational_key, ImmutableRelationalRowPage, RelationalKey,
    RelationalOverflowRootBinding, RelationalOverflowRootReader, RelationalRowPageView,
};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

const MAX_CACHED_ROW_DESCRIPTORS: usize = 4096;
const MAX_CACHED_ROW_DESCRIPTOR_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Default)]
struct BoundedRowDescriptorCache {
    entries: HashMap<u64, Arc<RelationalRowPageRootDescriptor>>,
    eviction_order: VecDeque<(u64, usize)>,
    resident_bytes: usize,
}

impl BoundedRowDescriptorCache {
    fn get(&self, ordinal: u64) -> Option<Arc<RelationalRowPageRootDescriptor>> {
        self.entries.get(&ordinal).cloned()
    }

    fn insert(&mut self, ordinal: u64, descriptor: Arc<RelationalRowPageRootDescriptor>) {
        if self.entries.contains_key(&ordinal) {
            return;
        }
        let approx_bytes = std::mem::size_of::<RelationalRowPageRootDescriptor>()
            .saturating_add(descriptor.lower_bound.capacity())
            .saturating_add(descriptor.upper_bound.capacity());
        if approx_bytes > MAX_CACHED_ROW_DESCRIPTOR_BYTES {
            return;
        }
        while (self.entries.len() >= MAX_CACHED_ROW_DESCRIPTORS
            || self.resident_bytes.saturating_add(approx_bytes) > MAX_CACHED_ROW_DESCRIPTOR_BYTES)
            && let Some((evicted_ordinal, evicted_bytes)) = self.eviction_order.pop_front()
        {
            if self.entries.remove(&evicted_ordinal).is_some() {
                self.resident_bytes = self.resident_bytes.saturating_sub(evicted_bytes);
            }
        }
        self.entries.insert(ordinal, descriptor);
        self.eviction_order.push_back((ordinal, approx_bytes));
        self.resident_bytes = self.resident_bytes.saturating_add(approx_bytes);
    }
}

#[derive(Debug, Default)]
struct RowPageReaderCache {
    immutable_descriptors: OnceLock<Arc<File>>,
    immutable_keys: OnceLock<Arc<File>>,
    immutable_pages: Mutex<BTreeMap<u64, Arc<File>>>,
    immutable_dir_blocks: Mutex<BTreeMap<u64, Arc<File>>>,
    descriptors: RwLock<BoundedRowDescriptorCache>,
}

impl RowPageReaderCache {
    fn open_descriptors(
        &self,
        path: &Path,
    ) -> Result<Arc<File>, RelationalRowPagePublicationError> {
        if let Some(file) = self.immutable_descriptors.get() {
            return Ok(Arc::clone(file));
        }
        let opened =
            File::open(path).map_err(durability("open row-page root descriptor artifact"))?;
        let handle = Arc::new(opened);
        if handle.is_immutable() {
            let _ = self.immutable_descriptors.set(Arc::clone(&handle));
        }
        Ok(handle)
    }

    fn open_keys(&self, path: &Path) -> Result<Arc<File>, RelationalRowPagePublicationError> {
        if let Some(file) = self.immutable_keys.get() {
            return Ok(Arc::clone(file));
        }
        let opened = File::open(path).map_err(durability("open row-page root key artifact"))?;
        let handle = Arc::new(opened);
        if handle.is_immutable() {
            let _ = self.immutable_keys.set(Arc::clone(&handle));
        }
        Ok(handle)
    }

    fn open_page_artifact(
        &self,
        physical_generation: u64,
        path: &Path,
    ) -> Result<Arc<File>, RelationalRowPagePublicationError> {
        let cached = self
            .immutable_pages
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&physical_generation)
            .cloned();
        if let Some(file) = cached {
            return Ok(file);
        }
        let opened = File::open(path).map_err(durability("open row-page generation artifact"))?;
        let handle = Arc::new(opened);
        if handle.is_immutable() {
            self.immutable_pages
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .entry(physical_generation)
                .or_insert_with(|| Arc::clone(&handle));
        }
        Ok(handle)
    }

    fn open_dir_blocks(
        &self,
        dir_generation: u64,
        path: &Path,
    ) -> Result<Arc<File>, RelationalRowPagePublicationError> {
        let cached = self
            .immutable_dir_blocks
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&dir_generation)
            .cloned();
        if let Some(file) = cached {
            return Ok(file);
        }
        let opened = File::open(path).map_err(durability("open row-page directory blocks"))?;
        let handle = Arc::new(opened);
        if handle.is_immutable() {
            self.immutable_dir_blocks
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .entry(dir_generation)
                .or_insert_with(|| Arc::clone(&handle));
        }
        Ok(handle)
    }
}

/// Scoped lazy handle session for descriptor and key reads.
///
/// Reuses pooled immutable handles across calls when mounted, and keeps
/// transient native handles open at most once across a single search, batch,
/// or range scan so they close cleanly when the operation returns (#2200).
#[derive(Debug, Default)]
pub(crate) struct RowPageDescriptorSession {
    /// Set only by foreground reads. Without it directory blocks are read
    /// privately and never published to the serving cache.
    serving: Option<ServingCache>,
    descriptors: Option<Arc<File>>,
    keys: Option<Arc<File>>,
}

pub(crate) enum DirBlockSource {
    Cached(crate::cache::SegmentCacheLease),
    Read(hawdb_storage_codec::row_page_dir::RowPageDirBlock),
}

/// The serving segment cache a foreground read may use.
#[derive(Debug, Clone)]
pub(crate) struct ServingCache {
    pub(crate) cache: Arc<SegmentCache>,
    pub(crate) store_id: StoreId,
}

pub(crate) type LocatedRowPageDescriptor = (u64, Arc<RelationalRowPageRootDescriptor>);

#[derive(Debug, Clone)]
pub struct RelationalRowPageRootReader {
    directory: PathBuf,
    pub(super) manifest: Arc<RelationalRowPageRootManifest>,
    config: RelationalRowPagePublicationConfig,
    cache: Arc<RowPageReaderCache>,
}

fn page_cache_key(
    store_id: StoreId,
    descriptor: &RelationalRowPageRootDescriptor,
) -> SegmentCacheKey {
    SegmentCacheKey {
        store_id,
        manifest_generation: ManifestGeneration(descriptor.physical_generation),
        segment_id: descriptor.physical_offset,
        content_digest: ContentDigest(descriptor.page_integrity.page_crc32c as u64),
        representation: RepresentationKind::RelationalRowPageSlot,
    }
}

#[derive(Debug)]
pub(crate) struct RelationalRowPageSlotRead {
    pub page: VerifiedRowPage,
    pub cache_hit: bool,
    pub cache_miss: bool,
    pub cache_admission_rejected: bool,
}

pub(crate) struct CheckpointRootDescriptorRead {
    pub(crate) descriptor: RelationalRowPageRootDescriptor,
    // The descriptor's two Vec backings die before their retained permits.
    _memory: crate::background::CheckpointAllocationOwner,
}

impl std::ops::Deref for CheckpointRootDescriptorRead {
    type Target = RelationalRowPageRootDescriptor;
    fn deref(&self) -> &Self::Target {
        &self.descriptor
    }
}

impl RelationalRowPageRootReader {
    pub(super) fn open_latest_with_work_context(
        directory: &Path,
        config: RelationalRowPagePublicationConfig,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<Option<Self>, RelationalRowPagePublicationError> {
        let Some(work) = work else {
            return Self::open_latest(directory, config);
        };
        let path = directory.join(RELATIONAL_ROW_PAGE_MANIFEST_FILE);
        manifest::read_manifest_if_exists_with_work_context(&path, config, Some(work))?
            .map(|manifest| Self::from_manifest_inner(directory, manifest, config, Some(work)))
            .transpose()
    }

    pub fn open_latest(
        directory: &Path,
        config: RelationalRowPagePublicationConfig,
    ) -> Result<Option<Self>, RelationalRowPagePublicationError> {
        let path = directory.join(RELATIONAL_ROW_PAGE_MANIFEST_FILE);
        manifest::read_manifest_if_exists(&path, config)?
            .map(|manifest| Self::from_manifest(directory, manifest, config))
            .transpose()
    }

    pub fn open_generation(
        directory: &Path,
        generation: u64,
        config: RelationalRowPagePublicationConfig,
    ) -> Result<Self, RelationalRowPagePublicationError> {
        Self::open_generation_with_work_context(directory, generation, config, None)
    }

    pub(crate) fn open_generation_with_work_context(
        directory: &Path,
        generation: u64,
        config: RelationalRowPagePublicationConfig,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<Self, RelationalRowPagePublicationError> {
        let path = directory.join(relational_row_page_manifest_generation_file(generation));
        let manifest = manifest::read_manifest_with_work_context(&path, config, work)?;
        if manifest.generation != generation {
            return Err(RelationalRowPagePublicationError::Corrupt(format!(
                "generation manifest {generation} identifies generation {}",
                manifest.generation
            )));
        }
        Self::from_manifest_inner(directory, manifest, config, work)
    }

    pub fn open_bound_generation(
        directory: &Path,
        binding: super::RelationalRowPageGenerationArtifacts,
        config: RelationalRowPagePublicationConfig,
    ) -> Result<Self, RelationalRowPagePublicationError> {
        Self::open_bound_generation_with_work_context(directory, binding, config, None)
    }

    pub(crate) fn open_bound_generation_with_work_context(
        directory: &Path,
        binding: super::RelationalRowPageGenerationArtifacts,
        config: RelationalRowPagePublicationConfig,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<Self, RelationalRowPagePublicationError> {
        let path = directory.join(relational_row_page_manifest_generation_file(
            binding.generation,
        ));
        let manifest = manifest::read_bound_manifest_with_work_context(
            &path,
            config,
            binding.manifest_artifact,
            work,
        )?;
        if manifest.generation != binding.generation
            || manifest.source_commit_epoch != binding.source_commit_epoch
            || manifest.root_set_digest != binding.root_set_digest
        {
            return Err(RelationalRowPagePublicationError::Corrupt(
                "row-page generation identity does not match its canonical binding".to_string(),
            ));
        }
        Self::from_manifest_inner(directory, manifest, config, work)
    }

    fn from_manifest(
        directory: &Path,
        manifest: RelationalRowPageRootManifest,
        config: RelationalRowPagePublicationConfig,
    ) -> Result<Self, RelationalRowPagePublicationError> {
        Self::from_manifest_inner(directory, manifest, config, None)
    }

    fn from_manifest_inner(
        directory: &Path,
        manifest: RelationalRowPageRootManifest,
        config: RelationalRowPagePublicationConfig,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<Self, RelationalRowPagePublicationError> {
        super::publisher::checkpoint::io(work, || {
            validate_artifact_length(
                &directory.join(relational_row_page_artifact_file(manifest.generation)),
                manifest.page_artifact.encoded_len,
                "row-page artifact",
            )
        })?;
        if manifest.format_version == root::dir_tree::CHUNKED_DIR_FORMAT_VERSION {
            if manifest.root_descriptor_artifact.encoded_len > 0 {
                super::publisher::checkpoint::io(work, || {
                    validate_artifact_length(
                        &directory.join(relational_row_page_dir_blocks_file(manifest.generation)),
                        manifest.root_descriptor_artifact.encoded_len,
                        "row-page directory blocks artifact",
                    )
                })?;
            }
            for entry in &manifest.dir_generations {
                super::publisher::checkpoint::io(work, || {
                    validate_artifact_length(
                        &directory.join(relational_row_page_dir_blocks_file(entry.generation)),
                        entry.allocated_bytes,
                        "row-page directory blocks generation",
                    )
                })?;
            }
        } else {
            super::publisher::checkpoint::io(work, || {
                validate_artifact_length(
                    &directory.join(relational_row_page_root_descriptor_file(
                        manifest.generation,
                    )),
                    manifest.root_descriptor_artifact.encoded_len,
                    "row-page root descriptor artifact",
                )
            })?;
            super::publisher::checkpoint::io(work, || {
                validate_artifact_length(
                    &directory.join(relational_row_page_root_key_file(manifest.generation)),
                    manifest.root_key_artifact.encoded_len,
                    "row-page root key artifact",
                )
            })?;
        }
        Ok(Self {
            directory: directory.to_path_buf(),
            manifest: Arc::new(manifest),
            config,
            cache: Arc::new(RowPageReaderCache::default()),
        })
    }

    pub fn manifest(&self) -> &RelationalRowPageRootManifest {
        &self.manifest
    }

    /// Reads and verifies a block without touching the serving cache.
    pub(crate) fn read_dir_block(
        &self,
        block_ref: RowPageDirBlockRef,
    ) -> Result<hawdb_storage_codec::row_page_dir::RowPageDirBlock, RelationalRowPagePublicationError>
    {
        let file = self.open_dir_blocks(block_ref.generation)?;
        root::dir_tree::read_block_from_file(&file, block_ref)
    }

    /// Returns the resident bytes of a block on a serving-cache hit, and
    /// otherwise reads, verifies and (for a serving read) publishes it.
    pub(crate) fn read_dir_block_source(
        &self,
        block_ref: RowPageDirBlockRef,
        serving: Option<&ServingCache>,
    ) -> Result<DirBlockSource, RelationalRowPagePublicationError> {
        let Some(serving) = serving else {
            return self.read_dir_block(block_ref).map(DirBlockSource::Read);
        };
        let cache_key = SegmentCacheKey {
            store_id: serving.store_id,
            manifest_generation: ManifestGeneration(block_ref.generation),
            segment_id: block_ref.offset,
            content_digest: ContentDigest(block_ref.crc32c as u64),
            representation: RepresentationKind::RelationalRowPageDirectoryBlock,
        };
        let verification_tag = *block_ref.sha256.as_bytes();
        if let Some(lease) = serving.cache.get_verified(&cache_key, verification_tag) {
            return Ok(DirBlockSource::Cached(lease));
        }
        // Caching is optional here: a directory block is small and was never
        // charged to the caller, so refused cache memory must not fail the read.
        let read_memory = serving
            .cache
            .reserve_read_buffer(block_ref.len as usize)
            .ok();
        let file = self.open_dir_blocks(block_ref.generation)?;
        let (bytes, block) = root::dir_tree::read_block_bytes_from_file(&file, block_ref)?;
        if let Some(mut read_memory) = read_memory
            && let Err(rejection) = serving.cache.insert_verified_admitted(
                cache_key,
                verification_tag,
                bytes,
                &mut read_memory,
            )
        {
            match rejection.into_parts().0 {
                SegmentCacheError::EntryTooLarge { .. }
                | SegmentCacheError::PinnedCapacity { .. } => {}
                error => {
                    return Err(RelationalRowPagePublicationError::Corrupt(format!(
                        "row-page cache rejected immutable directory block identity: {error}"
                    )))
                }
            }
        }
        Ok(DirBlockSource::Read(block))
    }

    fn open_dir_blocks(
        &self,
        generation: u64,
    ) -> Result<Arc<File>, RelationalRowPagePublicationError> {
        let path = self
            .directory
            .join(relational_row_page_dir_blocks_file(generation));
        self.cache.open_dir_blocks(generation, &path)
    }

    pub(crate) fn dir_block_generations(&self) -> Vec<u64> {
        self.manifest
            .dir_generations
            .iter()
            .map(|entry| entry.generation)
            .collect()
    }

    /// Verifies all referenced slots and their physical-generation accounting.
    /// Keeps one page and one counter per manifest inventory entry in memory;
    /// this explicit full scrub is not part of opening a reader.
    pub fn scrub_physical_pages(&self) -> Result<(), RelationalRowPagePublicationError> {
        let inventory = &self.manifest.physical_generations;
        let mut live_counts = vec![0u64; inventory.len()];
        let mut live_bytes = vec![0u64; inventory.len()];
        for entry in inventory {
            validate_artifact_length(
                &self
                    .directory
                    .join(relational_row_page_artifact_file(entry.generation)),
                entry.allocated_bytes,
                "row-page physical generation",
            )?;
        }
        for table in &self.manifest.tables {
            self.visit_table_pages(&table.table, |descriptor| {
                let index = inventory
                    .binary_search_by_key(&descriptor.physical_generation, |entry| entry.generation)
                    .map_err(|_| {
                        RelationalRowPagePublicationError::Corrupt(
                            "row-page descriptor references an unaccounted generation".to_string(),
                        )
                    })?;
                live_counts[index] = live_counts[index].checked_add(1).ok_or_else(|| {
                    RelationalRowPagePublicationError::Corrupt(
                        "row-page physical-generation live-page count overflows".to_string(),
                    )
                })?;
                live_bytes[index] = live_bytes[index]
                    .checked_add(u64::from(descriptor.page_integrity.encoded_len))
                    .ok_or_else(|| {
                        RelationalRowPagePublicationError::Corrupt(
                            "row-page physical-generation live-byte count overflows".to_string(),
                        )
                    })?;
                self.read_page(descriptor)?;
                Ok(())
            })?;
        }
        for ((entry, actual_pages), actual_bytes) in
            inventory.iter().zip(live_counts).zip(live_bytes)
        {
            if entry.live_pages != actual_pages {
                return Err(RelationalRowPagePublicationError::Corrupt(format!(
                    "row-page physical generation {} has {actual_pages} live pages, expected {}",
                    entry.generation, entry.live_pages,
                )));
            }
            if entry.live_bytes != actual_bytes {
                return Err(RelationalRowPagePublicationError::Corrupt(format!(
                    "row-page physical generation {} has {actual_bytes} live bytes, expected {}",
                    entry.generation, entry.live_bytes,
                )));
            }
        }
        Ok(())
    }

    /// Sequentially verifies every `SKRPDB01` block (magic, version, framing,
    /// CRC32C, SHA-256, and key-range invariants) inside historical directory
    /// block files retained by this `SKRPGM06` manifest.
    pub fn scrub_dir_blocks(&self) -> Result<(usize, u64), RelationalRowPagePublicationError> {
        use hawdb_storage_codec::row_page_dir::{
            decode_block, MAX_ROW_PAGE_DIR_BLOCK_BYTES, ROW_PAGE_DIR_FORMAT_VERSION,
            ROW_PAGE_DIR_HEADER_BYTES, ROW_PAGE_DIR_MAGIC, ROW_PAGE_DIR_TRAILER_BYTES,
        };
        if self.manifest.format_version != root::dir_tree::CHUNKED_DIR_FORMAT_VERSION {
            return Ok((0, 0));
        }
        let mut verified_files = 0_usize;
        let mut verified_bytes = 0_u64;
        let mut header = [0_u8; ROW_PAGE_DIR_HEADER_BYTES];
        let mut block_buf = Vec::new();
        for entry in &self.manifest.dir_generations {
            if entry.generation == self.manifest.generation {
                continue;
            }
            let path = self
                .directory
                .join(relational_row_page_dir_blocks_file(entry.generation));
            let file = File::open(&path)
                .map_err(durability("open historical row-page directory blocks"))?;
            let actual_len = file
                .metadata()
                .map_err(durability("stat historical row-page directory blocks"))?
                .len();
            if actual_len != entry.allocated_bytes {
                return Err(RelationalRowPagePublicationError::Corrupt(format!(
                    "historical row-page directory blocks length mismatch for {}: expected {}, got {actual_len}",
                    path.display(),
                    entry.allocated_bytes,
                )));
            }
            let mut offset = 0_u64;
            while offset < actual_len {
                let remaining = actual_len - offset;
                if remaining < (ROW_PAGE_DIR_HEADER_BYTES + ROW_PAGE_DIR_TRAILER_BYTES) as u64 {
                    return Err(RelationalRowPagePublicationError::Corrupt(format!(
                        "truncated row-page directory block in {} at offset {offset}",
                        path.display(),
                    )));
                }
                read_exact_at(&file, &mut header, offset)
                    .map_err(durability("read row-page directory block header"))?;
                if &header[0..8] != ROW_PAGE_DIR_MAGIC {
                    return Err(RelationalRowPagePublicationError::Corrupt(format!(
                        "invalid row-page directory block magic in {} at offset {offset}",
                        path.display(),
                    )));
                }
                let version = u16::from_le_bytes([header[8], header[9]]);
                if version != ROW_PAGE_DIR_FORMAT_VERSION {
                    return Err(RelationalRowPagePublicationError::Corrupt(format!(
                        "unsupported row-page directory block version {version} in {} at offset {offset}",
                        path.display(),
                    )));
                }
                let payload_len =
                    u32::from_le_bytes([header[16], header[17], header[18], header[19]]) as usize;
                let total_len = ROW_PAGE_DIR_HEADER_BYTES
                    .checked_add(payload_len)
                    .and_then(|v| v.checked_add(ROW_PAGE_DIR_TRAILER_BYTES))
                    .ok_or_else(|| {
                        RelationalRowPagePublicationError::Corrupt(
                            "row-page directory block length overflow".to_string(),
                        )
                    })?;
                if total_len > MAX_ROW_PAGE_DIR_BLOCK_BYTES || total_len as u64 > remaining {
                    return Err(RelationalRowPagePublicationError::Corrupt(format!(
                        "row-page directory block length {total_len} out of bounds in {} at offset {offset}",
                        path.display(),
                    )));
                }
                block_buf.clear();
                block_buf.resize(total_len, 0);
                read_exact_at(&file, &mut block_buf, offset)
                    .map_err(durability("read row-page directory block"))?;
                decode_block(&block_buf).map_err(|error| {
                    RelationalRowPagePublicationError::Corrupt(format!(
                        "corrupt row-page directory block in {} at offset {offset}: {error}",
                        path.display(),
                    ))
                })?;
                offset = offset.saturating_add(total_len as u64);
            }
            verified_files = verified_files.saturating_add(1);
            verified_bytes = verified_bytes.saturating_add(actual_len);
        }
        Ok((verified_files, verified_bytes))
    }

    pub(crate) const fn publication_config(&self) -> RelationalRowPagePublicationConfig {
        self.config
    }

    pub fn overflow_root_binding(&self) -> Option<RelationalOverflowRootBinding> {
        self.manifest.overflow_root
    }

    pub fn validate_overflow_root(
        &self,
        overflow_root: &RelationalOverflowRootReader,
    ) -> Result<(), RelationalRowPagePublicationError> {
        let Some(expected) = self.manifest.overflow_root else {
            return Ok(());
        };
        let actual = overflow_root.manifest().binding();
        if actual != expected {
            return Err(RelationalRowPagePublicationError::Corrupt(format!(
                "row-page overflow binding {expected:?} differs from selected root {actual:?}"
            )));
        }
        Ok(())
    }

    pub(crate) fn descriptor_session(&self) -> RowPageDescriptorSession {
        RowPageDescriptorSession::default()
    }

    pub(crate) fn serving_descriptor_session(
        &self,
        serving: Option<ServingCache>,
    ) -> RowPageDescriptorSession {
        RowPageDescriptorSession {
            serving,
            ..Default::default()
        }
    }

    pub fn read_table_page_descriptor(
        &self,
        table: &str,
        ordinal: u64,
    ) -> Result<RelationalRowPageRootDescriptor, RelationalRowPagePublicationError> {
        let mut session = self.descriptor_session();
        self.read_table_page_descriptor_cached(table, ordinal, &mut session)
            .map(|descriptor| (*descriptor).clone())
    }

    pub(crate) fn read_table_page_descriptor_cached(
        &self,
        table: &str,
        ordinal: u64,
        session: &mut RowPageDescriptorSession,
    ) -> Result<Arc<RelationalRowPageRootDescriptor>, RelationalRowPagePublicationError> {
        let table_root = self.table_root(table)?;
        self.read_table_page_descriptor_cached_with_root(table, table_root, ordinal, session)
    }

    fn read_table_page_descriptor_cached_with_root(
        &self,
        table: &str,
        table_root: &RelationalRowPageTableRoot,
        ordinal: u64,
        session: &mut RowPageDescriptorSession,
    ) -> Result<Arc<RelationalRowPageRootDescriptor>, RelationalRowPagePublicationError> {
        if ordinal >= table_root.page_count {
            return Err(RelationalRowPagePublicationError::Admission(format!(
                "row-page ordinal {ordinal} exceeds table {table} page count {}",
                table_root.page_count
            )));
        }
        if self.manifest.format_version == root::dir_tree::CHUNKED_DIR_FORMAT_VERSION {
            let dir_root = table_root.dir_root.ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(format!(
                    "chunked table {table} has page_count > 0 without dir_root"
                ))
            })?;
            let descriptor = root::dir_tree::read_descriptor_by_ordinal(
                self,
                dir_root,
                ordinal,
                session.serving.as_ref(),
            )?;
            if descriptor.logical_page_id.get() >= table_root.next_page_id.get() {
                return Err(RelationalRowPagePublicationError::Corrupt(format!(
                    "table {table} descriptor page id {} is not below next page id {}",
                    descriptor.logical_page_id.get(),
                    table_root.next_page_id
                )));
            }
            return Ok(Arc::new(descriptor));
        }
        let descriptor_ordinal = table_root
            .first_descriptor
            .checked_add(ordinal)
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(
                    "row-page descriptor ordinal overflow".to_string(),
                )
            })?;
        let cached = self
            .cache
            .descriptors
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .get(descriptor_ordinal);
        if let Some(cached) = cached {
            if cached.logical_page_id.get() >= table_root.next_page_id.get() {
                return Err(RelationalRowPagePublicationError::Corrupt(format!(
                    "table {table} descriptor page id {} is not below next page id {}",
                    cached.logical_page_id.get(),
                    table_root.next_page_id
                )));
            }
            return Ok(cached);
        }
        let descriptors = match &session.descriptors {
            Some(file) => Arc::clone(file),
            None => {
                let opened = self.cache.open_descriptors(&self.descriptor_path())?;
                session.descriptors = Some(Arc::clone(&opened));
                opened
            }
        };
        let keys = match &session.keys {
            Some(file) => Arc::clone(file),
            None => {
                let opened = self.cache.open_keys(&self.key_path())?;
                session.keys = Some(Arc::clone(&opened));
                opened
            }
        };
        let descriptor = root::read_descriptor_at(
            &descriptors,
            &keys,
            descriptor_ordinal,
            &self.manifest,
            self.config,
        )?;
        if descriptor.logical_page_id.get() >= table_root.next_page_id.get() {
            return Err(RelationalRowPagePublicationError::Corrupt(format!(
                "table {table} descriptor page id {} is not below next page id {}",
                descriptor.logical_page_id.get(),
                table_root.next_page_id
            )));
        }
        let descriptor = Arc::new(descriptor);
        self.cache
            .descriptors
            .write()
            .unwrap_or_else(|error| error.into_inner())
            .insert(descriptor_ordinal, Arc::clone(&descriptor));
        Ok(descriptor)
    }

    /// Searches `[start_ordinal .. table_root.page_count)` for `encoded_key`.
    /// When `start_ordinal > 0`, checks `start_ordinal` first to exploit
    /// sequential sorted-batch locality before binary searching the remainder.
    pub(crate) fn find_table_page_descriptor_from_ordinal(
        &self,
        table: &str,
        encoded_key: &[u8],
        start_ordinal: u64,
        session: &mut RowPageDescriptorSession,
    ) -> Result<(Option<LocatedRowPageDescriptor>, usize), RelationalRowPagePublicationError> {
        if encoded_key.len() > self.config.page_limits.max_key_bytes.get() {
            return Err(RelationalRowPagePublicationError::Admission(format!(
                "row-page lookup key contains {} bytes, exceeding limit {}",
                encoded_key.len(),
                self.config.page_limits.max_key_bytes
            )));
        }
        let table_root = self.table_root(table)?;
        if table_root.page_count == 0 || start_ordinal >= table_root.page_count {
            return Ok((None, 0));
        }

        if self.manifest.format_version == root::dir_tree::CHUNKED_DIR_FORMAT_VERSION {
            let mut reads = 0usize;
            if start_ordinal > 0 {
                let descriptor = self.read_table_page_descriptor_cached_with_root(
                    table,
                    table_root,
                    start_ordinal,
                    session,
                )?;
                reads = 1;
                if descriptor.upper_bound.as_slice() >= encoded_key {
                    return Ok((Some((start_ordinal, descriptor)), reads));
                }
                if start_ordinal.saturating_add(1) == table_root.page_count {
                    return Ok((Some((start_ordinal, descriptor)), reads));
                }
            }
            let dir_root = table_root.dir_root.ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(format!(
                    "chunked table {table} has page_count > 0 without dir_root"
                ))
            })?;
            let (found, sub_reads) = root::dir_tree::find_descriptor(
                self,
                dir_root,
                encoded_key,
                session.serving.as_ref(),
            )?;
            let total_reads = reads.checked_add(sub_reads).ok_or_else(|| {
                RelationalRowPagePublicationError::Admission(
                    "row-page descriptor read counter overflow".to_string(),
                )
            })?;
            if let Some((ord, _)) = found.as_ref()
                && start_ordinal > 0
                && *ord <= start_ordinal
            {
                return Err(RelationalRowPagePublicationError::Corrupt(
                    "chunked row-page directory returned ordinal preceding start_ordinal"
                        .to_string(),
                ));
            }
            return Ok((found.map(|(ord, d)| (ord, Arc::new(d))), total_reads));
        }
        let mut lower = start_ordinal;
        let mut upper = table_root.page_count;
        let mut descriptor_reads = 0usize;
        let mut candidate = None;

        if start_ordinal > 0 {
            let descriptor = self.read_table_page_descriptor_cached_with_root(
                table,
                table_root,
                start_ordinal,
                session,
            )?;
            descriptor_reads = 1;
            if descriptor.upper_bound.as_slice() >= encoded_key {
                return Ok((Some((start_ordinal, descriptor)), descriptor_reads));
            }
            lower = start_ordinal.checked_add(1).ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(
                    "row-page descriptor search overflow".to_string(),
                )
            })?;
            if lower == table_root.page_count {
                return Ok((Some((start_ordinal, descriptor)), descriptor_reads));
            }
        }

        while lower < upper {
            let middle = lower + (upper - lower) / 2;
            let descriptor = self
                .read_table_page_descriptor_cached_with_root(table, table_root, middle, session)?;
            descriptor_reads = descriptor_reads.checked_add(1).ok_or_else(|| {
                RelationalRowPagePublicationError::Admission(
                    "row-page descriptor read counter overflow".to_string(),
                )
            })?;
            if descriptor.upper_bound.as_slice() < encoded_key {
                lower = middle.checked_add(1).ok_or_else(|| {
                    RelationalRowPagePublicationError::Corrupt(
                        "row-page descriptor search overflow".to_string(),
                    )
                })?;
                if lower == table_root.page_count {
                    candidate = Some((middle, descriptor));
                }
            } else if descriptor.lower_bound.as_slice() <= encoded_key {
                return Ok((Some((middle, descriptor)), descriptor_reads));
            } else {
                upper = middle;
                candidate = Some((middle, descriptor));
            }
        }
        let candidate = candidate.ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(
                "row-page descriptor search did not select a page".to_string(),
            )
        })?;
        Ok((Some(candidate), descriptor_reads))
    }

    pub fn find_table_page_descriptor(
        &self,
        table: &str,
        primary_key: &RelationalKey,
    ) -> Result<Option<RelationalRowPageRootDescriptor>, RelationalRowPagePublicationError> {
        self.find_table_page_descriptor_accounted(table, primary_key)
            .map(|(descriptor, _)| descriptor.map(|(_, descriptor)| descriptor))
    }

    pub(crate) fn find_table_page_descriptor_accounted(
        &self,
        table: &str,
        primary_key: &RelationalKey,
    ) -> Result<
        (Option<(u64, RelationalRowPageRootDescriptor)>, usize),
        RelationalRowPagePublicationError,
    > {
        let encoded_key = encode_ordered_relational_key(primary_key).map_err(|error| {
            RelationalRowPagePublicationError::Admission(format!(
                "row-page lookup key cannot be encoded: {error}"
            ))
        })?;
        self.find_table_page_descriptor_accounted_encoded(table, &encoded_key)
    }

    pub(crate) fn find_table_page_descriptor_accounted_encoded(
        &self,
        table: &str,
        encoded_key: &[u8],
    ) -> Result<
        (Option<(u64, RelationalRowPageRootDescriptor)>, usize),
        RelationalRowPagePublicationError,
    > {
        self.find_table_page_descriptor_accounted_encoded_with_work_context(
            table,
            encoded_key,
            None,
            None,
        )
        .map(|(found, reads)| {
            (
                found.map(|(ordinal, owned)| {
                    debug_assert!(owned._memory.is_empty());
                    (ordinal, owned.descriptor)
                }),
                reads,
            )
        })
    }

    pub(crate) fn find_table_page_descriptor_accounted_encoded_with_work_context(
        &self,
        table: &str,
        encoded_key: &[u8],
        work: Option<&crate::background::CheckpointWorkContext>,
        serving: Option<ServingCache>,
    ) -> Result<
        (Option<(u64, CheckpointRootDescriptorRead)>, usize),
        RelationalRowPagePublicationError,
    > {
        if work.is_none() {
            let mut session = self.serving_descriptor_session(serving);
            let (found, reads) =
                self.find_table_page_descriptor_from_ordinal(table, encoded_key, 0, &mut session)?;
            return Ok((
                found.map(|(ordinal, descriptor)| {
                    (
                        ordinal,
                        CheckpointRootDescriptorRead {
                            descriptor: (*descriptor).clone(),
                            _memory: Default::default(),
                        },
                    )
                }),
                reads,
            ));
        }
        let work = work.expect("checked Some above");
        work.checkpoint().map_err(root::checkpoint::work_error)?;
        if encoded_key.len() > self.config.page_limits.max_key_bytes.get() {
            return Err(RelationalRowPagePublicationError::Admission(format!(
                "row-page lookup key contains {} bytes, exceeding limit {}",
                encoded_key.len(),
                self.config.page_limits.max_key_bytes
            )));
        }
        let table_root = self.table_root(table)?;
        if table_root.page_count == 0 {
            return Ok((None, 0));
        }
        if self.manifest.format_version == root::dir_tree::CHUNKED_DIR_FORMAT_VERSION {
            let dir_root = table_root.dir_root.ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(format!(
                    "chunked table {table} has page_count > 0 without dir_root"
                ))
            })?;
            let (found, reads) =
                root::dir_tree::find_descriptor(self, dir_root, encoded_key, serving.as_ref())?;
            return Ok((
                found.map(|(ordinal, descriptor)| {
                    (
                        ordinal,
                        CheckpointRootDescriptorRead {
                            descriptor,
                            _memory: Default::default(),
                        },
                    )
                }),
                reads,
            ));
        }
        let open_wave = work.io_wave().map_err(root::checkpoint::work_error)?;
        let mut descriptors = File::open(self.descriptor_path())
            .map_err(durability("open row-page root descriptor artifact"))?;
        let mut keys =
            File::open(self.key_path()).map_err(durability("open row-page root key artifact"))?;
        drop(open_wave);

        let mut lower = 0u64;
        let mut upper = table_root.page_count;
        let mut descriptor_reads = 0usize;
        let mut candidate = None;
        while lower < upper {
            let middle = lower + (upper - lower) / 2;
            let allocations = crate::background::CheckpointDecodeContext {
                work: work.clone(),
                memory: Default::default(),
            };
            let descriptor = self.read_table_page_descriptor_from_with_allocations(
                &mut descriptors,
                &mut keys,
                table,
                table_root,
                middle,
                Some(&allocations),
            )?;
            let descriptor = CheckpointRootDescriptorRead {
                descriptor,
                _memory: allocations.memory.into_inner(),
            };
            descriptor_reads = descriptor_reads.checked_add(1).ok_or_else(|| {
                RelationalRowPagePublicationError::Admission(
                    "row-page descriptor read counter overflow".to_string(),
                )
            })?;
            let compare = |bound: &[u8]| root::checkpoint::compare(bound, encoded_key, work);
            if compare(&descriptor.upper_bound)? == std::cmp::Ordering::Less {
                lower = middle.checked_add(1).ok_or_else(|| {
                    RelationalRowPagePublicationError::Corrupt(
                        "row-page descriptor search overflow".to_string(),
                    )
                })?;
                if lower == table_root.page_count {
                    // Preserve the last-page result for keys above the table.
                    candidate = Some((middle, descriptor));
                }
            } else if compare(&descriptor.lower_bound)? != std::cmp::Ordering::Greater {
                // Published page bounds do not overlap. The descriptor and
                // both keys have already passed their binding checks, so an
                // in-range key needs neither more probes nor a second read.
                return Ok((Some((middle, descriptor)), descriptor_reads));
            } else {
                upper = middle;
                candidate = Some((middle, descriptor));
            }
        }
        let candidate = candidate.ok_or_else(|| {
            RelationalRowPagePublicationError::Corrupt(
                "row-page descriptor search did not select a page".to_string(),
            )
        })?;
        Ok((Some(candidate), descriptor_reads))
    }

    pub fn read_page(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
    ) -> Result<ImmutableRelationalRowPage, RelationalRowPagePublicationError> {
        let slot = self.read_page_slot_bytes(descriptor)?;
        let view = self.validate_page_slot(descriptor, &slot)?;
        ImmutableRelationalRowPage::decode_view(view).map_err(Into::into)
    }

    pub(crate) fn read_page_slot_accounted(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
        cache: &SegmentCache,
        store_id: StoreId,
    ) -> Result<RelationalRowPageSlotRead, RelationalRowPagePublicationError> {
        self.read_page_slot_accounted_with_work_context(descriptor, cache, store_id, None)
    }

    pub(crate) fn read_page_slot_accounted_with_work_context(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
        cache: &SegmentCache,
        store_id: StoreId,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<RelationalRowPageSlotRead, RelationalRowPagePublicationError> {
        if let Some(work) = work {
            return self.read_checkpoint_page_slot(descriptor, work);
        }
        let cache_key = page_cache_key(store_id, descriptor);
        let verification_tag = *descriptor.page_integrity.page_sha256.as_bytes();
        if let Some(lease) = cache.get_verified(&cache_key, verification_tag) {
            let bytes = lease.into_bytes();
            let metadata = self.validate_verified_page(descriptor, &bytes)?;
            return Ok(RelationalRowPageSlotRead {
                page: VerifiedRowPage::new(bytes, metadata),
                cache_hit: true,
                cache_miss: false,
                cache_admission_rejected: false,
            });
        }
        let mut read_memory = cache
            .reserve_read_buffer(descriptor.page_integrity.encoded_len as usize)
            .map_err(|error| RelationalRowPagePublicationError::Admission(error.to_string()))?;
        let slot = self.read_page_slot_bytes(descriptor)?;
        let view = self.validate_page_slot(descriptor, &slot)?;
        let metadata = VerifiedRowPageMetadata::from_view(&view);
        match cache.insert_verified_admitted(cache_key, verification_tag, slot, &mut read_memory) {
            Ok(lease) => Ok(RelationalRowPageSlotRead {
                page: VerifiedRowPage::new(lease.into_bytes(), metadata),
                cache_hit: false,
                cache_miss: true,
                cache_admission_rejected: false,
            }),
            Err(rejection) => {
                let (error, bytes) = rejection.into_parts();
                match error {
                    SegmentCacheError::EntryTooLarge { .. }
                    | SegmentCacheError::PinnedCapacity { .. } => Ok(RelationalRowPageSlotRead {
                        page: VerifiedRowPage::new(
                            crate::cache::SegmentBytes::from_admitted(bytes, read_memory.take())
                                .map_err(|error| {
                                    RelationalRowPagePublicationError::Admission(error.to_string())
                                })?,
                            metadata,
                        ),
                        cache_hit: false,
                        cache_miss: true,
                        cache_admission_rejected: true,
                    }),
                    error => Err(RelationalRowPagePublicationError::Corrupt(format!(
                        "row-page cache rejected immutable slot identity: {error}"
                    ))),
                }
            }
        }
    }

    /// A foreground read under a work context. A hit shares the resident page
    /// and takes no query memory or I/O slot for it. A miss is read and
    /// verified exactly like a private read, then offered to the serving cache.
    pub(crate) fn read_page_slot_admitted_serving(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
        cache: &SegmentCache,
        store_id: StoreId,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<RelationalRowPageSlotRead, RelationalRowPagePublicationError> {
        work.checkpoint().map_err(root::checkpoint::work_error)?;
        let cache_key = page_cache_key(store_id, descriptor);
        let verification_tag = *descriptor.page_integrity.page_sha256.as_bytes();
        if let Some(lease) = cache.get_verified(&cache_key, verification_tag) {
            return self.serving_page(descriptor, lease.into_bytes(), true);
        }
        let mut read = self.read_checkpoint_page_slot(descriptor, work)?;
        read.cache_miss = true;
        // The cache holds its own copy, charged to the cache before the query's
        // buffer and its charge are released below. If the cache cannot take it,
        // the query keeps the private page.
        let page_bytes = descriptor.page_integrity.encoded_len as usize;
        let Ok(mut cache_memory) = cache.reserve_read_buffer(page_bytes) else {
            read.cache_admission_rejected = true;
            return Ok(read);
        };
        work.checkpoint().map_err(root::checkpoint::work_error)?;
        match cache.insert_verified_admitted(
            cache_key,
            verification_tag,
            read.page.encoded_bytes().to_vec(),
            &mut cache_memory,
        ) {
            Ok(lease) => {
                let mut shared = self.serving_page(descriptor, lease.into_bytes(), false)?;
                shared.cache_miss = true;
                Ok(shared)
            }
            Err(rejection) => match rejection.into_parts().0 {
                SegmentCacheError::EntryTooLarge { .. }
                | SegmentCacheError::PinnedCapacity { .. } => {
                    read.cache_admission_rejected = true;
                    Ok(read)
                }
                error => Err(RelationalRowPagePublicationError::Corrupt(format!(
                    "row-page cache rejected immutable slot identity: {error}"
                ))),
            },
        }
    }

    fn serving_page(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
        bytes: crate::cache::SegmentBytes,
        cache_hit: bool,
    ) -> Result<RelationalRowPageSlotRead, RelationalRowPagePublicationError> {
        let metadata = self.validate_verified_page(descriptor, &bytes)?;
        Ok(RelationalRowPageSlotRead {
            page: VerifiedRowPage::new(bytes, metadata),
            cache_hit,
            cache_miss: false,
            cache_admission_rejected: false,
        })
    }

    fn read_checkpoint_page_slot(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<RelationalRowPageSlotRead, RelationalRowPagePublicationError> {
        let page_bytes = descriptor.page_integrity.encoded_len as usize;
        let offset = descriptor.physical_offset;
        let mut scratch =
            crate::background::CheckpointBytes::zeroed(page_bytes.min(64 * 1024), work)
                .map_err(root::checkpoint::work_error)?;
        let bytes = crate::background::CheckpointSharedBytes::build_with_error(
            page_bytes,
            work,
            root::checkpoint::work_error,
            |bytes| -> Result<(), RelationalRowPagePublicationError> {
                let unit = work.start_unit().map_err(root::checkpoint::work_error)?;
                let wave = work.io_wave().map_err(root::checkpoint::work_error)?;
                let mut artifact = File::open(self.directory.join(
                    relational_row_page_artifact_file(descriptor.physical_generation),
                ))
                .map_err(durability("open row-page generation artifact"))?;
                artifact
                    .seek(SeekFrom::Start(offset))
                    .map_err(durability("seek row-page generation page"))?;
                drop(wave);
                unit.finish();
                let mut remaining = page_bytes;
                while remaining != 0 {
                    let count = remaining.min(scratch.len());
                    let unit = work.start_unit().map_err(root::checkpoint::work_error)?;
                    let wave = work.io_wave().map_err(root::checkpoint::work_error)?;
                    artifact
                        .read_exact(&mut scratch.as_mut_slice()[..count])
                        .map_err(durability("read row-page generation page"))?;
                    drop(wave);
                    unit.finish();
                    bytes
                        .append(&scratch[..count], work)
                        .map_err(root::checkpoint::work_error)?;
                    remaining -= count;
                }
                Ok(())
            },
        )?;
        let view = self.validate_page_slot_with_work_context(descriptor, &bytes, Some(work))?;
        let metadata = VerifiedRowPageMetadata::from_view(&view);
        Ok(RelationalRowPageSlotRead {
            page: VerifiedRowPage::new_checkpoint(bytes, metadata),
            // Private reads bypass serving-cache ownership and publication.
            cache_hit: false,
            cache_miss: false,
            cache_admission_rejected: false,
        })
    }

    /// Reads exactly the page's encoded bytes at its byte offset (format v2).
    fn read_page_slot_bytes(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
    ) -> Result<Vec<u8>, RelationalRowPagePublicationError> {
        let path = self.directory.join(relational_row_page_artifact_file(
            descriptor.physical_generation,
        ));
        let artifact = self
            .cache
            .open_page_artifact(descriptor.physical_generation, &path)?;
        let mut page = vec![0u8; descriptor.page_integrity.encoded_len as usize];
        read_exact_at(&artifact, &mut page, descriptor.physical_offset)
            .map_err(durability("read row-page generation page"))?;
        Ok(page)
    }

    fn validate_page_slot<'a>(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
        slot: &'a [u8],
    ) -> Result<RelationalRowPageView<'a>, RelationalRowPagePublicationError> {
        self.validate_page_slot_with_work_context(descriptor, slot, None)
    }

    /// Verifies the page's own CRC32C/SHA-256 once, then binds that digest
    /// and the page identity to the descriptor.
    fn validate_page_slot_with_work_context<'a>(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
        page: &'a [u8],
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<RelationalRowPageView<'a>, RelationalRowPagePublicationError> {
        if page.len() != descriptor.page_integrity.encoded_len as usize {
            return Err(RelationalRowPagePublicationError::Corrupt(format!(
                "row-page {} contains {} bytes, its descriptor declares {}",
                descriptor.logical_page_id.get(),
                page.len(),
                descriptor.page_integrity.encoded_len
            )));
        }
        let view = match work {
            Some(work) => {
                // Cooperative form of the codec's own integrity check.
                if !crate::relational::row_page::verify_page_integrity_with_work_context(
                    page, work,
                )? {
                    return Err(RelationalRowPagePublicationError::Corrupt(format!(
                        "row-page {} checksum mismatch",
                        descriptor.logical_page_id.get()
                    )));
                }
                RelationalRowPageView::open_digest_verified(page, self.config.page_limits)?
            }
            None => RelationalRowPageView::open(page, self.config.page_limits)?,
        };
        let (page_crc32c, page_sha256) = crate::relational::row_page::encoded_page_digest(page);
        if page_crc32c != descriptor.page_integrity.page_crc32c
            || page_sha256 != descriptor.page_integrity.page_sha256
        {
            return Err(RelationalRowPagePublicationError::Corrupt(format!(
                "row-page {} digest does not match its descriptor",
                descriptor.logical_page_id.get()
            )));
        }
        self.validate_page_identity(descriptor, &view)?;
        Ok(view)
    }

    fn validate_verified_page(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
        encoded: &[u8],
    ) -> Result<VerifiedRowPageMetadata, RelationalRowPagePublicationError> {
        let view = RelationalRowPageView::open_verified(encoded, self.config.page_limits)?;
        self.validate_page_identity(descriptor, &view)?;
        Ok(VerifiedRowPageMetadata::from_view(&view))
    }

    fn validate_page_identity(
        &self,
        descriptor: &RelationalRowPageRootDescriptor,
        view: &RelationalRowPageView<'_>,
    ) -> Result<(), RelationalRowPagePublicationError> {
        if view.page_id() != descriptor.logical_page_id
            || view.generation() != descriptor.physical_generation
            || view.source_commit_epoch() != descriptor.source_commit_epoch
            || view.row_count() != descriptor.row_count as usize
            || view.encoded_len() != descriptor.page_integrity.encoded_len as usize
            || view.lower_bound_bytes() != descriptor.lower_bound
            || view.upper_bound_bytes() != descriptor.upper_bound
        {
            return Err(RelationalRowPagePublicationError::Corrupt(format!(
                "row-page {} content does not match its root descriptor",
                descriptor.logical_page_id.get()
            )));
        }
        Ok(())
    }

    pub fn visit_table_pages<F>(
        &self,
        table: &str,
        mut visitor: F,
    ) -> Result<(), RelationalRowPagePublicationError>
    where
        F: FnMut(&RelationalRowPageRootDescriptor) -> Result<(), RelationalRowPagePublicationError>,
    {
        let table_root = self.table_root(table)?;
        if table_root.page_count == 0 {
            return Ok(());
        }
        if self.manifest.format_version == root::dir_tree::CHUNKED_DIR_FORMAT_VERSION {
            let dir_root = table_root.dir_root.ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(format!(
                    "chunked table {table} has page_count > 0 without dir_root"
                ))
            })?;
            let mut previous_upper: Option<Vec<u8>> = None;
            return root::dir_tree::visit_table_leaves(
                self,
                dir_root.root,
                dir_root.height,
                &mut |descriptor| {
                    if previous_upper
                        .as_ref()
                        .is_some_and(|upper| upper.as_slice() >= descriptor.lower_bound.as_slice())
                    {
                        return Err(RelationalRowPagePublicationError::Corrupt(format!(
                            "table {table} row-page bounds overlap or are unordered"
                        )));
                    }
                    previous_upper = Some(descriptor.upper_bound.clone());
                    visitor(descriptor)
                },
            );
        }
        let mut descriptors = File::open(self.descriptor_path())
            .map_err(durability("open row-page root descriptor artifact"))?;
        let mut keys =
            File::open(self.key_path()).map_err(durability("open row-page root key artifact"))?;
        let mut previous_upper: Option<Vec<u8>> = None;
        for offset in 0..table_root.page_count {
            let ordinal = table_root
                .first_descriptor
                .checked_add(offset)
                .ok_or_else(|| {
                    RelationalRowPagePublicationError::Corrupt(
                        "row-page descriptor ordinal overflow".to_string(),
                    )
                })?;
            let descriptor = root::read_descriptor(
                &mut descriptors,
                &mut keys,
                ordinal,
                &self.manifest,
                self.config,
            )?;
            if previous_upper
                .as_ref()
                .is_some_and(|upper| upper.as_slice() >= descriptor.lower_bound.as_slice())
            {
                return Err(RelationalRowPagePublicationError::Corrupt(format!(
                    "table {table} row-page bounds overlap or are unordered"
                )));
            }
            previous_upper = Some(descriptor.upper_bound.clone());
            visitor(&descriptor)?;
        }
        Ok(())
    }

    /// Retention discovery keeps its files and ordering witness over host
    /// dispatch boundaries instead of rescanning a table prefix on resume.
    pub(crate) fn retention_generations(
        &self,
    ) -> Result<
        Box<dyn Iterator<Item = Result<u64, RelationalRowPagePublicationError>> + Send>,
        RelationalRowPagePublicationError,
    > {
        let reader = self.clone();
        if self.manifest.format_version == root::dir_tree::CHUNKED_DIR_FORMAT_VERSION {
            let mut gens = Vec::new();
            for table in &self.manifest.tables {
                if let Some(dir_root) = table.dir_root {
                    let mut table_gens = Vec::new();
                    root::dir_tree::visit_table_leaves(
                        self,
                        dir_root.root,
                        dir_root.height,
                        &mut |descriptor| {
                            table_gens.push(Ok(descriptor.physical_generation));
                            Ok(())
                        },
                    )?;
                    gens.extend(table_gens);
                }
            }
            return Ok(Box::new(gens.into_iter()));
        }
        let mut descriptors = Some(
            File::open(self.descriptor_path())
                .map_err(durability("open row-page retention descriptors"))?,
        );
        let mut keys =
            Some(File::open(self.key_path()).map_err(durability("open row-page retention keys"))?);
        let mut table = 0;
        let mut offset = 0;
        let mut previous_upper: Option<Vec<u8>> = None;
        let mut failed = false;
        Ok(Box::new(std::iter::from_fn(move || {
            if failed {
                return None;
            }
            while let Some(root) = reader.manifest.tables.get(table) {
                if offset == root.page_count {
                    table += 1;
                    offset = 0;
                    previous_upper = None;
                    continue;
                }
                let result = reader
                    .read_table_page_descriptor_from(
                        descriptors.as_mut().expect("retention descriptors"),
                        keys.as_mut().expect("retention keys"),
                        &root.table,
                        root,
                        offset,
                    )
                    .and_then(|descriptor| {
                        if previous_upper.as_ref().is_some_and(|upper| {
                            upper.as_slice() >= descriptor.lower_bound.as_slice()
                        }) {
                            return Err(RelationalRowPagePublicationError::Corrupt(format!(
                                "table {} row-page bounds overlap or are unordered",
                                root.table
                            )));
                        }
                        previous_upper = Some(descriptor.upper_bound);
                        Ok(descriptor.physical_generation)
                    });
                offset += 1;
                failed = result.is_err();
                return Some(result);
            }
            descriptors.take();
            keys.take();
            None
        })))
    }

    pub(super) fn visit_table_pages_with_work_context<F>(
        &self,
        table: &str,
        work: &crate::background::CheckpointWorkContext,
        mut visitor: F,
    ) -> Result<(), RelationalRowPagePublicationError>
    where
        F: FnMut(&RelationalRowPageRootDescriptor) -> Result<(), RelationalRowPagePublicationError>,
    {
        let unit = work.start_unit().map_err(root::checkpoint::work_error)?;
        let table_root = self.table_root(table)?;
        unit.finish();
        if table_root.page_count == 0 {
            return work.checkpoint().map_err(root::checkpoint::work_error);
        }
        if self.manifest.format_version == root::dir_tree::CHUNKED_DIR_FORMAT_VERSION {
            let dir_root = table_root.dir_root.ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(format!(
                    "chunked table {table} has page_count > 0 without dir_root"
                ))
            })?;
            let mut previous_upper: Option<Vec<u8>> = None;
            root::dir_tree::visit_table_leaves(
                self,
                dir_root.root,
                dir_root.height,
                &mut |descriptor| {
                    if previous_upper
                        .as_ref()
                        .is_some_and(|upper| upper.as_slice() >= descriptor.lower_bound.as_slice())
                    {
                        return Err(RelationalRowPagePublicationError::Corrupt(format!(
                            "table {table} row-page bounds overlap or are unordered"
                        )));
                    }
                    previous_upper = Some(descriptor.upper_bound.clone());
                    visitor(descriptor)
                },
            )?;
            return work.checkpoint().map_err(root::checkpoint::work_error);
        }
        let unit = work.start_unit().map_err(root::checkpoint::work_error)?;
        let wave = work.io_wave().map_err(root::checkpoint::work_error)?;
        let mut descriptors = File::open(self.descriptor_path())
            .map_err(durability("open row-page root descriptor artifact"))?;
        drop(wave);
        unit.finish();
        let unit = work.start_unit().map_err(root::checkpoint::work_error)?;
        let wave = work.io_wave().map_err(root::checkpoint::work_error)?;
        let mut keys =
            File::open(self.key_path()).map_err(durability("open row-page root key artifact"))?;
        drop(wave);
        unit.finish();
        let mut previous_upper: Option<Vec<u8>> = None;
        for offset in 0..table_root.page_count {
            let unit = work.start_unit().map_err(root::checkpoint::work_error)?;
            let ordinal = table_root
                .first_descriptor
                .checked_add(offset)
                .ok_or_else(|| {
                    RelationalRowPagePublicationError::Corrupt(
                        "row-page descriptor ordinal overflow".to_string(),
                    )
                })?;
            unit.finish();
            let descriptor = root::checkpoint::read_descriptor(
                &mut descriptors,
                &mut keys,
                ordinal,
                &self.manifest,
                self.config,
                work,
            )?;
            if previous_upper
                .as_ref()
                .map(|upper| root::checkpoint::compare(upper, &descriptor.lower_bound, work))
                .transpose()?
                .is_some_and(|ordering| ordering != std::cmp::Ordering::Less)
            {
                return Err(RelationalRowPagePublicationError::Corrupt(format!(
                    "table {table} row-page bounds overlap or are unordered"
                )));
            }
            previous_upper = Some(root::checkpoint::clone_bytes(
                &descriptor.upper_bound,
                work,
            )?);
            // No read, CPU or I/O lease crosses the callback into nested writers.
            visitor(&descriptor)?;
        }
        work.checkpoint().map_err(root::checkpoint::work_error)
    }

    pub fn table_root(
        &self,
        table: &str,
    ) -> Result<&RelationalRowPageTableRoot, RelationalRowPagePublicationError> {
        self.manifest
            .tables
            .binary_search_by(|candidate| candidate.table.as_str().cmp(table))
            .map(|index| &self.manifest.tables[index])
            .map_err(|_| RelationalRowPagePublicationError::MissingTable(table.to_string()))
    }

    pub(in crate::relational::row_page::publication) fn read_descriptor_range(
        &self,
        table: &str,
        start_ordinal: u64,
        end_ordinal: u64,
    ) -> Result<Vec<RelationalRowPageRootDescriptor>, RelationalRowPagePublicationError> {
        let table_root = self.table_root(table)?;
        let end = end_ordinal.min(table_root.page_count);
        if start_ordinal >= end {
            return Ok(Vec::new());
        }
        let mut descriptors = File::open(self.descriptor_path())
            .map_err(durability("open row-page descriptor artifact"))?;
        let mut keys =
            File::open(self.key_path()).map_err(durability("open row-page key artifact"))?;
        let mut out = Vec::with_capacity((end - start_ordinal) as usize);
        for ordinal in start_ordinal..end {
            out.push(self.read_table_page_descriptor_from(
                &mut descriptors,
                &mut keys,
                table,
                table_root,
                ordinal,
            )?);
        }
        Ok(out)
    }

    fn descriptor_path(&self) -> PathBuf {
        self.directory
            .join(relational_row_page_root_descriptor_file(
                self.manifest.generation,
            ))
    }

    fn key_path(&self) -> PathBuf {
        self.directory
            .join(relational_row_page_root_key_file(self.manifest.generation))
    }

    fn read_table_page_descriptor_from(
        &self,
        descriptors: &mut File,
        keys: &mut File,
        table: &str,
        table_root: &RelationalRowPageTableRoot,
        ordinal: u64,
    ) -> Result<RelationalRowPageRootDescriptor, RelationalRowPagePublicationError> {
        self.read_table_page_descriptor_from_with_allocations(
            descriptors,
            keys,
            table,
            table_root,
            ordinal,
            None,
        )
    }

    fn read_table_page_descriptor_from_with_allocations(
        &self,
        descriptors: &mut File,
        keys: &mut File,
        table: &str,
        table_root: &RelationalRowPageTableRoot,
        ordinal: u64,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<RelationalRowPageRootDescriptor, RelationalRowPagePublicationError> {
        if ordinal >= table_root.page_count {
            return Err(RelationalRowPagePublicationError::Admission(format!(
                "row-page ordinal {ordinal} exceeds table {table} page count {}",
                table_root.page_count
            )));
        }
        if self.manifest.format_version == root::dir_tree::CHUNKED_DIR_FORMAT_VERSION {
            let dir_root = table_root.dir_root.ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(format!(
                    "chunked table {table} has page_count > 0 without dir_root"
                ))
            })?;
            let descriptor =
                root::dir_tree::read_descriptor_by_ordinal(self, dir_root, ordinal, None)?;
            if descriptor.logical_page_id.get() >= table_root.next_page_id.get() {
                return Err(RelationalRowPagePublicationError::Corrupt(format!(
                    "table {table} descriptor page id {} is not below next page id {}",
                    descriptor.logical_page_id.get(),
                    table_root.next_page_id
                )));
            }
            return Ok(descriptor);
        }
        let descriptor_ordinal = table_root
            .first_descriptor
            .checked_add(ordinal)
            .ok_or_else(|| {
                RelationalRowPagePublicationError::Corrupt(
                    "row-page descriptor ordinal overflow".to_string(),
                )
            })?;
        let descriptor = match allocations {
            Some(context) => root::checkpoint::read_descriptor_with_allocations(
                descriptors,
                keys,
                descriptor_ordinal,
                &self.manifest,
                self.config,
                context,
                Some(context),
            ),
            None => root::read_descriptor(
                descriptors,
                keys,
                descriptor_ordinal,
                &self.manifest,
                self.config,
            ),
        }?;
        if descriptor.logical_page_id.get() >= table_root.next_page_id.get() {
            return Err(RelationalRowPagePublicationError::Corrupt(format!(
                "table {table} descriptor page id {} is not below next page id {}",
                descriptor.logical_page_id.get(),
                table_root.next_page_id
            )));
        }
        Ok(descriptor)
    }
}

fn validate_artifact_length(
    path: &Path,
    expected: u64,
    context: &str,
) -> Result<(), RelationalRowPagePublicationError> {
    let actual = fs::metadata(path)
        .map_err(durability("read row-page artifact metadata"))?
        .len();
    if actual != expected {
        return Err(RelationalRowPagePublicationError::Corrupt(format!(
            "{context} contains {actual} bytes, expected {expected}"
        )));
    }
    Ok(())
}
