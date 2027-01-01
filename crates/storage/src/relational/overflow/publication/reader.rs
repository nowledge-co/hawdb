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

use super::super::{
    admit_overflow_hydration, decode_overflow_envelope, RelationalHydrationBudget,
    RelationalOverflowRef,
};
use super::{
    durability, manifest, relational_overflow_descriptor_file, relational_overflow_extent_file,
    relational_overflow_manifest_generation_file, RelationalOverflowExtentDescriptor,
    RelationalOverflowPublicationConfig, RelationalOverflowPublicationError,
    RelationalOverflowRootManifest, RELATIONAL_OVERFLOW_MANIFEST_FILE,
};
use crate::file_io::{self as fs, File};
use crate::io::read_exact_at;
use crate::relational::{RelationalError, RelationalScalarType, RelationalValue};
use hawdb_integrity::{integrity_digest, IntegrityHasher, Sha256Digest};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

pub(super) const DESCRIPTOR_BYTES: usize = 120;
const DESCRIPTOR_BINDING_OFFSET: usize = 88;
const MAX_CACHED_OVERFLOW_DESCRIPTORS: usize = 4096;

#[derive(Debug, Default)]
struct BoundedOverflowDescriptorCache {
    by_ordinal: HashMap<u64, RelationalOverflowExtentDescriptor>,
    by_digest: HashMap<Sha256Digest, RelationalOverflowExtentDescriptor>,
    eviction_order: VecDeque<u64>,
}

impl BoundedOverflowDescriptorCache {
    fn get_by_digest(&self, digest: &Sha256Digest) -> Option<RelationalOverflowExtentDescriptor> {
        self.by_digest.get(digest).copied()
    }

    fn get_by_ordinal(&self, ordinal: u64) -> Option<RelationalOverflowExtentDescriptor> {
        self.by_ordinal.get(&ordinal).copied()
    }

    fn insert(&mut self, ordinal: u64, descriptor: RelationalOverflowExtentDescriptor) {
        if self.by_ordinal.contains_key(&ordinal) {
            return;
        }
        while self.by_ordinal.len() >= MAX_CACHED_OVERFLOW_DESCRIPTORS
            && let Some(evicted_ordinal) = self.eviction_order.pop_front()
        {
            if let Some(evicted) = self.by_ordinal.remove(&evicted_ordinal) {
                self.by_digest.remove(&evicted.reference.digest);
            }
        }
        self.by_ordinal.insert(ordinal, descriptor);
        self.by_digest
            .insert(descriptor.reference.digest, descriptor);
        self.eviction_order.push_back(ordinal);
    }
}

#[derive(Debug, Default)]
struct OverflowReaderCache {
    immutable_descriptors: OnceLock<Arc<File>>,
    immutable_extents: Mutex<BTreeMap<u64, Arc<File>>>,
    descriptors: RwLock<BoundedOverflowDescriptorCache>,
}

impl OverflowReaderCache {
    fn open_descriptors(
        &self,
        path: &Path,
    ) -> Result<Arc<File>, RelationalOverflowPublicationError> {
        if let Some(file) = self.immutable_descriptors.get() {
            return Ok(Arc::clone(file));
        }
        let opened = File::open(path).map_err(durability("open overflow descriptor artifact"))?;
        let handle = Arc::new(opened);
        if handle.is_immutable() {
            let _ = self.immutable_descriptors.set(Arc::clone(&handle));
        }
        Ok(handle)
    }

    fn open_extent(
        &self,
        physical_generation: u64,
        path: &Path,
    ) -> Result<Arc<File>, RelationalOverflowPublicationError> {
        let cached = self
            .immutable_extents
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&physical_generation)
            .cloned();
        if let Some(file) = cached {
            return Ok(file);
        }
        let opened = File::open(path).map_err(durability("open overflow extent artifact"))?;
        let handle = Arc::new(opened);
        if handle.is_immutable() {
            self.immutable_extents
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .entry(physical_generation)
                .or_insert_with(|| Arc::clone(&handle));
        }
        Ok(handle)
    }
}

#[derive(Debug, Clone)]
pub struct RelationalOverflowRootReader {
    directory: PathBuf,
    manifest: Arc<RelationalOverflowRootManifest>,
    config: RelationalOverflowPublicationConfig,
    cache: Arc<OverflowReaderCache>,
}

// One immutable value per demand operation. A strong manifest reference
// prevents identity reuse, including across base and overlay root switches.
#[derive(Default)]
pub(in crate::relational) struct OverflowReadScratch {
    verified: Option<(
        Arc<RelationalOverflowRootManifest>,
        RelationalOverflowExtentDescriptor,
        RelationalValue,
    )>,
    decoder: Option<crate::compression::DecompressionContext>,
}

impl RelationalOverflowRootReader {
    pub(in crate::relational) fn hydrate_for_read(
        &self,
        reference: &RelationalOverflowRef,
        budget: &mut RelationalHydrationBudget,
        task: &hawdb_core::RuntimeTaskContext,
        scratch: &mut OverflowReadScratch,
    ) -> Result<RelationalValue, RelationalOverflowPublicationError> {
        use super::super::envelope::{admitted_hydration_budget, decode_for_read};
        super::super::runtime_checkpoint(Some(task)).map_err(publication_error)?;
        let descriptor = self.find_descriptor(reference)?.ok_or(
            RelationalOverflowPublicationError::MissingExtent(reference.digest),
        )?;
        admit_extent_hydration(reference, descriptor.envelope_bytes, budget)?;
        if let Some((root, cached, value)) = &scratch.verified
            && Arc::ptr_eq(root, &self.manifest)
            && cached == &descriptor
        {
            *budget = admitted_hydration_budget(reference, budget).map_err(publication_error)?;
            return Ok(value.clone());
        }
        let encoded = self.read_encoded_extent(&descriptor)?;
        let value = decode_for_read(
            reference,
            &encoded,
            budget,
            Some(task),
            None,
            &mut scratch.decoder,
        )
        .map_err(publication_error)?;
        if reference.uncompressed_bytes <= 64 * 1024 {
            scratch.verified = Some((Arc::clone(&self.manifest), descriptor, value.clone()));
        }
        Ok(value)
    }

    pub(super) fn open_latest_with_work_context(
        directory: &Path,
        config: RelationalOverflowPublicationConfig,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<Option<Self>, RelationalOverflowPublicationError> {
        let Some(work) = work else {
            return Self::open_latest(directory, config);
        };
        let path = directory.join(RELATIONAL_OVERFLOW_MANIFEST_FILE);
        manifest::read_manifest_if_exists_with_work_context(&path, config, Some(work))?
            .map(|manifest| {
                super::publisher::checkpoint::io(Some(work), || {
                    Self::from_manifest(directory, manifest, config)
                })
            })
            .transpose()
    }

    pub fn open_latest(
        directory: &Path,
        config: RelationalOverflowPublicationConfig,
    ) -> Result<Option<Self>, RelationalOverflowPublicationError> {
        let path = directory.join(RELATIONAL_OVERFLOW_MANIFEST_FILE);
        manifest::read_manifest_if_exists(&path, config)?
            .map(|manifest| Self::from_manifest(directory, manifest, config))
            .transpose()
    }

    pub fn open_generation(
        directory: &Path,
        generation: u64,
        config: RelationalOverflowPublicationConfig,
    ) -> Result<Self, RelationalOverflowPublicationError> {
        let path = directory.join(relational_overflow_manifest_generation_file(generation));
        let manifest = manifest::read_manifest(&path, config)?;
        if manifest.generation != generation {
            return Err(RelationalOverflowPublicationError::Corrupt(format!(
                "overflow generation manifest {generation} identifies generation {}",
                manifest.generation
            )));
        }
        Self::from_manifest(directory, manifest, config)
    }

    pub fn open_bound_generation(
        directory: &Path,
        binding: super::RelationalOverflowGenerationArtifacts,
        config: RelationalOverflowPublicationConfig,
    ) -> Result<Self, RelationalOverflowPublicationError> {
        let path = directory.join(relational_overflow_manifest_generation_file(
            binding.generation,
        ));
        let manifest = manifest::read_bound_manifest(&path, config, binding.manifest_artifact)?;
        if manifest.generation != binding.generation
            || manifest.source_commit_epoch != binding.source_commit_epoch
            || manifest.root_set_digest != binding.root_set_digest
        {
            return Err(RelationalOverflowPublicationError::Corrupt(
                "overflow generation identity does not match its canonical binding".to_string(),
            ));
        }
        Self::from_manifest(directory, manifest, config)
    }

    fn from_manifest(
        directory: &Path,
        manifest: RelationalOverflowRootManifest,
        config: RelationalOverflowPublicationConfig,
    ) -> Result<Self, RelationalOverflowPublicationError> {
        validate_artifact_length(
            &directory.join(relational_overflow_extent_file(manifest.generation)),
            manifest.extent_artifact.encoded_len,
            "overflow extent artifact",
        )?;
        validate_artifact_length(
            &directory.join(relational_overflow_descriptor_file(manifest.generation)),
            manifest.descriptor_artifact.encoded_len,
            "overflow descriptor artifact",
        )?;
        Ok(Self {
            directory: directory.to_path_buf(),
            manifest: Arc::new(manifest),
            config,
            cache: Arc::new(OverflowReaderCache::default()),
        })
    }

    pub fn manifest(&self) -> &RelationalOverflowRootManifest {
        &self.manifest
    }

    pub fn contains(
        &self,
        reference: &RelationalOverflowRef,
    ) -> Result<bool, RelationalOverflowPublicationError> {
        Ok(self.find_descriptor(reference)?.is_some())
    }

    pub(crate) fn contains_with_work_context(
        &self,
        reference: &RelationalOverflowRef,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<bool, RelationalOverflowPublicationError> {
        Ok(self.find_descriptor_inner(reference, Some(work))?.is_some())
    }

    pub fn find_descriptor(
        &self,
        reference: &RelationalOverflowRef,
    ) -> Result<Option<RelationalOverflowExtentDescriptor>, RelationalOverflowPublicationError>
    {
        self.find_descriptor_inner(reference, None)
    }

    /// Finds the descriptor of one content digest without checking caller
    /// reference metadata. The descriptor carries the authoritative metadata.
    pub fn find_descriptor_by_digest(
        &self,
        digest: &Sha256Digest,
    ) -> Result<Option<RelationalOverflowExtentDescriptor>, RelationalOverflowPublicationError>
    {
        self.find_digest_descriptor(digest, None)
    }

    fn find_descriptor_inner(
        &self,
        reference: &RelationalOverflowRef,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<Option<RelationalOverflowExtentDescriptor>, RelationalOverflowPublicationError>
    {
        let Some(descriptor) = self.find_digest_descriptor(&reference.digest, work)? else {
            return Ok(None);
        };
        if descriptor.reference != *reference {
            return Err(RelationalOverflowPublicationError::Corrupt(format!(
                "overflow descriptor {} metadata differs from its content identity",
                reference.digest
            )));
        }
        Ok(Some(descriptor))
    }

    fn find_digest_descriptor(
        &self,
        digest: &Sha256Digest,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<Option<RelationalOverflowExtentDescriptor>, RelationalOverflowPublicationError>
    {
        if work.is_none() {
            if self.manifest.extent_count == 0 {
                return Ok(None);
            }
            let cached = self
                .cache
                .descriptors
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .get_by_digest(digest);
            if let Some(cached) = cached {
                return Ok(Some(cached));
            }
            let mut descriptors_file: Option<Arc<File>> = None;
            let mut read_cached = |ordinal: u64| -> Result<
                RelationalOverflowExtentDescriptor,
                RelationalOverflowPublicationError,
            > {
                let cached = self
                    .cache
                    .descriptors
                    .read()
                    .unwrap_or_else(|error| error.into_inner())
                    .get_by_ordinal(ordinal);
                if let Some(cached) = cached {
                    return Ok(cached);
                }
                let file = match &descriptors_file {
                    Some(file) => Arc::clone(file),
                    None => {
                        let opened = self.cache.open_descriptors(&self.descriptor_path())?;
                        descriptors_file = Some(Arc::clone(&opened));
                        opened
                    }
                };
                let descriptor = self.read_descriptor_at(&file, ordinal)?;
                self.cache
                    .descriptors
                    .write()
                    .unwrap_or_else(|error| error.into_inner())
                    .insert(ordinal, descriptor);
                Ok(descriptor)
            };
            let mut lower = 0u64;
            let mut upper = self.manifest.extent_count;
            while lower < upper {
                let middle = lower + (upper - lower) / 2;
                let descriptor = read_cached(middle)?;
                if descriptor.reference.digest < *digest {
                    lower = middle.checked_add(1).ok_or_else(|| {
                        RelationalOverflowPublicationError::Corrupt(
                            "overflow descriptor search overflow".to_string(),
                        )
                    })?;
                } else {
                    upper = middle;
                }
            }
            if lower == self.manifest.extent_count {
                return Ok(None);
            }
            let descriptor = read_cached(lower)?;
            if descriptor.reference.digest != *digest {
                return Ok(None);
            }
            return Ok(Some(descriptor));
        }

        use super::publisher::checkpoint::{check, cpu, io};
        let descriptors = io(work, || {
            File::open(self.descriptor_path())
                .map_err(durability("open overflow descriptor artifact"))
        })?;
        let mut lower = 0u64;
        let mut upper = self.manifest.extent_count;
        while lower < upper {
            let middle = lower + (upper - lower) / 2;
            let descriptor = io(work, || self.read_descriptor_at(&descriptors, middle))?;
            cpu(work, || {
                if descriptor.reference.digest < *digest {
                    lower = middle.checked_add(1).ok_or_else(|| {
                        RelationalOverflowPublicationError::Corrupt(
                            "overflow descriptor search overflow".to_string(),
                        )
                    })?;
                } else {
                    upper = middle;
                }
                Ok(())
            })?;
        }
        if lower == self.manifest.extent_count {
            return Ok(None);
        }
        let descriptor = io(work, || self.read_descriptor_at(&descriptors, lower))?;
        if descriptor.reference.digest != *digest {
            return Ok(None);
        }
        check(work)?;
        Ok(Some(descriptor))
    }

    pub fn hydrate(
        &self,
        reference: &RelationalOverflowRef,
        budget: &mut RelationalHydrationBudget,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<RelationalValue, RelationalOverflowPublicationError> {
        let descriptor = self.find_descriptor(reference)?.ok_or(
            RelationalOverflowPublicationError::MissingExtent(reference.digest),
        )?;
        admit_extent_hydration(reference, descriptor.envelope_bytes, budget)?;
        let encoded = self.read_encoded_extent(&descriptor)?;
        decode_overflow_envelope(reference, &encoded, budget, task_context)
            .map_err(publication_error)
    }

    pub(crate) fn hydrate_with_allocations(
        &self,
        reference: &RelationalOverflowRef,
        budget: &mut RelationalHydrationBudget,
        allocations: &crate::background::CheckpointDecodeContext,
    ) -> Result<RelationalValue, RelationalOverflowPublicationError> {
        let descriptor = self
            .find_descriptor_inner(reference, Some(allocations))?
            .ok_or(RelationalOverflowPublicationError::MissingExtent(
                reference.digest,
            ))?;
        admit_extent_hydration(reference, descriptor.envelope_bytes, budget)?;
        // Input scratch is separate from the caller's retained output inventory.
        let input = crate::background::CheckpointDecodeContext {
            work: allocations.work.clone(),
            memory: Default::default(),
        };
        let encoded =
            self.read_encoded_extent_with_allocations(&descriptor, allocations, Some(&input))?;
        crate::relational::overflow::envelope::decode_overflow_envelope_with_allocations(
            reference,
            &encoded,
            budget,
            Some(allocations.task_context()),
            Some(allocations),
        )
        .map_err(publication_error)
    }

    /// Reads and verifies one encoded envelope without decompressing it.
    /// Exact overflow compaction uses this path to rewrite physical closure
    /// while keeping memory bounded to one value.
    pub(super) fn read_encoded_extent(
        &self,
        descriptor: &RelationalOverflowExtentDescriptor,
    ) -> Result<Arc<[u8]>, RelationalOverflowPublicationError> {
        let reference = descriptor.reference;
        let path = self.directory.join(relational_overflow_extent_file(
            descriptor.physical_generation,
        ));
        let end = descriptor
            .physical_offset
            .checked_add(descriptor.envelope_bytes)
            .ok_or_else(|| {
                RelationalOverflowPublicationError::Corrupt(
                    "overflow extent range overflow".to_string(),
                )
            })?;
        let artifact = self
            .cache
            .open_extent(descriptor.physical_generation, &path)?;
        let artifact_bytes = artifact
            .metadata()
            .map_err(durability("read overflow extent artifact metadata"))?
            .len();
        if end > artifact_bytes {
            return Err(RelationalOverflowPublicationError::Corrupt(format!(
                "overflow extent {} range ends at {end}, beyond artifact length {artifact_bytes}",
                reference.digest
            )));
        }
        let envelope_bytes = usize::try_from(descriptor.envelope_bytes).map_err(|_| {
            RelationalOverflowPublicationError::Admission(
                "overflow envelope length exceeds this target".to_string(),
            )
        })?;
        let mut encoded = vec![0u8; envelope_bytes];
        read_exact_at(&artifact, &mut encoded, descriptor.physical_offset)
            .map_err(durability("read overflow extent"))?;
        let digest = integrity_digest(&encoded);
        if digest.crc32c.get() != descriptor.envelope_crc32c || digest.sha256 != reference.digest {
            return Err(RelationalOverflowPublicationError::Corrupt(format!(
                "overflow extent {} checksum mismatch",
                reference.digest
            )));
        }
        Ok(encoded.into())
    }

    /// Owned checkpoint input: initialize, read and hash at most one fixed
    /// block per unit, then transfer the Vec without an Arc slice conversion.
    /// The complete encoded value is still retained. Its capacity and allocator
    /// costs need the candidate's hard resource ledger before owner integration
    /// can rely on this as a memory bound.
    pub(super) fn read_encoded_extent_with_work_context(
        &self,
        descriptor: &RelationalOverflowExtentDescriptor,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Vec<u8>, RelationalOverflowPublicationError> {
        self.read_encoded_extent_with_allocations(descriptor, work, None)
    }

    fn read_encoded_extent_with_allocations(
        &self,
        descriptor: &RelationalOverflowExtentDescriptor,
        work: &crate::background::CheckpointWorkContext,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<Vec<u8>, RelationalOverflowPublicationError> {
        use super::publisher::checkpoint;

        let reference = descriptor.reference;
        let path = self.directory.join(relational_overflow_extent_file(
            descriptor.physical_generation,
        ));
        let end = checkpoint::cpu(Some(work), || {
            descriptor
                .physical_offset
                .checked_add(descriptor.envelope_bytes)
                .ok_or_else(|| {
                    RelationalOverflowPublicationError::Corrupt(
                        "overflow extent range overflow".to_string(),
                    )
                })
        })?;
        let artifact = checkpoint::io(Some(work), || {
            self.cache
                .open_extent(descriptor.physical_generation, &path)
        })?;
        let artifact_bytes = checkpoint::io(Some(work), || {
            artifact
                .metadata()
                .map(|metadata| metadata.len())
                .map_err(durability("read overflow extent artifact metadata"))
        })?;
        let envelope_bytes = checkpoint::cpu(Some(work), || {
            if end > artifact_bytes {
                return Err(RelationalOverflowPublicationError::Corrupt(format!(
                    "overflow extent {} range ends at {end}, beyond artifact length {artifact_bytes}",
                    reference.digest
                )));
            }
            usize::try_from(descriptor.envelope_bytes).map_err(|_| {
                RelationalOverflowPublicationError::Admission(
                    "overflow envelope length exceeds this target".to_string(),
                )
            })
        })?;
        let mut encoded = match allocations {
            Some(context) => context
                .vector_capacity(envelope_bytes)
                .map_err(RelationalOverflowPublicationError::from_admission)?,
            None => checkpoint::cpu(Some(work), || Ok(Vec::with_capacity(envelope_bytes)))?,
        };
        let mut hasher = IntegrityHasher::new();
        while encoded.len() < envelope_bytes {
            let start = encoded.len();
            let block_bytes = (envelope_bytes - start).min(checkpoint::BLOCK_BYTES);
            checkpoint::cpu(Some(work), || {
                encoded.resize(start + block_bytes, 0);
                Ok(())
            })?;
            checkpoint::io(Some(work), || {
                read_exact_at(
                    &artifact,
                    &mut encoded[start..],
                    descriptor.physical_offset + start as u64,
                )
                .map_err(durability("read overflow extent"))
            })?;
            checkpoint::cpu(Some(work), || {
                hasher.update(&encoded[start..]);
                Ok(())
            })?;
        }
        checkpoint::cpu(Some(work), || {
            let digest = hasher.finish();
            if digest.crc32c.get() != descriptor.envelope_crc32c
                || digest.sha256 != reference.digest
            {
                return Err(RelationalOverflowPublicationError::Corrupt(format!(
                    "overflow extent {} checksum mismatch",
                    reference.digest
                )));
            }
            Ok(())
        })?;
        checkpoint::check(Some(work))?;
        Ok(encoded)
    }

    pub fn visit_descriptors(
        &self,
        mut visitor: impl FnMut(
            &RelationalOverflowExtentDescriptor,
        ) -> Result<(), RelationalOverflowPublicationError>,
    ) -> Result<(), RelationalOverflowPublicationError> {
        let mut descriptors = File::open(self.descriptor_path())
            .map_err(durability("open overflow descriptor artifact"))?;
        let mut previous_digest = None;
        for ordinal in 0..self.manifest.extent_count {
            let descriptor = self.read_descriptor_from(&mut descriptors, ordinal)?;
            if previous_digest.is_some_and(|digest| digest >= descriptor.reference.digest) {
                return Err(RelationalOverflowPublicationError::Corrupt(
                    "overflow descriptors are not strictly ordered".to_string(),
                ));
            }
            previous_digest = Some(descriptor.reference.digest);
            visitor(&descriptor)?;
        }
        Ok(())
    }

    /// One authenticated descriptor per scheduling unit, preserving the
    /// ordering witness and native descriptor handle across resumes.
    pub(crate) fn retention_generations(
        &self,
    ) -> Result<
        Box<dyn Iterator<Item = Result<u64, RelationalOverflowPublicationError>> + Send>,
        RelationalOverflowPublicationError,
    > {
        let reader = self.clone();
        let mut descriptors = Some(
            File::open(self.descriptor_path())
                .map_err(durability("open overflow retention descriptors"))?,
        );
        let mut previous_digest = None;
        let mut ordinal = 0;
        let mut failed = false;
        Ok(Box::new(std::iter::from_fn(move || {
            if failed || ordinal == reader.manifest.extent_count {
                descriptors.take();
                return None;
            }
            let result = reader
                .read_descriptor_from(
                    descriptors.as_mut().expect("retention descriptors"),
                    ordinal,
                )
                .and_then(|descriptor| {
                    if previous_digest.is_some_and(|digest| digest >= descriptor.reference.digest) {
                        return Err(RelationalOverflowPublicationError::Corrupt(
                            "overflow descriptors are not strictly ordered".into(),
                        ));
                    }
                    previous_digest = Some(descriptor.reference.digest);
                    Ok(descriptor.physical_generation)
                });
            ordinal += 1;
            failed = result.is_err();
            Some(result)
        })))
    }

    pub(super) fn read_descriptor_from(
        &self,
        descriptors: &mut File,
        ordinal: u64,
    ) -> Result<RelationalOverflowExtentDescriptor, RelationalOverflowPublicationError> {
        self.read_descriptor_at(descriptors, ordinal)
    }

    fn read_descriptor_at(
        &self,
        descriptors: &File,
        ordinal: u64,
    ) -> Result<RelationalOverflowExtentDescriptor, RelationalOverflowPublicationError> {
        if ordinal >= self.manifest.extent_count {
            return Err(RelationalOverflowPublicationError::Admission(format!(
                "overflow descriptor ordinal {ordinal} exceeds extent count {}",
                self.manifest.extent_count
            )));
        }
        let offset = ordinal
            .checked_mul(DESCRIPTOR_BYTES as u64)
            .ok_or_else(|| {
                RelationalOverflowPublicationError::Corrupt(
                    "overflow descriptor offset overflow".to_string(),
                )
            })?;
        let mut encoded = [0u8; DESCRIPTOR_BYTES];
        read_exact_at(descriptors, &mut encoded, offset)
            .map_err(durability("read overflow descriptor"))?;
        decode_descriptor(&encoded, self.manifest.generation, ordinal, self.config)
    }

    pub(super) fn descriptor_path(&self) -> PathBuf {
        self.directory.join(relational_overflow_descriptor_file(
            self.manifest.generation,
        ))
    }
}

fn publication_error(error: RelationalError) -> RelationalOverflowPublicationError {
    match error {
        RelationalError::UnsupportedFormat(error) => {
            RelationalOverflowPublicationError::UnsupportedFormat(error)
        }
        RelationalError::FileDescriptors(error) => {
            RelationalOverflowPublicationError::FileDescriptors(error)
        }
        RelationalError::Stopped(reason) => RelationalOverflowPublicationError::Stopped(reason),
        RelationalError::Admission(message) | RelationalError::LiveOverlayLimit { message, .. } => {
            RelationalOverflowPublicationError::Admission(message)
        }
        RelationalError::Durability(message) => {
            RelationalOverflowPublicationError::Durability(message)
        }
        RelationalError::Schema(message)
        | RelationalError::Constraint(message)
        | RelationalError::Corruption(message) => {
            RelationalOverflowPublicationError::Corrupt(message)
        }
    }
}

fn admit_extent_hydration(
    reference: &RelationalOverflowRef,
    envelope_bytes: u64,
    budget: &RelationalHydrationBudget,
) -> Result<(), RelationalOverflowPublicationError> {
    admit_overflow_hydration(reference, budget).map_err(publication_error)?;
    let envelope_bytes = usize::try_from(envelope_bytes).map_err(|_| {
        RelationalOverflowPublicationError::Admission(
            "overflow envelope length exceeds this target".to_string(),
        )
    })?;
    let uncompressed_bytes = usize::try_from(reference.uncompressed_bytes).map_err(|_| {
        RelationalOverflowPublicationError::Admission(
            "overflow uncompressed length exceeds this target".to_string(),
        )
    })?;
    let transient_memory_bytes = budget
        .memory_bytes
        .checked_add(envelope_bytes)
        .and_then(|bytes| bytes.checked_add(uncompressed_bytes))
        .ok_or_else(|| {
            RelationalOverflowPublicationError::Admission(
                "overflow hydration transient memory count overflow".to_string(),
            )
        })?;
    if transient_memory_bytes > budget.max_memory_bytes {
        return Err(RelationalOverflowPublicationError::Admission(format!(
            "overflow hydration requires {transient_memory_bytes} transient memory bytes, exceeding limit {}",
            budget.max_memory_bytes
        )));
    }
    Ok(())
}

pub(super) fn encode_descriptor(
    descriptor: RelationalOverflowExtentDescriptor,
    root_generation: u64,
    ordinal: u64,
    config: RelationalOverflowPublicationConfig,
) -> Result<[u8; DESCRIPTOR_BYTES], RelationalOverflowPublicationError> {
    validate_descriptor(&descriptor, root_generation, config, ErrorClass::Admission)?;
    let mut encoded = [0u8; DESCRIPTOR_BYTES];
    encoded[..32].copy_from_slice(descriptor.reference.digest.as_bytes());
    encoded[32] = scalar_type_tag(descriptor.reference.scalar_type)?;
    encoded[40..48].copy_from_slice(&descriptor.reference.compressed_bytes.to_le_bytes());
    encoded[48..56].copy_from_slice(&descriptor.reference.uncompressed_bytes.to_le_bytes());
    encoded[56..64].copy_from_slice(&descriptor.physical_generation.to_le_bytes());
    encoded[64..72].copy_from_slice(&descriptor.physical_offset.to_le_bytes());
    encoded[72..80].copy_from_slice(&descriptor.envelope_bytes.to_le_bytes());
    encoded[80..84].copy_from_slice(&descriptor.envelope_crc32c.to_le_bytes());
    let binding = descriptor_binding(
        &encoded[..DESCRIPTOR_BINDING_OFFSET],
        root_generation,
        ordinal,
    );
    encoded[DESCRIPTOR_BINDING_OFFSET..].copy_from_slice(binding.as_bytes());
    Ok(encoded)
}

fn decode_descriptor(
    encoded: &[u8; DESCRIPTOR_BYTES],
    root_generation: u64,
    ordinal: u64,
    config: RelationalOverflowPublicationConfig,
) -> Result<RelationalOverflowExtentDescriptor, RelationalOverflowPublicationError> {
    if encoded[33..40] != [0u8; 7] || encoded[84..88] != [0u8; 4] {
        return Err(RelationalOverflowPublicationError::Corrupt(
            "overflow descriptor has non-zero reserved bytes".to_string(),
        ));
    }
    let expected_binding = descriptor_binding(
        &encoded[..DESCRIPTOR_BINDING_OFFSET],
        root_generation,
        ordinal,
    );
    if expected_binding.as_bytes() != &encoded[DESCRIPTOR_BINDING_OFFSET..] {
        return Err(RelationalOverflowPublicationError::Corrupt(
            "overflow descriptor binding mismatch".to_string(),
        ));
    }
    let descriptor = RelationalOverflowExtentDescriptor {
        reference: RelationalOverflowRef {
            digest: Sha256Digest::from_bytes(
                encoded[..32]
                    .try_into()
                    .expect("overflow digest has a fixed length"),
            ),
            scalar_type: scalar_type_from_tag(encoded[32])?,
            compressed_bytes: read_u64(&encoded[40..48]),
            uncompressed_bytes: read_u64(&encoded[48..56]),
        },
        physical_generation: read_u64(&encoded[56..64]),
        physical_offset: read_u64(&encoded[64..72]),
        envelope_bytes: read_u64(&encoded[72..80]),
        envelope_crc32c: read_u32(&encoded[80..84]),
    };
    validate_descriptor(&descriptor, root_generation, config, ErrorClass::Corrupt)?;
    Ok(descriptor)
}

fn validate_descriptor(
    descriptor: &RelationalOverflowExtentDescriptor,
    root_generation: u64,
    config: RelationalOverflowPublicationConfig,
    class: ErrorClass,
) -> Result<(), RelationalOverflowPublicationError> {
    let fail = |message| class.error(message);
    if descriptor.physical_generation == 0 || descriptor.physical_generation > root_generation {
        return Err(fail(format!(
            "overflow extent physical generation {} is outside 1..={root_generation}",
            descriptor.physical_generation
        )));
    }
    let max_value_bytes = config.max_value_bytes.get() as u64;
    if descriptor.reference.compressed_bytes == 0
        || descriptor.reference.uncompressed_bytes == 0
        || descriptor.reference.compressed_bytes > max_value_bytes
        || descriptor.reference.uncompressed_bytes > max_value_bytes
    {
        return Err(fail(format!(
            "overflow descriptor lengths {}/{} are outside admitted range 1..={max_value_bytes}",
            descriptor.reference.compressed_bytes, descriptor.reference.uncompressed_bytes
        )));
    }
    let expected_envelope_bytes = descriptor
        .reference
        .compressed_bytes
        .checked_add(super::super::envelope::OVERFLOW_HEADER_BYTES as u64)
        .ok_or_else(|| fail("overflow envelope length overflow".to_string()))?;
    if descriptor.envelope_bytes != expected_envelope_bytes {
        return Err(fail(format!(
            "overflow descriptor envelope contains {} bytes, expected {expected_envelope_bytes}",
            descriptor.envelope_bytes
        )));
    }
    descriptor
        .physical_offset
        .checked_add(descriptor.envelope_bytes)
        .ok_or_else(|| fail("overflow extent range overflow".to_string()))?;
    Ok(())
}

fn descriptor_binding(encoded: &[u8], root_generation: u64, ordinal: u64) -> Sha256Digest {
    let mut hasher = IntegrityHasher::new();
    hasher.update(&root_generation.to_le_bytes());
    hasher.update(&ordinal.to_le_bytes());
    hasher.update(encoded);
    hasher.finish().sha256
}

fn scalar_type_tag(
    scalar_type: RelationalScalarType,
) -> Result<u8, RelationalOverflowPublicationError> {
    match scalar_type {
        RelationalScalarType::Text => Ok(1),
        RelationalScalarType::Bytea => Ok(2),
        _ => Err(RelationalOverflowPublicationError::Admission(
            "only TEXT and BYTEA can use overflow storage".to_string(),
        )),
    }
}

fn scalar_type_from_tag(
    tag: u8,
) -> Result<RelationalScalarType, RelationalOverflowPublicationError> {
    match tag {
        1 => Ok(RelationalScalarType::Text),
        2 => Ok(RelationalScalarType::Bytea),
        _ => Err(RelationalOverflowPublicationError::Corrupt(format!(
            "invalid overflow descriptor scalar type {tag}"
        ))),
    }
}

#[derive(Clone, Copy)]
enum ErrorClass {
    Admission,
    Corrupt,
}

impl ErrorClass {
    fn error(self, message: String) -> RelationalOverflowPublicationError {
        match self {
            Self::Admission => RelationalOverflowPublicationError::Admission(message),
            Self::Corrupt => RelationalOverflowPublicationError::Corrupt(message),
        }
    }
}

fn validate_artifact_length(
    path: &Path,
    expected: u64,
    context: &str,
) -> Result<(), RelationalOverflowPublicationError> {
    let actual = fs::metadata(path)
        .map_err(durability("read overflow artifact metadata"))?
        .len();
    if actual != expected {
        return Err(RelationalOverflowPublicationError::Corrupt(format!(
            "{context} contains {actual} bytes, expected {expected}"
        )));
    }
    Ok(())
}

fn read_u32(encoded: &[u8]) -> u32 {
    u32::from_le_bytes(encoded.try_into().expect("u32 slice has fixed length"))
}

fn read_u64(encoded: &[u8]) -> u64 {
    u64::from_le_bytes(encoded.try_into().expect("u64 slice has fixed length"))
}
