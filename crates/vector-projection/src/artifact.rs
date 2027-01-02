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

use crate::build::BuildState;
use crate::error::{ProjectionError, Result};
use crate::model::{
    ids_bytes, reconstruction_factor_bytes, ProjectionBuildConfig, ProjectionBuildReport,
    ProjectionManifest, RaBitQBitWidth, SegmentDescriptor,
};
use crc32fast::Hasher;
use hawdb_core::SharedAllocation;
#[cfg(feature = "storage-io")]
use hawdb_integrity::Crc32cHasher;
#[cfg(feature = "storage-io")]
use hawdb_storage::file_io::try_exists as target_exists;
#[cfg(feature = "storage-io")]
use hawdb_storage::file_io::{self as fs, File, OpenOptions};
#[cfg(feature = "storage-io")]
use hawdb_storage::immutable_object::{ObjectKind, ObjectReference, ObjectReferenceWriter};
use memmap2::Mmap;
#[cfg(not(feature = "storage-io"))]
use std::fs::exists as target_exists;
#[cfg(not(feature = "storage-io"))]
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

mod admission;
mod stream_verify;

#[doc(hidden)]
pub use admission::ProjectionReadAdmission;
pub(crate) use admission::Unaccounted;

const FOOTER_MAGIC: &[u8; 8] = b"SKRQBF01";
const FOOTER_BYTES: u64 = 8 + 4 + FOOTER_MAGIC.len() as u64;

#[cfg(feature = "storage-io")]
pub(crate) const fn footer_magic() -> &'static [u8; 8] {
    FOOTER_MAGIC
}

#[cfg(feature = "storage-io")]
pub(crate) const fn footer_bytes() -> usize {
    FOOTER_BYTES as usize
}
const SEGMENT_WRITE_BUFFER_BYTES: usize = 64 << 10;
const SEGMENT_PACK_CHUNK_BYTES: usize = 8 << 10;
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    static BEFORE_PROJECTION_MAP: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(test, feature = "storage-io"))]
thread_local! {
    static BEFORE_PROJECTION_OPEN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    static SEGMENT_CHECKSUM_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Debug)]
pub struct ProjectionWriter {
    target: PathBuf,
    temporary: PathBuf,
    file: Option<File>,
    state: BuildState,
    payload_hasher: Hasher,
    payload_bytes: u64,
    segments: Vec<SegmentDescriptor>,
    finished: bool,
}

impl ProjectionWriter {
    pub fn create(path: impl AsRef<Path>, config: ProjectionBuildConfig) -> Result<Self> {
        let target = path.as_ref().to_path_buf();
        let parent = target.parent().ok_or_else(|| {
            ProjectionError::InvalidConfiguration(
                "projection artifact path must have a parent".to_string(),
            )
        })?;
        fs::create_dir_all(parent)?;
        if target_exists(&target)? {
            return Err(ProjectionError::InvalidConfiguration(format!(
                "projection generation already exists at {}",
                target.display()
            )));
        }
        let state = BuildState::new(config.validated()?)?;
        let temporary = temporary_path(&target);
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        Ok(Self {
            target,
            temporary,
            file: Some(file),
            state,
            payload_hasher: Hasher::new(),
            payload_bytes: 0,
            segments: Vec::new(),
            finished: false,
        })
    }

    /// Creates a staged writer directly at `staged_path` without touching any
    /// final destination path (used to embed `SKRQBF01` inside `HDANN003`).
    pub fn create_staged(
        staged_path: impl AsRef<Path>,
        config: ProjectionBuildConfig,
    ) -> Result<Self> {
        let temporary = staged_path.as_ref().to_path_buf();
        let parent = temporary.parent().ok_or_else(|| {
            ProjectionError::InvalidConfiguration(
                "projection artifact path must have a parent".to_string(),
            )
        })?;
        fs::create_dir_all(parent)?;
        let state = BuildState::new(config.validated()?)?;
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        Ok(Self {
            target: temporary.clone(),
            temporary,
            file: Some(file),
            state,
            payload_hasher: Hasher::new(),
            payload_bytes: 0,
            segments: Vec::new(),
            finished: false,
        })
    }

    pub fn push(&mut self, id: u64, vector: &[f32]) -> Result<()> {
        self.state.push(id, vector)?;
        if self.state.pending_is_full() {
            self.flush_segment(true)?;
        }
        Ok(())
    }

    /// Pushes pre-quantized RaBitQ calibration and packed codes directly
    /// (used for lossless Mode 2 segment compaction without float copies).
    pub fn push_raw_quantized(
        &mut self,
        id: u64,
        scale: f32,
        offset: f32,
        original_norm: f64,
        codes: &[u8],
    ) -> Result<()> {
        self.state
            .push_raw_quantized(id, scale, offset, original_norm, codes)?;
        if self.state.pending_is_full() {
            self.flush_segment(true)?;
        }
        Ok(())
    }

    fn write_manifest_and_footer(&mut self) -> Result<ProjectionManifest> {
        self.flush_segment(false)?;
        let payload_checksum = self.payload_hasher.clone().finalize();
        let manifest = ProjectionManifest::new(
            &self.state.config,
            self.state.document_count,
            self.state.source_digest,
            self.payload_bytes,
            payload_checksum,
            std::mem::take(&mut self.segments),
        );
        manifest.validate()?;
        let manifest_bytes = serde_json::to_vec(&manifest)?;
        let manifest_checksum = crc32fast::hash(&manifest_bytes);
        let file = self.file.as_mut().expect("unfinished writer owns a file");
        file.write_all(&manifest_bytes)?;
        file.write_all(&(manifest_bytes.len() as u64).to_le_bytes())?;
        file.write_all(&manifest_checksum.to_le_bytes())?;
        file.write_all(FOOTER_MAGIC)?;
        Ok(manifest)
    }

    /// Finishes writing the staged `SKRQBF01` file without renaming or syncing
    /// the parent directory, returning the staged path and manifest. Caller owns
    /// deleting `staged_path` after embedding or aborting.
    pub fn finish_staged(mut self) -> Result<(PathBuf, ProjectionManifest)> {
        let manifest = self.write_manifest_and_footer()?;
        if let Some(file) = self.file.as_mut() {
            file.flush()?;
        }
        drop(self.file.take());
        self.finished = true;
        Ok((self.temporary.clone(), manifest))
    }

    pub fn finish(mut self) -> Result<FileProjection> {
        let _manifest = self.write_manifest_and_footer()?;
        self.file
            .as_mut()
            .expect("unfinished writer owns a file")
            .sync_all()?;
        drop(self.file.take());
        // Admit and validate the complete mapping before publishing the name.
        // Keep capacity through rename and the directory barrier so another
        // project owner cannot exhaust this operation's remaining IO slots.
        #[cfg(feature = "storage-io")]
        let _publication_quota = {
            let project =
                hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire_component(
                    self.temporary
                        .parent()
                        .expect("temporary artifact has a parent"),
                    false,
                )
                .map_err(|error| ProjectionError::Io(std::io::Error::other(error)))?;
            project.reserve_admission(2)?
        };
        #[cfg(feature = "storage-io")]
        let projection = FileProjection::open_named_with_reference(&self.temporary, &self.target)?;
        #[cfg(not(feature = "storage-io"))]
        let projection = FileProjection::open_named(&self.temporary, &self.target)?;
        fs::rename(&self.temporary, &self.target)?;
        sync_parent(&self.target)?;
        self.finished = true;
        Ok(projection)
    }

    fn flush_segment(&mut self, reserve_next_segment: bool) -> Result<()> {
        if self.state.pending.is_empty() {
            return Ok(());
        }
        let segment = self.state.take_pending();
        let offset = self.payload_bytes;
        let mut segment_hasher = Hasher::new();
        {
            let file = self.file.as_mut().expect("unfinished writer owns a file");
            let mut writer = BufWriter::with_capacity(SEGMENT_WRITE_BUFFER_BYTES, file);
            let mut chunk = [0u8; SEGMENT_PACK_CHUNK_BYTES];
            write_packed_u64s(
                &mut writer,
                &segment.ids,
                &mut chunk,
                &mut segment_hasher,
                &mut self.payload_hasher,
            )?;
            write_packed_f32s(
                &mut writer,
                &segment.reconstruction_scales,
                &mut chunk,
                &mut segment_hasher,
                &mut self.payload_hasher,
            )?;
            write_packed_f32s(
                &mut writer,
                &segment.reconstruction_offsets,
                &mut chunk,
                &mut segment_hasher,
                &mut self.payload_hasher,
            )?;
            write_packed_f64s(
                &mut writer,
                &segment.original_norms,
                &mut chunk,
                &mut segment_hasher,
                &mut self.payload_hasher,
            )?;
            write_payload(
                &mut writer,
                &segment.codes,
                &mut segment_hasher,
                &mut self.payload_hasher,
            )?;
            writer.flush()?;
        }
        let payload_bytes = segment.payload_len() as u64;
        self.segments.push(SegmentDescriptor {
            index: self.segments.len(),
            base_ordinal: segment.base_ordinal,
            row_count: segment.row_count(),
            payload_offset: offset,
            payload_bytes,
            payload_checksum: segment_hasher.finalize(),
        });
        self.payload_bytes = self.payload_bytes.saturating_add(payload_bytes);
        drop(segment);
        if reserve_next_segment {
            self.state.reserve_pending();
        }
        Ok(())
    }
}

impl Drop for ProjectionWriter {
    fn drop(&mut self) {
        if !self.finished {
            #[cfg(feature = "storage-io")]
            let Ok(context) =
                hawdb_storage::file_descriptors::FileOpenContext::for_path(&self.temporary)
            else {
                return;
            };
            #[cfg(feature = "storage-io")]
            let Ok(_operation) = context.internal_operation() else {
                return;
            };
            drop(self.file.take());
            // Internal cleanup keeps the original ledger and may exceed the
            // foreground target. Native failure retains only the unpublished
            // temporary name; the final generation is never removed here.
            let _ = fs::remove_file(&self.temporary);
        }
    }
}

#[derive(Debug)]
pub struct FileProjection<Memory = ()> {
    contents: SharedAllocation<ProjectionContents<Memory>>,
}

#[derive(Debug)]
struct ProjectionContents<Memory> {
    path: PathBuf,
    manifest: ProjectionManifest,
    #[cfg(feature = "storage-io")]
    object_reference: Option<ObjectReference>,
    #[cfg(feature = "storage-io")]
    artifact_checksum: Option<u64>,
    mmap: Mmap,
    /// Per-segment lazy CRC32 verification state when opened without a full
    /// open-time payload pass. `None` means the entire file was verified at open.
    verified_segments: Option<Arc<[AtomicBool]>>,
    // Payloads and their shared allocation die before either capacity owner.
    _path_memory: Memory,
    _metadata_memory: Memory,
}

impl<Memory> Clone for FileProjection<Memory> {
    fn clone(&self) -> Self {
        Self {
            contents: self.contents.clone(),
        }
    }
}

impl FileProjection {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        Self::open_named(path, path)
    }

    /// Open an already selected native file. The path is display metadata;
    /// callers retain the source authority and immutable lifetime separately.
    pub fn open_file(input: File, identity_path: &Path) -> Result<Self> {
        Self::open_admitted_file(input, identity_path, &admission::Unaccounted)
    }

    /// Open a file lazily: verifies the footer, manifest CRC32, and layout at
    /// open time, then verifies each segment's CRC32 on its first demand read.
    /// Call [`Self::verify`] for full-file verification (e.g., scrub/cleanup).
    pub fn open_lazy_file(input: File, identity_path: &Path) -> Result<Self> {
        Self::open_lazy_admitted_file(input, identity_path, &admission::Unaccounted)
    }

    #[cfg(feature = "storage-io")]
    #[doc(hidden)]
    pub fn open_file_with_reference(input: File, identity_path: &Path) -> Result<Self> {
        Self::open_admitted_file_with_reference(input, identity_path, &admission::Unaccounted)
    }

    fn open_named(source: &Path, identity_path: &Path) -> Result<Self> {
        #[cfg(all(test, feature = "storage-io"))]
        if let Some(callback) = BEFORE_PROJECTION_OPEN.with(|slot| slot.replace(None)) {
            callback();
        }
        Self::open_file(File::open(source)?, identity_path)
    }

    #[cfg(feature = "storage-io")]
    fn open_named_with_reference(source: &Path, identity_path: &Path) -> Result<Self> {
        #[cfg(test)]
        if let Some(callback) = BEFORE_PROJECTION_OPEN.with(|slot| slot.replace(None)) {
            callback();
        }
        Self::open_file_with_reference(File::open(source)?, identity_path)
    }

    /// Constructs shared metadata under caller-supplied admission. The supplied
    /// handle must already have native admission and an immutable lifetime.
    /// `identity_path` is display metadata, not a source/binding certificate.
    #[doc(hidden)]
    pub fn open_admitted_file<A: ProjectionReadAdmission>(
        input: File,
        identity_path: &Path,
        admission: &A,
    ) -> Result<FileProjection<A::Retained>> {
        Self::open_admitted_file_impl(input, identity_path, admission, false, true)
    }

    #[doc(hidden)]
    pub fn open_lazy_admitted_file<A: ProjectionReadAdmission>(
        input: File,
        identity_path: &Path,
        admission: &A,
    ) -> Result<FileProjection<A::Retained>> {
        Self::open_admitted_file_impl(input, identity_path, admission, false, false)
    }

    #[cfg(feature = "storage-io")]
    #[doc(hidden)]
    pub fn open_admitted_file_with_reference<A: ProjectionReadAdmission>(
        input: File,
        identity_path: &Path,
        admission: &A,
    ) -> Result<FileProjection<A::Retained>> {
        Self::open_admitted_file_impl(input, identity_path, admission, true, true)
    }

    fn open_admitted_file_impl<A: ProjectionReadAdmission>(
        input: File,
        identity_path: &Path,
        admission: &A,
        #[cfg(feature = "storage-io")] capture_reference: bool,
        #[cfg(not(feature = "storage-io"))] _capture_reference: bool,
        verify_full: bool,
    ) -> Result<FileProjection<A::Retained>> {
        admission.checkpoint()?;
        let fixed = admission::add(
            stream_verify::BUFFER_BYTES + 4096 + FOOTER_BYTES as usize,
            std::mem::size_of::<ProjectionContents<A::Retained>>(),
        )?;
        let _open_scratch = admission.reserve_scratch(fixed)?;
        let path_bytes = admission::mul(identity_path.as_os_str().as_encoded_bytes().len(), 2)?;
        let allocation = admission::add(
            std::mem::size_of::<ProjectionContents<A::Retained>>(),
            admission::add(
                2 * std::mem::size_of::<usize>(),
                std::mem::align_of::<ProjectionContents<A::Retained>>(),
            )?,
        )?;
        let path_memory = admission.reserve_retained(admission::add(path_bytes, allocation)?)?;
        let path = identity_path.to_path_buf();
        let mut file = input;
        let file_bytes = {
            let _io = admission.acquire_io()?;
            file.metadata()?.len()
        };
        if file_bytes < FOOTER_BYTES {
            return Err(ProjectionError::CorruptArtifact(
                "artifact is shorter than the footer".into(),
            ));
        }
        {
            let _io = admission.acquire_io()?;
            file.seek(SeekFrom::End(-(FOOTER_BYTES as i64)))?;
        }
        let mut footer = [0u8; FOOTER_BYTES as usize];
        admission::read_exact(&mut file, &mut footer, admission)?;
        let manifest_bytes =
            u64::from_le_bytes(footer[..8].try_into().expect("fixed footer length"));
        let manifest_checksum =
            u32::from_le_bytes(footer[8..12].try_into().expect("fixed footer length"));
        if let hawdb_core::VersionedMagic::Newer(found) =
            hawdb_core::parse_versioned_magic(b"SKRQBF", 2, &footer[12..], 1)
        {
            return Err(ProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::VECTOR_QUANTIZATION_FORMAT,
                    found,
                    1,
                ),
            ));
        }
        if &footer[12..] != FOOTER_MAGIC {
            return Err(ProjectionError::CorruptArtifact(
                "footer magic mismatch".into(),
            ));
        }
        let manifest_offset = file_bytes
            .checked_sub(FOOTER_BYTES)
            .and_then(|offset| offset.checked_sub(manifest_bytes))
            .ok_or_else(|| {
                ProjectionError::CorruptArtifact("manifest length exceeds artifact".to_string())
            })?;
        let manifest_len = usize::try_from(manifest_bytes).map_err(|_| {
            ProjectionError::CorruptArtifact("manifest length exceeds address space".to_string())
        })?;
        let _encoded_memory = admission.reserve_scratch(manifest_len)?;
        let mut encoded_manifest = vec![0u8; manifest_len];
        {
            let _io = admission.acquire_io()?;
            file.seek(SeekFrom::Start(manifest_offset))?;
        }
        admission::read_exact(&mut file, &mut encoded_manifest, admission)?;
        if crc32fast::hash(&encoded_manifest) != manifest_checksum {
            return Err(ProjectionError::CorruptArtifact(
                "manifest checksum mismatch".to_string(),
            ));
        }
        let plan = admission::DecodePlan::inspect(&encoded_manifest, admission)?;
        let metadata_memory = admission.reserve_retained(plan.retained)?;
        let _decode_scratch = admission.reserve_scratch(plan.scratch)?;
        let manifest: ProjectionManifest = serde_json::from_slice(&encoded_manifest)?;
        admission.checkpoint()?;
        manifest.validate()?;
        if manifest.payload_bytes != manifest_offset {
            return Err(ProjectionError::CorruptArtifact(
                "manifest offset does not match payload length".to_string(),
            ));
        }

        // Validate the held file before mapping it when full verification is
        // requested. In lazy mode, footer+manifest were validated above and each
        // segment CRC32 is verified on its first demand read.
        #[cfg(feature = "storage-io")]
        let mut reference = if verify_full && capture_reference {
            Some(
                ObjectReferenceWriter::new(ObjectKind::CheckpointArtifact, 1, file_bytes)
                    .map_err(|error| ProjectionError::CorruptArtifact(error.to_string()))?,
            )
        } else {
            None
        };
        #[cfg(feature = "storage-io")]
        let mut artifact_checksum = (verify_full && capture_reference).then(Crc32cHasher::new);
        if verify_full {
            #[cfg(feature = "storage-io")]
            if let (Some(reference), Some(artifact_checksum)) =
                (reference.as_mut(), artifact_checksum.as_mut())
            {
                stream_verify::verify_admitted_observing(
                    &mut file,
                    &manifest,
                    admission,
                    &mut |bytes| {
                        reference.write_all(bytes)?;
                        artifact_checksum.update(bytes);
                        Ok(())
                    },
                )?;
            } else {
                stream_verify::verify_admitted(&mut file, &manifest, admission)?;
            }
            #[cfg(not(feature = "storage-io"))]
            stream_verify::verify_admitted(&mut file, &manifest, admission)?;
        }
        #[cfg(feature = "storage-io")]
        let object_reference = reference
            .map(|mut reference| {
                reference.write_all(&encoded_manifest)?;
                reference.write_all(&footer)?;
                reference
                    .finish()
                    .map_err(|error| ProjectionError::CorruptArtifact(error.to_string()))
            })
            .transpose()?;
        #[cfg(feature = "storage-io")]
        let artifact_checksum = artifact_checksum.map(|mut checksum| {
            checksum.update(&encoded_manifest);
            checksum.update(&footer);
            checksum.finish()
        });
        let verified_segments = if verify_full {
            None
        } else {
            Some(
                (0..manifest.segments.len())
                    .map(|_| AtomicBool::new(false))
                    .collect::<Vec<_>>()
                    .into(),
            )
        };

        #[cfg(test)]
        if let Some(callback) = BEFORE_PROJECTION_MAP.with(|slot| slot.replace(None)) {
            callback();
        }
        let mmap = {
            admission.checkpoint()?;
            let _io = admission.acquire_io()?;
            // SAFETY: the artifact is published via atomic rename and never mutated in
            // place after that point, so external truncation/mutation racing this map is
            // not part of HawDB's supported artifact lifecycle.
            #[cfg(feature = "storage-io")]
            let mapped = unsafe { file.map_read_only()? };
            // SAFETY: the artifact is published via atomic rename and never mutated in
            // place after that point, so external truncation/mutation racing this map is
            // not part of HawDB's supported artifact lifecycle.
            #[cfg(not(feature = "storage-io"))]
            let mapped = unsafe { Mmap::map(&file)? };
            if !verify_full {
                crate::advise_random_read_only(&mapped);
            }
            mapped
        };

        Ok(FileProjection {
            contents: SharedAllocation::new(ProjectionContents {
                path,
                manifest,
                #[cfg(feature = "storage-io")]
                object_reference,
                #[cfg(feature = "storage-io")]
                artifact_checksum,
                mmap,
                verified_segments,
                _path_memory: path_memory,
                _metadata_memory: metadata_memory,
            }),
        })
    }
}

impl<Memory> FileProjection<Memory> {
    /// Conservative retained capacity including the complete mapped file.
    pub fn retained_capacity_bytes(&self) -> usize {
        self.contents
            .manifest
            .retained_capacity_bytes()
            .saturating_add(self.contents.path.capacity())
            .saturating_add(self.contents.mmap.len())
            .saturating_add(std::mem::size_of::<ProjectionContents<Memory>>())
            .saturating_add(2 * std::mem::size_of::<usize>())
    }

    /// Producer reference computed during the existing complete validation pass.
    #[cfg(feature = "storage-io")]
    #[doc(hidden)]
    pub fn object_reference(&self) -> Option<ObjectReference> {
        self.contents.object_reference
    }

    /// Full artifact CRC32C computed during the same validation pass.
    #[cfg(feature = "storage-io")]
    #[doc(hidden)]
    pub fn artifact_checksum(&self) -> Option<u64> {
        self.contents.artifact_checksum
    }

    pub fn manifest(&self) -> &ProjectionManifest {
        &self.contents.manifest
    }

    pub fn path(&self) -> &Path {
        &self.contents.path
    }

    pub fn build_report(&self) -> ProjectionBuildReport {
        ProjectionBuildReport {
            document_count: self.contents.manifest.document_count,
            segment_count: self.contents.manifest.segments.len(),
            raw_vector_bytes: (self.contents.manifest.document_count as u64)
                .saturating_mul(self.contents.manifest.dimension as u64)
                .saturating_mul(std::mem::size_of::<f32>() as u64),
            projection_payload_bytes: self.contents.manifest.payload_bytes,
            configured_working_bytes: self.contents.manifest.configured_build_working_bytes,
            peak_working_bytes: self.contents.manifest.peak_build_working_bytes,
            requested_segment_rows: self.contents.manifest.requested_segment_rows,
            admitted_segment_rows: self.contents.manifest.admitted_segment_rows,
        }
    }

    /// Advises the OS to drop clean resident page-table entries for this
    /// immutable read-only artifact mapping (`MADV_DONTNEED` on Unix).
    ///
    /// Never applied to writable or private dirty mappings; `self.contents.mmap`
    /// is an immutable shared read-only `memmap2::Mmap`.
    pub fn release_pages(&self) {
        crate::release_read_only_mapped_pages(&self.contents.mmap);
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn mapped_range(&self) -> (usize, usize) {
        let ptr = self.contents.mmap.as_ptr() as usize;
        (ptr, ptr + self.contents.mmap.len())
    }

    /// Revalidates the mapped payload against the manifest and segment checksums.
    ///
    /// Normal searches trust the immutable artifact established by [`Self::open`]
    /// and avoid checksum work on the query hot path. Scrub and deep-verification
    /// callers can use this method to detect payload mutation after open.
    pub fn verify(&self) -> Result<()> {
        verify_projection_payload(&self.contents.mmap, &self.contents.manifest)?;
        if let Some(flags) = self.contents.verified_segments.as_deref() {
            for flag in flags {
                flag.store(true, Ordering::Release);
            }
        }
        Ok(())
    }

    /// Zero-copy view of a segment's payload backed by the projection's mmap.
    ///
    /// When opened eagerly, borrows directly with no checksum pass. When opened
    /// lazily, verifies this segment's CRC32 once on first read and caches it.
    pub(crate) fn read_segment(&self, index: usize) -> Result<SegmentBuffer<'_>> {
        let descriptor = self.contents.manifest.segments.get(index).ok_or_else(|| {
            ProjectionError::CorruptArtifact(format!("missing segment descriptor {index}"))
        })?;
        segment_buffer_checked(
            &self.contents.mmap,
            descriptor,
            self.contents
                .verified_segments
                .as_deref()
                .and_then(|flags| flags.get(index)),
        )
    }

    /// Reads the pre-quantized RaBitQ record for `id` (`None` if absent).
    pub fn read_raw_quantized_by_id(&self, id: u64) -> Result<Option<RawQuantizedVector<'_>>> {
        read_raw_quantized_by_id_checked(
            &self.contents.mmap,
            &self.contents.manifest,
            id,
            self.contents.verified_segments.as_deref(),
        )
    }
}

/// Borrowed pre-quantized RaBitQ calibration and packed code slice for one vector.
#[derive(Debug, Clone, Copy)]
pub struct RawQuantizedVector<'a> {
    pub id: u64,
    pub scale: f32,
    pub offset: f32,
    pub original_norm: f64,
    pub codes: &'a [u8],
}

/// Zero-copy RaBitQ view over an already-checksummed `SKRQBF01` slice embedded
/// inside a verified `HDANN003` artifact.
#[derive(Debug, Clone)]
pub struct EmbeddedRaBitQ<'a> {
    bytes: &'a [u8],
    manifest: ProjectionManifest,
    verified_segments: Option<&'a [AtomicBool]>,
}

impl<'a> EmbeddedRaBitQ<'a> {
    pub fn parse_and_verify(bytes: &'a [u8]) -> Result<Self> {
        let parsed = Self::parse_header_only(bytes, None)?;
        verify_projection_payload(bytes, &parsed.manifest)?;
        Ok(parsed)
    }

    /// Parse and validate only the footer, manifest CRC32, and layout offset.
    /// Segment payloads are CRC32-verified on first read via `verified_segments`.
    pub(crate) fn parse_header_only(
        bytes: &'a [u8],
        verified_segments: Option<&'a [AtomicBool]>,
    ) -> Result<Self> {
        let footer_len = FOOTER_BYTES as usize;
        if bytes.len() < footer_len {
            return Err(ProjectionError::CorruptArtifact(
                "truncated embedded RaBitQ payload".to_string(),
            ));
        }
        let footer = &bytes[bytes.len() - footer_len..];
        if let hawdb_core::VersionedMagic::Newer(found) =
            hawdb_core::parse_versioned_magic(b"SKRQBF", 2, &footer[12..], 1)
        {
            return Err(ProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::VECTOR_QUANTIZATION_FORMAT,
                    found,
                    1,
                ),
            ));
        }
        if &footer[12..] != FOOTER_MAGIC {
            return Err(ProjectionError::CorruptArtifact(
                "invalid embedded RaBitQ footer magic".to_string(),
            ));
        }
        let manifest_len = usize::try_from(u64::from_le_bytes(
            footer[..8].try_into().expect("manifest len bytes"),
        ))
        .map_err(|_| {
            ProjectionError::CorruptArtifact(
                "embedded RaBitQ manifest length exceeds address space".to_string(),
            )
        })?;
        let manifest_checksum =
            u32::from_le_bytes(footer[8..12].try_into().expect("checksum bytes"));
        let manifest_offset = bytes
            .len()
            .checked_sub(footer_len)
            .and_then(|end| end.checked_sub(manifest_len))
            .ok_or_else(|| {
                ProjectionError::CorruptArtifact(
                    "embedded RaBitQ manifest exceeds payload".to_string(),
                )
            })?;
        let encoded_manifest = &bytes[manifest_offset..bytes.len() - footer_len];
        if crc32fast::hash(encoded_manifest) != manifest_checksum {
            return Err(ProjectionError::CorruptArtifact(
                "embedded RaBitQ manifest checksum mismatch".to_string(),
            ));
        }
        let manifest: ProjectionManifest = serde_json::from_slice(encoded_manifest)?;
        manifest.validate()?;
        if manifest.payload_bytes != manifest_offset as u64 {
            return Err(ProjectionError::CorruptArtifact(
                "embedded RaBitQ manifest offset mismatch".to_string(),
            ));
        }
        Ok(Self {
            bytes,
            manifest,
            verified_segments,
        })
    }

    /// Parse only the footer and manifest from a byte-range reader callback so
    /// lazy `open()` never faults the mapped prefix into page cache.
    pub(crate) fn parse_manifest_at(
        len: usize,
        mut read_at: impl FnMut(u64, &mut [u8]) -> Result<()>,
    ) -> Result<ProjectionManifest> {
        let footer_len = FOOTER_BYTES as usize;
        if len < footer_len {
            return Err(ProjectionError::CorruptArtifact(
                "truncated embedded RaBitQ payload".to_string(),
            ));
        }
        let mut footer = [0u8; FOOTER_BYTES as usize];
        read_at((len - footer_len) as u64, &mut footer)?;
        if let hawdb_core::VersionedMagic::Newer(found) =
            hawdb_core::parse_versioned_magic(b"SKRQBF", 2, &footer[12..], 1)
        {
            return Err(ProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::VECTOR_QUANTIZATION_FORMAT,
                    found,
                    1,
                ),
            ));
        }
        if &footer[12..] != FOOTER_MAGIC {
            return Err(ProjectionError::CorruptArtifact(
                "invalid embedded RaBitQ footer magic".to_string(),
            ));
        }
        let manifest_len = usize::try_from(u64::from_le_bytes(
            footer[..8].try_into().expect("manifest len bytes"),
        ))
        .map_err(|_| {
            ProjectionError::CorruptArtifact(
                "embedded RaBitQ manifest length exceeds address space".to_string(),
            )
        })?;
        let manifest_checksum =
            u32::from_le_bytes(footer[8..12].try_into().expect("checksum bytes"));
        let manifest_offset = len
            .checked_sub(footer_len)
            .and_then(|end| end.checked_sub(manifest_len))
            .ok_or_else(|| {
                ProjectionError::CorruptArtifact(
                    "embedded RaBitQ manifest exceeds payload".to_string(),
                )
            })?;
        let mut encoded_manifest = vec![0u8; manifest_len];
        read_at(manifest_offset as u64, &mut encoded_manifest)?;
        if crc32fast::hash(&encoded_manifest) != manifest_checksum {
            return Err(ProjectionError::CorruptArtifact(
                "embedded RaBitQ manifest checksum mismatch".to_string(),
            ));
        }
        let manifest: ProjectionManifest = serde_json::from_slice(&encoded_manifest)?;
        manifest.validate()?;
        if manifest.payload_bytes != manifest_offset as u64 {
            return Err(ProjectionError::CorruptArtifact(
                "embedded RaBitQ manifest offset mismatch".to_string(),
            ));
        }
        Ok(manifest)
    }

    pub fn manifest(&self) -> &ProjectionManifest {
        &self.manifest
    }

    pub(crate) fn from_verified_parts(
        bytes: &'a [u8],
        manifest: ProjectionManifest,
        verified_segments: Option<&'a [AtomicBool]>,
    ) -> Self {
        Self {
            bytes,
            manifest,
            verified_segments,
        }
    }

    pub(crate) fn read_segment(&self, index: usize) -> Result<SegmentBuffer<'a>> {
        let descriptor = self.manifest.segments.get(index).ok_or_else(|| {
            ProjectionError::CorruptArtifact(format!("missing segment descriptor {index}"))
        })?;
        segment_buffer_checked(
            self.bytes,
            descriptor,
            self.verified_segments.and_then(|flags| flags.get(index)),
        )
    }

    pub fn read_raw_quantized_by_ordinal(&self, ordinal: usize) -> Result<RawQuantizedVector<'a>> {
        let bit_width = RaBitQBitWidth::from_bits(self.manifest.bit_width)?;
        let bytes_per_vector =
            crate::model::encoded_vector_bytes(self.manifest.dimension, bit_width);
        let mut remaining = ordinal;
        for (index, descriptor) in self.manifest.segments.iter().enumerate() {
            if remaining < descriptor.row_count {
                let buf = segment_buffer_checked(
                    self.bytes,
                    descriptor,
                    self.verified_segments.and_then(|flags| flags.get(index)),
                )?;
                let parts = buf.parts(self.manifest.dimension, bit_width, descriptor.row_count)?;
                let start = remaining * bytes_per_vector;
                return Ok(RawQuantizedVector {
                    id: parts.id(remaining),
                    scale: parts.reconstruction_scale(remaining),
                    offset: parts.reconstruction_offset(remaining),
                    original_norm: parts.original_norm(remaining),
                    codes: &parts.codes[start..start + bytes_per_vector],
                });
            }
            remaining -= descriptor.row_count;
        }
        Err(ProjectionError::CorruptArtifact(format!(
            "embedded RaBitQ ordinal {ordinal} out of bounds ({})",
            self.manifest.document_count
        )))
    }

    pub fn read_raw_quantized_by_id(&self, id: u64) -> Result<Option<RawQuantizedVector<'a>>> {
        read_raw_quantized_by_id_checked(self.bytes, &self.manifest, id, self.verified_segments)
    }
}

fn read_raw_quantized_by_id_checked<'a>(
    payload: &'a [u8],
    manifest: &ProjectionManifest,
    id: u64,
    verified_segments: Option<&[AtomicBool]>,
) -> Result<Option<RawQuantizedVector<'a>>> {
    if manifest.segments.is_empty() {
        return Ok(None);
    }
    let bit_width = RaBitQBitWidth::from_bits(manifest.bit_width)?;
    let bytes_per_vector = crate::model::encoded_vector_bytes(manifest.dimension, bit_width);
    // Binary search segments by first id, then binary search inside the matching segment.
    let mut low = 0usize;
    let mut high = manifest.segments.len();
    while low < high {
        let mid = low + (high - low) / 2;
        let descriptor = &manifest.segments[mid];
        let buf = segment_buffer_checked(
            payload,
            descriptor,
            verified_segments.and_then(|flags| flags.get(mid)),
        )?;
        let parts = buf.parts(manifest.dimension, bit_width, descriptor.row_count)?;
        let first = parts.id(0);
        let last = parts.id(descriptor.row_count - 1);
        if id < first {
            high = mid;
        } else if id > last {
            low = mid + 1;
        } else {
            let mut r_low = 0usize;
            let mut r_high = descriptor.row_count;
            while r_low < r_high {
                let r_mid = r_low + (r_high - r_low) / 2;
                match parts.id(r_mid).cmp(&id) {
                    std::cmp::Ordering::Less => r_low = r_mid + 1,
                    std::cmp::Ordering::Greater => r_high = r_mid,
                    std::cmp::Ordering::Equal => {
                        let start = r_mid * bytes_per_vector;
                        return Ok(Some(RawQuantizedVector {
                            id,
                            scale: parts.reconstruction_scale(r_mid),
                            offset: parts.reconstruction_offset(r_mid),
                            original_norm: parts.original_norm(r_mid),
                            codes: &parts.codes[start..start + bytes_per_vector],
                        }));
                    }
                }
            }
            return Ok(None);
        }
    }
    Ok(None)
}

pub(crate) fn verify_projection_payload(
    payload: &[u8],
    manifest: &ProjectionManifest,
) -> Result<()> {
    let mut previous_id = None;
    let mut payload_hasher = Hasher::new();
    for descriptor in &manifest.segments {
        let buffer = verified_segment_buffer(payload, descriptor)?;
        payload_hasher.update(buffer.bytes);
        let parts = buffer.parts(
            manifest.dimension,
            RaBitQBitWidth::from_bits(manifest.bit_width)?,
            descriptor.row_count,
        )?;
        for row in 0..descriptor.row_count {
            let id = parts.id(row);
            if let Some(previous) = previous_id
                && id <= previous
            {
                return Err(ProjectionError::CorruptArtifact(format!(
                    "ids are not strictly increasing at {id} after {previous}"
                )));
            }
            previous_id = Some(id);
            let scale = parts.reconstruction_scale(row);
            if !scale.is_finite() || scale < 0.0 {
                return Err(ProjectionError::CorruptArtifact(format!(
                    "invalid RaBitQ reconstruction scale in segment {} row {row}",
                    descriptor.index
                )));
            }
            if !parts.reconstruction_offset(row).is_finite() {
                return Err(ProjectionError::CorruptArtifact(format!(
                    "invalid RaBitQ reconstruction offset in segment {} row {row}",
                    descriptor.index
                )));
            }
            let norm = parts.original_norm(row);
            if !norm.is_finite() || norm < 0.0 {
                return Err(ProjectionError::CorruptArtifact(format!(
                    "invalid RaBitQ original norm in segment {} row {row}",
                    descriptor.index
                )));
            }
        }
    }
    if payload_hasher.finalize() != manifest.payload_checksum {
        return Err(ProjectionError::CorruptArtifact(
            "payload checksum mismatch".to_string(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct SegmentBuffer<'a> {
    pub bytes: &'a [u8],
}

impl<'a> SegmentBuffer<'a> {
    pub fn parts(
        &self,
        dimension: usize,
        bit_width: RaBitQBitWidth,
        rows: usize,
    ) -> Result<SegmentParts<'a>> {
        let ids_end = ids_bytes(rows);
        let scales_end = ids_end.saturating_add(reconstruction_factor_bytes(rows));
        let offsets_end = scales_end.saturating_add(reconstruction_factor_bytes(rows));
        let norms_end = offsets_end.saturating_add(rows.saturating_mul(std::mem::size_of::<f64>()));
        if norms_end > self.bytes.len() {
            return Err(ProjectionError::CorruptArtifact(
                "segment header arrays exceed payload".to_string(),
            ));
        }
        let codes = &self.bytes[norms_end..];
        let expected_codes =
            rows.saturating_mul(crate::model::encoded_vector_bytes(dimension, bit_width));
        if codes.len() != expected_codes {
            return Err(ProjectionError::CorruptArtifact(format!(
                "segment codes have {} bytes, expected {expected_codes}",
                codes.len()
            )));
        }
        Ok(SegmentParts {
            ids: &self.bytes[..ids_end],
            reconstruction_scales: &self.bytes[ids_end..scales_end],
            reconstruction_offsets: &self.bytes[scales_end..offsets_end],
            original_norms: &self.bytes[offsets_end..norms_end],
            codes,
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct SegmentParts<'a> {
    pub ids: &'a [u8],
    pub reconstruction_scales: &'a [u8],
    pub reconstruction_offsets: &'a [u8],
    pub original_norms: &'a [u8],
    pub codes: &'a [u8],
}

impl SegmentParts<'_> {
    pub fn id(self, row: usize) -> u64 {
        let offset = row * std::mem::size_of::<u64>();
        u64::from_le_bytes(
            self.ids[offset..offset + std::mem::size_of::<u64>()]
                .try_into()
                .expect("validated id slice"),
        )
    }

    pub fn reconstruction_scale(self, row: usize) -> f32 {
        let offset = row * std::mem::size_of::<f32>();
        f32::from_bits(u32::from_le_bytes(
            self.reconstruction_scales[offset..offset + std::mem::size_of::<f32>()]
                .try_into()
                .expect("validated scale slice"),
        ))
    }

    pub fn original_norm(self, row: usize) -> f64 {
        let offset = row * std::mem::size_of::<f64>();
        f64::from_le_bytes(
            self.original_norms[offset..offset + std::mem::size_of::<f64>()]
                .try_into()
                .expect("validated norm slice"),
        )
    }

    pub fn reconstruction_offset(self, row: usize) -> f32 {
        let offset = row * std::mem::size_of::<f32>();
        f32::from_bits(u32::from_le_bytes(
            self.reconstruction_offsets[offset..offset + std::mem::size_of::<f32>()]
                .try_into()
                .expect("validated offset slice"),
        ))
    }
}

fn write_payload(
    writer: &mut impl Write,
    bytes: &[u8],
    segment_hasher: &mut Hasher,
    payload_hasher: &mut Hasher,
) -> Result<()> {
    writer.write_all(bytes)?;
    segment_hasher.update(bytes);
    payload_hasher.update(bytes);
    Ok(())
}

fn write_packed_u64s(
    writer: &mut impl Write,
    values: &[u64],
    scratch: &mut [u8; SEGMENT_PACK_CHUNK_BYTES],
    segment_hasher: &mut Hasher,
    payload_hasher: &mut Hasher,
) -> Result<()> {
    let per_chunk = scratch.len() / std::mem::size_of::<u64>();
    for slice in values.chunks(per_chunk) {
        let mut cursor = 0;
        for &value in slice {
            scratch[cursor..cursor + 8].copy_from_slice(&value.to_le_bytes());
            cursor += 8;
        }
        write_payload(writer, &scratch[..cursor], segment_hasher, payload_hasher)?;
    }
    Ok(())
}

fn write_packed_f32s(
    writer: &mut impl Write,
    values: &[f32],
    scratch: &mut [u8; SEGMENT_PACK_CHUNK_BYTES],
    segment_hasher: &mut Hasher,
    payload_hasher: &mut Hasher,
) -> Result<()> {
    let per_chunk = scratch.len() / std::mem::size_of::<f32>();
    for slice in values.chunks(per_chunk) {
        let mut cursor = 0;
        for &value in slice {
            scratch[cursor..cursor + 4].copy_from_slice(&value.to_bits().to_le_bytes());
            cursor += 4;
        }
        write_payload(writer, &scratch[..cursor], segment_hasher, payload_hasher)?;
    }
    Ok(())
}

fn write_packed_f64s(
    writer: &mut impl Write,
    values: &[f64],
    scratch: &mut [u8; SEGMENT_PACK_CHUNK_BYTES],
    segment_hasher: &mut Hasher,
    payload_hasher: &mut Hasher,
) -> Result<()> {
    let per_chunk = scratch.len() / std::mem::size_of::<f64>();
    for slice in values.chunks(per_chunk) {
        let mut cursor = 0;
        for &value in slice {
            scratch[cursor..cursor + 8].copy_from_slice(&value.to_le_bytes());
            cursor += 8;
        }
        write_payload(writer, &scratch[..cursor], segment_hasher, payload_hasher)?;
    }
    Ok(())
}

fn segment_buffer<'a>(
    payload: &'a [u8],
    descriptor: &SegmentDescriptor,
) -> Result<SegmentBuffer<'a>> {
    let offset = usize::try_from(descriptor.payload_offset).map_err(|_| {
        ProjectionError::CorruptArtifact(format!(
            "segment {} payload offset exceeds address space",
            descriptor.index
        ))
    })?;
    let payload_len = usize::try_from(descriptor.payload_bytes).map_err(|_| {
        ProjectionError::CorruptArtifact(format!(
            "segment {} payload exceeds address space",
            descriptor.index
        ))
    })?;
    let end = offset.checked_add(payload_len).ok_or_else(|| {
        ProjectionError::CorruptArtifact(format!(
            "segment {} payload range overflows",
            descriptor.index
        ))
    })?;
    let bytes = payload.get(offset..end).ok_or_else(|| {
        ProjectionError::CorruptArtifact(format!(
            "segment {} payload range exceeds mapped artifact",
            descriptor.index
        ))
    })?;
    Ok(SegmentBuffer { bytes })
}

fn segment_buffer_checked<'a>(
    payload: &'a [u8],
    descriptor: &SegmentDescriptor,
    verified_flag: Option<&AtomicBool>,
) -> Result<SegmentBuffer<'a>> {
    if let Some(flag) = verified_flag
        && !flag.load(Ordering::Acquire)
    {
        let buffer = verified_segment_buffer(payload, descriptor)?;
        flag.store(true, Ordering::Release);
        return Ok(buffer);
    }
    segment_buffer(payload, descriptor)
}

fn verified_segment_buffer<'a>(
    payload: &'a [u8],
    descriptor: &SegmentDescriptor,
) -> Result<SegmentBuffer<'a>> {
    let buffer = segment_buffer(payload, descriptor)?;
    if segment_checksum(buffer.bytes) != descriptor.payload_checksum {
        return Err(ProjectionError::CorruptArtifact(format!(
            "segment {} checksum mismatch",
            descriptor.index
        )));
    }
    Ok(buffer)
}

fn segment_checksum(bytes: &[u8]) -> u32 {
    #[cfg(test)]
    SEGMENT_CHECKSUM_CALLS.with(|calls| calls.set(calls.get().saturating_add(1)));
    crc32fast::hash(bytes)
}

#[cfg(test)]
fn reset_segment_checksum_calls() {
    SEGMENT_CHECKSUM_CALLS.with(|calls| calls.set(0));
}

#[cfg(test)]
fn segment_checksum_calls() -> usize {
    SEGMENT_CHECKSUM_CALLS.with(std::cell::Cell::get)
}

fn temporary_path(target: &Path) -> PathBuf {
    let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    target.with_extension(format!("tmp.{}.{}", std::process::id(), sequence))
}

#[cfg(unix)]
fn sync_parent(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn sync_parent(_path: &Path) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ProjectionIdentity, DEFAULT_BUILD_MEMORY_BYTES};
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn generation_artifact_round_trips_and_validates_checksums() {
        let root = unique_test_dir("roundtrip");
        fs::create_dir_all(&root).unwrap();
        let artifact = root.join("search_rabitq.1.hawdb");
        let config = ProjectionBuildConfig::new(8, ProjectionIdentity::new(1))
            .with_bit_width(RaBitQBitWidth::One)
            .with_segment_rows(2);
        let mut writer = ProjectionWriter::create(&artifact, config).unwrap();
        writer
            .push(10, &[1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
            .unwrap();
        writer
            .push(20, &[0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
            .unwrap();
        writer
            .push(30, &[0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0])
            .unwrap();
        let projection = writer.finish().unwrap();

        assert_eq!(projection.manifest().document_count, 3);
        assert_eq!(projection.manifest().segments.len(), 2);
        let build_report = projection.build_report();
        assert_eq!(
            build_report.configured_working_bytes,
            DEFAULT_BUILD_MEMORY_BYTES
        );
        assert!(build_report.peak_working_bytes > 0);
        assert!(build_report.peak_working_bytes <= build_report.configured_working_bytes);
        assert_eq!(build_report.raw_vector_bytes, 3 * 8 * 4);
        let first = projection.read_segment(0).unwrap();
        let first = first.parts(8, RaBitQBitWidth::One, 2).unwrap();
        assert_eq!([first.id(0), first.id(1)], [10, 20]);
        let second = projection.read_segment(1).unwrap();
        let second = second.parts(8, RaBitQBitWidth::One, 1).unwrap();
        assert_eq!(second.id(0), 30);
        FileProjection::open(&artifact).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn corrupted_segment_fails_closed() {
        let root = unique_test_dir("corruption");
        fs::create_dir_all(&root).unwrap();
        let artifact = root.join("search_rabitq.1.hawdb");
        let config = ProjectionBuildConfig::new(8, ProjectionIdentity::new(1));
        let mut writer = ProjectionWriter::create(&artifact, config).unwrap();
        writer.push(10, &[1.0; 8]).unwrap();
        writer.finish().unwrap();

        let mut file = OpenOptions::new().write(true).open(&artifact).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_all().unwrap();
        let error = FileProjection::open(&artifact).unwrap_err();
        assert!(matches!(error, ProjectionError::CorruptArtifact(_)));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cloned_file_projection_shares_manifest_and_path_ownership() {
        let root = unique_test_dir("shared-projection-metadata");
        fs::create_dir_all(&root).unwrap();
        let artifact = root.join("search_rabitq.1.hawdb");
        let mut writer = ProjectionWriter::create(
            &artifact,
            ProjectionBuildConfig::new(8, ProjectionIdentity::new(1)),
        )
        .unwrap();
        writer.push(10, &[1.0; 8]).unwrap();
        let original = writer.finish().unwrap();
        let cloned = original.clone();
        assert!(std::ptr::eq(original.manifest(), cloned.manifest()));
        assert!(std::ptr::eq(original.path(), cloned.path()));
        drop(original);
        assert_eq!(cloned.manifest().document_count, 1);
        assert_eq!(
            cloned
                .read_segment(0)
                .unwrap()
                .parts(8, RaBitQBitWidth::Four, 1)
                .unwrap()
                .id(0),
            10
        );
        drop(cloned);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    #[cfg(feature = "storage-io")]
    fn streamed_validation_returns_the_complete_producer_reference() {
        let root = unique_test_dir("streamed-producer-reference");
        fs::create_dir_all(&root).unwrap();
        let artifact = root.join("search_rabitq.1.hawdb");
        let mut writer = ProjectionWriter::create(
            &artifact,
            ProjectionBuildConfig::new(8, ProjectionIdentity::new(1)).with_segment_rows(2),
        )
        .unwrap();
        for id in [10, 20, 30] {
            writer.push(id, &[id as f32; 8]).unwrap();
        }
        let published = writer.finish().unwrap();
        let expected = ObjectReference::for_bytes(
            ObjectKind::CheckpointArtifact,
            1,
            &fs::read(&artifact).unwrap(),
        );
        assert_eq!(published.object_reference(), Some(expected));
        assert_eq!(
            published.artifact_checksum(),
            Some(hawdb_integrity::checksum_u64(&fs::read(&artifact).unwrap()))
        );
        assert!(FileProjection::open(&artifact)
            .unwrap()
            .object_reference()
            .is_none());
        let reopened =
            FileProjection::open_file_with_reference(File::open(&artifact).unwrap(), &artifact)
                .unwrap();
        assert_eq!(reopened.object_reference(), Some(expected));
        assert_eq!(reopened.artifact_checksum(), published.artifact_checksum());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn corrupt_payload_is_rejected_before_mapping() {
        let root = unique_test_dir("reject-before-map");
        fs::create_dir_all(&root).unwrap();
        let artifact = root.join("search_rabitq.1.hawdb");
        let mut writer = ProjectionWriter::create(
            &artifact,
            ProjectionBuildConfig::new(8, ProjectionIdentity::new(1)),
        )
        .unwrap();
        writer.push(10, &[1.0; 8]).unwrap();
        writer.finish().unwrap();
        let mut file = OpenOptions::new().write(true).open(&artifact).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_all().unwrap();
        let mapped = std::rc::Rc::new(std::cell::Cell::new(false));
        let observed = mapped.clone();
        BEFORE_PROJECTION_MAP.with(|slot| {
            slot.replace(Some(Box::new(move || observed.set(true))));
        });
        let result = FileProjection::open(&artifact);
        BEFORE_PROJECTION_MAP.with(|slot| slot.replace(None));
        let corrupt = matches!(&result, Err(ProjectionError::CorruptArtifact(_)));
        drop(result);
        drop(file);
        fs::remove_dir_all(root).unwrap();
        assert!(corrupt);
        assert!(
            !mapped.get(),
            "corrupt payload reached mmap before validation"
        );
    }

    #[test]
    fn streamed_payload_verification_matches_mapped_corruption_oracle() {
        for bit_width in [RaBitQBitWidth::One, RaBitQBitWidth::Four] {
            let root = unique_test_dir("streamed-verification-oracle");
            fs::create_dir_all(&root).unwrap();
            let artifact = root.join("search_rabitq.1.hawdb");
            let mut writer = ProjectionWriter::create(
                &artifact,
                ProjectionBuildConfig::new(8, ProjectionIdentity::new(1))
                    .with_bit_width(bit_width)
                    .with_segment_rows(3),
            )
            .unwrap();
            for id in [10, 20, 30, 40, 50, 60] {
                writer.push(id, &[1.0; 8]).unwrap();
            }
            let projection = writer.finish().unwrap();
            let original_manifest = projection.manifest().clone();
            assert_eq!(original_manifest.segments.len(), 2);
            drop(projection);
            let mut original = fs::read(&artifact).unwrap();
            original.truncate(original_manifest.payload_bytes as usize);
            for case in [
                "valid",
                "duplicate",
                "cross-segment",
                "negative-scale",
                "nan-scale",
                "infinite-offset",
                "negative-norm",
                "nan-norm",
                "infinite-norm",
                "field-order-offset-before-norm",
                "row-order-norm-first",
                "row-order-scale-first",
                "row-order-offset-first",
                "field-order-id-first",
                "bad-segment-checksum",
                "bad-total-checksum",
                "bad-header-and-checksum",
                "negative-zero-scale",
            ] {
                let mut bytes = original.clone();
                let mut manifest = original_manifest.clone();
                let second = manifest.segments[1].payload_offset as usize;
                match case {
                    "duplicate" => bytes[8..16].copy_from_slice(&10_u64.to_le_bytes()),
                    "cross-segment" => {
                        bytes[second..second + 8].copy_from_slice(&30_u64.to_le_bytes())
                    }
                    "negative-scale" => bytes[24..28].copy_from_slice(&(-1_f32).to_le_bytes()),
                    "nan-scale" | "bad-header-and-checksum" => {
                        bytes[24..28].copy_from_slice(&f32::NAN.to_le_bytes())
                    }
                    "infinite-offset" => {
                        bytes[36..40].copy_from_slice(&f32::INFINITY.to_le_bytes())
                    }
                    "negative-norm" => bytes[48..56].copy_from_slice(&(-1_f64).to_le_bytes()),
                    "nan-norm" => bytes[48..56].copy_from_slice(&f64::NAN.to_le_bytes()),
                    "infinite-norm" => bytes[48..56].copy_from_slice(&f64::INFINITY.to_le_bytes()),
                    "field-order-offset-before-norm" => {
                        bytes[36..40].copy_from_slice(&f32::INFINITY.to_le_bytes());
                        bytes[48..56].copy_from_slice(&f64::NAN.to_le_bytes());
                    }
                    "row-order-norm-first" => {
                        bytes[40..44].copy_from_slice(&f32::INFINITY.to_le_bytes());
                        bytes[48..56].copy_from_slice(&f64::NAN.to_le_bytes());
                    }
                    "row-order-scale-first" => {
                        bytes[8..16].copy_from_slice(&10_u64.to_le_bytes());
                        bytes[24..28].copy_from_slice(&f32::NAN.to_le_bytes());
                    }
                    "row-order-offset-first" => {
                        bytes[28..32].copy_from_slice(&f32::NAN.to_le_bytes());
                        bytes[36..40].copy_from_slice(&f32::INFINITY.to_le_bytes());
                    }
                    "field-order-id-first" => {
                        bytes[second..second + 8].copy_from_slice(&30_u64.to_le_bytes());
                        bytes[second + 24..second + 28].copy_from_slice(&f32::NAN.to_le_bytes());
                    }
                    "negative-zero-scale" => bytes[24..28].copy_from_slice(&(-0_f32).to_le_bytes()),
                    "valid" | "bad-segment-checksum" | "bad-total-checksum" => {}
                    _ => unreachable!(),
                }
                if case != "bad-header-and-checksum" {
                    for segment in &mut manifest.segments {
                        let start = segment.payload_offset as usize;
                        let end = start + segment.payload_bytes as usize;
                        segment.payload_checksum = crc32fast::hash(&bytes[start..end]);
                    }
                    manifest.payload_checksum = crc32fast::hash(&bytes);
                }
                if case == "bad-segment-checksum" {
                    manifest.segments[0].payload_checksum ^= 1;
                } else if case == "bad-total-checksum" {
                    manifest.payload_checksum ^= 1;
                }
                manifest.validate().unwrap();
                let mut mapped = memmap2::MmapMut::map_anon(bytes.len()).unwrap();
                mapped.copy_from_slice(&bytes);
                let mapped = mapped.make_read_only().unwrap();
                let expected =
                    verify_projection_payload(&mapped, &manifest).map_err(|e| e.to_string());
                let actual = stream_verify::verify(&mut std::io::Cursor::new(&bytes), &manifest)
                    .map_err(|e| e.to_string());
                assert_eq!(actual, expected, "{bit_width:?} {case}");
                if matches!(case, "valid" | "negative-zero-scale") {
                    assert!(actual.is_ok());
                } else {
                    assert!(
                        actual.is_err(),
                        "the oracle must exercise rejection: {case}"
                    );
                }
            }
            fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn streamed_payload_verification_bounds_reads_and_handles_short_reads() {
        struct ShortReader<'a> {
            cursor: std::io::Cursor<&'a [u8]>,
            max_request: usize,
            seeks: usize,
        }
        impl Read for ShortReader<'_> {
            fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
                self.max_request = self.max_request.max(bytes.len());
                assert!(bytes.len() <= stream_verify::BUFFER_BYTES);
                let length = bytes.len().min(3);
                self.cursor.read(&mut bytes[..length])
            }
        }
        impl Seek for ShortReader<'_> {
            fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
                self.seeks += 1;
                self.cursor.seek(position)
            }
        }
        let root = unique_test_dir("streamed-bounded-reads");
        fs::create_dir_all(&root).unwrap();
        let artifact = root.join("search_rabitq.1.hawdb");
        let mut writer = ProjectionWriter::create(
            &artifact,
            ProjectionBuildConfig::new(8, ProjectionIdentity::new(1)).with_segment_rows(2200),
        )
        .unwrap();
        for id in 1..=2200 {
            writer.push(id, &[1.0; 8]).unwrap();
        }
        let projection = writer.finish().unwrap();
        let bytes = fs::read(&artifact).unwrap();
        let mut reader = ShortReader {
            cursor: std::io::Cursor::new(&bytes),
            max_request: 0,
            seeks: 0,
        };
        stream_verify::verify(&mut reader, projection.manifest()).unwrap();
        assert_eq!(reader.max_request, stream_verify::BUFFER_BYTES);
        assert_eq!(reader.seeks, 1);
        assert_eq!(
            reader.cursor.position(),
            projection.manifest().payload_bytes
        );
        assert!(reader.cursor.position() < bytes.len() as u64);
        drop(projection);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn repeated_segment_reads_skip_crc_but_explicit_verify_detects_mutation() {
        let root = unique_test_dir("steady-state-checksum");
        fs::create_dir_all(&root).unwrap();
        let artifact = root.join("search_rabitq.1.hawdb");
        let config = ProjectionBuildConfig::new(8, ProjectionIdentity::new(1));
        let mut writer = ProjectionWriter::create(&artifact, config).unwrap();
        writer.push(10, &[1.0; 8]).unwrap();
        let projection = writer.finish().unwrap();

        reset_segment_checksum_calls();
        projection.read_segment(0).unwrap();
        projection.read_segment(0).unwrap();
        assert_eq!(segment_checksum_calls(), 0);

        let descriptor = &projection.manifest().segments[0];
        let original = projection.read_segment(0).unwrap().bytes[0];
        let mut file = OpenOptions::new().write(true).open(&artifact).unwrap();
        file.seek(SeekFrom::Start(descriptor.payload_offset))
            .unwrap();
        file.write_all(&[original ^ 0xff]).unwrap();
        file.sync_all().unwrap();

        let error = projection.verify().unwrap_err();
        assert!(matches!(error, ProjectionError::CorruptArtifact(_)));
        assert_eq!(segment_checksum_calls(), 1);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn one_bit_generation_uses_one_bit_code_payloads() {
        let root = unique_test_dir("one-bit");
        fs::create_dir_all(&root).unwrap();
        let artifact = root.join("search_rabitq.1.hawdb");
        let config = ProjectionBuildConfig::new(9, ProjectionIdentity::new(1))
            .with_bit_width(RaBitQBitWidth::One)
            .with_segment_rows(2);
        let mut writer = ProjectionWriter::create(&artifact, config).unwrap();
        writer.push(10, &[1.0; 9]).unwrap();
        writer.push(20, &[-1.0; 9]).unwrap();
        writer.push(30, &[0.5; 9]).unwrap();
        let projection = writer.finish().unwrap();

        assert_eq!(projection.manifest().bit_width, 1);
        assert_eq!(
            projection.manifest().quantizer,
            "rabitq_sign_then_refinement_scalar_1bit_v1"
        );
        assert_eq!(
            projection.manifest().segments[0].payload_bytes,
            2 * (8 + 8 + 8 + 2)
        );
        let first = projection.read_segment(0).unwrap();
        let first = first.parts(9, RaBitQBitWidth::One, 2).unwrap();
        assert_eq!([first.id(0), first.id(1)], [10, 20]);
        FileProjection::open(&artifact).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn lazy_open_defers_segment_crc_until_first_read_and_fails_closed() {
        let root = unique_test_dir("lazy-segment-crc");
        fs::create_dir_all(&root).unwrap();
        let artifact = root.join("search_rabitq.lazy.hawdb");
        let mut config = ProjectionBuildConfig::new(8, ProjectionIdentity::new(1));
        config.segment_rows = 1;
        let mut writer = ProjectionWriter::create(&artifact, config).unwrap();
        writer.push(10, &[1.0; 8]).unwrap();
        writer.push(20, &[-1.0; 8]).unwrap();
        let strict_ok = writer.finish().unwrap();
        assert_eq!(strict_ok.manifest().segments.len(), 2);
        let seg1_offset = strict_ok.manifest().segments[1].payload_offset;
        drop(strict_ok);

        // Corrupt a byte in segment 1 while leaving segment 0 and the footer/manifest intact.
        let mut file = OpenOptions::new().write(true).open(&artifact).unwrap();
        file.seek(SeekFrom::Start(seg1_offset)).unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_all().unwrap();
        drop(file);

        // Strict open still rejects at open time.
        assert!(matches!(
            FileProjection::open(&artifact),
            Err(ProjectionError::CorruptArtifact(_))
        ));

        // Lazy open succeeds, untouched segment 0 reads cleanly, and reading
        // corrupt segment 1 (or calling verify()) fails closed.
        let lazy = FileProjection::open_lazy_file(File::open(&artifact).unwrap(), &artifact)
            .expect("lazy open should validate footer and manifest only");
        assert!(lazy.read_segment(0).is_ok());
        let err = lazy.read_segment(1).unwrap_err();
        assert!(
            err.to_string().contains("segment 1 checksum mismatch"),
            "unexpected error: {err}"
        );
        assert!(lazy.verify().is_err());
        drop(lazy);
        fs::remove_dir_all(root).unwrap();
    }

    pub(super) fn unique_test_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "hawdb_vector_projection_{name}_{}_{nanos}",
            std::process::id()
        ))
    }
}

#[cfg(all(test, feature = "storage-io"))]
mod descriptor_tests;

#[cfg(test)]
mod version_tests {
    use super::*;

    #[test]
    fn newer_quantization_footer_magic_returns_typed_unsupported_format() {
        let mut payload = [0u8; FOOTER_BYTES as usize];
        payload[12..].copy_from_slice(b"SKRQBF02");
        let error =
            EmbeddedRaBitQ::parse_header_only(&payload, None).expect_err("SKRQBF02 must refuse");
        assert!(matches!(
            error,
            ProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::VECTOR_QUANTIZATION_FORMAT,
                    found: 2,
                    supported: 1,
                }
            )
        ));
    }
}
