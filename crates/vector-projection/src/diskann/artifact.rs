// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Fixed-width, immutable vector/link records. The enclosing Consumer owns
//! file custody, durability, publication and the authoritative source binding.

use super::*;
use crate::ProjectionReadAdmission;
use crc32fast::Hasher;
#[cfg(feature = "storage-io")]
use hawdb_storage::file_io::File;
use memmap2::Mmap;
#[cfg(not(feature = "storage-io"))]
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};

const MAGIC: &[u8; 8] = b"HDANN002";
const MAGIC_V3: &[u8; 8] = b"HDANN003";
const HEADER_BYTES: usize = 144;
const HEADER_BYTES_V3: usize = 160;
const FOOTER_BYTES: usize = 12;
const VERIFY_BYTES: usize = 16 << 10;
const WRITE_BUFFER_BYTES: usize = 64 << 10;
const RECORD_PREFIX_BYTES: usize = 24;
const GRAPH_PREFIX_BYTES_V3: usize = 20;
const F16_STACK_DIM: usize = 256;
const F16_STACK_BYTE_SCRATCH: usize = F16_STACK_DIM * 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DiskAnnScalarType {
    #[default]
    Float32,
    Float16,
}

#[cfg(feature = "storage-io")]
fn map_prefix_read_only(input: &File, len: usize) -> Result<Mmap> {
    // SAFETY: caller validated layout, checksums, and immutable source handle custody.
    unsafe { input.map_read_only_len(len) }.map_err(Into::into)
}

#[cfg(not(feature = "storage-io"))]
fn map_prefix_read_only(input: &File, len: usize) -> Result<Mmap> {
    // SAFETY: caller validated layout, checksums, and immutable source handle custody.
    unsafe { memmap2::MmapOptions::new().len(len).map(input) }.map_err(Into::into)
}

#[cfg(feature = "storage-io")]
fn read_exact_at_file(input: &File, buf: &mut [u8], offset: u64) -> Result<()> {
    input.read_exact_at(buf, offset).map_err(Into::into)
}

#[cfg(all(not(feature = "storage-io"), unix))]
fn read_exact_at_file(input: &File, buf: &mut [u8], offset: u64) -> Result<()> {
    use std::os::unix::fs::FileExt;
    input.read_exact_at(buf, offset).map_err(Into::into)
}

#[cfg(all(not(feature = "storage-io"), windows))]
fn read_exact_at_file(input: &File, mut buf: &mut [u8], mut offset: u64) -> Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let read = input.seek_read(buf, offset)?;
        if read == 0 {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
        }
        buf = &mut buf[read..];
        offset = offset.saturating_add(read as u64);
    }
    Ok(())
}

struct ChecksummedBufWriter<'a, W: Write> {
    output: &'a mut W,
    buffer: Vec<u8>,
    checksum: Hasher,
}

impl<'a, W: Write> ChecksummedBufWriter<'a, W> {
    fn new(output: &'a mut W) -> Self {
        Self {
            output,
            buffer: Vec::with_capacity(WRITE_BUFFER_BYTES),
            checksum: Hasher::new(),
        }
    }

    fn flush_buffer(&mut self) -> Result<()> {
        if !self.buffer.is_empty() {
            self.output.write_all(&self.buffer)?;
            self.checksum.update(&self.buffer);
            self.buffer.clear();
        }
        Ok(())
    }

    fn write_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.len() >= self.buffer.capacity() {
            self.flush_buffer()?;
            self.output.write_all(bytes)?;
            self.checksum.update(bytes);
            return Ok(());
        }
        if self.buffer.len() + bytes.len() > self.buffer.capacity() {
            self.flush_buffer()?;
        }
        self.buffer.extend_from_slice(bytes);
        Ok(())
    }

    fn write_u32_max_padding(
        &mut self,
        mut count: usize,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        let mut written = 0usize;
        while count != 0 {
            if written.is_multiple_of(4096) {
                checkpoint(task)?;
            }
            let free_slots = (self.buffer.capacity() - self.buffer.len()) / 4;
            if free_slots == 0 {
                self.flush_buffer()?;
                continue;
            }
            let batch = count.min(free_slots).min(4096);
            self.buffer.resize(self.buffer.len() + batch * 4, 0xff);
            count -= batch;
            written += batch;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<u32> {
        self.flush_buffer()?;
        Ok(self.checksum.finalize())
    }
}

#[cfg(test)]
mod tests;

/// Artifact-local identity; matching it is necessary, never sufficient serving
/// authority. The Consumer must independently validate canonical source custody.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskAnnArtifactIdentity {
    pub source_digest: [u8; 32],
    /// Caller-defined immutable namespace, such as an embedding model/version.
    pub binding_digest: [u8; 32],
    pub source_epoch: u64,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DiskAnnArtifactMetadata {
    pub identity: DiskAnnArtifactIdentity,
    pub dimension: usize,
    pub metric: VectorDistance,
    pub scalar_type: DiskAnnScalarType,
    pub node_count: usize,
    pub max_degree: usize,
    pub build_beam: usize,
    pub alpha: f64,
    pub lsg: Option<LsgBuildConfig>,
    pub entry_point: Option<u32>,
    pub rabitq_bytes: u64,
}

/// Shared, read-only mapped source handle for an already-verified `HDANN002` or
/// `HDANN003` artifact. Cloning only increments the mapping reference count so
/// incremental compaction and concurrent readers share the mapped prefix zero-copy.
#[derive(Debug, Clone)]
pub struct DiskAnnBaseSource {
    contents: std::sync::Arc<Mmap>,
    file: Option<std::sync::Arc<File>>,
    rabitq_manifest: Option<crate::ProjectionManifest>,
    /// Per-segment lazy CRC32 verification flags for embedded `SKRQBF01`.
    /// `None` means the complete artifact was verified eagerly at open time.
    rabitq_verified_segments: Option<std::sync::Arc<[std::sync::atomic::AtomicBool]>>,
    artifact_bytes: u64,
    metadata: DiskAnnArtifactMetadata,
}

impl DiskAnnBaseSource {
    pub fn metadata(&self) -> &DiskAnnArtifactMetadata {
        &self.metadata
    }

    pub fn len(&self) -> usize {
        self.metadata.node_count
    }

    pub fn is_empty(&self) -> bool {
        self.metadata.node_count == 0
    }

    pub fn coarse_rabitq(&self) -> Result<Option<crate::EmbeddedRaBitQ<'_>>> {
        let Some(manifest) = self.rabitq_manifest.as_ref() else {
            return Ok(None);
        };
        let rabitq_start = self.metadata.rabitq_section_offset()?;
        let rabitq_end = self.metadata.vector_section_offset()?;
        let slice = self
            .contents
            .get(rabitq_start..rabitq_end)
            .ok_or_else(|| corrupt("embedded RaBitQ section exceeds mapped prefix"))?;
        Ok(Some(crate::EmbeddedRaBitQ::from_verified_parts(
            slice,
            manifest.clone(),
            self.rabitq_verified_segments.as_deref(),
        )))
    }

    pub(super) fn record(&self, ordinal: u32) -> Result<&[u8]> {
        if ordinal as usize >= self.metadata.node_count {
            return Err(corrupt("DiskANN ordinal is outside its pinned graph"));
        }
        let stride = self.metadata.graph_record_bytes()?;
        let start = self.metadata.header_bytes() + ordinal as usize * stride;
        self.contents
            .get(start..start + stride)
            .ok_or_else(|| corrupt("DiskANN record exceeds its artifact"))
    }

    pub fn vector_slice(&self, ordinal: u32) -> Result<&[f32]> {
        if self.metadata.scalar_type != DiskAnnScalarType::Float32 {
            return Err(configuration(
                "float16 DiskANN artifacts do not expose mapped f32 vector slices",
            ));
        }
        if !cfg!(target_endian = "little") {
            return Err(configuration(
                "mapped DiskANN vectors require a little-endian target",
            ));
        }
        let dimension = self.metadata.dimension;
        let record = self.record(ordinal)?;
        let end = RECORD_PREFIX_BYTES + dimension * size_of::<f32>();
        let bytes = record
            .get(RECORD_PREFIX_BYTES..end)
            .ok_or_else(|| corrupt("DiskANN record vector range exceeds record"))?;
        if !(bytes.as_ptr() as usize).is_multiple_of(align_of::<f32>()) {
            return Err(configuration(
                "mapped DiskANN base vector has unaligned storage",
            ));
        }
        // SAFETY: `FileDiskAnn::open_admitted_file` verified the complete
        // length, checksum, and finiteness of every coordinate; alignment and
        // endianness are checked above, and `Arc<Mmap>` keeps the mapping live
        // and immutable for `&self`'s lifetime.
        Ok(unsafe { std::slice::from_raw_parts(bytes.as_ptr().cast::<f32>(), dimension) })
    }

    pub fn read_embedding_by_ordinal_with_scratch(
        &self,
        ordinal: u32,
        byte_scratch: &mut Vec<u8>,
        out: &mut Vec<f32>,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        checkpoint(task)?;
        if ordinal as usize >= self.metadata.node_count {
            return Err(corrupt("DiskANN ordinal is outside its pinned graph"));
        }
        let dimension = self.metadata.dimension;
        match self.metadata.scalar_type {
            DiskAnnScalarType::Float32 => {
                let record = self.record(ordinal)?;
                let end = RECORD_PREFIX_BYTES + dimension * 4;
                let bytes = record
                    .get(RECORD_PREFIX_BYTES..end)
                    .ok_or_else(|| corrupt("DiskANN record vector range exceeds record"))?;
                out.clear();
                out.reserve(dimension);
                for chunk in bytes.as_chunks::<4>().0 {
                    let value = f32::from_le_bytes(*chunk);
                    if self.rabitq_verified_segments.is_some() && !value.is_finite() {
                        return Err(corrupt(
                            "DiskANN f32 vector contains a non-finite coordinate",
                        ));
                    }
                    out.push(value);
                }
                Ok(())
            }
            DiskAnnScalarType::Float16 => {
                let file = self.file.as_ref().ok_or_else(|| {
                    configuration("float16 DiskANN artifact is missing backing file handle")
                })?;
                let vector_offset = self.metadata.vector_section_offset()? as u64;
                let byte_len = dimension.saturating_mul(2);
                let row_offset = vector_offset
                    .checked_add((ordinal as u64).saturating_mul(byte_len as u64))
                    .ok_or_else(|| corrupt("DiskANN f16 vector offset overflow"))?;
                let mut stack_bytes = [0u8; F16_STACK_BYTE_SCRATCH];
                let raw = if let Some(buf) = stack_bytes.get_mut(..byte_len) {
                    buf
                } else {
                    byte_scratch.resize(byte_len, 0);
                    byte_scratch.as_mut_slice()
                };
                read_exact_at_file(file, raw, row_offset)?;
                crate::f16::decode_f16_bytes(raw, out);
                if self.rabitq_verified_segments.is_some()
                    && out.iter().any(|value| !value.is_finite())
                {
                    return Err(corrupt(
                        "DiskANN f16 vector contains a non-finite coordinate",
                    ));
                }
                Ok(())
            }
        }
    }

    fn read_f16_embedding_into(
        &self,
        ordinal: u32,
        byte_scratch: &mut Vec<u8>,
        out: &mut [f32],
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        checkpoint(task)?;
        if ordinal as usize >= self.metadata.node_count {
            return Err(corrupt("DiskANN ordinal is outside its pinned graph"));
        }
        let dimension = self.metadata.dimension;
        debug_assert_eq!(out.len(), dimension);
        let file = self.file.as_ref().ok_or_else(|| {
            configuration("float16 DiskANN artifact is missing backing file handle")
        })?;
        let vector_offset = self.metadata.vector_section_offset()? as u64;
        let byte_len = dimension.saturating_mul(2);
        let row_offset = vector_offset
            .checked_add((ordinal as u64).saturating_mul(byte_len as u64))
            .ok_or_else(|| corrupt("DiskANN f16 vector offset overflow"))?;
        let mut stack_bytes = [0u8; F16_STACK_BYTE_SCRATCH];
        let raw = if let Some(buf) = stack_bytes.get_mut(..byte_len) {
            buf
        } else {
            byte_scratch.resize(byte_len, 0);
            byte_scratch.as_mut_slice()
        };
        read_exact_at_file(file, raw, row_offset)?;
        for (dst, &chunk) in out.iter_mut().zip(raw.as_chunks::<2>().0) {
            *dst = crate::f16::f16_bits_to_f32(u16::from_le_bytes(chunk));
        }
        if self.rabitq_verified_segments.is_some() && out.iter().any(|value| !value.is_finite()) {
            return Err(corrupt(
                "DiskANN f16 vector contains a non-finite coordinate",
            ));
        }
        Ok(())
    }

    pub(super) fn local_radius(&self, ordinal: u32) -> Result<f64> {
        let record = self.record(ordinal)?;
        let radius = read_f64(record, 8)?;
        if !radius.is_finite() || radius <= 0.0 {
            return Err(corrupt("DiskANN local radius must be positive and finite"));
        }
        Ok(radius)
    }

    pub(super) fn neighbors_into(&self, ordinal: u32, out: &mut Vec<u32>) -> Result<()> {
        let record = self.record(ordinal)?;
        let count = read_u32(record, 16)? as usize;
        if count > self.metadata.max_degree || (self.metadata.node_count > 1 && count == 0) {
            return Err(corrupt("DiskANN record degree exceeds its graph bound"));
        }
        let start = self.metadata.neighbors_offset_in_record();
        let bytes = record
            .get(start..start + count * 4)
            .ok_or_else(|| corrupt("DiskANN neighbor range exceeds record"))?;
        out.clear();
        out.reserve(count);
        let mut previous = None;
        for chunk in bytes.as_chunks::<4>().0 {
            let neighbor = u32::from_le_bytes(*chunk);
            if neighbor as usize >= self.metadata.node_count
                || neighbor == ordinal
                || previous.is_some_and(|prev| prev >= neighbor)
            {
                return Err(corrupt("DiskANN neighbor list is invalid"));
            }
            previous = Some(neighbor);
            out.push(neighbor);
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct FileDiskAnn<R> {
    source: DiskAnnBaseSource,
    #[cfg(feature = "storage-io")]
    artifact_checksum: u32,
    _memory: R,
}

impl DiskAnnIndex {
    /// Write into an already admitted private artifact. The caller must sync
    /// this complete file before publishing the enclosing generation selector.
    pub fn write_artifact(
        &self,
        output: &mut impl Write,
        identity: DiskAnnArtifactIdentity,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<DiskAnnArtifactMetadata> {
        checkpoint(task)?;
        let config = self.config();
        let metadata = DiskAnnArtifactMetadata {
            identity,
            dimension: self.dimension(),
            metric: self.metric(),
            scalar_type: DiskAnnScalarType::Float32,
            node_count: self.len(),
            max_degree: self.max_degree(),
            build_beam: config.build_beam,
            alpha: config.alpha,
            lsg: config.lsg,
            entry_point: self.entry_point(),
            rabitq_bytes: 0,
        };
        let header = metadata.encode()?;
        let mut writer = ChecksummedBufWriter::new(output);
        writer.write_bytes(&header)?;
        let dimension_u32 = u32_value(self.dimension())?;
        for ordinal in 0..self.len() as u32 {
            yield_checkpoint(task)?;
            let degree = self.neighbors(ordinal)?.count();
            let mut prefix = [0u8; RECORD_PREFIX_BYTES];
            prefix[0..8].copy_from_slice(&self.id(ordinal)?.to_le_bytes());
            prefix[8..16].copy_from_slice(&self.local_radius(ordinal).unwrap_or(1.0).to_le_bytes());
            prefix[16..20].copy_from_slice(&u32_value(degree)?.to_le_bytes());
            // This prefix makes the coordinates a canonical zero-copy VectorRef.
            prefix[20..24].copy_from_slice(&dimension_u32.to_le_bytes());
            writer.write_bytes(&prefix)?;
            self.with_vector(ordinal, task, |vector| {
                for (position, coordinate) in vector.iter().enumerate() {
                    if position.is_multiple_of(4096) {
                        checkpoint(task)?;
                    }
                    writer.write_bytes(&coordinate.to_le_bytes())?;
                }
                Ok(())
            })?;
            for neighbor in self.neighbors(ordinal)? {
                writer.write_bytes(&neighbor.to_le_bytes())?;
            }
            writer.write_u32_max_padding(self.max_degree() - degree, task)?;
        }
        checkpoint(task)?;
        let checksum = writer.finish()?;
        let mut footer = [0u8; FOOTER_BYTES];
        footer[..4].copy_from_slice(&checksum.to_le_bytes());
        footer[4..].copy_from_slice(MAGIC);
        output.write_all(&footer)?;
        Ok(metadata)
    }

    /// Write an `HDANN003` artifact pairing separated DiskANN adjacency,
    /// an embedded 4-bit `SKRQBF01` RaBitQ section, and unmapped IEEE-754 `f16` vectors.
    pub fn write_f16_artifact_with_rabitq(
        &self,
        output: &mut impl Write,
        identity: DiskAnnArtifactIdentity,
        rabitq_reader: &mut impl Read,
        rabitq_bytes: u64,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<DiskAnnArtifactMetadata> {
        checkpoint(task)?;
        let config = self.config();
        let metadata = DiskAnnArtifactMetadata {
            identity,
            dimension: self.dimension(),
            metric: self.metric(),
            scalar_type: DiskAnnScalarType::Float16,
            node_count: self.len(),
            max_degree: self.max_degree(),
            build_beam: config.build_beam,
            alpha: config.alpha,
            lsg: config.lsg,
            entry_point: self.entry_point(),
            rabitq_bytes,
        };
        let header = metadata.encode_v3()?;
        let mut writer = ChecksummedBufWriter::new(output);
        writer.write_bytes(&header)?;
        for ordinal in 0..self.len() as u32 {
            yield_checkpoint(task)?;
            let degree = self.neighbors(ordinal)?.count();
            let mut prefix = [0u8; GRAPH_PREFIX_BYTES_V3];
            prefix[0..8].copy_from_slice(&self.id(ordinal)?.to_le_bytes());
            prefix[8..16].copy_from_slice(&self.local_radius(ordinal).unwrap_or(1.0).to_le_bytes());
            prefix[16..20].copy_from_slice(&u32_value(degree)?.to_le_bytes());
            writer.write_bytes(&prefix)?;
            for neighbor in self.neighbors(ordinal)? {
                writer.write_bytes(&neighbor.to_le_bytes())?;
            }
            writer.write_u32_max_padding(self.max_degree() - degree, task)?;
        }
        // Stream embedded 4-bit SKRQBF01 section without buffering it in memory.
        let mut copied = 0u64;
        let mut copy_buf = [0u8; WRITE_BUFFER_BYTES];
        while copied < rabitq_bytes {
            yield_checkpoint(task)?;
            let want = (rabitq_bytes - copied).min(copy_buf.len() as u64) as usize;
            rabitq_reader.read_exact(&mut copy_buf[..want])?;
            writer.write_bytes(&copy_buf[..want])?;
            copied += want as u64;
        }
        let mut extra = [0u8; 1];
        if rabitq_reader.read(&mut extra)? != 0 {
            return Err(configuration(
                "embedded RaBitQ payload exceeded declared rabitq_bytes",
            ));
        }
        // Write contiguous f16 vector table at the tail so open maps only [0..vector_section_offset).
        let mut f16_row = Vec::with_capacity(self.dimension().saturating_mul(2));
        for ordinal in 0..self.len() as u32 {
            yield_checkpoint(task)?;
            f16_row.clear();
            self.with_vector(ordinal, task, |vector| {
                crate::f16::encode_f16_slice(vector, &mut f16_row);
                Ok(())
            })?;
            writer.write_bytes(&f16_row)?;
        }
        checkpoint(task)?;
        let checksum = writer.finish()?;
        let mut footer = [0u8; FOOTER_BYTES];
        footer[..4].copy_from_slice(&checksum.to_le_bytes());
        footer[4..].copy_from_slice(MAGIC_V3);
        output.write_all(&footer)?;
        Ok(metadata)
    }
}

impl FileDiskAnn<()> {
    /// Inspect bounded header metadata without mapping or granting serving authority.
    pub fn inspect_file(input: &mut File) -> Result<DiskAnnArtifactMetadata> {
        input.seek(SeekFrom::Start(0))?;
        let mut header_v2 = [0u8; HEADER_BYTES];
        input.read_exact(&mut header_v2)?;
        if let hawdb_core::VersionedMagic::Newer(found) =
            hawdb_core::parse_versioned_magic(b"HDANN", 3, &header_v2, 3)
        {
            return Err(ProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::DISKANN_ARTIFACT_FORMAT,
                    found,
                    3,
                ),
            ));
        }
        if &header_v2[..8] == MAGIC_V3 {
            let mut header_v3 = [0u8; HEADER_BYTES_V3];
            header_v3[..HEADER_BYTES].copy_from_slice(&header_v2);
            input.read_exact(&mut header_v3[HEADER_BYTES..])?;
            return DiskAnnArtifactMetadata::decode_v3(&header_v3);
        }
        DiskAnnArtifactMetadata::decode(&header_v2)
    }

    pub fn open_file(input: File, expected: DiskAnnArtifactIdentity) -> Result<Self> {
        Self::open_admitted_file(input, expected, &crate::artifact::Unaccounted)
    }

    /// Open a DiskANN artifact lazily: validates header, identity, length,
    /// footer magic, and (for `HDANN003`) embedded RaBitQ manifest CRC32 without
    /// scanning the full file or raw vector section. Embedded RaBitQ segments
    /// are CRC32-verified on first read, and graph/vector reads validate bounds
    /// and finiteness. Use [`Self::open_file`] / [`Self::open_admitted_file`]
    /// for full verification (e.g., scrub/cleanup).
    pub fn open_lazy_file(input: File, expected: DiskAnnArtifactIdentity) -> Result<Self> {
        Self::open_lazy_admitted_file(input, expected, &crate::artifact::Unaccounted)
    }

    /// The supplied file must have an admitted native handle and immutable
    /// lifetime. Metadata/verification work is charged before allocation/map.
    pub fn open_admitted_file<A: ProjectionReadAdmission>(
        input: File,
        expected: DiskAnnArtifactIdentity,
        admission: &A,
    ) -> Result<FileDiskAnn<A::Retained>> {
        Self::open_admitted_file_impl(input, expected, admission, true)
    }

    /// Admitted counterpart to [`Self::open_lazy_file`].
    pub fn open_lazy_admitted_file<A: ProjectionReadAdmission>(
        input: File,
        expected: DiskAnnArtifactIdentity,
        admission: &A,
    ) -> Result<FileDiskAnn<A::Retained>> {
        Self::open_admitted_file_impl(input, expected, admission, false)
    }

    fn open_admitted_file_impl<A: ProjectionReadAdmission>(
        mut input: File,
        expected: DiskAnnArtifactIdentity,
        admission: &A,
        verify_full: bool,
    ) -> Result<FileDiskAnn<A::Retained>> {
        admission.checkpoint()?;
        let _io = admission.acquire_io()?;
        let _scratch = admission.reserve_scratch(VERIFY_BYTES)?;
        let length = usize::try_from(input.metadata()?.len())
            .map_err(|_| corrupt("DiskANN file exceeds the address space"))?;
        if length >= 8 {
            input.seek(SeekFrom::Start(0))?;
            let mut magic = [0u8; 8];
            input.read_exact(&mut magic)?;
            if let hawdb_core::VersionedMagic::Newer(found) =
                hawdb_core::parse_versioned_magic(b"HDANN", 3, &magic, 3)
            {
                return Err(ProjectionError::UnsupportedFormat(
                    hawdb_core::StorageFormatError::unsupported_version(
                        hawdb_core::DISKANN_ARTIFACT_FORMAT,
                        found,
                        3,
                    ),
                ));
            }
        }
        if length < HEADER_BYTES + FOOTER_BYTES {
            return Err(corrupt("truncated DiskANN artifact"));
        }
        input.seek(SeekFrom::Start(0))?;
        let mut header_v2 = [0u8; HEADER_BYTES];
        input.read_exact(&mut header_v2)?;
        let mut checksum = Hasher::new();
        #[cfg(feature = "storage-io")]
        let mut artifact_checksum = hawdb_integrity::Crc32cHasher::new();
        let metadata = if &header_v2[..8] == MAGIC_V3 {
            if length < HEADER_BYTES_V3 + FOOTER_BYTES {
                return Err(corrupt("truncated DiskANN v3 artifact"));
            }
            let mut header_v3 = [0u8; HEADER_BYTES_V3];
            header_v3[..HEADER_BYTES].copy_from_slice(&header_v2);
            input.read_exact(&mut header_v3[HEADER_BYTES..])?;
            checksum.update(&header_v3);
            #[cfg(feature = "storage-io")]
            artifact_checksum.update(&header_v3);
            DiskAnnArtifactMetadata::decode_v3(&header_v3)?
        } else {
            checksum.update(&header_v2);
            #[cfg(feature = "storage-io")]
            artifact_checksum.update(&header_v2);
            DiskAnnArtifactMetadata::decode(&header_v2)?
        };
        if metadata.identity != expected {
            return Err(corrupt(
                "DiskANN artifact identity differs from its pinned source",
            ));
        }
        if metadata.file_bytes()? != length {
            return Err(corrupt("DiskANN artifact length differs from its layout"));
        }
        let memory = admission.reserve_retained(size_of::<FileDiskAnn<A::Retained>>())?;
        let header_len = metadata.header_bytes();
        let expected_magic = match metadata.scalar_type {
            DiskAnnScalarType::Float32 => MAGIC,
            DiskAnnScalarType::Float16 => MAGIC_V3,
        };
        if verify_full {
            let mut remaining = length - header_len - FOOTER_BYTES;
            let mut buffer = [0u8; VERIFY_BYTES];
            let mut validator = StreamingArtifactValidator::new(&metadata)?;
            while remaining != 0 {
                admission.checkpoint()?;
                let count = remaining.min(buffer.len());
                input.read_exact(&mut buffer[..count])?;
                checksum.update(&buffer[..count]);
                #[cfg(feature = "storage-io")]
                artifact_checksum.update(&buffer[..count]);
                validator.feed(&buffer[..count], admission)?;
                remaining -= count;
            }
            let mut footer = [0u8; FOOTER_BYTES];
            input.read_exact(&mut footer)?;
            if &footer[4..] != expected_magic || read_u32(&footer, 0)? != checksum.finalize() {
                return Err(corrupt("DiskANN artifact checksum or footer mismatch"));
            }
            validator.finish()?;
            #[cfg(feature = "storage-io")]
            artifact_checksum.update(&footer);
        } else {
            input.seek(SeekFrom::End(-(FOOTER_BYTES as i64)))?;
            let mut footer = [0u8; FOOTER_BYTES];
            input.read_exact(&mut footer)?;
            if &footer[4..] != expected_magic {
                return Err(corrupt("DiskANN artifact footer magic mismatch"));
            }
        }
        admission.checkpoint()?;

        match metadata.scalar_type {
            DiskAnnScalarType::Float32 => {
                // SAFETY: the caller supplies an immutable source-held handle. Its
                // length, layout, header, and footer magic were validated above;
                // when `verify_full` is true the complete checksum and every record
                // invariant were also validated before mapping.
                #[cfg(feature = "storage-io")]
                let contents = unsafe { input.map_read_only()? };
                // SAFETY: same immutable-handle contract as the storage-backed mapping.
                #[cfg(not(feature = "storage-io"))]
                let contents = unsafe { Mmap::map(&input)? };
                if !verify_full {
                    crate::advise_random_read_only(&contents);
                }
                let rabitq_verified_segments = if verify_full {
                    None
                } else {
                    Some(std::sync::Arc::from(Vec::new()))
                };
                Ok(FileDiskAnn {
                    source: DiskAnnBaseSource {
                        contents: std::sync::Arc::new(contents),
                        file: None,
                        rabitq_manifest: None,
                        rabitq_verified_segments,
                        artifact_bytes: length as u64,
                        metadata,
                    },
                    #[cfg(feature = "storage-io")]
                    artifact_checksum: if verify_full {
                        artifact_checksum.finish() as u32
                    } else {
                        0
                    },
                    _memory: memory,
                })
            }
            DiskAnnScalarType::Float16 => {
                let map_len = metadata.vector_section_offset()?;
                let rabitq_start = metadata.rabitq_section_offset()?;
                let rabitq_manifest = if verify_full {
                    let contents = map_prefix_read_only(&input, map_len)?;
                    let embedded =
                        crate::EmbeddedRaBitQ::parse_and_verify(&contents[rabitq_start..map_len])?;
                    let manifest = embedded.manifest().clone();
                    if manifest.document_count != metadata.node_count
                        || manifest.dimension != metadata.dimension
                        || manifest.bit_width != 4
                        || matches!(
                            (metadata.metric, manifest.metric),
                            (VectorDistance::Cosine, crate::ProjectionMetric::SquaredL2)
                                | (VectorDistance::Euclidean, crate::ProjectionMetric::Cosine)
                        )
                    {
                        return Err(corrupt(
                            "embedded RaBitQ manifest does not match DiskANN metadata",
                        ));
                    }
                    let bit_width = crate::RaBitQBitWidth::Four;
                    let graph_stride = metadata.graph_record_bytes()?;
                    let mut ordinal = 0usize;
                    for seg_idx in 0..manifest.segments.len() {
                        admission.checkpoint()?;
                        let seg_buf = embedded.read_segment(seg_idx)?;
                        let row_count = manifest.segments[seg_idx].row_count;
                        let parts = seg_buf.parts(metadata.dimension, bit_width, row_count)?;
                        for row in 0..row_count {
                            let graph_start = HEADER_BYTES_V3 + ordinal * graph_stride;
                            let graph_id = read_u64(&contents[graph_start..], 0)?;
                            if parts.id(row) != graph_id {
                                return Err(corrupt(
                                    "embedded RaBitQ document ID does not match DiskANN ordinal",
                                ));
                            }
                            ordinal += 1;
                        }
                    }
                    return Ok(FileDiskAnn {
                        source: DiskAnnBaseSource {
                            contents: std::sync::Arc::new(contents),
                            file: Some(std::sync::Arc::new(input)),
                            rabitq_manifest: Some(manifest),
                            rabitq_verified_segments: None,
                            artifact_bytes: length as u64,
                            metadata,
                        },
                        #[cfg(feature = "storage-io")]
                        artifact_checksum: artifact_checksum.finish() as u32,
                        _memory: memory,
                    });
                } else {
                    crate::EmbeddedRaBitQ::parse_manifest_at(
                        map_len - rabitq_start,
                        |offset, buf| read_exact_at_file(&input, buf, rabitq_start as u64 + offset),
                    )?
                };
                if rabitq_manifest.document_count != metadata.node_count
                    || rabitq_manifest.dimension != metadata.dimension
                    || rabitq_manifest.bit_width != 4
                    || matches!(
                        (metadata.metric, rabitq_manifest.metric),
                        (VectorDistance::Cosine, crate::ProjectionMetric::SquaredL2)
                            | (VectorDistance::Euclidean, crate::ProjectionMetric::Cosine)
                    )
                {
                    return Err(corrupt(
                        "embedded RaBitQ manifest does not match DiskANN metadata",
                    ));
                }
                let contents = map_prefix_read_only(&input, map_len)?;
                crate::advise_random_read_only(&contents);
                let rabitq_verified_segments = Some(
                    (0..rabitq_manifest.segments.len())
                        .map(|_| std::sync::atomic::AtomicBool::new(false))
                        .collect::<Vec<_>>()
                        .into(),
                );
                Ok(FileDiskAnn {
                    source: DiskAnnBaseSource {
                        contents: std::sync::Arc::new(contents),
                        file: Some(std::sync::Arc::new(input)),
                        rabitq_manifest: Some(rabitq_manifest),
                        rabitq_verified_segments,
                        artifact_bytes: length as u64,
                        metadata,
                    },
                    #[cfg(feature = "storage-io")]
                    artifact_checksum: 0,
                    _memory: memory,
                })
            }
        }
    }
}

impl<R> FileDiskAnn<R> {
    /// Clone a zero-copy, read-only mapping handle to this verified graph.
    pub fn base_source(&self) -> DiskAnnBaseSource {
        self.source.clone()
    }

    /// Advises the OS to drop clean resident page-table entries for this
    /// immutable read-only DiskANN artifact mapping (`MADV_DONTNEED` on Unix).
    ///
    /// Never applied to writable or private dirty mappings; `self.source.contents` is
    /// an immutable shared read-only `memmap2::Mmap`.
    pub fn release_pages(&self) {
        crate::release_read_only_mapped_pages(&self.source.contents);
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn mapped_range(&self) -> (usize, usize) {
        let ptr = self.source.contents.as_ptr() as usize;
        (ptr, ptr + self.source.contents.len())
    }

    pub fn metadata(&self) -> &DiskAnnArtifactMetadata {
        &self.source.metadata
    }

    pub fn coarse_rabitq(&self) -> Result<Option<crate::EmbeddedRaBitQ<'_>>> {
        self.source.coarse_rabitq()
    }

    pub fn read_embedding_by_ordinal_with_scratch(
        &self,
        ordinal: u32,
        byte_scratch: &mut Vec<u8>,
        out: &mut Vec<f32>,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        self.source
            .read_embedding_by_ordinal_with_scratch(ordinal, byte_scratch, out, task)
    }

    /// Read the verified raw (`f32` in `HDANN002`, `f16` via `pread` in `HDANN003`)
    /// embedding for `id` into `out`, reusing its capacity without sidecar I/O.
    pub fn read_embedding_by_id(
        &self,
        id: u64,
        out: &mut Vec<f32>,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<bool> {
        checkpoint(task)?;
        let len = self.len();
        if len == 0 {
            return Ok(false);
        }
        let ordinal = if let Ok(direct) = u32::try_from(id)
            && (direct as usize) < len
            && self.id(direct)? == id
        {
            direct
        } else {
            let mut low = 0usize;
            let mut high = len;
            let mut found = None;
            while low < high {
                let mid = low + (high - low) / 2;
                let mid_id = self.id(mid as u32)?;
                match mid_id.cmp(&id) {
                    std::cmp::Ordering::Equal => {
                        found = Some(mid as u32);
                        break;
                    }
                    std::cmp::Ordering::Less => low = mid + 1,
                    std::cmp::Ordering::Greater => high = mid,
                }
            }
            let Some(ordinal) = found else {
                return Ok(false);
            };
            ordinal
        };
        let mut byte_scratch = Vec::new();
        self.source.read_embedding_by_ordinal_with_scratch(
            ordinal,
            &mut byte_scratch,
            out,
            task,
        )?;
        Ok(true)
    }

    /// Diagnostic length and CRC32C of the complete artifact, captured during
    /// admitted verification. This grants no independent source authority.
    #[cfg(feature = "storage-io")]
    pub fn artifact_fingerprint(&self) -> (u64, u32) {
        (self.source.artifact_bytes, self.artifact_checksum)
    }

    /// Copy a verified immutable graph into a private successor artifact.
    /// The caller owns source authority, publication and the new identity.
    pub fn write_artifact(
        &self,
        output: &mut impl Write,
        identity: DiskAnnArtifactIdentity,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<DiskAnnArtifactMetadata> {
        checkpoint(task)?;
        let metadata = DiskAnnArtifactMetadata {
            identity,
            ..self.source.metadata
        };
        let mut checksum = Hasher::new();
        match metadata.scalar_type {
            DiskAnnScalarType::Float32 => {
                let header = metadata.encode()?;
                output.write_all(&header)?;
                checksum.update(&header);
                for chunk in self.source.contents
                    [HEADER_BYTES..self.source.contents.len() - FOOTER_BYTES]
                    .chunks(VERIFY_BYTES)
                {
                    checkpoint(task)?;
                    output.write_all(chunk)?;
                    checksum.update(chunk);
                }
                checkpoint(task)?;
                output.write_all(&checksum.finalize().to_le_bytes())?;
                output.write_all(MAGIC)?;
            }
            DiskAnnScalarType::Float16 => {
                let file = self.source.file.as_ref().ok_or_else(|| {
                    configuration("float16 DiskANN artifact is missing backing file handle")
                })?;
                let header = metadata.encode_v3()?;
                output.write_all(&header)?;
                checksum.update(&header);
                let mut offset = HEADER_BYTES_V3 as u64;
                let payload_end = self
                    .source
                    .artifact_bytes
                    .saturating_sub(FOOTER_BYTES as u64);
                let mut buf = [0u8; VERIFY_BYTES];
                while offset < payload_end {
                    checkpoint(task)?;
                    let want = ((payload_end - offset) as usize).min(buf.len());
                    read_exact_at_file(file, &mut buf[..want], offset)?;
                    output.write_all(&buf[..want])?;
                    checksum.update(&buf[..want]);
                    offset += want as u64;
                }
                checkpoint(task)?;
                output.write_all(&checksum.finalize().to_le_bytes())?;
                output.write_all(MAGIC_V3)?;
            }
        }
        Ok(metadata)
    }

    fn record(&self, ordinal: u32) -> Result<&[u8]> {
        self.source.record(ordinal)
    }

    fn vector(
        &self,
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<hawdb_core::VectorRef<'_>> {
        if self.source.metadata.scalar_type != DiskAnnScalarType::Float32 {
            return Err(configuration(
                "float16 DiskANN artifacts do not expose mapped f32 VectorRef",
            ));
        }
        let record = self.record(ordinal)?;
        hawdb_core::VectorRef::from_encoded_with_work(
            &record[20..RECORD_PREFIX_BYTES + self.dimension() * 4],
            || checkpoint(task),
            |_| Ok(()),
            |_| corrupt("DiskANN record contains an invalid vector"),
        )
    }
}

enum StreamingArtifactValidator {
    V2(StreamingRecordValidator),
    V3(StreamingValidatorV3),
}

impl StreamingArtifactValidator {
    fn new(metadata: &DiskAnnArtifactMetadata) -> Result<Self> {
        match metadata.scalar_type {
            DiskAnnScalarType::Float32 => Ok(Self::V2(StreamingRecordValidator::new(metadata))),
            DiskAnnScalarType::Float16 => Ok(Self::V3(StreamingValidatorV3::new(metadata)?)),
        }
    }

    fn feed(&mut self, input: &[u8], admission: &impl ProjectionReadAdmission) -> Result<()> {
        match self {
            Self::V2(v2) => v2.feed(input, admission),
            Self::V3(v3) => v3.feed(input, admission),
        }
    }

    fn finish(self) -> Result<()> {
        match self {
            Self::V2(v2) => v2.finish(),
            Self::V3(v3) => v3.finish(),
        }
    }
}

enum StreamingRecordPhase {
    Prefix {
        bytes: [u8; RECORD_PREFIX_BYTES],
        filled: usize,
    },
    Coordinates {
        position: usize,
        degree: usize,
        nonzero: bool,
        word: [u8; 4],
        word_filled: usize,
    },
    Neighbors {
        position: usize,
        degree: usize,
        previous_neighbor: Option<u32>,
        word: [u8; 4],
        word_filled: usize,
    },
}

/// Validates every DiskANN record during the single checksum verification read
/// pass so opening an artifact never faults the entire mmap a second time.
///
/// Structural errors are latched and reported after footer/checksum verification
/// so checksum corruption retains its original diagnostic priority. Cancellation
/// still fails immediately through `admission.checkpoint()`.
struct StreamingRecordValidator {
    node_count: usize,
    dimension: usize,
    max_degree: usize,
    metric: VectorDistance,
    ordinal: u32,
    previous_id: Option<u64>,
    phase: StreamingRecordPhase,
    first_error: Option<ProjectionError>,
}

impl StreamingRecordValidator {
    fn new(metadata: &DiskAnnArtifactMetadata) -> Self {
        Self {
            node_count: metadata.node_count,
            dimension: metadata.dimension,
            max_degree: metadata.max_degree,
            metric: metadata.metric,
            ordinal: 0,
            previous_id: None,
            phase: StreamingRecordPhase::Prefix {
                bytes: [0u8; RECORD_PREFIX_BYTES],
                filled: 0,
            },
            first_error: None,
        }
    }

    fn latch_error(&mut self, error: ProjectionError) {
        if self.first_error.is_none() {
            self.first_error = Some(error);
        }
    }

    fn feed(&mut self, mut input: &[u8], admission: &impl ProjectionReadAdmission) -> Result<()> {
        if self.first_error.is_some() {
            return Ok(());
        }
        while !input.is_empty() && self.first_error.is_none() {
            match &mut self.phase {
                StreamingRecordPhase::Prefix { bytes, filled } => {
                    if *filled == 0 {
                        admission.checkpoint()?;
                    }
                    let take = input.len().min(RECORD_PREFIX_BYTES - *filled);
                    bytes[*filled..*filled + take].copy_from_slice(&input[..take]);
                    *filled += take;
                    input = &input[take..];
                    if *filled == RECORD_PREFIX_BYTES {
                        let prefix = *bytes;
                        let id =
                            u64::from_le_bytes(prefix[0..8].try_into().expect("fixed u64 prefix"));
                        if self.previous_id.is_some_and(|previous| previous >= id) {
                            self.latch_error(corrupt("DiskANN IDs must be sorted and unique"));
                            return Ok(());
                        }
                        self.previous_id = Some(id);
                        let radius =
                            f64::from_le_bytes(prefix[8..16].try_into().expect("fixed f64 prefix"));
                        if !radius.is_finite() || radius <= 0.0 {
                            self.latch_error(corrupt(
                                "DiskANN local radius must be positive and finite",
                            ));
                            return Ok(());
                        }
                        let degree = u32::from_le_bytes(
                            prefix[16..20].try_into().expect("fixed u32 degree"),
                        ) as usize;
                        let encoded_dim = u32::from_le_bytes(
                            prefix[20..24].try_into().expect("fixed u32 dimension"),
                        ) as usize;
                        if encoded_dim != self.dimension {
                            self.latch_error(corrupt("DiskANN record dimension mismatch"));
                            return Ok(());
                        }
                        if degree > self.max_degree || (self.node_count > 1 && degree == 0) {
                            self.latch_error(corrupt(
                                "DiskANN record degree exceeds its graph bound",
                            ));
                            return Ok(());
                        }
                        self.phase = StreamingRecordPhase::Coordinates {
                            position: 0,
                            degree,
                            nonzero: false,
                            word: [0u8; 4],
                            word_filled: 0,
                        };
                    }
                }
                StreamingRecordPhase::Coordinates {
                    position,
                    degree,
                    nonzero,
                    word,
                    word_filled,
                } => {
                    let dim = self.dimension;
                    if *word_filled != 0 {
                        let take = input.len().min(4 - *word_filled);
                        word[*word_filled..*word_filled + take].copy_from_slice(&input[..take]);
                        *word_filled += take;
                        input = &input[take..];
                        if *word_filled < 4 {
                            break;
                        }
                        if position.is_multiple_of(4096) {
                            admission.checkpoint()?;
                        }
                        let coord = f32::from_le_bytes(*word);
                        if !coord.is_finite() {
                            self.latch_error(corrupt("DiskANN record contains an invalid vector"));
                            return Ok(());
                        }
                        *nonzero |= coord != 0.0;
                        *position += 1;
                        *word_filled = 0;
                    }
                    let remaining_coords = dim - *position;
                    let whole_coords = (input.len() / 4).min(remaining_coords);
                    let (chunks, _) = input[..whole_coords * 4].as_chunks::<4>();
                    for chunk in chunks {
                        if position.is_multiple_of(4096) {
                            admission.checkpoint()?;
                        }
                        let coord = f32::from_le_bytes(*chunk);
                        if !coord.is_finite() {
                            self.latch_error(corrupt("DiskANN record contains an invalid vector"));
                            return Ok(());
                        }
                        *nonzero |= coord != 0.0;
                        *position += 1;
                    }
                    input = &input[whole_coords * 4..];
                    if *position == dim {
                        if self.metric == VectorDistance::Cosine && !*nonzero {
                            self.latch_error(corrupt("DiskANN cosine vector has zero norm"));
                            return Ok(());
                        }
                        let degree = *degree;
                        self.phase = StreamingRecordPhase::Neighbors {
                            position: 0,
                            degree,
                            previous_neighbor: None,
                            word: [0u8; 4],
                            word_filled: 0,
                        };
                    } else if !input.is_empty() {
                        let take = input.len().min(4);
                        word[..take].copy_from_slice(&input[..take]);
                        *word_filled = take;
                        input = &input[take..];
                    }
                }
                StreamingRecordPhase::Neighbors {
                    position,
                    degree,
                    previous_neighbor,
                    word,
                    word_filled,
                } => {
                    let max_degree = self.max_degree;
                    let node_count = self.node_count;
                    let ordinal = self.ordinal;
                    let check_neighbor =
                        |raw: [u8; 4],
                         pos: &mut usize,
                         prev: &mut Option<u32>|
                         -> std::result::Result<(), ProjectionError> {
                            if pos.is_multiple_of(4096) {
                                admission.checkpoint()?;
                            }
                            let neighbor = u32::from_le_bytes(raw);
                            if *pos < *degree {
                                if neighbor as usize >= node_count
                                    || neighbor == ordinal
                                    || prev.is_some_and(|p| p >= neighbor)
                                {
                                    return Err(corrupt("DiskANN record has an invalid neighbor"));
                                }
                                *prev = Some(neighbor);
                            } else if neighbor != u32::MAX {
                                return Err(corrupt("DiskANN neighbor padding is not canonical"));
                            }
                            *pos += 1;
                            Ok(())
                        };
                    if *word_filled != 0 {
                        let take = input.len().min(4 - *word_filled);
                        word[*word_filled..*word_filled + take].copy_from_slice(&input[..take]);
                        *word_filled += take;
                        input = &input[take..];
                        if *word_filled < 4 {
                            break;
                        }
                        let raw = *word;
                        *word_filled = 0;
                        match check_neighbor(raw, position, previous_neighbor) {
                            Ok(()) => {}
                            Err(err @ ProjectionError::Cancelled(_)) => return Err(err),
                            Err(err) => {
                                self.latch_error(err);
                                return Ok(());
                            }
                        }
                    }
                    let remaining_slots = max_degree - *position;
                    let whole_slots = (input.len() / 4).min(remaining_slots);
                    let (chunks, _) = input[..whole_slots * 4].as_chunks::<4>();
                    for chunk in chunks {
                        match check_neighbor(*chunk, position, previous_neighbor) {
                            Ok(()) => {}
                            Err(err @ ProjectionError::Cancelled(_)) => return Err(err),
                            Err(err) => {
                                self.latch_error(err);
                                return Ok(());
                            }
                        }
                    }
                    input = &input[whole_slots * 4..];
                    if *position == max_degree {
                        self.ordinal = self.ordinal.saturating_add(1);
                        self.phase = StreamingRecordPhase::Prefix {
                            bytes: [0u8; RECORD_PREFIX_BYTES],
                            filled: 0,
                        };
                    } else if !input.is_empty() {
                        let take = input.len().min(4);
                        word[..take].copy_from_slice(&input[..take]);
                        *word_filled = take;
                        input = &input[take..];
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<()> {
        if let Some(error) = self.first_error {
            return Err(error);
        }
        if self.ordinal as usize != self.node_count
            || !matches!(self.phase, StreamingRecordPhase::Prefix { filled: 0, .. })
        {
            return Err(corrupt("DiskANN record stream ended mid-record"));
        }
        Ok(())
    }
}

enum V3SectionPhase {
    GraphPrefix {
        bytes: [u8; GRAPH_PREFIX_BYTES_V3],
        filled: usize,
    },
    GraphNeighbors {
        position: usize,
        degree: usize,
        previous_neighbor: Option<u32>,
        word: [u8; 4],
        word_filled: usize,
    },
    RaBitQ {
        remaining: usize,
    },
    Vectors {
        node: usize,
        coord: usize,
        nonzero: bool,
        half: [u8; 2],
        half_filled: usize,
    },
}

struct StreamingValidatorV3 {
    node_count: usize,
    dimension: usize,
    max_degree: usize,
    metric: VectorDistance,
    rabitq_bytes: usize,
    ordinal: u32,
    previous_id: Option<u64>,
    phase: V3SectionPhase,
    first_error: Option<ProjectionError>,
}

impl StreamingValidatorV3 {
    fn new(metadata: &DiskAnnArtifactMetadata) -> Result<Self> {
        let rabitq_bytes = usize::try_from(metadata.rabitq_bytes)
            .map_err(|_| corrupt("embedded RaBitQ section exceeds address space"))?;
        let phase = if metadata.node_count == 0 {
            V3SectionPhase::RaBitQ {
                remaining: rabitq_bytes,
            }
        } else {
            V3SectionPhase::GraphPrefix {
                bytes: [0u8; GRAPH_PREFIX_BYTES_V3],
                filled: 0,
            }
        };
        Ok(Self {
            node_count: metadata.node_count,
            dimension: metadata.dimension,
            max_degree: metadata.max_degree,
            metric: metadata.metric,
            rabitq_bytes,
            ordinal: 0,
            previous_id: None,
            phase,
            first_error: None,
        })
    }

    fn latch_error(&mut self, error: ProjectionError) {
        if self.first_error.is_none() {
            self.first_error = Some(error);
        }
    }

    fn feed(&mut self, mut input: &[u8], admission: &impl ProjectionReadAdmission) -> Result<()> {
        if self.first_error.is_some() {
            return Ok(());
        }
        while !input.is_empty() && self.first_error.is_none() {
            match &mut self.phase {
                V3SectionPhase::GraphPrefix { bytes, filled } => {
                    if *filled == 0 {
                        admission.checkpoint()?;
                    }
                    let take = input.len().min(GRAPH_PREFIX_BYTES_V3 - *filled);
                    bytes[*filled..*filled + take].copy_from_slice(&input[..take]);
                    *filled += take;
                    input = &input[take..];
                    if *filled == GRAPH_PREFIX_BYTES_V3 {
                        let prefix = *bytes;
                        let id =
                            u64::from_le_bytes(prefix[0..8].try_into().expect("fixed u64 prefix"));
                        if self.previous_id.is_some_and(|previous| previous >= id) {
                            self.latch_error(corrupt("DiskANN IDs must be sorted and unique"));
                            return Ok(());
                        }
                        self.previous_id = Some(id);
                        let radius =
                            f64::from_le_bytes(prefix[8..16].try_into().expect("fixed f64 prefix"));
                        if !radius.is_finite() || radius <= 0.0 {
                            self.latch_error(corrupt(
                                "DiskANN local radius must be positive and finite",
                            ));
                            return Ok(());
                        }
                        let degree = u32::from_le_bytes(
                            prefix[16..20].try_into().expect("fixed u32 degree"),
                        ) as usize;
                        if degree > self.max_degree || (self.node_count > 1 && degree == 0) {
                            self.latch_error(corrupt(
                                "DiskANN record degree exceeds its graph bound",
                            ));
                            return Ok(());
                        }
                        self.phase = V3SectionPhase::GraphNeighbors {
                            position: 0,
                            degree,
                            previous_neighbor: None,
                            word: [0u8; 4],
                            word_filled: 0,
                        };
                    }
                }
                V3SectionPhase::GraphNeighbors {
                    position,
                    degree,
                    previous_neighbor,
                    word,
                    word_filled,
                } => {
                    let max_degree = self.max_degree;
                    let node_count = self.node_count;
                    let ordinal = self.ordinal;
                    let check_neighbor =
                        |raw: [u8; 4],
                         pos: &mut usize,
                         prev: &mut Option<u32>|
                         -> std::result::Result<(), ProjectionError> {
                            if pos.is_multiple_of(4096) {
                                admission.checkpoint()?;
                            }
                            let neighbor = u32::from_le_bytes(raw);
                            if *pos < *degree {
                                if neighbor as usize >= node_count
                                    || neighbor == ordinal
                                    || prev.is_some_and(|p| p >= neighbor)
                                {
                                    return Err(corrupt("DiskANN record has an invalid neighbor"));
                                }
                                *prev = Some(neighbor);
                            } else if neighbor != u32::MAX {
                                return Err(corrupt("DiskANN neighbor padding is not canonical"));
                            }
                            *pos += 1;
                            Ok(())
                        };
                    if *word_filled != 0 {
                        let take = input.len().min(4 - *word_filled);
                        word[*word_filled..*word_filled + take].copy_from_slice(&input[..take]);
                        *word_filled += take;
                        input = &input[take..];
                        if *word_filled < 4 {
                            break;
                        }
                        let raw = *word;
                        *word_filled = 0;
                        match check_neighbor(raw, position, previous_neighbor) {
                            Ok(()) => {}
                            Err(err @ ProjectionError::Cancelled(_)) => return Err(err),
                            Err(err) => {
                                self.latch_error(err);
                                return Ok(());
                            }
                        }
                    }
                    let remaining_slots = max_degree - *position;
                    let whole_slots = (input.len() / 4).min(remaining_slots);
                    let (chunks, _) = input[..whole_slots * 4].as_chunks::<4>();
                    for chunk in chunks {
                        match check_neighbor(*chunk, position, previous_neighbor) {
                            Ok(()) => {}
                            Err(err @ ProjectionError::Cancelled(_)) => return Err(err),
                            Err(err) => {
                                self.latch_error(err);
                                return Ok(());
                            }
                        }
                    }
                    input = &input[whole_slots * 4..];
                    if *position == max_degree {
                        self.ordinal = self.ordinal.saturating_add(1);
                        if self.ordinal as usize == self.node_count {
                            self.phase = V3SectionPhase::RaBitQ {
                                remaining: self.rabitq_bytes,
                            };
                        } else {
                            self.phase = V3SectionPhase::GraphPrefix {
                                bytes: [0u8; GRAPH_PREFIX_BYTES_V3],
                                filled: 0,
                            };
                        }
                    } else if !input.is_empty() {
                        let take = input.len().min(4);
                        word[..take].copy_from_slice(&input[..take]);
                        *word_filled = take;
                        input = &input[take..];
                    }
                }
                V3SectionPhase::RaBitQ { remaining } => {
                    let take = input.len().min(*remaining);
                    *remaining -= take;
                    input = &input[take..];
                    if *remaining == 0 {
                        self.phase = V3SectionPhase::Vectors {
                            node: 0,
                            coord: 0,
                            nonzero: false,
                            half: [0u8; 2],
                            half_filled: 0,
                        };
                    }
                }
                V3SectionPhase::Vectors {
                    node,
                    coord,
                    nonzero,
                    half,
                    half_filled,
                } => {
                    let dim = self.dimension;
                    let node_count = self.node_count;
                    if *node >= node_count {
                        self.latch_error(corrupt("DiskANN f16 vector section has trailing bytes"));
                        return Ok(());
                    }
                    if *half_filled != 0 {
                        let take = input.len().min(2 - *half_filled);
                        half[*half_filled..*half_filled + take].copy_from_slice(&input[..take]);
                        *half_filled += take;
                        input = &input[take..];
                        if *half_filled < 2 {
                            break;
                        }
                        if coord.is_multiple_of(4096) {
                            admission.checkpoint()?;
                        }
                        let val = crate::f16::f16_bits_to_f32(u16::from_le_bytes(*half));
                        if !val.is_finite() {
                            self.latch_error(corrupt(
                                "DiskANN f16 record contains a non-finite coordinate",
                            ));
                            return Ok(());
                        }
                        *nonzero |= val != 0.0;
                        *coord += 1;
                        *half_filled = 0;
                    }
                    if *coord < dim {
                        let remaining_coords = dim - *coord;
                        let whole_coords = (input.len() / 2).min(remaining_coords);
                        let (chunks, _) = input[..whole_coords * 2].as_chunks::<2>();
                        for chunk in chunks {
                            if coord.is_multiple_of(4096) {
                                admission.checkpoint()?;
                            }
                            let val = crate::f16::f16_bits_to_f32(u16::from_le_bytes(*chunk));
                            if !val.is_finite() {
                                self.latch_error(corrupt(
                                    "DiskANN f16 record contains a non-finite coordinate",
                                ));
                                return Ok(());
                            }
                            *nonzero |= val != 0.0;
                            *coord += 1;
                        }
                        input = &input[whole_coords * 2..];
                    }
                    if *coord == dim {
                        if self.metric == VectorDistance::Cosine && !*nonzero {
                            self.latch_error(corrupt("DiskANN f16 cosine vector has zero norm"));
                            return Ok(());
                        }
                        *node += 1;
                        *coord = 0;
                        *nonzero = false;
                    } else if !input.is_empty() {
                        half[0] = input[0];
                        *half_filled = 1;
                        input = &input[1..];
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<()> {
        if let Some(error) = self.first_error {
            return Err(error);
        }
        if self.ordinal as usize != self.node_count {
            return Err(corrupt("DiskANN v3 graph section ended prematurely"));
        }
        match self.phase {
            V3SectionPhase::RaBitQ { remaining: 0 } if self.node_count == 0 => Ok(()),
            V3SectionPhase::Vectors {
                node,
                coord: 0,
                half_filled: 0,
                ..
            } if node == self.node_count => Ok(()),
            _ => Err(corrupt("DiskANN v3 stream ended mid-section")),
        }
    }
}

impl<R> DiskAnnRead for FileDiskAnn<R> {
    fn len(&self) -> usize {
        self.source.metadata.node_count
    }
    fn dimension(&self) -> usize {
        self.source.metadata.dimension
    }
    fn metric(&self) -> VectorDistance {
        self.source.metadata.metric
    }
    fn max_degree(&self) -> usize {
        self.source.metadata.max_degree
    }
    fn entry_point(&self) -> Option<u32> {
        self.source.metadata.entry_point
    }
    fn ids_are_sorted(&self) -> bool {
        true
    }
    fn id(&self, ordinal: u32) -> Result<u64> {
        read_u64(self.record(ordinal)?, 0)
    }
    fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
        let record = self.record(ordinal)?;
        let count = read_u32(record, 16)? as usize;
        let start = self.source.metadata.neighbors_offset_in_record();
        let bytes = record
            .get(start..start + count * 4)
            .ok_or_else(|| corrupt("DiskANN neighbor range exceeds record"))?;
        Ok(bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| u32::from_le_bytes(*chunk)))
    }
    fn distance(
        &self,
        query: &[f32],
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        checkpoint(task)?;
        match self.source.metadata.scalar_type {
            DiskAnnScalarType::Float32 => {
                let vector = self.vector(ordinal, task)?;
                with_distance_work(task, |checkpoint| {
                    self.metric()
                        .distance_slice_to_vector_with_work(query, vector, checkpoint)
                })
            }
            DiskAnnScalarType::Float16 => {
                let dimension = self.dimension();
                let mut byte_scratch = Vec::new();
                if dimension <= F16_STACK_DIM {
                    let mut stack_floats = [0.0f32; F16_STACK_DIM];
                    let row = &mut stack_floats[..dimension];
                    self.source
                        .read_f16_embedding_into(ordinal, &mut byte_scratch, row, task)?;
                    with_distance_work(task, |checkpoint| {
                        self.metric()
                            .distance_slices_with_work(query, row, checkpoint)
                    })
                } else {
                    let mut vec = Vec::with_capacity(dimension);
                    self.source.read_embedding_by_ordinal_with_scratch(
                        ordinal,
                        &mut byte_scratch,
                        &mut vec,
                        task,
                    )?;
                    with_distance_work(task, |checkpoint| {
                        self.metric()
                            .distance_slices_with_work(query, &vec, checkpoint)
                    })
                }
            }
        }
    }
    fn distance_prepared(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        checkpoint(task)?;
        match self.source.metadata.scalar_type {
            DiskAnnScalarType::Float32 => {
                // Opening verified every component of this immutable mapping, and the
                // distance kernel refuses non-finite components again.
                let record = self.record(ordinal)?;
                let encoded = &record[20..RECORD_PREFIX_BYTES + self.dimension() * 4];
                with_distance_work(task, |checkpoint| {
                    query.distance_to_encoded_with_work(self.metric(), encoded, checkpoint)
                })
            }
            DiskAnnScalarType::Float16 => self.distance(query.coordinates(), ordinal, task),
        }
    }
    fn distances_prepared(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinals: [u32; 4],
        task: Option<&RuntimeTaskContext>,
    ) -> Result<[f64; 4]> {
        checkpoint(task)?;
        match self.source.metadata.scalar_type {
            DiskAnnScalarType::Float32 => {
                let end = RECORD_PREFIX_BYTES + self.dimension() * 4;
                let mut encoded: [&[u8]; 4] = [&[]; 4];
                for (encoded, ordinal) in encoded.iter_mut().zip(ordinals) {
                    *encoded = &self.record(ordinal)?[20..end];
                }
                with_distance_work(task, |checkpoint| {
                    query.distances_to_encoded_with_work(self.metric(), encoded, checkpoint)
                })
            }
            DiskAnnScalarType::Float16 => {
                let dimension = self.dimension();
                let mut byte_scratch = Vec::new();
                if dimension <= F16_STACK_DIM {
                    let batch_len = dimension * 4;
                    let mut stack_floats = [0.0f32; F16_STACK_DIM * 4];
                    for (slot, ordinal) in ordinals.into_iter().enumerate() {
                        let start = slot * dimension;
                        self.source.read_f16_embedding_into(
                            ordinal,
                            &mut byte_scratch,
                            &mut stack_floats[start..start + dimension],
                            task,
                        )?;
                    }
                    let rows = [
                        &stack_floats[..dimension],
                        &stack_floats[dimension..dimension * 2],
                        &stack_floats[dimension * 2..dimension * 3],
                        &stack_floats[dimension * 3..batch_len],
                    ];
                    with_distance_work(task, |checkpoint| {
                        query.distances_slices_with_work(self.metric(), rows, checkpoint)
                    })
                } else {
                    let mut scratch = DiskAnnDistanceScratch::default();
                    self.distances_prepared_with_scratch(query, ordinals, &mut scratch, task)
                }
            }
        }
    }
    fn distance_prepared_with_scratch(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinal: u32,
        scratch: &mut DiskAnnDistanceScratch,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        checkpoint(task)?;
        match self.source.metadata.scalar_type {
            DiskAnnScalarType::Float32 => self.distance_prepared(query, ordinal, task),
            DiskAnnScalarType::Float16 => {
                let dimension = self.dimension();
                // Pre-size for 4-way batches on the first Float16 read so a
                // query allocates its scratch buffer once without reallocating.
                let float_cap = dimension.checked_mul(4).unwrap_or(dimension);
                let (bytes, floats) = scratch.buffers_mut(float_cap);
                let row = &mut floats[..dimension];
                self.source
                    .read_f16_embedding_into(ordinal, bytes, row, task)?;
                with_distance_work(task, |checkpoint| {
                    query.distance_slices_with_work(self.metric(), row, checkpoint)
                })
            }
        }
    }
    fn distances_prepared_with_scratch(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinals: [u32; 4],
        scratch: &mut DiskAnnDistanceScratch,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<[f64; 4]> {
        checkpoint(task)?;
        match self.source.metadata.scalar_type {
            DiskAnnScalarType::Float32 => self.distances_prepared(query, ordinals, task),
            DiskAnnScalarType::Float16 => {
                let dimension = self.dimension();
                let batch_len = dimension
                    .checked_mul(4)
                    .ok_or_else(|| corrupt("DiskANN f16 batch scratch size overflow"))?;
                let (bytes, floats) = scratch.buffers_mut(batch_len);
                for (slot, ordinal) in ordinals.into_iter().enumerate() {
                    let start = slot * dimension;
                    self.source.read_f16_embedding_into(
                        ordinal,
                        bytes,
                        &mut floats[start..start + dimension],
                        task,
                    )?;
                }
                let rows = [
                    &floats[..dimension],
                    &floats[dimension..dimension * 2],
                    &floats[dimension * 2..dimension * 3],
                    &floats[dimension * 3..batch_len],
                ];
                with_distance_work(task, |checkpoint| {
                    query.distances_slices_with_work(self.metric(), rows, checkpoint)
                })
            }
        }
    }
}

struct CachedRaBitQSegment<'a> {
    start_ordinal: usize,
    end_ordinal: usize,
    index: usize,
    parts: std::sync::OnceLock<crate::artifact::SegmentParts<'a>>,
}

/// Adapts an `HDANN003` (`Float16`) [`FileDiskAnn`] artifact to score graph
/// traversal steps purely against its embedded 4-bit RaBitQ section without
/// issuing disk `pread` calls for `f16` raw vectors.
pub struct DiskAnnRaBitQView<'a, R> {
    diskann: &'a FileDiskAnn<R>,
    embedded: crate::EmbeddedRaBitQ<'a>,
    prepared: crate::PreparedRaBitQQuery,
    dimension: usize,
    bit_width: crate::RaBitQBitWidth,
    bytes_per_vector: usize,
    document_count: usize,
    segments: Vec<CachedRaBitQSegment<'a>>,
}

impl<'a, R> DiskAnnRaBitQView<'a, R> {
    pub fn new(diskann: &'a FileDiskAnn<R>, query: &[f32]) -> Result<Self> {
        let embedded = diskann.coarse_rabitq()?.ok_or_else(|| {
            configuration("DiskANN artifact does not contain an embedded RaBitQ coarse index")
        })?;
        let manifest = embedded.manifest();
        let bit_width = crate::RaBitQBitWidth::from_bits(manifest.bit_width)?;
        let dimension = manifest.dimension;
        let bytes_per_vector = crate::model::encoded_vector_bytes(dimension, bit_width);
        let document_count = manifest.document_count;
        let mut segments = Vec::with_capacity(manifest.segments.len());
        let mut start_ordinal = 0usize;
        for (index, descriptor) in manifest.segments.iter().enumerate() {
            let end_ordinal = start_ordinal.saturating_add(descriptor.row_count);
            segments.push(CachedRaBitQSegment {
                start_ordinal,
                end_ordinal,
                index,
                parts: std::sync::OnceLock::new(),
            });
            start_ordinal = end_ordinal;
        }
        let prepared = crate::PreparedRaBitQQuery::new(
            query,
            dimension,
            manifest.transform_seed,
            manifest.metric,
            bit_width,
            crate::KernelPreference::Auto,
        )?;
        Ok(Self {
            diskann,
            embedded,
            prepared,
            dimension,
            bit_width,
            bytes_per_vector,
            document_count,
            segments,
        })
    }

    #[inline]
    fn read_raw(&self, ordinal: usize) -> Result<crate::RawQuantizedVector<'a>> {
        let seg = if self.segments.len() == 1 {
            let seg = &self.segments[0];
            if ordinal >= seg.end_ordinal {
                return Err(ProjectionError::CorruptArtifact(format!(
                    "embedded RaBitQ ordinal {ordinal} out of bounds ({})",
                    self.document_count
                )));
            }
            seg
        } else {
            let position = self
                .segments
                .partition_point(|seg| seg.end_ordinal <= ordinal);
            let Some(seg) = self.segments.get(position) else {
                return Err(ProjectionError::CorruptArtifact(format!(
                    "embedded RaBitQ ordinal {ordinal} out of bounds ({})",
                    self.document_count
                )));
            };
            seg
        };
        let parts = match seg.parts.get() {
            Some(parts) => *parts,
            None => {
                let buffer = self.embedded.read_segment(seg.index)?;
                let row_count = seg.end_ordinal - seg.start_ordinal;
                let parts = buffer.parts(self.dimension, self.bit_width, row_count)?;
                let _ = seg.parts.set(parts);
                parts
            }
        };
        let local = ordinal - seg.start_ordinal;
        let start = local * self.bytes_per_vector;
        Ok(crate::RawQuantizedVector {
            id: parts.id(local),
            scale: parts.reconstruction_scale(local),
            offset: parts.reconstruction_offset(local),
            original_norm: parts.original_norm(local),
            codes: &parts.codes[start..start + self.bytes_per_vector],
        })
    }
}

impl<R> DiskAnnRead for DiskAnnRaBitQView<'_, R> {
    fn len(&self) -> usize {
        self.diskann.len()
    }
    fn dimension(&self) -> usize {
        self.diskann.dimension()
    }
    fn metric(&self) -> VectorDistance {
        self.diskann.metric()
    }
    fn max_degree(&self) -> usize {
        self.diskann.max_degree()
    }
    fn entry_point(&self) -> Option<u32> {
        self.diskann.entry_point()
    }
    fn ids_are_sorted(&self) -> bool {
        self.diskann.ids_are_sorted()
    }
    fn id(&self, ordinal: u32) -> Result<u64> {
        self.diskann.id(ordinal)
    }
    fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
        self.diskann.neighbors(ordinal)
    }
    fn distance(
        &self,
        _query: &[f32],
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        checkpoint(task)?;
        let raw = self.read_raw(ordinal as usize)?;
        self.prepared.distance_raw(&raw)
    }
    fn distance_prepared(
        &self,
        _query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        self.distance(&[], ordinal, task)
    }
    fn distances_prepared(
        &self,
        _query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinals: [u32; 4],
        task: Option<&RuntimeTaskContext>,
    ) -> Result<[f64; 4]> {
        let mut distances = [0.0; 4];
        for (distance, ordinal) in distances.iter_mut().zip(ordinals) {
            checkpoint(task)?;
            let raw = self.read_raw(ordinal as usize)?;
            *distance = self.prepared.distance_raw(&raw)?;
        }
        Ok(distances)
    }
}

impl DiskAnnArtifactMetadata {
    pub fn header_bytes(&self) -> usize {
        match self.scalar_type {
            DiskAnnScalarType::Float32 => HEADER_BYTES,
            DiskAnnScalarType::Float16 => HEADER_BYTES_V3,
        }
    }

    pub fn neighbors_offset_in_record(&self) -> usize {
        match self.scalar_type {
            DiskAnnScalarType::Float32 => RECORD_PREFIX_BYTES + self.dimension * 4,
            DiskAnnScalarType::Float16 => GRAPH_PREFIX_BYTES_V3,
        }
    }

    fn graph_record_bytes(&self) -> Result<usize> {
        match self.scalar_type {
            DiskAnnScalarType::Float32 => self
                .dimension
                .checked_add(self.max_degree)
                .and_then(|words| words.checked_mul(4))
                .and_then(|bytes| bytes.checked_add(RECORD_PREFIX_BYTES))
                .ok_or_else(|| corrupt("DiskANN record layout overflow")),
            DiskAnnScalarType::Float16 => self
                .max_degree
                .checked_mul(4)
                .and_then(|bytes| bytes.checked_add(GRAPH_PREFIX_BYTES_V3))
                .ok_or_else(|| corrupt("DiskANN v3 record layout overflow")),
        }
    }

    fn graph_section_bytes(&self) -> Result<usize> {
        self.graph_record_bytes()?
            .checked_mul(self.node_count)
            .ok_or_else(|| corrupt("DiskANN graph section layout overflow"))
    }

    pub fn rabitq_section_offset(&self) -> Result<usize> {
        match self.scalar_type {
            DiskAnnScalarType::Float32 => {
                Err(configuration("HDANN002 has no embedded RaBitQ section"))
            }
            DiskAnnScalarType::Float16 => HEADER_BYTES_V3
                .checked_add(self.graph_section_bytes()?)
                .ok_or_else(|| corrupt("DiskANN RaBitQ section offset overflow")),
        }
    }

    pub fn vector_section_offset(&self) -> Result<usize> {
        match self.scalar_type {
            DiskAnnScalarType::Float32 => HEADER_BYTES
                .checked_add(self.graph_section_bytes()?)
                .ok_or_else(|| corrupt("DiskANN vector offset overflow")),
            DiskAnnScalarType::Float16 => {
                let rabitq_bytes = usize::try_from(self.rabitq_bytes)
                    .map_err(|_| corrupt("embedded RaBitQ section exceeds address space"))?;
                self.rabitq_section_offset()?
                    .checked_add(rabitq_bytes)
                    .ok_or_else(|| corrupt("DiskANN vector section offset overflow"))
            }
        }
    }

    fn vector_section_bytes_v3(&self) -> Result<usize> {
        self.node_count
            .checked_mul(self.dimension)
            .and_then(|items| items.checked_mul(2))
            .ok_or_else(|| corrupt("DiskANN f16 vector section overflow"))
    }

    fn file_bytes(&self) -> Result<usize> {
        match self.scalar_type {
            DiskAnnScalarType::Float32 => self
                .graph_section_bytes()?
                .checked_add(HEADER_BYTES + FOOTER_BYTES)
                .ok_or_else(|| corrupt("DiskANN artifact layout overflow")),
            DiskAnnScalarType::Float16 => self
                .vector_section_offset()?
                .checked_add(self.vector_section_bytes_v3()?)
                .and_then(|bytes| bytes.checked_add(FOOTER_BYTES))
                .ok_or_else(|| corrupt("DiskANN v3 artifact layout overflow")),
        }
    }

    fn encode_common_prefix(&self, bytes: &mut [u8]) -> Result<()> {
        bytes[8..12].copy_from_slice(&u32_value(self.dimension)?.to_le_bytes());
        bytes[12] = match self.metric {
            VectorDistance::Cosine => 0,
            VectorDistance::Euclidean => 1,
        };
        bytes[16..20].copy_from_slice(&u32_value(self.max_degree)?.to_le_bytes());
        bytes[20..24].copy_from_slice(&u32_value(self.build_beam)?.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.alpha.to_le_bytes());
        if let Some(lsg) = self.lsg {
            bytes[32..36].copy_from_slice(&u32_value(lsg.sample_size)?.to_le_bytes());
            bytes[36..40].copy_from_slice(&u32_value(lsg.neighbors)?.to_le_bytes());
            bytes[40..48].copy_from_slice(&lsg.exponent.to_le_bytes());
        }
        bytes[48..56].copy_from_slice(&(self.node_count as u64).to_le_bytes());
        bytes[56..60].copy_from_slice(&self.entry_point.unwrap_or(u32::MAX).to_le_bytes());
        bytes[64..96].copy_from_slice(&self.identity.source_digest);
        bytes[96..104].copy_from_slice(&self.identity.source_epoch.to_le_bytes());
        bytes[104..112].copy_from_slice(&self.identity.generation.to_le_bytes());
        bytes[112..144].copy_from_slice(&self.identity.binding_digest);
        Ok(())
    }

    fn encode(&self) -> Result<[u8; HEADER_BYTES]> {
        let mut bytes = [0; HEADER_BYTES];
        bytes[..8].copy_from_slice(MAGIC);
        self.encode_common_prefix(&mut bytes)?;
        Ok(bytes)
    }

    fn encode_v3(&self) -> Result<[u8; HEADER_BYTES_V3]> {
        let mut bytes = [0; HEADER_BYTES_V3];
        bytes[..8].copy_from_slice(MAGIC_V3);
        self.encode_common_prefix(&mut bytes)?;
        bytes[13] = 1;
        bytes[144..152].copy_from_slice(&self.rabitq_bytes.to_le_bytes());
        Ok(bytes)
    }

    fn decode_common_fields(
        bytes: &[u8],
        scalar_type: DiskAnnScalarType,
        rabitq_bytes: u64,
    ) -> Result<Self> {
        let lsg = if read_u32(bytes, 32)? == 0 {
            if bytes[32..48] != [0; 16] {
                return Err(corrupt("noncanonical disabled LSG settings"));
            }
            None
        } else {
            Some(LsgBuildConfig {
                sample_size: read_u32(bytes, 32)? as usize,
                neighbors: read_u32(bytes, 36)? as usize,
                exponent: read_f64(bytes, 40)?,
            })
        };
        let node_count = read_u64(bytes, 48)?;
        if node_count > u32::MAX as u64 {
            return Err(corrupt("DiskANN count exceeds ordinal space"));
        }
        let entry = read_u32(bytes, 56)?;
        if (node_count == 0 && entry != u32::MAX)
            || (node_count != 0 && u64::from(entry) >= node_count)
        {
            return Err(corrupt("invalid DiskANN entry point"));
        }
        let metadata = Self {
            identity: DiskAnnArtifactIdentity {
                source_digest: bytes[64..96].try_into().expect("fixed source digest"),
                binding_digest: bytes[112..144].try_into().expect("fixed binding digest"),
                source_epoch: read_u64(bytes, 96)?,
                generation: read_u64(bytes, 104)?,
            },
            dimension: read_u32(bytes, 8)? as usize,
            metric: match bytes[12] {
                0 => VectorDistance::Cosine,
                1 => VectorDistance::Euclidean,
                _ => return Err(corrupt("unsupported DiskANN metric")),
            },
            scalar_type,
            node_count: node_count as usize,
            max_degree: read_u32(bytes, 16)? as usize,
            build_beam: read_u32(bytes, 20)? as usize,
            alpha: read_f64(bytes, 24)?,
            lsg,
            entry_point: (node_count != 0).then_some(entry),
            rabitq_bytes,
        };
        build::validate_config(
            metadata.dimension,
            DiskAnnBuildConfig {
                max_degree: metadata.max_degree,
                build_beam: metadata.build_beam,
                alpha: metadata.alpha,
                lsg,
                max_working_bytes: 0,
                max_build_threads: std::num::NonZeroUsize::MAX,
            },
        )
        .map_err(|_| corrupt("invalid DiskANN construction settings"))?;
        metadata.file_bytes()?;
        Ok(metadata)
    }

    fn decode(bytes: &[u8; HEADER_BYTES]) -> Result<Self> {
        if let hawdb_core::VersionedMagic::Newer(found) =
            hawdb_core::parse_versioned_magic(b"HDANN", 3, bytes, 3)
        {
            return Err(ProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::unsupported_version(
                    hawdb_core::DISKANN_ARTIFACT_FORMAT,
                    found,
                    3,
                ),
            ));
        }
        if &bytes[..8] != MAGIC || bytes[13..16] != [0; 3] || bytes[60..64] != [0; 4] {
            return Err(corrupt("unsupported DiskANN header"));
        }
        Self::decode_common_fields(bytes, DiskAnnScalarType::Float32, 0)
    }

    fn decode_v3(bytes: &[u8; HEADER_BYTES_V3]) -> Result<Self> {
        if &bytes[..8] != MAGIC_V3
            || bytes[13] != 1
            || bytes[14..16] != [0; 2]
            || bytes[60..64] != [0; 4]
            || bytes[152..160] != [0; 8]
        {
            return Err(corrupt("unsupported DiskANN v3 header"));
        }
        let rabitq_bytes = read_u64(bytes, 144)?;
        if rabitq_bytes < 16 {
            return Err(corrupt("DiskANN v3 embedded RaBitQ section is truncated"));
        }
        Self::decode_common_fields(bytes, DiskAnnScalarType::Float16, rabitq_bytes)
    }
}

fn u32_value(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| configuration("DiskANN artifact parameter exceeds u32"))
}
fn read_u32(bytes: &[u8], start: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        bytes
            .get(start..start + 4)
            .ok_or_else(|| corrupt("truncated DiskANN field"))?
            .try_into()
            .expect("fixed u32 field"),
    ))
}
fn read_u64(bytes: &[u8], start: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(
        bytes
            .get(start..start + 8)
            .ok_or_else(|| corrupt("truncated DiskANN field"))?
            .try_into()
            .expect("fixed u64 field"),
    ))
}
fn read_f64(bytes: &[u8], start: usize) -> Result<f64> {
    Ok(f64::from_bits(read_u64(bytes, start)?))
}

#[cfg(test)]
mod version_tests {
    use super::*;

    #[test]
    fn newer_diskann_magic_returns_typed_unsupported_format() {
        let mut header = [0u8; HEADER_BYTES];
        header[..8].copy_from_slice(b"HDANN004");
        let error = DiskAnnArtifactMetadata::decode(&header).expect_err("HDANN004 must refuse");
        assert!(matches!(
            error,
            ProjectionError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::DISKANN_ARTIFACT_FORMAT,
                    found: 4,
                    supported: 3,
                }
            )
        ));
    }
}
