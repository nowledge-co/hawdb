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
const HEADER_BYTES: usize = 144;
const FOOTER_BYTES: usize = 12;
const VERIFY_BYTES: usize = 16 << 10;
const WRITE_BUFFER_BYTES: usize = 64 << 10;
const RECORD_PREFIX_BYTES: usize = 24;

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
    pub node_count: usize,
    pub max_degree: usize,
    pub build_beam: usize,
    pub alpha: f64,
    pub lsg: Option<LsgBuildConfig>,
    pub entry_point: Option<u32>,
}

/// Shared, read-only mapped source handle for an already-verified `HDANN002`
/// artifact. Cloning only increments the mapping reference count so
/// incremental compaction can read base vectors and neighbor lists zero-copy.
#[derive(Debug, Clone)]
pub struct DiskAnnBaseSource {
    contents: std::sync::Arc<Mmap>,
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

    pub(super) fn record(&self, ordinal: u32) -> Result<&[u8]> {
        if ordinal as usize >= self.metadata.node_count {
            return Err(corrupt("DiskANN ordinal is outside its pinned graph"));
        }
        let stride = self.metadata.record_bytes()?;
        let start = HEADER_BYTES + ordinal as usize * stride;
        self.contents
            .get(start..start + stride)
            .ok_or_else(|| corrupt("DiskANN record exceeds its artifact"))
    }

    pub fn vector_slice(&self, ordinal: u32) -> Result<&[f32]> {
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
        let start = RECORD_PREFIX_BYTES + self.metadata.dimension * 4;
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
            node_count: self.len(),
            max_degree: self.max_degree(),
            build_beam: config.build_beam,
            alpha: config.alpha,
            lsg: config.lsg,
            entry_point: self.entry_point(),
        };
        let header = metadata.encode()?;
        let mut writer = ChecksummedBufWriter::new(output);
        writer.write_bytes(&header)?;
        let dimension_u32 = u32_value(self.dimension())?;
        for ordinal in 0..self.len() as u32 {
            checkpoint(task)?;
            let degree = self.neighbors(ordinal)?.count();
            let mut prefix = [0u8; RECORD_PREFIX_BYTES];
            prefix[0..8].copy_from_slice(&self.id(ordinal)?.to_le_bytes());
            prefix[8..16].copy_from_slice(&self.local_radius(ordinal).unwrap_or(1.0).to_le_bytes());
            prefix[16..20].copy_from_slice(&u32_value(degree)?.to_le_bytes());
            // This prefix makes the coordinates a canonical zero-copy VectorRef.
            prefix[20..24].copy_from_slice(&dimension_u32.to_le_bytes());
            writer.write_bytes(&prefix)?;
            for (position, coordinate) in self.vector(ordinal)?.iter().enumerate() {
                if position.is_multiple_of(4096) {
                    checkpoint(task)?;
                }
                writer.write_bytes(&coordinate.to_le_bytes())?;
            }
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
}

impl FileDiskAnn<()> {
    /// Inspect bounded header metadata without mapping or granting serving authority.
    pub fn inspect_file(input: &mut File) -> Result<DiskAnnArtifactMetadata> {
        input.seek(SeekFrom::Start(0))?;
        let mut header = [0u8; HEADER_BYTES];
        input.read_exact(&mut header)?;
        DiskAnnArtifactMetadata::decode(&header)
    }

    pub fn open_file(input: File, expected: DiskAnnArtifactIdentity) -> Result<Self> {
        Self::open_admitted_file(input, expected, &crate::artifact::Unaccounted)
    }
    /// The supplied file must have an admitted native handle and immutable
    /// lifetime. Metadata/verification work is charged before allocation/map.
    pub fn open_admitted_file<A: ProjectionReadAdmission>(
        mut input: File,
        expected: DiskAnnArtifactIdentity,
        admission: &A,
    ) -> Result<FileDiskAnn<A::Retained>> {
        admission.checkpoint()?;
        let _io = admission.acquire_io()?;
        let _scratch = admission.reserve_scratch(VERIFY_BYTES)?;
        let length = usize::try_from(input.metadata()?.len())
            .map_err(|_| corrupt("DiskANN file exceeds the address space"))?;
        if length < HEADER_BYTES + FOOTER_BYTES {
            return Err(corrupt("truncated DiskANN artifact"));
        }
        input.seek(SeekFrom::Start(0))?;
        let mut header = [0u8; HEADER_BYTES];
        input.read_exact(&mut header)?;
        let metadata = DiskAnnArtifactMetadata::decode(&header)?;
        if metadata.identity != expected {
            return Err(corrupt(
                "DiskANN artifact identity differs from its pinned source",
            ));
        }
        if metadata.file_bytes()? != length {
            return Err(corrupt("DiskANN artifact length differs from its layout"));
        }
        let memory = admission.reserve_retained(size_of::<FileDiskAnn<A::Retained>>())?;
        let mut checksum = Hasher::new();
        checksum.update(&header);
        #[cfg(feature = "storage-io")]
        let mut artifact_checksum = hawdb_integrity::Crc32cHasher::new();
        #[cfg(feature = "storage-io")]
        artifact_checksum.update(&header);
        let mut remaining = length - HEADER_BYTES - FOOTER_BYTES;
        let mut buffer = [0u8; VERIFY_BYTES];
        let mut validator = StreamingRecordValidator::new(&metadata);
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
        if &footer[4..] != MAGIC || read_u32(&footer, 0)? != checksum.finalize() {
            return Err(corrupt("DiskANN artifact checksum or footer mismatch"));
        }
        validator.finish()?;
        #[cfg(feature = "storage-io")]
        artifact_checksum.update(&footer);
        admission.checkpoint()?;
        // SAFETY: the caller supplies an immutable source-held handle. Its
        // complete length/layout, checksum, and every record invariant were
        // validated during the single streaming pass above before mapping.
        #[cfg(feature = "storage-io")]
        let contents = unsafe { input.map_read_only()? };
        // SAFETY: same immutable-handle contract as the storage-backed mapping.
        #[cfg(not(feature = "storage-io"))]
        let contents = unsafe { Mmap::map(&input)? };
        Ok(FileDiskAnn {
            source: DiskAnnBaseSource {
                contents: std::sync::Arc::new(contents),
                metadata,
            },
            #[cfg(feature = "storage-io")]
            artifact_checksum: artifact_checksum.finish() as u32,
            _memory: memory,
        })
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

    /// Read the verified raw `f32` embedding for `id` directly from the mapped
    /// graph artifact into `out`, reusing its capacity without sidecar I/O.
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
        let dimension = self.dimension();
        let record = self.record(ordinal)?;
        let end = RECORD_PREFIX_BYTES + dimension * 4;
        let bytes = record
            .get(RECORD_PREFIX_BYTES..end)
            .ok_or_else(|| corrupt("DiskANN record vector range exceeds record"))?;
        out.clear();
        out.reserve(dimension);
        for chunk in bytes.as_chunks::<4>().0 {
            out.push(f32::from_le_bytes(*chunk));
        }
        Ok(true)
    }

    /// Diagnostic length and CRC32C of the complete artifact, captured during
    /// admitted verification. This grants no independent source authority.
    #[cfg(feature = "storage-io")]
    pub fn artifact_fingerprint(&self) -> (u64, u32) {
        (self.source.contents.len() as u64, self.artifact_checksum)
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
        let header = metadata.encode()?;
        let mut checksum = Hasher::new();
        output.write_all(&header)?;
        checksum.update(&header);
        for chunk in self.source.contents[HEADER_BYTES..self.source.contents.len() - FOOTER_BYTES]
            .chunks(VERIFY_BYTES)
        {
            checkpoint(task)?;
            output.write_all(chunk)?;
            checksum.update(chunk);
        }
        checkpoint(task)?;
        output.write_all(&checksum.finalize().to_le_bytes())?;
        output.write_all(MAGIC)?;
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
        let record = self.record(ordinal)?;
        hawdb_core::VectorRef::from_encoded_with_work(
            &record[20..RECORD_PREFIX_BYTES + self.dimension() * 4],
            || checkpoint(task),
            |_| Ok(()),
            |_| corrupt("DiskANN record contains an invalid vector"),
        )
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
        let start = RECORD_PREFIX_BYTES + self.dimension() * 4;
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
        let vector = self.vector(ordinal, task)?;
        with_distance_work(task, |checkpoint| {
            self.metric()
                .distance_slice_to_vector_with_work(query, vector, checkpoint)
        })
    }
    fn distance_prepared(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        checkpoint(task)?;
        // Opening verified every component of this immutable mapping, and the
        // distance kernel refuses non-finite components again.
        let record = self.record(ordinal)?;
        let encoded = &record[20..RECORD_PREFIX_BYTES + self.dimension() * 4];
        with_distance_work(task, |checkpoint| {
            query.distance_to_encoded_with_work(self.metric(), encoded, checkpoint)
        })
    }
    fn distances_prepared(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinals: [u32; 4],
        task: Option<&RuntimeTaskContext>,
    ) -> Result<[f64; 4]> {
        checkpoint(task)?;
        let end = RECORD_PREFIX_BYTES + self.dimension() * 4;
        let mut encoded: [&[u8]; 4] = [&[]; 4];
        for (encoded, ordinal) in encoded.iter_mut().zip(ordinals) {
            *encoded = &self.record(ordinal)?[20..end];
        }
        with_distance_work(task, |checkpoint| {
            query.distances_to_encoded_with_work(self.metric(), encoded, checkpoint)
        })
    }
}

impl DiskAnnArtifactMetadata {
    fn record_bytes(&self) -> Result<usize> {
        self.dimension
            .checked_add(self.max_degree)
            .and_then(|words| words.checked_mul(4))
            .and_then(|bytes| bytes.checked_add(RECORD_PREFIX_BYTES))
            .ok_or_else(|| corrupt("DiskANN record layout overflow"))
    }
    fn file_bytes(&self) -> Result<usize> {
        self.record_bytes()?
            .checked_mul(self.node_count)
            .and_then(|bytes| bytes.checked_add(HEADER_BYTES + FOOTER_BYTES))
            .ok_or_else(|| corrupt("DiskANN artifact layout overflow"))
    }
    fn encode(&self) -> Result<[u8; HEADER_BYTES]> {
        let mut bytes = [0; HEADER_BYTES];
        bytes[..8].copy_from_slice(MAGIC);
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
        Ok(bytes)
    }
    fn decode(bytes: &[u8; HEADER_BYTES]) -> Result<Self> {
        if &bytes[..8] != MAGIC || bytes[13..16] != [0; 3] || bytes[60..64] != [0; 4] {
            return Err(corrupt("unsupported DiskANN header"));
        }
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
            node_count: node_count as usize,
            max_degree: read_u32(bytes, 16)? as usize,
            build_beam: read_u32(bytes, 20)? as usize,
            alpha: read_f64(bytes, 24)?,
            lsg,
            entry_point: (node_count != 0).then_some(entry),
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
