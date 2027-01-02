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

//! Validated record references keep a counted immutable spool handle alive.

use super::*;
use crate::analyzer_stream::{Control, TokenOccurrence};
use crate::build_memory::{shared::Shared, AdmittedHeader};
use crate::build_term::Term;
use crate::document_encoding::HeaderSource;
use crate::lexical_projection::{DocumentSource, LexicalProjectionConfig};
use crate::out_of_core::hydration::RangeReader;
use crate::SearchAnalyzerLexicon;
use hawdb_executor::QueryMemoryLease;
use std::mem::size_of;

struct SourceFile {
    file: File,
    length: u64,
    has_io_task: std::sync::atomic::AtomicBool,
    io_task: std::sync::Mutex<Option<RuntimeTaskContext>>,
    _memory: QueryMemoryLease,
}

/// The actual completed producer file, shared without reopening or duplicating
/// a native descriptor. Its writable owner has been consumed before creation.
#[derive(Clone)]
pub(in super::super) struct HeldSpool(Shared<SourceFile>);

impl HeldSpool {
    pub(in super::super) fn capture(
        file: File,
        expected: u64,
        memory: &BuildMemory,
    ) -> Result<Self> {
        Self::capture_inner(file, expected, memory, None)
    }

    pub(in super::super) fn capture_governed(
        file: File,
        expected: u64,
        memory: &BuildMemory,
        task: RuntimeTaskContext,
    ) -> Result<Self> {
        Self::capture_inner(file, expected, memory, Some(task))
    }

    fn capture_inner(
        file: File,
        expected: u64,
        memory: &BuildMemory,
        io_task: Option<RuntimeTaskContext>,
    ) -> Result<Self> {
        let _io = io_task
            .as_ref()
            .map(|task| crate::out_of_core::scratch_directory::io_scope(task, true))
            .transpose()?;
        let charge = memory
            .spool
            .reserve(size_of::<SourceFile>() + 2 * size_of::<usize>())?;
        let actual = file.metadata()?.len();
        if actual != expected {
            return Err(HawDBError::Storage(format!(
                "search generation spool length changed: expected {expected}, got {actual}"
            )));
        }
        let has_io_task = io_task.is_some();
        Ok(Self(Shared::new(SourceFile {
            file,
            length: expected,
            has_io_task: std::sync::atomic::AtomicBool::new(has_io_task),
            io_task: std::sync::Mutex::new(io_task),
            _memory: charge,
        })))
    }

    #[cfg(test)]
    pub(super) fn range(&self) -> Result<RangeReader<'_>> {
        self.0.range()
    }

    pub(in super::super) fn rebind_task(&self, task: &RuntimeTaskContext) {
        *self
            .0
            .io_task
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(task.clone());
        self.0.has_io_task.store(true, Ordering::Release);
    }
}

impl SourceFile {
    fn io(&self) -> Result<Option<Box<dyn hawdb_core::RuntimeIoWavePermit>>> {
        if !self.has_io_task.load(Ordering::Acquire) {
            return Ok(None);
        }
        let task = self
            .io_task
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        match &task {
            Some(task) => crate::out_of_core::scratch_directory::io_scope(task, true),
            None => Ok(None),
        }
    }
    fn range(&self) -> Result<RangeReader<'_>> {
        if self.file.metadata()?.len() != self.length {
            return Err(HawDBError::Storage(
                "held search spool length changed".into(),
            ));
        }
        Ok(RangeReader {
            file: &self.file,
            offset: 0,
            remaining: self.length,
        })
    }
}

pub(in super::super) struct SpoolRecord {
    pub(in super::super) header: AdmittedHeader,
    source: Shared<SourceFile>,
    offset: u64,
    pub(in super::super) encoded_bytes: u64,
    checksum: u64,
    body_offset: u64,
    pub(in super::super) body_bytes: u64,
    body_is_raw: bool,
    digest_bytes: u64,
    digest_checksum: u64,
    memory: BuildMemory,
    task: RuntimeTaskContext,
    _memory: QueryMemoryLease,
}

impl SpoolRecord {
    pub(in super::super) fn into_document(
        self,
        max_metadata_fields: usize,
    ) -> Result<crate::build_memory::AdmittedDocument> {
        let _io = self.source.io()?;
        let mut input = RangeReader {
            file: &self.source.file,
            offset: self.offset,
            remaining: self.encoded_bytes,
        };
        decoding::read_frame_admitted(
            &mut input,
            usize::try_from(self.encoded_bytes)
                .map_err(|_| HawDBError::Execution("Consumer record length overflow".into()))?,
            self.checksum,
            0,
            &self.memory,
            max_metadata_fields,
            &self.task,
        )
    }

    pub(in super::super) fn add_digest(&self, digest: &mut DocumentsDigest) {
        digest.add_record(self.digest_checksum, self.digest_bytes);
    }

    pub(in super::super) fn write_to(
        &self,
        output: &mut impl Write,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<()> {
        let _io = self.source.io()?;
        let _scratch = memory.spool.reserve(SPOOL_BUFFER_BYTES)?;
        let mut buffer = [0; SPOOL_BUFFER_BYTES];
        let mut input = RangeReader {
            file: &self.source.file,
            offset: self.offset,
            remaining: self.encoded_bytes,
        };
        let mut digest = Crc32cHasher::new();
        loop {
            checkpoint(task)?;
            let count = input.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            output.write_all(&buffer[..count])?;
            digest.update(&buffer[..count]);
        }
        if digest.finish() != self.checksum {
            return Err(HawDBError::Storage(
                "immutable spool record checksum changed".into(),
            ));
        }
        Ok(())
    }

    pub(in super::super) fn checksum(&self) -> u64 {
        self.checksum
    }

    pub(in super::super) fn encoded_eq(
        &self,
        other: &Self,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<bool> {
        let _io = self.source.io()?;
        if self.encoded_bytes != other.encoded_bytes || self.checksum != other.checksum {
            return Ok(false);
        }
        let _scratch = memory.spool.reserve(2 * SPOOL_BUFFER_BYTES)?;
        let mut left = RangeReader {
            file: &self.source.file,
            offset: self.offset,
            remaining: self.encoded_bytes,
        };
        let mut right = RangeReader {
            file: &other.source.file,
            offset: other.offset,
            remaining: other.encoded_bytes,
        };
        let (mut a, mut b) = ([0; SPOOL_BUFFER_BYTES], [0; SPOOL_BUFFER_BYTES]);
        while left.remaining > 0 {
            checkpoint(task)?;
            let count = left.remaining.min(SPOOL_BUFFER_BYTES as u64) as usize;
            left.read_exact(&mut a[..count])?;
            right.read_exact(&mut b[..count])?;
            if a[..count] != b[..count] {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Compare canonical encoded bytes without materializing the staged body.
    pub(in super::super) fn require_document(
        &self,
        expected: &SearchDocument,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<()> {
        self.require_source(expected, memory, task)
    }
    pub(in super::super) fn require_source(
        &self,
        expected: &impl crate::document_encoding::RecordSource,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<()> {
        let _io = self.source.io()?;
        if self.body_is_raw {
            return self.require_binary_source(expected, memory, task);
        }
        if expected.encoded_len(Some(task))? as u64 != self.encoded_bytes {
            return Err(HawDBError::Execution(
                "staged document differs from expected document".into(),
            ));
        }
        let _scratch = memory.spool.reserve(2 * SPOOL_BUFFER_BYTES)?;
        let mut compare = EncodedComparison {
            input: RangeReader {
                file: &self.source.file,
                offset: self.offset,
                remaining: self.encoded_bytes,
            },
            task,
            buffer: [0; SPOOL_BUFFER_BYTES],
            digest: Crc32cHasher::new(),
            equal: true,
        };
        expected.write_encoded(&mut compare)?;
        if compare.input.remaining != 0 || compare.digest.finish() != self.checksum {
            return Err(HawDBError::Storage(
                "immutable spool record checksum changed".into(),
            ));
        }
        if !compare.equal {
            return Err(HawDBError::Execution(
                "staged document differs from expected document".into(),
            ));
        }
        Ok(())
    }

    fn require_binary_source(
        &self,
        expected: &impl crate::document_encoding::RecordSource,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<()> {
        let actual_header = self.header.header();
        let expected_header = expected.header();
        let embeddings_match = match (actual_header.embedding, expected_header.embedding) {
            (None, None) => true,
            (Some(left), Some(right)) => {
                left.len() == right.len()
                    && left
                        .iter()
                        .zip(right.iter())
                        .all(|(a, b)| a.to_bits() == b.to_bits())
            }
            _ => false,
        };
        if actual_header.id != expected_header.id
            || actual_header.title != expected_header.title
            || actual_header.metadata != expected_header.metadata
            || !embeddings_match
            || expected.raw_content_len(Some(task))? != Some(self.body_bytes)
        {
            return Err(HawDBError::Execution(
                "staged document differs from expected document".into(),
            ));
        }
        let _scratch = memory.spool.reserve(2 * SPOOL_BUFFER_BYTES)?;
        let mut compare = EncodedComparison {
            input: RangeReader {
                file: &self.source.file,
                offset: self.body_offset,
                remaining: self.body_bytes,
            },
            task,
            buffer: [0; SPOOL_BUFFER_BYTES],
            digest: Crc32cHasher::new(),
            equal: true,
        };
        if let Some(result) = expected.write_raw_content(&mut compare) {
            result?;
        } else {
            return Err(HawDBError::Execution(
                "staged document differs from expected document".into(),
            ));
        }
        if compare.input.remaining != 0 {
            return Err(HawDBError::Storage(
                "immutable spool record body truncated".into(),
            ));
        }
        if !compare.equal {
            return Err(HawDBError::Execution(
                "staged document differs from expected document".into(),
            ));
        }
        Ok(())
    }

    fn body(&self) -> Result<RangeReader<'_>> {
        let remaining = if self.body_is_raw {
            self.body_bytes
        } else {
            self.body_bytes
                .checked_mul(2)
                .ok_or_else(|| HawDBError::Storage("spool body extent overflow".into()))?
        };
        Ok(RangeReader {
            file: &self.source.file,
            offset: self.body_offset,
            remaining,
        })
    }
}

struct EncodedComparison<'a> {
    input: RangeReader<'a>,
    task: &'a RuntimeTaskContext,
    buffer: [u8; SPOOL_BUFFER_BYTES],
    digest: Crc32cHasher,
    equal: bool,
}
impl Write for EncodedComparison<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        for part in bytes.chunks(SPOOL_BUFFER_BYTES) {
            checkpoint(self.task).map_err(io::Error::other)?;
            self.input.read_exact(&mut self.buffer[..part.len()])?;
            self.digest.update(&self.buffer[..part.len()]);
            self.equal &= part == &self.buffer[..part.len()];
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl DocumentSource for SpoolRecord {
    fn id(&self) -> &str {
        &self.header.id
    }

    fn admit_source(&self, config: LexicalProjectionConfig) -> Result<()> {
        crate::lexical_projection::source::admit_streamed_source(
            self.header(),
            self.body_bytes,
            config,
        )
    }

    fn visit_tokens(
        &self,
        analyzer: &SearchAnalyzerLexicon,
        control: Control<'_>,
        emit: &mut dyn FnMut(u8, usize, Term, TokenOccurrence) -> Result<()>,
    ) -> Result<()> {
        if self.body_is_raw {
            let mut input = self.body()?;
            return crate::lexical_projection::source::visit_streamed_source(
                self.header(),
                &mut input,
                self.body_bytes,
                analyzer,
                control,
                emit,
            );
        }
        let memory = control.memory.ok_or_else(|| {
            HawDBError::Execution("streamed analysis requires memory admission".into())
        })?;
        let scratch = memory.spool().reserve(SPOOL_BUFFER_BYTES)?;
        let mut input = HexReader {
            input: self.body()?,
            buffer: [0; SPOOL_BUFFER_BYTES],
            position: 0,
            filled: 0,
            _memory: scratch,
        };
        crate::lexical_projection::source::visit_streamed_source(
            self.header(),
            &mut input,
            self.body_bytes,
            analyzer,
            control,
            emit,
        )
    }
}

struct HexReader<R> {
    input: R,
    buffer: [u8; SPOOL_BUFFER_BYTES],
    position: usize,
    filled: usize,
    _memory: QueryMemoryLease,
}

impl<R: Read> HexReader<R> {
    fn next(&mut self) -> io::Result<Option<u8>> {
        if self.position == self.filled {
            self.filled = self.input.read(&mut self.buffer)?;
            self.position = 0;
            if self.filled == 0 {
                return Ok(None);
            }
        }
        let value = self.buffer[self.position];
        self.position += 1;
        Ok(Some(value))
    }
}

impl<R: Read> Read for HexReader<R> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        for (index, slot) in output.iter_mut().enumerate() {
            let Some(high) = self.next()? else {
                return Ok(index);
            };
            let low = self.next()?.ok_or_else(|| {
                io::Error::new(io::ErrorKind::UnexpectedEof, "odd spool body hex length")
            })?;
            let pair = [high, low];
            *slot = std::str::from_utf8(&pair)
                .ok()
                .and_then(|raw| u8::from_str_radix(raw, 16).ok())
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid spool body hex")
                })?;
        }
        Ok(output.len())
    }
}

struct BodyRange {
    source: Shared<SourceFile>,
    offset: u64,
    remaining: u64,
}

impl Read for BodyRange {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let _io = self.source.io().map_err(io::Error::other)?;
        let mut range = RangeReader {
            file: &self.source.file,
            offset: self.offset,
            remaining: self.remaining,
        };
        let count = range.read(output)?;
        self.offset = range.offset;
        self.remaining = range.remaining;
        Ok(count)
    }
}

enum BodyReader {
    Raw(BodyRange),
    Hex(Box<HexReader<BodyRange>>),
}

impl Read for BodyReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Raw(reader) => reader.read(output),
            Self::Hex(reader) => reader.read(output),
        }
    }
}

impl SpoolRecord {
    pub(in super::super) fn into_body(self) -> Result<(AdmittedHeader, impl Read, u64)> {
        if self.body_is_raw {
            return Ok((
                self.header,
                BodyReader::Raw(BodyRange {
                    source: self.source,
                    offset: self.body_offset,
                    remaining: self.body_bytes,
                }),
                self.body_bytes,
            ));
        }
        let scratch = self
            .memory
            .spool
            .reserve(size_of::<HexReader<BodyRange>>())?;
        let remaining = self
            .body_bytes
            .checked_mul(2)
            .ok_or_else(|| HawDBError::Storage("spool body extent overflow".into()))?;
        Ok((
            self.header,
            BodyReader::Hex(Box::new(HexReader {
                input: BodyRange {
                    source: self.source,
                    offset: self.body_offset,
                    remaining,
                },
                buffer: [0; SPOOL_BUFFER_BYTES],
                position: 0,
                filled: 0,
                _memory: scratch,
            })),
            self.body_bytes,
        ))
    }
}

/// One admitted header per source, with bodies retained only in private files.
pub(in super::super) struct SpoolCursor {
    source: Shared<SourceFile>,
    offset: u64,
    length: u64,
    ordinal: usize,
    document_count: usize,
    max_record_bytes: u64,
    max_metadata_fields: usize,
    previous: Option<(String, QueryMemoryLease)>,
    memory: BuildMemory,
    task: RuntimeTaskContext,
    _memory: QueryMemoryLease,
}

impl SpoolCursor {
    pub(in super::super) fn length(&self) -> u64 {
        self.length
    }
    pub(in super::super) fn read_exact_at(&self, offset: u64, bytes: &mut [u8]) -> Result<()> {
        let _io = self.source.io()?;
        if offset
            .checked_add(bytes.len() as u64)
            .is_none_or(|end| end > self.length)
        {
            return Err(HawDBError::Storage(
                "spool extent is outside its admitted file".into(),
            ));
        }
        let mut input = RangeReader {
            file: &self.source.file,
            offset,
            remaining: bytes.len() as u64,
        };
        input.read_exact(bytes)?;
        Ok(())
    }
    pub(in super::super) fn record_at(&self, start: u64, end: u64) -> Result<SpoolRecord> {
        if start < SPOOL_HEADER.len() as u64 || end < start || end > self.length {
            return Err(HawDBError::Storage("invalid spool record range".into()));
        }
        let mut cursor = Self {
            source: self.source.clone(),
            offset: start,
            length: end,
            ordinal: 0,
            document_count: 1,
            max_record_bytes: self.max_record_bytes,
            max_metadata_fields: self.max_metadata_fields,
            previous: None,
            memory: self.memory.clone(),
            task: self.task.clone(),
            _memory: self.memory.spool.reserve(size_of::<Self>())?,
        };
        cursor
            .next()?
            .ok_or_else(|| HawDBError::Storage("missing spool record".into()))
    }

    pub(in super::super) fn position(&self) -> u64 {
        self.offset
    }

    pub(in super::super) fn next(&mut self) -> Result<Option<SpoolRecord>> {
        let _io = self.source.io()?;
        checkpoint(&self.task)?;
        if self.ordinal == self.document_count {
            if self.offset != self.length {
                return Err(HawDBError::Storage("spool has trailing records".into()));
            }
            return Ok(None);
        }
        let input = RangeReader {
            file: &self.source.file,
            offset: self.offset,
            remaining: self.length.saturating_sub(self.offset),
        };
        #[cfg(test)]
        let mut input = read_evidence::track_reads(input);
        #[cfg(not(test))]
        let mut input = input;
        let mut frame = [0; 16];
        input.read_exact(&mut frame)?;
        let length = u64::from_le_bytes(frame[..8].try_into().unwrap());
        let checksum = u64::from_le_bytes(frame[8..].try_into().unwrap());
        if length == 0 || length > self.max_record_bytes {
            return Err(HawDBError::Storage("spool record exceeds admission".into()));
        }
        let size = usize::try_from(length)
            .map_err(|_| HawDBError::Storage("spool record length exceeds usize".into()))?;
        let offset = self
            .offset
            .checked_add(SPOOL_FRAME_HEADER_BYTES)
            .ok_or_else(|| HawDBError::Storage("spool offset overflow".into()))?;
        let end = offset
            .checked_add(length)
            .filter(|end| *end <= self.length)
            .ok_or_else(|| {
                HawDBError::Storage("spool record is truncated or its extent overflows".into())
            })?;
        let decoded = decoding::read_record_admitted(
            &mut input,
            size,
            checksum,
            self.ordinal,
            &self.memory,
            self.max_metadata_fields,
            &self.task,
        )?;
        let header = decoded.header;
        if self
            .previous
            .as_ref()
            .is_some_and(|previous| previous.0 >= header.id)
        {
            return Err(HawDBError::Storage(
                "spool documents are not strictly ordered".into(),
            ));
        }
        let id_memory = self.memory.retained.reserve(header.id.len())?;
        self.previous = Some((header.id.clone(), id_memory));
        let record_memory = self.memory.retained.reserve(size_of::<SpoolRecord>())?;
        let body_offset = offset
            .checked_add(decoded.body_offset)
            .ok_or_else(|| HawDBError::Storage("spool body offset overflow".into()))?;
        self.offset = end;
        self.ordinal += 1;
        Ok(Some(SpoolRecord {
            header,
            source: self.source.clone(),
            offset,
            encoded_bytes: length,
            checksum,
            body_offset,
            body_bytes: decoded.body_bytes,
            body_is_raw: decoded.body_is_raw,
            digest_bytes: decoded.digest_bytes,
            digest_checksum: decoded.digest_checksum,
            memory: self.memory.clone(),
            task: self.task.clone(),
            _memory: record_memory,
        }))
    }
}

impl SpoolSource<'_> {
    pub(in super::super) fn range_cursor_with_memory(
        &self,
        start: u64,
        end: u64,
        documents: usize,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<SpoolCursor> {
        let mut cursor = self.cursor_with_memory(memory, task)?;
        if start < SPOOL_HEADER.len() as u64 || end < start || end > cursor.length {
            return Err(HawDBError::Storage("invalid initial spool range".into()));
        }
        cursor.offset = start;
        cursor.length = end;
        cursor.document_count = documents;
        Ok(cursor)
    }

    pub(in super::super) fn cursor(&self, task: &RuntimeTaskContext) -> Result<SpoolCursor> {
        self.cursor_with_memory(&self.memory, task)
    }

    pub(in super::super) fn cursor_with_memory(
        &self,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<SpoolCursor> {
        checkpoint(task)?;
        let cursor_memory = memory.spool.reserve(size_of::<SpoolCursor>())?;
        let source = match &self.held {
            Some(held) => held.0.clone(),
            None => {
                let shared_memory = memory
                    .spool
                    .reserve(size_of::<SourceFile>() + 2 * size_of::<usize>())?;
                let file = super::super::io::GenerationIo::new(memory, task)
                    .native(&[self.path], || File::open(self.path))??;
                let length = file.metadata()?.len();
                Shared::new(SourceFile {
                    file,
                    length,
                    has_io_task: std::sync::atomic::AtomicBool::new(false),
                    io_task: std::sync::Mutex::new(None),
                    _memory: shared_memory,
                })
            }
        };
        let length = source.length;
        let _io = source.io()?;
        let input = source.range()?;
        #[cfg(test)]
        let mut input = read_evidence::track(input);
        #[cfg(not(test))]
        let mut input = input;
        let mut header = [0; 8];
        input.read_exact(&mut header)?;
        if &header != SPOOL_HEADER {
            return Err(HawDBError::Storage("invalid search spool header".into()));
        }
        Ok(SpoolCursor {
            source,
            offset: SPOOL_HEADER.len() as u64,
            length,
            ordinal: 0,
            document_count: self.document_count,
            max_record_bytes: self.max_record_bytes,
            max_metadata_fields: self.max_metadata_fields,
            previous: None,
            memory: memory.clone(),
            task: task.clone(),
            _memory: cursor_memory,
        })
    }
}

impl SpoolSource<'_> {
    pub(in super::super) fn scan_records(
        &self,
        task: &RuntimeTaskContext,
        consumer: &mut dyn FnMut(u64, SpoolRecord) -> Result<()>,
    ) -> Result<()> {
        let mut cursor = self.cursor(task)?;
        let mut ordinal = 0u64;
        while let Some(record) = cursor.next()? {
            consumer(ordinal, record)?;
            ordinal += 1;
        }
        Ok(())
    }
}

impl crate::document_encoding::HeaderSource for SpoolRecord {
    fn header(&self) -> crate::document_encoding::Header<'_> {
        self.header.header()
    }
}

impl crate::document_encoding::RecordSource for SpoolRecord {
    fn encoded_len(&self, _: Option<&RuntimeTaskContext>) -> Result<usize> {
        usize::try_from(self.digest_bytes)
            .map_err(|_| HawDBError::Storage("spool record exceeds usize".into()))
    }
    fn write_encoded(&self, output: &mut impl Write) -> io::Result<()> {
        if !self.body_is_raw {
            return self
                .write_to(output, &self.memory, &self.task)
                .map_err(io::Error::other);
        }
        let _io = self.source.io().map_err(io::Error::other)?;
        let mut body = RangeReader {
            file: &self.source.file,
            offset: self.body_offset,
            remaining: self.body_bytes,
        };
        crate::document_encoding::streamed::write_record(
            output,
            self.header.header(),
            &mut body,
            crate::SearchDocumentBody {
                bytes: self.body_bytes,
                expected_checksum: None,
            },
            crate::analyzer_stream::Control {
                memory: Some(crate::analyzer_memory::Memory::Build(&self.memory)),
                task: Some(&self.task),
                ..Default::default()
            },
        )
        .map(|_| ())
        .map_err(io::Error::other)
    }
    fn raw_content_len(&self, _: Option<&RuntimeTaskContext>) -> Result<Option<u64>> {
        Ok(Some(self.body_bytes))
    }
    fn write_raw_content(&self, output: &mut impl Write) -> Option<io::Result<()>> {
        Some((|| {
            let _io = self.source.io().map_err(io::Error::other)?;
            let mut buffer = [0u8; SPOOL_BUFFER_BYTES];
            if self.body_is_raw {
                let mut reader = RangeReader {
                    file: &self.source.file,
                    offset: self.body_offset,
                    remaining: self.body_bytes,
                };
                while reader.remaining > 0 {
                    checkpoint(&self.task).map_err(io::Error::other)?;
                    let count = reader.read(&mut buffer)?;
                    if count == 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "spool raw body is truncated",
                        ));
                    }
                    output.write_all(&buffer[..count])?;
                }
            } else {
                let remaining = self
                    .body_bytes
                    .checked_mul(2)
                    .ok_or_else(|| io::Error::other("spool body extent overflow"))?;
                let _scratch = self
                    .memory
                    .spool
                    .reserve(SPOOL_BUFFER_BYTES)
                    .map_err(io::Error::other)?;
                let mut reader = HexReader {
                    input: RangeReader {
                        file: &self.source.file,
                        offset: self.body_offset,
                        remaining,
                    },
                    buffer: [0; SPOOL_BUFFER_BYTES],
                    position: 0,
                    filled: 0,
                    _memory: self.memory.spool.reserve(0).map_err(io::Error::other)?,
                };
                loop {
                    checkpoint(&self.task).map_err(io::Error::other)?;
                    let count = reader.read(&mut buffer)?;
                    if count == 0 {
                        break;
                    }
                    output.write_all(&buffer[..count])?;
                }
            }
            Ok(())
        })())
    }
}
