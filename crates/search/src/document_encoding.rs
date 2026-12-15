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

use crate::{HawDBError, Result, SearchDocument};
use std::fmt::{self, Write};
use std::io;

mod header;
pub(crate) use header::{Header, HeaderSource, RecordSource};
mod segment;
pub(super) use segment::{SegmentEncoding, SegmentKind};
mod descriptor;
pub(crate) use descriptor::DecodedDescriptor;
pub(super) use descriptor::{write_segment_to, DescriptorEncoding};

pub(crate) const HEX_BUFFER_BYTES: usize = 8192;

const SINK_BUFFER_BYTES: usize = 4096;

struct IoSink<'a, W> {
    writer: &'a mut W,
    error: Option<io::Error>,
    remaining: usize,
    buffer: [u8; SINK_BUFFER_BYTES],
    buffered: usize,
}

impl<'a, W: io::Write> IoSink<'a, W> {
    fn new(writer: &'a mut W, remaining: usize) -> Self {
        Self {
            writer,
            error: None,
            remaining,
            buffer: [0; SINK_BUFFER_BYTES],
            buffered: 0,
        }
    }

    fn write_checked(mut self, encode: impl FnOnce(&mut Self) -> fmt::Result) -> io::Result<()> {
        encode(&mut self).map_err(|_| {
            self.error.take().unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "search document formatting failed",
                )
            })
        })?;
        self.flush_buffer().map_err(|_| {
            self.error.take().unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "search document formatting failed",
                )
            })
        })?;
        if self.remaining != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "search document encoding did not fill its admitted length",
            ));
        }
        Ok(())
    }

    fn flush_buffer(&mut self) -> fmt::Result {
        if self.buffered == 0 {
            return Ok(());
        }
        self.writer
            .write_all(&self.buffer[..self.buffered])
            .map_err(|error| {
                self.error = Some(error);
                fmt::Error
            })?;
        self.buffered = 0;
        Ok(())
    }

    fn bytes(&mut self, bytes: &[u8]) -> fmt::Result {
        if bytes.len() > self.remaining {
            self.error = Some(io::Error::new(
                io::ErrorKind::InvalidData,
                "search document encoding exceeded its admitted length",
            ));
            return Err(fmt::Error);
        }
        if bytes.len() <= self.buffer.len() - self.buffered {
            self.buffer[self.buffered..self.buffered + bytes.len()].copy_from_slice(bytes);
            self.buffered += bytes.len();
        } else {
            self.flush_buffer()?;
            if bytes.len() >= self.buffer.len() {
                self.writer.write_all(bytes).map_err(|error| {
                    self.error = Some(error);
                    fmt::Error
                })?;
            } else {
                self.buffer[..bytes.len()].copy_from_slice(bytes);
                self.buffered = bytes.len();
            }
        }
        self.remaining -= bytes.len();
        Ok(())
    }
}

impl<W: io::Write> Write for IoSink<'_, W> {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.bytes(value.as_bytes())
    }
}

impl<W: io::Write> DocumentSink for IoSink<'_, W> {
    fn write_hex(&mut self, value: &str) -> fmt::Result {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut buffer = [0u8; HEX_BUFFER_BYTES];
        for input in value.as_bytes().chunks(HEX_BUFFER_BYTES / 2) {
            for (byte, output) in input.iter().zip(buffer.as_chunks_mut::<2>().0.iter_mut()) {
                output[0] = HEX[usize::from(byte >> 4)];
                output[1] = HEX[usize::from(byte & 15)];
            }
            self.bytes(&buffer[..input.len() * 2])?;
        }
        Ok(())
    }
}

// Counting, streaming and materializing share the wire grammar. Hex fields can
// be sized without scanning their bytes or allocating an encoded string.
trait DocumentSink: Write {
    fn write_hex(&mut self, value: &str) -> fmt::Result;
}

struct CheckedSink<'a, S> {
    sink: &'a mut S,
    task: Option<&'a hawdb_core::RuntimeTaskContext>,
    checkpoint_budget: usize,
}

impl<'a, S> CheckedSink<'a, S> {
    fn new(sink: &'a mut S, task: Option<&'a hawdb_core::RuntimeTaskContext>) -> Self {
        Self {
            sink,
            task,
            checkpoint_budget: 0,
        }
    }

    fn checkpoint(&mut self, bytes: usize) -> fmt::Result {
        if self.checkpoint_budget > bytes {
            self.checkpoint_budget -= bytes;
            return Ok(());
        }
        self.checkpoint_budget = SINK_BUFFER_BYTES;
        self.task
            .map_or(Ok(()), crate::build_control::checkpoint)
            .map_err(|_| fmt::Error)
    }
}

impl<S: Write> Write for CheckedSink<'_, S> {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.checkpoint(value.len())?;
        self.sink.write_str(value)
    }
}

impl<S: DocumentSink> DocumentSink for CheckedSink<'_, S> {
    fn write_hex(&mut self, value: &str) -> fmt::Result {
        self.checkpoint(value.len().saturating_mul(2))?;
        self.sink.write_hex(value)
    }
}

struct DigestSink {
    digest: hawdb_integrity::Crc32cHasher,
    bytes: u64,
    buffer: [u8; SINK_BUFFER_BYTES],
    buffered: usize,
}

impl DigestSink {
    fn new() -> Self {
        Self {
            digest: hawdb_integrity::Crc32cHasher::new(),
            bytes: 0,
            buffer: [0; SINK_BUFFER_BYTES],
            buffered: 0,
        }
    }

    fn push_bytes(&mut self, bytes: &[u8]) {
        self.bytes += bytes.len() as u64;
        if bytes.len() <= self.buffer.len() - self.buffered {
            self.buffer[self.buffered..self.buffered + bytes.len()].copy_from_slice(bytes);
            self.buffered += bytes.len();
            return;
        }
        if self.buffered > 0 {
            self.digest.update(&self.buffer[..self.buffered]);
            self.buffered = 0;
        }
        if bytes.len() >= self.buffer.len() {
            self.digest.update(bytes);
        } else {
            self.buffer[..bytes.len()].copy_from_slice(bytes);
            self.buffered = bytes.len();
        }
    }

    fn finish(mut self) -> (u64, u64) {
        if self.buffered > 0 {
            self.digest.update(&self.buffer[..self.buffered]);
        }
        (self.bytes, self.digest.finish())
    }
}

impl Write for DigestSink {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.push_bytes(value.as_bytes());
        Ok(())
    }
}

impl DocumentSink for DigestSink {
    fn write_hex(&mut self, value: &str) -> fmt::Result {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut buffer = [0u8; HEX_BUFFER_BYTES];
        for input in value.as_bytes().chunks(HEX_BUFFER_BYTES / 2) {
            for (byte, output) in input.iter().zip(buffer.as_chunks_mut::<2>().0.iter_mut()) {
                output[0] = HEX[usize::from(byte >> 4)];
                output[1] = HEX[usize::from(byte & 15)];
            }
            self.push_bytes(&buffer[..input.len() * 2]);
        }
        Ok(())
    }
}

impl DocumentSink for String {
    fn write_hex(&mut self, value: &str) -> fmt::Result {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for byte in value.bytes() {
            self.push(char::from(HEX[usize::from(byte >> 4)]));
            self.push(char::from(HEX[usize::from(byte & 15)]));
        }
        Ok(())
    }
}

#[derive(Default)]
struct EncodedLength(usize);

impl Write for EncodedLength {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.0 = self.0.checked_add(value.len()).ok_or(fmt::Error)?;
        Ok(())
    }
}

impl DocumentSink for EncodedLength {
    fn write_hex(&mut self, value: &str) -> fmt::Result {
        let bytes = value.len().checked_mul(2).ok_or(fmt::Error)?;
        self.0 = self.0.checked_add(bytes).ok_or(fmt::Error)?;
        Ok(())
    }
}

fn write_document(sink: &mut impl DocumentSink, document: &SearchDocument) -> fmt::Result {
    write_document_parts(sink, document.header(), &document.content)
}

fn write_document_parts(
    sink: &mut impl DocumentSink,
    header: Header<'_>,
    content: &str,
) -> fmt::Result {
    write_document_prefix(sink, header.id, header.title)?;
    sink.write_hex(content)?;
    write_document_suffix(sink, header.embedding, header.metadata)
}

fn write_document_prefix(sink: &mut impl DocumentSink, id: &str, title: &str) -> fmt::Result {
    sink.write_str("doc\t")?;
    sink.write_hex(id)?;
    sink.write_char('\t')?;
    sink.write_hex(title)?;
    sink.write_char('\t')
}

fn write_document_suffix(
    sink: &mut impl DocumentSink,
    embedding: Option<&[f32]>,
    metadata: &std::collections::BTreeMap<String, String>,
) -> fmt::Result {
    sink.write_char('\t')?;
    write_embedding(sink, embedding)?;
    sink.write_char('\t')?;
    write_metadata(sink, metadata)?;
    sink.write_char('\n')
}

fn write_embedding(sink: &mut impl DocumentSink, embedding: Option<&[f32]>) -> fmt::Result {
    for (index, value) in embedding.iter().copied().flatten().enumerate() {
        if index != 0 {
            sink.write_char(',')?;
        }
        write!(sink, "{value}")?;
    }
    Ok(())
}

fn write_metadata(
    sink: &mut impl DocumentSink,
    metadata: &std::collections::BTreeMap<String, String>,
) -> fmt::Result {
    for (index, (key, value)) in metadata.iter().enumerate() {
        if index != 0 {
            sink.write_char(';')?;
        }
        sink.write_hex(key)?;
        sink.write_char('=')?;
        sink.write_hex(value)?;
    }
    Ok(())
}

pub(super) struct DocumentEncoding<'a> {
    document: &'a SearchDocument,
    bytes: usize,
}

impl<'a> DocumentEncoding<'a> {
    #[cfg(test)]
    pub(super) fn new(document: &'a SearchDocument) -> Result<Self> {
        Self::new_with_context(document, None)
    }

    pub(super) fn new_with_context(
        document: &'a SearchDocument,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Self> {
        let mut length = EncodedLength::default();
        write_document(&mut CheckedSink::new(&mut length, task), document).map_err(|_| {
            if let Some(error) = task.and_then(|task| crate::build_control::checkpoint(task).err())
            {
                return error;
            }
            HawDBError::Storage("search document encoded size overflow".to_string())
        })?;
        Ok(Self {
            document,
            bytes: length.0,
        })
    }

    pub(crate) fn digest_parts(
        header: Header<'_>,
        content: &str,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<(u64, u64)> {
        let mut sink = DigestSink::new();
        write_document_parts(&mut CheckedSink::new(&mut sink, task), header, content).map_err(
            |_| {
                if let Some(error) =
                    task.and_then(|task| crate::build_control::checkpoint(task).err())
                {
                    return error;
                }
                HawDBError::Storage("search document digest formatting failed".to_string())
            },
        )?;
        Ok(sink.finish())
    }

    pub(super) fn len(&self) -> usize {
        self.bytes
    }

    pub(super) fn write_to(&self, writer: &mut impl io::Write) -> io::Result<()> {
        #[cfg(test)]
        STREAMING_ATTEMPTS.set(STREAMING_ATTEMPTS.get() + 1);
        IoSink::new(writer, self.bytes).write_checked(|sink| write_document(sink, self.document))
    }

    #[cfg(test)]
    pub(super) fn encode(self) -> Result<String> {
        ENCODING_ATTEMPTS.set(ENCODING_ATTEMPTS.get() + 1);
        let mut record = String::new();
        record.try_reserve_exact(self.bytes).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("cannot allocate search document record: {error}"))
            })
        })?;
        write_document(&mut record, self.document).expect("writing to a String cannot fail");
        debug_assert_eq!(record.len(), self.bytes);
        Ok(record)
    }
}

pub(super) fn encode_search_document_line(document: &SearchDocument) -> String {
    #[cfg(test)]
    ENCODING_ATTEMPTS.set(ENCODING_ATTEMPTS.get() + 1);
    let mut record = String::new();
    write_document(&mut record, document).expect("writing to a String cannot fail");
    record
}

#[cfg(test)]
thread_local! {
    pub(super) static ENCODING_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static STREAMING_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use tests::legacy_encode;

#[cfg(test)]
mod io_tests;

pub(crate) mod streamed;
