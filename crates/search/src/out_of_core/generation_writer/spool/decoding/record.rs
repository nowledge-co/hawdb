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

//! Validate an immutable frame while retaining only its bounded header.

use super::*;
use crate::analyzer_stream::{reader::utf8, Control};
use crate::build_memory::AdmittedHeader;
use crate::SearchDocumentHeader;

pub(in super::super) struct DecodedRecord {
    pub(in super::super) header: AdmittedHeader,
    pub(in super::super) body_offset: u64,
    pub(in super::super) body_bytes: u64,
    pub(in super::super) body_is_raw: bool,
    pub(in super::super) digest_bytes: u64,
    pub(in super::super) digest_checksum: u64,
}

pub(in super::super) fn read_record_admitted(
    reader: &mut impl Read,
    length: usize,
    expected_checksum: u64,
    ordinal: usize,
    memory: &BuildMemory,
    max_metadata_fields: usize,
    task: &RuntimeTaskContext,
) -> Result<DecodedRecord> {
    let admission = Admission::new(memory, max_metadata_fields, task)?;
    let _scratch = memory.spool.reserve(INPUT_BYTES)?;
    let mut frame = FrameReader {
        reader,
        unread: length,
        buffer: [0; INPUT_BYTES],
        position: 0,
        filled: 0,
        digest: Crc32cHasher::new(),
        ordinal,
        admission: Some(admission),
        consumed: 0,
    };
    let result = read_header(&mut frame, memory, task, length as u64, expected_checksum);
    frame.position = frame.filled;
    while frame.fill()? {
        frame.position = frame.filled;
    }
    if frame.digest.finish() != expected_checksum {
        return Err(frame.invalid("checksum mismatch"));
    }
    let (header, body_offset, body_bytes, body_is_raw, digest_bytes, digest_checksum) = result?;
    let admission = frame.admission.take().expect("admitted frame");
    // The existing admission owns every header string, vector and map entry.
    Ok(DecodedRecord {
        header: AdmittedHeader {
            header,
            _memory: admission.into_lease(),
        },
        body_offset,
        body_bytes,
        body_is_raw,
        digest_bytes,
        digest_checksum,
    })
}

fn read_header<R: Read>(
    frame: &mut FrameReader<'_, R>,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
    frame_len: u64,
    frame_checksum: u64,
) -> Result<(SearchDocumentHeader, u64, u64, bool, u64, u64)> {
    let mut prefix = [0u8; 4];
    for slot in &mut prefix {
        *slot = frame
            .next()?
            .ok_or_else(|| frame.invalid("invalid document prefix"))?;
    }
    if &prefix == crate::document_encoding::streamed::BINARY_SPOOL_RECORD_PREFIX {
        let id_len = frame.read_u32()? as usize;
        let id = frame.read_raw_string(id_len)?;
        let title_len = frame.read_u32()? as usize;
        let title = frame.read_raw_string(title_len)?;
        let body_len = frame.read_u64()?;
        if body_len > frame.remaining_bytes() {
            return Err(frame.invalid("body exceeds record length"));
        }
        let body_offset = frame.consumed;
        let mut body = BinaryBody {
            frame,
            remaining: body_len,
        };
        let visited = utf8::visit(
            &mut body,
            Control {
                memory: Some(crate::analyzer_memory::Memory::Build(memory)),
                task: Some(task),
                ..Control::default()
            },
            frame_len,
            |_| Ok(()),
        )?;
        if visited != body_len {
            return Err(frame.invalid("binary body length mismatch"));
        }
        let embedding = frame.binary_embedding()?;
        let metadata = frame.binary_metadata()?;
        let digest_bytes = frame.read_u64()?;
        let digest_checksum = frame.read_u64()?;
        frame.end()?;
        return Ok((
            SearchDocumentHeader {
                id,
                title,
                embedding,
                metadata,
            },
            body_offset,
            body_len,
            true,
            digest_bytes,
            digest_checksum,
        ));
    }
    if &prefix != b"doc\t" {
        return Err(frame.invalid("invalid document prefix"));
    }
    let id = frame.string_column()?;
    let title = frame.string_column()?;
    let body_offset = frame.consumed;
    let mut body = Body {
        frame,
        ended: false,
    };
    let body_bytes = utf8::visit(
        &mut body,
        Control {
            memory: Some(crate::analyzer_memory::Memory::Build(memory)),
            task: Some(task),
            ..Control::default()
        },
        frame_len / 2,
        |_| Ok(()),
    )?;
    let embedding = frame.embedding()?;
    let metadata = frame.metadata()?;
    Ok((
        SearchDocumentHeader {
            id,
            title,
            embedding,
            metadata,
        },
        body_offset,
        body_bytes,
        false,
        frame_len,
        frame_checksum,
    ))
}

struct BinaryBody<'a, 'frame, R> {
    frame: &'a mut FrameReader<'frame, R>,
    remaining: u64,
}

impl<R: Read> Read for BinaryBody<'_, '_, R> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 || output.is_empty() {
            return Ok(0);
        }
        let take = (self.remaining.min(output.len() as u64)) as usize;
        self.frame
            .read_exact_bytes(&mut output[..take])
            .map_err(io::Error::other)?;
        self.remaining -= take as u64;
        Ok(take)
    }
}

struct Body<'a, 'frame, R> {
    frame: &'a mut FrameReader<'frame, R>,
    ended: bool,
}

impl<R: Read> Read for Body<'_, '_, R> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if self.ended {
            return Ok(0);
        }
        for (index, slot) in output.iter_mut().enumerate() {
            let next = self.frame.next().map_err(io::Error::other)?;
            if next == Some(b'\t') {
                self.ended = true;
                return Ok(index);
            }
            let high = next.ok_or_else(|| {
                io::Error::new(io::ErrorKind::UnexpectedEof, "missing body separator")
            })?;
            let low = self
                .frame
                .next()
                .map_err(io::Error::other)?
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::UnexpectedEof, "incomplete body hex pair")
                })?;
            let pair = [high, low];
            *slot = std::str::from_utf8(&pair)
                .ok()
                .and_then(|raw| u8::from_str_radix(raw, 16).ok())
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid body hex field")
                })?;
        }
        Ok(output.len())
    }
}
