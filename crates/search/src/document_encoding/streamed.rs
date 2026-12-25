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

//! Capture a one-shot UTF-8 body in the existing spool wire grammar.

use super::*;
use crate::analyzer_stream::Control;
use hawdb_integrity::Crc32cHasher;
#[cfg(test)]
use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom, Write as IoWrite};

struct BufferedDigestWriter<'a, W> {
    output: &'a mut W,
    digest: Crc32cHasher,
    buffer: [u8; SINK_BUFFER_BYTES],
    buffered: usize,
}

impl<'a, W: IoWrite> BufferedDigestWriter<'a, W> {
    fn new(output: &'a mut W) -> Self {
        Self {
            output,
            digest: Crc32cHasher::new(),
            buffer: [0; SINK_BUFFER_BYTES],
            buffered: 0,
        }
    }

    fn write_bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.digest.update(bytes);
        if bytes.len() <= self.buffer.len() - self.buffered {
            self.buffer[self.buffered..self.buffered + bytes.len()].copy_from_slice(bytes);
            self.buffered += bytes.len();
            return Ok(());
        }
        self.flush_buffer()?;
        if bytes.len() >= self.buffer.len() {
            self.output.write_all(bytes)
        } else {
            self.buffer[..bytes.len()].copy_from_slice(bytes);
            self.buffered = bytes.len();
            Ok(())
        }
    }

    fn write_u32(&mut self, value: u32) -> io::Result<()> {
        self.write_bytes(&value.to_le_bytes())
    }

    fn write_u64(&mut self, value: u64) -> io::Result<()> {
        self.write_bytes(&value.to_le_bytes())
    }

    fn write_embedding(&mut self, embedding: Option<&[f32]>) -> io::Result<()> {
        match embedding {
            None => self.write_u32(0),
            Some(values) => {
                let tag = u32::try_from(values.len())
                    .ok()
                    .and_then(|count| count.checked_add(1))
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "embedding dimension overflows u32",
                        )
                    })?;
                self.write_u32(tag)?;
                let mut raw = [0u8; 1024];
                for chunk in values.chunks(raw.len() / 4) {
                    for (value, slot) in chunk.iter().zip(raw.as_chunks_mut::<4>().0) {
                        *slot = value.to_le_bytes();
                    }
                    self.write_bytes(&raw[..chunk.len() * 4])?;
                }
                Ok(())
            }
        }
    }

    fn finish(mut self) -> io::Result<u64> {
        self.flush_buffer()?;
        Ok(self.digest.finish())
    }

    fn flush_buffer(&mut self) -> io::Result<()> {
        if self.buffered == 0 {
            return Ok(());
        }
        self.output.write_all(&self.buffer[..self.buffered])?;
        self.buffered = 0;
        Ok(())
    }
}

pub(crate) const BINARY_SPOOL_RECORD_PREFIX: &[u8; 4] = b"bin\0";

pub(crate) fn binary_record_len(header: Header<'_>, body_bytes: u64) -> Result<u64> {
    let embedding_bytes = header
        .embedding
        .map_or(0u64, |values| (values.len() as u64).saturating_mul(4));
    let mut total = 4u64
        .checked_add(4)
        .and_then(|n| n.checked_add(header.id.len() as u64))
        .and_then(|n| n.checked_add(4))
        .and_then(|n| n.checked_add(header.title.len() as u64))
        .and_then(|n| n.checked_add(8))
        .and_then(|n| n.checked_add(body_bytes))
        .and_then(|n| n.checked_add(4))
        .and_then(|n| n.checked_add(embedding_bytes))
        .and_then(|n| n.checked_add(4))
        .ok_or_else(|| HawDBError::Storage("binary spool record length overflow".into()))?;
    for (key, value) in header.metadata {
        total = total
            .checked_add(8)
            .and_then(|n| n.checked_add(key.len() as u64))
            .and_then(|n| n.checked_add(value.len() as u64))
            .ok_or_else(|| HawDBError::Storage("binary spool record length overflow".into()))?;
    }
    total
        .checked_add(16)
        .ok_or_else(|| HawDBError::Storage("binary spool record length overflow".into()))
}

pub(crate) fn record_len(header: Header<'_>, body_bytes: u64) -> Result<u64> {
    let body_encoded = body_bytes
        .checked_mul(2)
        .and_then(|bytes| usize::try_from(bytes).ok())
        .ok_or_else(|| HawDBError::Storage("streamed document length overflow".into()))?;
    let mut length = EncodedLength::default();
    write_document_prefix(&mut length, header.id, header.title)
        .and_then(|()| write_document_suffix(&mut length, header.embedding, header.metadata))
        .map_err(|_| HawDBError::Storage("streamed document header length overflow".into()))?;
    length
        .0
        .checked_add(body_encoded)
        .map(|length| length as u64)
        .ok_or_else(|| HawDBError::Storage("streamed record length overflow".into()))
}

pub(crate) struct Receipt {
    pub(crate) bytes: u64,
    pub(crate) checksum: u64,
    pub(crate) needs_chinese: bool,
}

pub(crate) fn write_binary_frame_with_digest_embedding(
    output: &mut (impl IoWrite + Seek),
    header: Header<'_>,
    body: &mut impl Read,
    source: crate::SearchDocumentBody,
    max_record_bytes: u64,
    control: Control<'_>,
    digest_embedding: Option<Option<&[f32]>>,
) -> Result<Receipt> {
    let bytes = binary_record_len(header, source.bytes)?;
    if bytes > max_record_bytes {
        return Err(crate::build_control::ConfiguredBudgetRefusal {
            resource: hawdb_core::ResourceBudgetKind::SpillBytes,
            scope: hawdb_core::ResourceBudgetScope::Operator,
            owner: "search streamed record",
            requested: bytes,
            used: 0,
            budget: max_record_bytes,
            budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxRecordBytes,
            message: "streamed record exceeds encoded byte admission".into(),
        }
        .into_error());
    }
    control.check()?;
    let start = output.stream_position()?;
    output.write_all(&bytes.to_le_bytes())?;
    output.write_all(&0u64.to_le_bytes())?;
    let (frame_checksum, receipt) =
        write_binary_record(output, header, body, source, control, digest_embedding)?;
    let end = output.stream_position()?;
    control.check()?;
    let checksum_offset = start
        .checked_add(8)
        .ok_or_else(|| HawDBError::Storage("streamed frame offset overflow".into()))?;
    output.seek(SeekFrom::Start(checksum_offset))?;
    output.write_all(&frame_checksum.to_le_bytes())?;
    output.seek(SeekFrom::Start(end))?;
    control.check()?;
    Ok(receipt)
}

pub(crate) fn write_binary_record(
    output: &mut impl IoWrite,
    header: Header<'_>,
    body: &mut impl Read,
    source: crate::SearchDocumentBody,
    control: Control<'_>,
    digest_embedding: Option<Option<&[f32]>>,
) -> Result<(u64, Receipt)> {
    let _scratch = control
        .memory
        .map(|memory| memory.spool().reserve(HEX_BUFFER_BYTES))
        .transpose()?;
    if let Some(task) = control.task {
        crate::build_control::checkpoint(task)?;
    }
    let id_len = u32::try_from(header.id.len())
        .map_err(|_| HawDBError::Storage("document id length overflows u32".into()))?;
    let title_len = u32::try_from(header.title.len())
        .map_err(|_| HawDBError::Storage("document title length overflows u32".into()))?;
    let metadata_count = u32::try_from(header.metadata.len())
        .map_err(|_| HawDBError::Storage("document metadata count overflows u32".into()))?;

    let mut frame = BufferedDigestWriter::new(output);
    frame.write_bytes(BINARY_SPOOL_RECORD_PREFIX)?;
    frame.write_u32(id_len)?;
    frame.write_bytes(header.id.as_bytes())?;
    frame.write_u32(title_len)?;
    frame.write_bytes(header.title.as_bytes())?;
    frame.write_u64(source.bytes)?;

    let mut digest_sink = DigestSink::new();
    write_document_prefix(&mut digest_sink, header.id, header.title)
        .map_err(|_| io::Error::other("streamed digest prefix failed"))?;

    let mut body_checksum = Crc32cHasher::new();
    let mut needs_chinese = false;
    let read = crate::analyzer_stream::reader::utf8::visit(body, control, source.bytes, |text| {
        body_checksum.update(text.as_bytes());
        needs_chinese |= text.chars().any(crate::cjk_tokenizer::is_han_search_char);
        frame
            .write_bytes(text.as_bytes())
            .map_err(HawDBError::from)?;
        digest_sink
            .write_hex(text)
            .map_err(|_| io::Error::other("streamed digest body failed"))
            .map_err(HawDBError::from)
    })?;
    if read != source.bytes {
        return Err(HawDBError::Storage(
            "streamed source length mismatch".into(),
        ));
    }
    if source
        .expected_checksum
        .is_some_and(|expected| expected != body_checksum.finish())
    {
        return Err(HawDBError::Storage(
            "streamed source checksum mismatch".into(),
        ));
    }

    frame.write_embedding(header.embedding)?;
    frame.write_u32(metadata_count)?;
    for (key, value) in header.metadata {
        let key_len = u32::try_from(key.len())
            .map_err(|_| HawDBError::Storage("metadata key length overflows u32".into()))?;
        let val_len = u32::try_from(value.len())
            .map_err(|_| HawDBError::Storage("metadata value length overflows u32".into()))?;
        frame.write_u32(key_len)?;
        frame.write_bytes(key.as_bytes())?;
        frame.write_u32(val_len)?;
        frame.write_bytes(value.as_bytes())?;
    }

    write_document_suffix(
        &mut digest_sink,
        digest_embedding.unwrap_or(header.embedding),
        header.metadata,
    )
    .map_err(|_| io::Error::other("streamed digest suffix failed"))?;
    let (digest_bytes, digest_checksum) = digest_sink.finish();
    frame.write_u64(digest_bytes)?;
    frame.write_u64(digest_checksum)?;
    let frame_checksum = frame.finish()?;
    Ok((
        frame_checksum,
        Receipt {
            bytes: digest_bytes,
            checksum: digest_checksum,
            needs_chinese,
        },
    ))
}

pub(crate) fn write_binary_slice_frame(
    output: &mut impl IoWrite,
    header: Header<'_>,
    content: &str,
    digest_bytes: u64,
    digest_checksum: u64,
    task: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<()> {
    let binary_len = binary_record_len(header, content.len() as u64)?;
    let id_len = u32::try_from(header.id.len())
        .map_err(|_| HawDBError::Storage("document id length overflows u32".into()))?;
    let title_len = u32::try_from(header.title.len())
        .map_err(|_| HawDBError::Storage("document title length overflows u32".into()))?;
    let metadata_count = u32::try_from(header.metadata.len())
        .map_err(|_| HawDBError::Storage("document metadata count overflows u32".into()))?;

    let emit = |frame: &mut BufferedDigestWriter<'_, &mut dyn IoWrite>| -> io::Result<()> {
        frame.write_bytes(BINARY_SPOOL_RECORD_PREFIX)?;
        frame.write_u32(id_len)?;
        frame.write_bytes(header.id.as_bytes())?;
        frame.write_u32(title_len)?;
        frame.write_bytes(header.title.as_bytes())?;
        frame.write_u64(content.len() as u64)?;
        frame.write_bytes(content.as_bytes())?;
        frame.write_embedding(header.embedding)?;
        frame.write_u32(metadata_count)?;
        for (key, value) in header.metadata {
            let key_len = u32::try_from(key.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "metadata key overflows u32")
            })?;
            let val_len = u32::try_from(value.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "metadata val overflows u32")
            })?;
            frame.write_u32(key_len)?;
            frame.write_bytes(key.as_bytes())?;
            frame.write_u32(val_len)?;
            frame.write_bytes(value.as_bytes())?;
        }
        frame.write_u64(digest_bytes)?;
        frame.write_u64(digest_checksum)?;
        Ok(())
    };

    let mut sink = io::sink();
    let mut hash_sink: &mut dyn IoWrite = &mut sink;
    let mut hasher = BufferedDigestWriter::new(&mut hash_sink);
    emit(&mut hasher)?;
    let frame_checksum = hasher.finish()?;

    if let Some(task) = task {
        crate::build_control::checkpoint(task)?;
    }
    let mut checked = crate::build_control::CheckedWriter::new(output, task);
    checked.write_all(&binary_len.to_le_bytes())?;
    checked.write_all(&frame_checksum.to_le_bytes())?;
    let mut out_sink: &mut dyn IoWrite = &mut checked;
    let mut writer = BufferedDigestWriter::new(&mut out_sink);
    emit(&mut writer)?;
    let _ = writer.finish()?;
    Ok(())
}

pub(crate) fn write_frame(
    output: &mut (impl IoWrite + Seek),
    header: Header<'_>,
    body: &mut impl Read,
    source: crate::SearchDocumentBody,
    max_record_bytes: u64,
    control: Control<'_>,
) -> Result<Receipt> {
    let bytes = record_len(header, source.bytes)?;
    if bytes > max_record_bytes {
        return Err(crate::build_control::ConfiguredBudgetRefusal {
            resource: hawdb_core::ResourceBudgetKind::SpillBytes,
            scope: hawdb_core::ResourceBudgetScope::Operator,
            owner: "search streamed record",
            requested: bytes,
            used: 0,
            budget: max_record_bytes,
            budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxRecordBytes,
            message: "streamed record exceeds encoded byte admission".into(),
        }
        .into_error());
    }
    control.check()?;
    let start = output.stream_position()?;
    output.write_all(&bytes.to_le_bytes())?;
    output.write_all(&0u64.to_le_bytes())?;
    let receipt = write_record(output, header, body, source, control)?;
    let end = output.stream_position()?;
    control.check()?;
    let checksum_offset = start
        .checked_add(8)
        .ok_or_else(|| HawDBError::Storage("streamed frame offset overflow".into()))?;
    output.seek(SeekFrom::Start(checksum_offset))?;
    output.write_all(&receipt.checksum.to_le_bytes())?;
    output.seek(SeekFrom::Start(end))?;
    control.check()?;
    Ok(receipt)
}

pub(crate) fn write_record(
    output: &mut impl IoWrite,
    header: Header<'_>,
    body: &mut impl Read,
    source: crate::SearchDocumentBody,
    control: Control<'_>,
) -> Result<Receipt> {
    let bytes = record_len(header, source.bytes)?;
    let bytes = usize::try_from(bytes)
        .map_err(|_| HawDBError::Storage("streamed record exceeds usize".into()))?;
    let _scratch = control
        .memory
        .map(|memory| memory.spool().reserve(HEX_BUFFER_BYTES))
        .transpose()?;
    if let Some(task) = control.task {
        crate::build_control::checkpoint(task)?;
    }
    struct HashOnly<'a, W> {
        output: &'a mut W,
        digest: Crc32cHasher,
    }
    impl<W: IoWrite> IoWrite for HashOnly<'_, W> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let count = self.output.write(bytes)?;
            self.digest.update(&bytes[..count]);
            Ok(count)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.output.flush()
        }
    }
    let mut digest = HashOnly {
        output,
        digest: Crc32cHasher::new(),
    };
    let mut sink = IoSink::new(&mut digest, bytes);
    write_document_prefix(&mut sink, header.id, header.title).map_err(|_| {
        sink.error
            .take()
            .unwrap_or_else(|| io::Error::other("streamed header write failed"))
    })?;
    let mut body_checksum = Crc32cHasher::new();
    let mut needs_chinese = false;
    let read = crate::analyzer_stream::reader::utf8::visit(body, control, source.bytes, |text| {
        body_checksum.update(text.as_bytes());
        needs_chinese |= text.chars().any(crate::cjk_tokenizer::is_han_search_char);
        sink.write_hex(text)
            .map_err(|_| {
                sink.error
                    .take()
                    .unwrap_or_else(|| io::Error::other("streamed body write failed"))
            })
            .map_err(Into::into)
    })?;
    if read != source.bytes {
        return Err(HawDBError::Storage(
            "streamed source length mismatch".into(),
        ));
    }
    if source
        .expected_checksum
        .is_some_and(|expected| expected != body_checksum.finish())
    {
        return Err(HawDBError::Storage(
            "streamed source checksum mismatch".into(),
        ));
    }
    sink.write_checked(|sink| write_document_suffix(sink, header.embedding, header.metadata))?;
    Ok(Receipt {
        bytes: bytes as u64,
        checksum: digest.digest.finish(),
        needs_chinese,
    })
}

/// Streams raw UTF-8 body bytes directly to `output`, validating exact byte
/// length, UTF-8 validity, and optional CRC32C checksum without hex encoding.
pub(crate) fn write_raw_body(
    output: &mut impl IoWrite,
    body: &mut impl Read,
    source: crate::SearchDocumentBody,
    control: Control<'_>,
) -> Result<()> {
    if let Some(task) = control.task {
        crate::build_control::checkpoint(task)?;
    }
    let mut body_checksum = Crc32cHasher::new();
    let read = crate::analyzer_stream::reader::utf8::visit(body, control, source.bytes, |text| {
        body_checksum.update(text.as_bytes());
        output.write_all(text.as_bytes()).map_err(Into::into)
    })?;
    if read != source.bytes {
        return Err(HawDBError::Storage(
            "streamed source length mismatch".into(),
        ));
    }
    if source
        .expected_checksum
        .is_some_and(|expected| expected != body_checksum.finish())
    {
        return Err(HawDBError::Storage(
            "streamed source checksum mismatch".into(),
        ));
    }
    Ok(())
}

#[test]
fn streamed_frame_preserves_owned_wire_bytes_and_checksum() {
    let document = SearchDocument {
        id: "id\t\n".into(),
        title: "title".into(),
        content: "source\u{4e2d}\u{6587}\t\n".into(),
        embedding: Some(vec![0.5, -1.25, 0.0]),
        metadata: BTreeMap::from([("kind".into(), "memo".into())]),
    };
    let encoded = DocumentEncoding::new(&document).unwrap().encode().unwrap();
    let mut expected = Crc32cHasher::new();
    expected.update(encoded.as_bytes());
    let mut output = io::Cursor::new(Vec::new());
    let receipt = write_frame(
        &mut output,
        Header {
            id: &document.id,
            title: &document.title,
            embedding: document.embedding.as_deref(),
            metadata: &document.metadata,
        },
        &mut document.content.as_bytes(),
        crate::SearchDocumentBody {
            bytes: document.content.len() as u64,
            expected_checksum: None,
        },
        u64::MAX,
        Control::default(),
    )
    .unwrap();
    let (length, checksum) = (receipt.bytes, receipt.checksum);
    assert_eq!(length, encoded.len() as u64);
    assert_eq!(checksum, expected.finish());
    assert_eq!(&output.get_ref()[..8], &length.to_le_bytes());
    assert_eq!(&output.get_ref()[8..16], &checksum.to_le_bytes());
    assert_eq!(&output.get_ref()[16..], encoded.as_bytes());
    assert_eq!(output.position(), output.get_ref().len() as u64);
}

#[test]
fn rejected_encoded_length_never_reads_or_writes() {
    struct NoRead;
    impl Read for NoRead {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            panic!("source read before admission")
        }
    }
    for body_bytes in [32 * 1024 * 1024, u64::MAX] {
        let mut output = io::Cursor::new(Vec::new());
        let metadata = BTreeMap::new();
        assert!(write_frame(
            &mut output,
            Header {
                id: "id",
                title: "",
                embedding: None,
                metadata: &metadata
            },
            &mut NoRead,
            crate::SearchDocumentBody {
                bytes: body_bytes,
                expected_checksum: None
            },
            16 * 1024 * 1024,
            Control::default()
        )
        .is_err());
        assert!(output.get_ref().is_empty());
    }
}

#[test]
fn streamed_record_preserves_query_range_execution_refusal_without_cancellation() {
    struct RefusedBody;
    impl Read for RefusedBody {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other(HawDBError::Execution(
                "query range I/O admission refused".into(),
            )))
        }
    }
    let error = write_record(
        &mut io::sink(),
        Header {
            id: "memory:a",
            title: "",
            embedding: None,
            metadata: &BTreeMap::new(),
        },
        &mut RefusedBody,
        crate::SearchDocumentBody {
            bytes: 1,
            expected_checksum: None,
        },
        Control::default(),
    )
    .err()
    .expect("failed query input must not yield a record receipt");
    assert!(
        matches!(&error, HawDBError::Execution(message) if message == "query range I/O admission refused"),
        "{error:?}"
    );
}
