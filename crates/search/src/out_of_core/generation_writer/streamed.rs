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

use super::*;
use crate::analyzer_stream::Control;
use crate::build_memory::AdmittedHeader;
use crate::document_encoding::streamed;
use crate::{SearchDocumentBody, SearchDocumentHeader};
use std::cell::RefCell;
use std::io::{self, Read, Seek};

impl SearchOutOfCoreGenerationWriter {
    /// Captures one UTF-8 body exactly once into this private generation.
    ///
    /// The caller pins the source version and owns source-reader I/O admission.
    /// Output releases its wave before invoking the reader, so a governed source
    /// can share a one-slot governor. Declared length and the
    /// optional CRC32c checksum are verified before accepting the record. Input,
    /// cancellation or admission failures poison the writer; no partial record
    /// can be published. The caller retains no body-sized allocation obligation.
    pub fn push_reader(
        &mut self,
        header: SearchDocumentHeader,
        body: impl Read,
        source: SearchDocumentBody,
    ) -> Result<()> {
        if self.poisoned {
            return Err(HawDBError::Storage(
                "search generation writer is poisoned after an earlier input failure".into(),
            ));
        }
        let header =
            match checkpoint(&self.task_context).and_then(|()| self.memory.admit_header(header)) {
                Ok(header) => header,
                Err(error) => {
                    self.poisoned = true;
                    return Err(error);
                }
            };
        self.push_admitted_reader(header, body, source)
    }

    pub(super) fn push_admitted_reader(
        &mut self,
        header: AdmittedHeader,
        mut body: impl Read,
        source: SearchDocumentBody,
    ) -> Result<()> {
        if self.poisoned {
            return Err(HawDBError::Storage(
                "search generation writer is poisoned after an earlier input failure".into(),
            ));
        }
        let result = (|| {
            checkpoint(&self.task_context)?;
            crate::lexical_projection::source::admit_streamed_source(
                header.header(),
                source.bytes,
                LexicalProjectionConfig {
                    max_document_source_bytes: self.options.lexical_max_document_source_bytes,
                    ..LexicalProjectionConfig::default()
                },
            )?;
            let binary_spool = self.options.storage_format()
                != super::super::SearchOutOfCoreStorageFormat::Compatible;
            let record_bytes = if binary_spool {
                streamed::binary_record_len(header.header(), source.bytes)?
            } else {
                streamed::record_len(header.header(), source.bytes)?
            };
            let prepared = self.prepare_record(header.header(), record_bytes)?;
            let spool = self.spool.as_mut().ok_or_else(|| {
                HawDBError::Storage("search generation spool is already closed".into())
            })?;
            let receipt = {
                let io = StreamIo {
                    task: &self.task_context,
                    governed: self.memory.host_admission.is_some(),
                    wave: RefCell::new(StreamWave::Idle),
                };
                let mut output = Output { spool, io: &io };
                let mut input = Input {
                    body: &mut body,
                    io: &io,
                };
                let control = Control {
                    memory: Some(crate::analyzer_memory::Memory::Build(&self.memory)),
                    task: Some(&self.task_context),
                    ..Control::default()
                };
                if binary_spool {
                    let mut emb_scratch = Vec::new();
                    let digest_emb = super::spool::canonical_digest_embedding(
                        header.header().embedding,
                        self.options.vector_quantization,
                        &mut emb_scratch,
                    );
                    streamed::write_binary_frame_with_digest_embedding(
                        &mut output,
                        header.header(),
                        &mut input,
                        source,
                        self.options.max_record_bytes.get(),
                        control,
                        Some(digest_emb),
                    )?
                } else {
                    streamed::write_frame(
                        &mut output,
                        header.header(),
                        &mut input,
                        source,
                        self.options.max_record_bytes.get(),
                        control,
                    )?
                }
            };
            checkpoint(&self.task_context)?;
            self.documents_digest
                .add_record(receipt.checksum, receipt.bytes);
            self.needs_chinese_analyzer |= receipt.needs_chinese
                || std::iter::once((header.title.as_str(), 1))
                    .chain(crate::analyzer_stream::metadata_token_fields(
                        &header.metadata,
                    ))
                    .any(|(text, _)| text.chars().any(crate::cjk_tokenizer::is_han_search_char));
            self.commit_record(header.header, record_bytes, prepared);
            Ok(())
        })();
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }
}

// Header, payload and checksum writes share admission between reader calls.
// The source reader is host code and may acquire its own wave, including from
// this same one-slot governor; it must never run while output occupies it.
enum StreamWave {
    Idle,
    Admitted {
        _permit: Option<Box<dyn hawdb_core::RuntimeIoWavePermit>>,
    },
}
struct StreamIo<'task> {
    task: &'task RuntimeTaskContext,
    governed: bool,
    wave: RefCell<StreamWave>,
}
impl StreamIo<'_> {
    fn enter(&self) -> io::Result<()> {
        let mut wave = self.wave.borrow_mut();
        if matches!(*wave, StreamWave::Idle) {
            *wave = StreamWave::Admitted {
                _permit: crate::out_of_core::scratch_directory::io_scope(self.task, self.governed)
                    .map_err(io::Error::other)?,
            };
        }
        Ok(())
    }
    fn leave(&self) {
        *self.wave.borrow_mut() = StreamWave::Idle;
    }
}
struct Output<'a, 'task> {
    spool: &'a mut io_phase::Spool,
    io: &'a StreamIo<'task>,
}
impl Write for Output<'_, '_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.io.enter()?;
        self.spool.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.io.enter()?;
        self.spool.flush()
    }
}
impl Seek for Output<'_, '_> {
    fn seek(&mut self, position: io::SeekFrom) -> io::Result<u64> {
        self.io.enter()?;
        self.spool.seek(position)
    }
}
struct Input<'a, 'task, R> {
    body: &'a mut R,
    io: &'a StreamIo<'task>,
}
impl<R: Read> Read for Input<'_, '_, R> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.io.leave();
        self.body.read(bytes)
    }
}
