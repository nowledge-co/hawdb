// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
use super::backend::CompressionDecoder;
use super::backend::{self, CodecProgress, DecoderState, EncodeOperation, EncoderState};
use crate::background::CheckpointWorkContext;
use std::io;

const FRAME_MAGIC_BYTES: usize = 4;
const MAX_FRAME_HEADER_BYTES: usize = 18;

pub(super) struct CompressionContext {
    state: EncoderState,
    failed: bool,
}

impl CompressionContext {
    pub(super) fn new(level: i32, work: Option<&CheckpointWorkContext>) -> io::Result<Self> {
        Ok(Self {
            state: backend::selected()?.encoder(level, work)?,
            failed: false,
        })
    }

    pub(super) fn set_pledged_src_size(&mut self, bytes: u64) -> io::Result<()> {
        self.ready()?;
        let result = self.state.encoder.set_pledged_src_size(bytes);
        self.failed = result.is_err();
        result
    }

    fn ready(&self) -> io::Result<()> {
        if self.failed {
            Err(io::Error::other(
                "compression encoder requires reset after failure",
            ))
        } else {
            Ok(())
        }
    }

    pub(super) fn step(
        &mut self,
        input: &[u8],
        output: &mut [u8],
        operation: EncodeOperation,
    ) -> io::Result<CodecProgress> {
        self.ready()?;
        let result = self
            .state
            .encoder
            .step(input, output, operation)
            .and_then(|progress| progress.checked(input.len(), output.len()));
        self.failed = result.is_err();
        result
    }

    pub(super) fn close(self) -> io::Result<()> {
        self.ready()?;
        self.state.close()
    }
}

/// Backend-neutral decoder with modern-frame validation and failure fencing.
pub struct DecompressionContext {
    state: DecoderState,
    failed: bool,
    finished: bool,
    prefix: [u8; MAX_FRAME_HEADER_BYTES],
    prefix_length: usize,
    header_length: usize,
    prefix_position: usize,
}

impl DecompressionContext {
    pub fn new() -> io::Result<Self> {
        Self::with_work_context(None)
    }

    pub(super) fn with_work_context(work: Option<&CheckpointWorkContext>) -> io::Result<Self> {
        Ok(Self {
            state: backend::selected()?.decoder(work)?,
            failed: false,
            finished: false,
            prefix: [0; MAX_FRAME_HEADER_BYTES],
            prefix_length: 0,
            header_length: 0,
            prefix_position: 0,
        })
    }

    pub fn reset(&mut self) -> io::Result<()> {
        self.failed = true;
        self.state.decoder.reset()?;
        self.prefix_length = 0;
        self.header_length = 0;
        self.prefix_position = 0;
        self.finished = false;
        self.failed = false;
        Ok(())
    }

    /// Retained backend memory plus the boxed Rust decoder state. This is the
    /// value compared with the backend's `decoder_context_bytes` bound.
    pub fn sizeof(&self) -> usize {
        self.state
            .decoder
            .retained_bytes()
            .saturating_add(self.state.state_bytes)
    }

    /// Decode at most one frame. Positions are relative to these slices.
    pub fn step(&mut self, input: &[u8], output: &mut [u8]) -> io::Result<CodecProgress> {
        if self.failed {
            return Err(io::Error::other(
                "Zstd decoder requires reset after failure",
            ));
        }
        let result = self.step_inner(input, output);
        self.failed = result.is_err();
        result
    }

    fn step_inner(&mut self, input: &[u8], output: &mut [u8]) -> io::Result<CodecProgress> {
        if self.finished {
            self.reset()?;
        }
        let mut consumed = 0;
        if !self.fill_prefix(input, &mut consumed, FRAME_MAGIC_BYTES) {
            return Ok(CodecProgress {
                consumed,
                produced: 0,
                remaining: FRAME_MAGIC_BYTES - self.prefix_length,
            });
        }
        if self.header_length == 0 {
            let magic = u32::from_le_bytes(self.prefix[..4].try_into().expect("fixed magic"));
            if magic & 0xfffffff0 == 0x184d2a50 {
                self.header_length = 8;
            } else if magic == 0xfd2fb528 {
                if !self.fill_prefix(input, &mut consumed, 5) {
                    return Ok(CodecProgress {
                        consumed,
                        produced: 0,
                        remaining: 5 - self.prefix_length,
                    });
                }
                let descriptor = self.prefix[4];
                let single = descriptor & 0x20 != 0;
                let dictionary = [0, 1, 2, 4][(descriptor & 3) as usize];
                let size_bytes = [usize::from(single), 2, 4, 8][(descriptor >> 6) as usize];
                self.header_length = 5 + usize::from(!single) + dictionary + size_bytes;
                eprintln!(
                    "computed hdr={} descriptor={:02x} prefix={:02x?}",
                    self.header_length,
                    descriptor,
                    &self.prefix[..self.header_length.min(self.prefix_length)]
                );
                if self.header_length > MAX_FRAME_HEADER_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "Zstd frame header exceeds its maximum length",
                    ));
                }
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Zstd frame magic",
                ));
            }
        }
        if self.prefix_length < self.header_length {
            if !self.fill_prefix(input, &mut consumed, self.header_length) {
                return Ok(CodecProgress {
                    consumed,
                    produced: 0,
                    remaining: self.header_length - self.prefix_length,
                });
            }
            crate::compression::frame::parse_frame_header(&self.prefix[..self.header_length])?;
        }
        while self.prefix_position < self.header_length {
            let prefix = &self.prefix[self.prefix_position..self.header_length];
            let progress = self
                .state
                .decoder
                .step(prefix, output)?
                .checked(prefix.len(), output.len())?;
            eprintln!(
                "prefix step consumed={} produced={} remaining={} pos={} hdr={}",
                progress.consumed,
                progress.produced,
                progress.remaining,
                self.prefix_position,
                self.header_length
            );
            self.prefix_position += progress.consumed;
            if progress.remaining == 0 && self.prefix_position < self.header_length {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "compression decoder completed before consuming the complete frame header",
                ));
            }
            self.finished = progress.remaining == 0;
            if consumed > 0 || progress.produced > 0 || self.finished {
                return Ok(CodecProgress {
                    consumed,
                    ..progress
                });
            }
            if progress.consumed == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "compression decoder made no progress",
                ));
            }
        }
        let remaining_input = &input[consumed..];
        eprintln!(
            "payload step input={} consumed_before={} output={}",
            remaining_input.len(),
            consumed,
            output.len()
        );
        let progress = self
            .state
            .decoder
            .step(remaining_input, output)?
            .checked(remaining_input.len(), output.len())?;
        self.finished = progress.remaining == 0;
        Ok(CodecProgress {
            consumed: consumed + progress.consumed,
            ..progress
        })
    }

    fn fill_prefix(&mut self, input: &[u8], consumed: &mut usize, target: usize) -> bool {
        debug_assert!(target <= MAX_FRAME_HEADER_BYTES);
        if self.prefix_length >= target {
            return true;
        }
        let take = (target - self.prefix_length).min(input.len() - *consumed);
        self.prefix[self.prefix_length..self.prefix_length + take]
            .copy_from_slice(&input[*consumed..*consumed + take]);
        self.prefix_length += take;
        *consumed += take;
        self.prefix_length >= target
    }
}

#[cfg(test)]
impl DecompressionContext {
    pub(super) fn with_test_decoder<D: CompressionDecoder + 'static>(decoder: D) -> Self {
        Self {
            state: DecoderState::new(decoder, None)
                .expect("a test decoder without a work context cannot refuse admission"),
            failed: false,
            finished: false,
            prefix: [0; MAX_FRAME_HEADER_BYTES],
            prefix_length: 0,
            header_length: 0,
            prefix_position: 0,
        }
    }
}
