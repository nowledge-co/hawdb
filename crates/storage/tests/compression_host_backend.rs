// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Host-provider regressions for decoder completion and context accounting.
//!
//! This binary installs exactly one host backend, so it exercises the public
//! `install_compression_backend` path without racing the library's native test
//! fixture in another test binary.

use hawdb_storage::compression::{
    install_compression_backend, CodecProgress, CompressionBackend, CompressionDecoder,
    DecoderState, DecompressionContext, EncoderState,
};
use std::io;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Once};

const NATIVE_BYTES: usize = 4 * 1024;
const MAGIC: [u8; 4] = 0xfd2fb528u32.to_le_bytes();
const HEADER: [u8; 6] = [0x28, 0xb5, 0x2f, 0xfd, 0x20, 0x01];
// Last raw block with the one-byte payload B.
const TEST_BLOCK: [u8; 4] = [9, 0, 0, 0x42];
const MODE_ZERO: u8 = 0;
const MODE_AFTER_MAGIC: u8 = 1;
const MODE_AFTER_HEADER: u8 = 2;

static NEXT_MODE: AtomicU8 = AtomicU8::new(MODE_ZERO);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    PrematureZero,
    PrematureAfterMagic,
    PrematureAfterHeader,
    Normal,
}

struct HostDecoder {
    mode: Mode,
    header_seen: bool,
}

impl HostDecoder {
    fn new() -> Self {
        let mode = match NEXT_MODE.load(Ordering::Relaxed) {
            MODE_AFTER_MAGIC => Mode::PrematureAfterMagic,
            MODE_AFTER_HEADER => Mode::PrematureAfterHeader,
            _ => Mode::PrematureZero,
        };
        Self {
            mode,
            header_seen: false,
        }
    }
}

impl CompressionDecoder for HostDecoder {
    fn reset(&mut self) -> io::Result<()> {
        self.mode = Mode::Normal;
        self.header_seen = false;
        Ok(())
    }

    fn retained_bytes(&self) -> usize {
        NATIVE_BYTES
    }

    fn step(&mut self, input: &[u8], output: &mut [u8]) -> io::Result<CodecProgress> {
        match self.mode {
            Mode::PrematureZero => Ok(CodecProgress {
                consumed: 0,
                produced: 0,
                remaining: 0,
            }),
            Mode::PrematureAfterMagic => Ok(CodecProgress {
                consumed: input.len().min(4),
                produced: 0,
                remaining: 0,
            }),
            Mode::PrematureAfterHeader => Ok(CodecProgress {
                consumed: input.len(),
                produced: 0,
                remaining: 0,
            }),
            Mode::Normal => {
                if !self.header_seen {
                    assert!(input.starts_with(&MAGIC));
                    self.header_seen = true;
                    return Ok(CodecProgress {
                        consumed: input.len(),
                        produced: 0,
                        remaining: TEST_BLOCK.len(),
                    });
                }
                assert_eq!(input, TEST_BLOCK);
                output[0] = 0x42;
                Ok(CodecProgress {
                    consumed: input.len(),
                    produced: 1,
                    remaining: 0,
                })
            }
        }
    }
}

#[derive(Debug)]
struct HostBackend;

impl CompressionBackend for HostBackend {
    fn encoder(
        &self,
        _level: i32,
        _work: Option<&hawdb_storage::background::CheckpointWorkContext>,
    ) -> io::Result<EncoderState> {
        Err(io::Error::from(io::ErrorKind::Unsupported))
    }

    fn decoder(
        &self,
        work: Option<&hawdb_storage::background::CheckpointWorkContext>,
    ) -> io::Result<DecoderState> {
        DecoderState::new(HostDecoder::new(), work)
    }

    fn encoder_workspace_bytes(&self, _level: i32) -> io::Result<usize> {
        Ok(0)
    }

    fn decoder_context_bytes(&self) -> io::Result<usize> {
        Ok(NATIVE_BYTES + size_of::<HostDecoder>())
    }

    fn decoder_buffer_bytes(
        &self,
        _header: &hawdb_storage::compression::FrameHeader,
    ) -> io::Result<usize> {
        Ok(0)
    }

    fn compress_bound(&self, input_len: usize) -> io::Result<usize> {
        Ok(input_len)
    }
}

fn install_host() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        install_compression_backend(Arc::new(HostBackend)).unwrap();
    });
}

#[test]
fn exact_context_bound_includes_the_boxed_rust_state() {
    install_host();
    let bound = hawdb_storage::compression::decoder_context_bytes().unwrap();
    assert_eq!(bound, NATIVE_BYTES + size_of::<HostDecoder>());

    let context = DecompressionContext::new().unwrap();
    assert_eq!(context.sizeof(), bound);
}

#[test]
fn decoder_rejects_premature_completion_at_each_header_boundary() {
    install_host();
    let mut output = [0u8; 8];
    let expected = "compression decoder completed before consuming the complete frame header";

    NEXT_MODE.store(MODE_ZERO, Ordering::Relaxed);
    let mut context = DecompressionContext::new().unwrap();
    assert_eq!(
        context.step(&HEADER[..2], &mut output).unwrap(),
        CodecProgress {
            consumed: 2,
            produced: 0,
            remaining: 2,
        }
    );
    let error = context.step(&HEADER[2..], &mut output).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), expected);
    context.reset().unwrap();
    assert_eq!(
        context.step(&HEADER, &mut output).unwrap(),
        CodecProgress {
            consumed: 6,
            produced: 0,
            remaining: 4,
        }
    );
    assert_eq!(context.step(&TEST_BLOCK, &mut output).unwrap().remaining, 0);
    assert_eq!(&output[..1], &[0x42]);

    NEXT_MODE.store(MODE_AFTER_MAGIC, Ordering::Relaxed);
    let mut context = DecompressionContext::new().unwrap();
    let error = context.step(&HEADER, &mut output).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), expected);
    context.reset().unwrap();
    assert_eq!(
        context.step(&HEADER, &mut output).unwrap(),
        CodecProgress {
            consumed: 6,
            produced: 0,
            remaining: 4,
        }
    );
    assert_eq!(context.step(&TEST_BLOCK, &mut output).unwrap().remaining, 0);

    NEXT_MODE.store(MODE_AFTER_HEADER, Ordering::Relaxed);
    let mut context = DecompressionContext::new().unwrap();
    let error = context.step(&HEADER, &mut output).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        "compression decoder completed before the minimum frame length"
    );
    context.reset().unwrap();
    assert_eq!(context.step(&HEADER, &mut output).unwrap().remaining, 4);
    assert_eq!(context.step(&TEST_BLOCK, &mut output).unwrap().remaining, 0);
}
