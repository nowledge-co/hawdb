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
use std::sync::{Arc, Once};

const NATIVE_BYTES: usize = 4 * 1024;
const MAGIC: [u8; 4] = 0xfd2fb528u32.to_le_bytes();

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Premature,
    Normal,
}

struct HostDecoder {
    mode: Mode,
}

impl HostDecoder {
    const fn new() -> Self {
        Self {
            mode: Mode::Premature,
        }
    }
}

impl CompressionDecoder for HostDecoder {
    fn reset(&mut self) -> io::Result<()> {
        self.mode = Mode::Normal;
        Ok(())
    }

    fn retained_bytes(&self) -> usize {
        NATIVE_BYTES
    }

    fn step(&mut self, input: &[u8], output: &mut [u8]) -> io::Result<CodecProgress> {
        assert_eq!(
            input, MAGIC,
            "the wrapper passed an incomplete magic prefix"
        );
        match self.mode {
            Mode::Premature => Ok(CodecProgress {
                consumed: 0,
                produced: 0,
                remaining: 0,
            }),
            Mode::Normal => {
                output[0] = 0x42;
                Ok(CodecProgress {
                    consumed: 4,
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
fn premature_completion_is_rejected_and_reset_recovers() {
    install_host();
    let mut context = DecompressionContext::new().unwrap();
    let mut output = [0u8; 8];

    assert_eq!(
        context.step(&MAGIC[..2], &mut output).unwrap(),
        CodecProgress {
            consumed: 2,
            produced: 0,
            remaining: 2,
        }
    );
    let error = context.step(&MAGIC[2..], &mut output).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        "compression decoder completed before consuming the frame prefix"
    );

    context.reset().unwrap();
    assert_eq!(
        context.step(&MAGIC, &mut output).unwrap(),
        CodecProgress {
            consumed: 4,
            produced: 1,
            remaining: 0,
        }
    );
    assert_eq!(&output[..1], &[0x42]);
}
